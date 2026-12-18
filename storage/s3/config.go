// Package s3 implements an opt-in S3-compatible disk for the db3 storage contract.
package s3

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
)

// Config matches the fields of a named S3 disk provided by db3 Cloud.
type Config struct {
	Bucket          string `json:"bucket"`
	Region          string `json:"region"`
	Endpoint        string `json:"endpoint"`
	Prefix          string `json:"prefix"`
	URL             string `json:"url"`
	ForcePathStyle  bool   `json:"forcePathStyle"`
	AccessKeyID     string `json:"accessKeyId"`
	SecretAccessKey string `json:"secretAccessKey"`
	SessionToken    string `json:"sessionToken"`
}

// String formats the connection configuration without including credentials or endpoints.
func (config Config) String() string { return "db3 S3 disk configuration" }

// GoString also keeps credentials out of Go-syntax debugging output.
func (config Config) GoString() string { return config.String() }

// Options selects the application's upload budget and optional AWS runtime integrations.
type Options struct {
	MaxBytes    int64
	SpoolDir    string
	Credentials aws.CredentialsProvider
	HTTPClient  awss3.HTTPClient
}

// OpenProvided selects one Cloud-provisioned S3 disk from DB3_STORAGE_DISKS.
// Provider configuration is read only at app bootstrap and errors omit its contents.
func OpenProvided(value, name string, options Options) (*Disk, error) {
	var disks map[string]json.RawMessage
	if err := json.Unmarshal([]byte(value), &disks); err != nil || disks == nil {
		return nil, errors.New("DB3_STORAGE_DISKS must be a JSON object keyed by disk name")
	}
	raw, ok := disks[name]
	if !ok {
		return nil, errors.New("the requested S3 disk is missing from DB3_STORAGE_DISKS")
	}
	var declared struct {
		Driver string `json:"driver"`
		Config
	}
	if err := json.Unmarshal(raw, &declared); err != nil || declared.Driver != "s3" {
		return nil, errors.New("the requested disk must contain a valid S3 configuration")
	}
	return Open(declared.Config, options)
}

// Open validates the disk configuration and creates the provider client without a network request.
func Open(config Config, options Options) (*Disk, error) {
	if options.MaxBytes < 1 || options.MaxBytes > multipartPartBytes*multipartPartLimit {
		return nil, errors.New("S3 requires a write limit from 1 byte to 10,000 parts of 8 MiB")
	}
	if config.Bucket == "" || strings.ContainsAny(config.Bucket, "/\\:@?#[ ]%") ||
		strings.IndexFunc(config.Bucket, unicode.IsControl) >= 0 {
		return nil, errors.New("S3 requires a valid bucket")
	}
	prefix := strings.Trim(config.Prefix, "/")
	if prefix != "" && !validPath(prefix) {
		return nil, errors.New("S3 requires a relative disk prefix")
	}

	if config.Region == "" {
		config.Region = "us-east-1"
	}
	endpoint, err := parseEndpoint(config.Endpoint)
	if err != nil {
		return nil, err
	}
	publicURL, err := publicBase(config, endpoint)
	if err != nil {
		return nil, err
	}
	provider, err := credentials(config, options.Credentials)
	if err != nil {
		return nil, err
	}
	client := awss3.New(awss3.Options{
		Region:                     config.Region,
		Credentials:                aws.NewCredentialsCache(provider),
		BaseEndpoint:               endpoint,
		UsePathStyle:               config.ForcePathStyle,
		HTTPClient:                 options.HTTPClient,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
	})
	return &Disk{
		client: client, bucket: config.Bucket, prefix: prefix, publicBase: publicURL,
		maxBytes: options.MaxBytes, spoolDir: options.SpoolDir,
	}, nil
}

// credentials resolves an explicitly supplied provider or a complete set of static bucket credentials.
func credentials(config Config, provider aws.CredentialsProvider) (aws.CredentialsProvider, error) {
	hasStatic := config.AccessKeyID != "" || config.SecretAccessKey != "" || config.SessionToken != ""
	if provider != nil && !hasStatic {
		return provider, nil
	}
	if provider != nil || strings.TrimSpace(config.AccessKeyID) == "" || strings.TrimSpace(config.SecretAccessKey) == "" {
		return nil, errors.New("S3 requires a credentials provider or a complete access key pair")
	}
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{
			AccessKeyID: config.AccessKeyID, SecretAccessKey: config.SecretAccessKey,
			SessionToken: config.SessionToken, Source: "db3 disk configuration",
		}, nil
	}), nil
}

// parseEndpoint accepts an explicit provider URL without embedded credentials or mutable URL parameters.
func parseEndpoint(endpoint string) (*string, error) {
	if endpoint == "" {
		return nil, nil
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || !httpURL(parsed) || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, errors.New("S3 endpoint must be an HTTP or HTTPS URL without credentials, query or fragment")
	}
	return aws.String(strings.TrimRight(parsed.String(), "/")), nil
}

// publicBase resolves the configured URL template or builds the equivalent bucket endpoint.
func publicBase(config Config, endpoint *string) (string, error) {
	if config.URL != "" {
		const marker = "__db3_storage_key__"
		raw := strings.ReplaceAll(config.URL, "{uri}", marker)
		parsed, err := url.Parse(raw)
		if err != nil || !httpURL(parsed) || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" ||
			strings.Count(config.URL, "{uri}") > 1 || (strings.Contains(config.URL, "{uri}") && !strings.Contains(parsed.Path, marker)) {
			return "", errors.New("S3 public URL must contain an HTTP or HTTPS origin and an optional path template")
		}
		if strings.Contains(config.URL, "{uri}") {
			return strings.ReplaceAll(parsed.String(), marker, "{uri}"), nil
		}
		return strings.TrimRight(parsed.String(), "/") + "/{uri}", nil
	}
	host := "s3.amazonaws.com"
	if strings.HasPrefix(config.Region, "cn-") {
		host = "s3." + config.Region + ".amazonaws.com.cn"
	}
	base := &url.URL{Scheme: "https", Host: host}
	if endpoint != nil {
		base, _ = url.Parse(*endpoint)
	}
	forcePath := config.ForcePathStyle || net.ParseIP(base.Hostname()) != nil
	if forcePath {
		base.Path = strings.TrimRight(base.Path, "/") + "/" + config.Bucket
		base.RawPath = ""
	} else {
		base.Host = config.Bucket + "." + base.Host
	}
	return strings.TrimRight(base.String(), "/") + "/{uri}", nil
}

// httpURL checks the scheme and authority shared by provider endpoints and URL templates.
func httpURL(parsed *url.URL) bool {
	return parsed != nil && (parsed.Scheme == "http" || parsed.Scheme == "https") &&
		parsed.Hostname() != "" && parsed.User == nil && parsed.Opaque == ""
}

// validPath permits canonical disk-relative keys and rejects ambiguous control or separator bytes.
func validPath(name string) bool {
	return name != "." && fs.ValidPath(name) && utf8.ValidString(name) &&
		!strings.Contains(name, "\\") && strings.IndexFunc(name, unicode.IsControl) == -1
}
