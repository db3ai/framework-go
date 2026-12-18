// Package browser describes immutable browser assets linked into feature apps.
package browser

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strings"
)

// NavigationItem links to a relative view in the feature's mounted client.
type NavigationItem struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	Path  string `json:"path"`
}

// Declaration lists the prebuilt files shipped in the owning feature package.
type Declaration struct {
	Entry      string           `json:"entry"`
	Styles     []string         `json:"styles,omitempty"`
	Files      []string         `json:"files,omitempty"`
	Navigation []NavigationItem `json:"navigation,omitempty"`
}

// AssetTypes validates a client declaration and returns its exact file allowlist.
func (declaration Declaration) AssetTypes() (map[string]string, error) {
	entryType := contentType(declaration.Entry)
	if !relativePath(declaration.Entry) || entryType != "text/javascript; charset=utf-8" {
		return nil, errors.New("feature client entry requires a package-relative JavaScript module")
	}
	files := map[string]string{declaration.Entry: entryType}
	for _, file := range declaration.Styles {
		if contentType(file) != "text/css; charset=utf-8" {
			return nil, fmt.Errorf("feature stylesheet %q must be a CSS file", file)
		}
		if err := addAsset(files, file); err != nil {
			return nil, err
		}
	}
	for _, file := range declaration.Files {
		if err := addAsset(files, file); err != nil {
			return nil, err
		}
	}
	links := make(map[string]bool, len(declaration.Navigation))
	for _, link := range declaration.Navigation {
		if link.ID == "" || link.ID[0] < 'a' || link.ID[0] > 'z' || strings.ContainsAny(link.ID, "/.") || strings.ToLower(link.ID) != link.ID ||
			!relativePath(link.ID) || strings.TrimSpace(link.Label) == "" ||
			link.Path != "" && !relativePath(link.Path) || links[link.ID] {
			return nil, fmt.Errorf("invalid or duplicate feature navigation item %q", link.ID)
		}
		links[link.ID] = true
	}
	return files, nil
}

// addAsset records a supported, unambiguous file name.
func addAsset(files map[string]string, file string) error {
	kind := contentType(file)
	if !relativePath(file) || kind == "" || files[file] != "" {
		return fmt.Errorf("invalid, unsupported or duplicate feature browser file %q", file)
	}
	files[file] = kind
	return nil
}

// relativePath accepts only unescaped, non-hidden segments safe in a route and package path.
func relativePath(value string) bool {
	if value == "" {
		return false
	}
	for segment := range strings.SplitSeq(value, "/") {
		if segment == "" || segment[0] == '.' {
			return false
		}
		for _, character := range segment {
			if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
				character >= '0' && character <= '9' || character == '-' || character == '_' || character == '.') {
				return false
			}
		}
	}
	return true
}

// contentType uses the portable feature asset types regardless of the host OS MIME database.
func contentType(name string) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".js", ".mjs":
		return "text/javascript; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".json", ".map":
		return "application/json"
	case ".svg":
		return "image/svg+xml"
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".gif":
		return "image/gif"
	case ".webp":
		return "image/webp"
	case ".avif":
		return "image/avif"
	case ".woff":
		return "font/woff"
	case ".woff2":
		return "font/woff2"
	case ".wasm":
		return "application/wasm"
	default:
		return ""
	}
}

// Bundle owns validated build output without a runtime dependency on package files.
type Bundle struct {
	declaration Declaration
	digest      string
	files       []Asset
}

// Navigation returns the detached static browser links declared by the package.
func (bundle *Bundle) Navigation() []NavigationItem {
	return slices.Clone(bundle.declaration.Navigation)
}

// Asset is one browser file's mounted path, content type, and immutable bytes.
type Asset struct {
	Path        string
	ContentType string
	Body        string
}

// NewBundle freezes the declared resources and fingerprints the exact ordered paths and bytes.
func NewBundle(declaration Declaration, contents map[string]string) (*Bundle, error) {
	types, err := declaration.AssetTypes()
	if err != nil {
		return nil, err
	}
	if len(types) != len(contents) {
		return nil, errors.New("feature browser files differ from their declaration")
	}
	hash := sha256.New()
	files := make([]Asset, 0, len(types))
	for _, name := range slices.Sorted(maps.Keys(types)) {
		body, ok := contents[name]
		if !ok {
			return nil, fmt.Errorf("feature browser file %q is missing", name)
		}
		for _, value := range []string{name, body} {
			var length [8]byte
			binary.BigEndian.PutUint64(length[:], uint64(len(value)))
			_, _ = hash.Write(length[:])
			_, _ = io.WriteString(hash, value)
		}
		files = append(files, Asset{Path: name, ContentType: types[name], Body: body})
	}
	declaration.Styles = slices.Clone(declaration.Styles)
	declaration.Navigation = slices.Clone(declaration.Navigation)
	return &Bundle{declaration: declaration, digest: hex.EncodeToString(hash.Sum(nil)), files: files}, nil
}

// MustBundle turns generator-validated literals into an immutable linked bundle.
func MustBundle(declaration Declaration, contents map[string]string) *Bundle {
	bundle, err := NewBundle(declaration, contents)
	if err != nil {
		panic(err)
	}
	return bundle
}

// Published is the public client manifest and its internal mounted bundle.
type Published struct {
	ID         string           `json:"id"`
	Name       string           `json:"name"`
	Version    string           `json:"version"`
	Entry      string           `json:"entry"`
	Styles     []string         `json:"styles"`
	Navigation []NavigationItem `json:"navigation"`
	bundle     *Bundle
	prefix     string
}

// Publish binds built files to a validated app path and release from the active catalogue.
func (bundle *Bundle) Publish(id, name, version string) Published {
	return bundle.PublishAt("/assets/app-clients/", id, name, version)
}

// PublishAt binds the bundle to a trusted host route prefix ending in a slash.
func (bundle *Bundle) PublishAt(root, id, name, version string) Published {
	prefix := root + id + "/" + version + "/" + bundle.digest + "/"
	styles := make([]string, 0, len(bundle.declaration.Styles))
	for _, style := range bundle.declaration.Styles {
		styles = append(styles, prefix+style)
	}
	return Published{
		ID: id, Name: name, Version: version, Entry: prefix + bundle.declaration.Entry, Styles: styles,
		Navigation: append([]NavigationItem{}, bundle.declaration.Navigation...), bundle: bundle, prefix: prefix,
	}
}

// Assets exposes only exact routes in the manifest's content-addressed namespace.
func (published Published) Assets() []Asset {
	assets := slices.Clone(published.bundle.files)
	for index := range assets {
		assets[index].Path = published.prefix + assets[index].Path
	}
	return assets
}
