// db3-apps generates static feature imports from reviewed direct Go dependencies.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"go/token"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/db3ai/framework-go/apps/browser"
)

const featureManifest = "db3.feature.json"

var featureID = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,127}$`)

type selectedModule struct {
	Path    string
	Version string
	Dir     string
	Error   string
}

type packageFeature struct {
	module     selectedModule
	ID         string
	Name       string
	Version    string
	APIVersion uint32
	Client     *browser.Declaration
	files      map[string]string
}

// main runs discovery without loading or executing any feature app code.
func main() {
	check := flag.Bool("check", false, "require the generated file to match current dependencies")
	flag.Parse()
	if flag.NArg() != 2 || !token.IsIdentifier(flag.Arg(1)) {
		log.Fatal("Use db3-apps [--check] OUTPUT GO_PACKAGE from the host module.")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	features, err := discover(ctx)
	if err == nil {
		var source []byte
		source, err = generate(flag.Arg(1), features)
		if err == nil {
			err = save(flag.Arg(0), source, *check)
		}
	}
	if err != nil {
		log.Fatal(err)
	}
}

// discover reads the host's direct requirements and the module versions selected by Go.
func discover(ctx context.Context) ([]packageFeature, error) {
	var module struct {
		Require []struct {
			Path     string
			Indirect bool
		}
	}
	raw, err := goOutput(ctx, "mod", "edit", "-json")
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &module); err != nil {
		return nil, err
	}
	var paths []string
	for _, dependency := range module.Require {
		if !dependency.Indirect {
			paths = append(paths, dependency.Path)
		}
	}
	if len(paths) == 0 {
		return nil, nil
	}
	slices.Sort(paths)
	raw, err = goOutput(ctx, append([]string{"list", "-mod=readonly", "-m", "-json"}, paths...)...)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var features []packageFeature
	seen := make(map[string]string)
	for {
		var selected selectedModule
		err := decoder.Decode(&selected)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		feature, found, err := readFeature(ctx, selected)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if previous := seen[feature.ID]; previous != "" {
			return nil, fmt.Errorf("duplicate feature %q in %s and %s", feature.ID, previous, selected.Path)
		}
		seen[feature.ID] = selected.Path
		features = append(features, feature)
	}
	return features, nil
}

// readFeature checks the conventional marker in the module chosen by the Go resolver.
func readFeature(ctx context.Context, module selectedModule) (packageFeature, bool, error) {
	if module.Dir == "" && module.Version != "" {
		raw, err := goOutput(ctx, "mod", "download", "-json", module.Path+"@"+module.Version)
		if err != nil {
			return packageFeature{}, false, err
		}
		var downloaded selectedModule
		if err := json.Unmarshal(raw, &downloaded); err != nil {
			return packageFeature{}, false, err
		}
		module.Dir = downloaded.Dir
	}
	if module.Dir == "" || module.Error != "" {
		return packageFeature{}, false, fmt.Errorf("cannot resolve the source directory for %s", module.Path)
	}
	input, err := os.Open(filepath.Join(module.Dir, featureManifest))
	if errors.Is(err, os.ErrNotExist) {
		return packageFeature{}, false, nil
	}
	if err != nil {
		return packageFeature{}, false, err
	}
	defer input.Close()
	const limit = 64 << 10
	raw, err := io.ReadAll(io.LimitReader(input, limit+1))
	if err != nil {
		return packageFeature{}, false, err
	}
	feature := packageFeature{module: module}
	if len(raw) > limit || json.Unmarshal(raw, &feature) != nil ||
		!featureID.MatchString(feature.ID) || strings.TrimSpace(feature.Name) == "" ||
		feature.APIVersion == 0 || feature.Version != strings.TrimPrefix(module.Version, "v") {
		return packageFeature{}, false, fmt.Errorf("invalid %s for %s at %s", featureManifest, module.Path, module.Version)
	}
	if feature.Client != nil {
		feature.files, err = clientFiles(module.Dir, *feature.Client)
		if err != nil {
			return packageFeature{}, false, fmt.Errorf("%s browser client: %w", module.Path, err)
		}
	}
	return feature, true, nil
}

// clientFiles reads only regular, explicitly declared browser assets inside the selected module.
func clientFiles(directory string, declaration browser.Declaration) (map[string]string, error) {
	names, err := declaration.AssetTypes()
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	files := make(map[string]string, len(names))
	for name := range names {
		info, err := root.Stat(name)
		if err != nil || !info.Mode().IsRegular() {
			return nil, fmt.Errorf("declared browser file %q must be a regular file inside the module", name)
		}
		data, err := root.ReadFile(name)
		if err != nil {
			return nil, err
		}
		files[name] = string(data)
	}
	return files, nil
}

// generate emits typed imports and constructors while retaining stable module order.
func generate(name string, features []packageFeature) ([]byte, error) {
	var source bytes.Buffer
	fmt.Fprintf(&source, "// Code generated by db3-apps; DO NOT EDIT.\n\npackage %s\n\n", name)
	fmt.Fprintln(&source, "import (")
	fmt.Fprintln(&source, "\t\"github.com/db3ai/framework-go/apps\"")
	if slices.ContainsFunc(features, func(feature packageFeature) bool { return feature.Client != nil }) {
		fmt.Fprintln(&source, "\t\"github.com/db3ai/framework-go/apps/browser\"")
	}
	for index, feature := range features {
		fmt.Fprintf(&source, "\tfeature%d %q\n", index, feature.module.Path)
	}
	fmt.Fprintln(&source, ")")
	fmt.Fprint(&source, "\n// packagedApps binds direct package releases to the host catalogue.\n")
	fmt.Fprintln(&source, "func packagedApps() []apps.Definition {")
	fmt.Fprintln(&source, "\treturn []apps.Definition{")
	for index, feature := range features {
		fmt.Fprintf(&source, "\t\tapps.FromPackage(feature%d.Definition(), apps.PackageSource{Module: %q, ID: %q, Version: %q, APIVersion: %d",
			index, feature.module.Path, feature.ID, feature.Version, feature.APIVersion)
		if feature.Client != nil {
			fmt.Fprintf(&source, ",\n\t\t\tClient: browser.MustBundle(%#v, %#v),\n\t\t", *feature.Client, feature.files)
		}
		fmt.Fprintln(&source, "}),")
	}
	fmt.Fprint(&source, "\t}\n}\n")
	return format.Source(source.Bytes())
}

// save verifies or atomically replaces the generated file after discovery succeeds.
func save(path string, source []byte, check bool) error {
	previous, err := os.ReadFile(path)
	if err == nil && bytes.Equal(previous, source) {
		return nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if check {
		return fmt.Errorf("%s needs regeneration with db3-apps", path)
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".db3-apps-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(source)
	if err := errors.Join(writeErr, file.Chmod(0o644), file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

// goOutput invokes the existing package manager in the caller's module.
func goOutput(ctx context.Context, args ...string) ([]byte, error) {
	output, err := exec.CommandContext(ctx, "go", args...).Output()
	if err != nil {
		return nil, fmt.Errorf("go %s did not resolve feature metadata: %w", strings.Join(args[:2], " "), err)
	}
	return output, nil
}
