package security

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/db3ai/framework-go/internal/ecmascript"
)

const appKeyName = "APP_KEY"

type keySettingsFile struct {
	content string
	mode    os.FileMode
	present bool
}

// ReadAppKey reads inherited settings or the project's .env without creating a key.
func ReadAppKey(directory string) (string, error) {
	if key, present := os.LookupEnv(appKeyName); present {
		return ecmascript.TrimSpace(key), nil
	}
	state, err := readKeySettings(filepath.Join(directory, ".env"))
	if err != nil {
		return "", fmt.Errorf("read application key: %w", err)
	}
	return ecmascript.TrimSpace(parseKeySettings(state.content)[appKeyName]), nil
}

// EnsureAppKey returns the inherited key or persists one in the current project's .env.
func EnsureAppKey() (string, error) {
	if key := ecmascript.TrimSpace(os.Getenv(appKeyName)); key != "" {
		return key, nil
	}
	key, err := provisionAppKey(".env")
	if err == nil {
		err = os.Setenv(appKeyName, key)
	}
	if err != nil {
		return "", fmt.Errorf("application security could not persist APP_KEY to .env: %w", err)
	}
	return key, nil
}

// readKeySettings retains permissions on existing settings and supplies a private default.
func readKeySettings(path string) (keySettingsFile, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return keySettingsFile{mode: 0600}, nil
	}
	if err != nil {
		return keySettingsFile{}, err
	}
	if !info.Mode().IsRegular() {
		return keySettingsFile{}, errors.New("expected a regular settings file")
	}
	content, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return keySettingsFile{mode: 0600}, nil
	}
	return keySettingsFile{content: string(content), mode: info.Mode().Perm(), present: true}, err
}

// provisionAppKey shares one prepared key across callers until it is saved in .env.
func provisionAppKey(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if info != nil && info.Mode()&os.ModeSymlink != 0 {
		path, err = filepath.EvalSymlinks(path)
		if err != nil {
			return "", err
		}
	}
	state, err := readKeySettings(path)
	if err != nil {
		return "", err
	}
	if key := ecmascript.TrimSpace(parseKeySettings(state.content)[appKeyName]); key != "" {
		return key, nil
	}
	if state.present {
		writable, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			return "", err
		}
		if err := writable.Close(); err != nil {
			return "", err
		}
	}
	pending := path + ".db3-app-key.pending"
	proposed, err := readKeySettings(pending)
	if err != nil {
		return "", err
	}
	if proposed.content == "" {
		key, err := GenerateKey()
		if err != nil {
			return "", err
		}
		err = writeKeySettings(pending, keySettingsFile{content: key, mode: 0600}, os.Link)
		if err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
		proposed, err = readKeySettings(pending)
		if err != nil {
			return "", err
		}
	}

	// The peer that published the key may have retired its prepared file.
	state, err = readKeySettings(path)
	if err != nil {
		return "", err
	}
	key := ecmascript.TrimSpace(parseKeySettings(state.content)[appKeyName])
	if key == "" {
		if !generatedAppKey.MatchString(proposed.content) {
			return "", errors.New("the pending application key is invalid")
		}
		key = proposed.content
		state.content = insertAppKey(state.content, key)
		if err := writeKeySettings(path, state, os.Rename); err != nil {
			return "", err
		}
	}
	if err := os.Remove(pending); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return key, nil
}

// writeKeySettings flushes a private sibling before the caller links or renames it into place.
func writeKeySettings(path string, state keySettingsFile, publish func(string, string) error) error {
	temporary, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(temporary.Name())
	defer temporary.Close()
	if _, err := temporary.WriteString(state.content); err != nil {
		return err
	}
	if err := temporary.Chmod(state.mode); err != nil {
		return err
	}
	if err := temporary.Sync(); err != nil {
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return publish(temporary.Name(), path)
}

// insertAppKey preserves a simple blank assignment when doing so leaves all other values intact.
func insertAppKey(content, key string) string {
	line := appKeyName + "=" + key
	located := blankKeyLine.FindStringIndex(content)
	if located != nil {
		updated := content[:located[0]] + line + content[located[1]:]
		before := parseKeySettings(content)
		after := parseKeySettings(updated)
		if after[appKeyName] == key {
			delete(before, appKeyName)
			delete(after, appKeyName)
			if maps.Equal(before, after) {
				return updated
			}
		}
	}
	if content != "" && !strings.HasSuffix(content, "\n") {
		content += "\n"
	}
	return content + line + "\n"
}

var (
	blankKeyLine    = regexp.MustCompile(`(?m)^(?:export[ \t]+)?APP_KEY[ \t]*=[^\r\n]*`)
	generatedAppKey = regexp.MustCompile(`^base64:[A-Za-z0-9+/]{43}=$`)
	dotenvLine      = regexp.MustCompile(`(?m)^` + dotenvSpace + `*(?:export` + dotenvSpace + `+)?([\w.-]+)(?:` +
		dotenvSpace + `*=` + dotenvSpace + `*?|:` + dotenvSpace + `+?)(` +
		dotenvSpace + `*'(?:\\'|[^'])*'|` + dotenvSpace + `*"(?:\\"|[^"])*"|` +
		dotenvSpace + `*\x60(?:\\\x60|[^\x60])*\x60|[^#\r\n]+)?` + dotenvSpace + `*(?:#[^\r\n]*)?$`)
)

const dotenvSpace = `[\x09-\x0D \x{00A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}]`

// parseKeySettings follows dotenv assignments, including quoted multiline values and last assignment wins.
func parseKeySettings(content string) map[string]string {
	normalized := strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(content)
	values := make(map[string]string)
	for _, match := range dotenvLine.FindAllStringSubmatch(normalized, -1) {
		value := ecmascript.TrimSpace(match[2])
		if len(value) >= 2 && strings.ContainsRune("'\"\x60", rune(value[0])) && value[0] == value[len(value)-1] {
			quote := value[0]
			value = value[1 : len(value)-1]
			if quote == '"' {
				value = strings.NewReplacer(`\n`, "\n", `\r`, "\r").Replace(value)
			}
		}
		values[match[1]] = value
	}
	return values
}
