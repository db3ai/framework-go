// Package views implements the db3 chat link format for app-owned views.
package views

import (
	"errors"
	"regexp"
	"strings"
)

// Ref identifies an application-defined view and its optional pinned version.
type Ref struct {
	Kind    string
	ID      string
	Version string
}

var (
	kindPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
	partPattern = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,128}$`)
)

// Link formats a validated Markdown link target. An empty version selects the latest.
func Link(ref Ref) (string, error) {
	if !kindPattern.MatchString(ref.Kind) || !partPattern.MatchString(ref.ID) ||
		(ref.Version != "" && !partPattern.MatchString(ref.Version)) {
		return "", errors.New("invalid view reference")
	}
	href := "view:" + ref.Kind + "/" + ref.ID
	if ref.Version != "" {
		href += "@" + ref.Version
	}
	return href, nil
}

// Parse reads a view link without decoding URL escapes or navigating the target.
func Parse(href string) (Ref, bool) {
	raw, ok := strings.CutPrefix(strings.TrimSpace(href), "view:")
	if !ok {
		return Ref{}, false
	}
	kind, member, ok := strings.Cut(raw, "/")
	if !ok {
		return Ref{}, false
	}
	id, version, pinned := strings.Cut(member, "@")
	if pinned && version == "" {
		return Ref{}, false
	}
	ref := Ref{Kind: kind, ID: id, Version: version}
	if _, err := Link(ref); err != nil {
		return Ref{}, false
	}
	return ref, true
}
