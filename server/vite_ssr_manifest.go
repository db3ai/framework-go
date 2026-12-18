package server

import (
	"path"
	"strings"
)

// ViteSSRManifest maps rendered module IDs to public files in a client build.
// Load it once from the same trusted release as the document and its assets.
type ViteSSRManifest map[string][]string

// ViteSSRManifestOptions controls which links the rendered page receives.
type ViteSSRManifestOptions struct {
	// DisableJavaScriptPreload leaves module chunks to the page's own client entry.
	DisableJavaScriptPreload bool
}

// ApplyViteSSRManifest appends the current render's assets to a request-owned head.
// The renderer supplies module IDs in render order. Links already present in the
// head keep their order, and a public URL is emitted at most once.
func ApplyViteSSRManifest(head *DocumentHead, manifest ViteSSRManifest, modules []string, options ViteSSRManifestOptions) {
	seen := make(map[string]struct{}, len(head.Link))
	for _, link := range head.Link {
		if href, ok := link["href"].(string); ok {
			seen[href] = struct{}{}
		}
	}
	for _, module := range modules {
		for _, file := range manifest[module] {
			href := strings.TrimSpace(file)
			if href == "" {
				continue
			}
			if !strings.HasPrefix(href, "/") {
				href = "/" + href
			}
			if _, present := seen[href]; present {
				continue
			}
			if link := viteAssetLink(href, options); link != nil {
				head.Link = append(head.Link, link)
				seen[href] = struct{}{}
			}
		}
	}
}

// viteAssetLink selects the browser link semantics of one emitted client file.
func viteAssetLink(href string, options ViteSSRManifestOptions) HeadAttributes {
	switch path.Ext(href) {
	case ".css":
		return HeadAttributes{"rel": "stylesheet", "href": href}
	case ".js":
		if !options.DisableJavaScriptPreload {
			return HeadAttributes{"rel": "modulepreload", "href": href, "crossorigin": true}
		}
	case ".woff", ".woff2":
		return HeadAttributes{"rel": "preload", "href": href, "as": "font", "type": "font/" + path.Ext(href)[1:], "crossorigin": true}
	case ".avif", ".gif", ".jpeg", ".jpg", ".png", ".webp":
		return HeadAttributes{"rel": "preload", "href": href, "as": "image"}
	}
	return nil
}
