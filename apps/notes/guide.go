package notes

import (
	"encoding/json"
	"html/template"
	"net/http"
	"strings"
	"time"

	"github.com/db3ai/framework-go/server"
)

const notesGuide = "/guide"
const assistantGuide = "/guide/notes-assistant"
const guideNoIndex = "noindex, nofollow"
const guideAssetPrefix = "/assets/notes-guide/"
const guideStyle = "client/notes-guide/guide.css"
const articleStyle = "client/notes-guide/article.css"

// notesGuideArticle is the authored public copy shipped with each executable.
type notesGuideArticle struct {
	Title       string   `json:"title"`
	Description string   `json:"description"`
	Steps       []string `json:"steps"`
}

// notesGuideCopy identifies the two public documents and their fallback heading.
type notesGuideCopy struct {
	Index        notesGuideArticle `json:"index"`
	Assistant    notesGuideArticle `json:"assistant"`
	MissingTitle string            `json:"missingTitle"`
}

// notesGuideAssets holds links and hashed client files from a single build.
type notesGuideAssets struct {
	Manifest server.ViteSSRManifest `json:"manifest"`
	Files    map[string]string      `json:"files"`
}

// notesGuideView carries only public content into the HTML template.
type notesGuideView struct {
	notesGuideArticle
	Head     template.HTML
	Link     string
	LinkText string
}

var guideCopy = loadGuideJSON[notesGuideCopy]("guide.json")
var guideAssets = loadGuideJSON[notesGuideAssets]("guide-assets.json")
var guideDocument = template.Must(template.New("notes-guide").Parse(`<!doctype html>
<html lang="en"><head>
	<meta charset="utf-8">
	<meta name="viewport" content="width=device-width, initial-scale=1">
	{{.Head}}
</head><body><main><h1>{{.Title}}</h1>{{if .Description}}<p>{{.Description}}</p>{{end}}{{if .Steps}}<ol>{{range .Steps}}<li>{{.}}</li>{{end}}</ol>{{end}}<a href="{{.Link}}">{{.LinkText}}</a></main></body></html>`))

// loadGuideJSON reads an authored or compiled document stored in the executable.
func loadGuideJSON[T any](name string) T {
	file, err := browserFiles.ReadFile("web/notes/" + name)
	if err != nil {
		panic(err)
	}
	var result T
	if err := json.Unmarshal(file, &result); err != nil {
		panic(err)
	}
	return result
}

// serveGuide renders public guide HTML and confines the rendered 404 to the guide routes.
func (app *HTTP) serveGuide(w http.ResponseWriter, request *http.Request) {
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'self'; base-uri 'none'; frame-ancestors 'none'")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	path := strings.TrimSuffix(request.URL.EscapedPath(), "/")
	modules := []string{guideStyle}
	status := http.StatusOK
	view := notesGuideView{Link: assistantGuide, LinkText: guideCopy.Assistant.Title}
	var head server.DocumentHead
	switch path {
	case notesGuide:
		view.notesGuideArticle = guideCopy.Index
		head = publicGuideHead(view.notesGuideArticle, app.origin+notesGuide, false)
	case assistantGuide:
		view.notesGuideArticle = guideCopy.Assistant
		view.Link, view.LinkText = "/notes/assistant.html", "Open Notes assistant"
		head = publicGuideHead(view.notesGuideArticle, app.origin+assistantGuide, true)
	default:
		status = http.StatusNotFound
		view.Title = guideCopy.MissingTitle
		view.Link, view.LinkText = notesGuide, "Browse the Notes guide"
		head = server.DocumentHead{Title: view.Title, Meta: []server.HeadAttributes{{"name": "robots", "content": guideNoIndex}}}
		w.Header().Set("X-Robots-Tag", guideNoIndex)
	}
	cache := "public, max-age=300, stale-while-revalidate=3600"
	if status == http.StatusNotFound {
		cache = "no-store"
	}
	if len(view.Steps) > 0 {
		modules = append(modules, articleStyle)
	}
	w.Header().Set("Cache-Control", cache)
	server.ApplyViteSSRManifest(&head, guideAssets.Manifest, modules, server.ViteSSRManifestOptions{DisableJavaScriptPreload: true})
	view.Head = server.RenderDocumentHead(head)
	server.ServePage(w, guideDocument, status, view)
}

// serveGuideAsset serves only exact hashed CSS files contained in the client build.
func serveGuideAsset(w http.ResponseWriter, request *http.Request) {
	path := request.URL.EscapedPath()
	css, ok := guideAssets.Files[path]
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if !ok {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "Guide asset not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.Header().Set("Content-Type", "text/css; charset=utf-8")
	http.ServeContent(w, request, path, time.Time{}, strings.NewReader(css))
}

// publicGuideHead uses only authored fields and the validated application origin.
func publicGuideHead(page notesGuideArticle, canonical string, article bool) server.DocumentHead {
	pageType := "website"
	if article {
		pageType = "article"
	}
	head := server.DocumentHead{
		Title: page.Title,
		Meta: []server.HeadAttributes{
			{"name": "description", "content": page.Description},
			{"property": "og:title", "content": page.Title},
			{"property": "og:description", "content": page.Description},
			{"property": "og:type", "content": pageType},
			{"property": "og:url", "content": canonical},
		},
		Link: []server.HeadAttributes{{"rel": "canonical", "href": canonical}},
	}
	if article {
		// A string-only map always encodes as a JSON-LD object.
		data, _ := json.Marshal(map[string]string{
			"@context": "https://schema.org", "@type": "Article", "headline": page.Title,
			"description": page.Description, "mainEntityOfPage": canonical,
		})
		head.Script = []server.HeadScript{{Attributes: server.HeadAttributes{"type": "application/ld+json"}, Content: string(data)}}
	}
	return head
}
