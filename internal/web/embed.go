// Package web embeds the standalone static Web UI into the COCOK binary (FR-09).
package web

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed index.html
var assets embed.FS

// Handler returns an http.Handler serving the embedded static Web UI.
func Handler() http.Handler {
	sub, _ := fs.Sub(assets, ".")
	return http.FileServer(http.FS(sub))
}
