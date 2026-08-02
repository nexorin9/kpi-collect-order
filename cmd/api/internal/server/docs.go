package server

import (
	_ "embed"
	"net/http"
)

// swaggerHTML is the bundled Swagger UI page.  It points the UI at our
// own /openapi.json so the contract lives next to the code.  The CDN
// is unpkg.com's pinned Swagger UI 5.x bundle; for air-gapped hospital
// environments, T34 documents replacing this with an offline copy.
//
//go:embed swagger_ui.html
var swaggerHTML string

// handleDocs returns the Swagger UI page.  /openapi.json is fetched
// from the same origin, so the curl smoke test "GET /docs → 200" is
// sufficient evidence the UI shell is wired.
func (s *Server) handleDocs(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(swaggerHTML))
}