package fe_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cocok/cocok/fe"
)

// TestEmbeddedAssetsServed memastikan seluruh berkas statis FE (HTML, CSS, JS)
// tersemat dalam binary dan disajikan dengan status 200 OK tanpa ketergantungan eksternal.
func TestEmbeddedAssetsServed(t *testing.T) {
	h := fe.Handler()

	paths := []struct {
		path    string
		contain string
	}{
		{"/", "COCOK"},
		{"/styles.css", "--bg-canvas"},
		{"/mock.js", "COCOK_MOCK"},
		{"/api.js", "COCOK_API"},
		{"/app.js", "probeLiveGateway"},
	}

	for _, tc := range paths {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s expected 200, got %d", tc.path, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), tc.contain) {
			t.Fatalf("GET %s body missing expected token %q", tc.path, tc.contain)
		}
	}
}
