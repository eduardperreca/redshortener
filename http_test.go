package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// Bad input must get a 4xx, not a broken link or an error from Postgres.
func TestInputValidation(t *testing.T) {
	base, _ := url.Parse("https://sho.rt")
	h := newHandler(newLinks(t), base, "X-Test-Client")
	client := newCode() // a fresh rate limit for every run

	for _, tc := range []struct {
		name, method, path, body string
		want                     int
	}{
		{"longest expiry", "POST", "/api/links", `{"url": "https://go.dev", "expires_in": 315360000}`, http.StatusCreated},
		{"expiry too long", "POST", "/api/links", `{"url": "https://go.dev", "expires_in": 315360001}`, http.StatusBadRequest},
		// In nanoseconds, these wrap around int64 to -292 years and to 0.29s.
		{"expiry wraps negative", "POST", "/api/links", `{"url": "https://go.dev", "expires_in": 9223372037}`, http.StatusBadRequest},
		{"expiry wraps positive", "POST", "/api/links", `{"url": "https://go.dev", "expires_in": 18446744074}`, http.StatusBadRequest},
		// Postgres rejects text that is not UTF-8.
		{"patch invalid code", "PATCH", "/api/links/%ff%ff%ff", `{"url": "https://go.dev"}`, http.StatusNotFound},
		{"delete invalid code", "DELETE", "/api/links/%ff%ff%ff", "", http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			r.Header.Set("X-Test-Client", client)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Errorf("got %d %s, want %d", w.Code, strings.TrimSpace(w.Body.String()), tc.want)
			}
		})
	}
}
