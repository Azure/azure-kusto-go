// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package testutil

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// MetadataHandler keeps unauthenticated cloud discovery separate from service assertions.
func MetadataHandler(t testing.TB, next http.Handler) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/rest/auth/metadata" {
			if r.Method != http.MethodGet || r.Header.Get("Authorization") != "" {
				t.Errorf("auth metadata request must be an unauthenticated GET: %s %s", r.Method, r.URL)
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// NewServer provides cloud discovery for an unauthenticated HTTP Kusto fixture.
func NewServer(t testing.TB, handler http.Handler) *httptest.Server {
	t.Helper()
	return httptest.NewServer(MetadataHandler(t, handler))
}

// NewTLSServer provides cloud discovery for an authenticated Kusto fixture.
func NewTLSServer(t testing.TB, handler http.Handler) *httptest.Server {
	t.Helper()
	return httptest.NewTLSServer(MetadataHandler(t, handler))
}
