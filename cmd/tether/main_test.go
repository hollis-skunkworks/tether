package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReattachProxyRoute(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /session-mcp/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture" || r.PathValue("id") != "seat.1" || r.URL.Query().Get("cursor") != "next" {
			t.Error("proxy credentials, session ID or query changed in forwarding")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /mcp", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	handler := reattachProxyRoute(mux)
	for path, want := range map[string]int{
		"/mcp/s/seat.1?cursor=next":       http.StatusNoContent,
		"/session-mcp/seat.1?cursor=next": http.StatusNoContent,
		"/mcp/s/seat.1/extras":            http.StatusNotFound,
		"/mcp":                            http.StatusAccepted,
	} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer fixture")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != want {
			t.Errorf("%s returned %d, want %d", path, response.Code, want)
		}
	}
}
