package qqbotapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseAndFormatChatID(t *testing.T) {
	if got := FormatChatID(ScopeC2C, "ABC"); got != "c2c:ABC" {
		t.Fatalf("FormatChatID c2c = %q", got)
	}
	if got := FormatChatID(ScopeGroup, "XYZ"); got != "group:XYZ" {
		t.Fatalf("FormatChatID group = %q", got)
	}
	tgt, err := ParseChatID("c2c:USER1")
	if err != nil || tgt.Scope != ScopeC2C || tgt.ID != "USER1" || tgt.IsGroup() {
		t.Fatalf("ParseChatID c2c failed: %+v err=%v", tgt, err)
	}
	tgt, err = ParseChatID("group:GRP1")
	if err != nil || tgt.Scope != ScopeGroup || tgt.ID != "GRP1" || !tgt.IsGroup() {
		t.Fatalf("ParseChatID group failed: %+v err=%v", tgt, err)
	}
	for _, bad := range []string{"", "bareopenid", "c2c:", "group:   ", "guild:123"} {
		if _, err := ParseChatID(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestTokenCacheRefreshAnd401Retry(t *testing.T) {
	var tokenCalls atomic.Int32
	var apiCalls atomic.Int32
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)

	tokSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := tokenCalls.Add(1)
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["appId"] != "1001" || body["clientSecret"] != "sec" {
			t.Errorf("unexpected token req: %+v", body)
		}
		// Alternate string and numeric expires_in to verify flexInt64.
		if n == 1 {
			_, _ = w.Write([]byte(`{"access_token":"tok1","expires_in":"7200"}`))
		} else {
			_, _ = w.Write([]byte(`{"access_token":"tok2","expires_in":7200}`))
		}
	}))
	defer tokSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := apiCalls.Add(1)
		auth := r.Header.Get("Authorization")
		if n == 1 && auth == "QQBot tok1" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":11244,"message":"expired"}`))
			return
		}
		if auth != "QQBot tok2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"url":"wss://gw.example/ws"}`))
	}))
	defer apiSrv.Close()

	c := &Client{
		AppID:     "1001",
		AppSecret: "sec",
		TokenBase: tokSrv.URL,
		APIBase:   apiSrv.URL,
		Now:       func() time.Time { return now },
	}
	gw, err := c.GetGateway(context.Background())
	if err != nil {
		t.Fatalf("GetGateway failed: %v", err)
	}
	if gw != "wss://gw.example/ws" {
		t.Fatalf("unexpected gw url: %q", gw)
	}
	if tokenCalls.Load() != 2 {
		t.Fatalf("expected 2 token fetches after 401 retry, got %d", tokenCalls.Load())
	}
	// Cached call should reuse tok2.
	if _, err := c.GetGateway(context.Background()); err != nil {
		t.Fatalf("second GetGateway failed: %v", err)
	}
	if tokenCalls.Load() != 2 {
		t.Fatalf("expected cached token reuse, got %d calls", tokenCalls.Load())
	}
}

func TestTokenConcurrentNoStampede(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(30 * time.Millisecond)
		_, _ = w.Write([]byte(`{"access_token":"single","expires_in":7200}`))
	}))
	defer srv.Close()

	c := &Client{AppID: "1", AppSecret: "s", TokenBase: srv.URL}
	done := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() {
			_, err := c.Token(context.Background())
			done <- err
		}()
	}
	for i := 0; i < 8; i++ {
		if err := <-done; err != nil {
			t.Fatalf("Token failed: %v", err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 token fetch under concurrency, got %d", calls.Load())
	}
}
