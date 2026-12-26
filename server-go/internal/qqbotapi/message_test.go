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

func TestReplyLimiter(t *testing.T) {
	now := time.Now()
	rl := NewReplyLimiter(2, 10*time.Minute, 2)
	rl.now = func() time.Time { return now }

	if id, seq := rl.Next("m1"); id != "m1" || seq != 1 {
		t.Fatalf("1st: %q %d", id, seq)
	}
	if id, seq := rl.Next("m1"); id != "m1" || seq != 2 {
		t.Fatalf("2nd: %q %d", id, seq)
	}
	// Limit reached -> degrade to proactive send (empty msg_id).
	if id, _ := rl.Next("m1"); id != "" {
		t.Fatalf("expected proactive fallback after limit, got %q", id)
	}
	// TTL expired.
	if id, seq := rl.Next("m2"); id != "m2" || seq != 1 {
		t.Fatalf("m2 1st: %q %d", id, seq)
	}
	now = now.Add(11 * time.Minute)
	if id, _ := rl.Next("m2"); id != "" {
		t.Fatalf("expected proactive fallback after TTL, got %q", id)
	}
}

func TestSendMarkdownFallbackPlain(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		n := calls.Add(1)
		if n == 1 {
			if int(body["msg_type"].(float64)) != MsgTypeMarkdown {
				t.Errorf("expected msg_type=2 first")
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":50056,"message":"markdown not allowed"}`))
			return
		}
		if int(body["msg_type"].(float64)) != MsgTypeText {
			t.Errorf("expected fallback msg_type=0, got %v", body["msg_type"])
		}
		_, _ = w.Write([]byte(`{"id":"ok-plain"}`))
	}))
	defer srv.Close()

	c := &Client{AppID: "1", AppSecret: "s", APIBase: srv.URL, TokenBase: srv.URL}
	resp, err := c.SendMarkdown(context.Background(), Target{Scope: ScopeC2C, ID: "u1"}, "**hi**", SendOptions{
		MsgID:         "m1",
		MsgSeq:        1,
		FallbackPlain: true,
	})
	if err != nil || resp.ID != "ok-plain" {
		t.Fatalf("fallback failed: resp=%+v err=%v", resp, err)
	}
}
