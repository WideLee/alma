package qqbotapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestSafeSplitMarkdown(t *testing.T) {
	now, hold := SafeSplitMarkdown("line1\nline2")
	if now != "line1\nline2" || hold != "" {
		t.Fatalf("balanced failed: %q / %q", now, hold)
	}
	now, hold = SafeSplitMarkdown("line1\n[link](https://ex")
	if now != "line1\n" || hold != "[link](https://ex" {
		t.Fatalf("unbalanced trailing line failed: %q / %q", now, hold)
	}
	now, hold = SafeSplitMarkdown("only [open")
	if now != "" || hold != "only [open" {
		t.Fatalf("single unbalanced line failed: %q / %q", now, hold)
	}
}

func TestStreamSessionIncremental(t *testing.T) {
	var mu sync.Mutex
	var got []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		got = append(got, body)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"id":"stream-99","ext_info":{"ref_idx":"ridx-1"}}`))
	}))
	defer srv.Close()

	c := &Client{AppID: "1", AppSecret: "s", APIBase: srv.URL, TokenBase: srv.URL}
	s := c.NewStreamSession("u1", "in-msg-1", 3, 300*time.Millisecond)
	ctx := context.Background()

	s.Append(ctx, "hello\n[broken")
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush 1 failed: %v", err)
	}
	s.Append(ctx, "](https://ok)")
	kb := &InlineKeyboard{Content: &CustomKeyboard{Rows: []*KeyboardRow{{Buttons: []*KeyboardButton{{ID: "b1", RenderData: ButtonRenderData{Label: "OK"}, Action: ButtonActionConfig{Type: 1, Data: "d"}}}}}}}
	if err := s.Finish(ctx, kb); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("expected 2 chunks, got %d: %+v", len(got), got)
	}
	st0 := got[0]["stream"].(map[string]any)
	if int(st0["index"].(float64)) != 0 || int(st0["state"].(float64)) != StreamStateGenerating {
		t.Fatalf("chunk 0 stream unexpected: %+v", st0)
	}
	if _, hasKB := got[0]["keyboard"]; hasKB {
		t.Fatalf("non-final chunk must not carry keyboard")
	}
	st1 := got[1]["stream"].(map[string]any)
	if int(st1["index"].(float64)) != 1 || int(st1["state"].(float64)) != StreamStateEnd || st1["id"].(string) != "stream-99" {
		t.Fatalf("chunk 1 stream unexpected: %+v", st1)
	}
	if _, hasKB := got[1]["keyboard"]; !hasKB {
		t.Fatalf("final chunk expected keyboard")
	}
	if got[0]["markdown"].(map[string]any)["content"].(string)+got[1]["markdown"].(map[string]any)["content"].(string) != "hello\n[broken](https://ok)" {
		t.Fatalf("reconstructed text mismatch")
	}
}

func TestStreamSessionAbort(t *testing.T) {
	var states []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		var body struct {
			Stream StreamField `json:"stream"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		states = append(states, int(body.Stream.State))
		_, _ = w.Write([]byte(`{"id":"st-1"}`))
	}))
	defer srv.Close()

	c := &Client{AppID: "1", AppSecret: "s", APIBase: srv.URL, TokenBase: srv.URL}
	s := c.NewStreamSession("u1", "m1", 1, 300*time.Millisecond)
	s.Append(context.Background(), "partial")
	_ = s.Flush(context.Background())
	_ = s.Abort(context.Background())

	if len(states) != 2 || states[0] != StreamStateGenerating || states[1] != StreamStateForceEnd {
		t.Fatalf("unexpected states: %+v", states)
	}
}
