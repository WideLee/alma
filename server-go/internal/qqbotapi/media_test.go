package qqbotapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestDetectMediaType(t *testing.T) {
	cases := map[string]int{
		"a.png":  MediaImage,
		"b.MP3":  MediaVoice,
		"c.wav":  MediaVoice,
		"d.silk": MediaVoice,
		"e.mp4":  MediaVideo,
		"f.pdf":  MediaFile,
	}
	for name, want := range cases {
		if got := DetectMediaType(name); got != want {
			t.Errorf("%s => %d want %d", name, got, want)
		}
	}
}

func TestUploadSmallBase64(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "voice.mp3")
	payload := []byte("fake-mp3-bytes")
	if err := os.WriteFile(fp, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		_, _ = w.Write([]byte(`{"file_uuid":"u1","file_info":"fi-small","ttl":3600}`))
	}))
	defer srv.Close()

	c := &Client{AppID: "1", AppSecret: "s", APIBase: srv.URL, TokenBase: srv.URL}
	res, err := c.UploadFile(context.Background(), Target{Scope: ScopeC2C, ID: "user1"}, MediaVoice, fp)
	if err != nil || res.FileInfo != "fi-small" {
		t.Fatalf("upload failed: %+v err=%v", res, err)
	}
	if int(gotBody["file_type"].(float64)) != MediaVoice {
		t.Fatalf("expected MediaVoice, got %v", gotBody["file_type"])
	}
	decoded, _ := base64.StdEncoding.DecodeString(gotBody["file_data"].(string))
	if string(decoded) != string(payload) {
		t.Fatalf("file_data mismatch: %q", string(decoded))
	}
}

func TestUploadChunkedFlow(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "big.bin")
	payload := make([]byte, 1024*5)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	if err := os.WriteFile(fp, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	var putCount, finCount atomic.Int32
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/app/getAppAccessToken":
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
		case "/v2/groups/g1/upload_prepare":
			_, _ = w.Write([]byte(`{"upload_id":"up-1","block_size":2048,"concurrency":2,"parts":[{"index":1,"presigned_url":"` + srvURL + `/put/1"},{"index":2,"presigned_url":"` + srvURL + `/put/2"},{"index":3,"presigned_url":"` + srvURL + `/put/3"}]}`))
		case "/put/1", "/put/2", "/put/3":
			putCount.Add(1)
			w.WriteHeader(http.StatusOK)
		case "/v2/groups/g1/upload_part_finish":
			finCount.Add(1)
			_, _ = w.Write([]byte(`{}`))
		case "/v2/groups/g1/files":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["upload_id"] != "up-1" {
				t.Errorf("expected upload_id=up-1, got %v", body["upload_id"])
			}
			_, _ = w.Write([]byte(`{"file_uuid":"u-big","file_info":"fi-big","ttl":86400}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	c := &Client{AppID: "1", AppSecret: "s", APIBase: srv.URL, TokenBase: srv.URL}
	res, err := c.UploadChunked(context.Background(), Target{Scope: ScopeGroup, ID: "g1"}, MediaFile, fp)
	if err != nil || res.FileInfo != "fi-big" {
		t.Fatalf("chunked upload failed: %+v err=%v", res, err)
	}
	if putCount.Load() != 3 || finCount.Load() != 3 {
		t.Fatalf("expected 3 puts & 3 finishes, got put=%d fin=%d", putCount.Load(), finCount.Load())
	}
}

func TestDownloadAttachmentSchemeAndTraversal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hello-file"))
	}))
	defer srv.Close()

	c := &Client{}
	dir := t.TempDir()
	if _, err := c.DownloadAttachment(context.Background(), "ftp://bad/file", dir, "a"); err == nil {
		t.Fatalf("expected scheme rejection")
	}
	p, err := c.DownloadAttachment(context.Background(), srv.URL+"/x", dir, "..")
	if err != nil {
		t.Fatalf("download failed: %v", err)
	}
	if filepath.Dir(p) != dir || filepath.Base(p) != "attachment" {
		t.Fatalf("expected sanitized path under %s, got %s", dir, p)
	}
}
