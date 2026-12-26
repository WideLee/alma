package qqbotapi

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func encryptForTest(t *testing.T, plain, keyB64 string) string {
	t.Helper()
	key, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := []byte("123456789012")
	ct := gcm.Seal(nil, nonce, []byte(plain), nil)
	return base64.StdEncoding.EncodeToString(append(nonce, ct...))
}

func TestConnectorCreateAndPoll(t *testing.T) {
	var savedKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/lite/create_bind_task":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			savedKey = body["key"]
			_, _ = w.Write([]byte(`{"retcode":0,"data":{"task_id":"task-123"}}`))
		case "/lite/poll_bind_result":
			enc := encryptForTest(t, "my-secret-value", savedKey)
			_, _ = w.Write([]byte(`{"retcode":0,"data":{"status":2,"bot_appid":102030,"bot_encrypt_secret":"` + enc + `","user_openid":"OWNER_OPENID"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := &Client{ConnectBase: srv.URL}
	task, err := c.CreateBindTask(context.Background(), "alma")
	if err != nil {
		t.Fatalf("CreateBindTask failed: %v", err)
	}
	if !strings.Contains(task.ConnectURL, "source=alma") || !strings.Contains(task.ConnectURL, "task_id=task-123") {
		t.Fatalf("unexpected connect url: %q", task.ConnectURL)
	}
	res, err := c.PollBindResult(context.Background(), task.TaskID, task.Key)
	if err != nil {
		t.Fatalf("PollBindResult failed: %v", err)
	}
	if res.Status != BindStatusCompleted || res.AppID != "102030" || res.AppSecret != "my-secret-value" || res.UserOpenID != "OWNER_OPENID" {
		t.Fatalf("unexpected bind result: %+v", res)
	}
}
