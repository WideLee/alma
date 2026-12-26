package qqbotapi

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// BindStatus values returned by QQ Open Platform QR bind polling.
const (
	BindStatusNone      = 0
	BindStatusPending   = 1
	BindStatusCompleted = 2
	BindStatusExpired   = 3

	// DefaultBindSource identifies Alma in the QR connect URL.
	DefaultBindSource = "alma"
)

// BindTask represents an active QR code login/bind task.
type BindTask struct {
	TaskID     string
	Key        string // base64-encoded 32-byte AES-256-GCM key
	ConnectURL string
}

// BindResult is returned by PollBindResult.
type BindResult struct {
	Status     int
	AppID      string
	AppSecret  string // decrypted plaintext (only populated when Status == BindStatusCompleted)
	UserOpenID string
}

// CreateBindTask creates a QR bind task on the QQ Open Platform.
func (c *Client) CreateBindTask(ctx context.Context, source string) (*BindTask, error) {
	if strings.TrimSpace(source) == "" {
		source = DefaultBindSource
	}
	keyBytes := make([]byte, 32)
	if _, err := rand.Read(keyBytes); err != nil {
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(keyBytes)

	var resp struct {
		RetCode int    `json:"retcode"`
		Msg     string `json:"msg"`
		Data    struct {
			TaskID string `json:"task_id"`
		} `json:"data"`
	}
	if err := c.postConnectJSON(ctx, "/lite/create_bind_task", map[string]string{"key": key}, &resp); err != nil {
		return nil, err
	}
	if resp.RetCode != 0 {
		return nil, fmt.Errorf("qqbotapi: create_bind_task failed (%d): %s", resp.RetCode, resp.Msg)
	}
	if resp.Data.TaskID == "" {
		return nil, errors.New("qqbotapi: create_bind_task returned empty task_id")
	}
	connectURL := c.connectBase() + "/qqbot/openclaw/connect.html?task_id=" +
		url.QueryEscape(resp.Data.TaskID) + "&source=" + url.QueryEscape(source) + "&_wv=2"
	return &BindTask{
		TaskID:     resp.Data.TaskID,
		Key:        key,
		ConnectURL: connectURL,
	}, nil
}

// PollBindResult polls the bind task status and decrypts bot_encrypt_secret on completion.
func (c *Client) PollBindResult(ctx context.Context, taskID, key string) (*BindResult, error) {
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return nil, errors.New("qqbotapi: empty task_id")
	}
	var resp struct {
		RetCode int    `json:"retcode"`
		Msg     string `json:"msg"`
		Data    struct {
			Status           int             `json:"status"`
			BotAppID         json.RawMessage `json:"bot_appid"`
			BotEncryptSecret string          `json:"bot_encrypt_secret"`
			UserOpenID       string          `json:"user_openid"`
		} `json:"data"`
	}
	if err := c.postConnectJSON(ctx, "/lite/poll_bind_result", map[string]string{"task_id": taskID}, &resp); err != nil {
		return nil, err
	}
	if resp.RetCode != 0 {
		return nil, fmt.Errorf("qqbotapi: poll_bind_result failed (%d): %s", resp.RetCode, resp.Msg)
	}
	res := &BindResult{
		Status:     resp.Data.Status,
		AppID:      rawScalarString(resp.Data.BotAppID),
		UserOpenID: resp.Data.UserOpenID,
	}
	if res.Status == BindStatusCompleted {
		if resp.Data.BotEncryptSecret == "" {
			return nil, errors.New("qqbotapi: bind completed with empty bot_encrypt_secret")
		}
		secret, err := DecryptBindSecret(resp.Data.BotEncryptSecret, key)
		if err != nil {
			return nil, fmt.Errorf("qqbotapi: decrypt bind secret: %w", err)
		}
		res.AppSecret = secret
	}
	return res, nil
}

func (c *Client) postConnectJSON(ctx context.Context, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.connectBase()+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent())

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("qqbotapi: HTTP %d from %s", resp.StatusCode, path)
	}
	data, err := readBoundedBody(resp.Body, maxAPIResponseBytes)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

// DecryptBindSecret decrypts base64(nonce[12] || ciphertext || tag[16]) using
// a base64-encoded 32-byte AES-256-GCM key.
func DecryptBindSecret(encryptedB64, keyB64 string) (string, error) {
	key, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil {
		return "", err
	}
	if len(key) != 32 {
		return "", fmt.Errorf("invalid AES-256 key length: %d", len(key))
	}
	raw, err := base64.StdEncoding.DecodeString(encryptedB64)
	if err != nil {
		return "", err
	}
	if len(raw) < 12+16 {
		return "", errors.New("encrypted secret too short")
	}
	nonce := raw[:12]
	// Go's cipher.AEAD.Open expects ciphertext||tag directly.
	ctAndTag := raw[12:]
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	plain, err := gcm.Open(nil, nonce, ctAndTag, nil)
	if err != nil {
		return "", err
	}
	return string(plain), nil
}

func rawScalarString(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return ""
	}
	var str string
	if json.Unmarshal(raw, &str) == nil {
		return str
	}
	var num int64
	if json.Unmarshal(raw, &num) == nil {
		return strconv.FormatInt(num, 10)
	}
	return strings.Trim(s, `"`)
}
