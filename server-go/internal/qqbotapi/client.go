// Package qqbotapi is a zero-dependency Go SDK for the Tencent QQ Bot Open
// Platform API v2 (https://bot.q.qq.com/wiki/develop/api-v2/).
//
// It depends only on the Go standard library and github.com/coder/websocket,
// with zero imports from Alma internals, so it can be embedded cleanly or
// extracted back to a standalone module (e.g. tencent-connect/botgo).
package qqbotapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultAPIBase is the QQ Bot OpenAPI v2 host.
	DefaultAPIBase = "https://api.sgroup.qq.com"
	// DefaultTokenBase is the OAuth2 app access token host.
	DefaultTokenBase = "https://bots.qq.com"
	// DefaultConnectBase is the QQ Open Platform QR bind host.
	DefaultConnectBase = "https://q.qq.com"

	// ScopeC2C identifies a one-to-one private chat.
	ScopeC2C = "c2c"
	// ScopeGroup identifies a QQ group chat.
	ScopeGroup = "group"

	maxAPIResponseBytes = 4 << 20
	tokenRefreshMargin  = 5 * time.Minute
	// DefaultGatewayTTL is how long a fetched /gateway URL is cached.
	DefaultGatewayTTL = 24 * time.Hour
	// DefaultUserAgent identifies Alma QQBot requests to QQ Open Platform.
	DefaultUserAgent = "Alma/1.0 QQBot/1.0"
)

// Target identifies a C2C user or a QQ group.
type Target struct {
	Scope string // ScopeC2C or ScopeGroup
	ID    string // user_openid or group_openid
}

// IsGroup reports whether the target is a group chat.
func (t Target) IsGroup() bool { return t.Scope == ScopeGroup }

// ChatID returns the canonical prefixed identifier ("c2c:<id>" or "group:<id>").
func (t Target) ChatID() string { return FormatChatID(t.Scope, t.ID) }

// FormatChatID formats a scope and openid into a canonical chat id.
func FormatChatID(scope, id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	if scope == ScopeGroup {
		return "group:" + id
	}
	return "c2c:" + id
}

// ParseChatID parses a prefixed chat id ("c2c:<id>" or "group:<id>").
// Bare ids without a prefix are rejected as ambiguous unless defaulted by caller.
func ParseChatID(chatID string) (Target, error) {
	chatID = strings.TrimSpace(chatID)
	switch {
	case strings.HasPrefix(chatID, "c2c:"):
		id := strings.TrimSpace(strings.TrimPrefix(chatID, "c2c:"))
		if id == "" {
			return Target{}, errors.New("qqbotapi: empty c2c openid")
		}
		return Target{Scope: ScopeC2C, ID: id}, nil
	case strings.HasPrefix(chatID, "group:"):
		id := strings.TrimSpace(strings.TrimPrefix(chatID, "group:"))
		if id == "" {
			return Target{}, errors.New("qqbotapi: empty group openid")
		}
		return Target{Scope: ScopeGroup, ID: id}, nil
	default:
		return Target{}, fmt.Errorf("qqbotapi: chatId must start with c2c: or group: (got %q)", chatID)
	}
}

// APIError is a structured error returned by the QQ Bot OpenAPI.
type APIError struct {
	Status  int
	Path    string
	Code    int
	Message string
}

func (e *APIError) Error() string {
	msg := e.Message
	if msg == "" {
		msg = http.StatusText(e.Status)
	}
	if e.Code != 0 {
		return fmt.Sprintf("QQBot API %d (code %d) on %s: %s", e.Status, e.Code, e.Path, msg)
	}
	return fmt.Sprintf("QQBot API %d on %s: %s", e.Status, e.Path, msg)
}

// IsRateLimit reports whether the error represents a rate limit (HTTP 429,
// code 50002, or gateway frequency limit code 100017).
func (e *APIError) IsRateLimit() bool {
	return e.Status == http.StatusTooManyRequests || e.Code == 50002 || e.Code == 100017
}

// Client is a QQ Bot OpenAPI v2 HTTP client with automatic access token and
// gateway URL caching.
type Client struct {
	AppID       string
	AppSecret   string
	HTTP        *http.Client
	APIBase     string // "": DefaultAPIBase
	TokenBase   string // "": DefaultTokenBase
	ConnectBase string // "": DefaultConnectBase
	UserAgent   string
	GatewayTTL          time.Duration // <=0: DefaultGatewayTTL
	OnGateway           func(url string)
	OnGatewayInvalidate func(oldURL string)
	Now                 func() time.Time
	Logf        func(string, ...any)

	mu         sync.Mutex
	refreshMu  sync.Mutex // serializes token fetches (prevents thundering herd)
	gwMu       sync.Mutex // serializes /gateway fetches
	token      string
	expires    time.Time
	gatewayURL string
	gatewayExp time.Time
}

var defaultHTTPClient = &http.Client{Timeout: 60 * time.Second}

func (c *Client) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return defaultHTTPClient
}

func (c *Client) logf(format string, args ...any) {
	if c.Logf != nil {
		c.Logf(format, args...)
	}
}

func baseURL(v, def string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return def
	}
	return strings.TrimRight(v, "/")
}

func (c *Client) apiBase() string     { return baseURL(c.APIBase, DefaultAPIBase) }
func (c *Client) tokenBase() string   { return baseURL(c.TokenBase, DefaultTokenBase) }
func (c *Client) connectBase() string { return baseURL(c.ConnectBase, DefaultConnectBase) }

func (c *Client) userAgent() string {
	if c.UserAgent != "" {
		return c.UserAgent
	}
	return DefaultUserAgent
}

func (c *Client) gatewayTTL() time.Duration {
	if c.GatewayTTL > 0 {
		return c.GatewayTTL
	}
	return DefaultGatewayTTL
}

type flexInt64 int64

func (f *flexInt64) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" {
		*f = 0
		return nil
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return err
	}
	*f = flexInt64(v)
	return nil
}

// Token returns a cached OAuth2 app access token, refreshing it before expiry.
func (c *Client) Token(ctx context.Context) (string, error) {
	c.mu.Lock()
	if c.token != "" && c.now().Before(c.expires) {
		tok := c.token
		c.mu.Unlock()
		return tok, nil
	}
	c.mu.Unlock()

	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	// Re-check after acquiring refreshMu so concurrent callers reuse the fetched token.
	c.mu.Lock()
	if c.token != "" && c.now().Before(c.expires) {
		tok := c.token
		c.mu.Unlock()
		return tok, nil
	}
	c.mu.Unlock()

	if strings.TrimSpace(c.AppID) == "" || strings.TrimSpace(c.AppSecret) == "" {
		return "", errors.New("qqbotapi: AppID and AppSecret are required")
	}

	reqBody, err := json.Marshal(map[string]string{
		"appId":        strings.TrimSpace(c.AppID),
		"clientSecret": strings.TrimSpace(c.AppSecret),
	})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.tokenBase()+"/app/getAppAccessToken", bytes.NewReader(reqBody))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", c.userAgent())

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := readBoundedBody(resp.Body, maxAPIResponseBytes)
	if err != nil {
		return "", err
	}

	var out struct {
		AccessToken string    `json:"access_token"`
		ExpiresIn   flexInt64 `json:"expires_in"`
		Code        int       `json:"code"`
		Message     string    `json:"message"`
	}
	_ = json.Unmarshal(raw, &out)
	if resp.StatusCode/100 != 2 || out.Code != 0 {
		return "", &APIError{
			Status:  resp.StatusCode,
			Path:    "/app/getAppAccessToken",
			Code:    out.Code,
			Message: out.Message,
		}
	}
	if out.AccessToken == "" {
		return "", errors.New("qqbotapi: empty access_token in response")
	}

	life := time.Duration(out.ExpiresIn) * time.Second
	if life <= 0 {
		life = 2 * time.Hour
	}
	margin := tokenRefreshMargin
	if life <= margin {
		margin = life / 4
	}

	c.mu.Lock()
	c.token = out.AccessToken
	c.expires = c.now().Add(life - margin)
	c.mu.Unlock()
	return out.AccessToken, nil
}

// InvalidateToken clears the cached token so the next request fetches a fresh one.
func (c *Client) InvalidateToken() {
	c.mu.Lock()
	c.token = ""
	c.expires = time.Time{}
	c.mu.Unlock()
}

func (c *Client) invalidateTokenIf(old string) {
	c.mu.Lock()
	if c.token == old {
		c.token = ""
		c.expires = time.Time{}
	}
	c.mu.Unlock()
}

func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("qqbotapi: response exceeds %d bytes", limit)
	}
	return data, nil
}

// Call executes an authenticated JSON request against the QQ Bot OpenAPI.
func (c *Client) Call(ctx context.Context, method, path string, body, out any) error {
	tok, err := c.Token(ctx)
	if err != nil {
		return err
	}
	err = c.callWithToken(ctx, tok, method, path, body, out)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Status == http.StatusUnauthorized {
		c.invalidateTokenIf(tok)
		tok2, err2 := c.Token(ctx)
		if err2 != nil {
			return err2
		}
		return c.callWithToken(ctx, tok2, method, path, body, out)
	}
	return err
}

func (c *Client) callWithToken(ctx context.Context, token, method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(raw)
	}
	u := c.apiBase() + path
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "QQBot "+token)
	req.Header.Set("User-Agent", c.userAgent())

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := readBoundedBody(resp.Body, maxAPIResponseBytes)
	if err != nil {
		return err
	}

	if resp.StatusCode/100 != 2 {
		var e struct {
			Code    int    `json:"code"`
			ErrCode int    `json:"err_code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(raw, &e)
		code := e.Code
		if code == 0 {
			code = e.ErrCode
		}
		return &APIError{
			Status:  resp.StatusCode,
			Path:    path,
			Code:    code,
			Message: e.Message,
		}
	}

	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("qqbotapi: decode response for %s: %w", path, err)
		}
	}
	return nil
}

// SetGatewayURL seeds the cached WebSocket gateway URL with GatewayTTL.
func (c *Client) SetGatewayURL(u string) {
	c.SetGatewayURLWithExpiry(u, c.now().Add(c.gatewayTTL()))
}

// SetGatewayURLWithExpiry seeds the cached WebSocket gateway URL preserving an
// existing expiry timestamp (avoiding infinite TTL extension across restarts).
func (c *Client) SetGatewayURLWithExpiry(u string, exp time.Time) {
	u = strings.TrimSpace(u)
	if u == "" || !c.now().Before(exp) {
		return
	}
	c.mu.Lock()
	c.gatewayURL = u
	c.gatewayExp = exp
	c.mu.Unlock()
}

// InvalidateGateway clears the cached gateway URL.
func (c *Client) InvalidateGateway() {
	c.mu.Lock()
	old := c.gatewayURL
	c.gatewayURL = ""
	c.gatewayExp = time.Time{}
	cb := c.OnGatewayInvalidate
	c.mu.Unlock()
	if old != "" && cb != nil {
		cb(old)
	}
}

// InvalidateGatewayIf clears the cached gateway URL only if it matches old.
func (c *Client) InvalidateGatewayIf(old string) {
	c.mu.Lock()
	matched := c.gatewayURL == old && old != ""
	if matched {
		c.gatewayURL = ""
		c.gatewayExp = time.Time{}
	}
	cb := c.OnGatewayInvalidate
	c.mu.Unlock()
	if matched && cb != nil {
		cb(old)
	}
}

// GetGateway retrieves the WebSocket gateway URL, reusing a cached value for
// GatewayTTL (default 24h) to avoid hitting QQ's /gateway rate limit (100017).
func (c *Client) GetGateway(ctx context.Context) (string, error) {
	c.mu.Lock()
	if c.gatewayURL != "" && c.now().Before(c.gatewayExp) {
		u := c.gatewayURL
		c.mu.Unlock()
		return u, nil
	}
	c.mu.Unlock()

	c.gwMu.Lock()
	defer c.gwMu.Unlock()
	c.mu.Lock()
	if c.gatewayURL != "" && c.now().Before(c.gatewayExp) {
		u := c.gatewayURL
		c.mu.Unlock()
		return u, nil
	}
	c.mu.Unlock()

	var out struct {
		URL string `json:"url"`
	}
	if err := c.Call(ctx, http.MethodGet, "/gateway", nil, &out); err != nil {
		return "", err
	}
	if out.URL == "" {
		return "", errors.New("qqbotapi: empty gateway url")
	}
	c.mu.Lock()
	c.gatewayURL = out.URL
	c.gatewayExp = c.now().Add(c.gatewayTTL())
	onGW := c.OnGateway
	c.mu.Unlock()
	if onGW != nil {
		onGW(out.URL)
	}
	return out.URL, nil
}

func validateTarget(t Target) (string, string, error) {
	id := strings.TrimSpace(t.ID)
	if id == "" {
		return "", "", errors.New("qqbotapi: empty target openid")
	}
	switch t.Scope {
	case ScopeC2C:
		return "users", url.PathEscape(id), nil
	case ScopeGroup:
		return "groups", url.PathEscape(id), nil
	default:
		return "", "", fmt.Errorf("qqbotapi: invalid target scope %q", t.Scope)
	}
}

func messagePathE(t Target) (string, error) {
	seg, id, err := validateTarget(t)
	if err != nil {
		return "", err
	}
	return "/v2/" + seg + "/" + id + "/messages", nil
}

func mediaUploadPathE(t Target) (string, error) {
	seg, id, err := validateTarget(t)
	if err != nil {
		return "", err
	}
	return "/v2/" + seg + "/" + id + "/files", nil
}

func uploadPreparePathE(t Target) (string, error) {
	seg, id, err := validateTarget(t)
	if err != nil {
		return "", err
	}
	return "/v2/" + seg + "/" + id + "/upload_prepare", nil
}

func uploadPartFinishPathE(t Target) (string, error) {
	seg, id, err := validateTarget(t)
	if err != nil {
		return "", err
	}
	return "/v2/" + seg + "/" + id + "/upload_part_finish", nil
}
