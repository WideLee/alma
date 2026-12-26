// Package qqbot is Alma's native QQ Bot channel, built on top of the pure
// zero-dependency qqbotapi SDK. It supports:
//   - Outbound WebSocket Gateway (no public callback URL needed)
//   - In-app QR code bind (source="alma") & manual AppID/AppSecret credentials
//   - C2C private chat, group @-mention, and group non-@ (GROUP_MESSAGE_CREATE)
//   - C2C native incremental markdown streaming + bracket-safe chunking
//   - Local file upload (Base64 file_data <=5MB, 4-step chunked >5MB)
//   - Voice inbound via asr_refer_text + outbound direct .mp3/.wav/.silk upload
//   - Interactive Tool Approval & AskUserQuestion via QQ Inline Keyboards
//   - Allowlist + blocked chips, workspace bindings, chanbind, /continue, cron, `alma send`
package qqbot

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/yetone/alma/server-go/internal/chanbind"
	"github.com/yetone/alma/server-go/internal/cloudstt"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/qqbotapi"
	"github.com/yetone/alma/server-go/internal/qrpng"
	"github.com/yetone/alma/server-go/internal/toolapproval"
	"github.com/yetone/alma/server-go/internal/userquestion"
)

// Platform is the channel's canonical name across Alma.
const Platform = "qqbot"

// Group is the route group name.
const Group = "qqbot"

const (
	blockedMax     = 10
	qrPollInterval = 2 * time.Second
	qrMaxWait      = 5 * time.Minute
	turnMax        = 60 * time.Minute
	maxReplyChars  = 30000
)

// Config wires the QQBot service into server-go.
type Config struct {
	DB       func() *sql.DB
	Settings func(context.Context) (*jsonx.Object, error)
	// SaveSettings persists a settings mutation and broadcasts settings_updated.
	SaveSettings func(ctx context.Context, patch func(*jsonx.Object) error) error
	DataDir      string
	WSURL        func() string
	HTTP         func() *http.Client
	Logf         func(string, ...any)
	Now          func() time.Time
	// Optional multi-bot bindings, watchdog, STT fallback, and interactive dispatchers.
	Generating      func(threadID string) bool
	STT             *cloudstt.Service
	ResolveGroupBot func(ctx context.Context, platform, chatID, text string) (botID, model, badge string, ok bool)
	BoundChannel    chanbind.Resolver
	Approvals       *toolapproval.Dispatcher
	Questions       *userquestion.Dispatcher
	// Optional endpoint overrides for tests and custom User-Agent.
	APIBase     string
	TokenBase   string
	ConnectBase string
	UserAgent   string
	BindSource  string
	Backoff     time.Duration
	QRPoll      time.Duration
}

// Settings represents settings.qqbot.
type Settings struct {
	Enabled             bool
	AppID               string
	ClientSecret        string
	DefaultModel        string
	Streaming           bool
	MarkdownSupport     bool
	RequireMention      bool
	InteractiveApproval bool
	AllowlistOnly       bool
	AllowedUserIDs      []string
	AllowedChatIDs      []string
	NoMentionChatIDs    []string
}

// ReadSettings parses settings.qqbot with safe defaults.
func ReadSettings(st *jsonx.Object) Settings {
	d := sub(st, Platform)
	if d == nil {
		return Settings{
			Streaming:           true,
			MarkdownSupport:     true,
			RequireMention:      true,
			InteractiveApproval: true,
		}
	}
	boolOr := func(key string, def bool) bool {
		v, ok := d.Get(key)
		if !ok || v == nil {
			return def
		}
		return jsonx.Truthy(v)
	}
	return Settings{
		Enabled:             jsonx.Truthy(d.Val("enabled")),
		AppID:               strings.TrimSpace(str(d.Val("appId"))),
		ClientSecret:        strings.TrimSpace(str(d.Val("clientSecret"))),
		DefaultModel:        strings.TrimSpace(str(d.Val("defaultModel"))),
		Streaming:           boolOr("streaming", true),
		MarkdownSupport:     boolOr("markdownSupport", true),
		RequireMention:      boolOr("requireMention", true),
		InteractiveApproval: boolOr("interactiveApproval", true),
		AllowlistOnly:       jsonx.Truthy(d.Val("allowlistOnly")),
		AllowedUserIDs:      idList(d.Val("allowedUserIds")),
		AllowedChatIDs:      idList(d.Val("allowedChatIds")),
		NoMentionChatIDs:    idList(d.Val("noMentionChatIds")),
	}
}

func idList(v any) []string {
	var out []string
	switch x := v.(type) {
	case []any:
		for _, e := range x {
			if u := strings.TrimSpace(str(e)); u != "" {
				out = append(out, u)
			}
		}
	case []string:
		for _, e := range x {
			if u := strings.TrimSpace(e); u != "" {
				out = append(out, u)
			}
		}
	case string:
		for _, u := range strings.FieldsFunc(x, func(r rune) bool {
			return r == ',' || r == '，' || r == '\n' || r == ' '
		}) {
			if u = strings.TrimSpace(u); u != "" {
				out = append(out, u)
			}
		}
	}
	return out
}

func sub(o *jsonx.Object, k string) *jsonx.Object {
	if o == nil {
		return nil
	}
	v, _ := jsonx.AsObject(o.Val(k))
	return v
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func obj(kv ...any) *jsonx.Object {
	o := jsonx.NewObject()
	for i := 0; i+1 < len(kv); i += 2 {
		o.Set(kv[i].(string), kv[i+1])
	}
	return o
}

type gwCacheEntry struct {
	url string
	exp time.Time
}

// Service owns the running QQBot bridge and QR bind state machine.
type Service struct {
	cfg     Config
	life    sync.Mutex
	mu      sync.Mutex
	closed  bool
	b       *bridge
	blocked []*jsonx.Object

	gwMu    sync.Mutex
	gwCache map[string]gwCacheEntry

	qrMu     sync.Mutex
	qrPhase  string // idle | waiting | saving | completed | expired | failed
	qrURL    string
	qrData   string
	qrErr    string
	qrCancel context.CancelFunc
	qrGen    uint64
}

// New constructs a QQBot Service. Call Boot() to start it.
func New(cfg Config) *Service {
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if cfg.HTTP == nil {
		cfg.HTTP = func() *http.Client { return http.DefaultClient }
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.BindSource == "" {
		cfg.BindSource = qqbotapi.DefaultBindSource
	}
	if cfg.QRPoll <= 0 {
		cfg.QRPoll = qrPollInterval
	}
	return &Service{cfg: cfg, qrPhase: "idle"}
}

func (s *Service) gwCacheKey(appID string) string {
	base := strings.TrimRight(strings.TrimSpace(s.cfg.APIBase), "/")
	if base == "" {
		base = qqbotapi.DefaultAPIBase
	}
	return base + "|" + strings.TrimSpace(appID)
}

func (s *Service) cachedGateway(appID string) string {
	u, _ := s.cachedGatewayEntry(appID)
	return u
}

func (s *Service) cachedGatewayEntry(appID string) (string, time.Time) {
	if strings.TrimSpace(appID) == "" {
		return "", time.Time{}
	}
	s.gwMu.Lock()
	defer s.gwMu.Unlock()
	e, ok := s.gwCache[s.gwCacheKey(appID)]
	if !ok || e.url == "" || !s.cfg.Now().Before(e.exp) {
		return "", time.Time{}
	}
	return e.url, e.exp
}

func (s *Service) deleteGateway(appID, old string) {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(old) == "" {
		return
	}
	key := s.gwCacheKey(appID)
	s.gwMu.Lock()
	if e, ok := s.gwCache[key]; ok && e.url == old {
		delete(s.gwCache, key)
	}
	s.gwMu.Unlock()
}

func (s *Service) storeGateway(appID, url string) {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(url) == "" {
		return
	}
	s.gwMu.Lock()
	if s.gwCache == nil {
		s.gwCache = map[string]gwCacheEntry{}
	}
	s.gwCache[s.gwCacheKey(appID)] = gwCacheEntry{
		url: url,
		exp: s.cfg.Now().Add(qqbotapi.DefaultGatewayTTL),
	}
	s.gwMu.Unlock()
}

func (s *Service) newAPI(appID, secret string) *qqbotapi.Client {
	id := strings.TrimSpace(appID)
	c := &qqbotapi.Client{
		AppID:       id,
		AppSecret:   strings.TrimSpace(secret),
		HTTP:        s.cfg.HTTP(),
		APIBase:     s.cfg.APIBase,
		TokenBase:   s.cfg.TokenBase,
		ConnectBase: s.cfg.ConnectBase,
		UserAgent:   s.cfg.UserAgent,
		Now:         s.cfg.Now,
		Logf:        s.cfg.Logf,
	}
	if cached, exp := s.cachedGatewayEntry(id); cached != "" {
		c.SetGatewayURLWithExpiry(cached, exp)
	}
	if id != "" {
		c.OnGateway = func(u string) {
			s.storeGateway(id, u)
		}
		c.OnGatewayInvalidate = func(old string) {
			s.deleteGateway(id, old)
		}
	}
	return c
}

func (s *Service) settings(ctx context.Context) *jsonx.Object {
	if s.cfg.Settings == nil {
		return jsonx.NewObject()
	}
	o, err := s.cfg.Settings(ctx)
	if err != nil || o == nil {
		return jsonx.NewObject()
	}
	return o
}

// InteractiveEnabled reports whether QQBot interactive approval/question buttons
// are currently active. Checking the live bridge prevents threads from hanging
// if the bot is stopped or disabled.
func (s *Service) InteractiveEnabled() bool {
	if s == nil {
		return false
	}
	b := s.runningBridge()
	return b != nil && b.settings().InteractiveApproval
}

// Boot starts the bot if settings.qqbot is enabled with credentials.
func (s *Service) Boot() {
	if s == nil {
		return
	}
	s.life.Lock()
	defer s.life.Unlock()
	s.initialize()
}

func (s *Service) initialize() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	set := ReadSettings(s.settings(ctx))
	cancel()
	if !set.Enabled || set.AppID == "" || set.ClientSecret == "" {
		return
	}
	b := newBridge(s, set)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.b = b
	s.mu.Unlock()
	go b.start()
}

// SettingsWritten applies settings.qqbot changes. Non-connection options
// (streaming, markdownSupport, defaultModel, allowlist, mention rules) are
// hot-updated in-place without reconnecting to QQ's Gateway.
func (s *Service) SettingsWritten(previous, current *jsonx.Object) {
	if s == nil || current == nil {
		return
	}
	var prevRaw any
	if previous != nil {
		prevRaw = previous.Val(Platform)
	}
	if jsonx.MarshalString(prevRaw) == jsonx.MarshalString(current.Val(Platform)) {
		return
	}
	prev := ReadSettings(previous)
	cur := ReadSettings(current)
	connChanged := prev.Enabled != cur.Enabled ||
		prev.AppID != cur.AppID ||
		prev.ClientSecret != cur.ClientSecret ||
		prev.InteractiveApproval != cur.InteractiveApproval
	if !connChanged {
		if b := s.runningBridge(); b != nil {
			b.updateSettings(cur)
			return
		}
	}
	s.Restart()
}

// Restart stops and restarts the bot from stored settings.
func (s *Service) Restart() {
	if s == nil {
		return
	}
	go func() {
		s.life.Lock()
		defer s.life.Unlock()
		s.stopBridge()
		s.initialize()
	}()
}

// Close shuts down the bot and any active QR polling task.
func (s *Service) Close() {
	if s == nil {
		return
	}
	s.CancelQR()
	s.life.Lock()
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.stopBridge()
	s.life.Unlock()
}

func (s *Service) stopBridge() {
	s.mu.Lock()
	b := s.b
	s.b = nil
	s.mu.Unlock()
	if b != nil {
		b.stop()
	}
}

func (s *Service) runningBridge() *bridge {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b
}

// Running returns the active qqbotapi client, or nil if stopped.
func (s *Service) Running() *qqbotapi.Client {
	if b := s.runningBridge(); b != nil {
		return b.api
	}
	return nil
}

// Test verifies AppID and AppSecret by obtaining an access token, only
// calling /gateway if no gateway URL is cached yet for this AppID.
func (s *Service) Test(ctx context.Context, appID, secret string) error {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(secret) == "" {
		return errors.New("AppID and AppSecret are required")
	}
	api := s.newAPI(appID, secret)
	if _, err := api.Token(ctx); err != nil {
		return err
	}
	if s.cachedGateway(appID) == "" {
		if _, err := api.GetGateway(ctx); err != nil {
			return err
		}
	}
	return nil
}

// GroupStatus returns heartbeat group patrol snapshots for active QQ groups.
func (s *Service) GroupStatus() []any {
	b := s.runningBridge()
	if b == nil {
		return []any{}
	}
	return b.groupStatus()
}

// ClearSkipped clears the heartbeat skipped counter for chatID.
func (s *Service) ClearSkipped(chatID string) {
	if b := s.runningBridge(); b != nil {
		b.clearSkipped(chatID)
	}
}

// Status returns GET /api/qqbot/status.
func (s *Service) Status() *jsonx.Object {
	b := s.runningBridge()
	var st *jsonx.Object
	if b == nil {
		st = obj("running", false, "connected", false, "startedAt", nil, "lastEventTime", nil, "lastError", nil)
	} else {
		st = b.status()
	}
	st.Set("blocked", s.blockedList())
	return st
}

func (s *Service) noteBlocked(kind, id, preview string, at int64) {
	if id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	next := []*jsonx.Object{obj("kind", kind, "id", id, "preview", preview, "at", float64(at))}
	for _, b := range s.blocked {
		if b.Val("kind") == kind && b.Val("id") == id {
			continue
		}
		next = append(next, b)
	}
	if len(next) > blockedMax {
		next = next[:blockedMax]
	}
	s.blocked = next
}

func (s *Service) blockedList() []any {
	if s == nil {
		return []any{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]any, 0, len(s.blocked))
	for _, b := range s.blocked {
		out = append(out, b)
	}
	return out
}

// ── QR Connect State Machine ──

// QRState returns the current QR bind state for GET /api/qqbot/connect/state.
func (s *Service) QRState() *jsonx.Object {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	set := ReadSettings(s.settings(ctx))
	cancel()
	configured := set.AppID != "" && set.ClientSecret != ""

	s.qrMu.Lock()
	phase, urlStr, dataURL, errStr := s.qrPhase, s.qrURL, s.qrData, s.qrErr
	s.qrMu.Unlock()

	var qr any
	if dataURL != "" {
		qr = dataURL
	}
	var errVal any
	if errStr != "" {
		errVal = errStr
	}
	return obj(
		"phase", phase,
		"connectUrl", urlStr,
		"qrDataUrl", qr,
		"error", errVal,
		"configured", configured,
		"appId", set.AppID,
	)
}

// StartQR starts (or refreshes) a QQ Open Platform QR bind task.
func (s *Service) StartQR(ctx context.Context) (*jsonx.Object, error) {
	s.CancelQR()
	api := s.newAPI("", "")
	task, err := api.CreateBindTask(ctx, s.cfg.BindSource)
	if err != nil {
		s.qrMu.Lock()
		s.qrPhase = "failed"
		s.qrErr = err.Error()
		s.qrData = ""
		s.qrURL = ""
		s.qrMu.Unlock()
		return s.QRState(), err
	}
	dataURL, _ := qrpng.DataURL(task.ConnectURL, 256, 2)
	pctx, cancel := context.WithTimeout(context.Background(), qrMaxWait)

	s.qrMu.Lock()
	s.qrGen++
	gen := s.qrGen
	s.qrPhase = "waiting"
	s.qrURL = task.ConnectURL
	s.qrData = dataURL
	s.qrErr = ""
	s.qrCancel = cancel
	s.qrMu.Unlock()

	go s.pollQR(pctx, gen, api, task)
	return s.QRState(), nil
}

// CancelQR cancels any active QR bind poll task.
func (s *Service) CancelQR() {
	s.qrMu.Lock()
	cancel := s.qrCancel
	s.qrCancel = nil
	if s.qrPhase == "waiting" {
		s.qrPhase = "idle"
		s.qrURL = ""
		s.qrData = ""
	}
	s.qrMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Service) pollQR(ctx context.Context, gen uint64, api *qqbotapi.Client, task *qqbotapi.BindTask) {
	ticker := time.NewTicker(s.cfg.QRPoll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.qrMu.Lock()
			if s.qrGen == gen && s.qrPhase == "waiting" {
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					s.qrPhase = "expired"
				} else {
					s.qrPhase = "idle"
				}
				s.qrData = ""
			}
			s.qrMu.Unlock()
			return
		case <-ticker.C:
		}
		res, err := api.PollBindResult(ctx, task.TaskID, task.Key)
		if err != nil {
			if ctx.Err() != nil {
				continue
			}
			s.cfg.Logf("[QQBot] QR poll error: %v", err)
			continue
		}
		switch res.Status {
		case qqbotapi.BindStatusExpired:
			s.qrMu.Lock()
			if s.qrGen == gen {
				s.qrPhase = "expired"
				s.qrData = ""
				s.qrCancel = nil
			}
			s.qrMu.Unlock()
			return
		case qqbotapi.BindStatusCompleted:
			s.qrMu.Lock()
			if s.qrGen != gen {
				s.qrMu.Unlock()
				return
			}
			s.qrPhase = "saving"
			s.qrData = ""
			s.qrCancel = nil
			s.qrMu.Unlock()

			if err := s.saveBoundCredentials(res.AppID, res.AppSecret, res.UserOpenID); err != nil {
				s.qrMu.Lock()
				if s.qrGen == gen {
					s.qrPhase = "failed"
					s.qrErr = err.Error()
				}
				s.qrMu.Unlock()
				return
			}
			s.qrMu.Lock()
			if s.qrGen == gen {
				s.qrPhase = "completed"
				s.qrErr = ""
			}
			s.qrMu.Unlock()
			s.Restart()
			return
		}
	}
}

func (s *Service) saveBoundCredentials(appID, secret, ownerOpenID string) error {
	if s.cfg.SaveSettings == nil {
		return errors.New("settings persistence not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return s.cfg.SaveSettings(ctx, func(all *jsonx.Object) error {
		cur := sub(all, Platform)
		if cur == nil {
			cur = jsonx.NewObject()
		}
		cur.Set("enabled", true)
		cur.Set("appId", strings.TrimSpace(appID))
		cur.Set("clientSecret", strings.TrimSpace(secret))
		if ownerOpenID != "" {
			users := idList(cur.Val("allowedUserIds"))
			if !slices.Contains(users, ownerOpenID) {
				users = append(users, ownerOpenID)
			}
			anyUsers := make([]any, len(users))
			for i, u := range users {
				anyUsers[i] = u
			}
			cur.Set("allowedUserIds", anyUsers)
		}
		all.Set(Platform, cur)
		return nil
	})
}

// Disconnect clears stored QQBot credentials and stops the running bot.
func (s *Service) Disconnect(ctx context.Context) error {
	s.CancelQR()
	if s.cfg.SaveSettings != nil {
		if err := s.cfg.SaveSettings(ctx, func(all *jsonx.Object) error {
			cur := sub(all, Platform)
			if cur == nil {
				cur = jsonx.NewObject()
			}
			cur.Set("enabled", false)
			cur.Set("appId", "")
			cur.Set("clientSecret", "")
			all.Set(Platform, cur)
			return nil
		}); err != nil {
			return err
		}
	}
	s.life.Lock()
	s.stopBridge()
	s.life.Unlock()
	s.qrMu.Lock()
	s.qrPhase = "idle"
	s.qrData = ""
	s.qrURL = ""
	s.qrErr = ""
	s.qrMu.Unlock()
	return nil
}
