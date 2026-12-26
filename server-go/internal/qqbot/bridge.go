package qqbot

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"github.com/yetone/alma/server-go/internal/chanbind"
	"github.com/yetone/alma/server-go/internal/chanops"
	"github.com/yetone/alma/server-go/internal/cloudstt"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/lazyre"
	"github.com/yetone/alma/server-go/internal/qqbotapi"
	"github.com/yetone/alma/server-go/internal/speechcfg"
)

type refEntry struct {
	sender string
	text   string
}

type pendingQuestion struct {
	reqID    string
	senderID string
	qIndex   int
	count    int
	prompts  []string
	answers  []any
	options  [][]string // labels per question
	multi    []bool
}

type bridge struct {
	s       *Service
	set     Settings
	api     *qqbotapi.Client
	limiter *qqbotapi.ReplyLimiter
	ctx     context.Context
	cancel  context.CancelFunc
	inbox   chan *qqbotapi.MessageEvent
	clicks  chan *qqbotapi.InteractionEvent

	mu        sync.Mutex
	running   bool
	connected bool
	startedAt int64
	lastEvent int64
	lastError string
	pending        map[string]*turn          // keyed by threadID
	delivered      map[string]string         // threadID -> last delivered assistantMessageId
	deliveredOrder []string
	lastMsg        map[string]string         // chatID -> latest inbound msgID
	lastMsgOrder   []string
	seen           map[string]bool           // inbound msgID dedup
	seenOrder      []string
	refs           map[string]refEntry       // msg_idx -> entry
	refOrder       []string
	pendingQ       map[string]*pendingQuestion // chatID -> active AskUserQuestion
	pendingA       map[string]pendingApproval  // reqID -> active tool approval
	pendingAOrder  []string                    // FIFO insertion order of pendingA reqIDs
	groupHist      map[string][]*jsonx.Object  // chatID -> recent group messages (max 20)
	groupHistOrder []string                    // max 50 groups
	groupLastReply map[string]int64            // chatID -> last bot reply timestamp ms
	skipped        map[string]int              // chatID -> skipped group message count
	unsubs         []func()

	wsMu   sync.Mutex
	wsOpen bool
	wsOut  chan []byte
}

func newBridge(s *Service, set Settings) *bridge {
	ctx, cancel := context.WithCancel(context.Background())
	return &bridge{
		s:         s,
		set:       set,
		api:       s.newAPI(set.AppID, set.ClientSecret),
		limiter:   qqbotapi.NewReplyLimiter(4, 55*time.Minute, 10000),
		ctx:       ctx,
		cancel:    cancel,
		inbox:     make(chan *qqbotapi.MessageEvent, 64),
		clicks:    make(chan *qqbotapi.InteractionEvent, 64),
		pending:   map[string]*turn{},
		delivered: map[string]string{},
		lastMsg:   map[string]string{},
		seen:      map[string]bool{},
		refs:      map[string]refEntry{},
		pendingQ:       map[string]*pendingQuestion{},
		pendingA:       map[string]pendingApproval{},
		groupHist:      map[string][]*jsonx.Object{},
		groupLastReply: map[string]int64{},
		skipped:        map[string]int{},
		wsOut:          make(chan []byte, 64),
	}
}

func (b *bridge) settings() Settings {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.set
}

func (b *bridge) updateSettings(set Settings) {
	b.mu.Lock()
	b.set = set
	b.mu.Unlock()
}

func (b *bridge) logf(format string, args ...any) {
	b.s.cfg.Logf("[QQBot] "+format, args...)
}

func (b *bridge) nowMS() int64 { return b.s.cfg.Now().UnixMilli() }

func (b *bridge) status() *jsonx.Object {
	b.mu.Lock()
	defer b.mu.Unlock()
	ms := func(v int64) any {
		if v == 0 {
			return nil
		}
		return float64(v)
	}
	var le any
	if b.lastError != "" {
		le = b.lastError
	}
	return obj(
		"running", b.running,
		"connected", b.running && b.connected,
		"startedAt", ms(b.startedAt),
		"lastEventTime", ms(b.lastEvent),
		"lastError", le,
	)
}

func (b *bridge) start() {
	b.mu.Lock()
	if b.ctx.Err() != nil {
		b.mu.Unlock()
		return
	}
	b.running = true
	b.startedAt = b.nowMS()
	b.mu.Unlock()

	if b.settings().InteractiveApproval {
		b.subscribeInteractions()
	}

	gw := &qqbotapi.Gateway{
		Client:  b.api,
		Intents: qqbotapi.DefaultIntents,
		Backoff: b.s.cfg.Backoff,
		OnMessage: func(ev *qqbotapi.MessageEvent) {
			select {
			case b.inbox <- ev:
			case <-b.ctx.Done():
			}
		},
		OnInteraction: func(ev *qqbotapi.InteractionEvent) {
			select {
			case b.clicks <- ev:
			case <-b.ctx.Done():
			}
		},
		OnState: func(err error) {
			b.mu.Lock()
			b.connected = err == nil
			if err != nil {
				b.lastError = err.Error()
			} else {
				b.lastError = ""
			}
			b.mu.Unlock()
			if err != nil {
				b.logf("gateway down: %v", err)
			} else {
				b.logf("connected")
			}
		},
	}

	go b.wsLoop()
	go b.inboxLoop()
	go b.clickLoop()
	gw.Run(b.ctx)
}

func (b *bridge) stop() {
	b.mu.Lock()
	b.running = false
	b.connected = false
	unsubs := b.unsubs
	b.unsubs = nil
	pending := b.pending
	b.pending = map[string]*turn{}
	b.pendingQ = map[string]*pendingQuestion{}
	b.pendingA = map[string]pendingApproval{}
	b.pendingAOrder = nil
	b.mu.Unlock()

	for _, u := range unsubs {
		if u != nil {
			u()
		}
	}
	for _, t := range pending {
		t.stopWatchdog()
		if t.stream != nil {
			actx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = t.stream.Abort(actx)
			cancel()
		}
	}
	b.cancel()
}

func (b *bridge) inboxLoop() {
	for {
		select {
		case <-b.ctx.Done():
			return
		case ev := <-b.inbox:
			if err := b.handleMessage(ev); err != nil && b.ctx.Err() == nil {
				b.logf("message failed: %v", err)
				b.replyStatic(ev.Target(), ev.ID, "⚠️ "+err.Error(), nil)
			}
		}
	}
}

func (b *bridge) clickLoop() {
	for {
		select {
		case <-b.ctx.Done():
			return
		case ev := <-b.clicks:
			b.handleInteraction(ev)
		}
	}
}

func (b *bridge) firstSeen(id string) bool {
	if id == "" {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.seen[id] {
		return false
	}
	b.seen[id] = true
	b.seenOrder = append(b.seenOrder, id)
	if len(b.seenOrder) > 500 {
		delete(b.seen, b.seenOrder[0])
		b.seenOrder = b.seenOrder[1:]
	}
	return true
}

func (b *bridge) rememberRef(idx, sender, text string) {
	if idx == "" || strings.TrimSpace(text) == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.refs[idx]; !exists {
		if len(b.refOrder) >= 500 {
			delete(b.refs, b.refOrder[0])
			b.refOrder = b.refOrder[1:]
		}
		b.refOrder = append(b.refOrder, idx)
	}
	b.refs[idx] = refEntry{sender: sender, text: cut16(strings.TrimSpace(text), 300)}
}

func (b *bridge) lookupRef(idx string) (refEntry, bool) {
	if idx == "" {
		return refEntry{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.refs[idx]
	return e, ok
}

func (b *bridge) allowed(ev *qqbotapi.MessageEvent) bool {
	set := b.settings()
	if !set.AllowlistOnly {
		return true
	}
	if ev.IsGroup() {
		gid := ev.GroupOpenID
		prefixed := qqbotapi.FormatChatID(qqbotapi.ScopeGroup, gid)
		return slices.Contains(set.AllowedChatIDs, gid) || slices.Contains(set.AllowedChatIDs, prefixed)
	}
	uid := ev.SenderID()
	prefixed := qqbotapi.FormatChatID(qqbotapi.ScopeC2C, uid)
	return slices.Contains(set.AllowedUserIDs, uid) || slices.Contains(set.AllowedUserIDs, prefixed)
}

func (b *bridge) passesMentionGate(ev *qqbotapi.MessageEvent) bool {
	if !ev.IsGroup() || ev.IsMention() {
		return true
	}
	set := b.settings()
	// Non-@ GROUP_MESSAGE_CREATE: allow when global requireMention=false or group is in noMentionChatIds.
	if !set.RequireMention {
		return true
	}
	gid := ev.GroupOpenID
	prefixed := qqbotapi.FormatChatID(qqbotapi.ScopeGroup, gid)
	if slices.Contains(set.NoMentionChatIDs, gid) || slices.Contains(set.NoMentionChatIDs, prefixed) {
		return true
	}
	// Also allow when a joined multi-bot persona matches this non-command group message.
	if text := strings.TrimSpace(ev.CleanContent()); text != "" && !strings.HasPrefix(text, "/") && b.s.cfg.ResolveGroupBot != nil {
		rctx, rcancel := b.opCtx()
		_, _, _, ok := b.s.cfg.ResolveGroupBot(rctx, Platform, ev.ChatID(), text)
		rcancel()
		if ok {
			return true
		}
	}
	return false
}

func (b *bridge) handleMessage(ev *qqbotapi.MessageEvent) error {
	if ev == nil || !b.firstSeen(ev.ID) {
		return nil
	}
	b.mu.Lock()
	b.lastEvent = b.nowMS()
	b.mu.Unlock()

	if ev.Author.Bot {
		return nil
	}

	// Mention gate for non-@ group messages before recording blocked entries.
	if !b.passesMentionGate(ev) {
		if ev.IsGroup() && b.allowed(ev) {
			b.noteSkippedGroup(ev.ChatID())
		}
		return nil
	}

	if !b.allowed(ev) {
		kind, id := "user", ev.SenderID()
		if ev.IsGroup() {
			kind, id = "group", ev.GroupOpenID
		}
		preview := cut16(strings.TrimSpace(ev.CleanContent()), 60)
		if preview == "" && len(ev.Attachments) > 0 {
			preview = "[" + ev.Attachments[0].ContentType + "]"
		}
		b.logf("ignored message from %s %s not on allowlist", kind, id)
		b.s.noteBlocked(kind, id, preview, b.nowMS())
		return nil
	}

	// Record allowed group activity for Heartbeat patrol.
	if ev.IsGroup() {
		from := ev.Author.Username
		if from == "" {
			from = ev.SenderID()
		}
		b.recordGroupMessage(ev.ChatID(), from, ev.CleanContent(), b.nowMS())
	}

	chatID := ev.ChatID()
	if chatID == "" {
		return nil
	}
	b.mu.Lock()
	setBoundedMap(b.lastMsg, &b.lastMsgOrder, chatID, ev.ID, 500)
	b.mu.Unlock()

	text := ev.CleanContent()

	// Append inbound message to shared Alma channel chat log.
	if text != "" {
		from := ev.Author.Username
		if from == "" {
			from = ev.SenderID()
		}
		chanops.ChatLog(Platform, safeName(chatID), from, text, false, "[Alma]", b.s.cfg.Now(), ev.ID)
	}

	// Cache inbound message index for future quotes.
	if idx := ev.MsgIdx(); idx != "" && text != "" {
		b.rememberRef(idx, ev.Author.Username, text)
	}

	// Check AskUserQuestion first so numbered replies (1/2/3) answer an active
	// question instead of accidentally approving/denying a concurrent tool call.
	if b.tryConsumePendingQuestion(chatID, ev.SenderID(), ev.Target(), ev.ID, text) {
		return nil
	}

	// If this chat has a pending tool approval reply (e.g. 1/2/3), consume it.
	if b.tryConsumePendingApproval(chatID, ev.SenderID(), ev.Target(), ev.ID, text) {
		return nil
	}

	// Handle slash commands first.
	if strings.HasPrefix(text, "/") {
		if handled, err := b.handleCommand(ev, chatID, text); handled {
			return err
		}
	}

	// Extract inbound attachments (voice via asr_refer_text, images as base64 data URLs, files on disk).
	var images []string
	var notes []string
	for i, att := range ev.Attachments {
		if att.IsVoice() {
			if tr := strings.TrimSpace(att.ASRReferText); tr != "" {
				notes = append(notes, "[语音]: "+tr)
				continue
			}
			// Fallback when platform did not include asr_refer_text: download file for reference.
			if att.URL != "" {
				name := att.Filename
				if name == "" {
					name = fmt.Sprintf("voice-%d.amr", i+1)
				}
				dir := filepath.Join(b.s.cfg.DataDir, "qqbot-media", safeName(ev.ID))
				dctx, cancel := context.WithTimeout(b.ctx, 2*time.Minute)
				p, err := b.api.DownloadAttachment(dctx, att.URL, dir, name)
				cancel()
				if err != nil {
					b.logf("voice download failed: %v", err)
					notes = append(notes, "[用户发送了一段语音，但未返回转写文本且下载失败]")
				} else if tr := b.transcribeCloudSTT(p); tr != "" {
					notes = append(notes, "[语音]: "+tr)
				} else {
					notes = append(notes, "[用户发送了一段语音文件: "+p+"]")
				}
			}
			continue
		}
		if att.URL == "" {
			continue
		}
		name := att.Filename
		if name == "" {
			name = fmt.Sprintf("att-%d", i+1)
		}
		dir := filepath.Join(b.s.cfg.DataDir, "qqbot-media", safeName(ev.ID))
		dctx, cancel := context.WithTimeout(b.ctx, 2*time.Minute)
		p, err := b.api.DownloadAttachment(dctx, att.URL, dir, name)
		cancel()
		if err != nil {
			b.logf("attachment download failed: %v", err)
			notes = append(notes, "[附件下载失败]")
			continue
		}
		if att.IsImage() {
			images = append(images, p)
		} else {
			notes = append(notes, "[用户发送了文件: "+p+"]")
		}
	}

	if len(notes) > 0 {
		text = strings.TrimSpace(text + "\n\n" + strings.Join(notes, "\n"))
	}
	if text == "" && len(images) == 0 {
		return nil
	}
	if text == "" {
		text = "[image]"
	}

	// Prepend quoted message context when available.
	if q := b.resolveQuoteContext(ev); q != "" {
		text = "[引用消息: " + q + "]\n\n" + text
	}
	if ev.IsGroup() && ev.Author.Username != "" {
		text = ev.Author.Username + ": " + text
	}

	return b.dispatch(ev, chatID, text, images)
}

func (b *bridge) resolveQuoteContext(ev *qqbotapi.MessageEvent) string {
	if inline := ev.QuotedElementText(); inline != "" {
		return cut16(inline, 300)
	}
	if refIdx := ev.RefMsgIdx(); refIdx != "" {
		if entry, ok := b.lookupRef(refIdx); ok {
			if entry.sender != "" {
				return entry.sender + ": " + entry.text
			}
			return entry.text
		}
	}
	return ""
}

// ── SQLite / mapping helpers ──

var errNoDB = errors.New("database not open")

func (b *bridge) db() (*sql.DB, error) {
	if b.s.cfg.DB == nil {
		return nil, errNoDB
	}
	if db := b.s.cfg.DB(); db != nil {
		return db, nil
	}
	return nil, errNoDB
}

func (b *bridge) opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(b.ctx, 10*time.Second)
}

func (b *bridge) resolveThread(ev *qqbotapi.MessageEvent, chatID string, defaultModel, workspaceID any) (threadID string, boundBotID string, boundModel string, err error) {
	db, err := b.db()
	if err != nil {
		return "", "", "", err
	}
	ctx, cancel := b.opCtx()
	defer cancel()

	// Check chanbind multi-bot binding first so QQ shares the Bot's DM thread.
	if b.s.cfg.BoundChannel != nil {
		if binding, ok := b.s.cfg.BoundChannel(ctx, Platform, chatID); ok && binding.ThreadID != "" {
			tid, rerr := chanbind.Route(ctx, db, Platform, chatID, ev.SenderID(), binding)
			if rerr == nil {
				return tid, binding.BotID, binding.Model, nil
			}
			b.logf("chanbind route failed: %v", rerr)
		}
	}

	// Look up existing active mapping for this chat.
	err = db.QueryRowContext(ctx,
		`SELECT thread_id FROM channel_mappings WHERE platform = ? AND external_chat_id = ? AND is_active = 1 ORDER BY updated_at DESC LIMIT 1`,
		Platform, chatID,
	).Scan(&threadID)
	if err == nil {
		return threadID, "", "", nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", "", "", err
	}

	// Create a new thread & mapping.
	name := ev.Author.Username
	if ev.IsGroup() {
		name = "Group " + cut16(ev.GroupOpenID, 8)
	} else if name == "" {
		name = "C2C " + cut16(ev.SenderID(), 8)
	}
	threadID, err = chanops.CreateThread(ctx, db, "QQ · "+name, defaultModel, workspaceID, nil)
	if err != nil {
		return "", "", "", err
	}
	now := b.s.cfg.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	if _, err := db.ExecContext(ctx,
		`INSERT INTO channel_mappings (id, platform, external_chat_id, external_user_id, thread_id, is_active, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 1, ?, ?)`,
		randomUUID(), Platform, chatID, ev.SenderID(), threadID, now, now,
	); err != nil {
		_, _ = db.ExecContext(ctx, `DELETE FROM chat_threads WHERE id = ?`, threadID)
		return "", "", "", err
	}
	return threadID, "", "", nil
}

func setBoundedMap(m map[string]string, order *[]string, k, v string, max int) {
	if _, exists := m[k]; !exists {
		if len(*order) >= max {
			delete(m, (*order)[0])
			*order = (*order)[1:]
		}
		*order = append(*order, k)
	}
	m[k] = v
}

func (b *bridge) transcribeCloudSTT(audioPath string) string {
	if b.s.cfg.STT == nil {
		return ""
	}
	ctx, cancel := b.opCtx()
	st := b.s.settings(ctx)
	cancel()
	if speechcfg.CloudSTT(st) == "" {
		return ""
	}
	tctx, tcancel := context.WithTimeout(b.ctx, 2*time.Minute)
	defer tcancel()
	out, err := b.s.cfg.STT.TranscribeFile(tctx, audioPath)
	if err != nil {
		if !errors.Is(err, cloudstt.ErrDefer) {
			b.logf("cloud STT failed: %v", err)
		}
		return ""
	}
	if out != nil {
		return strings.TrimSpace(out.Text)
	}
	return ""
}

const (
	maxTrackedGroups    = 50
	maxGroupHistPerChat = 20
)

func (b *bridge) ensureGroupOrderLocked(chatID string) {
	if _, exists := b.groupHist[chatID]; exists {
		return
	}
	if len(b.groupHistOrder) >= maxTrackedGroups {
		oldest := b.groupHistOrder[0]
		b.groupHistOrder = b.groupHistOrder[1:]
		delete(b.groupHist, oldest)
		delete(b.groupLastReply, oldest)
		delete(b.skipped, oldest)
	}
	b.groupHistOrder = append(b.groupHistOrder, chatID)
	b.groupHist[chatID] = nil
}

func (b *bridge) recordGroupMessage(chatID, from, text string, ts int64) {
	if chatID == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ensureGroupOrderLocked(chatID)
	list := append(b.groupHist[chatID], obj("from", from, "text", cut16(text, 200), "timestamp", float64(ts)))
	if len(list) > maxGroupHistPerChat {
		list = list[len(list)-maxGroupHistPerChat:]
	}
	b.groupHist[chatID] = list
}

func (b *bridge) recordGroupReply(chatID string) {
	if chatID == "" {
		return
	}
	b.mu.Lock()
	b.ensureGroupOrderLocked(chatID)
	b.groupLastReply[chatID] = b.nowMS()
	b.mu.Unlock()
}

func (b *bridge) noteSkippedGroup(chatID string) {
	if chatID == "" {
		return
	}
	b.mu.Lock()
	b.ensureGroupOrderLocked(chatID)
	b.skipped[chatID]++
	b.mu.Unlock()
}

func (b *bridge) groupStatus() []any {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := float64(b.nowMS())
	out := make([]any, 0, len(b.groupHistOrder))
	for _, id := range b.groupHistOrder {
		h := b.groupHist[id]
		recent := make([]any, 0, min(len(h), 10))
		start := 0
		if len(h) > 10 {
			start = len(h) - 10
		}
		for _, m := range h[start:] {
			recent = append(recent, m)
		}
		var lastReply any
		var minsSinceReply any
		if lr := b.groupLastReply[id]; lr > 0 {
			lastReply = float64(lr)
			minsSinceReply = int64((now - float64(lr)) / 60000)
		}
		var minsSinceMsg any
		if len(h) > 0 {
			if ts := jsonx.ToNumber(h[len(h)-1].Val("timestamp")); ts > 0 {
				minsSinceMsg = int64((now - ts) / 60000)
			}
		}
		out = append(out, obj(
			"chatId", id,
			"platform", Platform,
			"skippedCount", float64(b.skipped[id]),
			"recentMessages", recent,
			"lastBotReply", lastReply,
			"minutesSinceLastBotReply", minsSinceReply,
			"minutesSinceLastMessage", minsSinceMsg,
		))
	}
	return out
}

func (b *bridge) clearSkipped(chatID string) {
	b.mu.Lock()
	delete(b.skipped, chatID)
	b.mu.Unlock()
}

func (b *bridge) hasChatThread(chatID, threadID string) bool {
	db, err := b.db()
	if err != nil {
		return false
	}
	ctx, cancel := b.opCtx()
	defer cancel()
	var one int
	return db.QueryRowContext(ctx,
		`SELECT 1 FROM channel_mappings WHERE platform = ? AND external_chat_id = ? AND thread_id = ? LIMIT 1`,
		Platform, chatID, threadID,
	).Scan(&one) == nil
}

func (b *bridge) activeThreadID(chatID string) string {
	db, err := b.db()
	if err != nil {
		return ""
	}
	ctx, cancel := b.opCtx()
	defer cancel()
	var tid string
	_ = db.QueryRowContext(ctx,
		`SELECT thread_id FROM channel_mappings WHERE platform = ? AND external_chat_id = ? AND is_active = 1 ORDER BY updated_at DESC LIMIT 1`,
		Platform, chatID,
	).Scan(&tid)
	return tid
}

func (b *bridge) endMapping(chatID string) error {
	db, err := b.db()
	if err != nil {
		return err
	}
	ctx, cancel := b.opCtx()
	defer cancel()
	now := b.s.cfg.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	_, err = db.ExecContext(ctx,
		`UPDATE channel_mappings SET is_active = 0, updated_at = ? WHERE platform = ? AND external_chat_id = ? AND is_active = 1`,
		now, Platform, chatID,
	)
	return err
}

func (b *bridge) switchMapping(chatID, userID, threadID string) error {
	db, err := b.db()
	if err != nil {
		return err
	}
	ctx, cancel := b.opCtx()
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := b.s.cfg.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	if _, err := tx.ExecContext(ctx,
		`UPDATE channel_mappings SET is_active = 0, updated_at = ? WHERE platform = ? AND external_chat_id = ?`,
		now, Platform, chatID,
	); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE channel_mappings SET is_active = 1, updated_at = ? WHERE platform = ? AND external_chat_id = ? AND thread_id = ?`,
		now, Platform, chatID, threadID,
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO channel_mappings (id, platform, external_chat_id, external_user_id, thread_id, is_active, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 1, ?, ?)`,
			randomUUID(), Platform, chatID, userID, threadID, now, now,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (b *bridge) threadModel(threadID string) any {
	db, err := b.db()
	if err != nil || threadID == "" {
		return nil
	}
	ctx, cancel := b.opCtx()
	defer cancel()
	var m sql.NullString
	if db.QueryRowContext(ctx, `SELECT model FROM chat_threads WHERE id = ?`, threadID).Scan(&m) != nil || !m.Valid {
		return nil
	}
	return m.String
}

func (b *bridge) lastInboundMsgID(chatID string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastMsg[chatID]
}

// ── Misc helpers ──

var unsafeName = lazyre.New(`[^0-9A-Za-z._-]+`)

func safeName(s string) string {
	s = unsafeName.ReplaceAllString(s, "_")
	if s == "" || s == "." || s == ".." {
		return "msg"
	}
	if len(s) > 80 {
		s = s[:80]
	}
	return s
}

func randomUUID() string {
	var u [16]byte
	_, _ = rand.Read(u[:])
	u[6] = u[6]&0x0f | 0x40
	u[8] = u[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])
}

func or(vs ...any) any {
	for _, v := range vs {
		if jsonx.Truthy(v) {
			return v
		}
	}
	return vs[len(vs)-1]
}

func cut16(s string, n int) string {
	u := utf16.Encode([]rune(s))
	if len(u) <= n {
		return s
	}
	return string(utf16.Decode(u[:n]))
}

func encodeImagePart(p string) (*jsonx.Object, bool) {
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, false
	}
	mime := http.DetectContentType(data)
	if !strings.HasPrefix(mime, "image/") {
		mime = "image/png"
	}
	return obj("type", "file", "url", "data:"+mime+";base64,"+base64.StdEncoding.EncodeToString(data), "mediaType", mime), true
}
