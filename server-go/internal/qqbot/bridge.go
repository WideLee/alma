package qqbot

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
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

const refCacheMax = 2000

type refEntry struct {
	Sender string   `json:"sender,omitempty"`
	Text   string   `json:"text,omitempty"`
	Images []string `json:"images,omitempty"`
	Files  []string `json:"files,omitempty"`
}

type refCacheFile struct {
	Order   []string            `json:"order"`
	Entries map[string]refEntry `json:"entries"`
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

	refSaveMu sync.Mutex
	wsMu      sync.Mutex
	wsOpen    bool
	wsOut     chan []byte
}

func newBridge(s *Service, set Settings) *bridge {
	ctx, cancel := context.WithCancel(context.Background())
	b := &bridge{
		s:              s,
		set:            set,
		api:            s.newAPI(set.AppID, set.ClientSecret),
		limiter:        qqbotapi.NewReplyLimiter(4, 55*time.Minute, 10000),
		ctx:            ctx,
		cancel:         cancel,
		inbox:          make(chan *qqbotapi.MessageEvent, 64),
		clicks:         make(chan *qqbotapi.InteractionEvent, 64),
		pending:        map[string]*turn{},
		delivered:      map[string]string{},
		lastMsg:        map[string]string{},
		seen:           map[string]bool{},
		refs:           map[string]refEntry{},
		pendingQ:       map[string]*pendingQuestion{},
		pendingA:       map[string]pendingApproval{},
		groupHist:      map[string][]*jsonx.Object{},
		groupLastReply: map[string]int64{},
		skipped:        map[string]int{},
		wsOut:          make(chan []byte, 64),
	}
	b.loadRefs()
	return b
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

func (b *bridge) refCachePath() string {
	if b.s.cfg.DataDir == "" {
		return ""
	}
	return filepath.Join(b.s.cfg.DataDir, "qqbot-refs.json")
}

func (b *bridge) loadRefs() {
	p := b.refCachePath()
	if p == "" {
		return
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			b.logf("load refs failed: %v", err)
		}
		return
	}
	var file refCacheFile
	if err := json.Unmarshal(raw, &file); err != nil {
		b.logf("parse refs failed: %v", err)
		return
	}
	if len(file.Entries) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, k := range file.Order {
		e, ok := file.Entries[k]
		if !ok || k == "" {
			continue
		}
		if _, exists := b.refs[k]; exists {
			continue
		}
		b.refs[k] = e
		b.refOrder = append(b.refOrder, k)
	}
	if len(b.refOrder) > refCacheMax {
		drop := len(b.refOrder) - refCacheMax
		for _, k := range b.refOrder[:drop] {
			delete(b.refs, k)
		}
		b.refOrder = slices.Clone(b.refOrder[drop:])
	}
}

func (b *bridge) saveRefs() {
	p := b.refCachePath()
	if p == "" {
		return
	}
	b.refSaveMu.Lock()
	defer b.refSaveMu.Unlock()

	b.mu.Lock()
	snap := refCacheFile{
		Order:   slices.Clone(b.refOrder),
		Entries: make(map[string]refEntry, len(b.refs)),
	}
	for k, v := range b.refs {
		snap.Entries[k] = refEntry{
			Sender: v.Sender,
			Text:   v.Text,
			Images: slices.Clone(v.Images),
			Files:  slices.Clone(v.Files),
		}
	}
	b.mu.Unlock()

	data, err := json.Marshal(snap)
	if err != nil {
		b.logf("marshal refs failed: %v", err)
		return
	}
	dir := filepath.Dir(p)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		b.logf("mkdir refs dir failed: %v", err)
		return
	}
	tmp, err := os.CreateTemp(dir, ".qqbot-refs-*.tmp")
	if err != nil {
		b.logf("create temp refs file failed: %v", err)
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		b.logf("write temp refs file failed: %v", err)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		b.logf("close temp refs file failed: %v", err)
		return
	}
	if err := os.Rename(tmpName, p); err != nil {
		_ = os.Remove(tmpName)
		b.logf("rename refs file failed: %v", err)
	}
}

func (b *bridge) rememberRef(idx, sender, text string, images, files []string) {
	trimmed := strings.TrimSpace(text)
	if idx == "" || (trimmed == "" && len(images) == 0 && len(files) == 0) {
		return
	}
	entry := refEntry{
		Sender: sender,
		Text:   cut16(trimmed, 600),
		Images: slices.Clone(images),
		Files:  slices.Clone(files),
	}
	b.mu.Lock()
	if _, exists := b.refs[idx]; !exists {
		if len(b.refOrder) >= refCacheMax {
			delete(b.refs, b.refOrder[0])
			b.refOrder = b.refOrder[1:]
		}
		b.refOrder = append(b.refOrder, idx)
	}
	b.refs[idx] = entry
	b.mu.Unlock()
	b.saveRefs()
}

func (b *bridge) lookupRef(idx string) (refEntry, bool) {
	if idx == "" {
		return refEntry{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.refs[idx]
	if !ok {
		return refEntry{}, false
	}
	e.Images = slices.Clone(e.Images)
	e.Files = slices.Clone(e.Files)
	return e, true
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
	refIdx := ev.RefMsgIdx()
	b.logf("inbound: event=%s id=%s chat=%s msg_type=%d text_len=%d atts=%d msg_idx=%s ref_idx=%s elements=%d",
		ev.EventType, ev.ID, chatID, ev.MessageType, len(text), len(ev.Attachments), ev.MsgIdx(), refIdx, len(ev.MsgElements))
	if refIdx != "" || ev.MessageType == 103 || len(ev.MsgElements) > 0 || ev.MessageReference != nil {
		b.logf("inbound quote raw: %s", quoteDebugJSON(ev))
	}

	// Append inbound message to shared Alma channel chat log.
	if text != "" {
		from := ev.Author.Username
		if from == "" {
			from = ev.SenderID()
		}
		chanops.ChatLog(Platform, safeName(chatID), from, text, false, "[Alma]", b.s.cfg.Now(), ev.ID)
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

	origText := text
	// Extract inbound attachments (voice via asr_refer_text, images as base64 data URLs, files on disk).
	images, files, voiceNotes, extraNotes := b.extractAttachments(safeName(ev.ID), ev.Attachments)

	// Cache inbound message index (text + voice transcript + local image/file paths) for future quotes.
	refText := origText
	if len(voiceNotes) > 0 {
		refText = strings.TrimSpace(refText + "\n" + strings.Join(voiceNotes, "\n"))
	}
	b.rememberRef(ev.MsgIdx(), ev.Author.Username, refText, images, files)

	notes := append(append([]string(nil), voiceNotes...), extraNotes...)
	if len(notes) > 0 {
		text = strings.TrimSpace(text + "\n\n" + strings.Join(notes, "\n"))
	}

	// Resolve quoted message context (inline msg_elements + persisted ref_msg_idx cache).
	quoteText, quoteImages := b.resolveQuote(ev)
	if len(quoteImages) > 0 {
		seen := make(map[string]bool, len(quoteImages)+len(images))
		merged := make([]string, 0, len(quoteImages)+len(images))
		for _, p := range quoteImages {
			if !seen[p] {
				seen[p] = true
				merged = append(merged, p)
			}
		}
		for _, p := range images {
			if !seen[p] {
				seen[p] = true
				merged = append(merged, p)
			}
		}
		images = merged
	}
	if text == "" && len(images) == 0 && quoteText == "" {
		return nil
	}
	if text == "" && len(images) > 0 {
		text = "[image]"
	}

	// Prepend quoted message context when available.
	if quoteText != "" {
		if text == "" {
			text = "[引用消息: " + quoteText + "]"
		} else {
			text = "[引用消息: " + quoteText + "]\n\n" + text
		}
	}
	if ev.IsGroup() && ev.Author.Username != "" {
		text = ev.Author.Username + ": " + text
	}

	return b.dispatch(ev, chatID, text, images)
}

func isRegularFile(p string) bool {
	if p == "" {
		return false
	}
	st, err := os.Stat(p)
	return err == nil && st.Mode().IsRegular()
}

func (b *bridge) extractAttachments(subDir string, atts []qqbotapi.Attachment) (images, files, voiceNotes, extraNotes []string) {
	dir := filepath.Join(b.s.cfg.DataDir, "qqbot-media", subDir)
	for i, att := range atts {
		if att.IsVoice() {
			if tr := strings.TrimSpace(att.ASRReferText); tr != "" {
				voiceNotes = append(voiceNotes, "[语音]: "+tr)
				continue
			}
			// Fallback when platform did not include asr_refer_text: download file for reference.
			if att.URL != "" {
				name := att.Filename
				if name == "" {
					name = fmt.Sprintf("voice-%d.amr", i+1)
				}
				dctx, cancel := context.WithTimeout(b.ctx, 2*time.Minute)
				p, err := b.api.DownloadAttachment(dctx, att.URL, dir, name)
				cancel()
				if err != nil {
					b.logf("voice download failed: %v", err)
					voiceNotes = append(voiceNotes, "[用户发送了一段语音，但未返回转写文本且下载失败]")
				} else if tr := b.transcribeCloudSTT(p); tr != "" {
					voiceNotes = append(voiceNotes, "[语音]: "+tr)
				} else {
					voiceNotes = append(voiceNotes, "[用户发送了一段语音文件: "+p+"]")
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
		dctx, cancel := context.WithTimeout(b.ctx, 2*time.Minute)
		p, err := b.api.DownloadAttachment(dctx, att.URL, dir, name)
		cancel()
		if err != nil {
			b.logf("attachment download failed: %v", err)
			extraNotes = append(extraNotes, "[附件下载失败]")
			continue
		}
		if att.IsImage() {
			images = append(images, p)
			extraNotes = append(extraNotes, "[图片: "+p+"]")
		} else {
			files = append(files, p)
			extraNotes = append(extraNotes, "[用户发送了文件: "+p+"]")
		}
	}
	return images, files, voiceNotes, extraNotes
}

func summarizeMsgElements(elems []qqbotapi.MsgElement, depth int) []map[string]any {
	if len(elems) == 0 || depth >= 3 {
		return nil
	}
	out := make([]map[string]any, 0, len(elems))
	for i := range elems {
		el := &elems[i]
		m := map[string]any{
			"msg_type":    el.MessageType,
			"content_len": len(el.Content),
		}
		if el.MsgIdx != "" {
			m["msg_idx"] = el.MsgIdx
		}
		if el.Author != nil && el.Author.Username != "" {
			m["has_author"] = true
		}
		if el.ARKData != nil && el.ARKData.ARKName != "" {
			m["ark_name"] = el.ARKData.ARKName
		}
		if len(el.Attachments) > 0 {
			atts := make([]map[string]any, 0, len(el.Attachments))
			for _, a := range el.Attachments {
				atts = append(atts, map[string]any{
					"content_type": a.ContentType,
					"filename":     a.Filename,
					"has_url":      a.URL != "",
					"has_asr":      strings.TrimSpace(a.ASRReferText) != "",
				})
			}
			m["attachments"] = atts
		}
		if children := summarizeMsgElements(el.MsgElements, depth+1); len(children) > 0 {
			m["msg_elements"] = children
		}
		out = append(out, m)
	}
	return out
}

func quoteDebugJSON(ev *qqbotapi.MessageEvent) string {
	var scene any
	if ev.MessageScene != nil {
		ext := make([]string, 0, len(ev.MessageScene.Ext))
		for _, entry := range ev.MessageScene.Ext {
			k, _, ok := strings.Cut(entry, "=")
			lk := strings.ToLower(strings.TrimSpace(k))
			switch {
			case !ok:
				ext = append(ext, "<redacted>")
			case lk == "msg_idx" || lk == "ref_msg_idx" || lk == "sessionid" || lk == "sub_source":
				ext = append(ext, entry)
			default:
				ext = append(ext, k+"=<redacted>")
			}
		}
		scene = map[string]any{
			"source": ev.MessageScene.Source,
			"ext":    ext,
		}
	}
	raw, err := json.Marshal(map[string]any{
		"message_scene":     scene,
		"message_reference": ev.MessageReference,
		"msg_elements":      summarizeMsgElements(ev.MsgElements, 0),
	})
	if err != nil {
		return "<marshal error>"
	}
	s := string(raw)
	if len(s) > 800 {
		return cut16(s, 800) + "…"
	}
	return s
}

func (b *bridge) resolveQuote(ev *qqbotapi.MessageEvent) (string, []string) {
	var parts []string
	var quoteImages []string
	seenImg := map[string]bool{}
	addImg := func(p string) {
		if p != "" && !seenImg[p] {
			seenImg[p] = true
			quoteImages = append(quoteImages, p)
		}
	}

	source := "none"

	// Priority 1: QQ pushed msg_elements (primary).
	inlineText := ev.QuotedElementText()
	hasInline := inlineText != ""
	if inlineText != "" {
		parts = append(parts, cut16(inlineText, 1200))
	}
	var failedNotes []string
	if qAtts := ev.QuotedAttachments(); len(qAtts) > 0 {
		qImgs, qFiles, qVoice, qExtra := b.extractAttachments(safeName(ev.ID)+"-ref", qAtts)
		if len(qImgs) > 0 || len(qFiles) > 0 {
			hasInline = true
		}
		for _, vn := range qVoice {
			if !strings.Contains(vn, "下载失败") {
				hasInline = true
			}
			if !strings.Contains(inlineText, vn) {
				parts = append(parts, vn)
			}
		}
		for _, p := range qImgs {
			addImg(p)
		}
		for _, ex := range qExtra {
			if ex == "[附件下载失败]" {
				failedNotes = append(failedNotes, ex)
			} else {
				parts = append(parts, ex)
			}
		}
	}
	if hasInline {
		source = "msg_elements"
	}

	// Priority 2: Local ref_msg_idx cache (fallback ONLY when msg_elements had no usable content).
	refIdx := ev.RefMsgIdx()
	if !hasInline && refIdx != "" {
		if entry, ok := b.lookupRef(refIdx); ok {
			usedCache := false
			if entry.Text != "" {
				usedCache = true
				if entry.Sender != "" {
					parts = append(parts, entry.Sender+": "+entry.Text)
				} else {
					parts = append(parts, entry.Text)
				}
			}
			for _, p := range entry.Images {
				if isRegularFile(p) {
					usedCache = true
					addImg(p)
					parts = append(parts, "[图片: "+p+"]")
				}
			}
			for _, p := range entry.Files {
				if isRegularFile(p) {
					usedCache = true
					parts = append(parts, "[文件: "+p+"]")
				}
			}
			if usedCache {
				source = "ref_cache"
			}
		}
	}
	if !hasInline && source != "ref_cache" && len(failedNotes) > 0 {
		parts = append(parts, failedNotes...)
	}

	quoteText := strings.TrimSpace(strings.Join(parts, "\n"))
	if refIdx != "" || ev.MessageType == 103 || len(ev.MsgElements) > 0 || ev.MessageReference != nil {
		b.logf("quote resolved: source=%s type=%d ref_idx=%s elements=%d text_len=%d images=%d",
			source, ev.MessageType, refIdx, len(ev.MsgElements), len(quoteText), len(quoteImages))
	}
	if quoteText == "" && len(quoteImages) == 0 && (refIdx != "" || ev.MessageType == 103) {
		return "[引用了一条更早的历史消息，暂未缓存其原内容]", nil
	}
	return quoteText, quoteImages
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
