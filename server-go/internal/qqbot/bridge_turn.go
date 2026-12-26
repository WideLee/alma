package qqbot

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/yetone/alma/server-go/internal/chanops"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/lazyre"
	"github.com/yetone/alma/server-go/internal/qqbotapi"
	"github.com/yetone/alma/server-go/internal/threadshttp"
)

type turn struct {
	threadID     string
	chatID       string
	senderID     string
	target       qqbotapi.Target
	msgID        string
	startedAt    time.Time
	assistantID  string
	botBadge     string
	countedText  map[string]string
	stream       *qqbotapi.StreamSession
	streamOpened bool
}

func (b *bridge) dispatch(ev *qqbotapi.MessageEvent, chatID, text string, images []string) error {
	ctx, cancel := b.opCtx()
	st := b.s.settings(ctx)
	cancel()

	curSet := b.settings()
	var own any
	if curSet.DefaultModel != "" {
		own = curSet.DefaultModel
	}
	defaultModel := or(own, sub(st, "chat").Val("defaultModel"))
	var workspaceID any
	if db, err := b.db(); err == nil {
		ctx, cancel := b.opCtx()
		if id, err := chanops.Workspace(ctx, db, st, b.s.cfg.DataDir, Platform, chatID); err == nil && id != "" {
			workspaceID = id
		}
		cancel()
	}

	threadID, boundBotID, boundModel, err := b.resolveThread(ev, chatID, defaultModel, workspaceID)
	if err != nil {
		return err
	}
	botID := boundBotID
	botBadge := ""
	effectiveModel := boundModel
	if boundBotID == "" && ev.IsGroup() && b.s.cfg.ResolveGroupBot != nil {
		if routing := strings.TrimSpace(ev.CleanContent()); routing != "" && !strings.HasPrefix(routing, "/") {
			rctx, rcancel := b.opCtx()
			gBotID, gModel, badge, ok := b.s.cfg.ResolveGroupBot(rctx, Platform, chatID, routing)
			rcancel()
			if ok && gBotID != "" {
				botID = gBotID
				botBadge = badge
				if gModel != "" {
					effectiveModel = gModel
				}
			}
		}
	}
	var bm any
	if effectiveModel != "" {
		bm = effectiveModel
	}
	model := or(bm, own, b.threadModel(threadID), defaultModel)
	if !jsonx.Truthy(model) {
		b.replyStatic(ev.Target(), ev.ID, "⚠️ 尚未配置模型，请先在 Alma 设置中配置默认模型。", nil)
		return nil
	}

	if !b.wsIsOpen() {
		b.waitForSocket()
	}
	if !b.wsIsOpen() {
		return errors.New("Alma connection not available")
	}

	// Send C2C typing indicator asynchronously (never on group chats).
	if !ev.IsGroup() {
		go func(openid, msgID string) {
			tctx, cancel := context.WithTimeout(b.ctx, 5*time.Second)
			defer cancel()
			_ = b.api.SendInputNotify(tctx, openid, msgID, 60)
		}(ev.SenderID(), ev.ID)
	}

	parts := []any{obj("type", "text", "text", text)}
	for _, p := range images {
		if part, ok := encodeImagePart(p); ok {
			parts = append(parts, part)
		}
	}
	userMessage := obj("role", "user", "parts", parts)

	b.mu.Lock()
	if b.pending[threadID] != nil {
		b.mu.Unlock()
		steerData := obj(
			"threadId", threadID,
			"model", model,
			"userMessage", userMessage,
			"source", Platform,
		)
		if botID != "" {
			steerData.Set("botId", botID)
		}
		return b.wsSend("steer_generation", steerData)
	}
	t := &turn{
		threadID:    threadID,
		chatID:      chatID,
		senderID:    ev.SenderID(),
		target:      ev.Target(),
		msgID:       ev.ID,
		startedAt:   b.s.cfg.Now(),
		botBadge:    botBadge,
		countedText: map[string]string{},
	}
	if !ev.IsGroup() && curSet.Streaming {
		replyID, seq := b.limiter.Next(ev.ID)
		t.stream = b.api.NewStreamSession(ev.SenderID(), replyID, seq, 400*time.Millisecond)
		t.stream.PlainText = !curSet.MarkdownSupport
	}
	b.pending[threadID] = t
	b.mu.Unlock()

	genData := obj(
		"threadId", threadID,
		"model", model,
		"userMessage", userMessage,
		"ephemeralContext", Ephemeral(chatID, ev.IsGroup()),
		"source", Platform,
	)
	if botID != "" {
		genData.Set("botId", botID)
	}
	return b.wsSend("generate_response", genData)
}

// Ephemeral injects channel context into the turn prompt.
func Ephemeral(chatID string, group bool) string {
	e := "[System: The user is chatting via QQ Bot (QQ机器人), chatId: " + chatID
	if group {
		e += ", a QQ group chat; messages may start with the sender name"
	} else {
		e += ", a one-to-one private chat (C2C)"
	}
	return e + ". QQ is just the communication channel; you live on the user's computer with full access to it." +
		" Your text reply is sent back to this chat automatically as Markdown — do not send it yourself." +
		" Any absolute path of an existing image, document, video or audio (.mp3/.wav/.silk) in your reply is uploaded and sent as an attachment automatically." +
		" To send a proactive message or file later, use `alma send text --platform qqbot --chat " + chatID + " \"<text>\"` or `alma send photo|file --chat " + chatID + " <path>`." +
		" Keep replies concise and clear. ALWAYS reply in the language the user writes in.]"
}

func (b *bridge) waitForSocket() {
	deadline := time.Now().Add(10 * time.Second)
	for !b.wsIsOpen() && time.Now().Before(deadline) && b.ctx.Err() == nil {
		select {
		case <-b.ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// ── /ws/threads WebSocket client ──

var errWSClosed = errors.New("WebSocket is not open")

func (b *bridge) wsIsOpen() bool {
	b.wsMu.Lock()
	defer b.wsMu.Unlock()
	return b.wsOpen
}

func (b *bridge) wsSend(typ string, data *jsonx.Object) error {
	raw := jsonx.Marshal(obj("type", typ, "data", data))
	b.wsMu.Lock()
	defer b.wsMu.Unlock()
	if !b.wsOpen {
		return errWSClosed
	}
	select {
	case b.wsOut <- raw:
		return nil
	default:
		return errors.New("WebSocket send queue full")
	}
}

func (b *bridge) wsLoop() {
	attempts := 0
	for b.ctx.Err() == nil {
		if b.wsConnectOnce() {
			attempts = 0
		}
		if b.ctx.Err() != nil {
			return
		}
		delay := min(time.Second<<min(attempts, 5), 30*time.Second)
		attempts++
		select {
		case <-b.ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (b *bridge) wsConnectOnce() bool {
	wsURL := ""
	if b.s.cfg.WSURL != nil {
		wsURL = b.s.cfg.WSURL()
	}
	if wsURL == "" {
		return false
	}
	dctx, dcancel := context.WithTimeout(b.ctx, 10*time.Second)
	conn, _, err := websocket.Dial(dctx, wsURL, nil)
	dcancel()
	if err != nil {
		b.logf("WS error: %v", err)
		return false
	}
	conn.SetReadLimit(64 << 20)
	defer conn.CloseNow()

	b.wsMu.Lock()
	b.wsOpen = true
	for len(b.wsOut) > 0 {
		<-b.wsOut
	}
	b.wsMu.Unlock()
	defer func() {
		b.wsMu.Lock()
		b.wsOpen = false
		b.wsMu.Unlock()
	}()

	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-b.ctx.Done():
				return
			case <-done:
				return
			case raw := <-b.wsOut:
				wctx, cancel := context.WithTimeout(b.ctx, 30*time.Second)
				err := conn.Write(wctx, websocket.MessageText, raw)
				cancel()
				if err != nil {
					conn.CloseNow()
					return
				}
			}
		}
	}()

	for {
		_, data, err := conn.Read(b.ctx)
		if err != nil {
			return true
		}
		v, err := jsonx.Parse(data)
		if err != nil {
			continue
		}
		m, _ := jsonx.AsObject(v)
		b.handleWS(m)
	}
}

func (b *bridge) handleWS(m *jsonx.Object) {
	if m == nil {
		return
	}
	data := sub(m, "data")
	threadID, _ := data.Val("threadId").(string)
	if threadID == "" {
		return
	}
	switch m.Val("type") {
	case "message_added":
		b.handleMessageAdded(threadID, data)
	case "message_delta":
		b.handleMessageDelta(threadID, data)
	case "generation_completed":
		id, _ := data.Val("assistantMessageId").(string)
		go b.complete(threadID, id)
	case "generation_error":
		e := data.Val("error")
		msg := "Unknown error"
		if jsonx.Truthy(e) {
			msg = jsonx.ToString(e)
		}
		go b.fail(threadID, msg)
	case "generation_stopped":
		t := b.take(threadID)
		if t != nil && t.stream != nil {
			go func() {
				actx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = t.stream.Abort(actx)
			}()
		}
	}
	b.expireStale()
}

func isReplyTextPart(t string) bool { return t == "text" || t == "output_text" }

func extractDeltaText(d *jsonx.Object) string {
	switch str(d.Val("type")) {
	case "text_append":
		if isReplyTextPart(str(d.Val("partType"))) {
			return str(d.Val("text"))
		}
	case "part_add":
		part := sub(d, "part")
		if part != nil && !jsonx.Truthy(part.Val("parentToolCallId")) && isReplyTextPart(str(part.Val("type"))) {
			return str(part.Val("text"))
		}
	case "text-delta":
		txt := str(d.Val("textDelta"))
		if txt == "" {
			txt = str(d.Val("delta"))
		}
		if txt == "" {
			txt = str(d.Val("text"))
		}
		return txt
	}
	return ""
}

// handleMessageAdded captures initial assistant text emitted before message_delta.
// Alma's broadcast puts the storage row ID in data.id (matching message_delta.messageId),
// and diffs later deltas against that opening snapshot.
func (b *bridge) handleMessageAdded(threadID string, data *jsonx.Object) {
	if jsonx.Truthy(data.Val("parentToolCallId")) {
		return
	}
	msg := sub(data, "message")
	if msg == nil || msg.Val("role") != "assistant" {
		return
	}
	id := str(data.Val("id"))
	if id == "" {
		id = str(msg.Val("id"))
	}
	parts, _ := msg.Val("parts").([]any)
	var sb strings.Builder
	for _, p := range parts {
		po, _ := jsonx.AsObject(p)
		if po == nil || jsonx.Truthy(po.Val("parentToolCallId")) {
			continue
		}
		if isReplyTextPart(str(po.Val("type"))) {
			sb.WriteString(str(po.Val("text")))
		}
	}
	full := sb.String()

	b.mu.Lock()
	t := b.pending[threadID]
	if t == nil || t.stream == nil {
		b.mu.Unlock()
		return
	}
	if id != "" {
		t.assistantID = id
	}
	var add string
	if len(full) > 0 {
		if id == "" {
			id = t.assistantID
		}
		if id == "" {
			add = full
		} else {
			if t.countedText == nil {
				t.countedText = map[string]string{}
			}
			counted := t.countedText[id]
			if len(full) > len(counted) && strings.HasPrefix(full, counted) {
				add = full[len(counted):]
				t.countedText[id] = full
			}
		}
	}
	stream := t.stream
	b.mu.Unlock()

	if add != "" {
		stream.Append(b.ctx, add)
	}
}

func (b *bridge) handleMessageDelta(threadID string, data *jsonx.Object) {
	if jsonx.Truthy(data.Val("parentToolCallId")) {
		return
	}
	mid := str(data.Val("messageId"))
	deltas, _ := data.Val("deltas").([]any)
	var sb strings.Builder
	for _, d := range deltas {
		do, _ := jsonx.AsObject(d)
		if do == nil {
			continue
		}
		if txt := extractDeltaText(do); txt != "" {
			sb.WriteString(txt)
		}
	}
	txt := sb.String()
	if txt == "" {
		return
	}

	b.mu.Lock()
	t := b.pending[threadID]
	if t == nil || t.stream == nil {
		b.mu.Unlock()
		return
	}
	if t.assistantID != "" && mid != "" && t.assistantID != mid {
		b.mu.Unlock()
		return
	}
	if mid != "" {
		if t.countedText == nil {
			t.countedText = map[string]string{}
		}
		t.countedText[mid] += txt
	}
	stream := t.stream
	b.mu.Unlock()

	stream.Append(b.ctx, txt)
}

func (b *bridge) expireStale() {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.s.cfg.Now()
	for id, t := range b.pending {
		if now.Sub(t.startedAt) > turnMax {
			delete(b.pending, id)
		}
	}
}

func (b *bridge) take(threadID string) *turn {
	b.mu.Lock()
	defer b.mu.Unlock()
	t := b.pending[threadID]
	delete(b.pending, threadID)
	return t
}

func (b *bridge) complete(threadID, assistantMessageID string) {
	t := b.take(threadID)
	if t == nil {
		return
	}
	b.clearChatInteractions(t.chatID)
	db, err := b.db()
	if err != nil {
		return
	}
	rows, err := threadshttp.ThreadMessages(db, threadID)
	if err != nil {
		b.logf("complete failed: %v", err)
		if t.stream != nil {
			actx, cancel := context.WithTimeout(b.ctx, 5*time.Second)
			_ = t.stream.Abort(actx)
			cancel()
		}
		return
	}
	var answerID string
	var answer *jsonx.Object
	for i := len(rows) - 1; i >= 0; i-- {
		ro, _ := jsonx.AsObject(rows[i])
		if ro == nil || jsonx.Truthy(ro.Val("parentToolCallId")) {
			continue
		}
		msg := ro.Val("message")
		if s, ok := msg.(string); ok {
			v, err := jsonx.Parse([]byte(s))
			if err != nil {
				continue
			}
			msg = v
		}
		mo, _ := jsonx.AsObject(msg)
		id := jsonx.ToString(ro.Val("id"))
		if mo == nil || mo.Val("role") != "assistant" {
			continue
		}
		if assistantMessageID == "" || id == assistantMessageID {
			answerID, answer = id, mo
			break
		}
		if answer == nil {
			answerID, answer = id, mo
		}
	}
	if answer == nil {
		if t.stream != nil {
			actx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
			_ = t.stream.Finish(actx, nil)
			cancel()
		}
		return
	}

	b.mu.Lock()
	if b.delivered[threadID] == answerID {
		b.mu.Unlock()
		return
	}
	setBoundedMap(b.delivered, &b.deliveredOrder, threadID, answerID, 500)
	b.mu.Unlock()

	parts, _ := answer.Val("parts").([]any)
	rawAnswer := AnswerText(parts)
	text, files := SplitFiles(rawAnswer)
	if cut := cut16(text, maxReplyChars); cut != text {
		text = cut + "\n…"
	}

	if t.stream != nil {
		fctx, cancel := context.WithTimeout(b.ctx, 30*time.Second)
		err := t.stream.Finish(fctx, nil)
		cancel()
		if ref := t.stream.RefIdx(); ref != "" {
			b.rememberRef(ref, "Alma", rawAnswer)
		}
		if err == nil && (t.stream.Opened() || t.stream.SentText() != "") {
			// Stream succeeded — only upload any extracted local files below.
			b.sendFiles(t.target, t.msgID, files)
			return
		}
		if err != nil {
			b.logf("c2c stream failed (fallback to static): %v", err)
		}
		if t.stream.Failed() && t.stream.SentText() != "" {
			// Stream broke mid-way: send only remaining unsent suffix as static fallback.
			rem := strings.TrimPrefix(rawAnswer, t.stream.SentText())
			rem = strings.TrimSpace(rem)
			if rem != "" {
				b.replyStatic(t.target, t.msgID, rem, nil)
			}
			b.sendFiles(t.target, t.msgID, files)
			return
		}
		// Stream never sent anything: fall through to static send.
	}

	if text != "" {
		if t.botBadge != "" && !strings.HasPrefix(strings.TrimSpace(text), t.botBadge) {
			text = t.botBadge + "\n" + text
		}
		b.replyStatic(t.target, t.msgID, text, nil)
	}
	b.sendFiles(t.target, t.msgID, files)
}

func (b *bridge) fail(threadID, msg string) {
	t := b.take(threadID)
	if t == nil {
		return
	}
	b.clearChatInteractions(t.chatID)
	if t.stream != nil {
		actx, cancel := context.WithTimeout(b.ctx, 5*time.Second)
		_ = t.stream.Abort(actx)
		cancel()
	}
	b.replyStatic(t.target, t.msgID, "⚠️ "+msg, nil)
}

func (b *bridge) replyStatic(target qqbotapi.Target, inboundMsgID, text string, kb *qqbotapi.InlineKeyboard) {
	chunks := qqbotapi.Chunks(text, qqbotapi.DefaultChunkLimit)
	for i, ch := range chunks {
		ctx, cancel := context.WithTimeout(b.ctx, time.Minute)
		var msgID string
		var seq uint32 = 1
		if inboundMsgID != "" {
			msgID, seq = b.limiter.Next(inboundMsgID)
		}
		var chunkKB *qqbotapi.InlineKeyboard
		if i == len(chunks)-1 {
			chunkKB = kb
		}
		var resp *qqbotapi.MessageResponse
		var err error
		if b.settings().MarkdownSupport {
			resp, err = b.api.SendMarkdown(ctx, target, ch, qqbotapi.SendOptions{
				MsgID:         msgID,
				MsgSeq:        seq,
				Keyboard:      chunkKB,
				FallbackPlain: true,
			})
		} else {
			resp, err = b.api.SendText(ctx, target, ch, qqbotapi.SendOptions{
				MsgID:    msgID,
				MsgSeq:   seq,
				Keyboard: chunkKB,
			})
		}
		cancel()
		if err != nil {
			b.mu.Lock()
			b.lastError = err.Error()
			b.mu.Unlock()
			b.logf("send failed: %v", err)
			return
		}
		if resp != nil && resp.ExtInfo.RefIdx != "" {
			b.rememberRef(resp.ExtInfo.RefIdx, "Alma", ch)
		}
	}
}

func (b *bridge) sendFiles(target qqbotapi.Target, inboundMsgID string, files []string) {
	for _, f := range files {
		msgID, seq := b.limiter.Next(inboundMsgID)
		ctx, cancel := context.WithTimeout(b.ctx, 5*time.Minute)
		_, err := b.api.SendLocalFile(ctx, target, f, "", qqbotapi.SendOptions{MsgID: msgID, MsgSeq: seq})
		cancel()
		if err != nil {
			b.logf("file send failed (%s): %v", f, err)
		}
	}
}

var reSpaces = lazyre.New(`\s+`)

// AnswerText collects top-level assistant text parts (and AttemptCompletion result).
func AnswerText(parts []any) string {
	var texts []string
	completion := ""
	for _, p := range parts {
		o, _ := jsonx.AsObject(p)
		if o == nil || jsonx.Truthy(o.Val("parentToolCallId")) {
			continue
		}
		typ := o.Val("type")
		if t, ok := o.Val("text").(string); ok && (typ == "text" || typ == "output_text") {
			texts = append(texts, t)
		}
		if completion == "" && typ == "tool-AttemptCompletion" {
			out, _ := jsonx.AsObject(o.Val("output"))
			if out != nil {
				if r, ok := out.Val("result").(string); ok {
					completion = strings.TrimSpace(r)
				}
			}
		}
	}
	text := strings.TrimSpace(strings.Join(texts, "\n"))
	if completion != "" && !strings.Contains(reSpaces.ReplaceAllString(text, " "), reSpaces.ReplaceAllString(completion, " ")) {
		if text == "" {
			return completion
		}
		return text + "\n" + completion
	}
	return text
}

var filePathRe = lazyre.New("(?i)(?:^|[\\s(（`\"'])((?:/|[a-z]:[\\\\/])[^\\s`\"'<>()（）\\[\\]{}]+\\.(?:jpe?g|png|gif|webp|bmp|pdf|zip|csv|xlsx?|docx?|pptx?|txt|md|mp3|mp4|wav|ogg|m4a|silk|slk))")

// SplitFiles extracts existing regular local file paths mentioned in an answer.
func SplitFiles(text string) (string, []string) {
	var files []string
	seen := map[string]bool{}
	for _, m := range filePathRe.FindAllStringSubmatchIndex(text, -1) {
		p := text[m[2]:m[3]]
		if seen[p] {
			continue
		}
		if st, err := os.Stat(p); err != nil || !st.Mode().IsRegular() {
			continue
		}
		seen[p] = true
		files = append(files, p)
	}
	if len(files) == 0 {
		return text, nil
	}
	for _, p := range files {
		text = strings.ReplaceAll(text, "`"+p+"`", "")
		text = strings.ReplaceAll(text, p, "")
	}
	return strings.TrimSpace(text), files
}
