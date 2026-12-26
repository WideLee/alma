package qqbot

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/qqbotapi"
)

const (
	approvalBtnPrefix = "qqap:"
	questionBtnPrefix = "qquq:"
)

type pendingApproval struct {
	chatID   string
	senderID string
}

func (b *bridge) subscribeInteractions() {
	if b.s.cfg.Approvals != nil {
		unsub := b.s.cfg.Approvals.Subscribe(func(raw []byte) {
			b.onApprovalEvent(raw)
		})
		b.mu.Lock()
		b.unsubs = append(b.unsubs, unsub)
		b.mu.Unlock()
	}
	if b.s.cfg.Questions != nil {
		unsub := b.s.cfg.Questions.Subscribe(func(raw []byte) {
			b.onQuestionEvent(raw)
		})
		b.mu.Lock()
		b.unsubs = append(b.unsubs, unsub)
		b.mu.Unlock()
	}
}

func (b *bridge) pendingForThread(threadID string) *turn {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pending[threadID]
}

func (b *bridge) clearChatInteractions(chatID string) {
	b.mu.Lock()
	delete(b.pendingQ, chatID)
	for reqID, pa := range b.pendingA {
		if pa.chatID == chatID {
			delete(b.pendingA, reqID)
		}
	}
	b.mu.Unlock()
}

func buttonPermFor(senderID string) qqbotapi.ButtonPermission {
	if senderID != "" {
		return qqbotapi.ButtonPermission{Type: 0, SpecifyUserIDs: []string{senderID}}
	}
	return qqbotapi.ButtonPermission{Type: 2}
}

func (b *bridge) onApprovalEvent(raw []byte) {
	v, err := jsonx.Parse(raw)
	if err != nil {
		return
	}
	ev, _ := jsonx.AsObject(v)
	if ev == nil {
		return
	}
	switch ev.Val("type") {
	case "resolved":
		dec := sub(ev, "decision")
		if dec == nil {
			return
		}
		if reqID := str(dec.Val("requestId")); reqID != "" {
			b.mu.Lock()
			delete(b.pendingA, reqID)
			b.mu.Unlock()
		}
		return
	case "show":
	default:
		return
	}

	req := sub(ev, "request")
	if req == nil {
		return
	}
	tid := str(req.Val("threadId"))
	t := b.pendingForThread(tid)
	if t == nil {
		return
	}
	reqID := str(req.Val("requestId"))
	if reqID == "" {
		return
	}

	meta := sub(req, "metadata")
	toolName := ""
	if meta != nil {
		toolName = str(meta.Val("toolName"))
		if toolName == "" {
			toolName = str(meta.Val("kind"))
		}
	}
	if toolName == "" {
		toolName = str(req.Val("source"))
	}
	if toolName == "" {
		toolName = "tool"
	}

	summary := ""
	if meta != nil {
		summary = str(meta.Val("command"))
		if summary == "" {
			summary = str(meta.Val("description"))
		}
		if summary == "" && meta.Val("input") != nil {
			summary = jsonx.MarshalString(meta.Val("input"))
		}
	}
	if summary == "" {
		summary = str(req.Val("message"))
	}
	if summary == "" {
		summary = str(req.Val("title"))
	}
	summary = cut16(summary, 300)

	title := str(req.Val("title"))
	if title == "" {
		title = "需要工具执行确认"
	}
	text := fmt.Sprintf("🔐 **%s**\n工具：`%s`\n```\n%s\n```", title, toolName, summary)

	b.mu.Lock()
	b.pendingA[reqID] = pendingApproval{chatID: t.chatID, senderID: t.senderID}
	b.mu.Unlock()

	perm := buttonPermFor(t.senderID)
	kb := &qqbotapi.InlineKeyboard{
		Content: &qqbotapi.CustomKeyboard{
			Rows: []*qqbotapi.KeyboardRow{
				{
					Buttons: []*qqbotapi.KeyboardButton{
						{
							ID:         "allow_once",
							GroupID:    reqID,
							RenderData: qqbotapi.ButtonRenderData{Label: "✅ 允许一次", VisitedLabel: "已允许", Style: 4},
							Action:     qqbotapi.ButtonActionConfig{Type: 1, Permission: perm, Data: approvalBtnPrefix + reqID + ":allow_once"},
						},
						{
							ID:         "allow_always",
							GroupID:    reqID,
							RenderData: qqbotapi.ButtonRenderData{Label: "⭐ 始终允许", VisitedLabel: "已允许", Style: 1},
							Action:     qqbotapi.ButtonActionConfig{Type: 1, Permission: perm, Data: approvalBtnPrefix + reqID + ":allow_always"},
						},
						{
							ID:         "deny",
							GroupID:    reqID,
							RenderData: qqbotapi.ButtonRenderData{Label: "❌ 拒绝", VisitedLabel: "已拒绝", Style: 3},
							Action:     qqbotapi.ButtonActionConfig{Type: 1, Permission: perm, Data: approvalBtnPrefix + reqID + ":deny"},
						},
					},
				},
			},
		},
	}
	go b.replyStatic(t.target, t.msgID, text, kb)
}

func (b *bridge) onQuestionEvent(raw []byte) {
	v, err := jsonx.Parse(raw)
	if err != nil {
		return
	}
	ev, _ := jsonx.AsObject(v)
	if ev == nil {
		return
	}
	switch ev.Val("type") {
	case "resolved":
		dec := sub(ev, "decision")
		if dec == nil {
			return
		}
		if reqID := str(dec.Val("requestId")); reqID != "" {
			b.mu.Lock()
			for cid, pq := range b.pendingQ {
				if pq.reqID == reqID {
					delete(b.pendingQ, cid)
				}
			}
			b.mu.Unlock()
		}
		return
	case "show":
	default:
		return
	}

	req := sub(ev, "request")
	if req == nil {
		return
	}
	tid := str(req.Val("threadId"))
	t := b.pendingForThread(tid)
	if t == nil {
		return
	}
	reqID := str(req.Val("requestId"))
	qs, _ := req.Val("questions").([]any)
	if reqID == "" || len(qs) == 0 {
		return
	}

	pq := &pendingQuestion{
		reqID:    reqID,
		senderID: t.senderID,
		count:    len(qs),
		prompts:  make([]string, len(qs)),
		answers:  make([]any, len(qs)),
		options:  make([][]string, len(qs)),
		multi:    make([]bool, len(qs)),
	}
	for i, item := range qs {
		qo, _ := jsonx.AsObject(item)
		if qo == nil {
			continue
		}
		pq.prompts[i] = str(qo.Val("question"))
		pq.multi[i] = jsonx.Truthy(qo.Val("multiSelect"))
		opts, _ := qo.Val("options").([]any)
		for _, op := range opts {
			oo, _ := jsonx.AsObject(op)
			if oo != nil {
				pq.options[i] = append(pq.options[i], str(oo.Val("label")))
			} else if s, ok := op.(string); ok {
				pq.options[i] = append(pq.options[i], s)
			}
		}
	}

	b.mu.Lock()
	b.pendingQ[t.chatID] = pq
	b.mu.Unlock()
	go b.sendQuestionStep(t.target, t.msgID, pq, 0)
}

func (b *bridge) sendQuestionStep(target qqbotapi.Target, msgID string, pq *pendingQuestion, qIdx int) {
	if qIdx < 0 || qIdx >= pq.count {
		return
	}
	prefix := "🙋 "
	if pq.count > 1 {
		prefix = fmt.Sprintf("🙋 (%d/%d) ", qIdx+1, pq.count)
	}
	qText := pq.prompts[qIdx]
	opts := pq.options[qIdx]
	multi := pq.multi[qIdx]

	if !multi && len(opts) > 0 && len(opts) <= 5 {
		perm := buttonPermFor(pq.senderID)
		var rows []*qqbotapi.KeyboardRow
		var row []*qqbotapi.KeyboardButton
		for i, lbl := range opts {
			row = append(row, &qqbotapi.KeyboardButton{
				ID:         fmt.Sprintf("opt_%d_%d", qIdx, i),
				GroupID:    fmt.Sprintf("%s_%d", pq.reqID, qIdx),
				RenderData: qqbotapi.ButtonRenderData{Label: cut16(lbl, 16), VisitedLabel: "已选择", Style: 1},
				Action: qqbotapi.ButtonActionConfig{
					Type:       1,
					Permission: perm,
					Data:       fmt.Sprintf("%s%s:%d:%d", questionBtnPrefix, pq.reqID, qIdx, i),
				},
			})
			if len(row) == 2 {
				rows = append(rows, &qqbotapi.KeyboardRow{Buttons: row})
				row = nil
			}
		}
		if len(row) > 0 {
			rows = append(rows, &qqbotapi.KeyboardRow{Buttons: row})
		}
		kb := &qqbotapi.InlineKeyboard{Content: &qqbotapi.CustomKeyboard{Rows: rows}}
		b.replyStatic(target, msgID, prefix+qText, kb)
		return
	}

	var sb strings.Builder
	sb.WriteString(prefix + qText)
	for i, lbl := range opts {
		sb.WriteString(fmt.Sprintf("\n%d. %s", i+1, lbl))
	}
	if len(opts) > 0 {
		if multi {
			sb.WriteString("\n（回复编号，多选用逗号分隔，如 1,2）")
		} else {
			sb.WriteString("\n（直接回复编号或文字）")
		}
	}
	b.replyStatic(target, msgID, sb.String(), nil)
}

func (b *bridge) allowedInteraction(ev *qqbotapi.InteractionEvent) bool {
	set := b.settings()
	if !set.AllowlistOnly {
		return true
	}
	target := ev.Target()
	if target.Scope == qqbotapi.ScopeGroup {
		gid := target.ID
		prefixed := qqbotapi.FormatChatID(qqbotapi.ScopeGroup, gid)
		return slices.Contains(set.AllowedChatIDs, gid) || slices.Contains(set.AllowedChatIDs, prefixed)
	}
	uid := target.ID
	prefixed := qqbotapi.FormatChatID(qqbotapi.ScopeC2C, uid)
	return slices.Contains(set.AllowedUserIDs, uid) || slices.Contains(set.AllowedUserIDs, prefixed)
}

func (b *bridge) ackInteraction(id string, code int) {
	if id == "" {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(b.ctx, 5*time.Second)
		defer cancel()
		_ = b.api.AckInteraction(ctx, id, code)
	}()
}

func (b *bridge) handleInteraction(ev *qqbotapi.InteractionEvent) {
	if ev == nil {
		return
	}
	if !b.allowedInteraction(ev) {
		b.ackInteraction(ev.ID, 1)
		return
	}

	data := strings.TrimSpace(ev.ButtonData())
	target := ev.Target()
	chatID := ev.ChatID()
	senderID := ev.SenderID()
	msgID := b.lastInboundMsgID(chatID)

	if strings.HasPrefix(data, approvalBtnPrefix) {
		if b.s.cfg.Approvals == nil {
			b.ackInteraction(ev.ID, 1)
			return
		}
		rest := strings.TrimPrefix(data, approvalBtnPrefix)
		idx := strings.LastIndexByte(rest, ':')
		if idx <= 0 {
			b.ackInteraction(ev.ID, 1)
			return
		}
		reqID, action := rest[:idx], rest[idx+1:]

		b.mu.Lock()
		pa, exists := b.pendingA[reqID]
		if exists && pa.senderID != "" && senderID != pa.senderID {
			b.mu.Unlock()
			b.ackInteraction(ev.ID, 1)
			return
		}
		b.mu.Unlock()

		b.ackInteraction(ev.ID, 0)
		ok := b.s.cfg.Approvals.Respond(reqID, obj("action", action))
		b.mu.Lock()
		delete(b.pendingA, reqID)
		b.mu.Unlock()
		if !ok {
			b.replyStatic(target, msgID, "ℹ️ 该确认请求已在其他端处理或已过期。", nil)
			return
		}
		label := "已拒绝 ❌"
		if action == "allow_once" {
			label = "已允许一次 ✅"
		} else if action == "allow_always" {
			label = "已始终允许 ⭐"
		}
		b.replyStatic(target, msgID, label, nil)
		return
	}

	if strings.HasPrefix(data, questionBtnPrefix) {
		if b.s.cfg.Questions == nil {
			b.ackInteraction(ev.ID, 1)
			return
		}
		parts := strings.Split(strings.TrimPrefix(data, questionBtnPrefix), ":")
		if len(parts) != 3 {
			b.ackInteraction(ev.ID, 1)
			return
		}
		reqID := parts[0]
		qIdx, err1 := strconv.Atoi(parts[1])
		optIdx, err2 := strconv.Atoi(parts[2])
		if err1 != nil || err2 != nil {
			b.ackInteraction(ev.ID, 1)
			return
		}

		b.mu.Lock()
		pq := b.pendingQ[chatID]
		if pq == nil || pq.reqID != reqID || pq.qIndex != qIdx || qIdx < 0 || qIdx >= len(pq.options) || optIdx < 0 || optIdx >= len(pq.options[qIdx]) {
			b.mu.Unlock()
			b.ackInteraction(ev.ID, 0)
			b.replyStatic(target, msgID, "ℹ️ 该问题已在其他端回答或已过期。", nil)
			return
		}
		if pq.senderID != "" && senderID != pq.senderID {
			b.mu.Unlock()
			b.ackInteraction(ev.ID, 1)
			return
		}
		picked := pq.options[qIdx][optIdx]
		pq.answers[qIdx] = obj("selected", []any{picked})
		pq.qIndex++
		nextIdx := pq.qIndex
		done := nextIdx >= pq.count
		var answersCopy []any
		if done {
			answersCopy = slices.Clone(pq.answers)
			delete(b.pendingQ, chatID)
		}
		b.mu.Unlock()

		b.ackInteraction(ev.ID, 0)
		if !done {
			b.replyStatic(target, msgID, "✅ 已选择："+picked, nil)
			b.sendQuestionStep(target, msgID, pq, nextIdx)
			return
		}
		ok := b.s.cfg.Questions.Respond(reqID, obj(
			"action", "accept",
			"answers", answersCopy,
		))
		if !ok {
			b.replyStatic(target, msgID, "ℹ️ 该问题已在其他端回答或已过期。", nil)
			return
		}
		b.replyStatic(target, msgID, "✅ 已选择："+picked, nil)
		return
	}

	b.ackInteraction(ev.ID, 0)
}

func (b *bridge) tryConsumePendingQuestion(chatID, senderID string, target qqbotapi.Target, msgID, text string) bool {
	text = strings.TrimSpace(text)
	if text == "" || strings.HasPrefix(text, "/") || b.s.cfg.Questions == nil {
		return false
	}
	b.mu.Lock()
	pq := b.pendingQ[chatID]
	if pq == nil {
		b.mu.Unlock()
		return false
	}
	if pq.senderID != "" && senderID != "" && pq.senderID != senderID {
		b.mu.Unlock()
		return false
	}
	qIdx := pq.qIndex
	if qIdx < 0 || qIdx >= pq.count {
		delete(b.pendingQ, chatID)
		b.mu.Unlock()
		return false
	}
	opts := pq.options[qIdx]
	var selected []any
	if len(opts) > 0 {
		for _, tok := range strings.FieldsFunc(text, func(r rune) bool { return r == ',' || r == '，' || r == ' ' }) {
			if n, err := strconv.Atoi(tok); err == nil && n >= 1 && n <= len(opts) {
				selected = append(selected, opts[n-1])
			}
		}
	}
	var ans *jsonx.Object
	if len(selected) > 0 {
		ans = obj("selected", selected)
	} else {
		ans = obj("selected", []any{}, "custom", text)
	}
	pq.answers[qIdx] = ans
	pq.qIndex++
	nextIdx := pq.qIndex
	done := nextIdx >= pq.count
	var answersCopy []any
	if done {
		answersCopy = slices.Clone(pq.answers)
		delete(b.pendingQ, chatID)
	}
	b.mu.Unlock()

	if !done {
		b.replyStatic(target, msgID, "✅ 已收到回复："+text, nil)
		b.sendQuestionStep(target, msgID, pq, nextIdx)
		return true
	}
	ok := b.s.cfg.Questions.Respond(pq.reqID, obj("action", "accept", "answers", answersCopy))
	if !ok {
		// Question already expired/answered elsewhere: do NOT swallow the user's message.
		return false
	}
	b.replyStatic(target, msgID, "✅ 已收到回复："+text, nil)
	return true
}
