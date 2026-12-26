package qqbotapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Message type constants for QQ Bot OpenAPI v2.
const (
	MsgTypeText        = 0
	MsgTypeMarkdown    = 2
	MsgTypeInputNotify = 6
	MsgTypeRichMedia   = 7
)

// MessageResponse is the response returned when sending a message.
type MessageResponse struct {
	ID        string `json:"id"`
	Timestamp any    `json:"timestamp"`
	ExtInfo   struct {
		RefIdx string `json:"ref_idx,omitempty"`
	} `json:"ext_info,omitempty"`
}

// InlineKeyboard represents a QQ Bot inline keyboard component.
type InlineKeyboard struct {
	ID      string          `json:"id,omitempty"`
	Content *CustomKeyboard `json:"content,omitempty"`
}

// CustomKeyboard holds rows of interactive buttons.
type CustomKeyboard struct {
	Rows []*KeyboardRow `json:"rows,omitempty"`
}

// KeyboardRow holds a horizontal row of buttons.
type KeyboardRow struct {
	Buttons []*KeyboardButton `json:"buttons,omitempty"`
}

// KeyboardButton represents one interactive button.
type KeyboardButton struct {
	ID         string             `json:"id,omitempty"`
	GroupID    string             `json:"group_id,omitempty"`
	RenderData ButtonRenderData   `json:"render_data"`
	Action     ButtonActionConfig `json:"action"`
}

// ButtonRenderData describes a button's appearance.
type ButtonRenderData struct {
	Label        string `json:"label"`
	VisitedLabel string `json:"visited_label,omitempty"`
	Style        int    `json:"style"` // 0 gray outline, 1 blue outline, 3 red text, 4 blue solid
}

// ButtonActionConfig describes what clicking a button does.
type ButtonActionConfig struct {
	Type          int              `json:"type"` // 0 URL, 1 callback, 2 @bot
	Permission    ButtonPermission `json:"permission"`
	Data          string           `json:"data"`
	ClickLimit    uint32           `json:"click_limit,omitempty"`
	Enter         bool             `json:"enter,omitempty"`
	UnsupportTips string           `json:"unsupport_tips,omitempty"`
}

// ButtonPermission restricts who may click a button.
type ButtonPermission struct {
	Type           int      `json:"type"` // 0 specify users, 1 managers, 2 everyone
	SpecifyUserIDs []string `json:"specify_user_ids,omitempty"`
}

// SendOptions configures outbound message sends.
type SendOptions struct {
	MsgID         string
	EventID       string
	MsgSeq        uint32
	Keyboard      *InlineKeyboard
	FallbackPlain bool // When true and markdown fails, retry as plain text (msg_type=0)
}

// ReplyLimiter tracks passive reply counts and TTL per inbound msg_id so
// repeated replies get unique incrementing msg_seq values and gracefully fall
// back to proactive sends (empty msg_id) once QQ's passive window is exhausted.
type ReplyLimiter struct {
	mu      sync.Mutex
	limit   uint32
	ttl     time.Duration
	maxKeys int
	now     func() time.Time
	items   map[string]*replyTrack
	order   []string
}

type replyTrack struct {
	count   uint32
	firstAt time.Time
}

// NewReplyLimiter creates a ReplyLimiter. Zero values use safe defaults
// (limit=4, ttl=55m, maxKeys=10000).
func NewReplyLimiter(limit uint32, ttl time.Duration, maxKeys int) *ReplyLimiter {
	if limit == 0 {
		limit = 4
	}
	if ttl <= 0 {
		ttl = 55 * time.Minute
	}
	if maxKeys <= 0 {
		maxKeys = 10000
	}
	return &ReplyLimiter{
		limit:   limit,
		ttl:     ttl,
		maxKeys: maxKeys,
		now:     time.Now,
		items:   make(map[string]*replyTrack),
	}
}

// Next returns the msg_id to use (empty when degraded to proactive send) and a
// unique msg_seq for this reply.
func (rl *ReplyLimiter) Next(msgID string) (string, uint32) {
	if msgID == "" {
		return "", 1
	}
	rl.mu.Lock()
	defer rl.mu.Unlock()
	now := rl.now()
	tr, ok := rl.items[msgID]
	if !ok {
		if len(rl.order) >= rl.maxKeys {
			evict := rl.order[0]
			rl.order = rl.order[1:]
			delete(rl.items, evict)
		}
		tr = &replyTrack{count: 1, firstAt: now}
		rl.items[msgID] = tr
		rl.order = append(rl.order, msgID)
		return msgID, 1
	}
	if now.Sub(tr.firstAt) > rl.ttl || tr.count >= rl.limit {
		return "", 1
	}
	tr.count++
	return msgID, tr.count
}

// SendText sends a plain text message (msg_type=0).
func (c *Client) SendText(ctx context.Context, t Target, text string, opts SendOptions) (*MessageResponse, error) {
	path, err := messagePathE(t)
	if err != nil {
		return nil, err
	}
	body := map[string]any{
		"msg_type": MsgTypeText,
		"content":  text,
	}
	applyReplyFields(body, opts)
	if opts.Keyboard != nil {
		body["keyboard"] = opts.Keyboard
	}
	var out MessageResponse
	if err := c.Call(ctx, http.MethodPost, path, body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// SendMarkdown sends a native markdown message (msg_type=2).
// If opts.FallbackPlain is true and the API returns a 400/markdown rejection,
// it retries as plain text.
func (c *Client) SendMarkdown(ctx context.Context, t Target, md string, opts SendOptions) (*MessageResponse, error) {
	path, err := messagePathE(t)
	if err != nil {
		return nil, err
	}
	body := map[string]any{
		"msg_type": MsgTypeMarkdown,
		"markdown": map[string]string{"content": md},
	}
	applyReplyFields(body, opts)
	if opts.Keyboard != nil {
		body["keyboard"] = opts.Keyboard
	}
	var out MessageResponse
	err = c.Call(ctx, http.MethodPost, path, body, &out)
	var apiErr *APIError
	shouldFallback := opts.FallbackPlain && errors.As(err, &apiErr) && apiErr.Status == http.StatusBadRequest
	if shouldFallback {
		c.logf("qqbotapi: markdown send failed (%v), falling back to plain text", err)
		return c.SendText(ctx, t, md, SendOptions{
			MsgID:    opts.MsgID,
			EventID:  opts.EventID,
			MsgSeq:   opts.MsgSeq, // Same logical reply attempt rejected by server
			Keyboard: opts.Keyboard,
		})
	}
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// SendProactive sends an unanchored (proactive) message without msg_id/event_id.
func (c *Client) SendProactive(ctx context.Context, t Target, text string, markdown bool) (*MessageResponse, error) {
	if markdown {
		return c.SendMarkdown(ctx, t, text, SendOptions{FallbackPlain: true})
	}
	return c.SendText(ctx, t, text, SendOptions{})
}

// SendInputNotify sends a C2C typing indicator (msg_type=6). No-op for empty openid.
func (c *Client) SendInputNotify(ctx context.Context, openid, msgID string, seconds int) error {
	if openid == "" {
		return nil
	}
	if seconds <= 0 {
		seconds = 60
	}
	body := map[string]any{
		"msg_type": MsgTypeInputNotify,
		"input_notify": map[string]int{
			"input_type":   1,
			"input_second": seconds,
		},
		"msg_seq": 1,
	}
	if msgID != "" {
		body["msg_id"] = msgID
	}
	path, err := messagePathE(Target{Scope: ScopeC2C, ID: openid})
	if err != nil {
		return err
	}
	return c.Call(ctx, http.MethodPost, path, body, nil)
}

// SendMediaMessage sends an already-uploaded rich media message (msg_type=7).
func (c *Client) SendMediaMessage(ctx context.Context, t Target, fileInfo, caption string, opts SendOptions) (*MessageResponse, error) {
	path, err := messagePathE(t)
	if err != nil {
		return nil, err
	}
	body := map[string]any{
		"msg_type": MsgTypeRichMedia,
		"media":    map[string]string{"file_info": fileInfo},
	}
	if strings.TrimSpace(caption) != "" {
		body["content"] = caption
	}
	applyReplyFields(body, opts)
	var out MessageResponse
	if err := c.Call(ctx, http.MethodPost, path, body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RetractMessage recalls a previously sent message (QQ allows recall within 2 minutes).
func (c *Client) RetractMessage(ctx context.Context, t Target, messageID string) error {
	path, err := messagePathE(t)
	if err != nil {
		return err
	}
	messageID = strings.TrimSpace(messageID)
	if messageID == "" {
		return errors.New("qqbotapi: empty messageID")
	}
	return c.Call(ctx, http.MethodDelete, path+"/"+url.PathEscape(messageID), nil, nil)
}

// AckInteraction acknowledges an INTERACTION_CREATE button callback.
func (c *Client) AckInteraction(ctx context.Context, interactionID string, code int) error {
	interactionID = strings.TrimSpace(interactionID)
	if interactionID == "" {
		return errors.New("qqbotapi: empty interactionID")
	}
	return c.Call(ctx, http.MethodPut, "/interactions/"+url.PathEscape(interactionID), map[string]int{"code": code}, nil)
}

func applyReplyFields(body map[string]any, opts SendOptions) {
	seq := opts.MsgSeq
	if seq == 0 {
		seq = 1
	}
	body["msg_seq"] = seq
	if opts.MsgID != "" {
		body["msg_id"] = opts.MsgID
	} else if opts.EventID != "" {
		body["event_id"] = opts.EventID
	}
}
