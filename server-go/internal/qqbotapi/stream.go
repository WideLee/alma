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

// C2C native incremental streaming states (verified against channels_messages):
//   - index=0, id="", state=1 opens the stream and returns the stream msg id.
//   - subsequent chunks pass index=1,2,..., id=<streamID>, state=1.
//   - state=10 finishes normally (and may carry an inline keyboard).
//   - state=9 force-ends the stream (e.g. user ran /stop).
const (
	StreamStateGenerating = 1
	StreamStateForceEnd   = 9
	StreamStateEnd        = 10

	defaultStreamThrottle = 400 * time.Millisecond
	minStreamThrottle     = 300 * time.Millisecond
)

// StreamField is the `stream` field on POST /v2/users/{openid}/messages.
type StreamField struct {
	State int32  `json:"state"`
	ID    string `json:"id,omitempty"`
	Index int32  `json:"index"`
	Reset bool   `json:"reset,omitempty"`
}

// StreamMessageRequest is the payload for POST /v2/users/{openid}/stream_messages
// (replace mode, exported for completeness and compatibility).
type StreamMessageRequest struct {
	InputMode   string `json:"input_mode"`
	InputState  int32  `json:"input_state"`
	ContentType string `json:"content_type"`
	ContentRaw  string `json:"content_raw"`
	EventID     string `json:"event_id,omitempty"`
	MsgID       string `json:"msg_id,omitempty"`
	StreamMsgID string `json:"stream_msg_id,omitempty"`
	MsgSeq      uint32 `json:"msg_seq"`
	Index       int32  `json:"index"`
}

// SendStreamMessage calls POST /v2/users/{openid}/stream_messages (replace mode).
func (c *Client) SendStreamMessage(ctx context.Context, openid string, req StreamMessageRequest) (*MessageResponse, error) {
	openid = strings.TrimSpace(openid)
	if openid == "" {
		return nil, errors.New("qqbotapi: empty openid")
	}
	if req.InputMode == "" {
		req.InputMode = "replace"
	}
	if req.ContentType == "" {
		req.ContentType = "markdown"
	}
	var out MessageResponse
	if err := c.Call(ctx, http.MethodPost, "/v2/users/"+url.PathEscape(openid)+"/stream_messages", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CheckLineLink checks whether bracket delimiters on a single line are balanced.
// It mirrors checkLineLink in the QQ Bot backend (channels_messages) to prevent
// error 304089 (StreamMDEndNotLine) on non-final incremental markdown chunks.
func CheckLineLink(line string) bool {
	var stack []rune
	for _, ch := range line {
		switch ch {
		case '(', '[', '{', '<':
			stack = append(stack, ch)
		case ')', ']', '}', '>':
			if len(stack) == 0 {
				continue
			}
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if (ch == ')' && top != '(') || (ch == ']' && top != '[') ||
				(ch == '}' && top != '{') || (ch == '>' && top != '<') {
				return false
			}
		}
	}
	return len(stack) == 0
}

// SafeSplitMarkdown splits pending incremental markdown into (sendNow, holdBack)
// so that sendNow's last line has balanced brackets (preventing 304089).
func SafeSplitMarkdown(pending string) (sendNow, holdBack string) {
	if pending == "" {
		return "", ""
	}
	idx := strings.LastIndexByte(pending, '\n')
	lastLine := pending
	if idx >= 0 {
		lastLine = pending[idx+1:]
	}
	if CheckLineLink(lastLine) {
		return pending, ""
	}
	if idx >= 0 {
		return pending[:idx+1], pending[idx+1:]
	}
	return "", pending
}

// StreamSession manages one C2C native incremental stream over
// POST /v2/users/{openid}/messages using the `stream` field.
type StreamSession struct {
	client    *Client
	openid    string
	msgID     string
	msgSeq    uint32
	throttle  time.Duration
	PlainText bool // true: msg_type=0 plain text instead of msg_type=2 markdown

	mu       sync.Mutex
	streamID string
	index    int32
	buf      strings.Builder
	sent     strings.Builder
	closed   bool
	failed   bool
	lastErr  error
	lastRef  string
	timer    *time.Timer
	flushMu  sync.Mutex // serializes HTTP flushes
}

// NewStreamSession creates a C2C incremental stream session.
func (c *Client) NewStreamSession(openid, msgID string, msgSeq uint32, throttle time.Duration) *StreamSession {
	if throttle < minStreamThrottle {
		if throttle <= 0 {
			throttle = defaultStreamThrottle
		} else {
			throttle = minStreamThrottle
		}
	}
	if msgSeq == 0 {
		msgSeq = 1
	}
	return &StreamSession{
		client:   c,
		openid:   openid,
		msgID:    msgID,
		msgSeq:   msgSeq,
		throttle: throttle,
	}
}

// Append adds incremental text and schedules a throttled flush.
func (s *StreamSession) Append(ctx context.Context, delta string) {
	if delta == "" {
		return
	}
	s.mu.Lock()
	if s.closed || s.failed {
		s.mu.Unlock()
		return
	}
	s.buf.WriteString(delta)
	if s.timer == nil {
		s.timer = time.AfterFunc(s.throttle, func() {
			s.mu.Lock()
			s.timer = nil
			s.mu.Unlock()
			if err := s.Flush(ctx); err != nil {
				s.client.logf("qqbotapi: stream flush failed: %v", err)
			}
		})
	}
	s.mu.Unlock()
}

// Flush sends any bracket-balanced buffered content as an incremental chunk.
func (s *StreamSession) Flush(ctx context.Context) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.mu.Lock()
	if s.closed || s.failed || s.buf.Len() == 0 {
		s.mu.Unlock()
		return nil
	}
	raw := s.buf.String()
	var sendNow, holdBack string
	if s.PlainText {
		sendNow, holdBack = raw, ""
	} else {
		sendNow, holdBack = SafeSplitMarkdown(raw)
	}
	if sendNow == "" {
		s.mu.Unlock()
		return nil
	}
	s.buf.Reset()
	s.buf.WriteString(holdBack)
	s.mu.Unlock()

	return s.sendChunk(ctx, sendNow, StreamStateGenerating, nil)
}

// Finish flushes all remaining buffered text with state=10 (and optional keyboard).
// If no chunk was ever sent and text is empty, it is a no-op.
func (s *StreamSession) Finish(ctx context.Context, keyboard *InlineKeyboard) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	rem := s.buf.String()
	s.buf.Reset()
	failed := s.failed
	opened := s.streamID != ""
	s.mu.Unlock()

	if failed {
		return s.LastError()
	}
	if !opened && rem == "" {
		return nil
	}
	return s.sendChunk(ctx, rem, StreamStateEnd, keyboard)
}

// Abort terminates an open stream with state=9 (StreamStateForceEnd).
func (s *StreamSession) Abort(ctx context.Context) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	rem := s.buf.String()
	s.buf.Reset()
	opened := s.streamID != ""
	failed := s.failed
	s.mu.Unlock()

	if failed || !opened {
		return nil
	}
	return s.sendChunk(ctx, rem, StreamStateForceEnd, nil)
}

// SentText returns all text successfully flushed to QQ so far.
func (s *StreamSession) SentText() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sent.String()
}

// Opened reports whether the initial stream chunk (index=0) succeeded.
func (s *StreamSession) Opened() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streamID != ""
}

// Failed reports whether a flush encountered an error.
func (s *StreamSession) Failed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failed
}

// LastError returns the last stream error, if any.
func (s *StreamSession) LastError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastErr
}

// RefIdx returns the latest message ref_idx returned by QQ, if any.
func (s *StreamSession) RefIdx() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRef
}

// StreamID returns the QQ stream message id returned on the first chunk.
func (s *StreamSession) StreamID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streamID
}

func (s *StreamSession) sendChunk(ctx context.Context, chunk string, state int32, keyboard *InlineKeyboard) error {
	s.mu.Lock()
	idx := s.index
	id := s.streamID
	s.mu.Unlock()

	var body map[string]any
	if s.PlainText {
		body = map[string]any{
			"msg_type": MsgTypeText,
			"content":  chunk,
			"msg_seq":  s.msgSeq,
			"stream": StreamField{
				State: state,
				ID:    id,
				Index: idx,
			},
		}
	} else {
		body = map[string]any{
			"msg_type": MsgTypeMarkdown,
			"markdown": map[string]string{"content": chunk},
			"msg_seq":  s.msgSeq,
			"stream": StreamField{
				State: state,
				ID:    id,
				Index: idx,
			},
		}
	}
	if s.msgID != "" {
		body["msg_id"] = s.msgID
	}
	if keyboard != nil && state >= StreamStateForceEnd {
		body["keyboard"] = keyboard
	}

	var out MessageResponse
	path, err := messagePathE(Target{Scope: ScopeC2C, ID: s.openid})
	if err != nil {
		s.mu.Lock()
		s.failed = true
		s.lastErr = err
		s.mu.Unlock()
		return err
	}

	for attempt := 0; attempt < 3; attempt++ {
		err = s.client.Call(ctx, http.MethodPost, path, body, &out)
		if err == nil {
			break
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) || !apiErr.IsRateLimit() || attempt == 2 {
			break
		}
		wait := time.Second << attempt
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			err = ctx.Err()
		case <-t.C:
		}
		if ctx.Err() != nil {
			break
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.failed = true
		s.lastErr = err
		return err
	}
	if s.streamID == "" && out.ID != "" {
		s.streamID = out.ID
	}
	if out.ExtInfo.RefIdx != "" {
		s.lastRef = out.ExtInfo.RefIdx
	}
	s.index = idx + 1
	s.sent.WriteString(chunk)
	return nil
}
