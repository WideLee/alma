package qqbotapi

import (
	"regexp"
	"sort"
	"strings"
)

// WebSocket intent bitmasks.
const (
	IntentGroupAndC2C uint32 = 1 << 25 // C2C_MESSAGE_CREATE, GROUP_AT_MESSAGE_CREATE, GROUP_MESSAGE_CREATE
	IntentInteraction uint32 = 1 << 26 // INTERACTION_CREATE
	DefaultIntents           = IntentGroupAndC2C | IntentInteraction
)

// Gateway event type names.
const (
	EventReady                = "READY"
	EventResumed              = "RESUMED"
	EventC2CMessageCreate     = "C2C_MESSAGE_CREATE"
	EventGroupAtMessageCreate = "GROUP_AT_MESSAGE_CREATE"
	EventGroupMessageCreate   = "GROUP_MESSAGE_CREATE"
	EventInteractionCreate    = "INTERACTION_CREATE"
)

// Attachment is a media attachment carried by an inbound message.
type Attachment struct {
	ContentType  string `json:"content_type"`
	URL          string `json:"url"`
	Filename     string `json:"filename,omitempty"`
	Size         int64  `json:"size,omitempty"`
	Width        int    `json:"width,omitempty"`
	Height       int    `json:"height,omitempty"`
	VoiceWAVURL  string `json:"voice_wav_url,omitempty"`
	ASRReferText string `json:"asr_refer_text,omitempty"`
}

// IsImage reports whether the attachment is an image.
func (a Attachment) IsImage() bool {
	return strings.HasPrefix(strings.ToLower(a.ContentType), "image/")
}

// IsVoice reports whether the attachment is a voice/audio message.
func (a Attachment) IsVoice() bool {
	ct := strings.ToLower(a.ContentType)
	if ct == "voice" || strings.HasPrefix(ct, "audio/") {
		return true
	}
	name := strings.ToLower(a.Filename)
	for _, ext := range []string{".silk", ".slk", ".amr", ".wav", ".mp3", ".ogg"} {
		if strings.HasSuffix(name, ext) {
			return true
		}
	}
	return false
}

// MessageScene carries message routing and quote reference metadata.
type MessageScene struct {
	Source       string   `json:"source,omitempty"`
	CallbackData string   `json:"callback_data,omitempty"`
	Ext          []string `json:"ext,omitempty"`
}

// ARKData holds structured card metadata carried by a message or quoted element.
type ARKData struct {
	Prompt  string            `json:"prompt,omitempty"`
	ARKType string            `json:"ark_type,omitempty"`
	ARKName string            `json:"ark_name,omitempty"`
	Fields  map[string]string `json:"fields,omitempty"`
}

// MessageReference identifies an explicit message reference.
type MessageReference struct {
	MessageID             string `json:"message_id,omitempty"`
	IgnoreGetMessageError bool   `json:"ignore_get_message_error,omitempty"`
}

// MsgElement represents a quoted or structured element pushed with a message.
type MsgElement struct {
	MsgIdx      string       `json:"msg_idx,omitempty"`
	Author      *Author      `json:"author,omitempty"`
	MessageType int          `json:"message_type,omitempty"`
	Content     string       `json:"content,omitempty"`
	Attachments []Attachment `json:"attachments,omitempty"`
	ARKData     *ARKData     `json:"ark_data,omitempty"`
	MsgElements []MsgElement `json:"msg_elements,omitempty"`
}

// Author identifies the sender of a C2C or group message.
type Author struct {
	ID           string `json:"id,omitempty"`
	UserOpenID   string `json:"user_openid,omitempty"`
	MemberOpenID string `json:"member_openid,omitempty"`
	UnionOpenID  string `json:"union_openid,omitempty"`
	Username     string `json:"username,omitempty"`
	Avatar       string `json:"avatar,omitempty"`
	Bot          bool   `json:"bot,omitempty"`
}

// MessageEvent is a normalized inbound C2C or group message event.
type MessageEvent struct {
	EventType    string        `json:"-"`
	ID           string        `json:"id"`
	Content      string        `json:"content"`
	Timestamp    string        `json:"timestamp"`
	Author       Author        `json:"author"`
	GroupOpenID  string        `json:"group_openid,omitempty"`
	MessageType  int           `json:"message_type,omitempty"`
	Attachments      []Attachment      `json:"attachments,omitempty"`
	ARKData          *ARKData          `json:"ark_data,omitempty"`
	MessageScene     *MessageScene     `json:"message_scene,omitempty"`
	MessageReference *MessageReference `json:"message_reference,omitempty"`
	MsgElements      []MsgElement      `json:"msg_elements,omitempty"`
}

// IsGroup reports whether the event came from a group chat.
func (m *MessageEvent) IsGroup() bool {
	return m.EventType == EventGroupAtMessageCreate || m.EventType == EventGroupMessageCreate || m.GroupOpenID != ""
}

// IsMention reports whether the group message explicitly @-mentioned the bot.
func (m *MessageEvent) IsMention() bool {
	return m.EventType == EventGroupAtMessageCreate
}

// Target returns the reply target for this message.
func (m *MessageEvent) Target() Target {
	if m.IsGroup() {
		return Target{Scope: ScopeGroup, ID: m.GroupOpenID}
	}
	return Target{Scope: ScopeC2C, ID: m.SenderID()}
}

// ChatID returns the canonical prefixed chat id ("c2c:<openid>" or "group:<group_openid>").
func (m *MessageEvent) ChatID() string { return m.Target().ChatID() }

// SenderID returns the sender's openid.
func (m *MessageEvent) SenderID() string {
	if m.IsGroup() {
		if m.Author.MemberOpenID != "" {
			return m.Author.MemberOpenID
		}
	}
	if m.Author.UserOpenID != "" {
		return m.Author.UserOpenID
	}
	if m.Author.MemberOpenID != "" {
		return m.Author.MemberOpenID
	}
	return m.Author.ID
}

var leadingAtRe = regexp.MustCompile(`^(?:\s*<@!?\w+>\s*)+`)

// CleanContent returns the message text with leading @-mention tags removed.
func (m *MessageEvent) CleanContent() string {
	s := strings.TrimSpace(m.Content)
	s = leadingAtRe.ReplaceAllString(s, "")
	return strings.TrimSpace(s)
}

// MsgIdx returns the message's own reference index from message_scene.ext, if present.
func (m *MessageEvent) MsgIdx() string {
	if m.MessageScene == nil {
		return ""
	}
	for _, entry := range m.MessageScene.Ext {
		k, v, ok := strings.Cut(entry, "=")
		if ok && strings.TrimSpace(k) == "msg_idx" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

const maxElementWalkDepth = 3

// RefMsgIdx returns the referenced (quoted) message's index, if any.
func (m *MessageEvent) RefMsgIdx() string {
	if m.MessageScene != nil {
		for _, entry := range m.MessageScene.Ext {
			k, v, ok := strings.Cut(entry, "=")
			if ok && strings.TrimSpace(k) == "ref_msg_idx" {
				if val := strings.TrimSpace(v); val != "" {
					return val
				}
			}
		}
	}
	if m.MessageReference != nil {
		if id := strings.TrimSpace(m.MessageReference.MessageID); id != "" {
			return id
		}
	}
	var walk func(elems []MsgElement, depth int) string
	walk = func(elems []MsgElement, depth int) string {
		if depth >= maxElementWalkDepth {
			return ""
		}
		for i := range elems {
			if id := strings.TrimSpace(elems[i].MsgIdx); id != "" {
				return id
			}
			if id := walk(elems[i].MsgElements, depth+1); id != "" {
				return id
			}
		}
		return ""
	}
	if m.MessageType == 103 {
		return walk(m.MsgElements, 0)
	}
	return ""
}

func formatARKData(ark *ARKData) string {
	if ark == nil {
		return ""
	}
	if p := strings.TrimSpace(ark.Prompt); p != "" {
		return p
	}
	var parts []string
	if n := strings.TrimSpace(ark.ARKName); n != "" {
		parts = append(parts, n)
	}
	if len(ark.Fields) > 0 {
		keys := make([]string, 0, len(ark.Fields))
		for k := range ark.Fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if v := strings.TrimSpace(ark.Fields[k]); v != "" {
				parts = append(parts, k+"="+v)
			}
		}
	}
	return strings.Join(parts, " ")
}

// QuotedElementText returns inline quoted content from msg_elements when present.
func (m *MessageEvent) QuotedElementText() string {
	if len(m.MsgElements) == 0 {
		return ""
	}
	var parts []string
	var walk func(elems []MsgElement, depth int)
	walk = func(elems []MsgElement, depth int) {
		if depth >= maxElementWalkDepth {
			return
		}
		for i := range elems {
			el := &elems[i]
			var segs []string
			if t := strings.TrimSpace(el.Content); t != "" {
				segs = append(segs, t)
			}
			if ark := formatARKData(el.ARKData); ark != "" {
				segs = append(segs, "[卡片] "+ark)
			}
			for _, att := range el.Attachments {
				if att.IsVoice() {
					if tr := strings.TrimSpace(att.ASRReferText); tr != "" {
						segs = append(segs, "[语音]: "+tr)
					}
				}
			}
			if len(segs) > 0 {
				line := strings.Join(segs, " ")
				if el.Author != nil {
					if u := strings.TrimSpace(el.Author.Username); u != "" {
						line = u + ": " + line
					}
				}
				parts = append(parts, line)
			}
			walk(el.MsgElements, depth+1)
		}
	}
	walk(m.MsgElements, 0)
	return strings.Join(parts, "\n")
}

// QuotedAttachments returns deduplicated attachments found recursively inside msg_elements.
func (m *MessageEvent) QuotedAttachments() []Attachment {
	if len(m.MsgElements) == 0 {
		return nil
	}
	seenURL := make(map[string]struct{}, len(m.Attachments))
	seenASR := make(map[string]struct{})
	for _, a := range m.Attachments {
		if u := strings.TrimSpace(a.URL); u != "" {
			seenURL[u] = struct{}{}
		}
		if tr := strings.TrimSpace(a.ASRReferText); a.IsVoice() && tr != "" {
			seenASR[tr] = struct{}{}
		}
	}
	var out []Attachment
	var walk func(elems []MsgElement, depth int)
	walk = func(elems []MsgElement, depth int) {
		if depth >= maxElementWalkDepth {
			return
		}
		for i := range elems {
			for _, a := range elems[i].Attachments {
				u := strings.TrimSpace(a.URL)
				tr := strings.TrimSpace(a.ASRReferText)
				if u != "" {
					if _, dup := seenURL[u]; dup {
						continue
					}
					seenURL[u] = struct{}{}
					if a.IsVoice() && tr != "" {
						seenASR[tr] = struct{}{}
					}
					out = append(out, a)
					continue
				}
				if a.IsVoice() && tr != "" {
					if _, dup := seenASR[tr]; dup {
						continue
					}
					seenASR[tr] = struct{}{}
					out = append(out, a)
				}
			}
			walk(elems[i].MsgElements, depth+1)
		}
	}
	walk(m.MsgElements, 0)
	return out
}

// InteractionResolved holds resolved button click metadata.
type InteractionResolved struct {
	ButtonID   string `json:"button_id,omitempty"`
	ButtonData string `json:"button_data,omitempty"`
	FeatureID  string `json:"feature_id,omitempty"`
	MessageID  string `json:"message_id,omitempty"`
	UserID     string `json:"user_id,omitempty"`
}

// InteractionData holds the payload of an interaction event.
type InteractionData struct {
	Type     int                 `json:"type,omitempty"`
	Resolved InteractionResolved `json:"resolved"`
}

// InteractionEvent represents a button click / command callback (INTERACTION_CREATE).
type InteractionEvent struct {
	ID                string          `json:"id"`
	Type              int             `json:"type"`
	Scene             string          `json:"scene,omitempty"`     // "c2c" | "group" | "guild"
	ChatType          int             `json:"chat_type,omitempty"` // 0 guild, 1 group, 2 c2c
	UserOpenID        string          `json:"user_openid,omitempty"`
	GroupOpenID       string          `json:"group_openid,omitempty"`
	GroupMemberOpenID string          `json:"group_member_openid,omitempty"`
	Timestamp         string          `json:"timestamp,omitempty"`
	Data              InteractionData `json:"data"`
}

// IsGroup reports whether the interaction occurred in a group chat.
func (e *InteractionEvent) IsGroup() bool {
	return e.Scene == ScopeGroup || e.ChatType == 1 || e.GroupOpenID != ""
}

// SenderID returns the openid of the user who triggered the interaction.
func (e *InteractionEvent) SenderID() string {
	if e.GroupMemberOpenID != "" {
		return e.GroupMemberOpenID
	}
	if e.UserOpenID != "" {
		return e.UserOpenID
	}
	return e.Data.Resolved.UserID
}

// Target returns the chat target for this interaction.
func (e *InteractionEvent) Target() Target {
	if e.IsGroup() {
		return Target{Scope: ScopeGroup, ID: e.GroupOpenID}
	}
	if e.Scene == "guild" {
		return Target{}
	}
	id := e.UserOpenID
	if id == "" {
		id = e.Data.Resolved.UserID
	}
	return Target{Scope: ScopeC2C, ID: id}
}

// ChatID returns the canonical prefixed chat id.
func (e *InteractionEvent) ChatID() string { return e.Target().ChatID() }

// ButtonData returns the callback data carried by the clicked button.
func (e *InteractionEvent) ButtonData() string { return e.Data.Resolved.ButtonData }
