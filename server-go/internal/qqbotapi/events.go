package qqbotapi

import (
	"regexp"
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

// MsgElement represents a quoted or structured element pushed with a message.
type MsgElement struct {
	MsgIdx      string       `json:"msg_idx,omitempty"`
	Content     string       `json:"content,omitempty"`
	Attachments []Attachment `json:"attachments,omitempty"`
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
	Attachments  []Attachment  `json:"attachments,omitempty"`
	MessageScene *MessageScene `json:"message_scene,omitempty"`
	MsgElements  []MsgElement  `json:"msg_elements,omitempty"`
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
	if m.MessageType == 103 {
		for _, el := range m.MsgElements {
			if el.MsgIdx != "" {
				return el.MsgIdx
			}
		}
	}
	return ""
}

// QuotedElementText returns inline quoted content from msg_elements when present.
func (m *MessageEvent) QuotedElementText() string {
	if len(m.MsgElements) == 0 {
		return ""
	}
	var parts []string
	for _, el := range m.MsgElements {
		if t := strings.TrimSpace(el.Content); t != "" {
			parts = append(parts, t)
		}
	}
	return strings.Join(parts, "\n")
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
