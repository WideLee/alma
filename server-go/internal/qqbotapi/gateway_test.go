package qqbotapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestGatewayLifecycleAndResume(t *testing.T) {
	var connCount atomic.Int32
	var gwCalls atomic.Int32
	var wsUA atomic.Value
	gotIdentify := make(chan int, 1)
	gotResume := make(chan string, 1)

	var wsURL string
	mux := http.NewServeMux()
	mux.HandleFunc("/app/getAppAccessToken", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
	})
	mux.HandleFunc("/gateway", func(w http.ResponseWriter, r *http.Request) {
		gwCalls.Add(1)
		_, _ = w.Write([]byte(`{"url":"` + wsURL + `"}`))
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		wsUA.Store(r.Header.Get("User-Agent"))
		n := connCount.Add(1)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		// Op 10 Hello
		_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"op":10,"d":{"heartbeat_interval":5000}}`))

		// Expect Identify (first) or Resume (second)
		_, raw, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		var pkt struct {
			Op int `json:"op"`
			D  struct {
				Intents   int    `json:"intents"`
				SessionID string `json:"session_id"`
			} `json:"d"`
		}
		_ = json.Unmarshal(raw, &pkt)

		if n == 1 {
			if pkt.Op != opIdentify {
				t.Errorf("conn 1 expected opIdentify, got %d", pkt.Op)
			}
			gotIdentify <- pkt.D.Intents
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"op":0,"s":1,"t":"READY","d":{"session_id":"sess-42"}}`))
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"op":0,"s":2,"t":"C2C_MESSAGE_CREATE","d":{"id":"m1","content":"hi","author":{"user_openid":"u1"},"attachments":[{"content_type":"audio/silk","url":"https://x/a.silk","asr_refer_text":"你好世界"}],"message_scene":{"ext":["msg_idx=idx1","ref_msg_idx=ref0"]}}}`))
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"op":0,"s":3,"t":"GROUP_MESSAGE_CREATE","d":{"id":"m2","content":"group no at","group_openid":"g1","author":{"member_openid":"u2"}}}`))
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"op":0,"s":4,"t":"GROUP_AT_MESSAGE_CREATE","d":{"id":"m3","content":"<@!999> ping","group_openid":"g1","author":{"member_openid":"u2"}}}`))
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"op":0,"s":5,"t":"INTERACTION_CREATE","d":{"id":"int1","type":2,"scene":"c2c","user_openid":"u1","data":{"resolved":{"button_data":"qqbot_ap:r1:allow_once"}}}}`))
			time.Sleep(150 * time.Millisecond)
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"op":7}`))
		} else {
			if pkt.Op != opResume {
				t.Errorf("conn 2 expected opResume, got %d", pkt.Op)
			}
			gotResume <- pkt.D.SessionID
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"op":0,"s":6,"t":"RESUMED","d":{}}`))
			<-r.Context().Done()
		}
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	wsURL = "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

	msgs := make(chan *MessageEvent, 10)
	ints := make(chan *InteractionEvent, 2)
	gw := &Gateway{
		Client:        &Client{AppID: "1", AppSecret: "s", APIBase: srv.URL, TokenBase: srv.URL},
		OnMessage:     func(m *MessageEvent) { msgs <- m },
		OnInteraction: func(e *InteractionEvent) { ints <- e },
		Backoff:       20 * time.Millisecond,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go gw.Run(ctx)

	if intents := <-gotIdentify; uint32(intents) != DefaultIntents {
		t.Fatalf("unexpected intents: %d want %d", intents, DefaultIntents)
	}
	m1 := <-msgs
	if m1.ChatID() != "c2c:u1" || m1.Attachments[0].ASRReferText != "你好世界" || m1.RefMsgIdx() != "ref0" || m1.MsgIdx() != "idx1" {
		t.Fatalf("unexpected c2c msg: %+v", m1)
	}
	m2 := <-msgs
	if m2.ChatID() != "group:g1" || m2.IsMention() {
		t.Fatalf("unexpected group non-at msg: %+v", m2)
	}
	m3 := <-msgs
	if !m3.IsMention() || m3.CleanContent() != "ping" {
		t.Fatalf("unexpected group at msg: %+v clean=%q", m3, m3.CleanContent())
	}
	iv := <-ints
	if iv.ChatID() != "c2c:u1" || iv.ButtonData() != "qqbot_ap:r1:allow_once" {
		t.Fatalf("unexpected interaction: %+v", iv)
	}
	if sid := <-gotResume; sid != "sess-42" {
		t.Fatalf("expected resume session sess-42, got %q", sid)
	}
	if gwCalls.Load() != 1 {
		t.Fatalf("expected cached /gateway reused across resume (1 call), got %d", gwCalls.Load())
	}
	if got, _ := wsUA.Load().(string); got != DefaultUserAgent {
		t.Fatalf("expected WS handshake User-Agent %q, got %q", DefaultUserAgent, got)
	}
}

func TestQuoteElementsAndAttachments(t *testing.T) {
	ev := &MessageEvent{
		EventType:   EventC2CMessageCreate,
		ID:          "m-quote",
		MessageType: 103,
		Content:     "把这张图发给我",
		Attachments: []Attachment{
			{URL: "https://example.com/dup.png", ContentType: "image/png", Filename: "dup.png"},
		},
		MsgElements: []MsgElement{
			{
				MsgIdx:  "REFIDX_NESTED_0",
				Author:  &Author{Username: "smartyi"},
				Content: "看这张图",
				Attachments: []Attachment{
					{URL: "https://example.com/dup.png", ContentType: "image/png", Filename: "dup.png"},
					{URL: "https://example.com/ref.png", ContentType: "image/png", Filename: "ref.png"},
				},
				MsgElements: []MsgElement{
					{
						Author:  &Author{Username: "Alma"},
						ARKData: &ARKData{ARKName: "card", Fields: map[string]string{"title": "demo", "a": "1"}},
						Attachments: []Attachment{
							{ContentType: "voice", ASRReferText: "你好语音"},
							{URL: "https://example.com/deep.jpg", ContentType: "image/jpeg", Filename: "deep.jpg"},
						},
					},
				},
			},
		},
	}

	if got := ev.RefMsgIdx(); got != "REFIDX_NESTED_0" {
		t.Fatalf("RefMsgIdx = %q, want REFIDX_NESTED_0", got)
	}
	evRef := &MessageEvent{MessageReference: &MessageReference{MessageID: "REF_BY_FIELD"}}
	if got := evRef.RefMsgIdx(); got != "REF_BY_FIELD" {
		t.Fatalf("MessageReference RefMsgIdx = %q, want REF_BY_FIELD", got)
	}

	qt := ev.QuotedElementText()
	for _, want := range []string{"smartyi: 看这张图", "Alma: [卡片] card a=1 title=demo", "[语音]: 你好语音"} {
		if !strings.Contains(qt, want) {
			t.Fatalf("QuotedElementText missing %q in %q", want, qt)
		}
	}

	atts := ev.QuotedAttachments()
	if len(atts) != 3 {
		t.Fatalf("expected 3 deduped quoted attachments (ref.png, voice ASR, deep.jpg), got %d: %+v", len(atts), atts)
	}
	if atts[0].URL != "https://example.com/ref.png" || atts[1].ASRReferText != "你好语音" || atts[2].URL != "https://example.com/deep.jpg" {
		t.Fatalf("unexpected quoted attachments: %+v", atts)
	}
}
