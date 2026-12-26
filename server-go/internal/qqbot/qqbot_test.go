package qqbot

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/yetone/alma/server-go/internal/chanbind"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/qqbotapi"
	"github.com/yetone/alma/server-go/internal/toolapproval"
	"github.com/yetone/alma/server-go/internal/userquestion"
	_ "github.com/ncruces/go-sqlite3/driver"
)

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	stmts := []string{
		`CREATE TABLE workspaces (id TEXT PRIMARY KEY, path TEXT NOT NULL, name TEXT NOT NULL, is_temporary INTEGER NOT NULL DEFAULT 0, show_in_list INTEGER NOT NULL DEFAULT 1, is_session INTEGER NOT NULL DEFAULT 0, is_worktree INTEGER NOT NULL DEFAULT 0, auto_worktree INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`,
		`CREATE TABLE chat_threads (id TEXT PRIMARY KEY, title TEXT, model TEXT, tools TEXT, tools_compact_view TEXT, prompt_app_id TEXT, workspace_id TEXT, artifact_workspace_id TEXT, is_generating INTEGER DEFAULT 0, is_favorited INTEGER DEFAULT 0, is_favorite_pinned INTEGER DEFAULT 0, favorite_pinned_order INTEGER, sidebar_pin_slot INTEGER, is_incognito INTEGER DEFAULT 0, enable_artifacts INTEGER DEFAULT 0, parent_thread_id TEXT, reasoning_effort TEXT DEFAULT 'medium', fast_mode TEXT, skill_ids TEXT, metadata TEXT DEFAULT '{}', created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`,
		`CREATE TABLE chat_messages (id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, message TEXT NOT NULL, parent_id TEXT, slot_id TEXT, depth INTEGER DEFAULT 0, parent_tool_call_id TEXT, timestamp TEXT NOT NULL, metadata TEXT DEFAULT '{}', created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`,
		`CREATE TABLE channel_mappings (id TEXT PRIMARY KEY, platform TEXT NOT NULL, external_chat_id TEXT NOT NULL, external_user_id TEXT NOT NULL, thread_id TEXT NOT NULL, is_active INTEGER DEFAULT 1, attached INTEGER DEFAULT 0, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("exec schema: %v", err)
		}
	}
	return db
}

func encryptTestSecret(t *testing.T, plain, keyB64 string) string {
	t.Helper()
	key, _ := base64.StdEncoding.DecodeString(keyB64)
	block, _ := aes.NewCipher(key)
	gcm, _ := cipher.NewGCM(block)
	nonce := []byte("0123456789ab")
	return base64.StdEncoding.EncodeToString(append(nonce, gcm.Seal(nil, nonce, []byte(plain), nil)...))
}

func TestQRConnectAutoSaveAndAllowlist(t *testing.T) {
	var savedKey string
	var pollCount int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/lite/create_bind_task":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			savedKey = body["key"]
			_, _ = w.Write([]byte(`{"retcode":0,"data":{"task_id":"tk1"}}`))
		case "/lite/poll_bind_result":
			pollCount++
			if pollCount == 1 {
				_, _ = w.Write([]byte(`{"retcode":0,"data":{"status":1}}`))
				return
			}
			enc := encryptTestSecret(t, "secret-xyz", savedKey)
			_, _ = w.Write([]byte(`{"retcode":0,"data":{"status":2,"bot_appid":"998877","bot_encrypt_secret":"` + enc + `","user_openid":"OWNER1"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var storeMu sync.Mutex
	store := jsonx.NewObject()
	store.Set("qqbot", obj("allowlistOnly", true, "allowedUserIds", []any{}))

	svc := New(Config{
		Settings: func(context.Context) (*jsonx.Object, error) {
			storeMu.Lock()
			raw := jsonx.MarshalString(store)
			storeMu.Unlock()
			v, _ := jsonx.Parse([]byte(raw))
			o, _ := jsonx.AsObject(v)
			return o, nil
		},
		SaveSettings: func(_ context.Context, patch func(*jsonx.Object) error) error {
			storeMu.Lock()
			defer storeMu.Unlock()
			return patch(store)
		},
		ConnectBase: srv.URL,
		APIBase:     srv.URL,
		TokenBase:   srv.URL,
		QRPoll:      20 * time.Millisecond,
	})
	defer svc.Close()

	st, err := svc.StartQR(context.Background())
	if err != nil {
		t.Fatalf("StartQR failed: %v", err)
	}
	if st.Val("phase") != "waiting" || !strings.Contains(str(st.Val("connectUrl")), "source=alma") || !strings.HasPrefix(str(st.Val("qrDataUrl")), "data:image/png;base64,") {
		t.Fatalf("unexpected initial qr state: %+v", st)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if svc.QRState().Val("phase") == "completed" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if svc.QRState().Val("phase") != "completed" {
		t.Fatalf("QR bind did not complete: %+v", svc.QRState())
	}
	saved := ReadSettings(store)
	if !saved.Enabled || saved.AppID != "998877" || saved.ClientSecret != "secret-xyz" {
		t.Fatalf("unexpected saved settings: %+v", saved)
	}
	if len(saved.AllowedUserIDs) != 1 || saved.AllowedUserIDs[0] != "OWNER1" {
		t.Fatalf("expected owner openid auto-allowlisted, got %+v", saved.AllowedUserIDs)
	}
}

func TestBridgeC2CStreamVoiceGroupAndCommands(t *testing.T) {
	db := openTestDB(t)
	dataDir := t.TempDir()
	voicePath := filepath.Join(dataDir, "reply.mp3")
	if err := os.WriteFile(voicePath, []byte("mp3-data"), 0o644); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var sentMsgs []map[string]any
	var uploadedFiles []map[string]any
	var wsURL string

	qqSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/app/getAppAccessToken":
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
		case r.URL.Path == "/gateway":
			_, _ = w.Write([]byte(`{"url":"` + wsURL + `"}`))
		case strings.HasSuffix(r.URL.Path, "/files"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			uploadedFiles = append(uploadedFiles, body)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"file_uuid":"fu1","file_info":"fi-mp3","ttl":3600}`))
		case strings.HasSuffix(r.URL.Path, "/messages"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			sentMsgs = append(sentMsgs, body)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"id":"qq-msg-1","ext_info":{"ref_idx":"ref-1"}}`))
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/interactions/"):
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer qqSrv.Close()

	// Seed a desktop thread for /continue testing.
	now := "2026-12-26T00:00:00.000Z"
	_, _ = db.Exec(`INSERT INTO chat_threads (id, title, model, created_at, updated_at) VALUES ('desk-1', 'Desktop Chat', 'p:m', ?, ?)`, now, now)
	_, _ = db.Exec(`INSERT INTO chat_messages (id, thread_id, message, timestamp, created_at, updated_at) VALUES ('dm-1', 'desk-1', '{"role":"user","parts":[{"type":"text","text":"hi"}]}', ?, ?, ?)`, now, now, now)

	// Mock Alma /ws/threads server.
	var almaWSConn *websocket.Conn
	var almaWSMu sync.Mutex
	genReqCh := make(chan *jsonx.Object, 10)
	almaWS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		almaWSMu.Lock()
		almaWSConn = conn
		almaWSMu.Unlock()
		defer conn.CloseNow()
		for {
			_, raw, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			v, _ := jsonx.Parse(raw)
			m, _ := jsonx.AsObject(v)
			if m != nil && m.Val("type") == "generate_response" {
				genReqCh <- sub(m, "data")
			}
		}
	}))
	defer almaWS.Close()
	wsURL = "ws" + strings.TrimPrefix(almaWS.URL, "http") + "/gateway-ws" // unused directly
	almaWSURL := "ws" + strings.TrimPrefix(almaWS.URL, "http")

	store := jsonx.NewObject()
	store.Set("chat", obj("defaultModel", "openai:gpt-4o"))
	store.Set("qqbot", obj(
		"enabled", true,
		"appId", "123",
		"clientSecret", "sec",
		"streaming", true,
		"markdownSupport", true,
		"requireMention", true,
		"interactiveApproval", true,
		"allowlistOnly", true,
		"allowedUserIds", []any{"u1"},
		"allowedChatIds", []any{"g1"},
		"noMentionChatIds", []any{},
	))

	approvals := &toolapproval.Dispatcher{DB: func() *sql.DB { return db }}
	questions := &userquestion.Dispatcher{}

	svc := New(Config{
		DB:           func() *sql.DB { return db },
		Settings:     func(context.Context) (*jsonx.Object, error) { return store, nil },
		DataDir:      dataDir,
		WSURL:        func() string { return almaWSURL },
		APIBase:      qqSrv.URL,
		TokenBase:    qqSrv.URL,
		Approvals:    approvals,
		Questions:    questions,
		BoundChannel: func(context.Context, string, string) (chanbind.Binding, bool) { return chanbind.Binding{}, false },
	})

	b := newBridge(svc, ReadSettings(store))
	b.mu.Lock()
	b.running = true
	b.mu.Unlock()
	b.subscribeInteractions()
	go b.wsLoop()
	go b.inboxLoop()
	go b.clickLoop()
	defer b.stop()
	b.waitForSocket()

	// 1. Blocked non-allowlisted user recorded for 1-click UI chip.
	_ = b.handleMessage(&qqbotapi.MessageEvent{
		EventType: qqbotapi.EventC2CMessageCreate,
		ID:        "blocked-1",
		Content:   "who am i",
		Author:    qqbotapi.Author{UserOpenID: "stranger"},
	})
	if len(svc.blockedList()) != 1 {
		t.Fatalf("expected 1 blocked entry, got %d", len(svc.blockedList()))
	}

	// 2. Non-@ group message dropped by mention gate.
	_ = b.handleMessage(&qqbotapi.MessageEvent{
		EventType:   qqbotapi.EventGroupMessageCreate,
		ID:          "grp-skip",
		Content:     "chatter",
		GroupOpenID: "g1",
		Author:      qqbotapi.Author{MemberOpenID: "u1"},
	})
	select {
	case <-genReqCh:
		t.Fatalf("expected non-@ group message to be dropped")
	case <-time.After(100 * time.Millisecond):
	}

	// 3. C2C message with voice asr_refer_text triggers generate_response with prefixed c2c: chatId.
	_ = b.handleMessage(&qqbotapi.MessageEvent{
		EventType: qqbotapi.EventC2CMessageCreate,
		ID:        "in-1",
		Content:   "",
		Author:    qqbotapi.Author{UserOpenID: "u1"},
		Attachments: []qqbotapi.Attachment{
			{ContentType: "audio/silk", ASRReferText: "帮我生成语音"},
		},
	})
	gen := <-genReqCh
	tid := str(gen.Val("threadId"))
	um := sub(gen, "userMessage")
	if !strings.Contains(jsonx.MarshalString(um), "[语音]: 帮我生成语音") {
		t.Fatalf("expected asr_refer_text in userMessage: %s", jsonx.MarshalString(um))
	}
	if !strings.Contains(str(gen.Val("ephemeralContext")), "c2c:u1") {
		t.Fatalf("expected c2c:u1 in ephemeralContext")
	}

	// 4. Test real Alma incremental stream:
	//    - message_added puts storage row ID in data.id (not data.message.id)
	//    - deltas arrive as text_append & part_add (and repeated message_added must not duplicate opening text)
	finalText := "好的！第一段和第二段\n" + voicePath
	assistantJSON, _ := json.Marshal(map[string]any{
		"role":  "assistant",
		"parts": []map[string]any{{"type": "text", "text": finalText}},
	})
	_, _ = db.Exec(`INSERT INTO chat_messages (id, thread_id, message, timestamp, created_at, updated_at) VALUES ('asst-1', ?, ?, ?, ?, ?)`, tid, string(assistantJSON), now, now, now)

	sendWS := func(v any) {
		raw, _ := json.Marshal(v)
		almaWSMu.Lock()
		c := almaWSConn
		almaWSMu.Unlock()
		_ = c.Write(context.Background(), websocket.MessageText, raw)
	}
	sendWS(map[string]any{
		"type": "message_added",
		"data": map[string]any{
			"id":       "asst-1",
			"threadId": tid,
			"message":  map[string]any{"id": "ui-1", "role": "assistant", "parts": []map[string]any{{"type": "text", "text": "好的！"}}},
		},
	})
	// Duplicate re-announcement must be ignored by countedText prefix dedup.
	sendWS(map[string]any{
		"type": "message_added",
		"data": map[string]any{
			"id":       "asst-1",
			"threadId": tid,
			"message":  map[string]any{"id": "ui-1", "role": "assistant", "parts": []map[string]any{{"type": "text", "text": "好的！"}}},
		},
	})
	sendWS(map[string]any{
		"type": "message_delta",
		"data": map[string]any{
			"threadId":  tid,
			"messageId": "asst-1",
			"deltas": []map[string]any{
				{"type": "text_append", "partType": "text", "text": "第一段"},
				{"type": "part_add", "part": map[string]any{"type": "text", "text": "和第二段"}},
				{"type": "text-delta", "textDelta": "\n" + voicePath},
			},
		},
	})
	sendWS(map[string]any{
		"type": "generation_completed",
		"data": map[string]any{"threadId": tid, "assistantMessageId": "asst-1"},
	})

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		uf := len(uploadedFiles)
		mu.Unlock()
		if uf > 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	mu.Lock()
	var sawStreamEnd, sawVoiceUpload bool
	for _, m := range sentMsgs {
		if st, ok := m["stream"].(map[string]any); ok && int(st["state"].(float64)) == qqbotapi.StreamStateEnd {
			sawStreamEnd = true
		}
	}
	for _, f := range uploadedFiles {
		if int(f["file_type"].(float64)) == qqbotapi.MediaVoice {
			sawVoiceUpload = true
		}
	}
	mu.Unlock()
	if !sawStreamEnd {
		t.Fatalf("expected C2C incremental stream state=10 completion, got %+v", sentMsgs)
	}
	var streamed strings.Builder
	for _, m := range sentMsgs {
		if _, ok := m["stream"]; ok {
			if md, ok := m["markdown"].(map[string]any); ok {
				if c, ok := md["content"].(string); ok {
					streamed.WriteString(c)
				}
			}
		}
	}
	if got := streamed.String(); got != "好的！第一段和第二段" {
		t.Fatalf("expected exact streamed text without path leakage or duplication, got %q", got)
	}
	if !sawVoiceUpload {
		t.Fatalf("expected outbound .mp3 uploaded as MediaVoice (3), got %+v", uploadedFiles)
	}

	// 5. Slash command /continue attaches to desktop thread.
	handled, err := b.handleCommand(&qqbotapi.MessageEvent{
		EventType: qqbotapi.EventC2CMessageCreate,
		ID:        "cmd-cont",
		Author:    qqbotapi.Author{UserOpenID: "u1"},
	}, "c2c:u1", "/continue 1")
	if !handled || err != nil {
		t.Fatalf("/continue failed: handled=%v err=%v", handled, err)
	}
	if got := b.activeThreadID("c2c:u1"); got != "desk-1" {
		t.Fatalf("expected attached thread desk-1, got %q", got)
	}
}

func TestChatSendAndCronSend(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		gotPath = r.URL.Path
		_, _ = w.Write([]byte(`{"id":"sent-1"}`))
	}))
	defer srv.Close()

	store := jsonx.NewObject()
	store.Set("qqbot", obj("enabled", true, "appId", "1", "clientSecret", "s", "markdownSupport", true))
	svc := New(Config{
		Settings:  func(context.Context) (*jsonx.Object, error) { return store, nil },
		APIBase:   srv.URL,
		TokenBase: srv.URL,
	})
	svc.mu.Lock()
	svc.b = newBridge(svc, ReadSettings(store))
	svc.mu.Unlock()
	defer svc.Close()

	if err := svc.CronSend(context.Background(), "group:G999", "hello cron"); err != nil {
		t.Fatalf("CronSend failed: %v", err)
	}
	if gotPath != "/v2/groups/G999/messages" {
		t.Fatalf("expected group path, got %q", gotPath)
	}
	out, _ := svc.ChatSend(context.Background(), obj("chatId", "c2c:U888", "kind", "text", "text", "hi"))
	if out.Val("sent") != true || gotPath != "/v2/users/U888/messages" {
		t.Fatalf("ChatSend unexpected: out=%+v path=%q", out, gotPath)
	}
}

func TestInteractiveApprovalsAndQuestions(t *testing.T) {
	t.Setenv("ALMA_TOOL_APPROVAL", "ask")
	var mu sync.Mutex
	var sentBodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		if strings.HasPrefix(r.URL.Path, "/interactions/") {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		var raw json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&raw)
		mu.Lock()
		sentBodies = append(sentBodies, string(raw))
		mu.Unlock()
		_, _ = w.Write([]byte(`{"id":"m1"}`))
	}))
	defer srv.Close()

	waitBody := func(substr string) string {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			for _, body := range sentBodies {
				if strings.Contains(body, substr) {
					mu.Unlock()
					return body
				}
			}
			mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("timed out waiting for %q in %v", substr, sentBodies)
		return ""
	}

	var svc *Service
	approvals := &toolapproval.Dispatcher{
		InteractiveChannel: func(p string) bool { return p == Platform && svc != nil && svc.InteractiveEnabled() },
	}
	questions := &userquestion.Dispatcher{}
	store := jsonx.NewObject()
	store.Set("qqbot", obj("enabled", true, "appId", "1", "clientSecret", "s", "interactiveApproval", true, "markdownSupport", true))
	svc = New(Config{
		Settings:  func(context.Context) (*jsonx.Object, error) { return store, nil },
		Approvals: approvals,
		Questions: questions,
		APIBase:   srv.URL,
		TokenBase: srv.URL,
	})
	b := newBridge(svc, ReadSettings(store))
	svc.mu.Lock()
	svc.b = b
	svc.mu.Unlock()
	b.subscribeInteractions()
	defer svc.Close()

	if !svc.InteractiveEnabled() {
		t.Fatal("expected InteractiveEnabled() to be true when bridge is live")
	}

	target := qqbotapi.Target{Scope: qqbotapi.ScopeGroup, ID: "G1"}
	chatID := qqbotapi.FormatChatID(qqbotapi.ScopeGroup, "G1")
	b.mu.Lock()
	b.pending["th-1"] = &turn{threadID: "th-1", chatID: chatID, senderID: "U1", target: target, msgID: "in-1"}
	b.mu.Unlock()

	// 1. Tool approval: verify real "show" event, SpecifyUserIDs, bystander denial, and requester allow_once.
	decCh := make(chan toolapproval.Decision, 1)
	go func() {
		decCh <- approvals.Request(context.Background(), toolapproval.InputFrom(obj(
			"source", "bash",
			"title", "Run command",
			"message", "Execute echo",
			"threadId", "th-1",
			"metadata", obj("source", "qqbot", "command", "echo hello"),
		)))
	}()

	card := waitBody("echo hello")
	if strings.Contains(card, "specify_user_ids") || !strings.Contains(card, `"permission":{"type":2}`) {
		t.Fatalf("expected group button permission.type=2 without specify_user_ids, got %s", card)
	}
	assertValidKeyboard := func(body string) {
		t.Helper()
		var payload struct {
			Keyboard struct {
				Content struct {
					Rows []struct {
						Buttons []struct {
							ID      string `json:"id"`
							GroupID string `json:"group_id"`
						} `json:"buttons"`
					} `json:"rows"`
				} `json:"content"`
			} `json:"keyboard"`
		}
		if err := json.Unmarshal([]byte(body), &payload); err != nil {
			t.Fatalf("unmarshal card: %v body=%s", err, body)
		}
		seenIDs := map[string]bool{}
		count := 0
		for _, r := range payload.Keyboard.Content.Rows {
			for _, btn := range r.Buttons {
				count++
				if btn.ID == "" || len(btn.ID) > 40 {
					t.Fatalf("invalid button id %q in %s", btn.ID, body)
				}
				if seenIDs[btn.ID] {
					t.Fatalf("duplicate button id %q in %s", btn.ID, body)
				}
				seenIDs[btn.ID] = true
				if len(btn.GroupID) > 16 {
					t.Fatalf("group_id %q exceeds 16 chars in %s", btn.GroupID, body)
				}
			}
		}
		if count == 0 {
			t.Fatalf("expected keyboard buttons in %s", body)
		}
	}
	assertValidKeyboard(card)
	b.mu.Lock()
	var reqID string
	for k := range b.pendingA {
		reqID = k
	}
	b.mu.Unlock()
	if reqID == "" {
		t.Fatal("expected pendingA to record approval requestId")
	}

	// Bystander U2 click must be ignored.
	b.handleInteraction(&qqbotapi.InteractionEvent{
		ID:          "int-deny",
		ChatType:    1,
		GroupOpenID: "G1",
		Data: qqbotapi.InteractionData{
			Resolved: qqbotapi.InteractionResolved{ButtonData: approvalBtnPrefix + reqID + ":deny", UserID: "U2"},
		},
	})
	select {
	case dec := <-decCh:
		t.Fatalf("bystander should not resolve approval: %+v", dec)
	case <-time.After(50 * time.Millisecond):
	}

	// Originating requester U1 click approves.
	b.handleInteraction(&qqbotapi.InteractionEvent{
		ID:          "int-allow",
		ChatType:    1,
		GroupOpenID: "G1",
		Data: qqbotapi.InteractionData{
			Resolved: qqbotapi.InteractionResolved{ButtonData: approvalBtnPrefix + reqID + ":allow_once", UserID: "U1"},
		},
	})
	dec := <-decCh
	if !dec.Approved || dec.Action != "allow_once" {
		t.Fatalf("expected allow_once approved decision, got %+v", dec)
	}

	// 2. Multi-question AskUserQuestion: Q1 inline buttons (scoped to U1), Q2 free-text ("custom").
	qResCh := make(chan userquestion.Result, 1)
	go func() {
		qResCh <- questions.Request(context.Background(), userquestion.Input{
			ThreadID: "th-1",
			Questions: []any{
				obj("question", "Language?", "options", []any{obj("label", "Go"), obj("label", "Rust")}),
				obj("question", "Why?"),
			},
		})
	}()

	q1Body := waitBody("Language?")
	if !strings.Contains(q1Body, "(1/2)") || strings.Contains(q1Body, "specify_user_ids") || !strings.Contains(q1Body, `"permission":{"type":2}`) {
		t.Fatalf("unexpected Q1 body: %s", q1Body)
	}
	assertValidKeyboard(q1Body)
	b.mu.Lock()
	pq := b.pendingQ[chatID]
	b.mu.Unlock()
	if pq == nil {
		t.Fatal("expected pendingQ entry")
	}

	// Bystander click on Q1 ignored.
	b.handleInteraction(&qqbotapi.InteractionEvent{
		ID:          "q-bystander",
		ChatType:    1,
		GroupOpenID: "G1",
		Data: qqbotapi.InteractionData{
			Resolved: qqbotapi.InteractionResolved{ButtonData: questionBtnPrefix + pq.reqID + ":0:0", UserID: "U2"},
		},
	})
	// Requester clicks option 0 ("Go") -> advances to Q2.
	b.handleInteraction(&qqbotapi.InteractionEvent{
		ID:          "q-u1",
		ChatType:    1,
		GroupOpenID: "G1",
		Data: qqbotapi.InteractionData{
			Resolved: qqbotapi.InteractionResolved{ButtonData: questionBtnPrefix + pq.reqID + ":0:0", UserID: "U1"},
		},
	})
	waitBody("(2/2) Why?")

	// Bystander text must not consume Q2.
	if b.tryConsumePendingQuestion(chatID, "U2", target, "m-u2", "hijack") {
		t.Fatal("bystander text must not consume pending question")
	}
	// Requester replies free text -> submits action="accept" with custom field.
	if !b.tryConsumePendingQuestion(chatID, "U1", target, "m-u1", "fast and simple") {
		t.Fatal("expected requester text to consume Q2")
	}
	qRes := <-qResCh
	if qRes.Action != "accept" || len(qRes.Answers) != 2 {
		t.Fatalf("unexpected question result: %+v", qRes)
	}
	a0, _ := jsonx.AsObject(qRes.Answers[0])
	a1, _ := jsonx.AsObject(qRes.Answers[1])
	if jsonx.MarshalString(a0.Val("selected")) != `["Go"]` || a1.Val("custom") != "fast and simple" {
		t.Fatalf("unexpected answers: a0=%s a1=%s", jsonx.MarshalString(a0), jsonx.MarshalString(a1))
	}

	// 3. Resolved event clears stale pendingQ so subsequent messages are not swallowed.
	qResCh2 := make(chan userquestion.Result, 1)
	go func() {
		qResCh2 <- questions.Request(context.Background(), userquestion.Input{
			ThreadID:  "th-1",
			Questions: []any{obj("question", "Cancelled?")},
		})
	}()
	waitBody("Cancelled?")
	b.mu.Lock()
	pq2 := b.pendingQ[chatID]
	b.mu.Unlock()
	if pq2 == nil {
		t.Fatal("expected pendingQ for second question")
	}
	questions.Respond(pq2.reqID, obj("action", "decline"))
	<-qResCh2
	time.Sleep(30 * time.Millisecond)
	if b.tryConsumePendingQuestion(chatID, "U1", target, "m-after", "normal message") {
		t.Fatal("stale pendingQ must not swallow message after resolved event")
	}
}

func TestSettingsHotUpdateAndGatewayCache(t *testing.T) {
	var mu sync.Mutex
	var gwCalls int
	var lastUA string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastUA = r.Header.Get("User-Agent")
		mu.Unlock()
		switch r.URL.Path {
		case "/app/getAppAccessToken":
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
		case "/gateway":
			mu.Lock()
			gwCalls++
			mu.Unlock()
			_, _ = w.Write([]byte(`{"url":"wss://gw.example/ws"}`))
		}
	}))
	defer srv.Close()

	prev := jsonx.NewObject()
	prev.Set("qqbot", obj("enabled", true, "appId", "123", "clientSecret", "sec", "streaming", true, "markdownSupport", true, "interactiveApproval", true, "defaultModel", "m1"))
	svc := New(Config{
		Settings:  func(context.Context) (*jsonx.Object, error) { return prev, nil },
		APIBase:   srv.URL,
		TokenBase: srv.URL,
		UserAgent: "Alma/0.4.3085 QQBot/1.0",
	})
	defer svc.Close()

	// First Test() fetches and caches /gateway; second Test() reuses cache.
	if err := svc.Test(context.Background(), "123", "sec"); err != nil {
		t.Fatalf("Test #1 failed: %v", err)
	}
	if err := svc.Test(context.Background(), "123", "sec"); err != nil {
		t.Fatalf("Test #2 failed: %v", err)
	}
	mu.Lock()
	if gwCalls != 1 || lastUA != "Alma/0.4.3085 QQBot/1.0" {
		mu.Unlock()
		t.Fatalf("expected gwCalls=1 and custom UA, got gwCalls=%d ua=%q", gwCalls, lastUA)
	}
	mu.Unlock()

	// Hot-updating non-connection settings keeps the exact same bridge pointer (no reconnect).
	b0 := newBridge(svc, ReadSettings(prev))
	svc.mu.Lock()
	svc.b = b0
	svc.mu.Unlock()

	next := jsonx.NewObject()
	next.Set("qqbot", obj("enabled", true, "appId", "123", "clientSecret", "sec", "streaming", false, "markdownSupport", false, "interactiveApproval", true, "defaultModel", "m2", "allowedUserIds", []any{"u9"}))
	svc.SettingsWritten(prev, next)

	if svc.runningBridge() != b0 {
		t.Fatal("expected non-connection settings change to hot-update without restarting bridge")
	}
	cur := b0.settings()
	if cur.Streaming || cur.MarkdownSupport || cur.DefaultModel != "m2" || len(cur.AllowedUserIDs) != 1 || cur.AllowedUserIDs[0] != "u9" {
		t.Fatalf("unexpected hot-updated settings: %+v", cur)
	}
}

func TestGroupBotRoutingAndChanbindBotID(t *testing.T) {
	db := openTestDB(t)
	var mu sync.Mutex
	var sentBodies []string
	qqSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		var raw json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&raw)
		mu.Lock()
		sentBodies = append(sentBodies, string(raw))
		mu.Unlock()
		_, _ = w.Write([]byte(`{"id":"m1"}`))
	}))
	defer qqSrv.Close()

	genReqCh := make(chan *jsonx.Object, 4)
	almaWS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, raw, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			v, _ := jsonx.Parse(raw)
			m, _ := jsonx.AsObject(v)
			if m != nil && m.Val("type") == "generate_response" {
				genReqCh <- sub(m, "data")
			}
		}
	}))
	defer almaWS.Close()

	store := jsonx.NewObject()
	store.Set("chat", obj("defaultModel", "p:default"))
	store.Set("qqbot", obj("enabled", true, "appId", "1", "clientSecret", "s", "requireMention", true, "markdownSupport", true))

	svc := New(Config{
		DB:        func() *sql.DB { return db },
		Settings:  func(context.Context) (*jsonx.Object, error) { return store, nil },
		WSURL:     func() string { return "ws" + strings.TrimPrefix(almaWS.URL, "http") },
		APIBase:   qqSrv.URL,
		TokenBase: qqSrv.URL,
		ResolveGroupBot: func(_ context.Context, platform, chatID, text string) (string, string, string, bool) {
			if platform == "qqbot" && chatID == "group:g42" && strings.Contains(text, "designer") {
				return "bot-design", "p:design", "[Designer]", true
			}
			return "", "", "", false
		},
	})
	b := newBridge(svc, ReadSettings(store))
	go b.wsLoop()
	defer b.stop()
	b.waitForSocket()

	// Non-@ group message bypasses mention gate because ResolveGroupBot matched.
	if err := b.handleMessage(&qqbotapi.MessageEvent{
		EventType:   qqbotapi.EventGroupMessageCreate,
		ID:          "grp-bot-1",
		GroupOpenID: "g42",
		Content:     "hey designer help me review this",
		Author:      qqbotapi.Author{MemberOpenID: "u1"},
	}); err != nil {
		t.Fatalf("handleMessage failed: %v", err)
	}
	gen := <-genReqCh
	if gen.Val("botId") != "bot-design" || gen.Val("model") != "p:design" {
		t.Fatalf("expected group bot routing (bot-design / p:design), got %s", jsonx.MarshalString(gen))
	}
	tid := str(gen.Val("threadId"))
	now := "2026-12-26T00:00:00.000Z"
	_, _ = db.Exec(`INSERT INTO chat_messages (id, thread_id, message, timestamp, created_at, updated_at) VALUES ('a1', ?, '{"role":"assistant","parts":[{"type":"text","text":"Looks clean!"}]}', ?, ?, ?)`, tid, now, now, now)
	b.complete(tid, "a1")

	mu.Lock()
	defer mu.Unlock()
	if len(sentBodies) == 0 || !strings.Contains(sentBodies[len(sentBodies)-1], "[Designer]") {
		t.Fatalf("expected [Designer] badge prefix in group reply, got %v", sentBodies)
	}
}

func TestFeishuParityFeatures(t *testing.T) {
	db := openTestDB(t)
	tmpDir := t.TempDir()
	toolFile := filepath.Join(tmpDir, "chart.png")
	if err := os.WriteFile(toolFile, []byte("pngdata"), 0o644); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var sentBodies []string
	var uploadedFiles int
	qqSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, "/files") {
			mu.Lock()
			uploadedFiles++
			mu.Unlock()
			_, _ = w.Write([]byte(`{"file_info":"fi-tool"}`))
			return
		}
		var raw json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&raw)
		mu.Lock()
		sentBodies = append(sentBodies, string(raw))
		mu.Unlock()
		_, _ = w.Write([]byte(`{"id":"m1"}`))
	}))
	defer qqSrv.Close()

	store := jsonx.NewObject()
	store.Set("qqbot", obj("enabled", true, "appId", "1", "clientSecret", "s", "requireMention", true, "markdownSupport", true))
	svc := New(Config{
		DB:        func() *sql.DB { return db },
		Settings:  func(context.Context) (*jsonx.Object, error) { return store, nil },
		DataDir:   tmpDir,
		APIBase:   qqSrv.URL,
		TokenBase: qqSrv.URL,
		BoundChannel: func(_ context.Context, platform, chatID string) (chanbind.Binding, bool) {
			if platform == "qqbot" && chatID == "c2c:bound-user" {
				return chanbind.Binding{BotID: "mira", BotName: "Mira", ThreadID: "dm-mira"}, true
			}
			return chanbind.Binding{}, false
		},
	})
	b := newBridge(svc, ReadSettings(store))
	svc.mu.Lock()
	svc.b = b
	svc.mu.Unlock()
	defer svc.Close()

	// 1. Heartbeat GroupStatus & ClearSkipped.
	_ = b.handleMessage(&qqbotapi.MessageEvent{
		EventType:   qqbotapi.EventGroupMessageCreate,
		ID:          "skip-1",
		GroupOpenID: "G-hb",
		Content:     "casual chatter",
		Author:      qqbotapi.Author{MemberOpenID: "u1", Username: "Alice"},
	})
	gs := svc.GroupStatus()
	if len(gs) != 1 {
		t.Fatalf("expected 1 tracked group, got %d", len(gs))
	}
	go0, _ := jsonx.AsObject(gs[0])
	if go0.Val("chatId") != "group:G-hb" || go0.Val("platform") != "qqbot" || int(jsonx.ToNumber(go0.Val("skippedCount"))) != 1 {
		t.Fatalf("unexpected group status: %s", jsonx.MarshalString(go0))
	}
	svc.ClearSkipped("group:G-hb")
	go0, _ = jsonx.AsObject(svc.GroupStatus()[0])
	if int(jsonx.ToNumber(go0.Val("skippedCount"))) != 0 {
		t.Fatalf("expected skippedCount=0 after ClearSkipped, got %s", jsonx.MarshalString(go0))
	}

	// 2. chanbind.LockedReply on /new, /thread, /continue.
	handled, err := b.handleCommand(&qqbotapi.MessageEvent{
		EventType: qqbotapi.EventC2CMessageCreate,
		ID:        "cmd-lock",
		Author:    qqbotapi.Author{UserOpenID: "bound-user"},
	}, "c2c:bound-user", "/new")
	if !handled || err != nil {
		t.Fatalf("expected /new handled on bound chat: %v %v", handled, err)
	}
	mu.Lock()
	if len(sentBodies) != 1 || !strings.Contains(sentBodies[0], "Mira") {
		mu.Unlock()
		t.Fatalf("expected chanbind LockedReply mentioning Mira, got %v", sentBodies)
	}
	sentBodies = nil
	mu.Unlock()

	// 3. Silent reply (NO_REPLY) sends nothing.
	now := "2026-12-26T00:00:00.000Z"
	_, _ = db.Exec(`INSERT INTO chat_threads (id, title, model, created_at, updated_at) VALUES ('t-sil', 'Sil', 'p:m', ?, ?)`, now, now)
	_, _ = db.Exec(`INSERT INTO chat_messages (id, thread_id, message, timestamp, created_at, updated_at) VALUES ('m-sil', 't-sil', '{"role":"assistant","parts":[{"type":"text","text":"NO_REPLY"}]}', ?, ?, ?)`, now, now, now)
	b.mu.Lock()
	b.pending["t-sil"] = &turn{threadID: "t-sil", chatID: "group:G-hb", target: qqbotapi.Target{Scope: qqbotapi.ScopeGroup, ID: "G-hb"}, msgID: "in-sil", isGroup: true, stopWatch: make(chan struct{})}
	b.mu.Unlock()
	b.complete("t-sil", "m-sil")
	mu.Lock()
	if len(sentBodies) != 0 {
		mu.Unlock()
		t.Fatalf("NO_REPLY must send nothing, got %v", sentBodies)
	}
	mu.Unlock()

	// 4. Group LLM_EMPTY_STREAM error is suppressed.
	b.mu.Lock()
	b.pending["t-err"] = &turn{threadID: "t-err", chatID: "group:G-hb", target: qqbotapi.Target{Scope: qqbotapi.ScopeGroup, ID: "G-hb"}, msgID: "in-err", isGroup: true, stopWatch: make(chan struct{})}
	b.mu.Unlock()
	b.fail("t-err", "LLM_EMPTY_STREAM: empty response")
	mu.Lock()
	if len(sentBodies) != 0 {
		mu.Unlock()
		t.Fatalf("group empty-stream error must be suppressed, got %v", sentBodies)
	}
	mu.Unlock()

	// 5. Foreign turn completion (source != "qqbot") is ignored.
	b.mu.Lock()
	b.pending["t-for"] = &turn{threadID: "t-for", chatID: "c2c:u1", target: qqbotapi.Target{Scope: qqbotapi.ScopeC2C, ID: "u1"}, msgID: "in-for", stopWatch: make(chan struct{})}
	b.mu.Unlock()
	b.handleWS(obj("type", "generation_completed", "data", obj("threadId", "t-for", "source", "chat", "assistantMessageId", "x")))
	if b.pendingForThread("t-for") == nil {
		t.Fatal("foreign generation_completed must not complete pending qqbot turn")
	}
	b.take("t-for")

	// 6. Tool-result file auto-send via chanops.ToolResultFilesFor.
	toolMsg, _ := json.Marshal(map[string]any{
		"role": "assistant",
		"parts": []any{
			map[string]any{"type": "text", "text": "已生成图表"},
			map[string]any{"type": "tool-Bash", "state": "output-available", "result": "saved to " + toolFile},
		},
	})
	_, _ = db.Exec(`INSERT INTO chat_threads (id, title, model, created_at, updated_at) VALUES ('t-tool', 'Tool', 'p:m', ?, ?)`, now, now)
	_, _ = db.Exec(`INSERT INTO chat_messages (id, thread_id, message, timestamp, created_at, updated_at) VALUES ('m-tool', 't-tool', ?, ?, ?, ?)`, string(toolMsg), now, now, now)
	b.mu.Lock()
	b.pending["t-tool"] = &turn{threadID: "t-tool", chatID: "c2c:u1", target: qqbotapi.Target{Scope: qqbotapi.ScopeC2C, ID: "u1"}, msgID: "in-tool", stopWatch: make(chan struct{})}
	b.mu.Unlock()
	b.complete("t-tool", "m-tool")
	mu.Lock()
	defer mu.Unlock()
	if uploadedFiles != 1 {
		t.Fatalf("expected 1 auto-uploaded tool-result file, got %d", uploadedFiles)
	}
}

func TestApprovalFallbackAndTextReply(t *testing.T) {
	t.Setenv("ALMA_TOOL_APPROVAL", "ask")
	for _, failStatus := range []int{http.StatusBadRequest, http.StatusForbidden} {
		t.Run(http.StatusText(failStatus), func(t *testing.T) {
			var mu sync.Mutex
			var sentBodies []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/app/getAppAccessToken" {
					_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
					return
				}
				var raw json.RawMessage
				_ = json.NewDecoder(r.Body).Decode(&raw)
				body := string(raw)
				mu.Lock()
				sentBodies = append(sentBodies, body)
				mu.Unlock()
				if strings.Contains(body, `"msg_type":2`) {
					w.WriteHeader(failStatus)
					if failStatus == http.StatusBadRequest {
						_, _ = w.Write([]byte(`{"code":40011021,"message":"请求参数rows.buttons.group_id无效"}`))
					} else {
						_, _ = w.Write([]byte(`{"code":40300001,"message":"keyboard forbidden"}`))
					}
					return
				}
				_, _ = w.Write([]byte(`{"id":"m-plain"}`))
			}))
			defer srv.Close()

			waitMatch := func(pred func(string) bool, desc string) string {
				t.Helper()
				deadline := time.Now().Add(3 * time.Second)
				for time.Now().Before(deadline) {
					mu.Lock()
					for _, body := range sentBodies {
						if pred(body) {
							mu.Unlock()
							return body
						}
					}
					mu.Unlock()
					time.Sleep(10 * time.Millisecond)
				}
				mu.Lock()
				defer mu.Unlock()
				t.Fatalf("status %d: timed out waiting for %s in %v", failStatus, desc, sentBodies)
				return ""
			}

			var svc *Service
			approvals := &toolapproval.Dispatcher{
				InteractiveChannel: func(p string) bool { return p == Platform && svc != nil && svc.InteractiveEnabled() },
			}
			store := jsonx.NewObject()
			store.Set("qqbot", obj("enabled", true, "appId", "1", "clientSecret", "s", "interactiveApproval", true, "markdownSupport", true))
			svc = New(Config{
				Settings:  func(context.Context) (*jsonx.Object, error) { return store, nil },
				Approvals: approvals,
				APIBase:   srv.URL,
				TokenBase: srv.URL,
			})
			b := newBridge(svc, ReadSettings(store))
			svc.mu.Lock()
			svc.b = b
			svc.mu.Unlock()
			b.subscribeInteractions()
			defer svc.Close()

			c2cTarget := qqbotapi.Target{Scope: qqbotapi.ScopeC2C, ID: "U1"}
			c2cChat := qqbotapi.FormatChatID(qqbotapi.ScopeC2C, "U1")
			b.mu.Lock()
			b.pending["th-c2c"] = &turn{threadID: "th-c2c", chatID: c2cChat, senderID: "U1", target: c2cTarget, msgID: "in-1"}
			b.mu.Unlock()

			decCh := make(chan toolapproval.Decision, 1)
			go func() {
				decCh <- approvals.Request(context.Background(), toolapproval.InputFrom(obj(
					"source", "bash",
					"title", "Allow Bash?",
					"message", "Run ls",
					"threadId", "th-c2c",
					"metadata", obj("source", "qqbot", "command", "ls -la"),
				)))
			}()

			// First attempt must be msg_type=2 with C2C permission.type=2 (no specify_user_ids).
			mdCard := waitMatch(func(s string) bool { return strings.Contains(s, `"msg_type":2`) && strings.Contains(s, "ls -la") }, "markdown card")
			if strings.Contains(mdCard, "specify_user_ids") || !strings.Contains(mdCard, `"type":2`) {
				t.Fatalf("status %d: expected C2C permission.type=2 without specify_user_ids, got %s", failStatus, mdCard)
			}

			// Fallback must be msg_type=0 plain text with hints, no raw ** and no keyboard.
			plainCard := waitMatch(func(s string) bool { return strings.Contains(s, `"msg_type":0`) && strings.Contains(s, "ls -la") }, "plain fallback")
			if strings.Contains(plainCard, "**") || strings.Contains(plainCard, `"keyboard"`) {
				t.Fatalf("status %d: plain fallback must not contain raw markdown or keyboard, got %s", failStatus, plainCard)
			}
			if !strings.Contains(plainCard, "1 允许一次 / 2 始终允许 / 3 拒绝") {
				t.Fatalf("status %d: plain fallback missing reply hint: %s", failStatus, plainCard)
			}

			// Unrelated message must NOT be swallowed.
			if b.tryConsumePendingApproval(c2cChat, "U1", c2cTarget, "in-2", "你好") {
				t.Fatalf("status %d: unrelated text must not be swallowed", failStatus)
			}

			// Empty senderID must NOT bypass ownership check.
			if b.tryConsumePendingApproval(c2cChat, "", c2cTarget, "in-empty", "1") {
				t.Fatalf("status %d: empty senderID must not resolve approval", failStatus)
			}

			// Reply "1" resolves allow_once silently (no ack message sent).
			if !b.tryConsumePendingApproval(c2cChat, "U1", c2cTarget, "in-3", "1") {
				t.Fatalf("status %d: expected reply '1' to resolve approval", failStatus)
			}
			dec := <-decCh
			if !dec.Approved || dec.Action != "allow_once" {
				t.Fatalf("status %d: expected allow_once, got %+v", failStatus, dec)
			}
			time.Sleep(50 * time.Millisecond)
			mu.Lock()
			gotCount := len(sentBodies)
			mu.Unlock()
			if gotCount != 2 {
				t.Fatalf("status %d: expected silent approval (only card + fallback = 2 sends), got %d: %v", failStatus, gotCount, sentBodies)
			}
		})
	}

	// Test allow_always, deny, group bystander rejection, and multi-user non-HOL blocking.
	var mu sync.Mutex
	var sentBodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/getAppAccessToken" {
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
			return
		}
		var raw json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&raw)
		mu.Lock()
		sentBodies = append(sentBodies, string(raw))
		mu.Unlock()
		_, _ = w.Write([]byte(`{"id":"m1"}`))
	}))
	defer srv.Close()

	var svc *Service
	approvals := &toolapproval.Dispatcher{
		InteractiveChannel: func(p string) bool { return p == Platform && svc != nil && svc.InteractiveEnabled() },
	}
	store := jsonx.NewObject()
	store.Set("qqbot", obj("enabled", true, "appId", "1", "clientSecret", "s", "interactiveApproval", true, "markdownSupport", false))
	svc = New(Config{
		Settings:  func(context.Context) (*jsonx.Object, error) { return store, nil },
		Approvals: approvals,
		APIBase:   srv.URL,
		TokenBase: srv.URL,
	})
	b := newBridge(svc, ReadSettings(store))
	svc.mu.Lock()
	svc.b = b
	svc.mu.Unlock()
	b.subscribeInteractions()
	defer svc.Close()

	grpTarget := qqbotapi.Target{Scope: qqbotapi.ScopeGroup, ID: "G9"}
	grpChat := qqbotapi.FormatChatID(qqbotapi.ScopeGroup, "G9")
	b.mu.Lock()
	b.pending["th-g"] = &turn{threadID: "th-g", chatID: grpChat, senderID: "U1", target: grpTarget, msgID: "in-g1"}
	b.pending["th-g2"] = &turn{threadID: "th-g2", chatID: grpChat, senderID: "U2", target: grpTarget, msgID: "in-g2"}
	b.mu.Unlock()

	for _, tc := range []struct {
		reply  string
		want   string
		okWant bool
	}{
		{"拒绝", "deny", false},
		{"始终允许", "allow_always", true},
	} {
		decCh := make(chan toolapproval.Decision, 1)
		go func() {
			decCh <- approvals.Request(context.Background(), toolapproval.InputFrom(obj(
				"source", "bash",
				"title", "Allow?",
				"message", "Run cmd",
				"threadId", "th-g",
				"metadata", obj("source", "qqbot", "command", "echo "+tc.want),
			)))
		}()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			b.mu.Lock()
			n := len(b.pendingA)
			b.mu.Unlock()
			if n > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if b.tryConsumePendingApproval(grpChat, "U2", grpTarget, "in-b", tc.reply) {
			t.Fatalf("bystander must not resolve approval via text %q", tc.reply)
		}
		if !b.tryConsumePendingApproval(grpChat, "U1", grpTarget, "in-u", tc.reply) {
			t.Fatalf("expected requester text %q to resolve approval", tc.reply)
		}
		dec := <-decCh
		if dec.Action != tc.want || dec.Approved != tc.okWant {
			t.Fatalf("reply %q: got %+v want action=%s approved=%v", tc.reply, dec, tc.want, tc.okWant)
		}
	}

	// Multi-user group approvals: U2 can resolve their own later approval even while U1's older approval is pending.
	decU1 := make(chan toolapproval.Decision, 1)
	decU2 := make(chan toolapproval.Decision, 1)
	go func() {
		decU1 <- approvals.Request(context.Background(), toolapproval.InputFrom(obj(
			"source", "write_file",
			"title", "Write 1?",
			"threadId", "th-g",
			"metadata", obj("source", "qqbot", "toolName", "write_file", "command", "w1"),
		)))
	}()
	waitPending := func(want int) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			b.mu.Lock()
			n := len(b.pendingA)
			b.mu.Unlock()
			if n >= want {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %d pending approvals", want)
	}
	waitPending(1)
	go func() {
		decU2 <- approvals.Request(context.Background(), toolapproval.InputFrom(obj(
			"source", "read_file",
			"title", "Read 2?",
			"threadId", "th-g2",
			"metadata", obj("source", "qqbot", "toolName", "read_file", "command", "r2"),
		)))
	}()
	waitPending(2)
	if !b.tryConsumePendingApproval(grpChat, "U2", grpTarget, "in-u2-1", "1") {
		t.Fatal("U2 must be able to resolve their own approval without HOL blocking by U1")
	}
	if d2 := <-decU2; !d2.Approved || d2.Action != "allow_once" {
		t.Fatalf("unexpected U2 decision: %+v", d2)
	}
	if !b.tryConsumePendingApproval(grpChat, "U1", grpTarget, "in-u1-3", "3") {
		t.Fatal("U1 must still be able to resolve their approval")
	}
	if d1 := <-decU1; d1.Approved || d1.Action != "deny" {
		t.Fatalf("unexpected U1 decision: %+v", d1)
	}
	b.mu.Lock()
	leftA, leftOrder := len(b.pendingA), len(b.pendingAOrder)
	b.mu.Unlock()
	if leftA != 0 || leftOrder != 0 {
		t.Fatalf("expected pendingA and pendingAOrder empty, got %d / %d", leftA, leftOrder)
	}
}

func TestQuoteImageAndPersistence(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t)
	defer db.Close()

	// Minimal 1x1 PNG bytes.
	pngBytes, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==")

	genReqCh := make(chan *jsonx.Object, 8)
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			_, raw, err := c.Read(r.Context())
			if err != nil {
				return
			}
			v, _ := jsonx.Parse(raw)
			o, _ := jsonx.AsObject(v)
			if o != nil && o.Val("type") == "generate_response" {
				genReqCh <- sub(o, "data")
			}
		}
	}))
	defer wsSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/app/getAppAccessToken":
			_, _ = w.Write([]byte(`{"access_token":"tok","expires_in":7200}`))
		case strings.HasPrefix(r.URL.Path, "/img/"):
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		case strings.HasSuffix(r.URL.Path, "/files"):
			_, _ = w.Write([]byte(`{"file_info":"fi-bot","ttl":3600}`))
		case strings.HasSuffix(r.URL.Path, "/messages"):
			_, _ = w.Write([]byte(`{"id":"m-bot-1","ext_info":{"ref_idx":"REFIDX_BOT_IMG"}}`))
		default:
			_, _ = w.Write([]byte(`{"id":"m-ok"}`))
		}
	}))
	defer apiSrv.Close()

	store := jsonx.NewObject()
	store.Set("qqbot", obj("enabled", true, "appId", "1", "clientSecret", "s", "defaultModel", "p:m", "streaming", false, "markdownSupport", true))
	wsURL := "ws" + strings.TrimPrefix(wsSrv.URL, "http")
	cfg := Config{
		DB:        func() *sql.DB { return db },
		DataDir:   dir,
		WSURL:     func() string { return wsURL },
		Settings:  func(context.Context) (*jsonx.Object, error) { return store, nil },
		APIBase:   apiSrv.URL,
		TokenBase: apiSrv.URL,
		Backoff:   10 * time.Millisecond,
	}

	// 1. Inbound image-only message (empty text) caches local path to qqbot-refs.json.
	svc1 := New(cfg)
	b1 := newBridge(svc1, ReadSettings(store))
	go b1.wsLoop()
	b1.waitForSocket()
	if err := b1.handleMessage(&qqbotapi.MessageEvent{
		EventType:    qqbotapi.EventC2CMessageCreate,
		ID:           "img-msg-1",
		Content:      "",
		Author:       qqbotapi.Author{UserOpenID: "u1", Username: "smartyi"},
		Attachments:  []qqbotapi.Attachment{{URL: apiSrv.URL + "/img/one.png", ContentType: "image/png", Filename: "one.png"}},
		MessageScene: &qqbotapi.MessageScene{Ext: []string{"msg_idx=REFIDX_IMG1"}},
	}); err != nil {
		b1.stop()
		t.Fatalf("handleMessage image-only: %v", err)
	}
	<-genReqCh
	b1.stop()

	refFile := filepath.Join(dir, "qqbot-refs.json")
	if _, err := os.Stat(refFile); err != nil {
		t.Fatalf("expected persisted qqbot-refs.json: %v", err)
	}

	// 2. Simulate restart: fresh bridge loads REFIDX_IMG1 from disk.
	svc2 := New(cfg)
	b2 := newBridge(svc2, ReadSettings(store))
	go b2.wsLoop()
	defer b2.stop()
	b2.waitForSocket()

	entry, ok := b2.lookupRef("REFIDX_IMG1")
	if !ok || len(entry.Images) != 1 {
		t.Fatalf("expected REFIDX_IMG1 with 1 image loaded after restart, got ok=%v entry=%+v", ok, entry)
	}

	// 3. Quote REFIDX_IMG1 by text -> quoted image path + base64 image part included.
	if err := b2.handleMessage(&qqbotapi.MessageEvent{
		EventType:    qqbotapi.EventC2CMessageCreate,
		ID:           "quote-1",
		MessageType:  103,
		Content:      "把这张图发给我",
		Author:       qqbotapi.Author{UserOpenID: "u1", Username: "smartyi"},
		MessageScene: &qqbotapi.MessageScene{Ext: []string{"ref_msg_idx=REFIDX_IMG1"}},
	}); err != nil {
		t.Fatalf("handleMessage quote-1: %v", err)
	}
	gen := <-genReqCh
	umJSON := jsonx.MarshalString(sub(gen, "userMessage"))
	if !strings.Contains(umJSON, "[引用消息:") || !strings.Contains(umJSON, entry.Images[0]) || !strings.Contains(umJSON, "data:image/png;base64,") {
		t.Fatalf("expected quoted image path and base64 data URL in userMessage: %s", umJSON)
	}

	// 4. Inline message_type=103 quote with BOTH msg_elements and cached ref_msg_idx:
	//    msg_elements must take strict priority (only 1 image part, no duplicate from ref cache).
	b2.take(str(gen.Val("threadId")))
	if err := b2.handleMessage(&qqbotapi.MessageEvent{
		EventType:    qqbotapi.EventC2CMessageCreate,
		ID:           "quote-inline",
		MessageType:  103,
		Content:      "这是什么图",
		Author:       qqbotapi.Author{UserOpenID: "u1", Username: "smartyi"},
		MessageScene: &qqbotapi.MessageScene{Ext: []string{"ref_msg_idx=REFIDX_IMG1"}},
		MsgElements: []qqbotapi.MsgElement{
			{
				Author:      &qqbotapi.Author{Username: "smartyi"},
				Content:     "原图说明",
				Attachments: []qqbotapi.Attachment{{URL: apiSrv.URL + "/img/inline.png", ContentType: "image/png", Filename: "inline.png"}},
			},
		},
	}); err != nil {
		t.Fatalf("handleMessage quote-inline: %v", err)
	}
	gen = <-genReqCh
	umJSON = jsonx.MarshalString(sub(gen, "userMessage"))
	if !strings.Contains(umJSON, "原图说明") || !strings.Contains(umJSON, "[图片:") || !strings.Contains(umJSON, "data:image/png;base64,") {
		t.Fatalf("expected inline quoted image and text in userMessage: %s", umJSON)
	}
	if strings.Contains(umJSON, entry.Images[0]) {
		t.Fatalf("expected msg_elements priority over ref_cache (should not include cached %s): %s", entry.Images[0], umJSON)
	}
	if got := strings.Count(umJSON, "data:image/png;base64,"); got != 1 {
		t.Fatalf("expected exactly 1 image part from msg_elements, got %d: %s", got, umJSON)
	}

	// 5. Bot-sent image via sendFiles stores ext_info.ref_idx and resolves on quote.
	b2.take(str(gen.Val("threadId")))
	botImg := filepath.Join(dir, "bot-out.png")
	if err := os.WriteFile(botImg, pngBytes, 0o600); err != nil {
		t.Fatalf("write botImg: %v", err)
	}
	b2.sendFiles(qqbotapi.Target{Scope: qqbotapi.ScopeC2C, ID: "u1"}, "in-bot", []string{botImg})
	if err := b2.handleMessage(&qqbotapi.MessageEvent{
		EventType:    qqbotapi.EventC2CMessageCreate,
		ID:           "quote-bot-img",
		MessageType:  103,
		Content:      "再发一遍",
		Author:       qqbotapi.Author{UserOpenID: "u1", Username: "smartyi"},
		MessageScene: &qqbotapi.MessageScene{Ext: []string{"ref_msg_idx=REFIDX_BOT_IMG"}},
	}); err != nil {
		t.Fatalf("handleMessage quote-bot-img: %v", err)
	}
	gen = <-genReqCh
	umJSON = jsonx.MarshalString(sub(gen, "userMessage"))
	if !strings.Contains(umJSON, botImg) || !strings.Contains(umJSON, "data:image/png;base64,") {
		t.Fatalf("expected bot-sent image path and base64 in userMessage: %s", umJSON)
	}

	// 6. Unknown ref_msg_idx produces explicit fallback notice so Alma does not guess.
	b2.take(str(gen.Val("threadId")))
	if err := b2.handleMessage(&qqbotapi.MessageEvent{
		EventType:    qqbotapi.EventC2CMessageCreate,
		ID:           "quote-miss",
		MessageType:  103,
		Content:      "这是啥",
		Author:       qqbotapi.Author{UserOpenID: "u1", Username: "smartyi"},
		MessageScene: &qqbotapi.MessageScene{Ext: []string{"ref_msg_idx=REFIDX_OLD"}},
	}); err != nil {
		t.Fatalf("handleMessage quote-miss: %v", err)
	}
	gen = <-genReqCh
	umJSON = jsonx.MarshalString(sub(gen, "userMessage"))
	if !strings.Contains(umJSON, "暂未缓存其原内容") {
		t.Fatalf("expected fallback notice for unknown ref_msg_idx: %s", umJSON)
	}

	// 7. quoteDebugJSON must redact non-allowlisted ext keys and omit attachment URL query strings / raw content.
	dbg := quoteDebugJSON(&qqbotapi.MessageEvent{
		MessageType:  103,
		MessageScene: &qqbotapi.MessageScene{Source: "c2c", Ext: []string{"ref_msg_idx=REF1", "auth_token=SECRET123", "sig=SIG456"}},
		MsgElements: []qqbotapi.MsgElement{{
			Content:     "sensitive text body",
			Attachments: []qqbotapi.Attachment{{ContentType: "image/png", Filename: "a.png", URL: "https://example.com/a.png?token=URLTOK"}},
		}},
	})
	for _, forbidden := range []string{"SECRET123", "SIG456", "URLTOK", "sensitive text body"} {
		if strings.Contains(dbg, forbidden) {
			t.Fatalf("quoteDebugJSON leaked %q: %s", forbidden, dbg)
		}
	}
	if !strings.Contains(dbg, "ref_msg_idx=REF1") || !strings.Contains(dbg, `"content_len":19`) {
		t.Fatalf("quoteDebugJSON missing expected safe summary: %s", dbg)
	}
}

func TestStreamFilePathStripping(t *testing.T) {
	dir := t.TempDir()
	imgPath := filepath.Join(dir, "img.png")
	if err := os.WriteFile(imgPath, []byte("png"), 0o600); err != nil {
		t.Fatalf("write img: %v", err)
	}

	cases := []struct {
		name   string
		chunks []string
		want   string
	}{
		{
			name:   "trailing_path_with_blank_lines",
			chunks: []string{"给你～ 接住 😄", "\n\n", imgPath},
			want:   "给你～ 接住 😄",
		},
		{
			name:   "trailing_backticked_path_split_across_deltas",
			chunks: []string{"给你～\n`", imgPath[:len(imgPath)/2], imgPath[len(imgPath)/2:], "`"},
			want:   "给你～",
		},
		{
			name:   "path_only_reply",
			chunks: []string{imgPath},
			want:   "",
		},
		{
			name:   "non_file_url_path_preserved",
			chunks: []string{"接口 /api/health 返回 200\n", "下一行"},
			want:   "接口 /api/health 返回 200\n下一行",
		},
		{
			name:   "middle_path_single_chunk",
			chunks: []string{"第一句\n" + imgPath + "\n第二句"},
			want:   "第一句\n第二句",
		},
		{
			name:   "middle_path_split_chunks",
			chunks: []string{"第一句\n", imgPath + "\n", "第二句"},
			want:   "第一句\n第二句",
		},
		{
			name:   "blank_lines_around_path_single_chunk",
			chunks: []string{"第一句\n\n" + imgPath + "\n\n第二句"},
			want:   "第一句\n\n第二句",
		},
		{
			name:   "trailing_path_after_blank_line_single_chunk",
			chunks: []string{"第一句\n\n" + imgPath},
			want:   "第一句",
		},
		{
			name:   "fenced_code_block_preserved",
			chunks: []string{"```bash\n" + imgPath + "\n```"},
			want:   "```bash\n" + imgPath + "\n```",
		},
		{
			name:   "markdown_image_link_preserved",
			chunks: []string{"![alt](" + imgPath + ")"},
			want:   "![alt](" + imgPath + ")",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := &turn{}
			var out strings.Builder
			for _, c := range tc.chunks {
				out.WriteString(tr.feedStreamLocked(c))
			}
			out.WriteString(tr.drainStreamLocked())
			if got := out.String(); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}

	// Ordinary slashes (URLs, dates, ratios) must NOT stall streaming.
	for _, s := range []string{"https://example.com/a/b", "2026/12/26", "CI/CD", "A/B"} {
		if looksLikePathPrefix(s) {
			t.Fatalf("looksLikePathPrefix(%q) = true, want false", s)
		}
	}
	// Windows path prefixes must be held back.
	for _, s := range []string{"见 C", "见 C:", `见 C:\Users\a.png`, imgPath} {
		if !looksLikePathPrefix(s) {
			t.Fatalf("looksLikePathPrefix(%q) = false, want true", s)
		}
	}
}
