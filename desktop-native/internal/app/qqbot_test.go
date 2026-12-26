package app

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestQQBotSettingsPage(t *testing.T) {
	chIsolateLocal(t)
	var mu sync.Mutex
	connected := true
	qrPhase := "idle"
	var tested map[string]any
	restarts := 0
	qrStarts := 0
	qrCancels := 0
	disconnects := 0
	sh := newSettingsHarnessWith(t, "channels", 1600, func(w http.ResponseWriter, r *http.Request) bool {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/api/qqbot/status":
			last := time.Now().Add(-2 * time.Minute).UnixMilli()
			st := map[string]any{
				"running": true, "connected": connected, "startedAt": last, "lastEventTime": last, "lastError": nil,
				"blocked": []any{
					map[string]any{"kind": "user", "id": "openid-9", "preview": "hi", "at": last},
					map[string]any{"kind": "group", "id": "group-7", "preview": "yo", "at": last},
				},
			}
			if !connected {
				st["lastError"] = "QQBot: gateway closed"
			}
			_ = json.NewEncoder(w).Encode(st)
		case "/api/qqbot/connect/state":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"phase": qrPhase, "configured": disconnects == 0, "appId": "102999",
			})
		case "/api/qqbot/connect/start":
			qrStarts++
			qrPhase = "waiting"
			_ = json.NewEncoder(w).Encode(map[string]any{
				"phase": "waiting", "configured": true, "appId": "102999",
			})
		case "/api/qqbot/connect/cancel":
			qrCancels++
			qrPhase = "idle"
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/qqbot/disconnect":
			disconnects++
			qrPhase = "idle"
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/settings/test-qqbot":
			b, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(b, &tested)
			_, _ = w.Write([]byte(`{"ok":false,"error":"invalid appSecret"}`))
		case "/api/qqbot/restart":
			restarts++
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			return false
		}
		return true
	})

	st := pageState[chState](&sh.a.sw, "channels")
	st.tab = "qqbot"
	sh.frames(10)
	if !sh.tt.HasText("QQ Bot") || sh.tt.HasText("AppID") {
		t.Fatalf("off: %q", sh.tt.Texts())
	}

	chUpdate(&sh.a.sw, "qqbot", "enabled", true)
	chUpdate(&sh.a.sw, "qqbot", "appId", "102999")
	chUpdate(&sh.a.sw, "qqbot", "clientSecret", "s3cret")
	chUpdate(&sh.a.sw, "qqbot", "allowlistOnly", true)
	waitText := func(text string) {
		t.Helper()
		for i := 0; i < 300 && !sh.tt.HasText(text); i++ {
			sh.frames(1)
		}
		if !sh.tt.HasText(text) {
			t.Fatalf("no %q on screen: %q", text, sh.tt.Texts())
		}
	}
	for _, want := range []string{"AppID", "AppSecret", "User Allowlist", "Group Allowlist", "Connected", "C2C Streaming Output", "Interactive Approval & Questions"} {
		waitText(want)
	}
	userChip, groupChip := "“hi” — openid-9", "“yo” — group-7"
	waitText(userChip)
	waitText(groupChip)

	sh.click(t, "Test")
	waitText("invalid appSecret")
	mu.Lock()
	if fmt.Sprint(tested["appId"], "/", tested["clientSecret"]) != "102999/s3cret" {
		t.Errorf("test sent %v", tested)
	}
	mu.Unlock()

	sh.click(t, userChip)
	sh.frames(5)
	if got := chStrList(sh.a.sw.get("qqbot.allowedUserIds")); strings.Join(got, ",") != "openid-9" {
		t.Errorf("allowedUserIds = %v", got)
	}
	if got := chStrList(sh.a.sw.get("qqbot.allowedChatIds")); len(got) != 0 {
		t.Errorf("a user chip went into the group list: %v", got)
	}
	// Verify blocked user chips are NOT offered inside noMentionChatIds.
	if st.qq.status != nil {
		// Re-check via direct render invariant: only allowedUserIds/allowedChatIds call chBlockedChips.
		if sh.a.sw.get("qqbot.noMentionChatIds") != nil && len(chStrList(sh.a.sw.get("qqbot.noMentionChatIds"))) != 0 {
			t.Errorf("unexpected noMentionChatIds: %v", sh.a.sw.get("qqbot.noMentionChatIds"))
		}
	}

	// Start QR -> waiting -> Cancel transitions cleanly back to idle.
	sh.click(t, "Rebind via QR")
	waitText("Cancel")
	sh.click(t, "Cancel")
	waitText("Rebind via QR")

	// Disconnect uses seed (does not leave dirty edits) and resets enabled=false.
	sh.a.sw.begin(sh.a.sw.local)
	sh.click(t, "Disconnect")
	for i := 0; i < 300; i++ {
		mu.Lock()
		n := disconnects
		mu.Unlock()
		if n > 0 && !sh.a.sw.on("qqbot.enabled") {
			break
		}
		sh.frames(1)
	}
	if sh.a.sw.on("qqbot.enabled") || sh.a.sw.str("qqbot.appId") != "" || sh.a.sw.str("qqbot.clientSecret") != "" {
		t.Fatalf("disconnect did not reset seeded creds: enabled=%v appId=%q secret=%q",
			sh.a.sw.on("qqbot.enabled"), sh.a.sw.str("qqbot.appId"), sh.a.sw.str("qqbot.clientSecret"))
	}
	if sh.a.sw.dirty() {
		t.Fatal("disconnect must not dirty settingsWindow")
	}

	// Re-enable for reconnect test.
	chUpdate(&sh.a.sw, "qqbot", "enabled", true)
	chUpdate(&sh.a.sw, "qqbot", "appId", "102999")
	chUpdate(&sh.a.sw, "qqbot", "clientSecret", "s3cret")

	mu.Lock()
	connected = false
	mu.Unlock()
	for i := 0; i < 300 && st.qq.poll.busy; i++ {
		sh.frames(1)
	}
	st.qq.poll.at = time.Time{}
	waitText("Reconnect")
	waitText("QQBot: gateway closed")
	sh.click(t, "Reconnect")
	for i := 0; i < 300; i++ {
		mu.Lock()
		n := restarts
		mu.Unlock()
		if n > 0 {
			break
		}
		sh.frames(1)
	}
	mu.Lock()
	defer mu.Unlock()
	if restarts != 1 || qrStarts != 1 || qrCancels != 1 || disconnects != 1 {
		t.Errorf("counts: restarts=%d qrStarts=%d qrCancels=%d disconnects=%d", restarts, qrStarts, qrCancels, disconnects)
	}
}

func TestQQBotCronPlatform(t *testing.T) {
	found := false
	for _, p := range cronPlatforms {
		found = found || p == "qqbot"
	}
	if !found || cronPlatformName("qqbot") != "QQ Bot" {
		t.Fatalf("cronPlatforms %v, name %q", cronPlatforms, cronPlatformName("qqbot"))
	}
	if !a2ChannelAnchors["qqbot"] {
		t.Error("no Settings anchor for qqbot")
	}
	if got := botPlatformLabel("qqbot"); got != "QQ Bot" {
		t.Fatalf("botPlatformLabel(qqbot) = %q, want %q", got, "QQ Bot")
	}
}
