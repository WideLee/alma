package app

// settings_channels_qqbot.go is Settings → Channels → QQ:
// native Go QQ Bot API v2 integration with QR bind, manual AppID/AppSecret,
// connection status, C2C incremental streaming, Markdown, interactive Inline
// Keyboard approvals/questions, group mention gate, allowlist with blocked
// chips, and workspace bindings.

import (
	"encoding/json"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/yetone/alma/desktop-native/internal/api"
	"github.com/yetone/alma/desktop-native/internal/i18n"
	"github.com/yetone/alma/desktop-native/internal/theme"
)

// chBrandQQBot is a crisp QQ penguin mark.
var chBrandQQBot = svgLit(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24"><path fill="#12B7F5" d="M12 2C8.35 2 6.5 4.88 6.5 8.15c0 .7-.08 1.5-.23 2.26-.88 1.48-1.8 3.24-1.64 4.18.14.8.72.9 1.15.65.17-.1.36-.25.56-.43.2.72.52 1.4.98 1.98-.72.25-1.5.72-1.5 1.38 0 .88 1.4 1.33 3.22 1.33 1.07 0 2.02-.17 2.57-.47.12.02.25.03.39.03s.27-.01.39-.03c.55.3 1.5.47 2.57.47 1.82 0 3.22-.45 3.22-1.33 0-.66-.78-1.13-1.5-1.38.46-.58.78-1.26.98-1.98.2.18.39.33.56.43.43.25 1.01.15 1.15-.65.16-.94-.76-2.7-1.64-4.18-.15-.76-.23-1.56-.23-2.26C17.5 4.88 15.65 2 12 2zm0 8.5c1.95 0 3.5.78 3.5 1.8 0 1.02-1.55 2.7-3.5 2.7s-3.5-1.68-3.5-2.7c0-1.02 1.55-1.8 3.5-1.8z"/></svg>`)

type chQQBotState struct {
	status     *api.CHQQBotStatus
	poll       chPoll
	statusGen  uint64
	connect    *api.CHQQBotConnect
	qr         chQR
	qrPoll     chPoll
	qrGen      uint64
	qrBusy     bool
	qrErr      string
	testing    bool
	testOK     bool
	testMsg    string
	restarting bool
}

func chQQBoolDefault(s *settingsWindow, key string, def bool) bool {
	v := s.get("qqbot." + key)
	if v == nil {
		return def
	}
	return truthy(v)
}

func (a *App) chQQBotFetch(qq *chQQBotState) {
	client := a.client
	if client == nil {
		return
	}
	gen := qq.statusGen
	qq.poll.busy = true
	go func() {
		r, err := client.CHQQBotStatusGet(a.ctx)
		a.update(func() {
			if gen != qq.statusGen {
				return
			}
			qq.poll.busy, qq.poll.at = false, time.Now()
			if err != nil {
				qq.status = nil
				return
			}
			qq.status = r
		})
	}()
}

func (a *App) chQQBotFetchQR(qq *chQQBotState) {
	client := a.client
	if client == nil {
		return
	}
	gen := qq.qrGen
	prevPhase := ""
	if qq.connect != nil {
		prevPhase = qq.connect.Phase
	}
	qq.qrPoll.busy = true
	go func() {
		r, err := client.CHQQBotQRState(a.ctx)
		var synced map[string]any
		if err == nil && r.Phase == "completed" && prevPhase != "completed" {
			if all, serr := client.Settings(a.ctx); serr == nil {
				if raw, ok := all["qqbot"]; ok {
					_ = json.Unmarshal(raw, &synced)
				}
			}
		}
		a.update(func() {
			if gen != qq.qrGen {
				return
			}
			qq.qrPoll.busy, qq.qrPoll.at = false, time.Now()
			if err != nil {
				return
			}
			qq.connect = r
			if r.Phase == "completed" && prevPhase != "completed" {
				qq.poll.at = time.Time{}
				if synced != nil {
					a.sw.seed("qqbot", synced)
				} else {
					a.sw.seed("qqbot.enabled", true)
					if r.AppID != "" {
						a.sw.seed("qqbot.appId", r.AppID)
					}
				}
			}
		})
	}()
}

func (a *App) chQQBotStartQR(qq *chQQBotState) {
	client := a.client
	if client == nil {
		return
	}
	qq.qrGen++
	gen := qq.qrGen
	qq.qrPoll.busy = false
	qq.qrBusy, qq.qrErr = true, ""
	go func() {
		r, err := client.CHQQBotQRStart(a.ctx)
		a.update(func() {
			if gen != qq.qrGen {
				return
			}
			qq.qrBusy = false
			if err != nil {
				qq.qrErr = err.Error()
				return
			}
			qq.connect = r
			qq.qrPoll.at = time.Now()
		})
	}()
}

func (a *App) chQQBotCancelQR(qq *chQQBotState) {
	client := a.client
	if client == nil {
		return
	}
	qq.qrGen++
	gen := qq.qrGen
	qq.qrPoll.busy = false
	qq.qrBusy, qq.qrErr = true, ""
	go func() {
		err := client.CHQQBotQRCancel(a.ctx)
		a.update(func() {
			if gen != qq.qrGen {
				return
			}
			qq.qrBusy = false
			if err != nil {
				qq.qrErr = err.Error()
				return
			}
			if qq.connect != nil {
				next := *qq.connect
				next.Phase = "idle"
				next.ConnectURL = ""
				next.QRDataURL = ""
				next.Error = ""
				qq.connect = &next
			}
			qq.qrPoll.at = time.Time{}
		})
	}()
}

func (a *App) chQQBotDisconnect(qq *chQQBotState) {
	client := a.client
	if client == nil {
		return
	}
	qq.statusGen++
	qq.qrGen++
	statusGen, qrGen := qq.statusGen, qq.qrGen
	qq.poll.busy, qq.qrPoll.busy = false, false
	qq.qrBusy, qq.qrErr = true, ""
	go func() {
		err := client.CHQQBotDisconnect(a.ctx)
		a.update(func() {
			if statusGen != qq.statusGen || qrGen != qq.qrGen {
				return
			}
			qq.qrBusy = false
			if err != nil {
				qq.qrErr = err.Error()
				return
			}
			qq.connect = nil
			qq.status = nil
			qq.testOK, qq.testMsg = false, ""
			qq.poll.at = time.Time{}
			qq.qrPoll.at = time.Time{}
			// Backend Disconnect already persisted & broadcast settings_updated;
			// seed (not chUpdate) avoids dirtying settingsWindow and overwriting it.
			a.sw.seed("qqbot.enabled", false)
			a.sw.seed("qqbot.appId", "")
			a.sw.seed("qqbot.clientSecret", "")
		})
	}()
}

func (a *App) chQQBotTest(qq *chQQBotState, appID, secret string) {
	client := a.client
	if client == nil {
		return
	}
	qq.testing, qq.testMsg = true, ""
	go func() {
		why, err := client.CHTestQQBot(a.ctx, appID, secret)
		a.update(func() {
			qq.testing = false
			switch {
			case err != nil:
				qq.testOK, qq.testMsg = false, err.Error()
			case why != "":
				qq.testOK, qq.testMsg = false, why
			default:
				qq.testOK, qq.testMsg = true, i18n.T("settings.qqbot.testOK", "Connected to QQ Bot")
			}
		})
	}()
}

func (a *App) chQQBotRestart(qq *chQQBotState) {
	client := a.client
	if client == nil {
		return
	}
	qq.restarting = true
	go func() {
		_ = client.CHQQBotRestart(a.ctx)
		a.update(func() {
			qq.restarting = false
			qq.poll.at = time.Time{}
		})
	}()
}

func (a *App) chQQBot(c *ui.Context, p *theme.Palette, st *chState) {
	s := &a.sw
	qq := &st.qq
	q := func(key, fallback string, args ...any) string {
		return i18n.T("settings.qqbot."+key, fallback, args...)
	}
	on := s.on("qqbot.enabled")
	appID, secret := s.str("qqbot.appId"), s.str("qqbot.clientSecret")
	configured := (appID != "" && secret != "") || (qq.connect != nil && qq.connect.Configured)
	phase := "idle"
	if qq.connect != nil && qq.connect.Phase != "" {
		phase = qq.connect.Phase
	}
	if on && a.client != nil && qq.poll.due(c, 5*time.Second) {
		a.chQQBotFetch(qq)
	}
	if on && a.client != nil && (phase == "waiting" || phase == "saving" || qq.connect == nil) {
		interval := 5 * time.Second
		if phase == "waiting" || phase == "saving" {
			interval = 2 * time.Second
		}
		if qq.qrPoll.due(c, interval) {
			a.chQQBotFetchQR(qq)
		}
	}
	if !on {
		if qq.status != nil || !qq.poll.at.IsZero() || !qq.qrPoll.at.IsZero() || qq.poll.busy || qq.qrPoll.busy {
			qq.statusGen++
			qq.qrGen++
			qq.poll.busy, qq.qrPoll.busy = false, false
			qq.status = nil
			qq.poll.at = time.Time{}
			qq.qrPoll.at = time.Time{}
		}
	}

	sStack(c, sgCardGap, func() {
		chCard(c.Key("qq-bot"), p, sgStackY, func() {
			chBrandHeader(c, p, chBrandQQBot, 20, sgInlineX, q("bot", "QQ Bot"))
			ui.Column(c).Gap(sgStackY).Children(func() {
				if chSwitchRow(c, p, q("enableBot", "Enable QQ Bot"), q("enableBotDescription", "Chat with Alma from QQ via C2C private chat or group messages (zero public callback URL required)"), on, nil) {
					chUpdate(s, "qqbot", "enabled", !on)
				}
				if !on {
					return
				}

				a.chQQBotQRCard(c.Key("qq-qr"), p, qq, q, configured)
				a.chQQBotCreds(c.Key("qq-creds"), p, st, appID, secret, configured)
				if configured {
					chQQBotConn(c.Key("qq-conn"), p, qq, q, func() { a.chQQBotRestart(qq) })
				}
				a.chModelField(c.Key("qq-model"), p, st, "qqbot", i18n.T("settings.weixin.defaultModel", "Default Model"),
					q("defaultModelDescription", "AI model for QQ Bot conversations. Falls back to the global default if not set."), i18n.T("settings.weixin.selectModelPlaceholder", "Select model..."))

				if v := chQQBoolDefault(s, "streaming", true); chSwitchRow(c, p, q("streaming", "C2C Streaming Output"), q("streamingDescription", "Stream incremental Markdown replies in private chats"), v, nil) {
					chUpdate(s, "qqbot", "streaming", !v)
				}
				if v := chQQBoolDefault(s, "markdownSupport", true); chSwitchRow(c, p, q("markdownSupport", "Native Markdown"), q("markdownSupportDescription", "Send native Markdown messages with automatic plain-text fallback"), v, nil) {
					chUpdate(s, "qqbot", "markdownSupport", !v)
				}
				if v := chQQBoolDefault(s, "interactiveApproval", true); chSwitchRow(c, p, q("interactiveApproval", "Interactive Approval & Questions"), q("interactiveApprovalDescription", "Approve tool calls and answer questions via QQ Inline Keyboard buttons"), v, nil) {
					chUpdate(s, "qqbot", "interactiveApproval", !v)
				}
				if v := chQQBoolDefault(s, "requireMention", true); chSwitchRow(c, p, q("requireMention", "Require @-Mention in Groups"), q("requireMentionDescription", "When off, also answer non-@ group messages (GROUP_MESSAGE_CREATE)"), v, nil) {
					chUpdate(s, "qqbot", "requireMention", !v)
				}
				if wl := s.on("qqbot.allowlistOnly"); chSwitchRow(c, p, q("allowlistOnly", "Only Answer the Allowlist"), q("allowlistOnlyDescription", "Only allowlisted users and allowlisted groups get a reply"), wl, nil) {
					chUpdate(s, "qqbot", "allowlistOnly", !wl)
				}
				if s.on("qqbot.allowlistOnly") {
					a.chIDList(c, p, st, "qqbot", "allowedUserIds", nil, q("userAllowlist", "User Allowlist"), "", q("userIdPlaceholder", "User OpenID or c2c:openid"), nil)
					a.chIDList(c, p, st, "qqbot", "allowedChatIds", nil, q("chatAllowlist", "Group Allowlist"), "", q("chatIdPlaceholder", "Group OpenID or group:openid"), nil)
				}
				a.chIDList(c, p, st, "qqbot", "noMentionChatIds", nil, q("noMentionGroups", "Groups Exempt from @-Mention"), "", q("noMentionPlaceholder", "Group OpenID or group:openid"), nil)
			})
		})
		if !on {
			return
		}
		a.chBindings(c.Key("qq-bind"), p, st, "qqbot", "Chat ID", "e.g. c2c:xxxx or group:xxxx")
	})
}

func (a *App) chQQBotQRCard(c *ui.Context, p *theme.Palette, qq *chQQBotState, q func(string, string, ...any) string, configured bool) {
	phase := "idle"
	if qq.connect != nil && qq.connect.Phase != "" {
		phase = qq.connect.Phase
	}
	chInnerCard(c.Key("qq-qr-"+phase), p, func() {
		switch phase {
		case "waiting":
			ui.Column(c).Gap(sgCardListGap).AlignItems(ui.Center).Children(func() {
				if qq.connect != nil && qq.connect.QRDataURL != "" {
					img := ui.Box(c).Size(169, 169).Radius(7.375).Border(1, p.Border).Background(ui.Hex("#ffffff")).Clip()
					img.Children(func() {
						if src := qq.qr.image(qq.connect.QRDataURL); src != nil {
							ui.Image(c, src).Size(167, 167).Label(q("qrAlt", "QQ Bot QR code"))
						}
					})
				} else {
					box := ui.Box(c).Size(20, 20)
					box.Children(func() { g2Spinner(c, box, 20, p.MutedForeground) })
				}
				ui.Text(c, q("scanHint", "Scan with QQ on your phone to bind your bot automatically")).FontSize(textSm).LineHeight(lhSm).TextColor(p.MutedForeground).TextAlign(ui.Center)
				if qq.qrErr != "" {
					ui.Text(c, qq.qrErr).FontSize(textXs).LineHeight(lhXs).TextColor(p.Destructive).TextAlign(ui.Center)
				}
				ui.Row(c).Gap(sgIconX).Children(func() {
					if chXsButton(c.Key("refresh"), p, siChRefreshCw, q("refreshQR", "Refresh"), qq.qrBusy).Clicked() {
						a.chQQBotStartQR(qq)
					}
					if chXsButton(c.Key("cancel"), p, nil, i18n.T("common.cancel", "Cancel"), qq.qrBusy).Clicked() {
						a.chQQBotCancelQR(qq)
					}
				})
			})
		case "saving":
			ui.Row(c).Gap(sgIconX).AlignItems(ui.Center).Justify(ui.Center).Padding(sgStackY, 0).Children(func() {
				box := ui.Box(c).Size(16, 16)
				box.Children(func() { g2Spinner(c, box, 16, p.MutedForeground) })
				ui.Text(c, q("savingCreds", "Saving credentials…")).FontSize(textSm).LineHeight(lhSm).TextColor(p.MutedForeground)
			})
		default:
			ui.Column(c).Gap(sgCardListGap).AlignItems(ui.Center).Padding(sgIconX, 0).Children(func() {
				if configured {
					ui.Text(c, q("boundHint", "QQ Bot credentials are configured. Scan again to rebind or disconnect below.")).FontSize(textSm).LineHeight(lhSm).TextColor(p.MutedForeground).TextAlign(ui.Center)
				} else {
					ui.Text(c, q("qrIntro", "Scan a QR code with QQ to connect in one step, or fill in AppID and AppSecret manually below.")).FontSize(textSm).LineHeight(lhSm).TextColor(p.MutedForeground).TextAlign(ui.Center)
				}
				errText := qq.qrErr
				if errText == "" && qq.connect != nil && (phase == "failed" || phase == "expired") {
					errText = qq.connect.Error
				}
				if errText != "" {
					ui.Text(c, errText).FontSize(textXs).LineHeight(lhXs).TextColor(p.Destructive).TextAlign(ui.Center)
				}
				ui.Row(c).Gap(sgIconX).Children(func() {
					label := q("scanToBind", "Scan to Connect")
					if configured {
						label = q("rebindQR", "Rebind via QR")
					}
					if chXsButton(c.Key("start-qr"), p, siChQrCode, label, qq.qrBusy).Clicked() {
						a.chQQBotStartQR(qq)
					}
					if configured {
						if chDangerXs(c.Key("disconnect"), p, siChUnlink, q("disconnect", "Disconnect"), qq.qrBusy).Clicked() {
							a.chQQBotDisconnect(qq)
						}
					}
				})
			})
		}
	})
}

func (a *App) chQQBotCreds(c *ui.Context, p *theme.Palette, st *chState, appID, secret string, configured bool) {
	s := &a.sw
	qq := &st.qq
	q := func(key, fallback string, args ...any) string {
		return i18n.T("settings.qqbot."+key, fallback, args...)
	}
	if st.showToken == nil {
		st.showToken = map[string]bool{}
	}
	ui.Column(c).Gap(sgCardListGap).Children(func() {
		ui.Column(c).Children(func() {
			sLabel(c, p, q("appId", "AppID")).Margin(0, 0, sgListItemPad, 0)
			v := appID
			if chMonoInput(c.Key("id"), p, &v, "102xxxxxxxx").Changed() {
				chUpdate(s, "qqbot", "appId", v)
			}
		})
		ui.Column(c).Children(func() {
			sLabel(c, p, q("clientSecret", "AppSecret")).Margin(0, 0, sgListItemPad, 0)
			ui.Row(c).Gap(sgIconX).AlignItems(ui.Start).Children(func() {
				v := secret
				in := chMonoInput(c.Key("secret"), p, &v, "")
				if !st.showToken["qqbot"] {
					in.Password()
				}
				if in.Changed() {
					chUpdate(s, "qqbot", "clientSecret", v)
				}
				if chEyeButton(c, p, st.showToken["qqbot"]) {
					st.showToken["qqbot"] = !st.showToken["qqbot"]
				}
			})
			ui.Row(c).Height(26).Gap(sgIconX).AlignItems(ui.Center).Justify(ui.SpaceBetween).Margin(sgIconX, 0, 0, 0).Children(func() {
				ui.RichText(c).FontSize(textXs).LineHeight(lhXs).TextColor(p.MutedForeground).Grow(1).MinWidth(0).Children(func() {
					ui.Text(c, q("getKeysFrom", "Get your bot credentials at")+" ")
					chLinkText(c, q("devConsole", "QQ Bot Open Platform"), "https://q.qq.com")
				})
				label := q("test", "Test")
				if qq.testing {
					label = i18n.T("settings.telegram.testing", "Testing...")
				}
				if chSmallButton(c, p, label, !configured || qq.testing, qq.testing).Clicked() {
					a.chQQBotTest(qq, appID, secret)
				}
			})
			if qq.testMsg != "" {
				fg, icon := p.Destructive, siChCircleX
				if qq.testOK {
					fg, icon = chGreen, siChCircleCheck
				}
				ui.Row(c).Gap(sgTight).AlignItems(ui.Center).Margin(sgListItemPad, 0, 0, 0).Children(func() {
					ui.Icon(c, icon).Size(12, 12).Shrink(0).TextColor(fg)
					ui.Text(c, qq.testMsg).FontSize(textXs).LineHeight(lhXs).TextColor(fg).Grow(1).MinWidth(0)
				})
			}
		})
	})
}

func chQQBotConn(c *ui.Context, p *theme.Palette, qq *chQQBotState, q func(string, string, ...any) string, restart func()) {
	col, label := chYellow, q("connecting", "Connecting…")
	errText := ""
	if s := qq.status; s != nil {
		switch {
		case s.Connected:
			col, label = chGreen, q("connected", "Connected")
		case !s.Running:
			col, label = chRed, q("notRunning", "Not running")
		}
		if !s.Connected {
			errText = s.LastError
		}
	}
	ui.Column(c).Gap(sgTextY).Children(func() {
		ui.Row(c).Gap(sgIconX).AlignItems(ui.Center).Justify(ui.SpaceBetween).Children(func() {
			ui.Row(c).Gap(sgIconX).AlignItems(ui.Center).Grow(1).MinWidth(0).Children(func() {
				chDot(c, col)
				ui.Text(c, label).FontSize(textSm).FontWeight(500).LineHeight(lhSm).TextColor(p.Foreground)
				if s := qq.status; s != nil && s.Connected && s.LastEventTime != nil && *s.LastEventTime != 0 {
					ui.Text(c, q("lastMessage", "Last message {{ago}}", "ago", chAgo(*s.LastEventTime, true))).FontSize(textXs).LineHeight(lhXs).TextColor(p.MutedForeground).MaxLines(1)
				}
			})
			if qq.status != nil && !qq.status.Connected {
				if chXsButton(c.Key("restart"), p, siChRefreshCw, q("reconnect", "Reconnect"), qq.restarting).Clicked() {
					restart()
				}
			}
		})
		if errText != "" {
			ui.Text(c, errText).FontSize(textXs).LineHeight(lhXs).TextColor(p.Destructive)
		}
	})
}

func (a *App) chQQBotBlocked(c *ui.Context, p *theme.Palette, st *chState, key string, ids []string) {
	if st.qq.status == nil || (key != "allowedUserIds" && key != "allowedChatIds") {
		return
	}
	a.chBlockedChips(c, p, "qqbot", key, ids, st.qq.status.Blocked)
}
