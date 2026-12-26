package qqbot

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/chanbind"
	"github.com/yetone/alma/server-go/internal/chanops"
	"github.com/yetone/alma/server-go/internal/channelcontinue"
	"github.com/yetone/alma/server-go/internal/qqbotapi"
)

const helpText = "QQBot 可用指令：\n" +
	"/new（或 /reset /clear）— 开始新对话\n" +
	"/stop — 中止当前生成\n" +
	"/model [provider:model] — 查看或切换模型\n" +
	"/threads — 查看最近会话列表\n" +
	"/thread <序号|ID> — 切换会话\n" +
	"/continue [序号] — 接着聊 Alma 桌面端对话\n" +
	"/help — 查看帮助"

func (b *bridge) handleCommand(ev *qqbotapi.MessageEvent, chatID, text string) (bool, error) {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return false, nil
	}
	cmd := strings.ToLower(fields[0])
	arg := strings.TrimSpace(strings.TrimPrefix(text, fields[0]))
	target := ev.Target()

	switch cmd {
	case "/new", "/reset", "/clear", "/thread", "/continue":
		if b.s.cfg.BoundChannel != nil {
			bctx, bcancel := b.opCtx()
			bd, ok := b.s.cfg.BoundChannel(bctx, Platform, chatID)
			bcancel()
			if ok && bd.ThreadID != "" {
				b.replyStatic(target, ev.ID, chanbind.LockedReply(channelcontinue.ZH, bd.BotName), nil)
				return true, nil
			}
		}
	}

	switch cmd {
	case "/new", "/reset", "/clear":
		if arg == "" {
			if err := b.endMapping(chatID); err != nil {
				return true, err
			}
			b.replyStatic(target, ev.ID, "✅ 已开始新对话 (New conversation started)", nil)
			return true, nil
		}
		db, err := b.db()
		if err != nil {
			return true, err
		}
		ctx, cancel := b.opCtx()
		defer cancel()
		st := b.s.settings(ctx)
		var own any
		if dm := b.settings().DefaultModel; dm != "" {
			own = dm
		}
		defaultModel := or(own, sub(st, "chat").Val("defaultModel"))
		var wsID any
		if id, err := chanops.Workspace(ctx, db, st, b.s.cfg.DataDir, Platform, chatID); err == nil && id != "" {
			wsID = id
		}
		var parentID any
		parent := b.activeThreadID(chatID)
		if parent != "" {
			parentID = parent
		}
		tid, err := chanops.CreateThread(ctx, db, arg, defaultModel, wsID, parentID)
		if err != nil {
			return true, err
		}
		if err := b.switchMapping(chatID, ev.SenderID(), tid); err != nil {
			cctx, ccancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, _ = db.ExecContext(cctx, `DELETE FROM chat_threads WHERE id = ?`, tid)
			ccancel()
			return true, err
		}
		b.replyStatic(target, ev.ID, "✅ 已创建并切换到新对话："+arg, nil)
		return true, nil

	case "/help", "/start":
		b.replyStatic(target, ev.ID, helpText, nil)
		return true, nil

	case "/stop":
		tid := b.activeThreadID(chatID)
		if tid == "" {
			b.replyStatic(target, ev.ID, "当前没有正在进行的对话。", nil)
			return true, nil
		}
		t := b.take(tid)
		if t != nil && t.stream != nil {
			actx, cancel := b.opCtx()
			_ = t.stream.Abort(actx)
			cancel()
		}
		if b.wsIsOpen() {
			_ = b.wsSend("stop_generation", obj("threadId", tid))
		}
		b.replyStatic(target, ev.ID, "⏹ 已中止当前生成。", nil)
		return true, nil

	case "/model":
		tid := b.activeThreadID(chatID)
		if arg == "" {
			cur := b.threadModel(tid)
			if cur == nil || cur == "" {
				cur = b.settings().DefaultModel
			}
			if cur == nil || cur == "" {
				b.replyStatic(target, ev.ID, "当前未设置独立模型，使用 Alma 全局默认模型。\n用法：/model provider:model", nil)
			} else {
				b.replyStatic(target, ev.ID, fmt.Sprintf("当前模型：`%v`\n用法：/model provider:model", cur), nil)
			}
			return true, nil
		}
		if tid == "" {
			b.replyStatic(target, ev.ID, "⚠️ 请先发送一条消息创建会话后再切换模型。", nil)
			return true, nil
		}
		db, err := b.db()
		if err != nil {
			return true, err
		}
		ctx, cancel := b.opCtx()
		defer cancel()
		if err := chanops.UpdateThread(ctx, db, tid, "model", arg); err != nil {
			return true, err
		}
		b.replyStatic(target, ev.ID, fmt.Sprintf("✅ 已切换当前会话模型为 `%s`", arg), nil)
		return true, nil

	case "/threads":
		threads, err := b.listChatThreads(chatID, 10)
		if err != nil {
			return true, err
		}
		if len(threads) == 0 {
			b.replyStatic(target, ev.ID, "暂无历史会话。", nil)
			return true, nil
		}
		var sb strings.Builder
		sb.WriteString("最近会话（使用 `/thread 序号` 切换）：\n")
		for i, th := range threads {
			mark := ""
			if th.active {
				mark = " ✅"
			}
			sb.WriteString(fmt.Sprintf("%d. %s%s\n", i+1, th.title, mark))
		}
		b.replyStatic(target, ev.ID, strings.TrimSpace(sb.String()), nil)
		return true, nil

	case "/thread":
		if arg == "" {
			b.replyStatic(target, ev.ID, "用法：/thread <序号或ID>", nil)
			return true, nil
		}
		tid := arg
		if n, err := strconv.Atoi(arg); err == nil && n >= 1 {
			threads, err := b.listChatThreads(chatID, 20)
			if err != nil {
				return true, err
			}
			if n > len(threads) {
				b.replyStatic(target, ev.ID, fmt.Sprintf("⚠️ 序号 %d 超出范围（共 %d 条）。", n, len(threads)), nil)
				return true, nil
			}
			tid = threads[n-1].id
		} else if !b.hasChatThread(chatID, tid) {
			b.replyStatic(target, ev.ID, "⚠️ 未找到属于当前会话的历史 Thread（如需接入桌面会话请使用 /continue）。", nil)
			return true, nil
		}
		if err := b.switchMapping(chatID, ev.SenderID(), tid); err != nil {
			return true, err
		}
		b.replyStatic(target, ev.ID, "✅ 已切换会话。", nil)
		return true, nil

	case "/continue":
		db, err := b.db()
		if err != nil {
			return true, err
		}
		ctx, cancel := b.opCtx()
		defer cancel()
		recent, err := channelcontinue.Recent(ctx, db, Platform, chatID, ev.SenderID(), channelcontinue.Choices)
		if err != nil {
			return true, err
		}
		if len(recent) == 0 {
			b.replyStatic(target, ev.ID, "未找到可接续的桌面端会话。", nil)
			return true, nil
		}
		if arg == "" {
			var sb strings.Builder
			sb.WriteString("可接续的 Alma 桌面会话（发送 `/continue 序号`）：\n")
			for i, th := range recent {
				mark := ""
				if th.Current {
					mark = " ✅"
				}
				sb.WriteString(fmt.Sprintf("%d. %s%s\n", i+1, th.Title, mark))
			}
			b.replyStatic(target, ev.ID, strings.TrimSpace(sb.String()), nil)
			return true, nil
		}
		n, err := strconv.Atoi(arg)
		if err != nil || n < 1 || n > len(recent) {
			b.replyStatic(target, ev.ID, fmt.Sprintf("⚠️ 请输入 1~%d 之间的序号。", len(recent)), nil)
			return true, nil
		}
		chosen := recent[n-1]
		if err := channelcontinue.Attach(ctx, db, Platform, chatID, ev.SenderID(), chosen.ID); err != nil {
			return true, err
		}
		b.replyStatic(target, ev.ID, fmt.Sprintf("✅ 已接续桌面会话：%s", chosen.Title), nil)
		return true, nil
	}
	return false, nil
}

type threadItem struct {
	id     string
	title  string
	active bool
}

func (b *bridge) listChatThreads(chatID string, limit int) ([]threadItem, error) {
	db, err := b.db()
	if err != nil {
		return nil, err
	}
	ctx, cancel := b.opCtx()
	defer cancel()
	rows, err := db.QueryContext(ctx,
		`SELECT cm.thread_id, COALESCE(ct.title, cm.thread_id), cm.is_active
		 FROM channel_mappings cm
		 LEFT JOIN chat_threads ct ON cm.thread_id = ct.id
		 WHERE cm.platform = ? AND cm.external_chat_id = ?
		 ORDER BY cm.updated_at DESC LIMIT ?`,
		Platform, chatID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []threadItem
	for rows.Next() {
		var it threadItem
		var active int
		if err := rows.Scan(&it.id, &it.title, &active); err != nil {
			return nil, err
		}
		it.active = active == 1
		out = append(out, it)
	}
	return out, rows.Err()
}
