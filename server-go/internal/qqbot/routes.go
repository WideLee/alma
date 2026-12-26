package qqbot

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/httpx"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/qqbotapi"
	"github.com/yetone/alma/server-go/internal/router"
)

// Register mounts all /api/qqbot/* routes on the router.
func (s *Service) Register(r *router.Registry) {
	r.Handle(http.MethodGet, "/api/qqbot/status", Group, false, s.serveStatus)
	r.Handle(http.MethodPost, "/api/qqbot/restart", Group, false, s.serveRestart)
	r.Handle(http.MethodPost, "/api/settings/test-qqbot", Group, true, s.serveTest)
	r.Handle(http.MethodGet, "/api/qqbot/connect/state", Group, false, s.serveQRState)
	r.Handle(http.MethodPost, "/api/qqbot/connect/start", Group, true, s.serveQRStart)
	r.Handle(http.MethodPost, "/api/qqbot/connect/cancel", Group, true, s.serveQRCancel)
	r.Handle(http.MethodPost, "/api/qqbot/disconnect", Group, true, s.serveDisconnect)
	r.Handle(http.MethodPost, "/api/qqbot/chats/:chatId/send", Group, true, s.serveSend)
}

func (s *Service) serveStatus(w http.ResponseWriter, r *http.Request, _ []byte, _ bool) error {
	httpx.JSON(w, r, http.StatusOK, s.Status())
	return nil
}

func (s *Service) serveRestart(w http.ResponseWriter, r *http.Request, _ []byte, _ bool) error {
	s.Restart()
	httpx.JSON(w, r, http.StatusOK, obj("ok", true))
	return nil
}

func (s *Service) serveTest(w http.ResponseWriter, r *http.Request, raw []byte, over bool) error {
	in, _ := httpx.JSONBody(r, raw, over)
	appID, secret := str(in.Val("appId")), str(in.Val("clientSecret"))
	if appID == "" || secret == "" {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		saved := ReadSettings(s.settings(ctx))
		cancel()
		if appID == "" {
			appID = saved.AppID
		}
		if secret == "" {
			secret = saved.ClientSecret
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if err := s.Test(ctx, appID, secret); err != nil {
		httpx.JSON(w, r, http.StatusOK, obj("ok", false, "error", err.Error()))
		return nil
	}
	httpx.JSON(w, r, http.StatusOK, obj("ok", true))
	return nil
}

func (s *Service) serveQRState(w http.ResponseWriter, r *http.Request, _ []byte, _ bool) error {
	httpx.JSON(w, r, http.StatusOK, s.QRState())
	return nil
}

func (s *Service) serveQRStart(w http.ResponseWriter, r *http.Request, _ []byte, _ bool) error {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	st, err := s.StartQR(ctx)
	if err != nil {
		httpx.JSON(w, r, http.StatusOK, st)
		return nil
	}
	httpx.JSON(w, r, http.StatusOK, st)
	return nil
}

func (s *Service) serveQRCancel(w http.ResponseWriter, r *http.Request, _ []byte, _ bool) error {
	s.CancelQR()
	httpx.JSON(w, r, http.StatusOK, obj("ok", true))
	return nil
}

func (s *Service) serveDisconnect(w http.ResponseWriter, r *http.Request, _ []byte, _ bool) error {
	if err := s.Disconnect(r.Context()); err != nil {
		httpx.Error(w, r, http.StatusInternalServerError, err.Error())
		return nil
	}
	httpx.JSON(w, r, http.StatusOK, obj("ok", true))
	return nil
}

func (s *Service) serveSend(w http.ResponseWriter, r *http.Request, raw []byte, over bool) error {
	in, ok := httpx.JSONBody(r, raw, over)
	if !ok || in == nil {
		httpx.Error(w, r, http.StatusBadRequest, "JSON body required")
		return nil
	}
	chatID := router.Param(r, "chatId")
	if retractID := strings.TrimSpace(str(in.Val("retractMessageId"))); retractID != "" {
		api := s.Running()
		if api == nil {
			httpx.Error(w, r, http.StatusBadRequest, "QQBot not active")
			return nil
		}
		target, err := qqbotapi.ParseChatID(chatID)
		if err != nil {
			httpx.Error(w, r, http.StatusBadRequest, err.Error())
			return nil
		}
		if err := api.RetractMessage(r.Context(), target, retractID); err != nil {
			httpx.JSON(w, r, http.StatusInternalServerError, obj("error", err.Error()))
			return nil
		}
		httpx.JSON(w, r, http.StatusOK, obj("ok", true))
		return nil
	}
	req := obj("chatId", chatID)
	switch {
	case str(in.Val("filePath")) != "":
		kind := "document"
		switch qqbotapi.DetectMediaType(str(in.Val("filePath"))) {
		case qqbotapi.MediaImage:
			kind = "photo"
		case qqbotapi.MediaVideo:
			kind = "video"
		case qqbotapi.MediaVoice:
			kind = "voice"
		}
		req.Set("kind", kind)
		req.Set("filePath", in.Val("filePath"))
		req.Set("caption", in.Val("text"))
	case strings.TrimSpace(str(in.Val("text"))) != "":
		kind := "text"
		if in.Val("markdown") == true {
			kind = "markdown"
		}
		req.Set("kind", kind)
		req.Set("text", in.Val("text"))
	default:
		httpx.Error(w, r, http.StatusBadRequest, "text or filePath required")
		return nil
	}
	out, _ := s.ChatSend(r.Context(), req)
	switch {
	case out.Val("inactive") == true:
		httpx.Error(w, r, http.StatusBadRequest, "QQBot not active")
	case out.Val("sent") == true:
		res := obj("ok", true)
		if id, has := out.Get("messageId"); has {
			res.Set("messageId", id)
		}
		httpx.JSON(w, r, http.StatusOK, res)
	default:
		httpx.JSON(w, r, http.StatusInternalServerError, obj("error", out.Val("message")))
	}
	return nil
}

// ChatSend implements chatsend.Service.QQBot.
func (s *Service) ChatSend(ctx context.Context, req *jsonx.Object) (*jsonx.Object, bool) {
	b := s.runningBridge()
	if b == nil {
		return obj("inactive", true), true
	}
	chatID := strings.TrimSpace(jsonx.ToString(req.Val("chatId")))
	target, err := qqbotapi.ParseChatID(chatID)
	if err != nil {
		return obj("failed", true, "message", err.Error()), true
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	var lastID string
	switch kind := str(req.Val("kind")); kind {
	case "text", "markdown":
		text := str(req.Val("text"))
		md := kind == "markdown" && b.settings().MarkdownSupport
		for _, ch := range qqbotapi.Chunks(text, qqbotapi.DefaultChunkLimit) {
			var resp *qqbotapi.MessageResponse
			resp, err = b.api.SendProactive(ctx, target, ch, md)
			if err != nil {
				break
			}
			if resp != nil {
				lastID = resp.ID
				if resp.ExtInfo.RefIdx != "" {
					b.rememberRef(resp.ExtInfo.RefIdx, "Alma", ch, nil, nil)
				}
			}
		}
	case "photo", "document", "video", "voice":
		fp := str(req.Val("filePath"))
		if fp == "" {
			err = errors.New("filePath required")
			break
		}
		caption := strings.TrimSpace(str(req.Val("caption")))
		var resp *qqbotapi.MessageResponse
		resp, err = b.api.SendLocalFile(ctx, target, fp, caption, qqbotapi.SendOptions{})
		if resp != nil {
			lastID = resp.ID
			if err == nil {
				b.markFileSent(chatID, fp)
				b.logf("sent file: target=%s file=%s ref_idx=%s", target.ChatID(), filepath.Base(fp), resp.ExtInfo.RefIdx)
				if resp.ExtInfo.RefIdx != "" {
					if qqbotapi.DetectMediaType(fp) == qqbotapi.MediaImage {
						b.rememberRef(resp.ExtInfo.RefIdx, "Alma", caption, []string{fp}, nil)
					} else {
						b.rememberRef(resp.ExtInfo.RefIdx, "Alma", caption, nil, []string{fp})
					}
				}
			}
		}
	default:
		err = errors.New("unknown send kind")
	}
	if err != nil {
		return obj("failed", true, "message", err.Error()), true
	}
	out := obj("sent", true)
	if lastID != "" {
		out.Set("messageId", lastID)
	}
	return out, true
}

// CronSend delivers a cron job result to a QQBot c2c: or group: target.
func (s *Service) CronSend(ctx context.Context, chatID, text string) error {
	out, _ := s.ChatSend(ctx, obj("chatId", chatID, "kind", "markdown", "text", text))
	switch {
	case out.Val("inactive") == true:
		return errors.New("QQBot not active")
	case out.Val("failed") == true:
		return errors.New(jsonx.ToString(out.Val("message")))
	}
	return nil
}
