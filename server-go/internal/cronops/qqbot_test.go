package cronops

import (
	"context"
	"errors"
	"testing"

	"github.com/yetone/alma/server-go/internal/jsonx"
)

func TestDeliverQQBot(t *testing.T) {
	body := func(target any) *jsonx.Object {
		b := jsonx.NewObject()
		b.Set("platform", "qqbot")
		b.Set("target", target)
		b.Set("text", "**daily**")
		return b
	}
	o := &Ops{}
	if _, err := o.deliver(body("c2c:u1")); err == nil || errors.Is(err, errDefer) {
		t.Errorf("no bot: %v", err)
	}
	var got []string
	o.QQBot = func(_ context.Context, chat, text string) error {
		got = append(got, chat+"|"+text)
		return nil
	}
	if _, err := o.deliver(body("group:g1")); err != nil || len(got) != 1 || got[0] != "group:g1|**daily**" {
		t.Errorf("send: %v %q", err, got)
	}
	if _, err := o.deliver(body("")); err == nil || errors.Is(err, errDefer) {
		t.Errorf("empty target: %v", err)
	}
	if _, err := o.deliver(body(5.0)); err == nil || errors.Is(err, errDefer) {
		t.Errorf("bad target: %v", err)
	}
	p := jsonx.NewObject()
	p.Set("deliveryPlatform", "qqbot")
	if v, ok := deliveryPlatform(p); !ok || v != "qqbot" {
		t.Errorf("deliveryPlatform %v %v", v, ok)
	}
}
