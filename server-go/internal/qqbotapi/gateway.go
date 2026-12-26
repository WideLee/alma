package qqbotapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// Gateway OpCodes per QQ Bot API v2.
const (
	opDispatch        = 0
	opHeartbeat       = 1
	opIdentify        = 2
	opResume          = 6
	opReconnect       = 7
	opInvalidSession  = 9
	opHello           = 10
	opHeartbeatACK    = 11
)

type wsPacket struct {
	Op int             `json:"op"`
	D  json.RawMessage `json:"d,omitempty"`
	S  *int64          `json:"s,omitempty"`
	T  string          `json:"t,omitempty"`
	ID string          `json:"id,omitempty"`
}

// Gateway maintains a reconnecting outbound WebSocket connection to QQ Bot Gateway.
type Gateway struct {
	Client        *Client
	Intents       uint32
	OnMessage     func(*MessageEvent)
	OnInteraction func(*InteractionEvent)
	OnState       func(error)
	Backoff       time.Duration
	Sleep         func(ctx context.Context, d time.Duration)

	mu        sync.Mutex
	sessionID string
	seq       int64
}

func (g *Gateway) sleep(ctx context.Context, d time.Duration) {
	if g.Sleep != nil {
		g.Sleep(ctx, d)
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func (g *Gateway) intents() uint32 {
	if g.Intents != 0 {
		return g.Intents
	}
	return DefaultIntents
}

func (g *Gateway) getSession() (string, int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sessionID, g.seq
}

func (g *Gateway) setSession(id string, seq int64) {
	g.mu.Lock()
	g.sessionID = id
	g.seq = seq
	g.mu.Unlock()
}

func (g *Gateway) clearSession() {
	g.mu.Lock()
	g.sessionID = ""
	g.seq = 0
	g.mu.Unlock()
}

func (g *Gateway) setSeq(s int64) {
	g.mu.Lock()
	if s > g.seq {
		g.seq = s
	}
	g.mu.Unlock()
}

// Run connects to the gateway and reconnects until ctx is canceled.
func (g *Gateway) Run(ctx context.Context) {
	wait := g.Backoff
	if wait <= 0 {
		wait = 2 * time.Second
	}
	maxDelay := 60 * time.Second
	if g.Backoff <= 0 {
		maxDelay = 120 * time.Second
	}
	delay := wait
	dialFails := 0
	for ctx.Err() == nil {
		up, fatal, dialFailed, gwURL, err := g.once(ctx)
		if ctx.Err() != nil {
			return
		}
		if g.OnState != nil {
			if err == nil {
				err = errors.New("qqbotapi: gateway connection closed")
			}
			g.OnState(err)
		}
		if fatal {
			return
		}
		if dialFailed {
			dialFails++
			if dialFails >= 2 && gwURL != "" {
				g.Client.InvalidateGatewayIf(gwURL)
				dialFails = 0
			}
		} else {
			dialFails = 0
		}
		if up {
			delay = wait
		}
		var apiErr *APIError
		if g.Backoff <= 0 && errors.As(err, &apiErr) && apiErr.IsRateLimit() && delay < 15*time.Second {
			delay = 15 * time.Second
		}
		g.sleep(ctx, delay)
		delay = min(delay*2, maxDelay)
	}
}

func (g *Gateway) once(ctx context.Context) (up, fatal, dialFailed bool, gwURL string, err error) {
	if g.Client == nil {
		return false, true, false, "", errors.New("qqbotapi: nil client")
	}
	dctx, dcancel := context.WithTimeout(ctx, 20*time.Second)
	gwURL, err = g.Client.GetGateway(dctx)
	if err != nil {
		dcancel()
		return false, false, false, "", err
	}
	tok, err := g.Client.Token(dctx)
	if err != nil {
		dcancel()
		return false, false, false, gwURL, err
	}
	conn, _, err := websocket.Dial(dctx, gwURL, &websocket.DialOptions{
		HTTPClient: g.Client.httpClient(),
		HTTPHeader: http.Header{"User-Agent": {g.Client.userAgent()}},
	})
	dcancel()
	if err != nil {
		return false, false, true, gwURL, err
	}
	defer conn.CloseNow()
	conn.SetReadLimit(16 << 20)

	var writeMu sync.Mutex
	sendJSON := func(v any) error {
		raw, err := json.Marshal(v)
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return conn.Write(wctx, websocket.MessageText, raw)
	}

	hbCtx, hbCancel := context.WithCancel(ctx)
	var hbWG sync.WaitGroup
	defer func() {
		hbCancel()
		hbWG.Wait()
	}()
	var hbStarted atomic.Bool
	var dead atomic.Pointer[error]
	var lastACK atomic.Int64
	lastACK.Store(time.Now().UnixNano())

	startHeartbeat := func(interval time.Duration) {
		if interval <= 0 {
			interval = 30 * time.Second
		}
		if !hbStarted.CompareAndSwap(false, true) {
			return
		}
		hbWG.Add(1)
		go func() {
			defer hbWG.Done()
			t := time.NewTicker(interval)
			defer t.Stop()
			for {
				select {
				case <-hbCtx.Done():
					return
				case <-t.C:
				}
				_, seq := g.getSession()
				var d any
				if seq > 0 {
					d = seq
				}
				if err := sendJSON(map[string]any{"op": opHeartbeat, "d": d}); err != nil {
					if hbCtx.Err() == nil {
						dead.Store(&err)
						conn.CloseNow()
					}
					return
				}
				// Allow 2.5 heartbeat intervals without ACK before treating link as dead.
				if time.Since(time.Unix(0, lastACK.Load())) > interval*5/2 {
					e := errors.New("qqbotapi: heartbeat ack timeout")
					dead.Store(&e)
					conn.CloseNow()
					return
				}
			}
		}()
	}

	for {
		_, raw, err := conn.Read(ctx)
		if err != nil {
			if e := dead.Load(); e != nil {
				return up, false, false, gwURL, *e
			}
			switch status := websocket.CloseStatus(err); status {
			case websocket.StatusCode(4004):
				g.Client.invalidateTokenIf(tok)
				g.clearSession()
				return up, false, false, gwURL, fmt.Errorf("qqbotapi: gateway auth failed (4004): %w", err)
			case websocket.StatusCode(4914):
				return up, true, false, gwURL, errors.New("qqbotapi: bot is delisted or sandbox-only (4914)")
			case websocket.StatusCode(4915):
				return up, true, false, gwURL, errors.New("qqbotapi: bot is banned (4915)")
			case websocket.StatusCode(4009):
				return up, false, false, gwURL, errors.New("qqbotapi: session timed out (4009)")
			}
			return up, false, false, gwURL, err
		}
		var pkt wsPacket
		if err := json.Unmarshal(raw, &pkt); err != nil {
			continue
		}
		if pkt.S != nil && !(pkt.Op == opDispatch && pkt.T == EventReady) {
			g.setSeq(*pkt.S)
		}
		switch pkt.Op {
		case opHello:
			var hello struct {
				HeartbeatInterval int64 `json:"heartbeat_interval"`
			}
			_ = json.Unmarshal(pkt.D, &hello)
			lastACK.Store(time.Now().UnixNano())

			sid, seq := g.getSession()
			if sid != "" && seq > 0 {
				if err := sendJSON(map[string]any{
					"op": opResume,
					"d": map[string]any{
						"token":      "QQBot " + tok,
						"session_id": sid,
						"seq":        seq,
					},
				}); err != nil {
					return up, false, false, gwURL, err
				}
			} else {
				if err := sendJSON(map[string]any{
					"op": opIdentify,
					"d": map[string]any{
						"token":      "QQBot " + tok,
						"intents":    g.intents(),
						"shard":      []int{0, 1},
						"properties": map[string]string{"$os": "alma", "$browser": "alma-qqbot", "$device": "alma"},
					},
				}); err != nil {
					return up, false, false, gwURL, err
				}
			}
			startHeartbeat(time.Duration(hello.HeartbeatInterval) * time.Millisecond)

		case opHeartbeatACK:
			lastACK.Store(time.Now().UnixNano())

		case opHeartbeat:
			_, seq := g.getSession()
			var d any
			if seq > 0 {
				d = seq
			}
			_ = sendJSON(map[string]any{"op": opHeartbeat, "d": d})

		case opReconnect:
			return up, false, false, gwURL, errors.New("qqbotapi: gateway requested reconnect")

		case opInvalidSession:
			var resumable bool
			_ = json.Unmarshal(pkt.D, &resumable)
			if !resumable {
				g.clearSession()
			}
			return up, false, false, gwURL, errors.New("qqbotapi: invalid session")

		case opDispatch:
			switch pkt.T {
			case EventReady:
				var ready struct {
					SessionID string `json:"session_id"`
				}
				_ = json.Unmarshal(pkt.D, &ready)
				var startSeq int64
				if pkt.S != nil {
					startSeq = *pkt.S
				}
				if ready.SessionID != "" {
					g.setSession(ready.SessionID, startSeq)
				}
				up = true
				lastACK.Store(time.Now().UnixNano())
				if g.OnState != nil {
					g.OnState(nil)
				}
			case EventResumed:
				up = true
				lastACK.Store(time.Now().UnixNano())
				if g.OnState != nil {
					g.OnState(nil)
				}
			case EventC2CMessageCreate, EventGroupAtMessageCreate, EventGroupMessageCreate:
				if g.OnMessage != nil {
					var ev MessageEvent
					if err := json.Unmarshal(pkt.D, &ev); err == nil {
						ev.EventType = pkt.T
						g.OnMessage(&ev)
					} else {
						g.Client.logf("qqbotapi: decode %s: %v", pkt.T, err)
					}
				}
			case EventInteractionCreate:
				if g.OnInteraction != nil {
					var ev InteractionEvent
					if err := json.Unmarshal(pkt.D, &ev); err == nil {
						g.OnInteraction(&ev)
					} else {
						g.Client.logf("qqbotapi: decode %s: %v", pkt.T, err)
					}
				}
			}
		}
	}
}
