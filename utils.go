package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"sync"
	"time"
)

const (
	orbitPeriodSeconds = 2.5
	orbitRadius        = 0.38
)

// TickPayload is the compact JSON state frame broadcast at the configured Hz.
// At ~50 bytes serialized, it stays well under the ~1200-byte QUIC datagram MTU.
type TickPayload struct {
	Seq uint32  `json:"s"`
	X   float64 `json:"x"`
	Y   float64 `json:"y"`
	T   int64   `json:"t"`
}

type certHashResponse struct {
	Hash      string `json:"hash"`
	Algorithm string `json:"algorithm"`
}

// Hub fans out identical state ticks to all connected WebSocket (TCP) and
// WebTransport (UDP) clients without ever letting slow TCP writes stall UDP.
type Hub struct {
	mu        sync.RWMutex
	wsClients map[*wsClient]struct{}
	wtClients map[*wtClient]struct{}
}

func newHub() *Hub {
	return &Hub{
		wsClients: make(map[*wsClient]struct{}),
		wtClients: make(map[*wtClient]struct{}),
	}
}

func (h *Hub) addWS(c *wsClient) {
	h.mu.Lock()
	h.wsClients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *Hub) removeWS(c *wsClient) {
	h.mu.Lock()
	delete(h.wsClients, c)
	h.mu.Unlock()
}

func (h *Hub) addWT(c *wtClient) {
	h.mu.Lock()
	h.wtClients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *Hub) removeWT(c *wtClient) {
	h.mu.Lock()
	delete(h.wtClients, c)
	h.mu.Unlock()
}

// Broadcast delivers payload to every client in a strictly non-blocking manner.
// Slow or backpressured WebSocket clients never stall the ticker or UDP peers.
func (h *Hub) Broadcast(payload []byte) {
	h.mu.RLock()
	for c := range h.wsClients {
		select {
		case c.send <- payload:
		default:
			// TCP send queue is saturated; drop from hub queue instead of stalling ticker.
		}
	}

	var staleWT []*wtClient
	for c := range h.wtClients {
		if c.session.Context().Err() != nil {
			staleWT = append(staleWT, c)
			continue
		}
		select {
		case c.send <- payload:
		default:
			// Datagram sender busy; skip stale frame for this UDP client.
		}
	}
	h.mu.RUnlock()

	if len(staleWT) > 0 {
		h.mu.Lock()
		for _, c := range staleWT {
			delete(h.wtClients, c)
		}
		h.mu.Unlock()
	}
}

// computeOrbitPosition returns normalized (x, y) coordinates in [0, 1] for a
// dot smoothly orbiting a circle once every orbitPeriodSeconds.
func computeOrbitPosition(elapsedSeconds float64) (float64, float64) {
	angle := 2.0 * math.Pi * (elapsedSeconds / orbitPeriodSeconds)
	x := math.Round((0.5+orbitRadius*math.Cos(angle))*10000) / 10000
	y := math.Round((0.5+orbitRadius*math.Sin(angle))*10000) / 10000
	return x, y
}

// runBroadcaster ticks at hz and pushes identical JSON frames into hub.
func runBroadcaster(ctx context.Context, hub *Hub, hz int) {
	interval := time.Second / time.Duration(hz)
	if interval <= 0 {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	startTime := time.Now()
	var seq uint32

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			seq++
			x, y := computeOrbitPosition(now.Sub(startTime).Seconds())
			payload, err := json.Marshal(TickPayload{
				Seq: seq,
				X:   x,
				Y:   y,
				T:   now.UnixMilli(),
			})
			if err != nil {
				continue
			}
			hub.Broadcast(payload)
		}
	}
}

// isAllowedOrigin permits local demo origins (plus empty Origin for Go clients).
func isAllowedOrigin(r *http.Request, boundHTTPAddr string) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	return origin == "http://127.0.0.1:8080" ||
		origin == "http://localhost:8080" ||
		origin == "http://"+boundHTTPAddr
}
