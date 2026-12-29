package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/coder/websocket"
)

//go:embed static/index.html static/styles.css static/app.js
var staticFS embed.FS

const (
	wsSendBufferSize = 128
	wsWriteTimeout   = 5 * time.Second
)

type wsClient struct {
	conn *websocket.Conn
	send chan []byte
	done chan struct{}
}

type tcpServer struct {
	cert   *EphemeralCert
	hub    *Hub
	server *http.Server
	ln     net.Listener
}

func startTCPServer(ctx context.Context, addr string, cert *EphemeralCert, hub *Hub) (*tcpServer, string, error) {
	// explicit for clumsy
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		return nil, "", fmt.Errorf("listen TCP %s: %w", addr, err)
	}

	s := &tcpServer{
		cert: cert,
		hub:  hub,
		ln:   ln,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleStatic)
	mux.HandleFunc("/cert-hash", s.handleCertHash)
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		s.handleWebSocket(ctx, w, r)
	})

	s.server = &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	return s, ln.Addr().String(), nil
}

func (s *tcpServer) serve() {
	if err := s.server.Serve(s.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("HTTP/WS server error: %v", err)
	}
}

func (s *tcpServer) shutdown(ctx context.Context) error {
	if s.server == nil {
		return nil
	}
	if err := s.server.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown HTTP server: %w", err)
	}
	return nil
}

func (s *tcpServer) handleStatic(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var filePath, contentType string
	switch r.URL.Path {
	case "/":
		filePath = "static/index.html"
		contentType = "text/html; charset=utf-8"
	case "/styles.css":
		filePath = "static/styles.css"
		contentType = "text/css; charset=utf-8"
	case "/app.js":
		filePath = "static/app.js"
		contentType = "application/javascript; charset=utf-8"
	default:
		http.NotFound(w, r)
		return
	}

	data, err := staticFS.ReadFile(filePath)
	if err != nil {
		http.Error(w, "failed to load asset", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "no-store")
	if r.Method == http.MethodGet {
		_, _ = w.Write(data)
	}
}

func (s *tcpServer) handleCertHash(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(certHashResponse{
		Hash:      s.cert.HashBase64,
		Algorithm: "sha-256",
	})
}

func (s *tcpServer) handleWebSocket(serverCtx context.Context, w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns: []string{"127.0.0.1:*", "localhost:*"},
	})
	if err != nil {
		log.Printf("WebSocket accept error\n %v", err)
		return
	}
	defer conn.CloseNow()

	readCtx := conn.CloseRead(serverCtx)

	client := &wsClient{
		conn: conn,
		send: make(chan []byte, wsSendBufferSize),
		done: make(chan struct{}),
	}
	s.hub.addWS(client)
	defer func() {
		s.hub.removeWS(client)
		close(client.done)
	}()

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for {
			select {
			case <-readCtx.Done():
				return
			case payload := <-client.send:
				writeCtx, cancel := context.WithTimeout(readCtx, wsWriteTimeout)
				err := conn.Write(writeCtx, websocket.MessageText, payload)
				cancel()
				if err != nil {
					return
				}
			}
		}
	}()

	<-writerDone
	_ = conn.Close(websocket.StatusNormalClosure, "closing")
}
