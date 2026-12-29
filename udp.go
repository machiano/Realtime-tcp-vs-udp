package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
)

const wtSendBufferSize = 4

type wtClient struct {
	session *webtransport.Session
	send    chan []byte
	done    chan struct{}
}

type udpServer struct {
	hub    *Hub
	server *webtransport.Server
	conn   *net.UDPConn
}

func startUDPServer(ctx context.Context, addr, boundHTTPAddr string, cert *EphemeralCert, hub *Hub) (*udpServer, string, error) {
	// explicit bind to IPv4 UDP for Webtransport
	udpAddr, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return nil, "", fmt.Errorf("resolve UDP %s: %w", addr, err)
	}
	conn, err := net.ListenUDP("udp4", udpAddr)
	if err != nil {
		return nil, "", fmt.Errorf("listen UDP %s: %w", addr, err)
	}

	boundWTAddr := conn.LocalAddr().String()
	s := &udpServer{
		hub:  hub,
		conn: conn,
	}

	mux := http.NewServeMux()
	tlsConfig := http3.ConfigureTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{cert.TLSCert},
		NextProtos:   []string{http3.NextProtoH3},
	})
	h3Server := &http3.Server{
		Addr:      boundWTAddr,
		Handler:   mux,
		TLSConfig: tlsConfig,
		QUICConfig: &quic.Config{
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
			RequireStreamCreditRelease:       true,
		},
	}
	webtransport.ConfigureHTTP3Server(h3Server)

	s.server = &webtransport.Server{
		H3: h3Server,
		CheckOrigin: func(r *http.Request) bool {
			return isAllowedOrigin(r, boundHTTPAddr)
		},
	}

	mux.HandleFunc("/wt", func(w http.ResponseWriter, r *http.Request) {
		s.handleWebTransport(ctx, w, r)
	})

	return s, boundWTAddr, nil
}

func (s *udpServer) serve(ctx context.Context) {
	if err := s.server.Serve(s.conn); err != nil && !errors.Is(err, http.ErrServerClosed) && ctx.Err() == nil {
		log.Printf("WebTransport server error: %v", err)
	}
}

func (s *udpServer) close() error {
	var err error
	if s.server != nil {
		if cerr := s.server.Close(); cerr != nil {
			err = fmt.Errorf("close WebTransport server: %w", cerr)
		}
	}
	if s.conn != nil {
		_ = s.conn.Close()
	}
	return err
}

func (s *udpServer) handleWebTransport(serverCtx context.Context, w http.ResponseWriter, r *http.Request) {
	session, err := s.server.Upgrade(w, r)
	if err != nil {
		log.Printf("WebTransport upgrade failed: %v", err)
		http.Error(w, "webtransport upgrade failed", http.StatusInternalServerError)
		return
	}

	client := &wtClient{
		session: session,
		send:    make(chan []byte, wtSendBufferSize),
		done:    make(chan struct{}),
	}
	s.hub.addWT(client)

	// Per-session datagram sender ensures SendDatagram never stalls the broadcast loop.
	senderDone := make(chan struct{})
	go func() {
		defer close(senderDone)
		for {
			select {
			case <-session.Context().Done():
				return
			case <-serverCtx.Done():
				return
			case payload := <-client.send:
				if err := session.SendDatagram(payload); err != nil {
					if session.Context().Err() != nil {
						return
					}
					// Ignore transient datagram send errors (e.g. momentary queue/MTU issue).
					log.Printf("WebTransport transient datagram send error: %v", err)
				}
			}
		}
	}()

	select {
	case <-session.Context().Done():
	case <-serverCtx.Done():
	}

	s.hub.removeWT(client)
	close(client.done)
	_ = session.CloseWithError(0, "closing")
	<-senderDone
}
