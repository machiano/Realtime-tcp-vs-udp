package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

const (
	defaultHTTPAddr = "127.0.0.1:8080"
	defaultWTAddr   = "127.0.0.1:4433"
	defaultHz       = 60
)

type App struct {
	cert     *EphemeralCert
	hub      *Hub
	httpAddr string
	wtAddr   string
	hz       int

	tcp    *tcpServer
	udp    *udpServer
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newApp(cert *EphemeralCert, httpAddr, wtAddr string, hz int) *App {
	if hz <= 0 {
		hz = defaultHz
	}
	return &App{
		cert:     cert,
		hub:      newHub(),
		httpAddr: httpAddr,
		wtAddr:   wtAddr,
		hz:       hz,
	}
}

func (a *App) start(parentCtx context.Context) (string, string, error) {
	ctx, cancel := context.WithCancel(parentCtx)
	a.cancel = cancel

	tcpSrv, boundHTTPAddr, err := startTCPServer(ctx, a.httpAddr, a.cert, a.hub)
	if err != nil {
		cancel()
		return "", "", err
	}
	a.tcp = tcpSrv

	udpSrv, boundWTAddr, err := startUDPServer(ctx, a.wtAddr, boundHTTPAddr, a.cert, a.hub)
	if err != nil {
		_ = tcpSrv.ln.Close()
		cancel()
		return "", "", err
	}
	a.udp = udpSrv

	a.wg.Add(3)
	go func() {
		defer a.wg.Done()
		a.tcp.serve()
	}()
	go func() {
		defer a.wg.Done()
		a.udp.serve(ctx)
	}()
	go func() {
		defer a.wg.Done()
		runBroadcaster(ctx, a.hub, a.hz)
	}()

	return boundHTTPAddr, boundWTAddr, nil
}

func (a *App) shutdown(ctx context.Context) error {
	if a.cancel != nil {
		a.cancel()
	}

	var errs []error
	if a.tcp != nil {
		if err := a.tcp.shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if a.udp != nil {
		if err := a.udp.close(); err != nil {
			errs = append(errs, err)
		}
	}

	a.wg.Wait()
	return errors.Join(errs...)
}

func main() {
	hz := flag.Int("hz", defaultHz, "broadcast tick rate in Hz")
	flag.Parse()

	cert, err := GenerateEphemeralCert()
	if err != nil {
		log.Fatalf("failed to generate ephemeral TLS certificate: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	app := newApp(cert, defaultHTTPAddr, defaultWTAddr, *hz)
	httpAddr, wtAddr, err := app.start(ctx)
	if err != nil {
		log.Fatalf("failed to start servers: %v", err)
	}

	log.Printf("Websocket server listening on http://%s (ws://%s/ws)", httpAddr, httpAddr)
	log.Printf("Webtransport server listening on https://%s/wt (UDP)", wtAddr)
	log.Printf("Broadcast rate: %d Hz | Cert SHA-256 (base64): %s", app.hz, cert.HashBase64)
	log.Printf("Open http://%s in your browser", httpAddr)
	log.Printf("clumsy options- outbound and loopback and ((tcp.SrcPort == 8080 and !tcp.Syn) or udp.SrcPort == 4433)")

	<-ctx.Done()
	log.Printf("Shutting down servers...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.shutdown(shutdownCtx); err != nil {
		log.Printf("Shutdown error: %v", err)
	}
	log.Printf("Shutdown complete.")
}
