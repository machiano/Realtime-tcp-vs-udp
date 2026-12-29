package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/webtransport-go"
)

func TestCertificateCompliance(t *testing.T) {
	cert, err := GenerateEphemeralCert()
	if err != nil {
		t.Fatalf("GenerateEphemeralCert() error: %v", err)
	}

	pubKey, ok := cert.X509Cert.PublicKey.(*ecdsa.PublicKey)
	if !ok {
		t.Fatalf("expected *ecdsa.PublicKey, got %T", cert.X509Cert.PublicKey)
	}
	if pubKey.Curve != elliptic.P256() {
		t.Fatalf("expected ECDSA P-256 curve, got %v", pubKey.Curve)
	}

	now := time.Now().UTC()
	if cert.X509Cert.NotBefore.After(now) {
		t.Fatalf("certificate NotBefore (%v) is in the future relative to %v", cert.X509Cert.NotBefore, now)
	}
	if cert.X509Cert.NotAfter.Before(now) {
		t.Fatalf("certificate NotAfter (%v) is already expired", cert.X509Cert.NotAfter)
	}
	validity := cert.X509Cert.NotAfter.Sub(cert.X509Cert.NotBefore)
	if validity > 14*24*time.Hour {
		t.Fatalf("certificate validity %v exceeds 14-day browser WebTransport limit", validity)
	}

	var hasLoopbackIP bool
	for _, ip := range cert.X509Cert.IPAddresses {
		if ip.Equal(net.IPv4(127, 0, 0, 1)) {
			hasLoopbackIP = true
			break
		}
	}
	if !hasLoopbackIP {
		t.Fatalf("certificate missing IP SAN 127.0.0.1; got %v", cert.X509Cert.IPAddresses)
	}

	var hasLocalhostDNS bool
	for _, dns := range cert.X509Cert.DNSNames {
		if dns == "localhost" {
			hasLocalhostDNS = true
			break
		}
	}
	if !hasLocalhostDNS {
		t.Fatalf("certificate missing DNS SAN localhost; got %v", cert.X509Cert.DNSNames)
	}

	expectedDigest := sha256.Sum256(cert.RawDER)
	if len(cert.SHA256) != 32 || cert.SHA256 != expectedDigest {
		t.Fatalf("certificate SHA-256 digest mismatch")
	}

	decoded, err := base64.StdEncoding.DecodeString(cert.HashBase64)
	if err != nil {
		t.Fatalf("failed to base64 decode HashBase64: %v", err)
	}
	if len(decoded) != 32 {
		t.Fatalf("expected 32-byte decoded SHA-256 hash, got %d bytes", len(decoded))
	}
	for i := range expectedDigest {
		if decoded[i] != expectedDigest[i] {
			t.Fatalf("decoded hash byte %d mismatch", i)
		}
	}
}

func startTestApp(t *testing.T) (*App, string, string) {
	t.Helper()

	cert, err := GenerateEphemeralCert()
	if err != nil {
		t.Fatalf("GenerateEphemeralCert() error: %v", err)
	}

	app := newApp(cert, "127.0.0.1:0", "127.0.0.1:0", 60)
	httpAddr, wtAddr, err := app.start(context.Background())
	if err != nil {
		t.Fatalf("app.start() error: %v", err)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := app.shutdown(ctx); err != nil {
			t.Logf("app.shutdown() warning: %v", err)
		}
	})

	return app, httpAddr, wtAddr
}

func TestHTTPAndCertHashEndpoints(t *testing.T) {
	app, httpAddr, _ := startTestApp(t)
	client := &http.Client{Timeout: 5 * time.Second}

	// Verify GET / returns HTTP 200 HTML.
	resp, err := client.Get("http://" + httpAddr + "/")
	if err != nil {
		t.Fatalf("GET / failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("reading GET / body failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("GET / Content-Type = %q, want text/html", ct)
	}
	if !strings.Contains(string(body), "WebTransport") || !strings.Contains(string(body), "/styles.css") || !strings.Contains(string(body), "/app.js") {
		t.Fatalf("GET / body missing expected WebTransport UI or asset references")
	}

	// Verify GET /styles.css returns HTTP 200 CSS.
	resp, err = client.Get("http://" + httpAddr + "/styles.css")
	if err != nil {
		t.Fatalf("GET /styles.css failed: %v", err)
	}
	cssBody, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("reading GET /styles.css body failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /styles.css status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/css") {
		t.Fatalf("GET /styles.css Content-Type = %q, want text/css", ct)
	}
	if !strings.Contains(string(cssBody), "--stall") {
		t.Fatalf("GET /styles.css body missing expected CSS rules")
	}

	// Verify GET /app.js returns HTTP 200 JS.
	resp, err = client.Get("http://" + httpAddr + "/app.js")
	if err != nil {
		t.Fatalf("GET /app.js failed: %v", err)
	}
	jsBody, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("reading GET /app.js body failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /app.js status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "javascript") {
		t.Fatalf("GET /app.js Content-Type = %q, want javascript", ct)
	}
	if !strings.Contains(string(jsBody), "serverCertificateHashes") {
		t.Fatalf("GET /app.js body missing expected WebTransport client logic")
	}

	// Verify unknown static paths return HTTP 404.
	resp, err = client.Get("http://" + httpAddr + "/nonexistent")
	if err != nil {
		t.Fatalf("GET /nonexistent failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /nonexistent status = %d, want 404", resp.StatusCode)
	}

	// Verify GET /cert-hash returns valid 32-byte base64 hash matching server cert.
	resp, err = client.Get("http://" + httpAddr + "/cert-hash")
	if err != nil {
		t.Fatalf("GET /cert-hash failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /cert-hash status = %d, want 200", resp.StatusCode)
	}

	var payload certHashResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decoding /cert-hash JSON failed: %v", err)
	}
	if payload.Hash != app.cert.HashBase64 {
		t.Fatalf("/cert-hash hash = %q, want %q", payload.Hash, app.cert.HashBase64)
	}
	rawHash, err := base64.StdEncoding.DecodeString(payload.Hash)
	if err != nil {
		t.Fatalf("base64 decoding /cert-hash failed: %v", err)
	}
	if len(rawHash) != 32 {
		t.Fatalf("/cert-hash decoded length = %d, want 32", len(rawHash))
	}
}

func TestWebSocketStreaming(t *testing.T) {
	_, httpAddr, _ := startTestApp(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, _, err := websocket.Dial(ctx, "ws://"+httpAddr+"/ws", nil)
	if err != nil {
		t.Fatalf("websocket.Dial failed: %v", err)
	}
	defer conn.CloseNow()

	var prevSeq uint32
	for i := 0; i < 5; i++ {
		msgType, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("websocket Read #%d failed: %v", i+1, err)
		}
		if msgType != websocket.MessageText {
			t.Fatalf("message #%d type = %v, want MessageText", i+1, msgType)
		}

		var tick TickPayload
		if err := json.Unmarshal(data, &tick); err != nil {
			t.Fatalf("message #%d invalid JSON %q: %v", i+1, string(data), err)
		}
		if tick.Seq == 0 || tick.T <= 0 {
			t.Fatalf("message #%d unexpected tick fields: %+v", i+1, tick)
		}
		if tick.X < 0 || tick.X > 1 || tick.Y < 0 || tick.Y > 1 {
			t.Fatalf("message #%d coordinates out of [0,1]: %+v", i+1, tick)
		}
		if i > 0 && tick.Seq != prevSeq+1 {
			t.Fatalf("message #%d non-consecutive seq: got %d, want %d", i+1, tick.Seq, prevSeq+1)
		}
		prevSeq = tick.Seq
	}

	_ = conn.Close(websocket.StatusNormalClosure, "test done")
}

func TestWebTransportDatagramStreaming(t *testing.T) {
	app, _, wtAddr := startTestApp(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Verify server certificate hash the same way browsers validate serverCertificateHashes.
	transport := &webtransport.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true,
			VerifyConnection: func(cs tls.ConnectionState) error {
				if len(cs.PeerCertificates) == 0 {
					return fmt.Errorf("no peer certificates")
				}
				got := sha256.Sum256(cs.PeerCertificates[0].Raw)
				if got != app.cert.SHA256 {
					return fmt.Errorf("peer cert SHA-256 mismatch")
				}
				return nil
			},
		},
		QUICConfig: &quic.Config{
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
		},
	}
	defer transport.Close()

	resp, sess, err := transport.Dial(ctx, "https://"+wtAddr+"/wt", nil)
	if err != nil {
		t.Fatalf("webtransport Dial failed: %v", err)
	}
	defer sess.CloseWithError(0, "test done")

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("webtransport upgrade status = %d, want 200", resp.StatusCode)
	}

	var prevSeq uint32
	for i := 0; i < 5; i++ {
		data, err := sess.ReceiveDatagram(ctx)
		if err != nil {
			t.Fatalf("ReceiveDatagram #%d failed: %v", i+1, err)
		}

		var tick TickPayload
		if err := json.Unmarshal(data, &tick); err != nil {
			t.Fatalf("datagram #%d invalid JSON %q: %v", i+1, string(data), err)
		}
		if tick.Seq == 0 || tick.T <= 0 {
			t.Fatalf("datagram #%d unexpected tick fields: %+v", i+1, tick)
		}
		if tick.X < 0 || tick.X > 1 || tick.Y < 0 || tick.Y > 1 {
			t.Fatalf("datagram #%d coordinates out of [0,1]: %+v", i+1, tick)
		}
		if i > 0 && tick.Seq <= prevSeq {
			t.Fatalf("datagram #%d seq did not increase: got %d after %d", i+1, tick.Seq, prevSeq)
		}
		prevSeq = tick.Seq
	}
}
