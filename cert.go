package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"fmt"
	"math/big"
	"net"
	"time"
)

// EphemeralCert holds an in-memory self-signed ECDSA P-256 TLS certificate
// compliant with browser WebTransport serverCertificateHashes requirements.
type EphemeralCert struct {
	TLSCert    tls.Certificate
	X509Cert   *x509.Certificate
	RawDER     []byte
	SHA256     [32]byte
	HashBase64 string
}

// GenerateEphemeralCert creates a fresh in-memory ECDSA P-256 self-signed TLS
// certificate valid for 10 days (<= 14 days as required by WebTransport
// serverCertificateHashes) with SANs for 127.0.0.1 and localhost.
func GenerateEphemeralCert() (*EphemeralCert, error) {
	privKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate ECDSA P-256 key: %w", err)
	}

	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serialNumber, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, fmt.Errorf("generate serial number: %w", err)
	}

	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serialNumber,
		Subject: pkix.Name{
			CommonName: "localhost",
		},
		NotBefore:             now.Add(-1 * time.Minute),
		NotAfter:              now.Add(10 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &privKey.PublicKey, privKey)
	if err != nil {
		return nil, fmt.Errorf("create certificate: %w", err)
	}

	parsed, err := x509.ParseCertificate(derBytes)
	if err != nil {
		return nil, fmt.Errorf("parse generated certificate: %w", err)
	}

	digest := sha256.Sum256(derBytes)
	tlsCert := tls.Certificate{
		Certificate: [][]byte{derBytes},
		PrivateKey:  privKey,
		Leaf:        parsed,
	}

	return &EphemeralCert{
		TLSCert:    tlsCert,
		X509Cert:   parsed,
		RawDER:     derBytes,
		SHA256:     digest,
		HashBase64: base64.StdEncoding.EncodeToString(digest[:]),
	}, nil
}
