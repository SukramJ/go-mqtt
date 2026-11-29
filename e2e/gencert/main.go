// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

// Package main implements gencert, a standalone generator for the
// throwaway CA and TLS server certificate the e2e test brokers (see
// ../testdata/mosquitto.conf) use for their TLS listener.
//
// Usage:
//
//	go run ./e2e/gencert -out e2e/testdata/certs
//
// It writes three files under -out:
//
//	ca.pem      self-signed CA certificate (0644)
//	server.pem  server leaf certificate signed by the CA, SAN
//	            localhost/127.0.0.1/::1 (0644)
//	server.key  server private key, PKCS#8 PEM (0600)
//
// gencert is idempotent: if all three files already exist, belong
// together (the server certificate verifies against ca.pem and
// server.key is its key) AND the server certificate still has more than
// certExpiryMargin of validity left, it does nothing and exits 0, so
// `make e2e-certs` is safe to run repeatedly (e.g. as an e2e-up
// dependency) without generating a fresh, mutually distrusting CA/cert
// pair on every invocation. Anything else — a missing, unparsable,
// expired or soon-to-expire file, or a set that does not belong together
// — regenerates all three (the server cert is only valid against a CA
// generated in the same run). Each file is written under a temporary
// name and renamed into place, so an interrupted run leaves no partly
// written file.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// certValidity is deliberately short: these certs exist only for the
// lifetime of a local/CI e2e run, never for a long-lived deployment.
const certValidity = 24 * time.Hour

// clockSkew backdates NotBefore so a few minutes of clock drift
// between the host generating the cert and the container serving it
// doesn't make the cert look "not yet valid".
const clockSkew = 5 * time.Minute

// certExpiryMargin is the minimum remaining validity the idempotency
// guard requires before it will reuse an existing server certificate.
// Anything expired, or expiring within this margin, is treated as
// stale and triggers regeneration — otherwise a cert generated just
// before an e2e run could expire mid-run (or an operator re-running
// `make e2e-certs` right at the edge of the 24h window would get a
// cert that's already unusable by the time the brokers start).
const certExpiryMargin = 1 * time.Hour

func main() {
	outDir := flag.String("out", "", "output directory for ca.pem, server.pem, server.key (required)")
	flag.Parse()

	if *outDir == "" {
		slog.Error("missing required flag", "flag", "-out")
		os.Exit(1)
	}

	if err := run(*outDir); err != nil {
		slog.Error("gencert failed", "error", err)
		os.Exit(1)
	}
}

func run(outDir string) error {
	caPath := filepath.Join(outDir, "ca.pem")
	certPath := filepath.Join(outDir, "server.pem")
	keyPath := filepath.Join(outDir, "server.key")

	if filesExist(caPath, certPath, keyPath) {
		fresh, reason := setFresh(caPath, certPath, keyPath)
		if fresh {
			slog.Info("e2e certs already present and valid, skipping generation", "dir", outDir)
			return nil
		}
		slog.Info("e2e certs present but stale, regenerating CA + server cert pair", "dir", outDir, "reason", reason)
	}

	if err := os.MkdirAll(outDir, 0o755); err != nil { //nolint:gosec // must stay traversable by whatever uid the docker bind-mount reads it as
		return fmt.Errorf("create output dir %q: %w", outDir, err)
	}

	caCert, caKey, err := generateCA()
	if err != nil {
		return fmt.Errorf("generate CA: %w", err)
	}

	serverDER, serverKey, err := generateServerCert(caCert, caKey)
	if err != nil {
		return fmt.Errorf("generate server cert: %w", err)
	}

	keyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	if err != nil {
		return fmt.Errorf("marshal server private key: %w", err)
	}

	// Key first: a run cut short between two renames leaves a set that
	// setFresh rejects on the next run.
	if err := writePEM(keyPath, "PRIVATE KEY", keyDER, 0o600); err != nil {
		return err
	}
	if err := writePEM(certPath, "CERTIFICATE", serverDER, 0o644); err != nil {
		return err
	}
	if err := writePEM(caPath, "CERTIFICATE", caCert.Raw, 0o644); err != nil {
		return err
	}

	slog.Info("generated e2e TLS certs", "dir", outDir)
	return nil
}

// filesExist reports whether every path exists and is non-empty.
func filesExist(paths ...string) bool {
	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil || info.Size() == 0 {
			return false
		}
	}
	return true
}

// setFresh reports whether the three files form one usable set: the
// server certificate is fresh (see serverCertFresh), verifies against
// ca.pem for localhost, and server.key holds its private key. On a
// negative result, reason explains why, for logging.
func setFresh(caPath, certPath, keyPath string) (fresh bool, reason string) {
	if fresh, reason := serverCertFresh(certPath); !fresh {
		return false, reason
	}
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return false, fmt.Sprintf("%s and %s do not belong together: %v", certPath, keyPath, err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return false, fmt.Sprintf("%s: parse certificate: %v", certPath, err)
	}
	caPEM, err := os.ReadFile(caPath) //nolint:gosec // path is this program's own fixed output location, not user input
	if err != nil {
		return false, fmt.Sprintf("read %s: %v", caPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return false, fmt.Sprintf("%s: no certificate found", caPath)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, DNSName: "localhost"}); err != nil {
		return false, fmt.Sprintf("%s does not verify against %s: %v", certPath, caPath, err)
	}
	return true, ""
}

// serverCertFresh reports whether the server certificate PEM at
// certPath parses and still has more than certExpiryMargin of
// validity remaining. Any failure to read/decode/parse it, or a
// NotAfter within certExpiryMargin (including already past),
// is treated as "not fresh" — the caller regenerates the whole
// CA/server-cert pair in that case. On a negative result, reason
// explains why, for logging.
func serverCertFresh(certPath string) (fresh bool, reason string) {
	data, err := os.ReadFile(certPath) //nolint:gosec // path is this program's own fixed output location, not user input
	if err != nil {
		return false, fmt.Sprintf("read %s: %v", certPath, err)
	}

	block, _ := pem.Decode(data)
	if block == nil {
		return false, fmt.Sprintf("%s: no PEM block found", certPath)
	}

	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return false, fmt.Sprintf("%s: parse certificate: %v", certPath, err)
	}

	deadline := cert.NotAfter.Add(-certExpiryMargin)
	if time.Now().After(deadline) {
		return false, fmt.Sprintf(
			"%s: expires %s (within %s margin, or already expired)",
			certPath, cert.NotAfter.Format(time.RFC3339), certExpiryMargin,
		)
	}

	return true, ""
}

// generateCA creates a fresh, self-signed CA certificate and key.
func generateCA() (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generate CA key: %w", err)
	}

	serial, err := randSerial()
	if err != nil {
		return nil, nil, err
	}

	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "go-mqtt e2e test CA",
			Organization: []string{"go-mqtt e2e"},
		},
		NotBefore:             now.Add(-clockSkew),
		NotAfter:              now.Add(certValidity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, nil, fmt.Errorf("self-sign CA: %w", err)
	}

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, fmt.Errorf("parse CA cert: %w", err)
	}
	return cert, key, nil
}

// generateServerCert creates a server leaf certificate, signed by
// caCert/caKey, valid for localhost/127.0.0.1/::1.
func generateServerCert(caCert *x509.Certificate, caKey *ecdsa.PrivateKey) ([]byte, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generate server key: %w", err)
	}

	serial, err := randSerial()
	if err != nil {
		return nil, nil, err
	}

	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    now.Add(-clockSkew),
		NotAfter:     now.Add(certValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, fmt.Errorf("sign server cert: %w", err)
	}
	return der, key, nil
}

// randSerial returns a random, positive 128-bit certificate serial.
func randSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("generate serial number: %w", err)
	}
	return serial, nil
}

// writePEM PEM-encodes der under the given block type and writes it
// to path: to a fresh temporary file in the same directory first, then
// renamed over path, so path is either the old file or the whole new
// one and always carries perm (os.WriteFile applies perm only when it
// creates the file). perm is caller-controlled: ca.pem/server.pem are
// intentionally world-readable (0644) so a container bind-mounting
// e2e/testdata can read them regardless of the uid it runs as, while
// server.key is written 0600.
func writePEM(path, blockType string, der []byte, perm os.FileMode) error {
	block := &pem.Block{Type: blockType, Bytes: der}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("write %q: %w", path, err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }() // a no-op once renamed
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write %q: %w", path, err)
	}
	if _, err := tmp.Write(pem.EncodeToMemory(block)); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write %q: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("write %q: %w", path, err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("write %q: %w", path, err)
	}
	return nil
}
