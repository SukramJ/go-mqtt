// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// r8iCheckSet fails unless the three files in dir belong together: the
// leaf verifies against ca.pem for localhost and server.key is the leaf's
// key; server.key is 0600 (except on Windows).
func r8iCheckSet(t *testing.T, dir string) {
	t.Helper()
	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("ca.pem holds no certificate")
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
	if err != nil {
		t.Fatalf("server.pem and server.key do not belong together: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, DNSName: "localhost"}); err != nil {
		t.Fatalf("server.pem does not verify against ca.pem: %v", err)
	}
	if runtime.GOOS == "windows" {
		return // no POSIX permission bits to check
	}
	info, err := os.Stat(filepath.Join(dir, "server.key"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("server.key mode %o, want 600", perm)
	}
}

func r8iRead(t *testing.T, dir, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestRunIsIdempotentForAConsistentSet: a fresh, consistent set is kept.
func TestRunIsIdempotentForAConsistentSet(t *testing.T) {
	dir := t.TempDir()
	if err := run(dir); err != nil {
		t.Fatal(err)
	}
	r8iCheckSet(t, dir)
	before := r8iRead(t, dir, "server.pem")
	if err := run(dir); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, r8iRead(t, dir, "server.pem")) {
		t.Fatal("a fresh, consistent set was regenerated")
	}
}

// TestRunRegeneratesAnInconsistentSet (MQ-P3-test-13): a set whose CA or
// key does not belong to the leaf — a replaced ca.pem, a run cut short
// between two files — is regenerated, not accepted because the leaf has
// not expired.
func TestRunRegeneratesAnInconsistentSet(t *testing.T) {
	for _, name := range []string{"ca.pem", "server.key"} {
		t.Run(name, func(t *testing.T) {
			dir, other := t.TempDir(), t.TempDir()
			if err := run(dir); err != nil {
				t.Fatal(err)
			}
			if err := run(other); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, name), r8iRead(t, other, name), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := run(dir); err != nil {
				t.Fatal(err)
			}
			r8iCheckSet(t, dir)
		})
	}
}

// TestRunReplacesAnUnparsableKey: a key file that is not a key at all is
// regenerated too.
func TestRunReplacesAnUnparsableKey(t *testing.T) {
	dir := t.TempDir()
	if err := run(dir); err != nil {
		t.Fatal(err)
	}
	junk := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("junk")})
	if err := os.WriteFile(filepath.Join(dir, "server.key"), junk, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(dir); err != nil {
		t.Fatal(err)
	}
	r8iCheckSet(t, dir)
}
