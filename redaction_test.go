// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// TestMalformedBrokerURLDoesNotPrintItsPassword: a password written into a
// BrokerURL that the parser does not recognise as userinfo appears neither
// in the formatted configuration or client nor in Connect's error.
func TestMalformedBrokerURLDoesNotPrintItsPassword(t *testing.T) {
	for _, u := range []string{
		"user:s3cret@127.0.0.1:1883",
		"tcp:/user:s3cret@127.0.0.1:1883",
		"tcp:user:s3cret@127.0.0.1:1883",
		"tcp://user:12#s3cret@127.0.0.1",
		"tcp://user:12/s3cret@127.0.0.1",
		"tcp://user:12?s3cret@127.0.0.1",
		"tcp://user:12#s3cret%40127.0.0.1",
		"tcp://user:s3cret%40127.0.0.1:1883",
		"tcp://me@example:12#s3cret@127.0.0.1",
	} {
		t.Run(u, func(t *testing.T) {
			cfg := TCPConfig{BrokerURL: u, ClientID: "c"}
			var logs bytes.Buffer
			lg := slog.New(slog.NewTextHandler(&logs, nil))
			lg.Info("cfg", slog.Any("cfg", cfg))
			cfg.Logger = lg
			c := NewTCPClient(cfg)
			ctx, cancel := context.WithCancel(context.Background())
			cancel() // the URLs that name a dialable host are not dialled
			err := c.Connect(ctx)
			if err == nil {
				t.Fatal("Connect succeeded")
			}
			for name, out := range map[string]string{
				"String": cfg.String(), "GoString": cfg.GoString(), "client": c.String(),
				"log": logs.String(), "Connect": err.Error(),
			} {
				if strings.Contains(out, "s3cret") {
					t.Errorf("%s prints the password: %s", name, out)
				}
			}
		})
	}
}

// TestBrokerURLWithoutPasswordStaysReadable: only what may hold a password
// is masked.
func TestBrokerURLWithoutPasswordStaysReadable(t *testing.T) {
	for u, want := range map[string]string{
		"tcp://broker:1883":                "tcp://broker:1883",
		"tls://broker":                     "tls://broker",
		"tcp://user:pw@broker:1883":        "tcp://user:xxxxx@broker:1883",
		"tcp://me%40example:pw@broker":     "tcp://me%40example:xxxxx@broker",
		"tcp://user:p%40w@broker:1883/pfx": "tcp://user:xxxxx@broker:1883/pfx",
	} {
		if got := redactBrokerURL(u); got != want {
			t.Errorf("redactBrokerURL(%q) = %q, want %q", u, got, want)
		}
	}
}

// TestClientGoStringRedactsSecrets: %#v of a client prints its
// configuration as %#v of the TCPConfig does, without the password.
func TestClientGoStringRedactsSecrets(t *testing.T) {
	c := NewTCPClient(TCPConfig{
		BrokerURL: "tcp://broker:1883", ClientID: "c", Password: "s3cret",
		UserProperties: []UserProperty{{Key: "token", Value: "s3cret"}},
	})
	out := fmt.Sprintf("%#v", c)
	if strings.Contains(out, "s3cret") {
		t.Fatalf("%%#v prints the password: %s", out)
	}
	if !strings.HasPrefix(out, "&mqtt.TCPClient{") || !strings.Contains(out, `ClientID:"c"`) {
		t.Fatalf("%%#v = %s, want the type and the configuration", out)
	}
}
