// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"bufio"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// scriptedSubscribe is one SUBSCRIBE a subackScript received.
type scriptedSubscribe struct {
	conn int // 1 for the first connection
	id   uint16
	sub  protocol.Subscription
	link *mockLink
}

// suback answers the SUBSCRIBE with code.
func (s scriptedSubscribe) suback(t *testing.T, code byte) {
	t.Helper()
	if err := s.link.sendRaw(byte(protocol.Suback)<<4, []byte{byte(s.id >> 8), byte(s.id), 0, code}); err != nil {
		t.Errorf("write SUBACK: %v", err)
	}
}

// subackScript is an MQTT 5.0 broker that accepts every connection and
// hands each SUBSCRIBE to the test, which alone decides about the SUBACK.
type subackScript struct {
	ln   net.Listener
	subs chan scriptedSubscribe
	wg   sync.WaitGroup
}

func newSubackScript(t *testing.T) *subackScript {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &subackScript{ln: ln, subs: make(chan scriptedSubscribe, 16)}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for n := 1; ; n++ {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.wg.Add(1)
			go s.serve(t, n, conn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		s.wg.Wait()
	})
	return s
}

func (s *subackScript) serve(t *testing.T, n int, conn net.Conn) {
	t.Helper()
	defer s.wg.Done()
	defer conn.Close()
	l := newMockLink(conn)
	br := bufio.NewReader(conn)
	for {
		f, err := protocol.ReadFrame(br, 1<<20)
		if err != nil {
			return
		}
		switch f.PacketType() { //nolint:exhaustive // the client under test sends nothing else that needs an answer
		case protocol.Connect:
			if err := l.sendRaw(byte(protocol.Connack)<<4, []byte{0, 0, 0}); err != nil {
				return
			}
		case protocol.Subscribe:
			info, err := decodeMockSubscribe(protocol.V50, f.Body)
			if err != nil {
				t.Errorf("decode SUBSCRIBE: %v", err)
				return
			}
			s.subs <- scriptedSubscribe{conn: n, id: info.packetID, sub: info.subs[0], link: l}
		}
	}
}

func (s *subackScript) next(t *testing.T) scriptedSubscribe {
	t.Helper()
	select {
	case sub := <-s.subs:
		return sub
	case <-time.After(5 * time.Second):
		t.Fatal("no SUBSCRIBE arrived")
		return scriptedSubscribe{}
	}
}

// none asserts that no further SUBSCRIBE is on its way: it registers a
// filter of its own and expects that one to be the next to arrive.
func (s *subackScript) none(t *testing.T, c *TCPClient) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := c.Subscribe(context.Background(), "barrier", QoS0, func(*Message) {})
		done <- err
	}()
	sub := s.next(t)
	if sub.sub.Filter != "barrier" {
		t.Errorf("unexpected SUBSCRIBE %q on connection %d", sub.sub.Filter, sub.conn)
	}
	sub.suback(t, 0)
	if err := assertReceive(t, done, 5*time.Second); err != nil && sub.sub.Filter == "barrier" {
		t.Errorf("barrier Subscribe: %v", err)
	}
}

func reconnect(t *testing.T, c *TCPClient) {
	t.Helper()
	if err := c.Disconnect(context.Background()); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	mustConnect(t, c)
}

// overlap starts two Subscribe calls for "cmd", the first with QoS 1 and
// No Local, the second with QoS 2, and returns once the broker holds both
// SUBSCRIBEs unanswered.
func overlap(t *testing.T, b *subackScript, c *TCPClient) (first, second scriptedSubscribe, errFirst, errSecond chan error) {
	t.Helper()
	errFirst, errSecond = make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := c.Subscribe(context.Background(), "cmd", QoS1, func(*Message) {}, WithNoLocal())
		errFirst <- err
	}()
	first = b.next(t)
	go func() {
		_, err := c.Subscribe(context.Background(), "cmd", QoS2, func(*Message) {})
		errSecond <- err
	}()
	return first, b.next(t), errFirst, errSecond
}

// TestOverlappingSubscribeKeepsTheAcknowledgedOne: of two Subscribe calls
// in flight for one filter the first is granted and the second refused, in
// either order; the first is the subscription the broker holds, and a
// reconnect replays it with its own options.
func TestOverlappingSubscribeKeepsTheAcknowledgedOne(t *testing.T) {
	for _, order := range []string{"granted first", "refused first"} {
		for _, earlier := range []bool{false, true} {
			name := order
			if earlier {
				name += " over an earlier subscription"
			}
			t.Run(name, func(t *testing.T) {
				b := newSubackScript(t)
				c := NewTCPClient(newIntegrationConfig("tcp://"+b.ln.Addr().String(), "overlap"))
				mustConnect(t, c)
				defer func() { _ = c.Disconnect(context.Background()) }()
				if earlier {
					done := make(chan error, 1)
					go func() {
						_, err := c.Subscribe(context.Background(), "cmd", QoS0, func(*Message) {})
						done <- err
					}()
					b.next(t).suback(t, 0)
					if err := assertReceive(t, done, 5*time.Second); err != nil {
						t.Fatal(err)
					}
				}

				first, second, errFirst, errSecond := overlap(t, b, c)
				grant := func() {
					first.suback(t, 1)
					if err := assertReceive(t, errFirst, 5*time.Second); err != nil {
						t.Fatalf("first Subscribe: %v", err)
					}
				}
				refuse := func() {
					second.suback(t, byte(protocol.UnspecifiedError))
					var re *ReasonError
					if err := assertReceive(t, errSecond, 5*time.Second); !errors.As(err, &re) {
						t.Fatalf("second Subscribe: %v, want a *ReasonError", err)
					}
				}
				if order == "granted first" {
					grant()
					refuse()
				} else {
					refuse()
					grant()
				}

				reconnect(t, c)
				got := b.next(t)
				if got.sub.Filter != "cmd" || got.sub.Options.QoS != 1 || !got.sub.Options.NoLocal {
					t.Fatalf("replayed %+v, want cmd with QoS 1 and No Local", got.sub)
				}
				got.suback(t, 1)
				b.none(t, c)
			})
		}
	}
}

// TestOverlappingSubscribesBothRefusedLeaveNothing: when both are refused,
// no registration is left, whichever fails first.
func TestOverlappingSubscribesBothRefusedLeaveNothing(t *testing.T) {
	for _, order := range []string{"older first", "newer first"} {
		t.Run(order, func(t *testing.T) {
			b := newSubackScript(t)
			c := NewTCPClient(newIntegrationConfig("tcp://"+b.ln.Addr().String(), "overlap-refused"))
			mustConnect(t, c)
			defer func() { _ = c.Disconnect(context.Background()) }()
			first, second, errFirst, errSecond := overlap(t, b, c)
			refuse := func(s scriptedSubscribe, ch chan error) {
				s.suback(t, byte(protocol.UnspecifiedError))
				if err := assertReceive(t, ch, 5*time.Second); err == nil {
					t.Fatal("a refused Subscribe returned nil")
				}
			}
			if order == "older first" {
				refuse(first, errFirst)
				refuse(second, errSecond)
			} else {
				refuse(second, errSecond)
				refuse(first, errFirst)
			}
			if s, ok := c.snapshotSubscription("cmd"); ok {
				t.Fatalf("registration left behind: QoS %d, pending %v", s.options.QoS, s.pending)
			}
		})
	}
}
