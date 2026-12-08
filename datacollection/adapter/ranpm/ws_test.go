// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeGNB is a minimal RFC 6455 server standing in for the OCUDU remote-control server.
type fakeGNB struct {
	t        *testing.T
	mu       sync.Mutex
	commands []string
	pongs    int
	messages [][]byte // sent after the subscription, the first one fragmented
}

func (g *fakeGNB) writeFrame(w io.Writer, fin bool, op byte, p []byte) {
	h := []byte{op}
	if fin {
		h[0] |= 0x80
	}
	switch n := len(p); {
	case n < 126:
		h = append(h, byte(n))
	case n <= 0xFFFF:
		h = append(h, 126, byte(n>>8), byte(n))
	default:
		h = append(h, 127)
		h = binary.BigEndian.AppendUint64(h, uint64(n))
	}
	_, _ = w.Write(append(h, p...)) //nolint:errcheck // the test client may have closed; the test checks what it read
}

// readClientFrame reads one frame and checks that the client masked it.
func (g *fakeGNB) readClientFrame(r *bufio.Reader) (byte, []byte, bool) {
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, nil, false
	}
	if h[1]&0x80 == 0 {
		g.t.Error("client frame not masked")
	}
	n := int(h[1] & 0x7F)
	if n == 126 {
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, nil, false
		}
		n = int(binary.BigEndian.Uint16(b[:]))
	}
	var mask [4]byte
	if _, err := io.ReadFull(r, mask[:]); err != nil {
		return 0, nil, false
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(r, p); err != nil {
		return 0, nil, false
	}
	for i := range p {
		p[i] ^= mask[i%4]
	}
	return h[0] & 0x0F, p, true
}

func (g *fakeGNB) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || r.Header.Get("Sec-WebSocket-Version") != "13" {
		http.Error(w, "not a websocket", 400)
		return
	}
	conn, rw, err := w.(http.Hijacker).Hijack()
	if err != nil {
		g.t.Fatal(err)
	}
	defer conn.Close()
	if _, err := rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
		AcceptKey(r.Header.Get("Sec-WebSocket-Key")) + "\r\n\r\n"); err != nil {
		return
	}
	if err := rw.Flush(); err != nil {
		return
	}
	op, p, ok := g.readClientFrame(rw.Reader)
	if !ok || op != opText {
		return
	}
	g.mu.Lock()
	g.commands = append(g.commands, string(p))
	g.mu.Unlock()
	g.writeFrame(conn, true, opText, []byte(`{"cmd":"metrics_subscribe","timestamp":"2026-11-16T10:00:00.000"}`))
	g.writeFrame(conn, true, opPing, []byte("hb"))
	if op, p, ok := g.readClientFrame(rw.Reader); ok && op == opPong && string(p) == "hb" {
		g.mu.Lock()
		g.pongs++
		g.mu.Unlock()
	}
	for i, m := range g.messages {
		if i == 0 && len(m) > 10 {
			g.writeFrame(conn, false, opText, m[:10])
			g.writeFrame(conn, true, opPing, nil) // a control frame between fragments is allowed
			g.writeFrame(conn, true, opContinuation, m[10:])
			g.readClientFrame(rw.Reader) // its pong
			continue
		}
		g.writeFrame(conn, true, opText, m)
	}
	g.writeFrame(conn, true, opClose, []byte{0x03, 0xE8})
	g.readClientFrame(rw.Reader)
}

func TestWSClientAgainstFakeGNB(t *testing.T) {
	sched := fixture(t, "scheduler_tdd.json")
	g := &fakeGNB{t: t, messages: [][]byte{sched, fixture(t, "cucp.json")}}
	srv := httptest.NewServer(g)
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	c, err := DialWS(context.Background(), url, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.WriteText(SubscribeCommand); err != nil {
		t.Fatal(err)
	}
	var got [][]byte
	for {
		m, err := c.ReadMessage()
		if err == ErrClosed {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, m)
	}
	c.Close()
	if len(got) != 3 || string(got[1]) != string(sched) {
		t.Fatalf("messages %d", len(got))
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.commands) != 1 || g.commands[0] != `{"cmd":"metrics_subscribe"}` || g.pongs != 1 {
		t.Errorf("commands %v pongs %d", g.commands, g.pongs)
	}
}

func TestSourceFeedsAggregator(t *testing.T) {
	g := &fakeGNB{t: t, messages: [][]byte{fixture(t, "scheduler_tdd.json")}}
	srv := httptest.NewServer(g)
	defer srv.Close()
	a := newAgg(t, AggregatorOptions{MaxSkew: 100 * 365 * 24 * time.Hour}) // trust the fixture timestamp
	kinds := make(chan Kind, 10)
	s, err := NewSource(SourceOptions{
		URL: "ws" + strings.TrimPrefix(srv.URL, "http"), MinBackoff: time.Hour,
		Observe: func(k Kind, err error) { kinds <- k },
	}, a)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	want := []Kind{KindResponse, KindScheduler}
	for _, w := range want {
		select {
		case k := <-kinds:
			if k != w {
				t.Errorf("kind %s, want %s", k, w)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no message")
		}
	}
	cancel()
	<-done
	a.Flush(t0.Add(time.Hour))
	if r := a.Records(time.Time{}); len(r) != 1 || r[0].Measurements["RRU.PrbUsedDl"] != 26 {
		t.Errorf("%+v", r)
	}
}

func TestDialRejectsBadHandshake(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer srv.Close()
	if _, err := DialWS(context.Background(), "ws"+strings.TrimPrefix(srv.URL, "http"), 0); err == nil {
		t.Error("a 200 answer must fail the handshake")
	}
	if _, err := DialWS(context.Background(), "wss://example.invalid", 0); err == nil {
		t.Error("wss is not supported")
	}
	_ = net.IPv4len
}
