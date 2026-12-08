// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

// A minimal RFC 6455 WebSocket client on the standard library: the module has no WebSocket
// dependency and the OCUDU remote-control server (uWebSockets, remote_server.cpp:171-206) needs
// only text frames. It supports ws:// (no TLS: the OCUDU server is plain), client masking,
// fragmented messages, ping/pong (the server sends pings, sendPingsAutomatically, with a 120 s idle
// timeout) and the close handshake. No extensions (the server disables compression).

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Opcodes (RFC 6455 5.2).
const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA
)

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// ErrClosed is returned once the server closed the connection.
var ErrClosed = errors.New("ranpm: websocket closed")

// WSConn is a client WebSocket connection. ReadMessage must be called from one goroutine;
// WriteText and Close may be called concurrently with it.
type WSConn struct {
	conn    net.Conn
	br      *bufio.Reader
	wmu     sync.Mutex
	maxSize int
	closed  bool
}

// AcceptKey is the Sec-WebSocket-Accept value for a key (RFC 6455 4.2.2).
func AcceptKey(key string) string {
	h := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(h[:])
}

// DialWS opens a ws:// URL. maxMessage bounds one message (MaxMessageBytes when <= 0).
func DialWS(ctx context.Context, rawURL string, maxMessage int) (*WSConn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "ws" {
		return nil, fmt.Errorf("ranpm: websocket URL %q: only ws:// is supported", rawURL)
	}
	host := u.Host
	if u.Port() == "" {
		host = net.JoinHostPort(u.Hostname(), "80")
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, err
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl) //nolint:errcheck // a failure shows as a handshake error below
	}
	keyBytes := make([]byte, 16)
	if _, err = rand.Read(keyBytes); err != nil {
		conn.Close()
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(keyBytes)
	path := u.RequestURI()
	if path == "" {
		path = "/"
	}
	req := "GET " + path + " HTTP/1.1\r\n" +
		"Host: " + u.Host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err = io.WriteString(conn, req); err != nil {
		conn.Close()
		return nil, err
	}
	br := bufio.NewReaderSize(conn, 64<<10)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("ranpm: websocket handshake: %w", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols ||
		!strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") ||
		resp.Header.Get("Sec-WebSocket-Accept") != AcceptKey(key) {
		conn.Close()
		return nil, fmt.Errorf("ranpm: websocket handshake refused: %s", resp.Status)
	}
	_ = conn.SetDeadline(time.Time{}) //nolint:errcheck // a failure shows as a read error
	if maxMessage <= 0 {
		maxMessage = MaxMessageBytes
	}
	return &WSConn{conn: conn, br: br, maxSize: maxMessage}, nil
}

// writeFrame writes one masked frame (RFC 6455 5.3: a client masks every frame).
func (c *WSConn) writeFrame(op byte, payload []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.closed && op != opClose {
		return ErrClosed
	}
	hdr := make([]byte, 0, 14)
	hdr = append(hdr, 0x80|op)
	n := len(payload)
	switch {
	case n < 126:
		hdr = append(hdr, 0x80|byte(n))
	case n <= 0xFFFF:
		hdr = append(hdr, 0x80|126, byte(n>>8), byte(n))
	default:
		hdr = append(hdr, 0x80|127)
		hdr = binary.BigEndian.AppendUint64(hdr, uint64(n))
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	hdr = append(hdr, mask[:]...)
	buf := make([]byte, len(hdr)+n)
	copy(buf, hdr)
	for i := 0; i < n; i++ {
		buf[len(hdr)+i] = payload[i] ^ mask[i%4]
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second)) //nolint:errcheck // a failure shows as a write error
	_, err := c.conn.Write(buf)
	return err
}

// WriteText sends one text message.
func (c *WSConn) WriteText(s string) error { return c.writeFrame(opText, []byte(s)) }

// readFrame reads one frame header and payload.
func (c *WSConn) readFrame() (fin bool, op byte, payload []byte, err error) {
	var h [2]byte
	if _, err := io.ReadFull(c.br, h[:]); err != nil {
		return false, 0, nil, err
	}
	fin = h[0]&0x80 != 0
	if h[0]&0x70 != 0 {
		return false, 0, nil, errors.New("ranpm: websocket frame with reserved bits (no extension negotiated)")
	}
	op = h[0] & 0x0F
	masked := h[1]&0x80 != 0
	n := uint64(h[1] & 0x7F)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(c.br, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(c.br, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = binary.BigEndian.Uint64(b[:])
	}
	if op >= opClose && (n > 125 || !fin) {
		return false, 0, nil, errors.New("ranpm: websocket control frame too long or fragmented")
	}
	if n > uint64(c.maxSize) {
		return false, 0, nil, fmt.Errorf("ranpm: websocket frame of %d bytes over the %d limit", n, c.maxSize)
	}
	var mask [4]byte
	if masked { // a server must not mask, but tolerate it
		if _, err := io.ReadFull(c.br, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	payload = make([]byte, n)
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return fin, op, payload, nil
}

// ReadMessage returns the next text message, answering pings and the close handshake on the
// way. Binary messages are skipped. It returns ErrClosed after a close frame.
func (c *WSConn) ReadMessage() ([]byte, error) {
	var msg []byte
	inMsg, isText := false, false
	for {
		fin, op, payload, err := c.readFrame()
		if err != nil {
			return nil, err
		}
		switch op {
		case opPing:
			if err := c.writeFrame(opPong, payload); err != nil {
				return nil, err
			}
			continue
		case opPong:
			continue
		case opClose:
			code := []byte{}
			if len(payload) >= 2 {
				code = payload[:2]
			}
			_ = c.writeFrame(opClose, code) //nolint:errcheck // best effort: the connection is closing
			c.markClosed()
			return nil, ErrClosed
		case opText, opBinary:
			if inMsg {
				return nil, errors.New("ranpm: websocket data frame inside a fragmented message")
			}
			inMsg, isText, msg = true, op == opText, payload
		case opContinuation:
			if !inMsg {
				return nil, errors.New("ranpm: websocket continuation without a message")
			}
			if len(msg)+len(payload) > c.maxSize {
				return nil, fmt.Errorf("ranpm: websocket message over the %d limit", c.maxSize)
			}
			msg = append(msg, payload...)
		default:
			return nil, fmt.Errorf("ranpm: websocket opcode %#x", op)
		}
		if fin {
			if isText {
				return msg, nil
			}
			inMsg, msg = false, nil
		}
	}
}

func (c *WSConn) markClosed() {
	c.wmu.Lock()
	c.closed = true
	c.wmu.Unlock()
}

// SetReadDeadline sets the deadline of the next reads.
func (c *WSConn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// Close sends a normal close frame (best effort) and closes the connection.
func (c *WSConn) Close() error {
	_ = c.writeFrame(opClose, []byte{0x03, 0xE8}) //nolint:errcheck // best effort; 1000 normal closure
	c.markClosed()
	return c.conn.Close()
}
