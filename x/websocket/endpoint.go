// Copyright 2025 The Outline Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package websocket provides the Websocket transport.
package websocket

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"golang.getoutline.org/sdk/transport"
)

// NewStreamEndpoint creates a new Websocket Stream Endpoint. Streams are sent over
// Websockets, with each Write becoming a separate message. Half-close is supported:
// CloseRead will not close the Websocket connection, while CloseWrite sends a Websocket
// close but continues reading until a close is received from the server.
func NewStreamEndpoint(urlStr string, se transport.StreamEndpoint, opts ...Option) (func(context.Context) (transport.StreamConn, error), error) {
	return newEndpoint(urlStr, se, false, func(gc *gorillaConn) transport.StreamConn { return gc }, opts...)
}

// NewPacketEndpoint creates a new Websocket Packet Endpoint. Each packet is exchanged as a Websocket message.
func NewPacketEndpoint(urlStr string, se transport.StreamEndpoint, opts ...Option) (func(context.Context) (net.Conn, error), error) {
	return newEndpoint(urlStr, se, true, func(gc *gorillaConn) net.Conn { return gc }, opts...)
}

type options struct {
	tlsConfig *tls.Config
	headers   http.Header
}

// Option for building the Websocket endpoint.
type Option func(c *options)

// WithTLSConfig specifies the TLS configuration to use.
// TODO(fortuna): Use Outline TLS instead.
func WithTLSConfig(tlsConfig *tls.Config) Option {
	return func(c *options) {
		c.tlsConfig = tlsConfig
	}
}

// WithHTTPHeaders specifies the HTTP headers to use.
func WithHTTPHeaders(headers http.Header) Option {
	return func(c *options) {
		c.headers = headers
	}
}

func newEndpoint[ConnType net.Conn](urlStr string, se transport.StreamEndpoint, isPacket bool, wsToConn func(*gorillaConn) ConnType, opts ...Option) (func(context.Context) (ConnType, error), error) {
	_, err := url.Parse(urlStr)
	if err != nil {
		return nil, fmt.Errorf("url is invalid: %w", err)
	}

	resolvedOpts := options{
		// By default, we use this User-Agent.
		headers: http.Header(map[string][]string{"User-Agent": {fmt.Sprintf("Outline (%s; %s; %s)", runtime.GOOS, runtime.GOARCH, runtime.Version())}}),
	}
	for _, opt := range opts {
		opt(&resolvedOpts)
	}

	return func(ctx context.Context) (ConnType, error) {
		var zero ConnType
		gc := &gorillaConn{isPacket: isPacket}
		wsDialer := &websocket.Dialer{
			TLSClientConfig: resolvedOpts.tlsConfig,
			NetDialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				if !strings.HasPrefix(network, "tcp") {
					return nil, fmt.Errorf("websocket dialer does not support network type %v", network)
				}
				conn, err := se.ConnectStream(ctx)
				gc.netConn = conn
				return writeDeadlineConn{conn, gc}, err
			},
		}
		wsConn, _, err := wsDialer.DialContext(ctx, urlStr, resolvedOpts.headers)
		if err != nil {
			return zero, err
		}
		return wsToConn(gc.init(wsConn)), nil
	}, nil
}

func (gConn *gorillaConn) init(wsConn *websocket.Conn) *gorillaConn {
	gConn.wsConn = wsConn
	wsConn.SetCloseHandler(func(code int, text string) error {
		gConn.stateMu.Lock()
		gConn.readErr = io.EOF
		gConn.stateMu.Unlock()
		return nil
	})
	return gConn
}

type gorillaConn struct {
	wsConn   *websocket.Conn
	netConn  net.Conn // bypasses writeDeadlineConn for application deadline updates
	isPacket bool

	// websocket.Conn is not safe for concurrent use
	// https://github.com/OutlineFoundation/outline-apps/issues/2573
	readMu, writeMu sync.Mutex
	pendingReader   io.Reader // guarded by readMu

	// stateMu is never held during reads or writes. It orders deadline changes
	// with half-closes so a caller cannot reopen a closed direction.
	stateMu                     sync.Mutex
	readDeadline, writeDeadline time.Time
	readClosed, writeClosed     bool
	readErr                     error
}

// Gorilla uses zero deadlines for data frames and nonzero ones for control
// frames. Apply the current application deadline at every data-frame boundary.
type writeDeadlineConn struct {
	net.Conn
	c *gorillaConn
}

func (w writeDeadlineConn) SetWriteDeadline(deadline time.Time) error {
	w.c.stateMu.Lock()
	defer w.c.stateMu.Unlock()
	if !w.c.writeClosed && !deadline.IsZero() {
		return w.Conn.SetWriteDeadline(deadline)
	}
	return w.Conn.SetWriteDeadline(w.c.writeDeadline)
}

func (c *gorillaConn) readError() error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.readClosed {
		return net.ErrClosed
	}
	return c.readErr
}

func (c *gorillaConn) getWriteDeadline() (time.Time, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.writeClosed {
		return time.Time{}, net.ErrClosed
	}
	if !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline) {
		return time.Time{}, os.ErrDeadlineExceeded
	}
	return c.writeDeadline, nil
}

var _ transport.StreamConn = (*gorillaConn)(nil)

func (c *gorillaConn) LocalAddr() net.Addr {
	return c.wsConn.LocalAddr()
}

func (c *gorillaConn) RemoteAddr() net.Addr {
	return c.wsConn.RemoteAddr()
}

func (c *gorillaConn) SetDeadline(deadline time.Time) error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	var readErr, writeErr error
	if !c.readClosed {
		c.readDeadline = deadline
		readErr = c.netConn.SetReadDeadline(deadline)
	}
	if !c.writeClosed {
		c.writeDeadline = deadline
		writeErr = c.netConn.SetWriteDeadline(deadline)
	}
	return errors.Join(readErr, writeErr)
}

func (c *gorillaConn) SetReadDeadline(deadline time.Time) error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.readClosed {
		return nil
	}
	c.readDeadline = deadline
	return c.netConn.SetReadDeadline(deadline)
}

func (c *gorillaConn) SetWriteDeadline(deadline time.Time) error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.writeClosed {
		return nil
	}
	c.writeDeadline = deadline
	return c.netConn.SetWriteDeadline(deadline)
}

func (c *gorillaConn) Read(buf []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	if readErr := c.readError(); readErr != nil {
		return 0, readErr
	}
	if c.pendingReader != nil {
		n, err := c.pendingReader.Read(buf)
		if readErr := c.readError(); readErr != nil {
			return n, readErr
		}
		if !errors.Is(err, io.EOF) {
			return n, err
		}
		c.pendingReader = nil
	}

	var msgType int
	var reader io.Reader
	var msg []byte
	var err error
	if c.isPacket {
		msgType, msg, err = c.wsConn.ReadMessage()
	} else {
		msgType, reader, err = c.wsConn.NextReader()
	}
	if readErr := c.readError(); readErr != nil {
		return 0, readErr
	}
	if err != nil {
		var closeError *websocket.CloseError
		if errors.As(err, &closeError) {
			if closeError.Code == websocket.CloseNormalClosure {
				return 0, io.EOF
			}
			return 0, fmt.Errorf("%w %w", net.ErrClosed, closeError)
		}
		return 0, err
	}
	if msgType != websocket.BinaryMessage {
		return 0, errors.New("read message is not binary")
	}
	if c.isPacket {
		if len(msg) > len(buf) {
			return 0, io.ErrShortBuffer
		}
		return copy(buf, msg), nil
	}

	c.pendingReader = reader
	return reader.Read(buf)
}

func (c *gorillaConn) Write(buf []byte) (int, error) {
	// A half-close may be waiting to send its control frame behind a blocked
	// writer. Reject new writes without waiting for that writer's lock.
	if _, writeErr := c.getWriteDeadline(); writeErr != nil {
		return 0, writeErr
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if _, writeErr := c.getWriteDeadline(); writeErr != nil {
		return 0, writeErr
	}
	err := c.wsConn.WriteMessage(websocket.BinaryMessage, buf)
	if err != nil {
		if _, writeErr := c.getWriteDeadline(); writeErr != nil {
			return 0, writeErr
		}
		return 0, err
	}
	return len(buf), nil
}

func (c *gorillaConn) CloseRead() error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if !c.readClosed {
		c.readClosed = true
		c.readDeadline = time.Now()
		c.netConn.SetReadDeadline(c.readDeadline)
	}
	return nil
}

func (c *gorillaConn) CloseWrite() error {
	c.stateMu.Lock()
	if c.writeClosed {
		c.stateMu.Unlock()
		return nil
	}
	c.writeClosed = true
	deadline := time.Now().Add(time.Second)
	c.writeDeadline = deadline
	c.netConn.SetWriteDeadline(deadline)
	c.stateMu.Unlock()

	// Bound both the control frame and any active data write. Deadline setters
	// leave the write direction alone once writeClosed is set.
	message := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
	c.wsConn.WriteControl(websocket.CloseMessage, message, deadline)
	c.stateMu.Lock()
	c.writeDeadline = time.Now()
	c.netConn.SetWriteDeadline(c.writeDeadline)
	c.stateMu.Unlock()
	return nil
}

func (c *gorillaConn) Close() error {
	if c.writeMu.TryLock() {
		deadline := time.Now().Add(50 * time.Millisecond)
		c.stateMu.Lock()
		c.writeClosed, c.writeDeadline = true, deadline
		c.stateMu.Unlock()
		c.wsConn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), deadline)
		c.writeMu.Unlock()
	}
	c.stateMu.Lock()
	c.readClosed, c.writeClosed = true, true
	c.readDeadline = time.Now()
	c.writeDeadline = c.readDeadline
	c.netConn.SetDeadline(c.readDeadline)
	c.stateMu.Unlock()

	// Close the raw transport first so TLS close_notify cannot extend the deadline.
	raw := c.netConn
	for {
		switch wrapper := raw.(type) {
		case interface{ NetConn() net.Conn }:
			raw = wrapper.NetConn()
		case interface{ Unwrap() net.Conn }:
			raw = wrapper.Unwrap()
		default:
			err := raw.Close()
			c.wsConn.Close() // The transport is already closed; discard that error.
			return err
		}
	}
}

type hijackResponseWriter struct {
	http.ResponseWriter
	c *gorillaConn
}

func (w hijackResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	w.c.netConn = conn
	return writeDeadlineConn{conn, w.c}, rw, err
}

// Upgrade upgrades an HTTP connection to a WebSocket connection. It returns a
// [transport.StreamConn] representing the WebSocket connection, or an error if
// the upgrade fails.
func Upgrade(w http.ResponseWriter, r *http.Request, responseHeader http.Header) (transport.StreamConn, error) {
	upgrader := websocket.Upgrader{}
	gc := &gorillaConn{}
	wsConn, err := upgrader.Upgrade(hijackResponseWriter{w, gc}, r, responseHeader)
	if err != nil {
		return nil, err
	}
	return gc.init(wsConn), nil
}
