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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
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
	return newEndpoint(urlStr, se, func(gc *gorillaConn) transport.StreamConn { return gc }, opts...)
}

// NewPacketEndpoint creates a new Websocket Packet Endpoint. Each packet is exchanged as a Websocket message.
func NewPacketEndpoint(urlStr string, se transport.StreamEndpoint, opts ...Option) (func(context.Context) (net.Conn, error), error) {
	return newEndpoint(urlStr, se, func(gc *gorillaConn) net.Conn { return gc }, opts...)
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

func newEndpoint[ConnType net.Conn](urlStr string, se transport.StreamEndpoint, wsToConn func(*gorillaConn) ConnType, opts ...Option) (func(context.Context) (ConnType, error), error) {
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

	wsDialer := &websocket.Dialer{
		TLSClientConfig: resolvedOpts.tlsConfig,
		NetDialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			if !strings.HasPrefix(network, "tcp") {
				return nil, fmt.Errorf("websocket dialer does not support network type %v", network)
			}
			return se.ConnectStream(ctx)
		},
	}
	return func(ctx context.Context) (ConnType, error) {
		var zero ConnType
		wsConn, _, err := wsDialer.DialContext(ctx, urlStr, resolvedOpts.headers)
		if err != nil {
			return zero, err
		}
		return wsToConn(newGorillaConn(wsConn)), nil
	}, nil
}

func newGorillaConn(wsConn *websocket.Conn) *gorillaConn {
	gConn := &gorillaConn{wsConn: wsConn}
	wsConn.SetCloseHandler(func(code int, text string) error {
		gConn.setErr(&gConn.readErr, io.EOF)
		return nil
	})
	return gConn
}

type gorillaConn struct {
	wsConn *websocket.Conn

	// websocket.Conn is not safe for concurrent use
	// https://github.com/OutlineFoundation/outline-apps/issues/2573
	readMu, writeMu sync.Mutex

	// errMu guards writeErr and readErr. Unlike writeMu and readMu, it is never
	// held during I/O, so CloseWrite and CloseRead can set them while a Write or
	// Read is blocked.
	errMu         sync.Mutex
	writeErr      error
	readErr       error
	pendingReader io.Reader
}

func (c *gorillaConn) getErr(errp *error) error {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	return *errp
}

func (c *gorillaConn) setErr(errp *error, err error) {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	*errp = err
}

var _ transport.StreamConn = (*gorillaConn)(nil)

func (c *gorillaConn) LocalAddr() net.Addr {
	return c.wsConn.LocalAddr()
}

func (c *gorillaConn) RemoteAddr() net.Addr {
	return c.wsConn.RemoteAddr()
}

func (c *gorillaConn) SetDeadline(deadline time.Time) error {
	return c.wsConn.NetConn().SetDeadline(deadline)
}

func (c *gorillaConn) SetReadDeadline(deadline time.Time) error {
	return c.wsConn.NetConn().SetReadDeadline(deadline)
}

func (c *gorillaConn) SetWriteDeadline(deadline time.Time) error {
	// Gorilla's setter only affects the next frame and races with WriteMessage.
	// A network deadline is safe to set concurrently and interrupts blocked I/O.
	return c.wsConn.NetConn().SetWriteDeadline(deadline)
}

func (c *gorillaConn) Read(buf []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	if readErr := c.getErr(&c.readErr); readErr != nil {
		return 0, readErr
	}
	if c.pendingReader != nil {
		n, err := c.pendingReader.Read(buf)
		if readErr := c.getErr(&c.readErr); readErr != nil {
			return n, readErr
		}
		if !errors.Is(err, io.EOF) {
			return n, err
		}
		c.pendingReader = nil
	}

	msgType, reader, err := c.wsConn.NextReader()
	if readErr := c.getErr(&c.readErr); readErr != nil {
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

	c.pendingReader = reader
	return reader.Read(buf)
}

func (c *gorillaConn) Write(buf []byte) (int, error) {
	// A half-close may be waiting to send its control frame behind a blocked
	// writer. Reject new writes without waiting for that writer's lock.
	if writeErr := c.getErr(&c.writeErr); writeErr != nil {
		return 0, writeErr
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if writeErr := c.getErr(&c.writeErr); writeErr != nil {
		return 0, writeErr
	}
	err := c.wsConn.WriteMessage(websocket.BinaryMessage, buf)
	if err != nil {
		if writeErr := c.getErr(&c.writeErr); writeErr != nil {
			return 0, writeErr
		}
		return 0, err
	}
	return len(buf), nil
}

func (c *gorillaConn) CloseRead() error {
	c.setErr(&c.readErr, net.ErrClosed)
	// Like in CloseWrite, use the network connection's deadline, which is safe
	// to set while a Read is blocked.
	c.wsConn.NetConn().SetReadDeadline(time.Now())
	return nil
}

func (c *gorillaConn) CloseWrite() error {
	c.setErr(&c.writeErr, net.ErrClosed)
	// Send close message.
	message := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
	c.wsConn.WriteControl(websocket.CloseMessage, message, time.Now().Add(time.Second))
	// Set the deadline on the network connection, not on the websocket.Conn:
	// websocket.Conn.SetWriteDeadline only stores the deadline for the next frame
	// and must not be called concurrently with a Write. net.Conn deadlines are
	// safe for concurrent use and also interrupt a Write that is blocked now.
	c.wsConn.NetConn().SetWriteDeadline(time.Now())
	return nil
}

func (c *gorillaConn) Close() error {
	c.setErr(&c.readErr, net.ErrClosed)
	c.setErr(&c.writeErr, net.ErrClosed)
	// Full close must not wait for a control frame on an unresponsive peer.
	c.wsConn.NetConn().SetDeadline(time.Now())
	return c.wsConn.Close()
}

// Upgrade upgrades an HTTP connection to a WebSocket connection. It returns a
// [transport.StreamConn] representing the WebSocket connection, or an error if
// the upgrade fails.
func Upgrade(w http.ResponseWriter, r *http.Request, responseHeader http.Header) (transport.StreamConn, error) {
	upgrader := websocket.Upgrader{}
	wsConn, err := upgrader.Upgrade(w, r, responseHeader)
	if err != nil {
		return nil, err
	}
	return newGorillaConn(wsConn), nil
}
