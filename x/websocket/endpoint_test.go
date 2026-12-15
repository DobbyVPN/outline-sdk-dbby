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

package websocket

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.getoutline.org/sdk/transport"
)

func Test_NewStreamEndpoint(t *testing.T) {
	mux := http.NewServeMux()
	toTargetReader, toTargetWriter := io.Pipe()
	fromTargetReader, fromTargetWriter := io.Pipe()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// TODO(fortuna): support h2 and h3 on the server.
		require.Equal(t, "", r.TLS.NegotiatedProtocol)
		require.Equal(t, "HTTP/1.1", r.Proto)
		t.Log("Got stream request", "request", r)
		defer t.Log("Request done")

		clientConn, err := Upgrade(w, r, http.Header{})
		if err != nil {
			t.Log("Failed to accept Websocket connection", "error", err)
			http.Error(w, "Failed to accept Websocket connection", http.StatusBadGateway)
			return
		}
		defer clientConn.Close()

		// Handle client -> target.
		readClientDone := make(chan struct{})
		go func() {
			defer close(readClientDone)
			defer toTargetWriter.Close()
			_, err := io.Copy(toTargetWriter, clientConn)
			require.NoError(t, err)
		}()
		// Handle target -> client
		_, err = io.Copy(clientConn, fromTargetReader)
		require.NoError(t, err)
		<-readClientDone
	})
	mux.Handle("/tcp", http.StripPrefix("/tcp", handler))
	ts := httptest.NewUnstartedServer(mux)
	ts.EnableHTTP2 = true
	ts.StartTLS()
	defer ts.Close()

	// Run server functionality.
	go func() {
		for {
			// Fits "Request\n"
			req := make([]byte, 8)
			n, err := io.ReadFull(toTargetReader, req)
			if err != nil {
				if !errors.Is(err, io.EOF) {
					require.NoError(t, err)
				}
				break
			}
			require.Equal(t, "Request\n", string(req[:n]))

			n, err = fromTargetWriter.Write([]byte("Response\n"))
			require.NoError(t, err)
			require.Equal(t, 9, n)
		}
	}()

	// TODO(fortuna): Support h2. We can force h2 on the client with the code below.
	// client := &http.Client{
	// 	Transport: &http2.Transport{
	// 		TLSClientConfig: ts.Client().Transport.(*http.Transport).TLSClientConfig,
	// 	},
	// }
	client := ts.Client()
	endpoint := &transport.TCPEndpoint{Address: ts.Listener.Addr().String()}
	connect, err := NewStreamEndpoint("wss"+ts.URL[5:]+"/tcp", endpoint, WithTLSConfig(client.Transport.(*http.Transport).TLSClientConfig))
	require.NoError(t, err)
	require.NotNil(t, connect)

	conn, err := connect(context.Background())
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer conn.Close()

	for i := 0; i < 10; i++ {
		n, err := conn.Write([]byte("Req"))
		require.NoError(t, err)
		require.Equal(t, 3, n)
		n, err = conn.Write([]byte("uest\n"))
		require.NoError(t, err)
		require.Equal(t, 5, n)

		resp := make([]byte, 9)
		n, err = conn.Read(resp)
		require.NoError(t, err)
		require.Equal(t, "Response\n", string(resp[:n]))
	}
	require.NoError(t, conn.CloseWrite())
}

func Test_NewPacketEndpoint(t *testing.T) {
	mux := http.NewServeMux()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// TODO(fortuna): support h2 and h3 on the server.
		require.Equal(t, "", r.TLS.NegotiatedProtocol)
		require.Equal(t, "HTTP/1.1", r.Proto)
		clientConn, err := Upgrade(w, r, http.Header{})
		require.NoError(t, err)
		defer clientConn.Close()

		buf := make([]byte, 8)
		n, err := clientConn.Read(buf)
		require.NoError(t, err)
		require.Equal(t, []byte("Request"), buf[:n])

		n, err = clientConn.Write([]byte("Response"))
		require.NoError(t, err)
		require.Equal(t, 8, n)
	})
	mux.Handle("/udp", http.StripPrefix("/udp", handler))
	ts := httptest.NewUnstartedServer(mux)
	ts.EnableHTTP2 = true
	ts.StartTLS()
	defer ts.Close()

	client := ts.Client()
	endpoint := &transport.TCPEndpoint{Address: ts.Listener.Addr().String()}
	connect, err := NewPacketEndpoint("wss"+ts.URL[5:]+"/udp", endpoint, WithTLSConfig(client.Transport.(*http.Transport).TLSClientConfig))
	require.NoError(t, err)
	require.NotNil(t, connect)

	conn, err := connect(context.Background())
	require.NoError(t, err)
	require.NotNil(t, conn)

	n, err := conn.Write([]byte("Request"))
	require.NoError(t, err)
	require.Equal(t, 7, n)

	buf := make([]byte, 9)
	n, err = conn.Read(buf)
	require.NoError(t, err)
	require.Equal(t, []byte("Response"), buf[:n])
}

// Test_ConcurrentWritePacket tests if gorillaConn can concurrently write packets.
func Test_ConcurrentWritePacket(t *testing.T) {
	const numWrites = 100
	recved := make([]bool, numWrites)
	allFalse := make([]bool, numWrites)
	allTrue := slices.Repeat([]bool{true}, numWrites)
	var reqRecved sync.WaitGroup
	reqRecved.Add(numWrites)
	serverDone := make(chan struct{})

	ts, conn := setupAndConnectToTestUDPWebSocketServer(t, func(svrConn transport.StreamConn) {
		defer close(serverDone)
		defer svrConn.Close()
		scan := bufio.NewScanner(svrConn)
		for scan.Scan() {
			nStr, ok := strings.CutPrefix(scan.Text(), "write-")
			require.True(t, ok)
			n, err := strconv.Atoi(nStr)
			require.NoError(t, err)
			if n > numWrites {
				break
			}
			recved[n] = true
			reqRecved.Done()
		}
		require.NoError(t, scan.Err())
	})
	defer ts.Close()

	defer conn.Close()
	// Concurrently writes "write-xxx\n" messages
	require.Equal(t, allFalse, recved)
	for i := range numWrites {
		go func() {
			_, err := fmt.Fprintf(conn, "write-%d\n", i)
			require.NoError(t, err)
		}()
	}
	reqRecved.Wait()
	require.NoError(t, conn.(transport.StreamConn).CloseWrite())
	<-serverDone
	require.Equal(t, allTrue, recved)
}

// Test_ConcurrentCloseWritePacket tests if gorillaConn can concurrently be closed while writing.
func Test_ConcurrentCloseWritePacket(t *testing.T) {
	const numWrites = 100
	var writesDone sync.WaitGroup
	writesDone.Add(numWrites)

	ts, conn := setupAndConnectToTestUDPWebSocketServer(t, func(svrConn transport.StreamConn) {
		writesDone.Wait()
		svrConn.Close()
	})
	defer ts.Close()

	// Concurrently Close while writing
	for range numWrites {
		go func() {
			defer writesDone.Done()
			fmt.Fprintf(conn, "message\n")
		}()
	}
	require.NoError(t, conn.Close())
	writesDone.Wait()
}

// Test_CloseWriteDuringFailingWrite overlaps a Write that fails on the network,
// as when the server is gone, with CloseWrite. Nothing else orders the two, so
// the race detector reports any unsynchronized access to the write state.
func Test_CloseWriteDuringFailingWrite(t *testing.T) {
	conn, netConn := connectStream(t, func(svrConn transport.StreamConn) {
		io.Copy(io.Discard, svrConn)
	})
	netConn.failWrites.Store(true)

	writeDone := make(chan error, 1)
	go func() {
		_, err := conn.Write([]byte("message"))
		writeDone <- err
	}()
	require.NoError(t, conn.CloseWrite())
	require.Error(t, <-writeDone)
}

// Test_CloseReadDuringFailingRead is the same as
// Test_CloseWriteDuringFailingWrite for Read and CloseRead.
func Test_CloseReadDuringFailingRead(t *testing.T) {
	conn, netConn := connectStream(t, func(svrConn transport.StreamConn) {
		io.Copy(io.Discard, svrConn)
	})
	netConn.failReads.Store(true)

	readDone := make(chan error, 1)
	go func() {
		_, err := conn.Read(make([]byte, 10))
		readDone <- err
	}()
	require.NoError(t, conn.CloseRead())
	require.Error(t, <-readDone)
}

// Test_CloseUnblocksBlockedWrite checks that CloseWrite and Close interrupt a
// Write that is blocked because the server does not read.
func Test_CloseUnblocksBlockedWrite(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(transport.StreamConn) error
	}{
		{"CloseWrite", transport.StreamConn.CloseWrite},
		{"Close", transport.StreamConn.Close},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stopServer := make(chan struct{})
			defer close(stopServer)
			conn, _ := connectStream(t, func(transport.StreamConn) {
				<-stopServer
			})

			writeDone := make(chan error, 1)
			go func() {
				// Much more than the socket buffers hold.
				_, err := conn.Write(make([]byte, 64<<20))
				writeDone <- err
			}()
			select {
			case err := <-writeDone:
				t.Fatalf("Write did not block: %v", err)
			case <-time.After(100 * time.Millisecond):
			}

			require.NoError(t, tc.close(conn))
			select {
			case err := <-writeDone:
				require.ErrorIs(t, err, net.ErrClosed)
			case <-time.After(5 * time.Second):
				t.Fatalf("Write is still blocked 5s after %v", tc.name)
			}
		})
	}
}

// Deadlines must reach the network even after Gorilla has started a frame.
// Run with -race to also check concurrent access to Gorilla's write state.
func Test_DeadlinesUnblockNetworkIO(t *testing.T) {
	for _, tc := range []struct {
		name        string
		setDeadline func(net.Conn, time.Time) error
		read, write bool
	}{
		{"SetWriteDeadline", net.Conn.SetWriteDeadline, false, true},
		{"SetReadDeadline", net.Conn.SetReadDeadline, true, false},
		{"SetDeadline", net.Conn.SetDeadline, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, network := connectToIdlePeer(t)
			var pending []<-chan error
			if tc.write {
				pending = append(pending, startBlockedWrite(t, conn, network))
			}
			if tc.read {
				pending = append(pending, startBlockedRead(t, conn, network))
			}

			deadline := time.Now().Add(20 * time.Millisecond)
			for range 100 {
				require.NoError(t, tc.setDeadline(conn, deadline))
			}
			for _, done := range pending {
				err := waitForIO(t, done, time.Second)
				var netErr net.Error
				require.ErrorAs(t, err, &netErr)
				require.True(t, netErr.Timeout(), "I/O failed without a timeout: %v", err)
			}
		})
	}
}

// Exercise the setters across frame boundaries as well as during blocked I/O,
// so -race catches any access to Gorilla's unsynchronized writeDeadline field.
func Test_ConcurrentDeadlinesDuringWrites(t *testing.T) {
	for _, tc := range []struct {
		name        string
		setDeadline func(net.Conn, time.Time) error
	}{
		{"SetWriteDeadline", net.Conn.SetWriteDeadline},
		{"SetDeadline", net.Conn.SetDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, _ := connectStream(t, func(server transport.StreamConn) {
				io.Copy(io.Discard, server)
			})
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			setterDone := make(chan error, 1)
			go func() {
				for {
					select {
					case <-ctx.Done():
						setterDone <- nil
						return
					default:
						if err := tc.setDeadline(conn, time.Now().Add(time.Minute)); err != nil {
							setterDone <- err
							return
						}
					}
				}
			}()
			for range 100 {
				_, err := conn.Write(make([]byte, 8192))
				require.NoError(t, err)
			}
			cancel()
			require.NoError(t, waitForIO(t, setterDone, time.Second))
		})
	}
}

func Test_CloseDeadPeerReturnsPromptly(t *testing.T) {
	conn, network := connectToIdlePeer(t)
	writeDone := startBlockedWrite(t, conn, network)
	readDone := startBlockedRead(t, conn, network)

	closeDone := make(chan error, 1)
	start := time.Now()
	go func() { closeDone <- conn.Close() }()
	require.NoError(t, waitForIO(t, closeDone, 200*time.Millisecond))
	require.Less(t, time.Since(start), 200*time.Millisecond)
	require.ErrorIs(t, waitForIO(t, writeDone, time.Second), net.ErrClosed)
	require.ErrorIs(t, waitForIO(t, readDone, time.Second), net.ErrClosed)
	_, err := conn.Write([]byte("after close"))
	require.ErrorIs(t, err, net.ErrClosed)
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, net.ErrClosed)
}

func Test_CloseWriteRejectsNewWritesWhileControlFrameIsBlocked(t *testing.T) {
	conn, network := connectToIdlePeer(t)
	writeDone := startBlockedWrite(t, conn, network)
	closeDone := make(chan error, 1)
	go func() { closeDone <- conn.CloseWrite() }()

	gc := conn.(*gorillaConn)
	require.Eventually(t, func() bool {
		return errors.Is(gc.getErr(&gc.writeErr), net.ErrClosed)
	}, 200*time.Millisecond, time.Millisecond)
	select {
	case <-closeDone:
		t.Fatal("CloseWrite did not wait for the blocked control frame")
	default:
	}
	newWriteDone := make(chan error, 1)
	go func() {
		_, err := conn.Write([]byte("after half-close"))
		newWriteDone <- err
	}()
	require.ErrorIs(t, waitForIO(t, newWriteDone, 200*time.Millisecond), net.ErrClosed)
	require.NoError(t, waitForIO(t, closeDone, 2*time.Second))
	require.ErrorIs(t, waitForIO(t, writeDone, time.Second), net.ErrClosed)
}

func Test_CloseWriteSendsCloseFrameAndKeepsReading(t *testing.T) {
	serverDone := make(chan error, 1)
	conn, _ := connectStream(t, func(server transport.StreamConn) {
		_, err := server.Read(make([]byte, 1))
		if !errors.Is(err, io.EOF) {
			serverDone <- fmt.Errorf("expected close frame, got %v", err)
			return
		}
		_, err = server.Write([]byte("last response"))
		serverDone <- err
	})
	require.NoError(t, conn.CloseWrite())
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	response := make([]byte, len("last response"))
	_, err := io.ReadFull(conn, response)
	require.NoError(t, err)
	require.Equal(t, "last response", string(response))
	require.NoError(t, waitForIO(t, serverDone, time.Second))
	_, err = conn.Write([]byte("after half-close"))
	require.ErrorIs(t, err, net.ErrClosed)
}

// Test_ConcurrentReadPacket tests if gorillaConn can concurrently receive packets.
func Test_ConcurrentReadPacket(t *testing.T) {
	const numReads = 100
	recved := make([]bool, numReads)
	allFalse := make([]bool, numReads)
	allTrue := slices.Repeat([]bool{true}, numReads)
	var readsDone, testDone sync.WaitGroup
	readsDone.Add(numReads)
	testDone.Add(1)
	defer testDone.Done()

	ts, conn := setupAndConnectToTestUDPWebSocketServer(t, func(svrConn transport.StreamConn) {
		defer svrConn.Close()
		for i := range numReads {
			_, err := fmt.Fprintf(svrConn, "read-%d\n", i)
			require.NoError(t, err)
		}
		testDone.Wait()
	})
	defer ts.Close()

	// Concurrently reads "read-xxx\n" messages
	require.Equal(t, allFalse, recved)
	for range numReads {
		go func() {
			defer readsDone.Done()
			scan := bufio.NewScanner(conn)
			for scan.Scan() {
				nStr, ok := strings.CutPrefix(scan.Text(), "read-")
				require.True(t, ok)
				n, err := strconv.Atoi(nStr)
				require.NoError(t, err)
				recved[n] = true
				break
			}
		}()
	}
	readsDone.Wait()
	require.NoError(t, conn.Close())
	require.Equal(t, allTrue, recved)
}

// Test_ConcurrentCloseReadPacket tests if gorillaConn can concurrently be closed while reading.
func Test_ConcurrentCloseReadPacket(t *testing.T) {
	const numReads = 100
	var readsDone sync.WaitGroup
	readsDone.Add(numReads)

	ts, conn := setupAndConnectToTestUDPWebSocketServer(t, func(svrConn transport.StreamConn) {
		readsDone.Wait()
		svrConn.Close()
	})
	defer ts.Close()

	// Concurrently Close while reading
	for range numReads {
		go func() {
			defer readsDone.Done()
			io.ReadAll(conn)
		}()
	}
	require.NoError(t, conn.Close())
	readsDone.Wait()
}

// --- Test Helpers ---

func setupAndConnectToTestUDPWebSocketServer(t *testing.T, server func(transport.StreamConn)) (ts *httptest.Server, conn net.Conn) {
	mux := http.NewServeMux()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		svrConn, err := Upgrade(w, r, http.Header{})
		require.NoError(t, err)
		server(svrConn)
	})
	mux.Handle("/udp", http.StripPrefix("/udp", handler))
	ts = httptest.NewTLSServer(mux)

	client := ts.Client()
	endpoint := &transport.TCPEndpoint{Address: ts.Listener.Addr().String()}
	connect, err := NewPacketEndpoint("wss"+ts.URL[5:]+"/udp", endpoint, WithTLSConfig(client.Transport.(*http.Transport).TLSClientConfig))
	require.NoError(t, err)
	conn, err = connect(context.Background())
	require.NoError(t, err)

	return
}

var errServerGone = errors.New("server is gone")

// faultyConn is the client's network connection. Once failReads or failWrites
// is set, its reads or writes fail at once, as when the server is gone.
type faultyConn struct {
	transport.StreamConn
	failReads, failWrites     atomic.Bool
	readStarted, writeStarted chan struct{}
}

func (c *faultyConn) Read(b []byte) (int, error) {
	if c.failReads.Load() {
		return 0, errServerGone
	}
	select {
	case c.readStarted <- struct{}{}:
	default:
	}
	return c.StreamConn.Read(b)
}

func (c *faultyConn) Write(b []byte) (int, error) {
	if c.failWrites.Load() {
		return 0, errServerGone
	}
	select {
	case c.writeStarted <- struct{}{}:
	default:
	}
	return c.StreamConn.Write(b)
}

// connectStream connects a stream to a plain WebSocket server that runs server
// on its side of the stream. It returns the stream and its network connection.
func connectStream(t *testing.T, server func(transport.StreamConn)) (transport.StreamConn, *faultyConn) {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		svrConn, err := Upgrade(w, r, http.Header{})
		if err != nil {
			t.Errorf("Upgrade failed: %v", err)
			return
		}
		defer svrConn.Close()
		server(svrConn)
	}))
	t.Cleanup(ts.Close)

	var netConn *faultyConn
	endpoint := transport.FuncStreamEndpoint(func(ctx context.Context) (transport.StreamConn, error) {
		conn, err := (&transport.TCPEndpoint{Address: ts.Listener.Addr().String()}).ConnectStream(ctx)
		if err != nil {
			return nil, err
		}
		netConn = &faultyConn{StreamConn: conn, readStarted: make(chan struct{}, 1), writeStarted: make(chan struct{}, 1)}
		return netConn, nil
	})
	connect, err := NewStreamEndpoint("ws"+strings.TrimPrefix(ts.URL, "http"), endpoint)
	require.NoError(t, err)
	conn, err := connect(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	// Discard the HTTP handshake notifications before tests start stream I/O.
	<-netConn.readStarted
	<-netConn.writeStarted
	return conn, netConn
}

func connectToIdlePeer(t *testing.T) (transport.StreamConn, *faultyConn) {
	t.Helper()
	stopServer := make(chan struct{})
	t.Cleanup(func() { close(stopServer) })
	serverReady := make(chan error, 1)
	conn, network := connectStream(t, func(server transport.StreamConn) {
		serverReady <- server.(*gorillaConn).wsConn.NetConn().(*net.TCPConn).SetReadBuffer(1024)
		<-stopServer
	})
	require.NoError(t, waitForIO(t, serverReady, time.Second))
	require.NoError(t, network.StreamConn.(*net.TCPConn).SetWriteBuffer(1024))
	return conn, network
}

func startBlockedWrite(t *testing.T, conn net.Conn, network *faultyConn) <-chan error {
	t.Helper()
	return startBlockedIO(t, network.writeStarted, func() error {
		// Exceed the socket buffers while the peer is not reading.
		_, err := conn.Write(make([]byte, 1<<20))
		return err
	})
}

func startBlockedRead(t *testing.T, conn net.Conn, network *faultyConn) <-chan error {
	t.Helper()
	return startBlockedIO(t, network.readStarted, func() error {
		_, err := conn.Read(make([]byte, 1))
		return err
	})
}

func startBlockedIO(t *testing.T, started <-chan struct{}, operation func() error) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- operation() }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("I/O did not reach the network")
	}
	select {
	case err := <-done:
		t.Fatalf("I/O did not block: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	return done
}

func waitForIO(t *testing.T, done <-chan error, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		t.Fatalf("I/O is still blocked after %v", timeout)
		return nil
	}
}
