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
	"crypto/tls"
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

	"github.com/gorilla/websocket"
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

func Test_PacketReadPreservesMessages(t *testing.T) {
	packet := []byte(strings.Repeat("packet", 2000))
	ts, conn := setupAndConnectToTestUDPWebSocketServer(t, func(server transport.StreamConn) {
		defer server.Close()
		for range 2 {
			_, err := server.Write(packet)
			require.NoError(t, err)
		}
		_, err := server.Write([]byte("next"))
		require.NoError(t, err)
	})
	defer ts.Close()
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	buf := make([]byte, len(packet))
	n, err := conn.Read(buf)
	require.NoError(t, err)
	require.Equal(t, packet, buf[:n])
	n, err = conn.Read(buf[:4096])
	require.ErrorIs(t, err, io.ErrShortBuffer)
	require.Zero(t, n)
	n, err = conn.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "next", string(buf[:n]))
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

func Test_ExpiredWriteDeadline(t *testing.T) {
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
			_, err := conn.Write([]byte("before deadline"))
			require.NoError(t, err)
			require.NoError(t, tc.setDeadline(conn, time.Now().Add(-time.Second)))

			start := time.Now()
			n, err := conn.Write([]byte("after deadline"))
			require.Zero(t, n)
			requireTimeout(t, err)
			require.Less(t, time.Since(start), 200*time.Millisecond)

			// An expired deadline must not permanently poison Gorilla's writer.
			require.NoError(t, tc.setDeadline(conn, time.Time{}))
			n, err = conn.Write([]byte("after reset"))
			require.NoError(t, err)
			require.Equal(t, len("after reset"), n)
		})
	}
}

func Test_PreconfiguredWriteDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		setDeadline func(net.Conn, time.Time) error
	}{
		{"SetWriteDeadline", net.Conn.SetWriteDeadline},
		{"SetDeadline", net.Conn.SetDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, network := connectToIdlePeer(t)
			start := time.Now()
			require.NoError(t, tc.setDeadline(conn, start.Add(150*time.Millisecond)))
			done := startBlockedWrite(t, conn, network)
			requireTimeout(t, waitForIO(t, done, time.Second))
			require.GreaterOrEqual(t, time.Since(start), 150*time.Millisecond)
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

func Test_WriteDeadlineUpdatesBetweenFrames(t *testing.T) {
	for _, setter := range []struct {
		name string
		set  func(net.Conn, time.Time) error
	}{
		{"SetWriteDeadline", net.Conn.SetWriteDeadline},
		{"SetDeadline", net.Conn.SetDeadline},
	} {
		for _, update := range []string{"expire", "extend", "clear"} {
			t.Run(setter.name+"/"+update, func(t *testing.T) {
				conn, network := connectStream(t, func(server transport.StreamConn) {
					io.Copy(io.Discard, server)
				})
				initial := time.Now().Add(100 * time.Millisecond)
				require.NoError(t, setter.set(conn, initial))
				frameWritten, writeDone := make(chan error, 1), make(chan error, 1)
				gate := make(chan struct{})
				release := sync.OnceFunc(func() { close(gate) })
				t.Cleanup(release)
				network.afterWrite = sync.OnceFunc(func() { frameWritten <- nil; <-gate })
				go func() {
					_, err := conn.Write(make([]byte, 16<<10))
					writeDone <- err
				}()
				require.NoError(t, waitForIO(t, frameWritten, time.Second))
				var deadline time.Time
				switch update {
				case "expire":
					deadline = time.Now().Add(-time.Second)
				case "extend":
					deadline = time.Now().Add(time.Second)
				}
				require.NoError(t, setter.set(conn, deadline))
				if update != "expire" {
					time.Sleep(time.Until(initial) + time.Millisecond)
				}
				release()
				err := waitForIO(t, writeDone, time.Second)
				if update == "expire" {
					requireTimeout(t, err)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func Test_PongAndNormalCloseWithExpiredWriteDeadline(t *testing.T) {
	for _, useTLS := range []bool{false, true} {
		for _, upgraded := range []bool{false, true} {
			t.Run(fmt.Sprintf("TLS=%v/Upgrade=%v", useTLS, upgraded), func(t *testing.T) {
				serverConn := make(chan transport.StreamConn, 1)
				stopServer := make(chan struct{})
				t.Cleanup(func() { close(stopServer) })
				client, _ := connectWebSocketStream(t, func(server transport.StreamConn) {
					serverConn <- server
					<-stopServer
				}, useTLS)
				var conn, peer = client, <-serverConn
				if upgraded {
					conn, peer = peer, conn
				}
				require.NoError(t, conn.SetWriteDeadline(time.Now().Add(-time.Second)))
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
				pong, peerDone := make(chan error, 1), make(chan error, 1)
				peer.(*gorillaConn).wsConn.SetPongHandler(func(data string) error {
					require.Equal(t, "ping", data)
					pong <- nil
					return nil
				})
				go func() {
					ws := peer.(*gorillaConn).wsConn
					if err := ws.WriteControl(websocket.PingMessage, []byte("ping"), time.Now().Add(time.Second)); err != nil {
						peerDone <- err
						return
					}
					if _, err := peer.Write([]byte("response")); err != nil {
						peerDone <- err
						return
					}
					_, err := peer.Read(make([]byte, 1))
					peerDone <- err
				}()
				buf := make([]byte, 8)
				n, err := conn.Read(buf)
				require.NoError(t, err)
				require.Equal(t, "response", string(buf[:n]))
				require.NoError(t, waitForIO(t, pong, time.Second))
				require.NoError(t, conn.Close())
				require.ErrorIs(t, waitForIO(t, peerDone, time.Second), io.EOF)
			})
		}
	}
}

func Test_CloseDeadPeerReturnsPromptly(t *testing.T) {
	conn, network := connectToIdlePeer(t)
	writeDone := startBlockedWrite(t, conn, network)
	readDone := startBlockedRead(t, conn, network)

	closeDone := make(chan error, 1)
	start := time.Now()
	go func() { closeDone <- conn.Close() }()
	require.NoError(t, waitForIO(t, closeDone, 150*time.Millisecond))
	require.Less(t, time.Since(start), 150*time.Millisecond)
	require.ErrorIs(t, waitForIO(t, writeDone, time.Second), net.ErrClosed)
	require.ErrorIs(t, waitForIO(t, readDone, time.Second), net.ErrClosed)
	_, err := conn.Write([]byte("after close"))
	require.ErrorIs(t, err, net.ErrClosed)
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, net.ErrClosed)
}

func Test_CloseDeadPeerWithoutWriterReturnsPromptly(t *testing.T) {
	for _, useTLS := range []bool{false, true} {
		t.Run(fmt.Sprintf("TLS=%v", useTLS), func(t *testing.T) {
			conn, network := connectToIdleWebSocketPeer(t, useTLS)
			// Fill TCP without poisoning Gorilla or TLS. Close must bound its
			// control frame and avoid blocking on TLS close_notify.
			fillSocket(t, network.StreamConn)
			closeDone := make(chan error, 1)
			start := time.Now()
			go func() { closeDone <- conn.Close() }()
			require.NoError(t, waitForIO(t, closeDone, 150*time.Millisecond))
			require.Less(t, time.Since(start), 150*time.Millisecond)
			_, err := network.StreamConn.Write([]byte("after close"))
			require.ErrorIs(t, err, net.ErrClosed)
		})
	}
}

func Test_DeadlineResetDuringCloseWrite(t *testing.T) {
	for _, tc := range []struct {
		name        string
		setDeadline func(net.Conn, time.Time) error
	}{
		{"SetWriteDeadline", net.Conn.SetWriteDeadline},
		{"SetDeadline", net.Conn.SetDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, network := connectToIdlePeer(t)
			fillSocket(t, network.StreamConn)
			// Pause after Gorilla has installed the control-frame deadline,
			// before the frame reaches the full socket.
			gate := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			t.Cleanup(release)
			network.writeGate = gate
			closeDone := make(chan error, 1)
			start := time.Now()
			go func() { closeDone <- conn.CloseWrite() }()
			select {
			case <-network.writeStarted:
			case <-time.After(time.Second):
				t.Fatal("CloseWrite did not attempt its control frame")
			}
			require.NoError(t, tc.setDeadline(conn, time.Time{}))
			ctx, cancel := context.WithCancel(context.Background())
			setterDone := make(chan error, 1)
			go func() {
				ticker := time.NewTicker(time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						setterDone <- nil
						return
					case <-ticker.C:
						if err := tc.setDeadline(conn, time.Time{}); err != nil {
							setterDone <- err
							return
						}
					}
				}
			}()
			t.Cleanup(func() {
				cancel()
				require.NoError(t, waitForIO(t, setterDone, time.Second))
			})
			release()
			require.NoError(t, waitForIO(t, closeDone, 1500*time.Millisecond))
			require.GreaterOrEqual(t, time.Since(start), 750*time.Millisecond,
				"CloseWrite did not encounter the full socket")
		})
	}
}

func Test_DeadlineResetAfterCloseRead(t *testing.T) {
	for _, tc := range []struct {
		name        string
		setDeadline func(net.Conn, time.Time) error
	}{
		{"SetReadDeadline", net.Conn.SetReadDeadline},
		{"SetDeadline", net.Conn.SetDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, network := connectToIdlePeer(t)
			// Hold a reader that has passed the wrapper's closed-state check.
			gate := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			t.Cleanup(release)
			network.readGate = gate
			readDone := startBlockedRead(t, conn, network)
			require.NoError(t, conn.CloseRead())
			require.NoError(t, tc.setDeadline(conn, time.Time{}))
			release()
			require.ErrorIs(t, waitForIO(t, readDone, 200*time.Millisecond), net.ErrClosed)
		})
	}
}

func Test_CloseWriteRejectsNewWritesWhileControlFrameIsBlocked(t *testing.T) {
	conn, network := connectToIdlePeer(t)
	fillSocket(t, network.StreamConn)
	writeDone := startBlockedWrite(t, conn, network)
	closeDone := make(chan error, 1)
	go func() { closeDone <- conn.CloseWrite() }()

	gc := conn.(*gorillaConn)
	require.Eventually(t, func() bool {
		_, err := gc.getWriteDeadline()
		return errors.Is(err, net.ErrClosed)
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
	readGate, writeGate       <-chan struct{}
	afterWrite                func()
}

func (c *faultyConn) Read(b []byte) (int, error) {
	if c.failReads.Load() {
		return 0, errServerGone
	}
	select {
	case c.readStarted <- struct{}{}:
	default:
	}
	if c.readGate != nil {
		<-c.readGate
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
	if c.writeGate != nil {
		<-c.writeGate
	}
	n, err := c.StreamConn.Write(b)
	if c.afterWrite != nil {
		c.afterWrite()
	}
	return n, err
}

// connectStream connects a stream to a plain WebSocket server that runs server
// on its side of the stream. It returns the stream and its network connection.
func connectStream(t *testing.T, server func(transport.StreamConn)) (transport.StreamConn, *faultyConn) {
	t.Helper()
	return connectWebSocketStream(t, server, false)
}

func connectWebSocketStream(t *testing.T, server func(transport.StreamConn), useTLS bool) (transport.StreamConn, *faultyConn) {
	t.Helper()
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		svrConn, err := Upgrade(w, r, http.Header{})
		if err != nil {
			t.Errorf("Upgrade failed: %v", err)
			return
		}
		defer svrConn.Close()
		server(svrConn)
	}))
	if useTLS {
		ts.StartTLS()
	} else {
		ts.Start()
	}
	t.Cleanup(ts.Close)

	var netConn *faultyConn
	endpoint := transport.FuncStreamEndpoint(func(ctx context.Context) (transport.StreamConn, error) {
		conn, err := (&transport.TCPEndpoint{Address: ts.Listener.Addr().String()}).ConnectStream(ctx)
		if err != nil {
			return nil, err
		}
		netConn = &faultyConn{StreamConn: conn, readStarted: make(chan struct{}, 1), writeStarted: make(chan struct{}, 1)}
		return transport.WrapConn(netConn, netConn, netConn), nil
	})
	var opts []Option
	if useTLS {
		opts = append(opts, WithTLSConfig(ts.Client().Transport.(*http.Transport).TLSClientConfig))
	}
	connect, err := NewStreamEndpoint("ws"+strings.TrimPrefix(ts.URL, "http"), endpoint, opts...)
	require.NoError(t, err)
	conn, err := connect(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	// Also release a failed Close test independently of TLS shutdown.
	t.Cleanup(func() { netConn.Close() })
	// Discard the HTTP handshake notifications before tests start stream I/O.
	<-netConn.readStarted
	<-netConn.writeStarted
	return conn, netConn
}

func connectToIdlePeer(t *testing.T) (transport.StreamConn, *faultyConn) {
	t.Helper()
	return connectToIdleWebSocketPeer(t, false)
}

func connectToIdleWebSocketPeer(t *testing.T, useTLS bool) (transport.StreamConn, *faultyConn) {
	t.Helper()
	stopServer := make(chan struct{})
	t.Cleanup(func() { close(stopServer) })
	serverReady := make(chan error, 1)
	conn, network := connectWebSocketStream(t, func(server transport.StreamConn) {
		raw := server.(*gorillaConn).netConn
		if tlsConn, ok := raw.(*tls.Conn); ok {
			raw = tlsConn.NetConn()
		}
		serverReady <- raw.(*net.TCPConn).SetReadBuffer(1024)
		<-stopServer
	}, useTLS)
	require.NoError(t, waitForIO(t, serverReady, time.Second))
	require.NoError(t, network.StreamConn.(*net.TCPConn).SetWriteBuffer(1024))
	return conn, network
}

func requireTimeout(t *testing.T, err error) {
	t.Helper()
	var netErr net.Error
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout(), "I/O failed without a timeout: %v", err)
}

func fillSocket(t *testing.T, conn net.Conn) {
	t.Helper()
	buf := make([]byte, 1<<20)
	for range 64 {
		require.NoError(t, conn.SetWriteDeadline(time.Now().Add(150*time.Millisecond)))
		_, err := conn.Write(buf)
		if err != nil {
			requireTimeout(t, err)
			// Drain any remaining delayed-ACK headroom until a 1-byte write also times out.
			for range 64 {
				require.NoError(t, conn.SetWriteDeadline(time.Now().Add(100*time.Millisecond)))
				n, err := conn.Write([]byte{0})
				if err != nil {
					requireTimeout(t, err)
					require.Zero(t, n)
					require.NoError(t, conn.SetWriteDeadline(time.Time{}))
					return
				}
			}
		}
	}
	t.Fatal("socket buffer did not saturate")
}

func startBlockedWrite(t *testing.T, conn net.Conn, network *faultyConn) <-chan error {
	t.Helper()
	return startBlockedIO(t, network.writeStarted, func() error {
		buf := make([]byte, 1<<20)
		for {
			if _, err := conn.Write(buf); err != nil {
				return err
			}
		}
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
