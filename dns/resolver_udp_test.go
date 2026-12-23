// Copyright 2023 The Outline Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dns_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.getoutline.org/sdk/dns"
	"golang.getoutline.org/sdk/transport"
	"golang.org/x/net/dns/dnsmessage"
)

func TestUDPResolverLoopback(t *testing.T) {
	question, err := dns.NewQuestion("resolver.example.", dnsmessage.TypeAAAA)
	require.NoError(t, err)
	answer := [16]byte{0x20, 0x01, 0x0d, 0xb8, 15: 1}

	tests := []struct {
		name      string
		reply     bool
		idOffset  uint16
		timeout   time.Duration
		wantReply bool
	}{
		{name: "Success", reply: true, timeout: 2 * time.Second, wantReply: true},
		{name: "SilentServer", timeout: 600 * time.Millisecond},
		{name: "WrongID", reply: true, idOffset: 1, timeout: 600 * time.Millisecond},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)

			done := make(chan struct{})
			var serverErr error
			t.Cleanup(func() {
				server.Close()
				<-done
			})
			// A backstop keeps a regression in the resolver's deadline handling bounded.
			backstop := time.Now().Add(4 * time.Second)
			go func() {
				defer close(done)
				serverErr = serveUDPQuery(server, backstop, *question, answer, test.reply, test.idOffset)
			}()

			var client *deadlineUDPConn
			dial := transport.FuncPacketDialer(func(ctx context.Context, address string) (net.Conn, error) {
				conn, err := (&transport.UDPDialer{}).DialPacket(ctx, address)
				if err != nil {
					return nil, err
				}
				t.Cleanup(func() { conn.Close() })
				if err := conn.SetDeadline(backstop); err != nil {
					return nil, err
				}
				client = &deadlineUDPConn{Conn: conn, backstop: backstop}
				return client, nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), test.timeout)
			defer cancel()
			resp, err := dns.NewUDPResolver(dial, server.LocalAddr().String()).Query(ctx, *question)
			<-done
			require.NoError(t, serverErr, "server did not complete the expected exchange")
			require.NotNil(t, client, "the resolver did not obtain a UDP socket")

			deadline, _ := ctx.Deadline()
			require.Equal(t, deadline, client.deadline, "socket must use the caller's deadline")
			require.ErrorIs(t, client.Conn.SetDeadline(time.Time{}), net.ErrClosed, "Query must close its socket")

			if !test.wantReply {
				require.Nil(t, resp)
				require.ErrorIs(t, err, dns.ErrReceive)
				require.ErrorIs(t, err, os.ErrDeadlineExceeded)
				if test.idOffset != 0 {
					// A timeout alone also passes if the datagram was lost.
					require.ErrorContains(t, err, "message id does not match")
				}
				return
			}
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.True(t, resp.Response)
			require.Equal(t, dnsmessage.RCodeSuccess, resp.RCode)
			require.Equal(t, []dnsmessage.Question{*question}, resp.Questions)
			require.Len(t, resp.Answers, 1)
			require.Equal(t, question.Name, resp.Answers[0].Header.Name)
			require.Equal(t, &dnsmessage.AAAAResource{AAAA: answer}, resp.Answers[0].Body)
		})
	}
}

type deadlineUDPConn struct {
	net.Conn
	backstop time.Time
	deadline time.Time
}

func (conn *deadlineUDPConn) SetDeadline(deadline time.Time) error {
	// Record the actual request for the assertion, even if it would
	// disable or extend the fixture's independent timeout.
	conn.deadline = deadline
	if deadline.IsZero() || deadline.After(conn.backstop) {
		deadline = conn.backstop
	}
	return conn.Conn.SetDeadline(deadline)
}

func serveUDPQuery(server *net.UDPConn, deadline time.Time, question dnsmessage.Question, answer [16]byte, reply bool, idOffset uint16) error {
	if err := server.SetDeadline(deadline); err != nil {
		return err
	}
	buf := make([]byte, 1500)
	n, peer, err := server.ReadFromUDP(buf)
	if err != nil {
		return err
	}
	var request dnsmessage.Message
	if err := request.Unpack(buf[:n]); err != nil {
		return err
	}
	if request.Response || len(request.Questions) != 1 || request.Questions[0] != question {
		return fmt.Errorf("unexpected DNS query: %+v", request)
	}
	if !reply {
		return nil
	}

	response := dnsmessage.Message{
		Header:    dnsmessage.Header{ID: request.ID + idOffset, Response: true},
		Questions: request.Questions,
		Answers: []dnsmessage.Resource{{
			Header: dnsmessage.ResourceHeader{
				Name:  question.Name,
				Type:  question.Type,
				Class: question.Class,
				TTL:   60,
			},
			Body: &dnsmessage.AAAAResource{AAAA: answer},
		}},
	}
	wire, err := response.Pack()
	if err != nil {
		return err
	}
	_, err = server.WriteToUDP(wire, peer)
	return err
}
