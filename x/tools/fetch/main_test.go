// Copyright 2026 The Outline Authors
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

package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func TestParseQUICVersions(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    []quic.Version
		wantErr bool
	}{
		{name: "v1", value: "1", want: []quic.Version{quic.Version1}},
		{name: "v2", value: "2", want: []quic.Version{quic.Version2}},
		{name: "ordered", value: "2,1", want: []quic.Version{quic.Version2, quic.Version1}},
		{name: "spaces", value: " 2, 1 ", want: []quic.Version{quic.Version2, quic.Version1}},
		{name: "empty", value: "", wantErr: true},
		{name: "version name", value: "v1", wantErr: true},
		{name: "unknown", value: "3", wantErr: true},
		{name: "duplicate", value: "2,2", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseQUICVersions(tt.value)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseQUICVersions(%q) error = %v, wantErr %v", tt.value, err, tt.wantErr)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("parseQUICVersions(%q) = %v, want %v", tt.value, got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("parseQUICVersions(%q) = %v, want %v", tt.value, got, tt.want)
				}
			}
		})
	}
}

// TestFetchHTTP3 runs the real fetch command against a local HTTP/3 server.
// The subprocess isolates main's flags and os.Exit behavior from the test runner.
func TestFetchHTTP3(t *testing.T) {
	const helperEnv = "OUTLINE_FETCH_HTTP3_TEST"
	if os.Getenv(helperEnv) == "1" {
		certPEM, err := os.ReadFile(os.Getenv("OUTLINE_FETCH_HTTP3_CERT"))
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(certPEM) {
			t.Fatal("failed to load the HTTP/3 server certificate")
		}
		t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",x509usefallbackroots=1")
		x509.SetFallbackRoots(roots)
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append(os.Args[:1], os.Args[i+1:]...)
				break
			}
		}
		flag.CommandLine = flag.NewFlagSet("fetch", flag.ExitOnError)
		main()
		os.Exit(0)
	}

	certServer := httptest.NewTLSServer(nil)
	certServer.Close()
	certFile := filepath.Join(t.TempDir(), "server.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: certServer.Certificate().Raw,
	}), 0600); err != nil {
		t.Fatal(err)
	}

	packetConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http3.Server{
		TLSConfig: &tls.Config{Certificates: certServer.TLS.Certificates},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor != 3 || r.Host != "example.com" {
				http.Error(w, fmt.Sprintf("unexpected request: %s %s", r.Proto, r.Host), http.StatusBadRequest)
				return
			}
			io.WriteString(w, "fetched over HTTP/3")
		}),
	}
	t.Cleanup(func() {
		server.Close()
		packetConn.Close()
	})
	go server.Serve(packetConn)

	for _, tt := range []struct {
		name        string
		versions    string
		wantVersion quic.Version
	}{
		{name: "default", wantVersion: quic.Version1},
		{name: "v1", versions: "1", wantVersion: quic.Version1},
		{name: "v2", versions: "2", wantVersion: quic.Version2},
		{name: "ordered", versions: "2,1", wantVersion: quic.Version2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			args := []string{"-test.run=^TestFetchHTTP3$", "--", "-v", "-proto=h3", "-address=" + packetConn.LocalAddr().String()}
			if tt.versions != "" {
				args = append(args, "-quic-versions="+tt.versions)
			}
			args = append(args, "https://example.com/")
			cmd := exec.Command(os.Args[0], args...)
			cmd.Env = append(os.Environ(), helperEnv+"=1", "OUTLINE_FETCH_HTTP3_CERT="+certFile)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			if err := cmd.Run(); err != nil {
				t.Fatalf("fetch failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout.String(), stderr.String())
			}
			t.Logf("fetch stdout:\n%s\nfetch stderr:\n%s", stdout.String(), stderr.String())
			if got := stdout.String(); got != "fetched over HTTP/3\n" {
				t.Fatalf("unexpected response: %q\nstderr:\n%s", got, stderr.String())
			}
			if !strings.Contains(stderr.String(), fmt.Sprintf("codepoint=0x%08x", uint32(tt.wantVersion))) {
				t.Fatalf("missing negotiated QUIC version %s:\n%s", tt.wantVersion, stderr.String())
			}
		})
	}
}
