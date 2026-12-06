// Copyright 2026 The DobbyVPN Authors
// SPDX-License-Identifier: Apache-2.0

package contract_test

import (
	"bytes"
	"testing"

	"golang.getoutline.org/sdk/transport/shadowsocks"
)

// Upstream updates must retain authenticated standard and GOST packets.
func TestRetainedCipherContract(t *testing.T) {
	for _, method := range []string{"kuznyechik-mgm", "AEAD_KUZNYECHIK_MGM", "chacha20-ietf-poly1305", "aes-128-gcm", "aes-256-gcm"} {
		t.Run(method, func(t *testing.T) {
			key, err := shadowsocks.NewEncryptionKey(method, "contract test")
			if err != nil {
				t.Fatal(err)
			}
			plain := []byte("retained authenticated packet")
			packet, err := shadowsocks.Pack(make([]byte, 4096), plain, key)
			if err != nil {
				t.Fatal(err)
			}
			valid := append([]byte(nil), packet...)
			opened, err := shadowsocks.Unpack(nil, packet, key)
			if err != nil || !bytes.Equal(opened, plain) {
				t.Fatalf("round trip: %q, %v", opened, err)
			}
			valid[len(valid)-1] ^= 1
			if _, err := shadowsocks.Unpack(nil, valid, key); err == nil {
				t.Fatal("tampered packet accepted")
			}
		})
	}
}
