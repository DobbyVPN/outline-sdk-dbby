// Copyright 2026 The DobbyVPN Authors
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

package shadowsocks

import (
	"bytes"
	"crypto/cipher"
	"encoding/hex"
	"io"
	"net"
	"sync"
	"testing"

	"github.com/shadowsocks/go-shadowsocks2/socks"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-gostcrypto/kuznyechik"
	"github.com/tarantool/go-gostcrypto/mgm"
)

func TestKuznyechikRFC7801Vector(t *testing.T) {
	key, err := hex.DecodeString("8899aabbccddeeff0011223344556677fedcba98765432100123456789abcdef")
	require.NoError(t, err)
	plain, err := hex.DecodeString("1122334455667700ffeeddccbbaa9988")
	require.NoError(t, err)
	want, err := hex.DecodeString("7f679d90bebc24305a468d42b9d4edcd")
	require.NoError(t, err)

	got := make([]byte, kuznyechik.BlockSize)
	kuznyechik.NewCipher(key).Encrypt(got, plain)
	require.Equal(t, want, got)
}

func TestKuznyechikMGM_RFC9058Vector(t *testing.T) {
	key, err := hex.DecodeString("8899aabbccddeeff0011223344556677fedcba98765432100123456789abcdef")
	require.NoError(t, err)
	nonce, err := hex.DecodeString("1122334455667700ffeeddccbbaa9988")
	require.NoError(t, err)
	aad, err := hex.DecodeString("0202020202020202010101010101010104040404040404040303030303030303ea0505050505050505")
	require.NoError(t, err)
	plain, err := hex.DecodeString("1122334455667700ffeeddccbbaa998800112233445566778899aabbcceeff0a112233445566778899aabbcceeff0a002233445566778899aabbcceeff0a0011aabbcc")
	require.NoError(t, err)
	want, err := hex.DecodeString("a9757b8147956e9055b8a33de89f42fc8075d2212bf9fd5bd3f7069aadc16b39497ab15915a6ba85936b5d0ea9f6851cc60c14d4d3f883d0ab94420695c76deb2c7552cf5d656f40c34f5c46e8bb0e29fcdb4c")
	require.NoError(t, err)

	aead, err := mgm.NewMGM(kuznyechik.NewCipher(key), 16)
	require.NoError(t, err)
	require.Equal(t, want, aead.Seal(nil, nonce, plain, aad))
}

func TestKuznyechikMGMNonceMapping(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, 32)
	got, err := newKuznyechikMGM(key)
	require.NoError(t, err)
	ref, err := mgm.NewMGM(kuznyechik.NewCipher(key), 16)
	require.NoError(t, err)
	require.Equal(t, 12, got.NonceSize())

	counter128 := make([]byte, 12)
	counter128[0] = 0x80
	for _, nonce := range [][]byte{
		make([]byte, 12), // UDP's zero nonce.
		counter128,       // Counter value 128 in Outline's little-endian nonce.
	} {
		fullNonce := make([]byte, 16)
		copy(fullNonce[4:], nonce)
		plain := []byte("nonce mapping")
		require.Equal(t, ref.Seal(nil, fullNonce, plain, nil), got.Seal(nil, nonce, plain, nil))
	}
}

func TestKuznyechikMGMEmptyAndOverlappingRecords(t *testing.T) {
	key, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "empty record test")
	require.NoError(t, err)
	aead, err := key.NewAEAD(bytes.Repeat([]byte{1}, key.SaltSize()))
	require.NoError(t, err)

	nonce := make([]byte, aead.NonceSize())
	require.Panics(t, func() { aead.Seal(nil, nonce, nil, nil) })
	_, err = aead.Open(nil, nonce, make([]byte, aead.Overhead()), nil)
	require.Error(t, err)

	// The wrapper must not map nil AAD to {0}: those caller inputs differ.
	sealed := aead.Seal(nil, nonce, nil, []byte{0})
	_, err = aead.Open(nil, nonce, sealed, nil)
	require.Error(t, err)
	opened, err := aead.Open(nil, nonce, sealed, []byte{0})
	require.NoError(t, err)
	require.Empty(t, opened)
	sealed[len(sealed)-1] ^= 1
	_, err = aead.Open(nil, nonce, sealed, []byte{0})
	require.Error(t, err)

	plain := []byte("overlapping in-place record")
	buf := make([]byte, len(plain)+aead.Overhead())
	copy(buf, plain)
	sealed = aead.Seal(buf[:0], nonce, buf[:len(plain)], nil)
	opened, err = aead.Open(sealed[:0], nonce, sealed, nil)
	require.NoError(t, err)
	require.Equal(t, plain, opened)
}

func TestKuznyechikMGMPacketRoundTripAndRejection(t *testing.T) {
	key, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "packet test")
	require.NoError(t, err)
	plain := []byte("Outline packet payload")
	packet := make([]byte, key.SaltSize()+len(plain)+key.TagSize())
	packet, err = PackSalt(packet, plain, key, &fixedSaltGenerator{Salt: bytes.Repeat([]byte{0x5a}, key.SaltSize())})
	require.NoError(t, err)
	validPacket := append([]byte(nil), packet...)
	opened, err := Unpack(nil, packet, key)
	require.NoError(t, err)
	require.Equal(t, plain, opened)

	tampered := append([]byte(nil), validPacket...)
	tampered[len(tampered)-1] ^= 1
	_, err = Unpack(nil, tampered, key)
	require.Error(t, err)

	wrongKey, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "wrong key")
	require.NoError(t, err)
	wrongKeyPacket := append([]byte(nil), validPacket...)
	_, err = Unpack(nil, wrongKeyPacket, wrongKey)
	require.Error(t, err)

	emptyPacket := make([]byte, key.SaltSize()+key.TagSize())
	_, err = PackSalt(emptyPacket, nil, key, &fixedSaltGenerator{Salt: bytes.Repeat([]byte{0x5a}, key.SaltSize())})
	require.ErrorIs(t, err, ErrEmptyKuznyechikMGMPacket)
}

func TestKuznyechikMGMEmptyApplicationUDPHasAddressFrame(t *testing.T) {
	key, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "empty UDP test")
	require.NoError(t, err)
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	pc := &packetConn{
		Conn:          client,
		key:           key,
		saltGenerator: &fixedSaltGenerator{Salt: bytes.Repeat([]byte{0x5a}, key.SaltSize())},
	}
	target := &net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 53}
	encodedAddr := socks.ParseAddr(target.String())
	require.NotEmpty(t, encodedAddr)
	packetLen := key.SaltSize() + len(encodedAddr) + key.TagSize()
	type writeResult struct {
		n   int
		err error
	}
	done := make(chan writeResult, 1)
	go func() {
		n, err := pc.WriteTo(nil, target)
		done <- writeResult{n: n, err: err}
	}()

	packet := make([]byte, packetLen)
	_, err = io.ReadFull(server, packet)
	require.NoError(t, err)
	result := <-done
	require.NoError(t, result.err)
	require.Zero(t, result.n)

	framed, err := Unpack(nil, packet, key)
	require.NoError(t, err)
	addr := socks.SplitAddr(framed)
	require.NotNil(t, addr)
	require.Equal(t, target.String(), addr.String())
	require.Empty(t, framed[len(addr):])
}

func TestKuznyechikMGMEmptyTCPWritesAreNoop(t *testing.T) {
	key, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "empty TCP test")
	require.NoError(t, err)
	var wire bytes.Buffer
	w := NewWriter(&wire, key)

	n, err := w.Write(nil)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Zero(t, wire.Len())
	n, err = w.LazyWrite(nil)
	require.NoError(t, err)
	require.Zero(t, n)
	require.NoError(t, w.Flush())
	require.Zero(t, wire.Len())
}

func TestKuznyechikMGMRejectsAuthenticatedEmptyStreamPayload(t *testing.T) {
	key, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "empty stream test")
	require.NoError(t, err)
	salt := bytes.Repeat([]byte{0x33}, key.SaltSize())
	aead, err := key.NewAEAD(salt)
	require.NoError(t, err)

	var wire bytes.Buffer
	wire.Write(salt)
	nonce := make([]byte, aead.NonceSize())
	wire.Write(aead.Seal(nil, nonce, []byte{0, 0}, nil))
	increment(nonce)
	// This record is authenticated with caller AAD {0}; the stream reader uses nil AAD.
	wire.Write(aead.Seal(nil, nonce, nil, []byte{0}))

	_, err = NewReader(&wire, key).Read(make([]byte, 1))
	require.Error(t, err)
}

func TestKuznyechikMGMStreamCrossesCounter128(t *testing.T) {
	key, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "stream test")
	require.NoError(t, err)
	plain := bytes.Repeat([]byte("kuznyechik"), (128*payloadSizeMask+len("kuznyechik")-1)/len("kuznyechik"))
	plain = plain[:128*payloadSizeMask]

	var wire bytes.Buffer
	w := NewWriter(&wire, key)
	n, err := w.Write(plain)
	require.NoError(t, err)
	require.Equal(t, len(plain), n)
	require.NoError(t, w.Flush())
	// 128 payload chunks use 256 AEAD records (length and payload each),
	// carrying the little-endian nonce from 0x00ff into byte 1.
	require.Equal(t, byte(0), w.counter[0])
	require.Equal(t, byte(1), w.counter[1])

	got, err := io.ReadAll(NewReader(bytes.NewReader(wire.Bytes()), key))
	require.NoError(t, err)
	require.Equal(t, plain, got)
}

func TestKuznyechikMGMAEADConcurrentUse(t *testing.T) {
	key, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "concurrent use")
	require.NoError(t, err)
	aead, err := key.NewAEAD(make([]byte, key.SaltSize()))
	require.NoError(t, err)

	const workers = 8
	const recordsPerWorker = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers*recordsPerWorker)
	for worker := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for record := range recordsPerWorker {
				nonce := make([]byte, aead.NonceSize())
				nonce[0] = byte(worker*recordsPerWorker + record)
				sealed := aead.Seal(nil, nonce, []byte("concurrent"), nil)
				opened, err := aead.Open(nil, nonce, sealed, nil)
				if err != nil {
					errCh <- err
				} else if !bytes.Equal(opened, []byte("concurrent")) {
					errCh <- io.ErrUnexpectedEOF
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
}

func TestKuznyechikMGMAEADInvalidInputs(t *testing.T) {
	aead, err := newKuznyechikMGM(make([]byte, 32))
	require.NoError(t, err)
	var _ cipher.AEAD = aead
	_, err = newKuznyechikMGM(make([]byte, 31))
	require.Error(t, err)

	require.Panics(t, func() { aead.Seal(nil, make([]byte, 11), nil, nil) })
	_, err = aead.Open(nil, make([]byte, 12), make([]byte, 15), nil)
	require.Error(t, err)

	exhausted := bytes.Repeat([]byte{0xff}, aead.NonceSize())
	require.Panics(t, func() { aead.Seal(nil, exhausted, []byte("last record"), nil) })
	_, err = aead.Open(nil, exhausted, make([]byte, aead.Overhead()), nil)
	require.ErrorIs(t, err, errKuznyechikMGMNonceExhausted)
}

func BenchmarkPackKuznyechikMGMSmallPacket(b *testing.B) {
	key, err := NewEncryptionKey(AEAD_KUZNYECHIK_MGM, "small packet benchmark")
	require.NoError(b, err)
	plaintext := make([]byte, 128)
	dst := make([]byte, key.SaltSize()+len(plaintext)+key.TagSize())
	b.SetBytes(int64(len(plaintext)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Pack(dst, plaintext, key); err != nil {
			b.Fatal(err)
		}
	}
}
