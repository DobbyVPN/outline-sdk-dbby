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
	"crypto/cipher"
	"errors"
	"fmt"
	"sync"

	"github.com/tarantool/go-gostcrypto/kuznyechik"
	"github.com/tarantool/go-gostcrypto/mgm"
)

var errKuznyechikMGMNonceExhausted = errors.New("kuznyechik-mgm: nonce exhausted")

// kuznyechikMGMAEAD adapts MGM's 16-byte nonce to Outline's 12-byte counter.
// Four zero bytes ensure the MGM nonce's reserved high bit is clear while
// preserving all bits of the Shadowsocks nonce.
//
// Kuznyechik and MGM are provided by github.com/tarantool/go-gostcrypto
// (BSD-2-Clause). The upstream Kuznyechik implementation is table-driven;
// this adapter makes no constant-time claim.
type kuznyechikMGMAEAD struct {
	mu   sync.Mutex
	aead cipher.AEAD
}

func newKuznyechikMGM(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, fmt.Errorf("kuznyechik-mgm: invalid key size %d", len(key))
	}
	aead, err := mgm.NewMGM(kuznyechik.NewCipher(key), 16)
	if err != nil {
		return nil, err
	}
	return &kuznyechikMGMAEAD{aead: aead}, nil
}

func (a *kuznyechikMGMAEAD) NonceSize() int { return 12 }

func (a *kuznyechikMGMAEAD) Overhead() int { return 16 }

func (a *kuznyechikMGMAEAD) mgmNonce(nonce []byte) [16]byte {
	if len(nonce) != a.NonceSize() {
		panic("kuznyechik-mgm: incorrect nonce length")
	}
	var expanded [16]byte
	copy(expanded[4:], nonce)
	return expanded
}

func (a *kuznyechikMGMAEAD) Seal(dst, nonce, plaintext, additionalData []byte) []byte {
	expanded := a.mgmNonce(nonce)
	if isMaxKuznyechikNonce(nonce) {
		panic(errKuznyechikMGMNonceExhausted)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.aead.Seal(dst, expanded[:], plaintext, additionalData)
}

func (a *kuznyechikMGMAEAD) Open(dst, nonce, ciphertext, additionalData []byte) ([]byte, error) {
	expanded := a.mgmNonce(nonce)
	if isMaxKuznyechikNonce(nonce) {
		return nil, errKuznyechikMGMNonceExhausted
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.aead.Open(dst, expanded[:], ciphertext, additionalData)
}

func isMaxKuznyechikNonce(nonce []byte) bool {
	// The final nonce must not be sealed, because the stream counter increments
	// in little-endian order and would otherwise wrap to zero with this subkey.
	for _, b := range nonce {
		if b != 0xff {
			return false
		}
	}
	return true
}
