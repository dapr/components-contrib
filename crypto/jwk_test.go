/*
Copyright 2026 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package crypto

import (
	gocrypto "crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJWKSymmetricRoundTrip(t *testing.T) {
	raw := make([]byte, 32)
	_, err := rand.Read(raw)
	require.NoError(t, err)

	key, err := ImportJWK(raw)
	require.NoError(t, err)

	var got []byte
	require.NoError(t, ExportJWK(key, &got))
	assert.Equal(t, raw, got)
}

func TestJWKPublicKeyRoundTrip(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	key, err := ImportJWK(&priv.PublicKey)
	require.NoError(t, err)
	data, err := json.Marshal(key)
	require.NoError(t, err)

	parsed, err := ParseJWK(data)
	require.NoError(t, err)

	var got ecdsa.PublicKey
	require.NoError(t, ExportJWK(parsed, &got))
	assert.True(t, priv.PublicKey.Equal(&got))
}

func TestJWKWrapsSubtleCryptoKeys(t *testing.T) {
	raw := make([]byte, 16)
	_, err := rand.Read(raw)
	require.NoError(t, err)

	inner, err := ImportJWK(raw)
	require.NoError(t, err)

	var key JWK = NewKey(inner, "my-key", nil, nil)
	var got []byte
	require.NoError(t, ExportJWK(key, &got))
	assert.Equal(t, raw, got)
}

func TestParseJWKRejectsMalformedInput(t *testing.T) {
	_, err := ParseJWK([]byte("not a key"))
	require.Error(t, err)
}

func TestExportJWKToGoCryptoInterfaces(t *testing.T) {
	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	symmetric := make([]byte, 32)
	_, err = rand.Read(symmetric)
	require.NoError(t, err)

	t.Run("RSA public key into *crypto.PublicKey", func(t *testing.T) {
		key, err := ImportJWK(&rsaPriv.PublicKey)
		require.NoError(t, err)
		var got gocrypto.PublicKey
		require.NoError(t, ExportJWK(key, &got))
		gotRSA, ok := got.(*rsa.PublicKey)
		require.True(t, ok, "got %T", got)
		assert.True(t, rsaPriv.PublicKey.Equal(gotRSA))
	})

	t.Run("RSA private key into *crypto.PrivateKey", func(t *testing.T) {
		key, err := ImportJWK(rsaPriv)
		require.NoError(t, err)
		var got gocrypto.PrivateKey
		require.NoError(t, ExportJWK(key, &got))
		gotRSA, ok := got.(*rsa.PrivateKey)
		require.True(t, ok, "got %T", got)
		assert.True(t, rsaPriv.Equal(gotRSA))
	})

	t.Run("symmetric key into *crypto.PublicKey", func(t *testing.T) {
		key, err := ImportJWK(symmetric)
		require.NoError(t, err)
		var got gocrypto.PublicKey
		require.NoError(t, ExportJWK(key, &got))
		assert.Equal(t, symmetric, got)
	})

	t.Run("RSA public key into *rsa.PublicKey", func(t *testing.T) {
		key, err := ImportJWK(&rsaPriv.PublicKey)
		require.NoError(t, err)
		var got rsa.PublicKey
		require.NoError(t, ExportJWK(key, &got))
		assert.True(t, rsaPriv.PublicKey.Equal(&got))
	})
}
