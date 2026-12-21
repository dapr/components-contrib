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

package localstorage

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/stretchr/testify/require"

	contribCrypto "github.com/dapr/components-contrib/crypto"
	"github.com/dapr/components-contrib/metadata"
	internals "github.com/dapr/kit/crypto"
	"github.com/dapr/kit/logger"
)

func TestKEM(t *testing.T) {
	dir := t.TempDir()
	for _, alg := range internals.SupportedKEMAlgorithms() {
		privPEM, pubPEM, err := internals.GenerateKEMKey(alg)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, alg+".pem"), privPEM, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, alg+".pub.pem"), pubPEM, 0o600))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "aes"), make([]byte, 32), 0o600))

	c := NewLocalStorageCrypto(logger.NewLogger("test"))
	require.NoError(t, c.Init(t.Context(), contribCrypto.Metadata{Base: metadata.Base{
		Properties: map[string]string{"path": dir},
	}}))

	fileKey, err := jwk.Import(make([]byte, 32))
	require.NoError(t, err)

	for _, alg := range internals.SupportedKEMAlgorithms() {
		t.Run(alg, func(t *testing.T) {
			ctx := t.Context()
			require.Contains(t, c.SupportedEncryptionAlgorithms(), alg)

			for _, encKey := range []string{alg + ".pem", alg + ".pub.pem"} {
				wrapped, _, err := c.WrapKey(ctx, fileKey, alg, encKey, nil, nil)
				require.NoError(t, err)

				unwrapped, err := c.UnwrapKey(ctx, wrapped, alg, alg+".pem", nil, nil, nil)
				require.NoError(t, err)
				var raw []byte
				require.NoError(t, jwk.Export(unwrapped, &raw))
				require.Equal(t, make([]byte, 32), raw)

				_, err = c.UnwrapKey(ctx, wrapped, alg, alg+".pub.pem", nil, nil, nil)
				require.ErrorContains(t, err, "key cannot perform the 'unwrapKey' operation")

				ciphertext, _, err := c.Encrypt(ctx, []byte("hello"), alg, encKey, nil, nil)
				require.NoError(t, err)
				plaintext, err := c.Decrypt(ctx, ciphertext, alg, alg+".pem", nil, nil, nil)
				require.NoError(t, err)
				require.Equal(t, "hello", string(plaintext))
			}

			t.Run("key cannot be exported", func(t *testing.T) {
				for _, name := range []string{alg + ".pem", alg + ".pub.pem"} {
					_, err := c.GetKey(ctx, name)
					require.ErrorIs(t, err, contribCrypto.ErrKeyNotFound)
				}
			})

			t.Run("key cannot be used with other algorithms", func(t *testing.T) {
				for _, other := range []string{"A256KW", "A256CBC-NOPAD", "A256GCM", "C20P", "RSA-OAEP-256"} {
					_, _, err := c.WrapKey(ctx, fileKey, other, alg+".pem", make([]byte, 16), nil)
					require.ErrorContains(t, err, "key cannot be used with algorithm")
					_, _, err = c.Encrypt(ctx, make([]byte, 32), other, alg+".pem", make([]byte, 12), nil)
					require.ErrorContains(t, err, "key cannot be used with algorithm")
				}
				_, err := c.Sign(ctx, make([]byte, 32), "RS256", alg+".pem")
				require.Error(t, err)
			})

			t.Run("other keys cannot be used with the algorithm", func(t *testing.T) {
				_, _, err := c.WrapKey(ctx, fileKey, alg, "aes", nil, nil)
				require.ErrorIs(t, err, internals.ErrKeyTypeMismatch)
			})
		})
	}
}

func TestKEMUnsupportedByBaseComponent(t *testing.T) {
	// Components that do not opt in, such as crypto.dapr.jwks, must refuse the KEM algorithms even when handed a KEM key
	privPEM, _, err := internals.GenerateKEMKey(internals.Algorithm_MLKEM768_X25519)
	require.NoError(t, err)
	kemKey, err := internals.ParseKey(privPEM, "")
	require.NoError(t, err)

	base := contribCrypto.LocalCryptoBaseComponent{
		RetrieveKeyFn: func(context.Context, string) (jwk.Key, error) { return kemKey, nil },
	}
	const alg = internals.Algorithm_MLKEM768_X25519
	const wantErr = "algorithm 'MLKEM768-X25519' is not supported by this component"

	require.NotContains(t, base.SupportedEncryptionAlgorithms(), alg)
	require.NotContains(t, base.SupportedEncryptionAlgorithms(), internals.Algorithm_MLKEM1024_P384)

	ctx := t.Context()
	_, _, err = base.Encrypt(ctx, []byte("hello"), alg, "key", nil, nil)
	require.EqualError(t, err, wantErr)
	_, err = base.Decrypt(ctx, []byte("hello"), alg, "key", nil, nil, nil)
	require.EqualError(t, err, wantErr)
	_, _, err = base.WrapKey(ctx, kemKey, alg, "key", nil, nil)
	require.EqualError(t, err, wantErr)
	_, err = base.UnwrapKey(ctx, []byte("hello"), alg, "key", nil, nil, nil)
	require.EqualError(t, err, wantErr)
}

// jwx v3 fails to parse a JWK with an "alg" it does not know, such as the Dapr name A256CBC.
func TestJWKWithDaprAlgorithmName(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "aes.json"),
		[]byte(`{"kty":"oct","k":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","alg":"A256CBC"}`), 0o600))

	c := NewLocalStorageCrypto(logger.NewLogger("test"))
	require.NoError(t, c.Init(t.Context(), contribCrypto.Metadata{Base: metadata.Base{
		Properties: map[string]string{"path": dir},
	}}))

	_, _, err := c.Encrypt(t.Context(), []byte("hello"), "A256CBC", "aes.json", make([]byte, 16), nil)
	require.NoError(t, err)
}
