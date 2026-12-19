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

package jwks

import (
	"testing"

	"github.com/stretchr/testify/require"

	contribCrypto "github.com/dapr/components-contrib/crypto"
	"github.com/dapr/components-contrib/metadata"
	internals "github.com/dapr/kit/crypto"
	"github.com/dapr/kit/logger"
)

// Without kit's registration of the Dapr alg names, such as A256CBC, jwx v3 keeps this key as a jwk.UnsupportedKey and Encrypt fails.
func TestJWKSWithDaprAlgorithmName(t *testing.T) {
	c := NewJWKSCrypto(logger.NewLogger("test"))
	require.NoError(t, c.Init(t.Context(), contribCrypto.Metadata{Base: metadata.Base{
		Properties: map[string]string{
			"jwks": `{"keys":[{"kty":"oct","kid":"aes","k":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","alg":"A256CBC"}]}`,
		},
	}}))
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	_, _, err := c.Encrypt(t.Context(), []byte("hello"), "A256CBC", "aes", make([]byte, 16), nil)
	require.NoError(t, err)
}

func TestKEMAlgorithmsUnsupported(t *testing.T) {
	c := NewJWKSCrypto(logger.NewLogger("test"))
	require.NoError(t, c.Init(t.Context(), contribCrypto.Metadata{Base: metadata.Base{
		Properties: map[string]string{
			"jwks": `{"keys":[{"kty":"oct","kid":"aes","k":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}]}`,
		},
	}}))
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	for _, alg := range internals.SupportedKEMAlgorithms() {
		require.NotContains(t, c.SupportedEncryptionAlgorithms(), alg)
		_, _, err := c.Encrypt(t.Context(), []byte("hello"), alg, "aes", nil, nil)
		require.EqualError(t, err, "algorithm '"+alg+"' is not supported by this component")
		_, err = c.UnwrapKey(t.Context(), []byte("hello"), alg, "aes", nil, nil, nil)
		require.EqualError(t, err, "algorithm '"+alg+"' is not supported by this component")
	}
}
