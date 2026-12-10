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

package keyvault

import (
	"testing"

	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/stretchr/testify/require"

	internals "github.com/dapr/kit/crypto"
	"github.com/dapr/kit/logger"
)

func TestKEMAlgorithmsUnsupported(t *testing.T) {
	c := NewAzureKeyvaultCrypto(logger.NewLogger("test"))
	fileKey, err := jwk.Import(make([]byte, 32))
	require.NoError(t, err)

	for _, alg := range internals.SupportedKEMAlgorithms() {
		require.NotContains(t, c.SupportedEncryptionAlgorithms(), alg)

		_, _, err = c.Encrypt(t.Context(), []byte("hello"), alg, "mykey", nil, nil)
		require.EqualError(t, err, "invalid algorithm: "+alg)
		_, _, err = c.WrapKey(t.Context(), fileKey, alg, "mykey", nil, nil)
		require.EqualError(t, err, "invalid algorithm: "+alg)
		_, err = c.UnwrapKey(t.Context(), []byte("hello"), alg, "mykey", nil, nil, nil)
		require.EqualError(t, err, "invalid algorithm: "+alg)
	}
}
