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

package jwkcompat

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"testing"

	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJWKSWithUnparseableKeys(t *testing.T) {
	newRSAKey := func(kid string) map[string]any {
		priv, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		key, err := jwk.Import(&priv.PublicKey)
		require.NoError(t, err)
		require.NoError(t, key.Set(jwk.KeyIDKey, kid))
		data, err := json.Marshal(key)
		require.NoError(t, err)
		var m map[string]any
		require.NoError(t, json.Unmarshal(data, &m))
		return m
	}

	good := newRSAKey("good")

	unknownAlg := newRSAKey("unknown-alg")
	unknownAlg["alg"] = "RS1"

	badX5C := newRSAKey("bad-x5c")
	badX5C["x5c"] = []string{"not a certificate"}

	unknownCurve := map[string]any{
		"kty": "EC",
		"kid": "unknown-curve",
		"crv": "secp256k1",
		"x":   "AAAA",
		"y":   "AAAA",
	}

	data, err := json.Marshal(map[string]any{
		"keys": []any{unknownCurve, unknownAlg, badX5C, good},
	})
	require.NoError(t, err)

	_, err = jwk.Parse(data, jwk.WithStrictKeySetParsing(true))
	require.Error(t, err, "jwx v3's default fails the whole set")

	set, err := jwk.Parse(data)
	require.NoError(t, err)

	key, ok := set.LookupKeyID("good")
	require.True(t, ok)
	assert.Equal(t, "RSA", key.KeyType().String())
}
