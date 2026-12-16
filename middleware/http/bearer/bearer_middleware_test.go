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

package bearer

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/lestrrat-go/jwx/v3/jwt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/middleware"
	"github.com/dapr/kit/logger"
)

func TestGetHandler(t *testing.T) {
	const (
		issuer   = "http://localhost/issuer"
		audience = "my-audience"
	)

	pk, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	privKey, err := jwk.Import(pk)
	require.NoError(t, err)
	require.NoError(t, privKey.Set(jwk.KeyIDKey, "mykey"))
	pubKey, err := privKey.PublicKey()
	require.NoError(t, err)
	// The key in the JWKS has no "alg": the algorithm must be inferred from the key
	jwks := jwk.NewSet()
	require.NoError(t, jwks.AddKey(pubKey))
	// A legacy RSA key under 2048 bits must not make the whole JWKS fail to parse
	legacyPk, err := rsa.GenerateKey(rand.Reader, 1024) //nolint:gosec // the legacy key size is what this checks
	require.NoError(t, err)
	legacyKey, err := jwk.Import(legacyPk.Public())
	require.NoError(t, err)
	require.NoError(t, legacyKey.Set(jwk.KeyIDKey, "legacy"))
	require.NoError(t, jwks.AddKey(legacyKey))
	jwksJSON, err := json.Marshal(jwks)
	require.NoError(t, err)

	var requests, misses atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/jwks.json" {
			misses.Add(1)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		requests.Add(1)
		w.Header().Set("content-type", "application/json")
		w.Write(jwksJSON)
	}))
	t.Cleanup(srv.Close)

	getHandler := func(jwksPath string) (func(next http.Handler) http.Handler, error) {
		return NewBearerMiddleware(logger.NewLogger("test")).GetHandler(t.Context(), middleware.Metadata{Base: metadata.Base{
			Properties: map[string]string{
				"issuer":   issuer,
				"audience": audience,
				"jwksURL":  srv.URL + jwksPath,
			},
		}})
	}

	t.Run("JWKS endpoint failure is returned at init", func(t *testing.T) {
		_, err = getHandler("/notfound")
		require.ErrorContains(t, err, "failed to fetch JWKS")
		assert.Equal(t, int32(1), misses.Load(), "a failing JWKS endpoint must be fetched exactly once at init")
	})

	handler, err := getHandler("/jwks.json")
	require.NoError(t, err)
	assert.Equal(t, int32(1), requests.Load(), "JWKS must be fetched exactly once at init")

	signToken := func(t *testing.T, aud string, signKey jwk.Key) string {
		t.Helper()
		token, err := jwt.NewBuilder().
			Issuer(issuer).
			Audience([]string{aud}).
			IssuedAt(time.Now()).
			Expiration(time.Now().Add(time.Minute)).
			Build()
		require.NoError(t, err)
		signed, err := jwt.Sign(token, jwt.WithKey(jwa.ES256(), signKey))
		require.NoError(t, err)
		return string(signed)
	}
	serve := func(token string) int {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(w, r)
		return w.Code
	}
	doRequest := func(t *testing.T, aud string, signKey jwk.Key) int {
		t.Helper()
		return serve(signToken(t, aud, signKey))
	}

	t.Run("valid token", func(t *testing.T) {
		assert.Equal(t, http.StatusOK, doRequest(t, audience, privKey))
	})

	t.Run("wrong audience", func(t *testing.T) {
		assert.Equal(t, http.StatusUnauthorized, doRequest(t, "other", privKey))
	})

	t.Run("signed with another key", func(t *testing.T) {
		otherPk, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		otherKey, err := jwk.Import(otherPk)
		require.NoError(t, err)
		require.NoError(t, otherKey.Set(jwk.KeyIDKey, "mykey"))
		assert.Equal(t, http.StatusUnauthorized, doRequest(t, audience, otherKey))
	})

	// Run with -race: the result of validating one request must not be shared with another
	t.Run("concurrent valid and invalid tokens", func(t *testing.T) {
		tokens := []string{signToken(t, audience, privKey), signToken(t, "other", privKey)}
		expect := []int{http.StatusOK, http.StatusUnauthorized}

		const n = 200
		codes := make([]int, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				codes[i] = serve(tokens[i%2])
			})
		}
		wg.Wait()

		for i, code := range codes {
			assert.Equal(t, expect[i%2], code, "request %d", i)
		}
	})

	assert.Equal(t, int32(1), requests.Load(), "requests must be served from the cache")
}
