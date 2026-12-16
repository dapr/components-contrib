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

// Package jwkcompat makes jwx v3 accept the JWKs that jwx v2 accepted.
// Import it for its side effect.
package jwkcompat

import "github.com/lestrrat-go/jwx/v3/jwk"

func init() {
	// jwx v3 rejects RSA keys under 2048 bits and "use" values other than
	// "sig" and "enc", and fails a whole JWKS that holds one key it cannot
	// parse, such as an unknown curve or "alg", or a malformed "x5c". With
	// these options such a key is kept as a jwk.UnsupportedKey and the rest
	// of the set still works.
	jwk.Configure(
		jwk.WithMinRSAModulusBits(0),
		jwk.WithStrictKeyUsage(false),
		jwk.WithStrictKeySetParsing(false),
	)
}
