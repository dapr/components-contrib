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

// Package jwkcompat relaxes two jwx v3 key checks that jwx v2 did not have.
// Import it for its side effect. These settings apply to the whole process.
package jwkcompat

import "github.com/lestrrat-go/jwx/v3/jwk"

func init() {
	// jwx v3 rejects RSA keys under 2048 bits, and fails a whole JWKS that
	// holds one key it cannot parse, such as an unknown curve or "alg", or a
	// malformed "x5c". With these options small RSA keys parse, and a key in
	// a set that still cannot be parsed is kept as a jwk.UnsupportedKey (it
	// cannot be used), so the rest of the set works.
	// These options do not change jwk.ParseKey for a single key: an unknown
	// "alg" still fails there.
	jwk.Configure(
		jwk.WithMinRSAModulusBits(0),
		jwk.WithStrictKeySetParsing(false),
	)
}
