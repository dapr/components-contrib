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

	"github.com/lestrrat-go/jwx/v3/jwk"
)

// JWK is the key type that SubtleCrypto takes and returns.
// Code outside this module that implements or calls SubtleCrypto can use JWK
// and the functions below instead of importing jwx, so it keeps building
// when this package moves to another jwx major version.
type JWK = jwk.Key

// ParseJWK parses a single key in JSON format.
func ParseJWK(data []byte) (JWK, error) {
	return jwk.ParseKey(data)
}

// ImportJWK creates a key from a raw key: a []byte for a symmetric key, or a
// public or private key from the Go crypto packages.
func ImportJWK(raw any) (JWK, error) {
	return jwk.Import(raw)
}

// ExportJWK stores the raw form of key in dst. dst is a pointer to the
// concrete raw type (for example *[]byte, *rsa.PublicKey or
// *ecdsa.PrivateKey), *any, *crypto.PublicKey or *crypto.PrivateKey.
func ExportJWK(key JWK, dst any) error {
	// jwx v3 refuses *crypto.PublicKey and *crypto.PrivateKey for RSA and
	// symmetric keys, which jwx v2 accepted.
	switch d := dst.(type) {
	case *gocrypto.PublicKey:
		var raw any
		if err := jwk.Export(key, &raw); err != nil {
			return err
		}
		*d = raw
		return nil
	case *gocrypto.PrivateKey:
		var raw any
		if err := jwk.Export(key, &raw); err != nil {
			return err
		}
		*d = raw
		return nil
	default:
		return jwk.Export(key, dst)
	}
}
