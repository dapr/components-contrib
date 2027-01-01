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

package kubernetes

import (
	"bytes"
	"fmt"
	"os"
)

// DefaultServiceAccountTokenPath is the default path where Kubernetes mounts
// a Pod's ServiceAccount token.
const DefaultServiceAccountTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token" //nolint:gosec // G101: standard Kubernetes ServiceAccount token mount path, not a credential

// ReadServiceAccountToken reads a Kubernetes ServiceAccount token from a file,
// trims surrounding whitespace, and returns an error if the content is empty.
// An empty path uses DefaultServiceAccountTokenPath. The file is intentionally read on
// every call so callers observe kubelet token rotation.
func ReadServiceAccountToken(path string) ([]byte, error) {
	if path == "" {
		path = DefaultServiceAccountTokenPath
	}

	token, err := os.ReadFile(path) //nolint:gosec // G304: the ServiceAccount token path is intentionally component-configurable.
	if err != nil {
		return nil, fmt.Errorf("could not read service account token file %q: %w", path, err)
	}

	token = bytes.TrimSpace(token)
	if len(token) == 0 {
		return nil, fmt.Errorf("service account token file %q is empty", path)
	}

	return token, nil
}
