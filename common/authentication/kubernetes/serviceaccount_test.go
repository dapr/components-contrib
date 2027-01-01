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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadServiceAccountToken(t *testing.T) {
	t.Run("trims token contents", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "token")
		require.NoError(t, os.WriteFile(path, []byte("\n token-value \n"), 0o600))

		got, err := ReadServiceAccountToken(path)

		require.NoError(t, err)
		assert.Equal(t, []byte("token-value"), got)
	})

	t.Run("rejects an empty token", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "token")
		require.NoError(t, os.WriteFile(path, []byte(" \n\t"), 0o600))

		_, err := ReadServiceAccountToken(path)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "service account token")
	})

	t.Run("returns a file error", func(t *testing.T) {
		_, err := ReadServiceAccountToken(filepath.Join(t.TempDir(), "missing"))

		require.Error(t, err)
		assert.Contains(t, err.Error(), "could not read service account token")
	})

	t.Run("does not treat a whitespace path as the default", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), " ")

		_, err := ReadServiceAccountToken(path)

		require.Error(t, err)
		assert.Contains(t, err.Error(), path)
	})

	t.Run("reads the current file contents on every call", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "token")
		require.NoError(t, os.WriteFile(path, []byte("token-v1"), 0o600))

		first, err := ReadServiceAccountToken(path)
		require.NoError(t, err)

		require.NoError(t, os.WriteFile(path, []byte("token-v2"), 0o600))
		second, err := ReadServiceAccountToken(path)
		require.NoError(t, err)

		assert.Equal(t, []byte("token-v1"), first)
		assert.Equal(t, []byte("token-v2"), second)
	})
}
