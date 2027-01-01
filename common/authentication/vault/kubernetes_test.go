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

package vault

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/vault/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/kit/logger"
)

func TestKubernetesAuthenticatorLoginFailure(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("token"), 0o600))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	auth := NewKubernetesAuthenticator(t.Context(), KubernetesAuthOptions{
		Client:                  newVaultTestClient(t, srv.URL),
		Role:                    "my-role",
		ServiceAccountTokenPath: tokenPath,
		Logger:                  logger.NewLogger("test"),
	})
	defer auth.Close()

	err := auth.Login(t.Context())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "couldn't log in to vault using kubernetes auth")
}

func TestKubernetesAuthenticatorLoginAfterCloseReturnsError(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("token"), 0o600))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeVaultAuthResponse(t, w, "vault-token", 3600, false)
	}))
	defer srv.Close()

	auth := NewKubernetesAuthenticator(t.Context(), KubernetesAuthOptions{
		Client:                  newVaultTestClient(t, srv.URL),
		Role:                    "my-role",
		ServiceAccountTokenPath: tokenPath,
		Logger:                  logger.NewLogger("test"),
	})
	defer auth.Close()

	auth.Close()
	err := auth.Login(t.Context())

	require.EqualError(t, err, "hashicorp vault: secret store closed")
}

func TestKubernetesAuthenticatorLoginReturnsTokenFileError(t *testing.T) {
	auth := NewKubernetesAuthenticator(t.Context(), KubernetesAuthOptions{
		Role:                    "my-role",
		Logger:                  logger.NewLogger("test"),
		ServiceAccountTokenPath: filepath.Join(t.TempDir(), "missing"),
	})
	defer auth.Close()

	err := auth.Login(t.Context())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not read service account token file")
}

func TestKubernetesAuthenticatorLoginReturnsEmptyRoleError(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("token"), 0o600))

	auth := NewKubernetesAuthenticator(t.Context(), KubernetesAuthOptions{
		Role:                    "",
		Logger:                  logger.NewLogger("test"),
		ServiceAccountTokenPath: tokenPath,
	})
	defer auth.Close()

	err := auth.Login(t.Context())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "couldn't build kubernetes auth")
}

func TestKubernetesAuthenticatorCancelsDuringReloginWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	auth := NewKubernetesAuthenticator(ctx, KubernetesAuthOptions{
		Client: newVaultTestClient(t, "http://127.0.0.1"),
		Logger: logger.NewLogger("test"),
	})
	defer auth.Close()

	// The empty client token makes the watcher exit immediately. The zero lease
	// duration sets a re-authentication delay, which context cancellation should interrupt.
	start := time.Now()
	auth.renewalLoop(&api.Secret{Auth: &api.SecretAuth{}})

	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	elapsed := time.Since(start)
	assert.Less(t, elapsed, time.Second, "renewal loop should stop after context cancellation")
}

func TestKubernetesAuthenticatorUsesCustomAuthMountPath(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("token"), 0o600))

	loginPath := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		loginPath <- r.URL.Path
		writeVaultAuthResponse(t, w, "vault-token", 3600, true)
	}))
	defer srv.Close()

	auth := NewKubernetesAuthenticator(t.Context(), KubernetesAuthOptions{
		Client:                  newVaultTestClient(t, srv.URL),
		Role:                    "my-role",
		MountPath:               "custom",
		ServiceAccountTokenPath: tokenPath,
		Logger:                  logger.NewLogger("test"),
	})
	defer auth.Close()

	require.NoError(t, auth.Login(t.Context()))

	select {
	case got := <-loginPath:
		assert.Equal(t, "/v1/auth/custom/login", got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Vault login")
	}
}

func TestKubernetesAuthenticatorRetriesReauthentication(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("token"), 0o600))

	var loginCount int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		loginCount++
		if loginCount == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writeVaultAuthResponse(t, w, "vault-token", 3600, true)
	}))
	defer srv.Close()

	client := newVaultTestClient(t, srv.URL)
	// Disable SDK retries so this test exercises the authenticator's retry loop.
	client.SetMaxRetries(0)
	auth := NewKubernetesAuthenticator(t.Context(), KubernetesAuthOptions{
		Client:                  client,
		Role:                    "my-role",
		ServiceAccountTokenPath: tokenPath,
		Logger:                  logger.NewLogger("test"),
	})
	defer auth.Close()

	secret, err := auth.reauthenticate()

	require.NoError(t, err)
	require.NotNil(t, secret)
	assert.Equal(t, "vault-token", secret.Auth.ClientToken)
	assert.Equal(t, 2, loginCount)
}

func TestReloginFloor(t *testing.T) {
	tests := []struct {
		name          string
		secret        *api.Secret
		expectedFloor time.Duration
	}{
		{name: "missing auth", secret: &api.Secret{}, expectedFloor: reauthInitialInterval},
		{name: "zero lease", secret: &api.Secret{Auth: &api.SecretAuth{}}, expectedFloor: reauthInitialInterval},
		{name: "short lease", secret: &api.Secret{Auth: &api.SecretAuth{LeaseDuration: 1}}, expectedFloor: 500 * time.Millisecond},
		{name: "long lease", secret: &api.Secret{Auth: &api.SecretAuth{LeaseDuration: 20}}, expectedFloor: reauthInitialInterval},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expectedFloor, reloginFloor(tt.secret))
		})
	}
}

func TestKubernetesAuthenticatorCloseDoesNotBlockOnInFlightRenewal(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("token"), 0o600))

	renewalReceived := make(chan struct{})
	// The renewal request stays blocked so Close must cancel the watcher rather than wait for its response.
	releaseRenewal := make(chan struct{})
	var renewalOnce sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/auth/kubernetes/login":
			writeVaultAuthResponse(t, w, "vault-token", 3600, true)
		case "/v1/auth/token/renew-self":
			renewalOnce.Do(func() { close(renewalReceived) })
			<-releaseRenewal
			writeVaultAuthResponse(t, w, "vault-token", 3600, true)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	// Release the handler during cleanup so the test server can shut down cleanly.
	defer close(releaseRenewal)

	auth := NewKubernetesAuthenticator(t.Context(), KubernetesAuthOptions{
		Client:                  newVaultTestClient(t, srv.URL),
		Role:                    "my-role",
		ServiceAccountTokenPath: tokenPath,
		Logger:                  logger.NewLogger("test"),
	})

	require.NoError(t, auth.Login(t.Context()))
	select {
	case <-renewalReceived:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for renewal")
	}

	closeDone := make(chan struct{})
	go func() {
		auth.Close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close blocked on an in-flight renewal")
	}
}

func TestKubernetesAuthenticatorReauthenticationStopsWhenContextCanceled(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("token"), 0o600))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	// Re-authentication retries until its context is canceled; the timeout makes the test deterministic.
	parent, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	auth := NewKubernetesAuthenticator(parent, KubernetesAuthOptions{
		Client:                  newVaultTestClient(t, srv.URL),
		Role:                    "my-role",
		ServiceAccountTokenPath: tokenPath,
		Logger:                  logger.NewLogger("test"),
	})
	defer auth.Close()

	_, err := auth.reauthenticate()

	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestKubernetesAuthenticatorReauthenticatesWithCurrentServiceAccountToken(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("token-v1"), 0o600))

	var mu sync.Mutex
	var receivedJWTs []string
	secondLoginDone := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/v1/auth/kubernetes/login" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		var body map[string]string
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))

		mu.Lock()
		receivedJWTs = append(receivedJWTs, body["jwt"])
		loginCount := len(receivedJWTs)
		mu.Unlock()

		writeVaultAuthResponse(t, w, fmt.Sprintf("vault-token-%d", loginCount), 1, false)
		if loginCount == 2 {
			close(secondLoginDone)
		}
	}))
	defer srv.Close()

	client, err := api.NewClient(api.DefaultConfig())
	require.NoError(t, err)
	client.SetAddress(srv.URL)
	client.ClearToken()

	auth := NewKubernetesAuthenticator(t.Context(), KubernetesAuthOptions{
		Client:                  client,
		Role:                    "my-role",
		ServiceAccountTokenPath: tokenPath,
		Logger:                  logger.NewLogger("test"),
	})
	defer auth.Close()

	require.NoError(t, auth.Login(t.Context()))
	require.NoError(t, os.WriteFile(tokenPath, []byte("token-v2"), 0o600))

	select {
	case <-secondLoginDone:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for second login")
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, receivedJWTs, 2)
	assert.Equal(t, "token-v1", receivedJWTs[0])
	assert.Equal(t, "token-v2", receivedJWTs[1])
}

func newVaultTestClient(t *testing.T, address string) *api.Client {
	t.Helper()
	client, err := api.NewClient(api.DefaultConfig())
	require.NoError(t, err)
	client.SetAddress(address)
	client.ClearToken()
	return client
}

func writeVaultAuthResponse(t *testing.T, w http.ResponseWriter, token string, leaseDuration int, renewable bool) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	require.NoError(t, json.NewEncoder(w).Encode(map[string]interface{}{
		"auth": map[string]interface{}{
			"client_token":   token,
			"lease_duration": leaseDuration,
			"renewable":      renewable,
		},
	}))
}
