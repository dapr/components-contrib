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
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/hashicorp/vault/api"
	kubernetesauth "github.com/hashicorp/vault/api/auth/kubernetes"

	kubernetescommon "github.com/dapr/components-contrib/common/authentication/kubernetes"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/retry"
)

const (
	reauthInitialInterval = 5 * time.Second
	reauthMaxInterval     = 60 * time.Second
)

// KubernetesAuthOptions configures authentication to Vault using a Kubernetes
// ServiceAccount token.
type KubernetesAuthOptions struct {
	Client                  *api.Client
	Role                    string
	MountPath               string
	ServiceAccountTokenPath string
	Logger                  logger.Logger
}

// KubernetesAuthenticator logs in to Vault using Kubernetes authentication and
// keeps the resulting Vault token renewed or replaces it by re-authenticating.
type KubernetesAuthenticator struct {
	client    *api.Client
	role      string
	mountPath string
	tokenPath string
	logger    logger.Logger
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	// mu synchronizes Login's cancellation check and goroutine registration with Close cancellation.
	mu sync.Mutex
}

// NewKubernetesAuthenticator creates a Vault Kubernetes authenticator. The
// parent context controls the authenticator's lifetime.
func NewKubernetesAuthenticator(parent context.Context, opts KubernetesAuthOptions) *KubernetesAuthenticator {
	ctx, cancel := context.WithCancel(parent)
	return &KubernetesAuthenticator{
		client:    opts.Client,
		role:      opts.Role,
		mountPath: opts.MountPath,
		tokenPath: opts.ServiceAccountTokenPath,
		logger:    opts.Logger,
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Login performs the initial Vault Kubernetes login and starts background
// renewal. It rereads the ServiceAccount token file on every login.
func (a *KubernetesAuthenticator) Login(ctx context.Context) error {
	secret, err := a.kubernetesLogin(ctx)
	if err != nil {
		return fmt.Errorf("couldn't log in to vault using kubernetes auth: %w", err)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	// Do not start the renewal loop if Close already canceled the authenticator.
	if a.ctx.Err() != nil {
		return errors.New("hashicorp vault: secret store closed")
	}
	a.wg.Go(func() {
		a.renewalLoop(secret)
	})

	return nil
}

// Close stops renewal and waits for any in-flight renewal goroutine.
func (a *KubernetesAuthenticator) Close() {
	a.mu.Lock()
	a.cancel()
	a.mu.Unlock()
	// Wait outside the mutex; shutdown may block until the renewal loop stops.
	a.wg.Wait()
}

// kubernetesLogin rereads the ServiceAccount token on every login so kubelet
// token rotation is observed by Vault re-authentication.
func (a *KubernetesAuthenticator) kubernetesLogin(ctx context.Context) (*api.Secret, error) {
	// Read the token before passing it to the Vault SDK so empty content cannot
	// be treated as an unset credential and fall back to the default token.
	jwt, err := kubernetescommon.ReadServiceAccountToken(a.tokenPath)
	if err != nil {
		return nil, err
	}

	opts := []kubernetesauth.LoginOption{
		kubernetesauth.WithServiceAccountToken(string(jwt)),
	}
	if a.mountPath != "" {
		opts = append(opts, kubernetesauth.WithMountPath(a.mountPath))
	}

	auth, err := kubernetesauth.NewKubernetesAuth(a.role, opts...)
	if err != nil {
		return nil, fmt.Errorf("couldn't build kubernetes auth: %w", err)
	}

	return a.client.Auth().Login(ctx, auth)
}

// renewalLoop renews the Vault token while possible and re-authenticates when
// renewal stops, until the authenticator is closed.
func (a *KubernetesAuthenticator) renewalLoop(secret *api.Secret) {
	for {
		cycleStart := time.Now()

		watcher, err := a.client.NewLifetimeWatcher(&api.LifetimeWatcherInput{Secret: secret})
		if err != nil {
			a.logger.Errorf("hashicorp vault: couldn't create lifetime watcher: %v", err)
		} else {
			// An in-flight renew-self can't be canceled, so Close doesn't wait
			// for Start; it returns on its own after Stop.
			go watcher.Start()
			a.watchRenewal(watcher)
			watcher.Stop()
		}

		if a.ctx.Err() != nil {
			return
		}

		// Without a pause, a role issuing non-renewable or zero-TTL tokens
		// turns this into a tight re-authentication loop.
		if wait := reauthFloor(secret) - time.Since(cycleStart); wait > 0 {
			select {
			case <-a.ctx.Done():
				return
			case <-time.After(wait):
			}
		}

		secret, err = a.reauthenticate()
		if err != nil {
			return
		}
	}
}

// reauthFloor never exceeds half the lease, so a short-lived token is
// replaced before it expires.
func reauthFloor(secret *api.Secret) time.Duration {
	if secret == nil || secret.Auth == nil || secret.Auth.LeaseDuration <= 0 {
		return reauthInitialInterval
	}
	return min(reauthInitialInterval, time.Duration(secret.Auth.LeaseDuration)*time.Second/2)
}

// watchRenewal waits for Vault renewal events or shutdown.
func (a *KubernetesAuthenticator) watchRenewal(watcher *api.LifetimeWatcher) {
	for {
		select {
		case <-a.ctx.Done():
			return
		case renewal := <-watcher.RenewCh():
			if renewal.Secret != nil && renewal.Secret.Auth != nil {
				a.logger.Debugf("hashicorp vault: renewed token, lease duration %ds", renewal.Secret.Auth.LeaseDuration)
			}
		case err := <-watcher.DoneCh():
			if err != nil {
				a.logger.Warnf("hashicorp vault: token renewal stopped, re-authenticating: %v", err)
			}
			return
		}
	}
}

// reauthenticate retries Kubernetes-auth login until it succeeds or the
// authenticator context is canceled.
func (a *KubernetesAuthenticator) reauthenticate() (*api.Secret, error) {
	cfg := retry.DefaultConfig()
	cfg.Policy = retry.PolicyExponential
	cfg.InitialInterval = reauthInitialInterval
	cfg.MaxInterval = reauthMaxInterval
	cfg.MaxElapsedTime = 0

	return retry.NotifyRecoverWithData(
		func() (*api.Secret, error) {
			return a.kubernetesLogin(a.ctx)
		},
		cfg.NewBackOffWithContext(a.ctx),
		func(err error, d time.Duration) {
			a.logger.Warnf("hashicorp vault: kubernetes re-authentication failed, retrying in %s: %v", d, err)
		},
		func() {
			a.logger.Info("hashicorp vault: kubernetes re-authentication succeeded")
		},
	)
}
