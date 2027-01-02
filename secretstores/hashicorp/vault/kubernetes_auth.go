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

	"github.com/hashicorp/vault/api"

	vaultauth "github.com/dapr/components-contrib/common/authentication/vault"
)

// initKubernetesAuth wires the reusable Vault Kubernetes authenticator into
// the secret store. The authenticator owns login, renewal, and re-authentication.
func (v *vaultSecretStore) initKubernetesAuth(ctx context.Context, client *api.Client, m *VaultMetadata) error {
	auth := vaultauth.NewKubernetesAuthenticator(v.bgCtx, vaultauth.KubernetesAuthOptions{
		Client:                  client,
		Role:                    m.VaultKubernetesRole,
		MountPath:               m.VaultKubernetesMountPath,
		ServiceAccountTokenPath: m.VaultServiceAccountTokenPath,
		Logger:                  v.logger,
	})

	v.mu.Lock()
	v.kubernetesAuth = auth
	v.mu.Unlock()

	return auth.Login(ctx)
}
