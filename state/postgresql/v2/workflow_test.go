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

package postgresql

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The hash is part of the stored format: a change would hide the rows saved
// before it.
func TestWorkflowScopeHash(t *testing.T) {
	assert.Equal(t, int64(-2039914840885289964), workflowScopeHash(""), "e3b0c44298fc1c14, the start of the SHA-256 of nothing")
	assert.Equal(t, int64(-6208958488632837418), workflowScopeHash("app||dapr.internal.default.app.workflow||"))
}
