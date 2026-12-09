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

package workflowtest_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/state"
	inmemory "github.com/dapr/components-contrib/state/in-memory"
	"github.com/dapr/components-contrib/state/workflowtest"
	"github.com/dapr/kit/logger"
)

// The contract runs here against the in-memory store, so the tests of the
// contract itself run in every unit test run. The stores run it in their own
// tests, against a database.
func TestRun(t *testing.T) {
	s := inmemory.NewInMemoryStateStore(logger.NewLogger("test"))
	require.NoError(t, s.Init(t.Context(), state.Metadata{}))
	t.Cleanup(func() { s.Close() })
	store, ok := s.(workflowtest.Store)
	require.True(t, ok, "the in-memory store implements workflowtest.Store")
	workflowtest.Run(t, store)
}
