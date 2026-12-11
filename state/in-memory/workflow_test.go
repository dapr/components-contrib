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

package inmemory

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/dapr/components-contrib/state"
	"github.com/dapr/components-contrib/state/workflowtest"
	"github.com/dapr/kit/logger"
)

func TestWorkflowLister(t *testing.T) {
	s := newStateStore(logger.NewLogger("test"))
	require.NoError(t, s.Init(t.Context(), state.Metadata{}))
	t.Cleanup(func() { s.Close() })
	workflowtest.Run(t, s)
}

// The contract test cannot tell an expired row from a deleted one. Without
// Init, no cleanup removes the expired row, so the set below finds it.
func TestWorkflowSetOnExpiredRow(t *testing.T) {
	s := newStateStore(logger.NewLogger("test"))
	clock := clocktesting.NewFakeClock(time.Now())
	s.clock = clock
	const scope = "app||wf||"
	const key = scope + "a||metadata"
	require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v"), Metadata: map[string]string{
		state.WorkflowMetadataScope:  scope,
		state.WorkflowMetadataStatus: "0",
		"ttlInSeconds":               "1",
	}}))
	clock.Step(2 * time.Second)
	require.NotNil(t, s.items[key], "the expired row is still stored")
	require.NotNil(t, s.items[key].wf)

	require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v2")}))
	assert.Nil(t, s.items[key].wf, "the new row has none of the old attributes")
}
