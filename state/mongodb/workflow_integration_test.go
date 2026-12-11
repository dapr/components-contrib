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

package mongodb

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/state"
	"github.com/dapr/components-contrib/state/workflowtest"
	"github.com/dapr/kit/logger"
)

// testConnString returns DAPR_TEST_MONGODB_CONNSTRING, the connection string
// of a replica set. Without it the test is skipped, or fails when
// DAPR_TEST_REQUIRE_DB=1.
func testConnString(t *testing.T) string {
	t.Helper()
	conn := os.Getenv("DAPR_TEST_MONGODB_CONNSTRING")
	if conn == "" {
		if os.Getenv("DAPR_TEST_REQUIRE_DB") == "1" {
			t.Fatal("DAPR_TEST_REQUIRE_DB=1 and DAPR_TEST_MONGODB_CONNSTRING is not set")
		}
		t.Skip("set DAPR_TEST_MONGODB_CONNSTRING to a replica set to run the MongoDB workflow list tests")
	}
	return conn
}

// newTestStore opens a store on collection, which the test drops at the end.
func newTestStore(t *testing.T, conn, collection string) *MongoDB {
	t.Helper()
	s := NewMongoDB(logger.NewLogger("test")).(*MongoDB)
	require.NoError(t, s.Init(t.Context(), state.Metadata{
		Base: metadata.Base{Properties: map[string]string{"connectionString": conn, "databaseName": "dapr_test", "collectionName": collection}},
	}))
	t.Cleanup(func() {
		_ = s.collection.Drop(context.Background())
		s.Close()
	})
	return s
}

func testCollection() string {
	return "wf_" + time.Now().Format("150405.000000")
}

// waitReady lists until the indexes exist.
func waitReady(t *testing.T, s *MongoDB) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: "app||ready||"})
		return err == nil
	}, 30*time.Second, 100*time.Millisecond)
}

func indexNames(t *testing.T, s *MongoDB) []string {
	t.Helper()
	cur, err := s.collection.Indexes().List(t.Context())
	require.NoError(t, err)
	var specs []struct {
		Name string `bson:"name"`
	}
	require.NoError(t, cur.All(t.Context(), &specs))
	names := make([]string, 0, len(specs))
	for _, spec := range specs {
		names = append(names, spec.Name)
	}
	return names
}

var listIndexNames = []string{
	wfIndexName, wfKeyIndexName, wfCreatedIndexName, wfCompletedIndexName,
	wfNameIndexName, wfNameKeyIndexName, wfNameCreatedIndexName, wfNameCompletedIndexName,
}

func workflowSetRequest(key, scope string) *state.SetRequest {
	return &state.SetRequest{Key: key, Value: []byte("v"), Metadata: map[string]string{
		state.WorkflowMetadataScope:       scope,
		state.WorkflowMetadataName:        "order",
		state.WorkflowMetadataStatus:      "1",
		state.WorkflowMetadataCreatedAt:   "2026-01-01T00:00:00Z",
		state.WorkflowMetadataCompletedAt: "2026-01-02T00:00:00Z",
	}}
}

func setWorkflow(t *testing.T, s *MongoDB, key, scope string) {
	t.Helper()
	require.NoError(t, s.Set(t.Context(), workflowSetRequest(key, scope)))
}

func TestWorkflowListerIntegration(t *testing.T) {
	conn := testConnString(t)
	s := newTestStore(t, conn, testCollection())
	waitReady(t, s)
	workflowtest.Run(t, s)

	// An app ID can start with $ in self-hosted mode. The update is a
	// pipeline, so the scope must be stored as it is, not read as an
	// expression.
	t.Run("a scope that starts with $", func(t *testing.T) {
		scope := "$value||"
		setWorkflow(t, s, scope+"a||metadata", scope)
		from := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
		for name, req := range map[string]*state.ListWorkflowsRequest{
			"key order":       {Scope: scope},
			"created order":   {Scope: scope, CreatedFrom: &from},
			"completed order": {Scope: scope, CompletedFrom: &from},
		} {
			resp, err := s.ListWorkflows(t.Context(), req)
			require.NoError(t, err, name)
			assert.Equal(t, []string{scope + "a||metadata"}, resp.Keys, name)
		}
	})

	// A dropped index makes the list not ready, and is built again.
	scope := "app||dropped||"
	setWorkflow(t, s, scope+"a||metadata", scope)
	from := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for index, req := range map[string]*state.ListWorkflowsRequest{
		wfIndexName:              {Scope: scope, Statuses: []int32{1}},
		wfKeyIndexName:           {Scope: scope},
		wfCreatedIndexName:       {Scope: scope, CreatedFrom: &from},
		wfCompletedIndexName:     {Scope: scope, CompletedFrom: &from},
		wfNameIndexName:          {Scope: scope, Name: "order", Statuses: []int32{1}},
		wfNameKeyIndexName:       {Scope: scope, Name: "order"},
		wfNameCreatedIndexName:   {Scope: scope, Name: "order", CreatedFrom: &from},
		wfNameCompletedIndexName: {Scope: scope, Name: "order", CompletedFrom: &from},
	} {
		_, err := s.collection.Indexes().DropOne(t.Context(), index)
		require.NoError(t, err)
		_, err = s.ListWorkflows(t.Context(), req)
		require.ErrorIs(t, err, state.ErrWorkflowListNotReady, index)
		var resp *state.ListWorkflowsResponse
		require.Eventually(t, func() bool {
			resp, err = s.ListWorkflows(t.Context(), req)
			return err == nil
		}, 30*time.Second, 100*time.Millisecond, index)
		require.Equal(t, []string{scope + "a||metadata"}, resp.Keys, index)
	}
}

// The build starts only with the first ListWorkflows, not in Init or on a
// save, and runs once per instance.
func TestWorkflowIndexBuildIntegration(t *testing.T) {
	conn := testConnString(t)
	scope := "app||lazy||"

	t.Run("not built until the first list", func(t *testing.T) {
		s := newTestStore(t, conn, testCollection())
		var builds atomic.Int32
		// The build waits until both lists below have run, so they both
		// find the indexes missing.
		listed := make(chan struct{})
		s.wfIndexCreate = func(ctx context.Context, models []mongo.IndexModel) error {
			builds.Add(1)
			select {
			case <-listed:
			case <-ctx.Done():
				return ctx.Err()
			}
			_, err := s.collection.Indexes().CreateMany(ctx, models)
			return err
		}
		setWorkflow(t, s, scope+"a||metadata", scope)
		time.Sleep(200 * time.Millisecond)
		assert.Zero(t, builds.Load())
		assert.NotContains(t, indexNames(t, s), wfIndexName)

		for _, req := range []*state.ListWorkflowsRequest{
			{Scope: scope, Statuses: []int32{1}},
			{Scope: scope},
		} {
			_, err := s.ListWorkflows(t.Context(), req)
			require.ErrorIs(t, err, state.ErrWorkflowListNotReady)
		}
		close(listed)
		waitReady(t, s)
		assert.Equal(t, int32(1), builds.Load())
		assert.Subset(t, indexNames(t, s), listIndexNames)
		resp, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
		require.NoError(t, err)
		assert.Equal(t, []string{scope + "a||metadata"}, resp.Keys)
	})

	t.Run("two instances on one collection", func(t *testing.T) {
		coll := testCollection()
		a := newTestStore(t, conn, coll)
		b := newTestStore(t, conn, coll)
		_, errA := a.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
		_, errB := b.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
		require.ErrorIs(t, errA, state.ErrWorkflowListNotReady)
		require.ErrorIs(t, errB, state.ErrWorkflowListNotReady)
		waitReady(t, a)
		waitReady(t, b)
	})

	// A failed build returns its error until a retry succeeds.
	t.Run("a failed build is retried", func(t *testing.T) {
		s := newTestStore(t, conn, testCollection())
		injected := errors.New("injected")
		var fail atomic.Bool
		fail.Store(true)
		s.wfIndexRetryWait = 50 * time.Millisecond
		s.wfIndexCreate = func(ctx context.Context, models []mongo.IndexModel) error {
			if fail.Load() {
				return injected
			}
			_, err := s.collection.Indexes().CreateMany(ctx, models)
			return err
		}
		_, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
		require.Error(t, err)
		require.Eventually(t, func() bool {
			_, err = s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
			return errors.Is(err, injected)
		}, 5*time.Second, 10*time.Millisecond)
		require.ErrorIs(t, err, state.ErrWorkflowListNotReady, "the caller still tries again")
		require.ErrorContains(t, err, "the indexes cannot be built")
		fail.Store(false)
		waitReady(t, s)
		assert.Nil(t, s.wfIndexErr.Load(), "a build that succeeds clears the error")
	})

	t.Run("a save during the build is listed", func(t *testing.T) {
		s := newTestStore(t, conn, testCollection())
		s.wfIndexCreate = func(ctx context.Context, models []mongo.IndexModel) error {
			saved := make(chan error, 1)
			go func() { saved <- s.Set(ctx, workflowSetRequest(scope+"during||metadata", scope)) }()
			_, err := s.collection.Indexes().CreateMany(ctx, models)
			return errors.Join(err, <-saved)
		}
		waitReady(t, s)
		resp, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{1}})
		require.NoError(t, err)
		assert.Equal(t, []string{scope + "during||metadata"}, resp.Keys)
	})

	t.Run("close stops the build and nothing starts after it", func(t *testing.T) {
		s := newTestStore(t, conn, testCollection())
		started := make(chan struct{})
		var builds atomic.Int32
		s.wfIndexCreate = func(ctx context.Context, _ []mongo.IndexModel) error {
			if builds.Add(1) == 1 {
				close(started)
			}
			<-ctx.Done()
			return ctx.Err()
		}
		_, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
		require.ErrorIs(t, err, state.ErrWorkflowListNotReady)
		<-started
		require.NoError(t, s.collection.Drop(t.Context()))
		require.NoError(t, s.Close())
		select {
		case <-s.wfIndexDone:
		default:
			t.Fatal("Close returned before the build exited")
		}
		_, err = s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
		require.Error(t, err)
		require.NotErrorIs(t, err, state.ErrWorkflowListNotReady)
		require.ErrorContains(t, err, "the state store is closed")
		time.Sleep(100 * time.Millisecond)
		assert.Equal(t, int32(1), builds.Load())
	})
}
