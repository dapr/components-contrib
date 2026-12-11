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
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/state"
	"github.com/dapr/components-contrib/state/workflowtest"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/ptr"
)

func TestWorkflowListerIntegration(t *testing.T) {
	connectionString := getConnectionString()
	if connectionString == "" {
		if os.Getenv("DAPR_TEST_REQUIRE_DB") == "1" {
			t.Fatalf("DAPR_TEST_REQUIRE_DB=1 and %s is not set", connectionStringEnvKey)
		}
		t.Skipf("set %s to run the PostgreSQL workflow list tests", connectionStringEnvKey)
	}
	s := NewPostgreSQLStateStore(logger.NewLogger("test")).(*PostgreSQL)
	require.NoError(t, s.Init(t.Context(), state.Metadata{
		Base: metadata.Base{Properties: map[string]string{"connectionString": connectionString}},
	}))
	t.Cleanup(func() { s.Close() })
	workflowtest.Run(t, s)

	// The indexes hold a hash of the scope, so a key about as long as the
	// state table takes is listed. Random text, which an index entry cannot
	// compress.
	random := func(n int) string {
		b := make([]byte, n/2)
		_, rerr := rand.Read(b)
		require.NoError(t, rerr)
		return hex.EncodeToString(b)
	}
	scope := "app||" + random(1000) + "||"
	long := scope + random(1400) + "||metadata"
	require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: long, Value: []byte("v"), Metadata: map[string]string{
		state.WorkflowMetadataScope:     scope,
		state.WorkflowMetadataStatus:    "0",
		state.WorkflowMetadataCreatedAt: "2026-01-01T00:00:00Z",
	}}))
	for _, req := range []*state.ListWorkflowsRequest{
		{Scope: scope},
		{Scope: scope, Statuses: []int32{0}},
		{Scope: scope, CreatedFrom: ptr.Of(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))},
	} {
		resp, err := s.ListWorkflows(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, []string{long}, resp.Keys)
	}

	// A row of another scope whose hash is the same (made here by hand) is
	// not listed: its key does not start with the scope.
	other := "other||a||metadata"
	_, err := s.db.Exec(t.Context(), "INSERT INTO "+s.metadata.TableName(pgTableState)+" (key, value, etag) VALUES ($1, '\"v\"', gen_random_uuid())", other)
	require.NoError(t, err)
	_, err = s.db.Exec(t.Context(), "INSERT INTO "+s.metadata.TableName(pgTableWorkflowIndex)+" (key, scope_hash, name, status) VALUES ($1, $2, '', 0)", other, workflowScopeHash(scope))
	require.NoError(t, err)
	resp, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
	require.NoError(t, err)
	require.Equal(t, []string{long}, resp.Keys)
	_, err = s.db.Exec(t.Context(), "DELETE FROM "+s.metadata.TableName(pgTableState)+" WHERE key = $1", other)
	require.NoError(t, err)

	countIndex := func(key string) int {
		var n int
		require.NoError(t, s.db.QueryRow(t.Context(), "SELECT count(*) FROM "+s.metadata.TableName(pgTableWorkflowIndex)+" WHERE key = $1", key).Scan(&n))
		return n
	}
	// The list hides an attribute row whose state row is gone, so the
	// contract cannot see a broken cascade. Check the table: the deletes and
	// the TTL cleanup (run now, on an expired row with attributes) leave no
	// attribute row behind. The cleanup skips a run when the last one was
	// recent, so the test clears its time.
	cleaned := "app||expired||b||metadata"
	require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: cleaned, Value: []byte("v"), Metadata: map[string]string{
		state.WorkflowMetadataScope:  "app||expired||",
		state.WorkflowMetadataStatus: "0",
	}}))
	_, err = s.db.Exec(t.Context(), "UPDATE "+s.metadata.TableName(pgTableState)+" SET expires_at = now() - interval '1 second' WHERE key = $1", cleaned)
	require.NoError(t, err)
	require.Equal(t, 1, countIndex(cleaned))
	_, err = s.db.Exec(t.Context(), "DELETE FROM "+s.metadata.MetadataTableName+" WHERE key = $1", "last-cleanup-state-v2-"+s.metadata.TablePrefix)
	require.NoError(t, err)
	require.NoError(t, s.CleanupExpired())
	var expired int
	require.NoError(t, s.db.QueryRow(t.Context(), "SELECT count(*) FROM "+s.metadata.TableName(pgTableState)+" WHERE expires_at < now()").Scan(&expired))
	require.Zero(t, expired, "the cleanup ran")
	require.Zero(t, countIndex(cleaned), "the cleanup removed the attributes")
	var orphans int
	require.NoError(t, s.db.QueryRow(t.Context(), `SELECT count(*) FROM `+s.metadata.TableName(pgTableWorkflowIndex)+` w
WHERE NOT EXISTS (SELECT 1 FROM `+s.metadata.TableName(pgTableState)+` s WHERE s.key = w.key)`).Scan(&orphans))
	require.Zero(t, orphans)

	t.Run("a long name and key", func(t *testing.T) {
		// text returns n random hex characters, which an index entry cannot
		// compress.
		text := func(n int) string {
			b := make([]byte, (n+1)/2)
			_, rerr := rand.Read(b)
			require.NoError(t, rerr)
			return hex.EncodeToString(b)[:n]
		}
		for i, tc := range []struct {
			name   string
			keyLen int
			listed bool
		}{
			{name: text(state.WorkflowMaxNameLen), keyLen: workflowMaxNameKeyLen - state.WorkflowMaxNameLen, listed: true},
			{name: text(state.WorkflowMaxNameLen), keyLen: workflowMaxNameKeyLen - state.WorkflowMaxNameLen + 1},
			{name: text(state.WorkflowMaxNameLen), keyLen: 1700},
			{name: "", keyLen: workflowMaxNameKeyLen, listed: true},
			{name: "", keyLen: 2680},
		} {
			scope := fmt.Sprintf("app||long%d-%s||", i, text(8))
			key := scope + text(tc.keyLen-len(scope)-len("||metadata")) + "||metadata"
			require.Len(t, key, tc.keyLen)
			require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v"), Metadata: map[string]string{
				state.WorkflowMetadataScope:  scope,
				state.WorkflowMetadataStatus: "0",
				state.WorkflowMetadataName:   tc.name,
			}}), "name %d bytes, key %d bytes", len(tc.name), tc.keyLen)
			got, err := s.Get(t.Context(), &state.GetRequest{Key: key})
			require.NoError(t, err)
			require.Equal(t, "v", string(got.Data))
			want := []string{}
			if tc.listed {
				want = []string{key}
			}
			resp, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope, Name: tc.name})
			require.NoError(t, err)
			require.Equal(t, want, resp.Keys, "name %d bytes, key %d bytes", len(tc.name), tc.keyLen)
		}
	})

	// A save with the same attributes as the row writes no new index row:
	// the xmin of the row stays. The state row is written, with a new ETag.
	t.Run("a save with the same attributes keeps the index row", func(t *testing.T) {
		const scope = "app||same||"
		const key = scope + "a||metadata"
		md := map[string]string{
			state.WorkflowMetadataScope:     scope,
			state.WorkflowMetadataStatus:    "0",
			state.WorkflowMetadataName:      "order",
			state.WorkflowMetadataCreatedAt: "2026-01-01T00:00:00Z",
		}
		xmin := func() string {
			var x string
			require.NoError(t, s.db.QueryRow(t.Context(), "SELECT xmin::text FROM "+s.metadata.TableName(pgTableWorkflowIndex)+" WHERE key = $1", key).Scan(&x))
			return x
		}
		listed := func() []string {
			resp, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope, Name: "order", Statuses: []int32{0}})
			require.NoError(t, err)
			return resp.Keys
		}
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v1"), Metadata: md}))
		first := xmin()
		before, err := s.Get(t.Context(), &state.GetRequest{Key: key})
		require.NoError(t, err)

		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v2"), Metadata: md, ETag: before.ETag}))
		require.Equal(t, first, xmin(), "the index row is not written again")
		require.Equal(t, []string{key}, listed())
		after, err := s.Get(t.Context(), &state.GetRequest{Key: key})
		require.NoError(t, err)
		require.Equal(t, "v2", string(after.Data))
		require.NotEqual(t, *before.ETag, *after.ETag)

		// A stale ETag still fails, with the same attributes.
		err = s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v3"), Metadata: md, ETag: before.ETag})
		var etagErr *state.ETagError
		require.ErrorAs(t, err, &etagErr)

		// Without an ETag, too.
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v4"), Metadata: md}))
		require.Equal(t, first, xmin())
		require.Equal(t, []string{key}, listed())

		// A change writes the index row.
		md[state.WorkflowMetadataStatus] = "1"
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v5"), Metadata: md}))
		require.NotEqual(t, first, xmin())
		require.Empty(t, listed())
	})
}
