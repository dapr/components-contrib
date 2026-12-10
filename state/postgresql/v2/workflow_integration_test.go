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
}
