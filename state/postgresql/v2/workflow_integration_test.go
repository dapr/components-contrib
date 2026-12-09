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

	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/state"
	"github.com/dapr/components-contrib/state/workflowtest"
	"github.com/dapr/kit/logger"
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

	// A key too long for the indexes saves without attributes. The entry
	// of scope and key would pass the B-tree limit, and the save would fail.
	// Random text, which an index entry cannot compress.
	random := func(n int) string {
		b := make([]byte, n/2)
		_, rerr := rand.Read(b)
		require.NoError(t, rerr)
		return hex.EncodeToString(b)
	}
	scope := "app||" + random(1000) + "||"
	long := scope + random(1400) + "||metadata"
	require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: long, Value: []byte("v"), Metadata: map[string]string{
		state.WorkflowMetadataScope:  scope,
		state.WorkflowMetadataStatus: "0",
	}}))
	resp, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
	require.NoError(t, err)
	require.Empty(t, resp.Keys)

	// The list hides an attribute row whose state row is gone, so the
	// contract cannot see a broken cascade. Check the table: the deletes and
	// the TTL cleanup (run now) leave no attribute row behind. The cleanup
	// skips a run when the last one was recent, so the test clears its time.
	_, err = s.db.Exec(t.Context(), "DELETE FROM "+s.metadata.MetadataTableName+" WHERE key = $1", "last-cleanup-state-v2-"+s.metadata.TablePrefix)
	require.NoError(t, err)
	require.NoError(t, s.CleanupExpired())
	var expired int
	require.NoError(t, s.db.QueryRow(t.Context(), "SELECT count(*) FROM "+s.metadata.TableName(pgTableState)+" WHERE expires_at < now()").Scan(&expired))
	require.Zero(t, expired, "the cleanup ran")
	var orphans int
	require.NoError(t, s.db.QueryRow(t.Context(), `SELECT count(*) FROM `+s.metadata.TableName(pgTableWorkflowIndex)+` w
WHERE NOT EXISTS (SELECT 1 FROM `+s.metadata.TableName(pgTableState)+` s WHERE s.key = w.key)`).Scan(&orphans))
	require.Zero(t, orphans)
}
