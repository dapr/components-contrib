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
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/dapr/components-contrib/state"
)

// workflowMaxNameKeyLen is the maximum of the length of the name plus the
// length of the key, in bytes, whose workflow attributes doSet writes. An
// entry of a btree index has a size limit of 2704 bytes. The widest entry,
// of (scope_hash, name, created_at, key) INCLUDE (status, completed_at),
// holds the name and the key plus at most 66 bytes: the tuple header with
// its null bitmap (16), the scope hash (8), the two text headers (8), the
// two times (16), the status (4) and the alignment (14). PostgreSQL can
// compress a long value in an index entry, but not random text. The limit
// leaves a margin of about 80 bytes on top. With a name of
// state.WorkflowMaxNameLen bytes, it leaves a key of 1536 bytes.
const workflowMaxNameKeyLen = 2560

// workflowScopeHash is the hash of a scope that the indexes of the workflow
// index table hold: the first 8 bytes of its SHA-256, as a big-endian int64.
// It is part of the stored format, so it must not change. A writer cannot
// find a scope with the hash of the scope of another writer, so it cannot
// fill the index range of that scope with its own rows. ListWorkflows also
// checks that a key starts with the scope, so it returns only keys that a
// writer of the scope could have saved.
func workflowScopeHash(scope string) int64 {
	sum := sha256.Sum256([]byte(scope))
	return int64(binary.BigEndian.Uint64(sum[:8])) //nolint:gosec // the bits are the hash
}

// ListWorkflows implements state.WorkflowLister on the indexes of the
// workflow index table: (scope_hash, created_at, key) and
// (scope_hash, completed_at, key) for a request with a time bound,
// (scope_hash, status, key) for a request with statuses only, and
// (scope_hash, key) for a request without either. A request with a name uses
// the twin of the index with name after scope_hash. Each query reads
// the index in its order, one status at a time in the status order, and
// stops after the page. A request with a time bound and statuses
// reads the index entries of the time range until the page is full: the
// status is an INCLUDE column of the time indexes, so the entries of other
// statuses are skipped in the index. A request with a created bound and a
// completed bound reads the index entries of the created range the same way,
// on the completed time, an INCLUDE column too. It looks up each row in the state table to
// skip expired rows. The lookup is LATERAL with a LIMIT so that the plan is a
// nested loop: a plain join can become a merge join that reads the state
// table from its start, so a deep page would cost its depth.
func (p *PostgreSQL) ListWorkflows(ctx context.Context, req *state.ListWorkflowsRequest) (*state.ListWorkflowsResponse, error) {
	order, after, err := req.Start()
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, p.metadata.Timeout)
	defer cancel()

	// want is one more row than the page: a row past the page means that
	// more rows follow. The cap keeps it positive on a 32-bit int.
	want := 0
	if req.PageSize > 0 {
		want = int(min(req.PageSize, math.MaxInt32-1)) + 1
	}
	var (
		rows     []state.WorkflowPosition
		statuses []int32
	)
	if order == state.WorkflowOrderStatus {
		statuses = req.SortedStatuses()
	} else {
		got, err := p.listWorkflowRows(ctx, req, order, nil, after, want)
		if err != nil {
			return nil, err
		}
		rows = got
	}
	for _, st := range statuses {
		if after != nil && int64(st) < after.N {
			continue
		}
		from := after
		if from != nil && int64(st) != from.N {
			from = nil
		}
		got, err := p.listWorkflowRows(ctx, req, order, &st, from, want-len(rows))
		if err != nil {
			return nil, err
		}
		rows = append(rows, got...)
		if want > 0 && len(rows) >= want {
			break
		}
	}

	resp := &state.ListWorkflowsResponse{Keys: make([]string, 0, len(rows))}
	if req.PageSize > 0 && uint64(len(rows)) > uint64(req.PageSize) {
		rows = rows[:req.PageSize]
		tok := order.Token(rows[len(rows)-1])
		resp.ContinuationToken = &tok
	}
	for _, r := range rows {
		// A row of another scope with the same hash. The check is here and
		// not in the query, so that the planner reads the index in order.
		if strings.HasPrefix(r.Key, req.Scope) {
			resp.Keys = append(resp.Keys, r.Key)
		}
	}
	return resp, nil
}

// listWorkflowRows reads up to limit rows (0: no limit) after the position
// after, in order. In the status order it reads the rows of status, in key
// order, on the index (scope_hash, status, key). In a time order it reads the rows
// of the time range in (time, key) order, on the index of the time, and the
// statuses of req filter them. In the key order it reads on the index
// (scope_hash, key).
func (p *PostgreSQL) listWorkflowRows(ctx context.Context, req *state.ListWorkflowsRequest, order state.WorkflowOrder, status *int32, after *state.WorkflowPosition, limit int) ([]state.WorkflowPosition, error) {
	where := []string{"w.scope_hash = $1"}
	args := []any{workflowScopeHash(req.Scope)}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	if req.Name != "" {
		where = append(where, "w.name = "+arg(req.Name)+"::text")
	}
	// n is the column of the number of the position.
	n := "0::bigint"
	switch order {
	case state.WorkflowOrderStatus:
		n = "w.status::bigint"
		where = append(where, "w.status = "+arg(*status)+"::integer")
	case state.WorkflowOrderCreated:
		n = "w.created_at"
	case state.WorkflowOrderCompleted:
		n = "w.completed_at"
	}
	if order == state.WorkflowOrderCreated || order == state.WorkflowOrderCompleted {
		if len(req.Statuses) > 0 {
			where = append(where, "w.status = ANY("+arg(req.Statuses)+"::integer[])")
		}
		if after != nil {
			where = append(where, "("+n+", w.key) > ("+arg(after.N)+"::bigint, "+arg(after.Key)+"::text)")
		}
	} else if after != nil {
		where = append(where, "w.key > "+arg(after.Key)+"::text")
	}
	if req.CreatedFrom != nil {
		where = append(where, "w.created_at >= "+arg(state.WorkflowUnixNanos(*req.CreatedFrom))+"::bigint")
	}
	if req.CreatedTo != nil {
		where = append(where, "w.created_at < "+arg(state.WorkflowUnixNanos(*req.CreatedTo))+"::bigint")
	}
	if req.CompletedFrom != nil {
		where = append(where, "w.completed_at >= "+arg(state.WorkflowUnixNanos(*req.CompletedFrom))+"::bigint")
	}
	if req.CompletedTo != nil {
		where = append(where, "w.completed_at < "+arg(state.WorkflowUnixNanos(*req.CompletedTo))+"::bigint")
	}
	orderBy := "w.key"
	if order == state.WorkflowOrderCreated || order == state.WorkflowOrderCompleted {
		orderBy = n + ", w.key"
	}
	query := `SELECT ` + n + `, w.key
FROM ` + p.metadata.TableName(pgTableWorkflowIndex) + ` w
JOIN LATERAL (
  SELECT 1 FROM ` + p.metadata.TableName(pgTableState) + ` s
  WHERE s.key = w.key AND (s.expires_at IS NULL OR s.expires_at > now())
  LIMIT 1
) s ON true
WHERE ` + strings.Join(where, " AND ") + `
ORDER BY ` + orderBy
	if limit > 0 {
		query += " LIMIT " + arg(int64(limit))
	}

	rows, err := p.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []state.WorkflowPosition
	for rows.Next() {
		var r state.WorkflowPosition
		if err = rows.Scan(&r.N, &r.Key); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func workflowNanos(t *time.Time) *int64 {
	if t == nil {
		return nil
	}
	n := state.WorkflowUnixNanos(*t)
	return &n
}
