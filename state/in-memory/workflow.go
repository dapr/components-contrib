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
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/dapr/components-contrib/state"
)

// ListWorkflows implements state.WorkflowLister with a scan of the items.
func (store *InMemoryStore) ListWorkflows(_ context.Context, req *state.ListWorkflowsRequest) (*state.ListWorkflowsResponse, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	order := req.Order()
	var after *state.WorkflowPosition
	if req.ContinuationToken != nil && *req.ContinuationToken != "" {
		var err error
		if after, err = order.ParseToken(*req.ContinuationToken); err != nil {
			return nil, err
		}
	}

	store.lock.RLock()
	now := store.clock.Now()
	var rows []state.WorkflowPosition
	for key, item := range store.items {
		if item.wf == nil || item.wf.Scope != req.Scope || item.isExpired(now) || !req.Matches(item.wf) {
			continue
		}
		r := state.WorkflowPosition{Key: key}
		switch order {
		case state.WorkflowOrderStatus:
			r.N = int64(item.wf.Status)
		case state.WorkflowOrderCreated:
			// A created bound excludes an unset created time.
			r.N = state.WorkflowUnixNanos(*item.wf.CreatedAt)
		case state.WorkflowOrderCompleted:
			r.N = state.WorkflowUnixNanos(*item.wf.CompletedAt)
		}
		if after != nil && compareWorkflowRows(r, *after) <= 0 {
			continue
		}
		rows = append(rows, r)
	}
	store.lock.RUnlock()

	slices.SortFunc(rows, compareWorkflowRows)
	resp := &state.ListWorkflowsResponse{}
	if req.PageSize > 0 && len(rows) > int(req.PageSize) {
		rows = rows[:req.PageSize]
		tok := order.Token(rows[len(rows)-1])
		resp.ContinuationToken = &tok
	}
	resp.Keys = make([]string, len(rows))
	for i, r := range rows {
		resp.Keys[i] = r.Key
	}
	return resp, nil
}

// compareWorkflowRows orders by the number of the order (status or time),
// then key. In the key order the number is zero, so it orders by key.
func compareWorkflowRows(a, b state.WorkflowPosition) int {
	return cmp.Or(cmp.Compare(a.N, b.N), strings.Compare(a.Key, b.Key))
}
