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
	"fmt"
	"math"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/dapr/components-contrib/state"
)

const (
	// wfField holds the workflow attributes of a document. The times are
	// Unix nanoseconds, so a range is exact; BSON dates keep milliseconds.
	wfField              = "_wf"
	wfScope              = wfField + ".scope"
	wfName               = wfField + ".name"
	wfStatus             = wfField + ".status"
	wfCreated            = wfField + ".created"
	wfCompleted          = wfField + ".completed"
	wfIndexName          = "dapr_workflow_list"
	wfKeyIndexName       = "dapr_workflow_list_key"
	wfCreatedIndexName   = "dapr_workflow_list_created"
	wfCompletedIndexName = "dapr_workflow_list_completed"
	// The name twins of the indexes above, for a request with a name.
	wfNameIndexName          = "dapr_workflow_list_name"
	wfNameKeyIndexName       = "dapr_workflow_list_name_key"
	wfNameCreatedIndexName   = "dapr_workflow_list_name_created"
	wfNameCompletedIndexName = "dapr_workflow_list_name_completed"
	wfIndexRetryWait         = 30 * time.Second
)

func workflowDoc(a *state.WorkflowAttributes) bson.D {
	return bson.D{
		// The update is a pipeline, where a string that starts with $ is an
		// expression. $literal keeps the scope and the name as they are.
		{Key: "scope", Value: bson.D{{Key: "$literal", Value: a.Scope}}},
		{Key: "name", Value: bson.D{{Key: "$literal", Value: a.Name}}},
		{Key: "status", Value: a.Status},
		{Key: "created", Value: unixNanos(a.CreatedAt)},
		{Key: "completed", Value: unixNanos(a.CompletedAt)},
	}
}

func unixNanos(t *time.Time) any {
	if t == nil {
		return nil
	}
	return state.WorkflowUnixNanos(*t)
}

// ensureWorkflowIndex starts the build of the indexes of ListWorkflows in the
// background, once per instance, and returns at once. Init does not start it:
// on a large collection the build reads every document, so it runs only once
// someone lists workflows. Until the indexes exist, ListWorkflows returns
// state.ErrWorkflowListNotReady, or the error of the last build when it
// failed. A request that finds an index missing asks for a new build through
// wfIndexRebuild. After Close it starts nothing and returns false.
func (m *MongoDB) ensureWorkflowIndex() bool {
	m.wfIndexMu.Lock()
	defer m.wfIndexMu.Unlock()
	if m.wfIndexClosed {
		return false
	}
	if m.wfIndexStarted {
		return true
	}
	m.wfIndexStarted = true
	ctx, cancel := context.WithCancel(context.Background())
	m.wfIndexCancel = cancel
	done := make(chan struct{})
	m.wfIndexDone = done
	rebuild := m.wfIndexRebuild
	create := m.wfIndexCreate
	if create == nil {
		create = func(ctx context.Context, models []mongo.IndexModel) error {
			_, err := m.collection.Indexes().CreateMany(ctx, models)
			return err
		}
	}
	retryWait := m.wfIndexRetryWait
	if retryWait == 0 {
		retryWait = wfIndexRetryWait
	}
	partial := bson.D{{Key: wfScope, Value: bson.D{{Key: "$exists", Value: true}}}}
	// workflowDoc stores an unset completed time as null. The index of the
	// completed order holds the documents whose completed time is a number.
	partialCompleted := bson.D{partial[0], wfCompletedIsSet}
	models := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: wfScope, Value: 1}, {Key: wfStatus, Value: 1}, {Key: id, Value: 1}},
			Options: options.Index().SetName(wfIndexName).SetPartialFilterExpression(partial),
		},
		{
			Keys:    bson.D{{Key: wfScope, Value: 1}, {Key: id, Value: 1}},
			Options: options.Index().SetName(wfKeyIndexName).SetPartialFilterExpression(partial),
		},
		{
			Keys:    bson.D{{Key: wfScope, Value: 1}, {Key: wfCreated, Value: 1}, {Key: id, Value: 1}, {Key: wfStatus, Value: 1}},
			Options: options.Index().SetName(wfCreatedIndexName).SetPartialFilterExpression(partial),
		},
		{
			Keys:    bson.D{{Key: wfScope, Value: 1}, {Key: wfCompleted, Value: 1}, {Key: id, Value: 1}, {Key: wfStatus, Value: 1}},
			Options: options.Index().SetName(wfCompletedIndexName).SetPartialFilterExpression(partialCompleted),
		},
		{
			Keys:    bson.D{{Key: wfScope, Value: 1}, {Key: wfName, Value: 1}, {Key: wfStatus, Value: 1}, {Key: id, Value: 1}},
			Options: options.Index().SetName(wfNameIndexName).SetPartialFilterExpression(partial),
		},
		{
			Keys:    bson.D{{Key: wfScope, Value: 1}, {Key: wfName, Value: 1}, {Key: id, Value: 1}},
			Options: options.Index().SetName(wfNameKeyIndexName).SetPartialFilterExpression(partial),
		},
		{
			Keys:    bson.D{{Key: wfScope, Value: 1}, {Key: wfName, Value: 1}, {Key: wfCreated, Value: 1}, {Key: id, Value: 1}, {Key: wfStatus, Value: 1}},
			Options: options.Index().SetName(wfNameCreatedIndexName).SetPartialFilterExpression(partial),
		},
		{
			Keys:    bson.D{{Key: wfScope, Value: 1}, {Key: wfName, Value: 1}, {Key: wfCompleted, Value: 1}, {Key: id, Value: 1}, {Key: wfStatus, Value: 1}},
			Options: options.Index().SetName(wfNameCompletedIndexName).SetPartialFilterExpression(partialCompleted),
		},
	}
	go func() {
		defer close(done)
		for {
			err := create(ctx, models)
			if err == nil {
				m.wfIndexErr.Store(nil)
				m.wfIndexReady.Store(true)
				select {
				case <-ctx.Done():
					return
				case <-rebuild:
					continue
				}
			}
			if ctx.Err() != nil {
				return
			}
			m.wfIndexErr.Store(&err)
			m.logger.Warnf("Failed to create the workflow list indexes, retrying in %s: %v", retryWait, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(retryWait):
			}
		}
	}()
	return true
}

// stopWorkflowIndex stops the build, waits for it to exit, and keeps any
// later ListWorkflows from starting another.
func (m *MongoDB) stopWorkflowIndex() {
	m.wfIndexMu.Lock()
	m.wfIndexClosed = true
	cancel, done := m.wfIndexCancel, m.wfIndexDone
	m.wfIndexMu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// workflowIndexMissing handles a query that failed because an index of
// ListWorkflows is missing: someone dropped it. The query fails with
// BadValue (2) about the hint, or with QueryPlanKilled (175) when the index
// is dropped while the cursor is open. It asks for a new build, and
// the caller tries again later.
func (m *MongoDB) workflowIndexMissing(err error) bool {
	var se mongo.ServerError
	if !errors.As(err, &se) {
		return false
	}
	if killed, badHint := se.HasErrorCode(175), se.HasErrorCode(2) && strings.Contains(err.Error(), "hint"); !killed && !badHint {
		return false
	}
	m.wfIndexReady.Store(false)
	select {
	case m.wfIndexRebuild <- struct{}{}:
	default:
	}
	return true
}

// wfCompletedIsSet selects the documents whose completed time is set: the
// partial filter of the index of the completed order. A query on that index
// has it too, so that MongoDB can use the index.
var wfCompletedIsSet = bson.E{Key: wfCompleted, Value: bson.D{{Key: "$type", Value: "long"}}}

type workflowRow struct {
	Key string `bson:"_id"`
	WF  struct {
		Status    int32 `bson:"status"`
		Created   int64 `bson:"created"`
		Completed int64 `bson:"completed"`
	} `bson:"_wf"`
}

// position returns the position of r in order.
func (r workflowRow) position(order state.WorkflowOrder) state.WorkflowPosition {
	p := state.WorkflowPosition{Key: r.Key}
	switch order {
	case state.WorkflowOrderStatus:
		p.N = int64(r.WF.Status)
	case state.WorkflowOrderCreated:
		p.N = r.WF.Created
	case state.WorkflowOrderCompleted:
		p.N = r.WF.Completed
	}
	return p
}

// ListWorkflows implements state.WorkflowLister on the indexes
// (_wf.scope, _wf.created, _id, _wf.status) and
// (_wf.scope, _wf.completed, _id, _wf.status) for a request with a time
// bound, (_wf.scope, _wf.status, _id) for a request with statuses only, and
// (_wf.scope, _id) for a request without either. A request with a name uses
// the twin of the index with _wf.name after _wf.scope. Each query reads the
// index in its order, one status at a time in the status order, and stops
// after the page. A request with a time bound and statuses reads the index entries
// of the time range until the page is full: the status is the last key of
// the time indexes, so the entries of other statuses are skipped in the
// index, without reading their documents. A request with a created bound and
// a completed bound reads the documents of the created range until the page
// is full: the created index does not hold the completed time.
func (m *MongoDB) ListWorkflows(ctx context.Context, req *state.ListWorkflowsRequest) (*state.ListWorkflowsResponse, error) {
	order, after, err := req.Start()
	if err != nil {
		return nil, err
	}
	if !m.wfIndexReady.Load() {
		if !m.ensureWorkflowIndex() {
			return nil, errors.New("the state store is closed")
		}
		if buildErr := m.wfIndexErr.Load(); buildErr != nil {
			return nil, fmt.Errorf("%w: the indexes cannot be built: %w", state.ErrWorkflowListNotReady, *buildErr)
		}
		return nil, state.ErrWorkflowListNotReady
	}

	qctx, cancel := context.WithTimeout(ctx, m.operationTimeout)
	defer cancel()

	// want is one more row than the page: a row past the page means that
	// more rows follow. The cap keeps it positive on a 32-bit int.
	want := 0
	if req.PageSize > 0 {
		want = int(min(req.PageSize, math.MaxInt32-1)) + 1
	}
	var (
		rows     []workflowRow
		statuses []int32
	)
	if order == state.WorkflowOrderStatus {
		statuses = req.SortedStatuses()
	} else {
		got, err := m.findWorkflowRows(qctx, req, order, nil, afterFilter(order, after), want)
		if err != nil {
			return nil, err
		}
		rows = got
	}
	for _, st := range statuses {
		if after != nil && int64(st) < after.N {
			continue
		}
		var from bson.D
		if after != nil && int64(st) == after.N {
			from = afterFilter(order, after)
		}
		got, err := m.findWorkflowRows(qctx, req, order, &st, from, want-len(rows))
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
		tok := order.Token(rows[len(rows)-1].position(order))
		resp.ContinuationToken = &tok
	}
	for _, r := range rows {
		resp.Keys = append(resp.Keys, r.Key)
	}
	return resp, nil
}

// afterFilter returns the filter of the rows after the position after in
// order, nil when after is nil. In a time order it is time >= t and
// (time > t or _id > key): the first part bounds the index scan, the second
// skips the rows of time t up to key.
func afterFilter(order state.WorkflowOrder, after *state.WorkflowPosition) bson.D {
	if after == nil {
		return nil
	}
	field := wfCreated
	switch order {
	case state.WorkflowOrderKey, state.WorkflowOrderStatus:
		return bson.D{{Key: id, Value: bson.D{{Key: "$gt", Value: after.Key}}}}
	case state.WorkflowOrderCompleted:
		field = wfCompleted
	}
	return bson.D{
		{Key: field, Value: bson.D{{Key: "$gte", Value: after.N}}},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: field, Value: bson.D{{Key: "$gt", Value: after.N}}}},
			bson.D{{Key: id, Value: bson.D{{Key: "$gt", Value: after.Key}}}},
		}},
	}
}

// findWorkflowRows reads up to limit rows (0: no limit) that match after, in
// order: of one status in key order in the status order, else of the
// statuses of req, in (time, key) order in a time order or in key order in
// the key order.
func (m *MongoDB) findWorkflowRows(ctx context.Context, req *state.ListWorkflowsRequest, order state.WorkflowOrder, status *int32, after bson.D, limit int) ([]workflowRow, error) {
	and := bson.A{bson.D{{Key: wfScope, Value: req.Scope}}, getFilterTTL()}
	sort := bson.D{{Key: id, Value: 1}}
	hint, nameHint := wfKeyIndexName, wfNameKeyIndexName
	switch order {
	case state.WorkflowOrderStatus:
		and = append(and, bson.D{{Key: wfStatus, Value: *status}})
		sort = bson.D{{Key: wfStatus, Value: 1}, {Key: id, Value: 1}}
		hint, nameHint = wfIndexName, wfNameIndexName
	case state.WorkflowOrderCreated:
		sort = bson.D{{Key: wfCreated, Value: 1}, {Key: id, Value: 1}}
		hint, nameHint = wfCreatedIndexName, wfNameCreatedIndexName
	case state.WorkflowOrderCompleted:
		and = append(and, bson.D{wfCompletedIsSet})
		sort = bson.D{{Key: wfCompleted, Value: 1}, {Key: id, Value: 1}}
		hint, nameHint = wfCompletedIndexName, wfNameCompletedIndexName
	}
	if req.Name != "" {
		and = append(and, bson.D{{Key: wfName, Value: req.Name}})
		hint = nameHint
	}
	if status == nil && len(req.Statuses) > 0 {
		and = append(and, bson.D{{Key: wfStatus, Value: bson.D{{Key: "$in", Value: req.Statuses}}}})
	}
	if after != nil {
		and = append(and, after)
	}
	and = appendRange(and, wfCreated, req.CreatedFrom, req.CreatedTo)
	and = appendRange(and, wfCompleted, req.CompletedFrom, req.CompletedTo)

	opts := options.Find().
		SetSort(sort).
		SetProjection(bson.D{{Key: id, Value: 1}, {Key: wfStatus, Value: 1}, {Key: wfCreated, Value: 1}, {Key: wfCompleted, Value: 1}}).
		SetHint(hint)
	if limit > 0 && limit <= math.MaxInt32 {
		opts.SetBatchSize(int32(limit))
	}
	cur, err := m.collection.Find(ctx, bson.D{{Key: "$and", Value: and}}, opts)
	if err != nil {
		if m.workflowIndexMissing(err) {
			return nil, state.ErrWorkflowListNotReady
		}
		return nil, fmt.Errorf("failed to list workflows: %w", err)
	}
	defer cur.Close(ctx)
	var rows []workflowRow
	for (limit <= 0 || len(rows) < limit) && cur.Next(ctx) {
		var row workflowRow
		if err = cur.Decode(&row); err != nil {
			return nil, fmt.Errorf("failed to decode a workflow row: %w", err)
		}
		// The status is the last key of the time indexes, so a status change
		// while the cursor reads moves the row's entry just after its old one,
		// and the cursor can return the row again, next to its first copy.
		if n := len(rows); n > 0 && rows[n-1].Key == row.Key {
			continue
		}
		rows = append(rows, row)
	}
	if err = cur.Err(); err != nil {
		if m.workflowIndexMissing(err) {
			return nil, state.ErrWorkflowListNotReady
		}
		return nil, fmt.Errorf("failed to list workflows: %w", err)
	}
	return rows, nil
}

// appendRange adds [from, to) on field. A bound excludes an unset time: a
// number comparison does not match null.
func appendRange(and bson.A, field string, from, to *time.Time) bson.A {
	if from != nil {
		and = append(and, bson.D{{Key: field, Value: bson.D{{Key: "$gte", Value: state.WorkflowUnixNanos(*from)}}}})
	}
	if to != nil {
		and = append(and, bson.D{{Key: field, Value: bson.D{{Key: "$lt", Value: state.WorkflowUnixNanos(*to)}}}})
	}
	return and
}
