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

// Package workflowtest holds the contract tests of state.WorkflowLister. Each
// store that implements the interface runs Run against a live instance.
package workflowtest

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/state"
	"github.com/dapr/kit/ptr"
)

// Store is a state store that implements state.WorkflowLister.
type Store interface {
	state.Store
	state.TransactionalStore
	state.WorkflowLister
}

const (
	running   = 0
	completed = 1
	failed    = 3
	suspended = 7
)

var base = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func at(sec int) *time.Time { return ptr.Of(base.Add(time.Duration(sec) * time.Second)) }

type instance struct {
	key       string
	name      string
	status    int32
	created   *time.Time
	completed *time.Time
}

func (i instance) attrs(scope string) *state.WorkflowAttributes {
	return &state.WorkflowAttributes{Scope: scope, Name: i.name, Status: i.status, CreatedAt: i.created, CompletedAt: i.completed}
}

func metadataOf(scope string, i instance) map[string]string {
	md := map[string]string{
		state.WorkflowMetadataScope:  scope,
		state.WorkflowMetadataStatus: strconv.Itoa(int(i.status)),
	}
	if i.name != "" {
		md[state.WorkflowMetadataName] = i.name
	}
	if i.created != nil {
		md[state.WorkflowMetadataCreatedAt] = i.created.Format(time.RFC3339Nano)
	}
	if i.completed != nil {
		md[state.WorkflowMetadataCompletedAt] = i.completed.Format(time.RFC3339Nano)
	}
	return md
}

// save writes the metadata row of i with its attributes, and a history row
// without, in one transaction, as the Dapr runtime does.
func save(t *testing.T, s Store, scope string, i instance) {
	t.Helper()
	require.NoError(t, s.Multi(t.Context(), &state.TransactionalStateRequest{
		Operations: []state.TransactionalStateOperation{
			state.SetRequest{Key: i.key, Value: []byte("meta-" + i.key), Metadata: metadataOf(scope, i)},
			state.SetRequest{Key: i.key + "-history", Value: []byte("h")},
		},
	}))
}

// newScope returns a scope, unique to the test, twice: as the scope and as
// the key prefix of the instances, which is the same string.
func newScope() (string, string) {
	id := uuid.NewString()[:8]
	p := "app" + id + "||dapr.internal.ns.app" + id + ".workflow||"
	return p, p
}

// fixture writes instances with every shape the contract covers. The names
// cycle apart from the statuses, and some instances have the empty name.
func fixture(t *testing.T, s Store, scope, prefix string) []instance {
	t.Helper()
	insts := make([]instance, 0, 29)
	names := []string{"", "order", "payment"}
	for n := range 24 {
		in := instance{key: fmt.Sprintf("%sinst-%02d||metadata", prefix, n), name: names[n%3], created: at(n)}
		switch n % 4 {
		case 0:
			in.status = running
		case 1:
			in.status = completed
			in.completed = at(n + 100)
		case 2:
			in.status = failed
			in.completed = at(n + 200)
		case 3:
			in.status = suspended
		}
		insts = append(insts, in)
	}
	// A completed instance without a completed time, one without a created
	// time, one with a time before 1970, and two created inside the same
	// microsecond.
	insts = append(insts,
		instance{key: prefix + "inst-n1||metadata", name: "order", status: running, created: ptr.Of(base.Add(300*time.Second + 1100))},
		instance{key: prefix + "inst-n2||metadata", name: "order", status: running, created: ptr.Of(base.Add(300*time.Second + 1700))},
		instance{key: prefix + "inst-x1||metadata", name: "payment", status: completed, created: at(50)},
		instance{key: prefix + "inst-x2||metadata", status: running},
		instance{key: prefix + "inst-x3||metadata", name: "order", status: failed, created: ptr.Of(time.Unix(-100, 0).UTC()), completed: ptr.Of(time.Unix(0, 0).UTC())},
	)
	for _, in := range insts {
		save(t, s, scope, in)
	}
	return insts
}

// expected returns the keys of insts that req selects, in the contract order.
func expected(req *state.ListWorkflowsRequest, scope string, insts []instance) []string {
	var rows []state.WorkflowPosition
	for _, in := range insts {
		if !req.Matches(in.attrs(scope)) {
			continue
		}
		r := state.WorkflowPosition{Key: in.key}
		switch req.Order() {
		case state.WorkflowOrderStatus:
			r.N = int64(in.status)
		case state.WorkflowOrderCreated:
			r.N = state.WorkflowUnixNanos(*in.created)
		case state.WorkflowOrderCompleted:
			r.N = state.WorkflowUnixNanos(*in.completed)
		}
		rows = append(rows, r)
	}
	slices.SortFunc(rows, func(a, b state.WorkflowPosition) int {
		return cmp.Or(cmp.Compare(a.N, b.N), strings.Compare(a.Key, b.Key))
	})
	keys := make([]string, 0, len(rows))
	for _, r := range rows {
		keys = append(keys, r.Key)
	}
	return keys
}

// walk lists every page of req and returns the keys in order.
func walk(t *testing.T, s Store, req state.ListWorkflowsRequest, between func(page int)) []string {
	t.Helper()
	keys := []string{}
	for page := 0; ; page++ {
		resp, err := s.ListWorkflows(t.Context(), &req)
		require.NoError(t, err)
		keys = append(keys, resp.Keys...)
		if req.PageSize > 0 {
			require.LessOrEqual(t, len(resp.Keys), int(req.PageSize))
		}
		if resp.ContinuationToken == nil {
			return keys
		}
		require.Less(t, page, 1000, "the walk does not end")
		req.ContinuationToken = resp.ContinuationToken
		if between != nil {
			between(page)
		}
	}
}

// Run runs the contract tests of state.WorkflowLister against s.
func Run(t *testing.T, s Store) {
	t.Run("filters", func(t *testing.T) {
		scope, prefix := newScope()
		insts := fixture(t, s, scope, prefix)
		for name, req := range map[string]state.ListWorkflowsRequest{
			"no filter":               {},
			"one status":              {Statuses: []int32{running}},
			"statuses, repeated":      {Statuses: []int32{suspended, completed, suspended}},
			"created range":           {CreatedFrom: at(5), CreatedTo: at(15)},
			"created to only":         {CreatedTo: at(3)},
			"completed range":         {CompletedFrom: at(105), CompletedTo: at(210)},
			"completed from only":     {Statuses: []int32{completed, failed}, CompletedFrom: at(0)},
			"completed to epoch":      {CompletedTo: ptr.Of(time.Unix(1, 0))},
			"completed to only":       {CompletedTo: at(1000)},
			"statuses and created":    {Statuses: []int32{suspended, running}, CreatedFrom: at(2), CreatedTo: at(301)},
			"statuses and completed":  {Statuses: []int32{failed}, CompletedTo: at(1000)},
			"status and range":        {Statuses: []int32{failed}, CreatedFrom: at(0), CreatedTo: at(20)},
			"empty range":             {CreatedFrom: at(10), CreatedTo: at(5)},
			"unknown status":          {Statuses: []int32{6}},
			"inside a microsecond":    {CreatedFrom: ptr.Of(base.Add(300*time.Second + 1500)), CreatedTo: ptr.Of(base.Add(300*time.Second + 1800))},
			"to inside a microsecond": {Statuses: []int32{running}, CreatedFrom: at(300), CreatedTo: ptr.Of(base.Add(300*time.Second + 1500))},
			"far bounds":              {CreatedFrom: ptr.Of(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)), CreatedTo: ptr.Of(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC))},
			"bound after 2262":        {CreatedFrom: ptr.Of(time.Date(2263, 1, 1, 0, 0, 0, 0, time.UTC))},
			"name":                    {Name: "order"},
			"name and statuses":       {Name: "order", Statuses: []int32{suspended, running, completed}},
			"name and created":        {Name: "order", CreatedFrom: at(2), CreatedTo: at(301)},
			"name and completed":      {Name: "payment", CompletedTo: at(1000)},
			"name, statuses, created": {Name: "order", Statuses: []int32{running}, CreatedFrom: at(0)},
			"name, both time bounds":  {Name: "payment", CreatedFrom: at(0), CompletedFrom: at(100)},
			"name in a microsecond":   {Name: "order", CreatedFrom: ptr.Of(base.Add(300*time.Second + 1500)), CreatedTo: ptr.Of(base.Add(300*time.Second + 1800))},
			"unknown name":            {Name: "refund"},
			"unknown name, statuses":  {Name: "refund", Statuses: []int32{running}},
		} {
			req.Scope = scope
			want := expected(&req, scope, insts)
			for _, size := range []uint32{0, 1, 4, 100} {
				req.PageSize = size
				assert.Equal(t, want, walk(t, s, req, nil), "%s, page size %d", name, size)
			}
		}
	})

	t.Run("names", func(t *testing.T) {
		scope, prefix := newScope()
		a := instance{key: prefix + "a||metadata", name: "order", status: running, created: at(1)}
		b := instance{key: prefix + "b||metadata", status: running, created: at(2)}
		c := instance{key: prefix + "c||metadata", name: "payment", status: running, created: at(3)}
		for _, in := range []instance{a, b, c} {
			save(t, s, scope, in)
		}
		named := state.ListWorkflowsRequest{Scope: scope, Name: "order"}
		assert.Equal(t, []string{a.key}, walk(t, s, named, nil), "the empty name is not returned for a name")
		assert.Equal(t, []string{a.key, b.key, c.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope}, nil), "without a name every name is returned")

		// A set without attributes keeps the name.
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: a.key, Value: []byte("other")}))
		assert.Equal(t, []string{a.key}, walk(t, s, named, nil))

		// A set with a new name moves the row.
		a.name = "payment"
		save(t, s, scope, a)
		assert.Empty(t, walk(t, s, named, nil))
		assert.Equal(t, []string{a.key, c.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Name: "payment"}, nil))
	})

	t.Run("scopes are apart", func(t *testing.T) {
		scopeA, prefixA := newScope()
		scopeB, prefixB := newScope()
		save(t, s, scopeA, instance{key: prefixA + "a||metadata", status: running, created: at(1)})
		save(t, s, scopeB, instance{key: prefixB + "b||metadata", status: running, created: at(1)})
		assert.Equal(t, []string{prefixA + "a||metadata"}, walk(t, s, state.ListWorkflowsRequest{Scope: scopeA}, nil))
	})

	t.Run("a set without attributes keeps them", func(t *testing.T) {
		scope, prefix := newScope()
		in := instance{key: prefix + "a||metadata", status: failed, created: at(1), completed: at(2)}
		save(t, s, scope, in)
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: in.key, Value: []byte("other")}))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{failed}}, nil))
		require.NoError(t, s.Multi(t.Context(), &state.TransactionalStateRequest{
			Operations: []state.TransactionalStateOperation{state.SetRequest{Key: in.key, Value: []byte("other")}},
		}))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{failed}}, nil))
	})

	t.Run("attributes of a key outside the scope are not kept", func(t *testing.T) {
		scope, prefix := newScope()
		other, _ := newScope()
		save(t, s, scope, instance{key: other + "a||metadata", status: running, created: at(1)})
		save(t, s, scope, instance{key: "x" + prefix + "b||metadata", status: running, created: at(1)})
		assert.Empty(t, walk(t, s, state.ListWorkflowsRequest{Scope: scope}, nil))
	})

	t.Run("malformed attributes do not fail the save", func(t *testing.T) {
		scope, prefix := newScope()
		for i, md := range []map[string]string{
			{state.WorkflowMetadataScope: scope},
			{state.WorkflowMetadataScope: scope, state.WorkflowMetadataStatus: "running"},
			{state.WorkflowMetadataScope: scope, state.WorkflowMetadataStatus: "0", state.WorkflowMetadataCreatedAt: "yesterday"},
			{state.WorkflowMetadataScope: scope, state.WorkflowMetadataStatus: "0", state.WorkflowMetadataName: "a\x00b"},
			{state.WorkflowMetadataScope: scope, state.WorkflowMetadataStatus: "0", state.WorkflowMetadataName: "a\xffb"},
		} {
			key := fmt.Sprintf("%s%d||metadata", prefix, i)
			require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: key, Value: []byte("v"), Metadata: md}))
			require.NoError(t, s.Multi(t.Context(), &state.TransactionalStateRequest{
				Operations: []state.TransactionalStateOperation{state.SetRequest{Key: key, Value: []byte("v"), Metadata: md}},
			}))
		}
		assert.Empty(t, walk(t, s, state.ListWorkflowsRequest{Scope: scope}, nil))
	})

	// A store whose update is an expression language (MongoDB) keeps a name
	// that looks like an expression as it is.
	t.Run("a name that starts with $ is kept as it is", func(t *testing.T) {
		scope, prefix := newScope()
		a := instance{key: prefix + "a||metadata", name: "$$x", status: running, created: at(1)}
		b := instance{key: prefix + "b||metadata", name: "$value", status: running, created: at(1)}
		save(t, s, scope, a)
		save(t, s, scope, b)
		// Again, now that the row has a value.
		save(t, s, scope, b)
		assert.Equal(t, []string{a.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Name: "$$x"}, nil))
		assert.Equal(t, []string{b.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Name: "$value"}, nil))
	})

	t.Run("a first write writes the attributes on a new key", func(t *testing.T) {
		scope, prefix := newScope()
		in := instance{key: prefix + "a||metadata", status: running, created: at(1)}
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{
			Key: in.key, Value: []byte("m"), Metadata: metadataOf(scope, in),
			Options: state.SetStateOption{Concurrency: state.FirstWrite},
		}))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{running}}, nil))
	})

	t.Run("a failed first write keeps the attributes", func(t *testing.T) {
		scope, prefix := newScope()
		in := instance{key: prefix + "a||metadata", status: running, created: at(1)}
		save(t, s, scope, in)
		changed := in
		changed.status, changed.completed = completed, at(9)
		require.Error(t, s.Set(t.Context(), &state.SetRequest{
			Key: in.key, Value: []byte("m2"), Metadata: metadataOf(scope, changed),
			Options: state.SetStateOption{Concurrency: state.FirstWrite},
		}))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{running}}, nil))
		assert.Empty(t, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{completed}}, nil))
	})

	t.Run("a single set writes the attributes", func(t *testing.T) {
		scope, prefix := newScope()
		in := instance{key: prefix + "a||metadata", status: completed, created: at(1), completed: at(2)}
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: in.key, Value: []byte("m"), Metadata: metadataOf(scope, in)}))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{completed}}, nil))
	})

	t.Run("a save with an etag writes the attributes", func(t *testing.T) {
		scope, prefix := newScope()
		in := instance{key: prefix + "a||metadata", status: running, created: at(1)}
		save(t, s, scope, in)
		got, err := s.Get(t.Context(), &state.GetRequest{Key: in.key})
		require.NoError(t, err)
		require.NotNil(t, got.ETag)
		in.status, in.completed = completed, at(9)
		require.NoError(t, s.Multi(t.Context(), &state.TransactionalStateRequest{
			Operations: []state.TransactionalStateOperation{
				state.SetRequest{Key: in.key, Value: []byte("m2"), ETag: got.ETag, Metadata: metadataOf(scope, in)},
			},
		}))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{completed}}, nil))

		// A stale etag writes neither the row nor the attributes.
		stale := in
		stale.status = failed
		err = s.Multi(t.Context(), &state.TransactionalStateRequest{
			Operations: []state.TransactionalStateOperation{
				state.SetRequest{Key: in.key, Value: []byte("m3"), ETag: got.ETag, Metadata: metadataOf(scope, stale)},
			},
		})
		require.Error(t, err)
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{completed}}, nil))
		after, err := s.Get(t.Context(), &state.GetRequest{Key: in.key})
		require.NoError(t, err)
		assert.Equal(t, "m2", string(after.Data), "the row keeps its value")
	})

	t.Run("a status change moves the row", func(t *testing.T) {
		scope, prefix := newScope()
		in := instance{key: prefix + "a||metadata", status: running, created: at(1)}
		save(t, s, scope, in)
		in.status, in.completed = completed, at(9)
		save(t, s, scope, in)
		assert.Empty(t, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{running}}, nil))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{completed}, CompletedFrom: at(9)}, nil))

		// Back to running: the completed time is cleared.
		in.status, in.completed = running, nil
		save(t, s, scope, in)
		assert.Empty(t, walk(t, s, state.ListWorkflowsRequest{Scope: scope, CompletedFrom: at(0)}, nil))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{running}}, nil))
	})

	t.Run("deletes remove the row", func(t *testing.T) {
		scope, prefix := newScope()
		a := instance{key: prefix + "a||metadata", status: running, created: at(1)}
		b := instance{key: prefix + "b||metadata", status: running, created: at(1)}
		save(t, s, scope, a)
		save(t, s, scope, b)
		require.NoError(t, s.Multi(t.Context(), &state.TransactionalStateRequest{
			Operations: []state.TransactionalStateOperation{
				state.DeleteRequest{Key: a.key},
				state.DeleteRequest{Key: a.key + "-history"},
			},
		}))
		require.NoError(t, s.Delete(t.Context(), &state.DeleteRequest{Key: b.key}))
		assert.Empty(t, walk(t, s, state.ListWorkflowsRequest{Scope: scope}, nil))

		// The key can be used again.
		save(t, s, scope, a)
		assert.Equal(t, []string{a.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope}, nil))
	})

	t.Run("a failed transaction writes no attributes", func(t *testing.T) {
		scope, prefix := newScope()
		in := instance{key: prefix + "a||metadata", status: running, created: at(1)}
		save(t, s, scope, in)
		// The second operation fails: a wrong ETag on a row that exists.
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: in.key + "-history", Value: []byte("h")}))
		changed := in
		changed.status = completed
		err := s.Multi(t.Context(), &state.TransactionalStateRequest{
			Operations: []state.TransactionalStateOperation{
				state.SetRequest{Key: in.key, Value: []byte("m2"), Metadata: metadataOf(scope, changed)},
				state.SetRequest{Key: in.key + "-history", Value: []byte("h2"), ETag: ptr.Of(uuid.NewString())},
			},
		})
		require.Error(t, err)
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{running}}, nil))
		got, err := s.Get(t.Context(), &state.GetRequest{Key: in.key})
		require.NoError(t, err)
		assert.Equal(t, "meta-"+in.key, string(got.Data), "the row keeps its value")
	})

	t.Run("saves during a walk return each instance once", func(t *testing.T) {
		scope, prefix := newScope()
		insts := fixture(t, s, scope, prefix)
		req := state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{running, completed, failed, suspended}, PageSize: 3}
		want := expected(&req, scope, insts)
		got := walk(t, s, req, func(page int) {
			// Save every instance again with the same attributes, those
			// returned and those to come, in another order each page.
			for i := range insts {
				save(t, s, scope, insts[(i+page*7)%len(insts)])
			}
		})
		assert.Equal(t, want, got)
	})

	t.Run("a status change during a walk without statuses returns the instance once", func(t *testing.T) {
		for name, req := range map[string]state.ListWorkflowsRequest{
			"key order":     {},
			"created order": {CreatedFrom: at(0)},
		} {
			scope, prefix := newScope()
			insts := fixture(t, s, scope, prefix)
			req.Scope, req.PageSize = scope, 3
			want := expected(&req, scope, insts)
			got := walk(t, s, req, func(page int) {
				// Move every running instance to completed, and back.
				for i := range insts {
					in := &insts[i]
					switch in.status {
					case running:
						in.status, in.completed = completed, at(500)
					case completed:
						in.status, in.completed = running, nil
					}
					save(t, s, scope, *in)
				}
			})
			assert.Equal(t, want, got, name)
		}
	})

	// In a time order the statuses filter the rows: a row keeps its
	// position when its status changes. One that changes from one selected
	// status to another is returned once, unlike in the status order. One
	// that leaves the selected statuses before the walk reaches it is not
	// returned.
	t.Run("a status change during a time-ordered walk with statuses returns the instance once", func(t *testing.T) {
		scope, prefix := newScope()
		insts := fixture(t, s, scope, prefix)
		req := state.ListWorkflowsRequest{Scope: scope, Statuses: []int32{running, completed}, CreatedFrom: at(0), PageSize: 3}
		want := expected(&req, scope, insts)
		last := want[len(want)-1]
		want = want[:len(want)-1]
		got := walk(t, s, req, func(page int) {
			for i := range insts {
				in := &insts[i]
				switch {
				case in.key == last:
					in.status = suspended
				case in.status == running:
					in.status, in.completed = completed, at(500)
				case in.status == completed:
					in.status, in.completed = running, nil
				}
				save(t, s, scope, *in)
			}
		})
		assert.Equal(t, want, got)
	})

	t.Run("equal times are ordered by key across pages", func(t *testing.T) {
		scope, prefix := newScope()
		insts := make([]instance, 0, 9)
		insts = append(insts,
			instance{key: prefix + "z-early||metadata", status: completed, created: at(0), completed: at(10)},
			instance{key: prefix + "a-late||metadata", status: completed, created: at(2), completed: at(12)},
		)
		for i := range 7 {
			insts = append(insts, instance{key: fmt.Sprintf("%stie-%d||metadata", prefix, 6-i), status: completed, created: at(1), completed: at(11)})
		}
		for _, in := range insts {
			save(t, s, scope, in)
		}
		ties := make([]string, 0, 7)
		for i := range 7 {
			ties = append(ties, fmt.Sprintf("%stie-%d||metadata", prefix, i))
		}
		want := append(append([]string{insts[0].key}, ties...), insts[1].key)
		for _, req := range []state.ListWorkflowsRequest{
			{Scope: scope, CreatedFrom: at(0)},
			{Scope: scope, CompletedTo: at(100)},
			{Scope: scope, Statuses: []int32{completed}, CreatedTo: at(100)},
		} {
			for _, size := range []uint32{1, 2, 3, 4} {
				req.PageSize = size
				assert.Equal(t, want, walk(t, s, req, nil), "%c, page size %d", req.Order(), size)
			}
		}
	})

	// A row enters the completed order when its completed time is set. A
	// walk returns it when the time is after the position of the walk, and
	// misses it when the time is behind.
	t.Run("a completed time set during a completed walk", func(t *testing.T) {
		scope, prefix := newScope()
		insts := make([]instance, 0, 7)
		for i := range 5 {
			insts = append(insts, instance{key: fmt.Sprintf("%sdone-%d||metadata", prefix, i), status: completed, created: at(i), completed: at(10 + i)})
		}
		ahead := instance{key: prefix + "ahead||metadata", status: running, created: at(1)}
		behind := instance{key: prefix + "behind||metadata", status: running, created: at(1)}
		insts = append(insts, ahead, behind)
		for _, in := range insts {
			save(t, s, scope, in)
		}
		req := state.ListWorkflowsRequest{Scope: scope, CompletedFrom: at(0), CompletedTo: at(100), PageSize: 2}
		got := walk(t, s, req, func(page int) {
			if page == 0 {
				ahead.status, ahead.completed = completed, at(50)
				behind.status, behind.completed = completed, at(5)
				save(t, s, scope, ahead)
				save(t, s, scope, behind)
			}
		})
		want := []string{insts[0].key, insts[1].key, insts[2].key, insts[3].key, insts[4].key, ahead.key}
		assert.Equal(t, want, got)
	})

	t.Run("expired rows are not returned", func(t *testing.T) {
		scope, prefix := newScope()
		in := instance{key: prefix + "a||metadata", status: running, created: at(1)}
		md := metadataOf(scope, in)
		md["ttlInSeconds"] = "3"
		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: in.key, Value: []byte("m"), Metadata: md}))
		assert.Equal(t, []string{in.key}, walk(t, s, state.ListWorkflowsRequest{Scope: scope}, nil), "visible before it expires")
		assert.Eventually(t, func() bool {
			resp, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope})
			return err == nil && len(resp.Keys) == 0
		}, 10*time.Second, 250*time.Millisecond)
	})

	// The stores clamp a bound outside the range of int64 nanoseconds to its
	// ends. A row next to an end still compares with such a bound as the times
	// do: [from, to).
	t.Run("bounds past the ends of the time range", func(t *testing.T) {
		scope, prefix := newScope()
		low := instance{key: prefix + "low||metadata", status: completed, created: ptr.Of(time.Unix(0, math.MinInt64+1).UTC()), completed: ptr.Of(time.Unix(0, math.MinInt64+1).UTC())}
		high := instance{key: prefix + "high||metadata", status: completed, created: ptr.Of(time.Unix(0, math.MaxInt64-1).UTC()), completed: ptr.Of(time.Unix(0, math.MaxInt64-1).UTC())}
		save(t, s, scope, low)
		save(t, s, scope, high)
		past := ptr.Of(time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC))
		future := ptr.Of(time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC))
		for _, tc := range []struct {
			req  state.ListWorkflowsRequest
			want []string
		}{
			{state.ListWorkflowsRequest{CreatedFrom: past}, []string{low.key, high.key}},
			{state.ListWorkflowsRequest{CreatedTo: future}, []string{low.key, high.key}},
			{state.ListWorkflowsRequest{CreatedFrom: future}, []string{}},
			{state.ListWorkflowsRequest{CreatedTo: past}, []string{}},
			{state.ListWorkflowsRequest{CompletedFrom: past}, []string{low.key, high.key}},
			{state.ListWorkflowsRequest{CompletedTo: future}, []string{low.key, high.key}},
			{state.ListWorkflowsRequest{CompletedFrom: future}, []string{}},
			{state.ListWorkflowsRequest{CompletedTo: past}, []string{}},
		} {
			tc.req.Scope = scope
			assert.Equal(t, tc.want, walk(t, s, tc.req, nil), "%+v", tc.req)
		}
	})

	// On a 32-bit int, a page size of 2^31 or more is negative as an int.
	t.Run("a page size past the int32 range", func(t *testing.T) {
		scope, prefix := newScope()
		a := instance{key: prefix + "a||metadata", status: running, created: at(1)}
		b := instance{key: prefix + "b||metadata", status: running, created: at(2)}
		save(t, s, scope, a)
		save(t, s, scope, b)
		for _, req := range []state.ListWorkflowsRequest{
			{Scope: scope},
			{Scope: scope, Statuses: []int32{running}},
			{Scope: scope, CreatedFrom: at(0)},
		} {
			req.PageSize = math.MaxUint32
			resp, err := s.ListWorkflows(t.Context(), &req)
			require.NoError(t, err)
			assert.Equal(t, []string{a.key, b.key}, resp.Keys)
			assert.Nil(t, resp.ContinuationToken)
		}
	})

	t.Run("invalid requests", func(t *testing.T) {
		_, err := s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{})
		require.Error(t, err, "no scope")
		scope, _ := newScope()
		_, err = s.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: scope, ContinuationToken: ptr.Of("not a token")})
		require.Error(t, err)
	})

	t.Run("a token of another order is invalid", func(t *testing.T) {
		scope, prefix := newScope()
		for i := range 3 {
			save(t, s, scope, instance{key: fmt.Sprintf("%s%d||metadata", prefix, i), status: completed, created: at(i), completed: at(i)})
		}
		reqs := []state.ListWorkflowsRequest{
			{Scope: scope},
			{Scope: scope, Statuses: []int32{completed}},
			{Scope: scope, CreatedFrom: at(0)},
			{Scope: scope, CompletedFrom: at(0)},
		}
		for _, from := range reqs {
			from.PageSize = 1
			resp, err := s.ListWorkflows(t.Context(), &from)
			require.NoError(t, err)
			require.NotNil(t, resp.ContinuationToken)
			for _, to := range reqs {
				to.ContinuationToken = resp.ContinuationToken
				_, err = s.ListWorkflows(t.Context(), &to)
				if from.Order() == to.Order() {
					require.NoError(t, err)
				} else {
					require.Error(t, err, "a token of %c in %c", from.Order(), to.Order())
				}
			}
		}
	})
}
