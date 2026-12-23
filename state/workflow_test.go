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

package state

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseWorkflowAttributes(t *testing.T) {
	const scope = "app||dapr.internal.default.app.workflow||"
	const key = scope + "wf1||metadata"
	created := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	completed := created.Add(time.Hour)
	nearMin := time.Unix(0, math.MinInt64+1).UTC()
	nearMax := time.Unix(0, math.MaxInt64-1).UTC()
	longName := strings.Repeat("n", WorkflowMaxNameLen)

	tests := map[string]struct {
		key  string
		md   map[string]string
		want *WorkflowAttributes
	}{
		"all attributes": {
			key: key,
			md: map[string]string{
				WorkflowMetadataScope:       scope,
				WorkflowMetadataStatus:      "1",
				WorkflowMetadataCreatedAt:   created.Format(time.RFC3339Nano),
				WorkflowMetadataCompletedAt: completed.Format(time.RFC3339Nano),
				WorkflowMetadataName:        "order",
			},
			want: &WorkflowAttributes{Scope: scope, Name: "order", Status: 1, CreatedAt: &created, CompletedAt: &completed},
		},
		"empty name": {
			key:  key,
			md:   map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "0", WorkflowMetadataName: ""},
			want: &WorkflowAttributes{Scope: scope, Status: 0},
		},
		"name at the maximum length": {
			key:  key,
			md:   map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "0", WorkflowMetadataName: longName},
			want: &WorkflowAttributes{Scope: scope, Name: longName, Status: 0},
		},
		"name too long": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "0", WorkflowMetadataName: longName + "n"},
		},
		"name with a NUL byte": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "0", WorkflowMetadataName: "a\x00b"},
		},
		"name with invalid UTF-8": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "0", WorkflowMetadataName: "a\xffb"},
		},
		"no times": {
			key:  key,
			md:   map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "0"},
			want: &WorkflowAttributes{Scope: scope, Status: 0},
		},
		"no metadata": {key: key, md: nil},
		"no scope": {
			key: key,
			md:  map[string]string{WorkflowMetadataStatus: "1"},
		},
		"key outside the scope": {
			key: "other||wf1||metadata",
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "1"},
		},
		"missing status": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope},
		},
		"status out of int32": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "4294967296"},
		},
		"malformed created time": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "1", WorkflowMetadataCreatedAt: "yesterday"},
		},
		"created time before 1678": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "1", WorkflowMetadataCreatedAt: "1500-01-01T00:00:00Z"},
		},
		"completed time after 2262": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "1", WorkflowMetadataCompletedAt: "3000-01-01T00:00:00Z"},
		},
		"created time at the lower end": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "1", WorkflowMetadataCreatedAt: time.Unix(0, math.MinInt64).UTC().Format(time.RFC3339Nano)},
		},
		"completed time at the upper end": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "1", WorkflowMetadataCompletedAt: time.Unix(0, math.MaxInt64).UTC().Format(time.RFC3339Nano)},
		},
		"times next to the ends": {
			key: key,
			md: map[string]string{
				WorkflowMetadataScope:       scope,
				WorkflowMetadataStatus:      "1",
				WorkflowMetadataCreatedAt:   nearMin.Format(time.RFC3339Nano),
				WorkflowMetadataCompletedAt: nearMax.Format(time.RFC3339Nano),
			},
			want: &WorkflowAttributes{Scope: scope, Status: 1, CreatedAt: &nearMin, CompletedAt: &nearMax},
		},
		"malformed completed time": {
			key: key,
			md:  map[string]string{WorkflowMetadataScope: scope, WorkflowMetadataStatus: "1", WorkflowMetadataCompletedAt: "2026-01-02"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got := ParseWorkflowAttributes(tc.key, tc.md)
			if tc.want == nil {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tc.want.Scope, got.Scope)
			assert.Equal(t, tc.want.Name, got.Name)
			assert.Equal(t, tc.want.Status, got.Status)
			assertTime(t, tc.want.CreatedAt, got.CreatedAt)
			assertTime(t, tc.want.CompletedAt, got.CompletedAt)
		})
	}
}

func assertTime(t *testing.T, want, got *time.Time) {
	t.Helper()
	if want == nil {
		assert.Nil(t, got)
		return
	}
	require.NotNil(t, got)
	assert.True(t, want.Equal(*got), "want %s, got %s", want, got)
}

func TestListWorkflowsRequestValidate(t *testing.T) {
	require.Error(t, (&ListWorkflowsRequest{}).Validate())
	require.NoError(t, (&ListWorkflowsRequest{Scope: "s"}).Validate())

	// A name that the save path treats as malformed.
	longName := strings.Repeat("n", WorkflowMaxNameLen)
	require.NoError(t, (&ListWorkflowsRequest{Scope: "s", Name: longName}).Validate(), "name at the maximum length")
	for name, n := range map[string]string{
		"name too long":           longName + "n",
		"name with a NUL byte":    "a\x00b",
		"name with invalid UTF-8": "a\xffb",
	} {
		require.Error(t, (&ListWorkflowsRequest{Scope: "s", Name: n}).Validate(), name)
	}
}

func TestListWorkflowsRequestStart(t *testing.T) {
	for _, tok := range []*string{nil, new(string)} {
		order, after, err := (&ListWorkflowsRequest{Scope: "s", Statuses: []int32{1}, ContinuationToken: tok}).Start()
		require.NoError(t, err)
		assert.Equal(t, WorkflowOrderStatus, order)
		assert.Nil(t, after)
	}

	_, _, err := (&ListWorkflowsRequest{}).Start()
	require.Error(t, err, "no scope")

	tok := WorkflowOrderStatus.Token(WorkflowPosition{N: 1, Key: "k"})
	order, after, err := (&ListWorkflowsRequest{Scope: "s", Statuses: []int32{1}, ContinuationToken: &tok}).Start()
	require.NoError(t, err)
	assert.Equal(t, WorkflowOrderStatus, order)
	assert.Equal(t, &WorkflowPosition{N: 1, Key: "k"}, after)

	_, _, err = (&ListWorkflowsRequest{Scope: "s", ContinuationToken: &tok}).Start()
	require.Error(t, err, "a token of another order")
}

func TestListWorkflowsRequestMatches(t *testing.T) {
	at := func(h int) *time.Time {
		v := time.Date(2026, 1, 1, h, 0, 0, 0, time.UTC)
		return &v
	}
	running := &WorkflowAttributes{Status: 0, CreatedAt: at(10)}
	done := &WorkflowAttributes{Status: 1, CreatedAt: at(10), CompletedAt: at(12)}
	named := &WorkflowAttributes{Name: "order", Status: 0, CreatedAt: at(10)}

	tests := map[string]struct {
		req  ListWorkflowsRequest
		a    *WorkflowAttributes
		want bool
	}{
		"no selection":                         {a: running, want: true},
		"status selected":                      {req: ListWorkflowsRequest{Statuses: []int32{2, 0}}, a: running, want: true},
		"status not selected":                  {req: ListWorkflowsRequest{Statuses: []int32{1}}, a: running},
		"created from is inclusive":            {req: ListWorkflowsRequest{CreatedFrom: at(10)}, a: running, want: true},
		"created to is exclusive":              {req: ListWorkflowsRequest{CreatedTo: at(10)}, a: running},
		"created before the range":             {req: ListWorkflowsRequest{CreatedFrom: at(11)}, a: running},
		"created inside the range":             {req: ListWorkflowsRequest{CreatedFrom: at(9), CreatedTo: at(11)}, a: running, want: true},
		"completed bound excludes unset time":  {req: ListWorkflowsRequest{CompletedFrom: at(0)}, a: running},
		"completed inside the range":           {req: ListWorkflowsRequest{CompletedFrom: at(12), CompletedTo: at(13)}, a: done, want: true},
		"completed after the range":            {req: ListWorkflowsRequest{CompletedTo: at(12)}, a: done},
		"status and time both match":           {req: ListWorkflowsRequest{Statuses: []int32{1}, CreatedTo: at(11)}, a: done, want: true},
		"status matches and time does not":     {req: ListWorkflowsRequest{Statuses: []int32{1}, CreatedFrom: at(11)}, a: done},
		"created bound excludes unset created": {req: ListWorkflowsRequest{CreatedTo: at(11)}, a: &WorkflowAttributes{Status: 0}},
		"name matches":                         {req: ListWorkflowsRequest{Name: "order"}, a: named, want: true},
		"name does not match":                  {req: ListWorkflowsRequest{Name: "other"}, a: named},
		"name excludes the empty name":         {req: ListWorkflowsRequest{Name: "order"}, a: running},
		"no name selects any name":             {req: ListWorkflowsRequest{Statuses: []int32{0}}, a: named, want: true},
		"name matches and status does not":     {req: ListWorkflowsRequest{Name: "order", Statuses: []int32{1}}, a: named},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.req.Matches(tc.a))
		})
	}
}

func TestListWorkflowsRequestOrder(t *testing.T) {
	now := time.Now()
	tests := map[string]struct {
		req  ListWorkflowsRequest
		want WorkflowOrder
	}{
		"nothing":                      {want: WorkflowOrderKey},
		"statuses":                     {req: ListWorkflowsRequest{Statuses: []int32{1}}, want: WorkflowOrderStatus},
		"created from":                 {req: ListWorkflowsRequest{CreatedFrom: &now}, want: WorkflowOrderCreated},
		"created to":                   {req: ListWorkflowsRequest{CreatedTo: &now}, want: WorkflowOrderCreated},
		"completed from":               {req: ListWorkflowsRequest{CompletedFrom: &now}, want: WorkflowOrderCompleted},
		"completed to":                 {req: ListWorkflowsRequest{CompletedTo: &now}, want: WorkflowOrderCompleted},
		"created wins over completed":  {req: ListWorkflowsRequest{CreatedFrom: &now, CompletedTo: &now}, want: WorkflowOrderCreated},
		"completed wins over statuses": {req: ListWorkflowsRequest{Statuses: []int32{1}, CompletedTo: &now}, want: WorkflowOrderCompleted},
		"created wins over statuses":   {req: ListWorkflowsRequest{Statuses: []int32{1}, CreatedTo: &now}, want: WorkflowOrderCreated},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.req.Order())
		})
	}
}

func TestWorkflowToken(t *testing.T) {
	t.Run("round trip", func(t *testing.T) {
		for _, tc := range []struct {
			order WorkflowOrder
			pos   WorkflowPosition
		}{
			{WorkflowOrderKey, WorkflowPosition{Key: "app||wf||a:b||metadata"}},
			{WorkflowOrderStatus, WorkflowPosition{N: 3, Key: "k"}},
			{WorkflowOrderCreated, WorkflowPosition{N: 1767322745000000000, Key: "k"}},
			{WorkflowOrderCompleted, WorkflowPosition{N: -5, Key: "k"}},
			{WorkflowOrderCreated, WorkflowPosition{N: math.MaxInt64, Key: "k"}},
		} {
			tok := tc.order.Token(tc.pos)
			got, err := tc.order.ParseToken(tok)
			require.NoError(t, err, tok)
			assert.Equal(t, tc.pos, *got, tok)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			order WorkflowOrder
			tok   string
		}{
			{WorkflowOrderCreated, "s1:k"},                    // another order
			{WorkflowOrderCreated, "c123"},                    // no key separator
			{WorkflowOrderCreated, "cx:k"},                    // N not a number
			{WorkflowOrderKey, "k1:k"},                        // key order with N
			{WorkflowOrderStatus, "s4294967296:k"},            // status out of int32
			{WorkflowOrderCreated, ""},                        // empty
			{WorkflowOrderCompleted, "c1:k"},                  // created token in completed order
			{WorkflowOrderStatus, "k0:app||wf||k"},            // key token in status order
			{WorkflowOrderCreated, "c99999999999999999999:k"}, // out of int64
		} {
			_, err := tc.order.ParseToken(tc.tok)
			require.Error(t, err, "%c %q", tc.order, tc.tok)
		}
	})
}

func TestSortedStatuses(t *testing.T) {
	req := &ListWorkflowsRequest{Statuses: []int32{3, 1, 3, 0, 1}}
	assert.Equal(t, []int32{0, 1, 3}, req.SortedStatuses())
	assert.Equal(t, []int32{3, 1, 3, 0, 1}, req.Statuses, "the request is unchanged")
	assert.Empty(t, (&ListWorkflowsRequest{}).SortedStatuses())
}

func TestListWorkflowsRequestPageLimit(t *testing.T) {
	for _, tc := range []struct {
		size uint32
		want int
	}{
		{0, 0},
		{1, 2},
		{5, 6},
		{math.MaxInt32 - 2, math.MaxInt32 - 1},
		{math.MaxInt32 - 1, math.MaxInt32},
		{math.MaxInt32, math.MaxInt32},
		{math.MaxUint32, math.MaxInt32},
	} {
		assert.Equal(t, tc.want, (&ListWorkflowsRequest{PageSize: tc.size}).PageLimit(), "page size %d", tc.size)
	}
}

func TestWorkflowUnixNanos(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	assert.Equal(t, now.UnixNano(), WorkflowUnixNanos(now))
	assert.Equal(t, int64(math.MinInt64), WorkflowUnixNanos(time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC)))
	assert.Equal(t, int64(math.MaxInt64), WorkflowUnixNanos(time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)))
	assert.Equal(t, int64(0), WorkflowUnixNanos(time.Unix(0, 0)))
}
