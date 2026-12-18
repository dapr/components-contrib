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
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Metadata keys of a SetRequest that carry the attributes of a workflow
// instance. The Dapr runtime sets them on the metadata row of each instance.
// A store that implements WorkflowLister keeps them with the row, in the same
// write. A SetRequest without them, or whose key does not start with its
// WorkflowMetadataScope, leaves the attributes of the row as they are. On a
// row whose TTL has passed and that the store has not deleted yet, the stores
// differ: MongoDB and PostgreSQL keep the old attributes on the new value,
// and the in-memory store treats the row as missing and drops them. The Dapr
// runtime sets no TTL on the metadata row, so it does not make that case.
// The status is required: a SetRequest without it, or with a status that is
// not a decimal int32, has malformed attributes, so it leaves the attributes
// of the row as they are, and a new row has none and is not listed. A store
// can also drop the attributes of a SetRequest that exceed its own size
// limit (PostgreSQL v2: a name plus a key of more than 2560 bytes), and the
// row keeps its previous attributes.
const (
	// WorkflowMetadataScope is the key prefix of the workflow instances of an
	// app. ListWorkflowsRequest.Scope selects it. A store keeps the
	// attributes only of a key that starts with it, so a writer cannot list a
	// key under the scope of keys it cannot write.
	WorkflowMetadataScope = "workflow.scope"
	// WorkflowMetadataStatus is the runtime status, as a decimal number.
	WorkflowMetadataStatus = "workflow.status"
	// WorkflowMetadataCreatedAt and WorkflowMetadataCompletedAt are times in
	// RFC 3339 with nanoseconds. Empty means unset.
	WorkflowMetadataCreatedAt   = "workflow.createdAt"
	WorkflowMetadataCompletedAt = "workflow.completedAt"
	// WorkflowMetadataName is the workflow name. Empty or missing means the
	// empty name.
	WorkflowMetadataName = "workflow.name"
)

// WorkflowMaxNameLen is the maximum length of a workflow name in bytes: an
// index entry has a size limit in some stores.
const WorkflowMaxNameLen = 1024

// ErrWorkflowListNotReady is returned by ListWorkflows when the store cannot
// serve the request yet, for example while it builds an index. The error can
// also wrap the error of the last failed index build, which the store logs.
// That cause can be permanent, for example an index with the same name and
// other keys, so a caller that retries must bound its wait.
var ErrWorkflowListNotReady = errors.New("workflow list is not ready")

// WorkflowLister is an optional interface of a state store that keeps the
// attributes of workflow instances and lists the instances by them.
//
// ListWorkflows returns the keys of the live rows whose attributes match the
// request, in the order of ListWorkflowsRequest.Order:
//   - A request with a created bound (CreatedFrom or CreatedTo) is ordered by
//     the created time, then by key. Its statuses filter the rows.
//   - Else, a request with a completed bound is ordered by the completed
//     time, then by key. Its statuses filter the rows.
//   - Else, a request with statuses is ordered by status, then by key.
//   - Else, the request is ordered by key.
//
// The key order is the order of the store: byte order in the in-memory and
// MongoDB stores, and the collation of the database in PostgreSQL. A
// continuation token is valid only for the store that returned it.
//
// ListWorkflows returns only rows saved with attributes. A row saved before
// the store implemented this interface has none, so it is missing from the
// list. A row saved by an older writer, which sends no attributes, keeps the
// attributes of its last save with them, so it can be listed with a stale
// status or times. The caller (the Dapr runtime) must backfill the attributes
// of such rows, and must not rely on the list until every writer sends them.
//
// A request with a name reads the same orders within the name: the name
// filters the rows and does not change the order.
//
// The continuation token holds the order and the position of the last row of
// the page; a token of another order is invalid. A page returns the rows that
// match and whose position is after the token when the page is read. So a row
// keeps its position through a SetRequest unless the request changes the
// attribute of the order: the status in the status order, the created time
// (ContinueAsNew) in the created order, the completed time in the completed
// order. An instance is returned once in a walk, except one whose attribute
// of the order changes during the walk: it is returned again when its new
// position is after the walk and it was already returned, and it is missed
// when its new position is behind the walk and it was not returned yet. A row
// that starts to match during the walk (a status that becomes selected, a
// completed time that is set) is returned when its position is after the
// walk, and missed when it is behind.
//
// A page reads index entries in the order of the request, and most requests
// read about as many entries as they return. Two kinds of request read the
// entries of the time range of their order, past the rows that do not match,
// until the page is full: a time order with statuses, and a request with a
// created bound and a completed bound, whose completed bound filters the
// created order. A match that is rare in a wide range can read the whole
// range for one page.
type WorkflowLister interface {
	ListWorkflows(ctx context.Context, req *ListWorkflowsRequest) (*ListWorkflowsResponse, error)
}

// ListWorkflowsRequest selects workflow instances by their attributes.
type ListWorkflowsRequest struct {
	// Scope is the value of WorkflowMetadataScope. Required.
	Scope string
	// Name selects the workflow name. Empty selects any name.
	Name string
	// Statuses selects the runtime statuses. Empty selects any status.
	Statuses []int32
	// CreatedFrom and CreatedTo bound the created time: [from, to). A bound
	// excludes the rows whose created time is unset.
	CreatedFrom, CreatedTo *time.Time
	// CompletedFrom and CompletedTo bound the completed time, as above.
	CompletedFrom, CompletedTo *time.Time
	// PageSize is the maximum number of keys. Zero means no limit.
	PageSize uint32
	// ContinuationToken is the token of the previous page.
	ContinuationToken *string
}

// ListWorkflowsResponse holds a page of keys of workflow metadata rows.
type ListWorkflowsResponse struct {
	Keys []string
	// ContinuationToken is set when more keys may follow.
	ContinuationToken *string
}

// WorkflowAttributes are the attributes of a workflow instance, parsed from
// the metadata of a SetRequest.
type WorkflowAttributes struct {
	Scope       string
	Name        string
	Status      int32
	CreatedAt   *time.Time
	CompletedAt *time.Time
}

// ParseWorkflowAttributes returns the attributes in the metadata of a
// SetRequest of key. It returns nil when the metadata has no
// WorkflowMetadataScope, when key does not start with it, or when an
// attribute is malformed, a name longer than WorkflowMaxNameLen or with a NUL
// byte or invalid UTF-8 included: the metadata of a request can come from an
// app, and the attributes must never fail a save that is valid without them.
func ParseWorkflowAttributes(key string, md map[string]string) *WorkflowAttributes {
	scope := md[WorkflowMetadataScope]
	if scope == "" || !strings.HasPrefix(key, scope) {
		return nil
	}
	st, err := strconv.ParseInt(md[WorkflowMetadataStatus], 10, 32)
	if err != nil {
		return nil
	}
	name := md[WorkflowMetadataName]
	if len(name) > WorkflowMaxNameLen || !utf8.ValidString(name) || strings.ContainsRune(name, 0) {
		return nil
	}
	a := &WorkflowAttributes{Scope: scope, Name: name, Status: int32(st)}
	if a.CreatedAt, err = parseWorkflowTime(md, WorkflowMetadataCreatedAt); err != nil {
		return nil
	}
	if a.CompletedAt, err = parseWorkflowTime(md, WorkflowMetadataCompletedAt); err != nil {
		return nil
	}
	return a
}

func parseWorkflowTime(md map[string]string, key string) (*time.Time, error) {
	v := md[key]
	if v == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return nil, fmt.Errorf("invalid %s: %w", key, err)
	}
	// The stores keep the times as int64 nanoseconds (WorkflowUnixNanos), and
	// clamp a bound of a request outside that range to its ends. A time of a
	// row is strictly inside the range, so it never equals a clamped bound and
	// compares with it as the times do.
	if !t.After(minWorkflowTime) || !t.Before(maxWorkflowTime) {
		return nil, fmt.Errorf("invalid %s: %s is not inside the range of int64 nanoseconds", key, v)
	}
	return &t, nil
}

// Validate checks the request. It rejects a name that
// ParseWorkflowAttributes treats as malformed: no row can have it.
func (r *ListWorkflowsRequest) Validate() error {
	if r.Scope == "" {
		return errors.New("workflow list scope cannot be empty")
	}
	if len(r.Name) > WorkflowMaxNameLen || !utf8.ValidString(r.Name) || strings.ContainsRune(r.Name, 0) {
		return errors.New("invalid workflow list name")
	}
	return nil
}

// Start validates r and returns its order and the position of its token. A
// nil and an empty token both mean no position.
func (r *ListWorkflowsRequest) Start() (WorkflowOrder, *WorkflowPosition, error) {
	if err := r.Validate(); err != nil {
		return 0, nil, err
	}
	o := r.Order()
	if r.ContinuationToken == nil || *r.ContinuationToken == "" {
		return o, nil, nil
	}
	p, err := o.ParseToken(*r.ContinuationToken)
	return o, p, err
}

// Matches reports whether a matches the selection of r, without the scope.
func (r *ListWorkflowsRequest) Matches(a *WorkflowAttributes) bool {
	if r.Name != "" && a.Name != r.Name {
		return false
	}
	if len(r.Statuses) > 0 && !slices.Contains(r.Statuses, a.Status) {
		return false
	}
	return inWorkflowRange(a.CreatedAt, r.CreatedFrom, r.CreatedTo) &&
		inWorkflowRange(a.CompletedAt, r.CompletedFrom, r.CompletedTo)
}

func inWorkflowRange(t, from, to *time.Time) bool {
	if from == nil && to == nil {
		return true
	}
	if t == nil {
		return false
	}
	return (from == nil || !t.Before(*from)) && (to == nil || t.Before(*to))
}

// WorkflowOrder is the order of the keys of a ListWorkflows walk.
type WorkflowOrder byte

const (
	// WorkflowOrderKey orders by key.
	WorkflowOrderKey WorkflowOrder = 'k'
	// WorkflowOrderStatus orders by status, then by key.
	WorkflowOrderStatus WorkflowOrder = 's'
	// WorkflowOrderCreated orders by created time, then by key.
	WorkflowOrderCreated WorkflowOrder = 'c'
	// WorkflowOrderCompleted orders by completed time, then by key.
	WorkflowOrderCompleted WorkflowOrder = 'd'
)

// Order returns the order of ListWorkflows for r: by the created time when r
// has a created bound, else by the completed time when r has a completed
// bound, else by status when r has statuses, else by key.
func (r *ListWorkflowsRequest) Order() WorkflowOrder {
	switch {
	case r.CreatedFrom != nil || r.CreatedTo != nil:
		return WorkflowOrderCreated
	case r.CompletedFrom != nil || r.CompletedTo != nil:
		return WorkflowOrderCompleted
	case len(r.Statuses) > 0:
		return WorkflowOrderStatus
	}
	return WorkflowOrderKey
}

// WorkflowPosition is the position of a row in a ListWorkflows walk.
type WorkflowPosition struct {
	// N is the status in WorkflowOrderStatus, the time in Unix nanoseconds
	// (WorkflowUnixNanos) in the time orders, and zero in WorkflowOrderKey.
	N   int64
	Key string
}

// Token returns a continuation token that holds o and p:
// "<order><N>:<key>", for example "c1767322745000000000:<key>".
func (o WorkflowOrder) Token(p WorkflowPosition) string {
	return string(o) + strconv.FormatInt(p.N, 10) + ":" + p.Key
}

// ParseToken returns the position in a token of Token. A token of another
// order is invalid.
func (o WorkflowOrder) ParseToken(tok string) (*WorkflowPosition, error) {
	errInvalid := errors.New("invalid continuation token")
	rest, ok := strings.CutPrefix(tok, string(o))
	if !ok {
		return nil, errInvalid
	}
	n, key, ok := strings.Cut(rest, ":")
	if !ok {
		return nil, errInvalid
	}
	bits := 64
	if o == WorkflowOrderStatus {
		bits = 32
	}
	p := &WorkflowPosition{Key: key}
	var err error
	if p.N, err = strconv.ParseInt(n, 10, bits); err != nil || (o == WorkflowOrderKey && p.N != 0) {
		return nil, errInvalid
	}
	return p, nil
}

// SortedStatuses returns the statuses of r in ascending order, without
// repeats: the order of ListWorkflows in WorkflowOrderStatus.
func (r *ListWorkflowsRequest) SortedStatuses() []int32 {
	s := slices.Clone(r.Statuses)
	slices.Sort(s)
	return slices.Compact(s)
}

// PageLimit returns the number of rows a store reads for a page of r: one
// more than PageSize, because a row past the page means that more rows
// follow. It is at most math.MaxInt32 on every platform, so it fits an int
// and an int32. Zero means no limit.
func (r *ListWorkflowsRequest) PageLimit() int {
	if r.PageSize == 0 {
		return 0
	}
	return int(min(r.PageSize, math.MaxInt32-1)) + 1
}

// WorkflowUnixNanos returns t as nanoseconds since the Unix epoch, for a store
// that keeps the times as numbers: they compare exactly, unlike a time column
// of microseconds. A time outside the range of int64 nanoseconds (before 1678
// or after 2262) is clamped to the range, so a far bound of a request keeps
// its meaning. ParseWorkflowAttributes rejects such a time in a row, and the
// two ends themselves.
func WorkflowUnixNanos(t time.Time) int64 {
	switch {
	case t.Before(minWorkflowTime):
		return math.MinInt64
	case t.After(maxWorkflowTime):
		return math.MaxInt64
	}
	return t.UnixNano()
}

var (
	minWorkflowTime = time.Unix(0, math.MinInt64)
	maxWorkflowTime = time.Unix(0, math.MaxInt64)
)
