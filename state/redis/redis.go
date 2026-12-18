/*
Copyright 2021 The Dapr Authors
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

package redis

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	jsoniter "github.com/json-iterator/go"

	rediscomponent "github.com/dapr/components-contrib/common/component/redis"
	"github.com/dapr/components-contrib/contenttype"
	daprmetadata "github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/state"
	"github.com/dapr/components-contrib/state/query"
	"github.com/dapr/kit/logger"
)

const (
	connectedSlavesReplicas  = "connected_slaves:"
	infoReplicationDelimiter = "\r\n"
	ttlInSeconds             = "ttlInSeconds"
	defaultBase              = 10
	defaultBitSize           = 0
	defaultDB                = 0
)

// StateStore is a Redis state store.
type StateStore struct {
	state.BulkStore

	client                         rediscomponent.RedisClient
	clientSettings                 *rediscomponent.Settings
	clientHasJSON                  bool
	json                           jsoniter.API
	replicas                       int
	querySchemas                   querySchemas
	suppressActorStateStoreWarning atomic.Bool

	logger logger.Logger
}

// NewRedisStateStore returns a new redis state store.
func NewRedisStateStore(log logger.Logger) state.Store {
	s := newStateStore(log)
	s.BulkStore = state.NewDefaultBulkStore(s)
	return s
}

func newStateStore(log logger.Logger) *StateStore {
	return &StateStore{
		json:                           jsoniter.ConfigFastest,
		logger:                         log,
		suppressActorStateStoreWarning: atomic.Bool{},
	}
}

func (r *StateStore) Ping(ctx context.Context) error {
	if _, err := r.client.PingResult(ctx); err != nil {
		return fmt.Errorf("redis store: error connecting to redis at %s: %w", r.clientSettings.Host, err)
	}

	return nil
}

// Init does metadata and connection parsing.
func (r *StateStore) Init(ctx context.Context, metadata state.Metadata) error {
	var err error
	r.client, r.clientSettings, err = rediscomponent.ParseClientFromProperties(metadata.Properties, daprmetadata.StateStoreType, ctx, &r.logger)
	if err != nil {
		return err
	}

	// check for query schemas
	if r.querySchemas, err = parseQuerySchemas(r.clientSettings.QueryIndexes); err != nil {
		return fmt.Errorf("redis store: error parsing query index schema: %w", err)
	}

	if _, err = r.client.PingResult(ctx); err != nil {
		return fmt.Errorf("redis store: error connecting to redis at %s: %w", r.clientSettings.Host, err)
	}

	if r.replicas, err = r.getConnectedSlaves(ctx); err != nil {
		return err
	}

	if err = r.registerSchemas(ctx); err != nil {
		return fmt.Errorf("redis store: error registering query schemas: %w", err)
	}

	r.clientHasJSON = rediscomponent.ClientHasJSONSupport(r.client)

	return nil
}

// Features returns the features available in this state store.
func (r *StateStore) Features() []state.Feature {
	if r.clientHasJSON {
		return []state.Feature{state.FeatureETag, state.FeatureTransactional, state.FeatureTTL, state.FeatureQueryAPI, state.FeatureKeysLike}
	} else {
		return []state.Feature{state.FeatureETag, state.FeatureTransactional, state.FeatureTTL, state.FeatureKeysLike}
	}
}

func (r *StateStore) getConnectedSlaves(ctx context.Context) (int, error) {
	res, err := r.client.DoRead(ctx, "INFO", "replication")
	if err != nil {
		return 0, err
	}

	// Response example: https://redis.io/commands/info#return-value
	// # Replication\r\nrole:master\r\nconnected_slaves:1\r\n
	s, _ := strconv.Unquote(fmt.Sprintf("%q", res))
	if len(s) == 0 {
		return 0, nil
	}

	return r.parseConnectedSlaves(s), nil
}

func (r *StateStore) parseConnectedSlaves(res string) int {
	infos := strings.Split(res, infoReplicationDelimiter)
	for _, info := range infos {
		if strings.Contains(info, connectedSlavesReplicas) {
			parsedReplicas, _ := strconv.ParseUint(info[len(connectedSlavesReplicas):], 10, 32)

			return int(parsedReplicas)
		}
	}

	return 0
}

// Delete performs a delete operation.
func (r *StateStore) Delete(ctx context.Context, req *state.DeleteRequest) error {
	err := state.CheckRequestOptions(req.Options)
	if err != nil {
		return err
	}

	op, err := deleteOp(req)
	if err != nil {
		return err
	}
	if err = r.evalOps(ctx, []multiOp{op}); err != nil {
		return wrapUntyped(err, "failed to delete key %s: %w", req.Key)
	}

	return nil
}

func (r *StateStore) getCommand(req *state.GetRequest) string {
	if req.Metadata[daprmetadata.ContentType] == contenttype.JSONContentType && r.clientHasJSON {
		return "JSON.GET"
	}
	return "HGETALL"
}

func (r *StateStore) decodeGetResponse(command string, res any, err error) (*state.GetResponse, error) {
	if err != nil {
		if r.client.IsNilValueError(err) {
			return &state.GetResponse{}, nil
		}
		return nil, err
	}
	if res == nil {
		return &state.GetResponse{}, nil
	}

	switch command {
	case "GET":
		s, _ := strconv.Unquote(fmt.Sprintf("%q", res))
		return &state.GetResponse{Data: []byte(s)}, nil
	case "JSON.GET":
		return r.decodeJSONResponse(res)
	default:
		return r.decodeHashResponse(res)
	}
}

func (r *StateStore) decodeHashResponse(res any) (*state.GetResponse, error) {
	var vals []any
	switch reply := res.(type) {
	case []any:
		vals = reply
	case map[any]any:
		// RESP3 returns hash fields as a map.
		vals = make([]any, 0, 2*len(reply))
		for k, v := range reply {
			vals = append(vals, k, v)
		}
	default:
		return nil, errors.New("invalid hash result")
	}
	if len(vals) == 0 {
		return &state.GetResponse{}, nil
	}

	data, version, err := r.getKeyVersion(vals)
	if err != nil {
		return nil, err
	}

	return &state.GetResponse{
		Data: []byte(data),
		ETag: version,
	}, nil
}

func (r *StateStore) decodeJSONResponse(res any) (*state.GetResponse, error) {
	str, ok := res.(string)
	if !ok {
		return nil, errors.New("invalid result")
	}

	var entry jsonEntry
	if err := r.json.UnmarshalFromString(str, &entry); err != nil {
		return nil, err
	}

	var version *string
	if entry.Version != nil {
		version = new(string)
		*version = strconv.Itoa(*entry.Version)
	}

	data, err := r.json.Marshal(entry.Data)
	if err != nil {
		return nil, err
	}

	return &state.GetResponse{
		Data: data,
		ETag: version,
	}, nil
}

// Get retrieves state from redis with a key.
func (r *StateStore) Get(ctx context.Context, req *state.GetRequest) (*state.GetResponse, error) {
	command := r.getCommand(req)
	res, err := r.client.DoRead(ctx, command, req.Key)
	if r.needsLegacyGet(command, err) {
		command = "GET"
		res, err = r.client.DoRead(ctx, command, req.Key)
	}
	return r.decodeGetResponse(command, res, err)
}

func (r *StateStore) needsLegacyGet(command string, err error) bool {
	return command == "HGETALL" && err != nil && !r.client.IsNilValueError(err)
}

// BulkGet retrieves state for multiple keys in a Redis read pipeline.
func (r *StateStore) BulkGet(ctx context.Context, req []state.GetRequest, _ state.BulkGetOpts) ([]state.BulkGetResponse, error) {
	items := make([]state.BulkGetResponse, len(req))
	if len(req) == 0 {
		return items, nil
	}

	commands := make([][]any, len(req))
	for i := range req {
		commands[i] = []any{r.getCommand(&req[i]), req[i].Key}
	}
	results, err := r.client.DoReadPipeline(ctx, commands)
	if err != nil {
		return nil, fmt.Errorf("redis bulk get failed: %w", err)
	}

	// Older stores wrote plain strings. Batch the fallback GETs for those keys.
	var fallbackCommands [][]any
	var fallbackIndices []int
	for i, result := range results {
		command := r.getCommand(&req[i])
		if r.needsLegacyGet(command, result.Err) {
			fallbackCommands = append(fallbackCommands, []any{"GET", req[i].Key})
			fallbackIndices = append(fallbackIndices, i)
			continue
		}
		items[i] = r.bulkGetItem(req[i].Key, command, result)
	}
	if len(fallbackCommands) > 0 {
		fallbackResults, fallbackErr := r.client.DoReadPipeline(ctx, fallbackCommands)
		if fallbackErr != nil {
			return nil, fmt.Errorf("redis bulk get legacy values failed: %w", fallbackErr)
		}
		for i, result := range fallbackResults {
			index := fallbackIndices[i]
			items[index] = r.bulkGetItem(req[index].Key, "GET", result)
		}
	}
	return items, nil
}

func (r *StateStore) bulkGetItem(key, command string, result rediscomponent.ReadResult) state.BulkGetResponse {
	item := state.BulkGetResponse{Key: key}
	response, err := r.decodeGetResponse(command, result.Value, result.Err)
	if err != nil {
		item.Error = err.Error()
		return item
	}
	item.Data = response.Data
	item.ETag = response.ETag
	item.Metadata = response.Metadata
	return item
}

type jsonEntry struct {
	Data    interface{} `json:"data"`
	Version *int        `json:"version,omitempty"`
}

// Set saves state into redis.
func (r *StateStore) Set(ctx context.Context, req *state.SetRequest) error {
	err := state.CheckRequestOptions(req.Options)
	if err != nil {
		return err
	}
	isJSON := req.Metadata[daprmetadata.ContentType] == contenttype.JSONContentType && r.clientHasJSON
	op, err := r.setOp(req, isJSON)
	if err != nil {
		return err
	}
	if err = r.evalOps(ctx, []multiOp{op}); err != nil {
		return wrapUntyped(err, "failed to set key %s: %w", req.Key)
	}

	if req.Options.Consistency == state.Strong && r.replicas > 0 {
		err = r.client.DoWrite(ctx, "WAIT", r.replicas, 1000)
		if err != nil {
			return fmt.Errorf("redis waiting for %v replicas to acknowledge write, err: %w", r.replicas, err)
		}
	}

	return nil
}

// Multi performs a transactional operation. succeeds only if all operations succeed, and fails if one or more operations fail.
func (r *StateStore) Multi(ctx context.Context, request *state.TransactionalStateRequest) error {
	if r.isCluster() && r.suppressActorStateStoreWarning.CompareAndSwap(false, true) {
		r.logger.Warn("On Redis Cluster a transaction is atomic only when all its keys share a hash tag, otherwise an etag mismatch can leave other slots' writes applied.")
	}

	ops, err := r.buildMultiOps(request)
	if err != nil {
		return err
	}
	return r.execMulti(ctx, ops)
}

func (r *StateStore) registerSchemas(ctx context.Context) error {
	for name, elem := range r.querySchemas {
		r.logger.Infof("create query index %s", name)
		if err := r.client.DoWrite(ctx, elem.schema...); err != nil {
			if err.Error() != "Index already exists" {
				return err
			}
			r.logger.Infof("drop stale query index %s", name)
			if err = r.client.DoWrite(ctx, "FT.DROPINDEX", name); err != nil {
				return err
			}
			if err = r.client.DoWrite(ctx, elem.schema...); err != nil {
				return err
			}
		}
	}

	return nil
}

func (r *StateStore) getKeyVersion(vals []any) (data string, version *string, err error) {
	var seenData, seenVersion bool

	// step by 2: key, value. we only expect string or byte slice
	for i := 0; i+1 < len(vals); i += 2 {
		switch key := vals[i].(type) {
		case string:
			switch key {
			case "data":
				if s, ok := toString(vals[i+1]); ok {
					data = s
					seenData = true
				}
			case "version":
				if s, ok := toString(vals[i+1]); ok {
					version = &s
					seenVersion = true
				}
			}
		case []byte:
			switch string(key) {
			case "data":
				if s, ok := toString(vals[i+1]); ok {
					data = s
					seenData = true
				}
			case "version":
				if s, ok := toString(vals[i+1]); ok {
					version = &s
					seenVersion = true
				}
			}
		}

		// Early exit once both values have been found
		if seenData && seenVersion {
			break
		}
	}
	if !seenData || !seenVersion {
		return "", nil, errors.New("required hash field 'data' or 'version' was not found")
	}

	return data, version, nil
}

func toString(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true // some allocation here unless we go to unsafe: return unsafe.String(unsafe.SliceData(x), len(x)), true
	default:
		return "", false
	}
}

func (r *StateStore) parseETag(req *state.SetRequest) (int, error) {
	if req.Options.Concurrency == state.LastWrite || req.ETag == nil || *req.ETag == "" {
		return 0, nil
	}
	ver, err := strconv.Atoi(*req.ETag)
	if err != nil {
		return -1, state.NewETagError(state.ETagInvalid, err)
	}

	return ver, nil
}

func (r *StateStore) parseTTL(req *state.SetRequest) (*int, error) {
	if val, ok := req.Metadata[ttlInSeconds]; ok && val != "" {
		parsedVal, err := strconv.ParseInt(val, defaultBase, defaultBitSize)
		if err != nil {
			return nil, err
		}
		ttl := int(parsedVal)

		return &ttl, nil
	}

	return nil, nil
}

// Query executes a query against store.
func (r *StateStore) Query(ctx context.Context, req *state.QueryRequest) (*state.QueryResponse, error) {
	if !r.clientHasJSON {
		return nil, errors.New("redis-json server support is required for query capability")
	}
	indexName, ok := daprmetadata.TryGetQueryIndexName(req.Metadata)
	if !ok {
		return nil, errors.New("query index not found")
	}
	elem, ok := r.querySchemas[indexName]
	if !ok {
		return nil, fmt.Errorf("query index schema %q not found", indexName)
	}

	q := NewQuery(indexName, elem.keys)
	qbuilder := query.NewQueryBuilder(q)
	if err := qbuilder.BuildQuery(&req.Query); err != nil {
		return &state.QueryResponse{}, err
	}
	data, token, err := q.execute(ctx, r.client)
	if err != nil {
		return &state.QueryResponse{}, err
	}

	return &state.QueryResponse{
		Results: data,
		Token:   token,
	}, nil
}

func (r *StateStore) Close() error {
	return r.client.Close()
}

func (r *StateStore) GetComponentMetadata() (metadataInfo daprmetadata.MetadataMap) {
	settingsStruct := rediscomponent.Settings{}
	_ = daprmetadata.GetMetadataInfoFromStructType(reflect.TypeOf(settingsStruct), &metadataInfo, daprmetadata.StateStoreType)
	return
}

func (r *StateStore) KeysLike(ctx context.Context, req *state.KeysLikeRequest) (*state.KeysLikeResponse, error) {
	if len(req.Pattern) == 0 {
		return nil, state.ErrKeysLikeEmptyPattern
	}

	glob, err := likeToRedisGlob(req.Pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid pattern: %w", err)
	}

	// --- 1) Gather ALL matching keys (finish the SCAN) ---
	cursor := "0"
	keys := make([]string, 0, 256)

	for {
		res, err := r.client.DoRead(ctx, "SCAN", cursor, "MATCH", glob, "COUNT", 1000)
		if err != nil {
			return nil, fmt.Errorf("redis SCAN failed: %w", err)
		}
		if res == nil {
			break
		}

		arr, ok := res.([]any)
		if !ok || len(arr) != 2 {
			return nil, errors.New("unexpected SCAN response")
		}

		// next cursor
		if s, ok := toString(arr[0]); ok {
			cursor = s
		} else {
			return nil, errors.New("unexpected SCAN cursor type")
		}

		// keys
		switch ks := arr[1].(type) {
		case []any:
			for _, v := range ks {
				if s, ok := toString(v); ok {
					keys = append(keys, s)
				}
			}
		case []string:
			keys = append(keys, ks...)
		default:
			if s, ok := toString(arr[1]); ok && s != "" {
				keys = append(keys, s)
			}
		}

		if cursor == "0" {
			break
		}
	}

	// --- 2) Stable deterministic order ---
	sort.Strings(keys)

	// --- 3) Offset-based pagination ---
	var pageSize uint32
	if req.PageSize != nil && *req.PageSize > 0 {
		pageSize = *req.PageSize
	}

	start := 0
	if req.ContinuationToken != nil && *req.ContinuationToken != "" {
		if off, err := strconv.Atoi(*req.ContinuationToken); err == nil && off >= 0 {
			start = off
		}
	}

	if start > len(keys) {
		start = len(keys)
	}
	end := len(keys)
	if pageSize > 0 {
		//nolint:gosec
		if rem := len(keys) - start; rem > 0 && uint32(rem) > pageSize {
			//nolint:gosec
			end = start + int(pageSize)
		}
	}

	page := keys[start:end]

	var cont *string
	if end < len(keys) {
		next := strconv.Itoa(end)
		cont = &next
	}

	return &state.KeysLikeResponse{
		Keys:              page,
		ContinuationToken: cont,
	}, nil
}

func likeToRedisGlob(pat string) (string, error) {
	var b strings.Builder
	b.Grow(len(pat))

	escaped := false
	for _, r := range pat {
		if escaped {
			switch r {
			case '%', '_', '\\', '*', '?', '[', ']':
				b.WriteByte('\\')
				b.WriteRune(r)
			default:
				if r == '*' || r == '?' || r == '[' {
					b.WriteByte('\\')
				}
				b.WriteRune(r)
			}
			escaped = false
			continue
		}
		switch r {
		case '\\':
			escaped = true
		case '%':
			b.WriteByte('*')
		case '_':
			b.WriteByte('?')
		case '*', '?', '[':
			b.WriteByte('\\')
			b.WriteRune(r)
		default:
			b.WriteRune(r)
		}
	}
	if escaped {
		b.WriteString(`\\`)
	}
	return b.String(), nil
}
