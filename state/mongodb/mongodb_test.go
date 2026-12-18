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

package mongodb

import (
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
	"go.uber.org/goleak"

	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/state"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/ptr"
)

func TestGetMongoDBMetadata(t *testing.T) {
	t.Run("With defaults", func(t *testing.T) {
		properties := map[string]string{
			host: "127.0.0.1",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		metadata, err := getMongoDBMetaData(m)
		require.NoError(t, err)
		assert.Equal(t, properties[host], metadata.Host)
		assert.Equal(t, defaultDatabaseName, metadata.DatabaseName)
		assert.Equal(t, defaultCollectionName, metadata.CollectionName)
	})

	t.Run("With custom values", func(t *testing.T) {
		properties := map[string]string{
			host:           "127.0.0.2",
			databaseName:   "TestDB",
			collectionName: "TestCollection",
			username:       "username",
			password:       "password",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		metadata, err := getMongoDBMetaData(m)
		require.NoError(t, err)
		assert.Equal(t, properties[host], metadata.Host)
		assert.Equal(t, properties[databaseName], metadata.DatabaseName)
		assert.Equal(t, properties[collectionName], metadata.CollectionName)
		assert.Equal(t, properties[username], metadata.Username)
		assert.Equal(t, properties[password], metadata.Password)
	})

	t.Run("Missing hosts", func(t *testing.T) {
		properties := map[string]string{
			username: "username",
			password: "password",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		_, err := getMongoDBMetaData(m)
		require.Error(t, err)
	})

	t.Run("Valid connection details without params", func(t *testing.T) {
		properties := map[string]string{
			host:           "127.0.0.2",
			databaseName:   "TestDB",
			collectionName: "TestCollection",
			username:       "username",
			password:       "password",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		metadata, err := getMongoDBMetaData(m)
		require.NoError(t, err)

		uri := metadata.getMongoConnectionString()
		expected := "mongodb://username:password@127.0.0.2/TestDB"

		assert.Equal(t, expected, uri)
	})

	t.Run("Valid connection details without username", func(t *testing.T) {
		properties := map[string]string{
			host:           "localhost:27017",
			databaseName:   "TestDB",
			collectionName: "TestCollection",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		metadata, err := getMongoDBMetaData(m)
		require.NoError(t, err)

		uri := metadata.getMongoConnectionString()
		expected := "mongodb://localhost:27017/TestDB"

		assert.Equal(t, expected, uri)
	})

	t.Run("Valid connection details with params", func(t *testing.T) {
		properties := map[string]string{
			host:           "127.0.0.2",
			databaseName:   "TestDB",
			collectionName: "TestCollection",
			username:       "username",
			password:       "password",
			params:         "?ssl=true",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		metadata, err := getMongoDBMetaData(m)
		require.NoError(t, err)

		uri := metadata.getMongoConnectionString()
		expected := "mongodb://username:password@127.0.0.2/TestDB?ssl=true"

		assert.Equal(t, expected, uri)
	})

	t.Run("Valid connection details with DNS SRV", func(t *testing.T) {
		properties := map[string]string{
			server:         "server.example.com",
			databaseName:   "TestDB",
			collectionName: "TestCollection",
			params:         "?ssl=true",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		metadata, err := getMongoDBMetaData(m)
		require.NoError(t, err)

		uri := metadata.getMongoConnectionString()
		expected := "mongodb+srv://server.example.com/?ssl=true"

		assert.Equal(t, expected, uri)
	})

	t.Run("Invalid without host/server", func(t *testing.T) {
		properties := map[string]string{
			databaseName:   "TestDB",
			collectionName: "TestCollection",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		_, err := getMongoDBMetaData(m)
		require.Error(t, err)

		expected := "must set 'host' or 'server' fields in metadata"
		assert.Equal(t, expected, err.Error())
	})

	t.Run("Invalid with both host/server", func(t *testing.T) {
		properties := map[string]string{
			server:         "server.example.com",
			host:           "127.0.0.2",
			databaseName:   "TestDB",
			collectionName: "TestCollection",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		_, err := getMongoDBMetaData(m)
		require.Error(t, err)

		expected := "'host' or 'server' fields are mutually exclusive"
		assert.Equal(t, expected, err.Error())
	})

	t.Run("Connection string ignores all other connection details", func(t *testing.T) {
		properties := map[string]string{
			host:               "localhost:27017",
			databaseName:       "TestDB",
			collectionName:     "TestCollection",
			"connectionString": "mongodb://localhost:99999/UnchanedDB",
		}
		m := state.Metadata{
			Base: metadata.Base{Properties: properties},
		}

		metadata, err := getMongoDBMetaData(m)
		require.NoError(t, err)

		uri := metadata.getMongoConnectionString()
		expected := "mongodb://localhost:99999/UnchanedDB"

		assert.Equal(t, expected, uri)
	})

	t.Run("test decode", func(t *testing.T) {
		mongo := MongoDB{}
		time.Local = time.UTC //nolint:gosmopolitan
		thetime, err := time.Parse(time.RFC3339, "2023-02-01T12:13:09Z")
		require.NoError(t, err)
		timestring := thetime.UTC().Format("2006-01-02T15:04:05Z")

		msg := bson.M{
			"message": "test message",
			"time":    thetime,
			"decimal": 123.456789,
			"integer": 123456789,
			"boolean": true,
		}

		res, err := mongo.decodeData(msg)
		require.NoError(t, err)

		var data map[string]interface{}
		err = json.Unmarshal(res, &data)
		require.NoError(t, err)

		assert.Equal(t, "test message", data["message"])
		assert.Equal(t, timestring, data["time"])
		assert.Equal(t, 123.456789, data["decimal"])
		assert.Equal(t, float64(123456789), data["integer"])
		assert.True(t, data["boolean"].(bool))

		msg2 := bson.D{
			{Key: "message", Value: "test message"},
			{Key: "time", Value: thetime},
			{Key: "decimal", Value: 123.456789},
			{Key: "integer", Value: 123456789},
			{Key: "boolean", Value: true},
			{Key: "nestedarray", Value: bson.A{
				"test", 123, 123.456, true, timestring,
			}},
		}

		res2, err := mongo.decodeData(msg2)
		require.NoError(t, err)

		var data2 map[string]interface{}
		err = json.Unmarshal(res2, &data2)
		require.NoError(t, err)

		assert.Equal(t, "test message", data2["message"])
		assert.Equal(t, timestring, data2["time"])
		assert.Equal(t, 123.456789, data2["decimal"])
		assert.Equal(t, float64(123456789), data2["integer"])
		assert.True(t, data2["boolean"].(bool))
		assert.Equal(t, []interface{}{"test", float64(123), 123.456, true, timestring}, data2["nestedarray"])

		// this is an array type
		msg3 := bson.A{
			thetime, "test message", 123.456789, 123456789, true,
			bson.D{{Key: "somedecimal", Value: 9.87654321}, {Key: "sometime", Value: thetime}},
		}
		res3, err := mongo.decodeData(msg3)
		require.NoError(t, err)
		var data3 []interface{}
		err = json.Unmarshal(res3, &data3)
		require.NoError(t, err)

		assert.Contains(t, data3, "test message")
		assert.Contains(t, data3, timestring)
		assert.Contains(t, data3, 123.456789)
		assert.Contains(t, data3, float64(123456789))
		assert.Contains(t, data3, true)

		targetMap := map[string]interface{}{
			"somedecimal": 9.87654321,
			"sometime":    timestring,
		}
		assert.Contains(t, data3, targetMap)
	})
}

// Compile-time assertion that MongoDB implements KeysLiker.
var _ state.KeysLiker = (*MongoDB)(nil)

func TestKeysLiker(t *testing.T) {
	s := NewMongoDB(logger.NewLogger("test"))
	assert.True(t, state.FeatureKeysLike.IsPresent(s.Features()), "MongoDB should advertise FeatureKeysLike")
}

func TestLikeToRegex(t *testing.T) {
	tests := map[string]struct {
		pattern string
		match   []string
		noMatch []string
	}{
		"wildcard all": {
			pattern: "%",
			match:   []string{"abc", "x", ""},
		},
		"prefix": {
			pattern: "abc%",
			match:   []string{"abc", "abcdef"},
			noMatch: []string{"xabc", "ab"},
		},
		"suffix": {
			pattern: "%xyz",
			match:   []string{"xyz", "abcxyz"},
			noMatch: []string{"xyza"},
		},
		"contains": {
			pattern: "%mid%",
			match:   []string{"mid", "xxmidyy"},
			noMatch: []string{"abc"},
		},
		"single char wildcard": {
			pattern: "a_c",
			match:   []string{"abc", "axc"},
			noMatch: []string{"ac", "abbc"},
		},
		"escaped percent": {
			pattern: `\%lit`,
			match:   []string{"%lit"},
			noMatch: []string{"xxlit"},
		},
		"escaped underscore": {
			pattern: `a\_b`,
			match:   []string{"a_b"},
			noMatch: []string{"axb"},
		},
		"pipe chars": {
			pattern: "a||b||%||meta",
			match:   []string{"a||b||xyz||meta"},
			noMatch: []string{"a|b|c|meta"},
		},
		"workflow pattern": {
			pattern: `app||dapr.internal.ns.app.workflow||%||metadata`,
			match:   []string{"app||dapr.internal.ns.app.workflow||inst1||metadata"},
			noMatch: []string{"app||dapr.internal.ns.app.workflow||inst1||history"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			re, err := likeToRegex(tc.pattern)
			require.NoError(t, err)
			for _, s := range tc.match {
				assert.True(t, re.MatchString(s), "expected %q to match pattern %q", s, tc.pattern)
			}
			for _, s := range tc.noMatch {
				assert.False(t, re.MatchString(s), "expected %q to NOT match pattern %q", s, tc.pattern)
			}
		})
	}
}

func TestGoroutineLeak(t *testing.T) {
	defer goleak.VerifyNone(t)

	t.Run("Valid connection", func(t *testing.T) {
		properties := map[string]string{
			host:           "127.0.0.1",
			databaseName:   "TestDB",
			collectionName: "TestCollection",
			username:       "username",
			password:       "password",
		}
		m := state.Metadata{
			Base: metadata.Base{
				Name:       "mongo",
				Properties: properties,
			},
		}

		s := NewMongoDB(logger.NewLogger("test"))
		// ignore errors on init
		_ = s.Init(t.Context(), m)

		// close the connection
		closer, ok := s.(io.Closer)
		require.True(t, ok)
		err := closer.Close()
		require.NoError(t, err)
	})
}

func TestETagWrites(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	newStore := func(mt *mtest.T) *MongoDB {
		return &MongoDB{
			client:       mt.Client,
			collection:   mt.Coll,
			logger:       logger.NewLogger("test"),
			isReplicaSet: true,
		}
	}

	ttlFilter := getFilterTTL()[0]

	mt.Run("set with etag on missing key creates it", func(mt *mtest.T) {
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 0}, bson.E{Key: "nModified", Value: 0}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 0}),
		)

		require.NoError(mt, newStore(mt).Set(mt.Context(), &state.SetRequest{Key: "k", Value: "v", ETag: ptr.Of("e")}))

		events := mt.GetAllStartedEvents()
		require.Len(mt, events, 2)

		// The etag update skips expired docs and never upserts, MongoDB rejects $expr in an upsert.
		update := events[0].Command.Lookup("updates").Array().Index(0).Value().Document()
		upsert, ok := update.Lookup("upsert").BooleanOK()
		assert.False(mt, ok && upsert)
		// The filter matches the etag on a live doc, or any expired doc.
		var q bson.D
		require.NoError(mt, bson.Unmarshal(update.Lookup("q").Document(), &q))
		require.Len(mt, q, 2)
		assert.Equal(mt, bson.E{Key: id, Value: "k"}, q[0])
		assert.Equal(mt, "$or", q[1].Key)
		or, ok := q[1].Value.(bson.A)
		require.True(mt, ok)
		require.Len(mt, or, 2)
		assert.Contains(mt, or[0], bson.E{Key: etag, Value: "e"})
		assert.Equal(mt, ttlFilter.Key, or[0].(bson.D)[1].Key)
		wantExpired, err := bson.Marshal(getFilterExpired())
		require.NoError(mt, err)
		gotExpired, err := bson.Marshal(or[1])
		require.NoError(mt, err)
		assert.Equal(mt, wantExpired, gotExpired)

		// No match falls back to an upsert whose etag never matches, so only a missing key is inserted.
		update = events[1].Command.Lookup("updates").Array().Index(0).Value().Document()
		assert.True(mt, update.Lookup("upsert").Boolean())
		q = nil
		require.NoError(mt, bson.Unmarshal(update.Lookup("q").Document(), &q))
		require.Len(mt, q, 2)
		assert.Equal(mt, bson.E{Key: id, Value: "k"}, q[0])
		assert.Equal(mt, etag, q[1].Key)
		assert.NotEqual(mt, "e", q[1].Value)
	})

	mt.Run("set with stale etag on existing key is a mismatch", func(mt *mtest.T) {
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 0}, bson.E{Key: "nModified", Value: 0}),
			mtest.CreateWriteErrorsResponse(mtest.WriteError{Index: 0, Code: 11000, Message: "E11000 duplicate key error"}),
		)

		err := newStore(mt).Set(mt.Context(), &state.SetRequest{Key: "k", Value: "v", ETag: ptr.Of("e")})
		var etagErr *state.ETagError
		require.ErrorAs(mt, err, &etagErr)
		assert.Equal(mt, state.ETagMismatch, etagErr.Kind())
	})

	mt.Run("set with matching etag updates once", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}))

		require.NoError(mt, newStore(mt).Set(mt.Context(), &state.SetRequest{Key: "k", Value: "v", ETag: ptr.Of("e")}))
		assert.Len(mt, mt.GetAllStartedEvents(), 1)
	})

	mt.Run("set without etag still upserts", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}))

		require.NoError(mt, newStore(mt).Set(mt.Context(), &state.SetRequest{Key: "k", Value: "v"}))

		update := mt.GetStartedEvent().Command.Lookup("updates").Array().Index(0).Value().Document()
		assert.True(mt, update.Lookup("upsert").Boolean())
	})

	mt.Run("delete with etag skips expired docs", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "value", Value: nil}))

		err := newStore(mt).Delete(mt.Context(), &state.DeleteRequest{Key: "k", ETag: ptr.Of("e")})
		var etagErr *state.ETagError
		require.ErrorAs(mt, err, &etagErr)
		assert.Equal(mt, state.ETagMismatch, etagErr.Kind())

		started := mt.GetStartedEvent()
		require.Equal(mt, "findAndModify", started.CommandName)
		assert.True(mt, started.Command.Lookup("remove").Boolean())
		var q bson.D
		require.NoError(mt, bson.Unmarshal(started.Command.Lookup("query").Document(), &q))
		assert.Contains(mt, q, bson.E{Key: etag, Value: "e"})
		assert.Equal(mt, ttlFilter.Key, q[len(q)-1].Key)
	})

	mt.Run("delete with etag on a server that allows $$NOW in delete", func(mt *mtest.T) {
		newDeleteStore := func(mt *mtest.T) *MongoDB {
			m := newStore(mt)
			m.deleteWithNow = true
			return m
		}
		requireDeleteFilter := func(mt *mtest.T) {
			mt.Helper()
			started := mt.GetStartedEvent()
			require.Equal(mt, "delete", started.CommandName)
			var q bson.D
			require.NoError(mt, bson.Unmarshal(started.Command.Lookup("deletes").Array().Index(0).Value().Document().Lookup("q").Document(), &q))
			assert.Contains(mt, q, bson.E{Key: etag, Value: "e"})
			assert.Equal(mt, ttlFilter.Key, q[len(q)-1].Key)
		}

		mt.Run("deletes a matching doc", func(mt *mtest.T) {
			mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}))

			require.NoError(mt, newDeleteStore(mt).Delete(mt.Context(), &state.DeleteRequest{Key: "k", ETag: ptr.Of("e")}))
			requireDeleteFilter(mt)
		})

		mt.Run("no doc deleted is a mismatch", func(mt *mtest.T) {
			mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 0}))

			err := newDeleteStore(mt).Delete(mt.Context(), &state.DeleteRequest{Key: "k", ETag: ptr.Of("e")})
			var etagErr *state.ETagError
			require.ErrorAs(mt, err, &etagErr)
			assert.Equal(mt, state.ETagMismatch, etagErr.Kind())
			requireDeleteFilter(mt)
		})

		mt.Run("command errors are returned", func(mt *mtest.T) {
			mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 2, Name: "BadValue", Message: "delete failed"}))

			err := newDeleteStore(mt).Delete(mt.Context(), &state.DeleteRequest{Key: "k", ETag: ptr.Of("e")})
			require.ErrorContains(mt, err, "delete failed")
			var etagErr *state.ETagError
			require.NotErrorAs(mt, err, &etagErr)
			requireDeleteFilter(mt)
		})
	})

	mt.Run("multi with etag on missing key creates it", func(mt *mtest.T) {
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 0}, bson.E{Key: "nModified", Value: 0}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 0}),
			mtest.CreateSuccessResponse(),
		)

		require.NoError(mt, newStore(mt).Multi(mt.Context(), &state.TransactionalStateRequest{
			Operations: []state.TransactionalStateOperation{
				state.SetRequest{Key: "k", Value: "v", ETag: ptr.Of("e")},
			},
		}))
		events := mt.GetAllStartedEvents()
		require.Len(mt, events, 3)
		assert.True(mt, events[1].Command.Lookup("updates").Array().Index(0).Value().Document().Lookup("upsert").Boolean())
		assert.Equal(mt, "commitTransaction", events[2].CommandName)
	})

	mt.Run("multi with etag set after a delete of the same key is a mismatch", func(mt *mtest.T) {
		err := newStore(mt).Multi(mt.Context(), &state.TransactionalStateRequest{
			Operations: []state.TransactionalStateOperation{
				state.DeleteRequest{Key: "k"},
				state.SetRequest{Key: "k", Value: "v", ETag: ptr.Of("e")},
			},
		})
		var etagErr *state.ETagError
		require.ErrorAs(mt, err, &etagErr)
		assert.Equal(mt, state.ETagMismatch, etagErr.Kind())
		assert.Empty(mt, mt.GetAllStartedEvents())
	})

	mt.Run("multi returns commit errors", func(mt *mtest.T) {
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}),
			mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 2, Name: "BadValue", Message: "commit failed"}),
		)

		err := newStore(mt).Multi(mt.Context(), &state.TransactionalStateRequest{
			Operations: []state.TransactionalStateOperation{
				state.SetRequest{Key: "k", Value: "v"},
			},
		})
		require.ErrorContains(mt, err, "commit failed")
		assert.Equal(mt, "commitTransaction", mt.GetAllStartedEvents()[1].CommandName)
	})
}

// A malformed token is an error even before the indexes exist, and starts no
// build.
func TestListWorkflowsInvalidTokenBeforeReady(t *testing.T) {
	m := NewMongoDB(logger.NewLogger("test")).(*MongoDB)
	_, err := m.ListWorkflows(t.Context(), &state.ListWorkflowsRequest{Scope: "app||wf||", ContinuationToken: ptr.Of("garbage")})
	require.Error(t, err)
	require.NotErrorIs(t, err, state.ErrWorkflowListNotReady)
	assert.False(t, m.wfIndexStarted)
}
