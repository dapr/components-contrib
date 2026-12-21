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

package inmemory

import (
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/dapr/components-contrib/state"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/ptr"
)

func TestReadAndWrite(t *testing.T) {
	ctl := gomock.NewController(t)

	defer ctl.Finish()

	store := NewInMemoryStateStore(logger.NewLogger("test")).(*InMemoryStore)
	fakeClock := clocktesting.NewFakeClock(time.Now())
	store.clock = fakeClock
	store.Init(t.Context(), state.Metadata{})

	keyA := "theFirstKey"
	valueA := "value of key"
	t.Run("set kv with etag and then get", func(t *testing.T) {
		// set
		setReq := &state.SetRequest{
			Key:   keyA,
			Value: valueA,
		}
		err := store.Set(t.Context(), setReq)
		require.NoError(t, err)
		// get after set
		getReq := &state.GetRequest{
			Key: keyA,
		}
		resp, err := store.Get(t.Context(), getReq)
		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, `"`+valueA+`"`, string(resp.Data))
		_ = assert.NotNil(t, resp.ETag) &&
			assert.NotEmpty(t, *resp.ETag)
	})

	t.Run("get nothing when expired", func(t *testing.T) {
		// set with LWW
		setReq := &state.SetRequest{
			Key:      keyA,
			Value:    valueA,
			Metadata: map[string]string{"ttlInSeconds": "1"},
		}
		err := store.Set(t.Context(), setReq)
		require.NoError(t, err)
		// simulate expiration
		fakeClock.Step(2 * time.Second)
		// get
		getReq := &state.GetRequest{
			Key: keyA,
		}
		resp, err := store.Get(t.Context(), getReq)
		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Nil(t, resp.Data)
		assert.Nil(t, resp.ETag)
	})

	t.Run("return expire time when ttlInSeconds set with Get", func(t *testing.T) {
		now := fakeClock.Now()

		// set with LWW
		setReq := &state.SetRequest{
			Key:      keyA,
			Value:    valueA,
			Metadata: map[string]string{"ttlInSeconds": "1000"},
		}

		err := store.Set(t.Context(), setReq)
		require.NoError(t, err)

		// get
		getReq := &state.GetRequest{
			Key: keyA,
		}
		resp, err := store.Get(t.Context(), getReq)
		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, `"value of key"`, string(resp.Data))
		assert.Len(t, resp.Metadata, 1)
		require.Contains(t, resp.Metadata, "ttlExpireTime")
		assert.Equal(t, now.Add(time.Second*1000).UTC().Format(time.RFC3339), resp.Metadata["ttlExpireTime"])
	})

	t.Run("return expire time when ttlInSeconds set with GetBulk", func(t *testing.T) {
		require.NoError(t, store.Set(t.Context(), &state.SetRequest{
			Key:      "a",
			Value:    "123",
			Metadata: map[string]string{"ttlInSeconds": "1000"},
		}))
		require.NoError(t, store.Set(t.Context(), &state.SetRequest{
			Key:      "b",
			Value:    "456",
			Metadata: map[string]string{"ttlInSeconds": "2001"},
		}))

		resp, err := store.BulkGet(t.Context(), []state.GetRequest{
			{Key: "a"},
			{Key: "b"},
		}, state.BulkGetOpts{})
		require.NoError(t, err)
		assert.NotNil(t, resp)
		require.Len(t, resp, 2)
		sort.Slice(resp, func(i, j int) bool {
			return resp[i].Key < resp[j].Key
		})
		assert.Equal(t, `"123"`, string(resp[0].Data))
		assert.Equal(t, `"456"`, string(resp[1].Data))
		assert.Len(t, resp[0].Metadata, 1)
		require.Contains(t, resp[0].Metadata, "ttlExpireTime")
		assert.Len(t, resp[1].Metadata, 1)
		require.Contains(t, resp[1].Metadata, "ttlExpireTime")
		assert.Equal(t, fakeClock.Now().Add(time.Second*1000).UTC().Format(time.RFC3339), resp[0].Metadata["ttlExpireTime"])
		assert.Equal(t, fakeClock.Now().Add(time.Second*2001).UTC().Format(time.RFC3339), resp[1].Metadata["ttlExpireTime"])
	})

	t.Run("set and get the second key successfully", func(t *testing.T) {
		// set
		setReq := &state.SetRequest{
			Key:   "theSecondKey",
			Value: 1234,
		}
		err := store.Set(t.Context(), setReq)
		require.NoError(t, err)
		// get
		getReq := &state.GetRequest{
			Key: "theSecondKey",
		}
		resp, err := store.Get(t.Context(), getReq)
		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, `1234`, string(resp.Data))
	})

	t.Run("BulkSet two keys", func(t *testing.T) {
		err := store.BulkSet(t.Context(), []state.SetRequest{{
			Key:   "theFirstKey",
			Value: "42",
		}, {
			Key:   "theSecondKey",
			Value: "84",
		}}, state.BulkStoreOpts{})

		require.NoError(t, err)
	})

	t.Run("delete theFirstKey", func(t *testing.T) {
		req := &state.DeleteRequest{
			Key: "theFirstKey",
		}
		err := store.Delete(t.Context(), req)
		require.NoError(t, err)
	})
}

func Test_KeyLike(t *testing.T) {
	var _ state.KeysLiker = NewInMemoryStateStore(nil).(*InMemoryStore)
}

func TestETagExpiredAndInOrder(t *testing.T) {
	newStore := func(t *testing.T) (*InMemoryStore, *clocktesting.FakeClock) {
		store := newStateStore(logger.NewLogger("test"))
		fakeClock := clocktesting.NewFakeClock(time.Now())
		// no Init, so the cleanup thread can't collect the expired item
		store.clock = fakeClock
		return store, fakeClock
	}

	requireMismatch := func(t *testing.T, err error) {
		t.Helper()
		var etagErr *state.ETagError
		require.ErrorAs(t, err, &etagErr)
		assert.Equal(t, state.ETagMismatch, etagErr.Kind())
	}

	setExpired := func(t *testing.T, store *InMemoryStore, clock *clocktesting.FakeClock) *string {
		t.Helper()
		require.NoError(t, store.Set(t.Context(), &state.SetRequest{Key: "a", Value: "a1", Metadata: map[string]string{"ttlInSeconds": "1"}}))
		etag := store.items["a"].etag
		clock.Step(2 * time.Second)
		require.NotNil(t, store.items["a"])
		return etag
	}

	t.Run("set with etag on expired item", func(t *testing.T) {
		store, clock := newStore(t)
		etag := setExpired(t, store, clock)
		requireMismatch(t, store.Set(t.Context(), &state.SetRequest{Key: "a", Value: "a2", ETag: etag}))
		requireMismatch(t, store.Multi(t.Context(), &state.TransactionalStateRequest{Operations: []state.TransactionalStateOperation{
			state.SetRequest{Key: "a", Value: "a2", ETag: etag},
		}}))
	})

	t.Run("delete with etag on expired item", func(t *testing.T) {
		store, clock := newStore(t)
		etag := setExpired(t, store, clock)
		requireMismatch(t, store.Delete(t.Context(), &state.DeleteRequest{Key: "a", ETag: etag}))
		requireMismatch(t, store.Multi(t.Context(), &state.TransactionalStateRequest{Operations: []state.TransactionalStateOperation{
			state.DeleteRequest{Key: "a", ETag: etag},
		}}))
	})

	t.Run("etag is checked against earlier ops in the transaction", func(t *testing.T) {
		store, _ := newStore(t)
		require.NoError(t, store.Set(t.Context(), &state.SetRequest{Key: "a", Value: "a1"}))
		etag := store.items["a"].etag

		requireMismatch(t, store.Multi(t.Context(), &state.TransactionalStateRequest{Operations: []state.TransactionalStateOperation{
			state.SetRequest{Key: "a", Value: "a2", ETag: etag},
			state.SetRequest{Key: "a", Value: "a3", ETag: etag},
		}}))
		requireMismatch(t, store.Multi(t.Context(), &state.TransactionalStateRequest{Operations: []state.TransactionalStateOperation{
			state.DeleteRequest{Key: "a"},
			state.DeleteRequest{Key: "a", ETag: etag},
		}}))

		res, err := store.Get(t.Context(), &state.GetRequest{Key: "a"})
		require.NoError(t, err)
		assert.JSONEq(t, `"a1"`, string(res.Data))
		assert.Equal(t, etag, res.ETag)
	})

	t.Run("retried set-only request still checks its etag", func(t *testing.T) {
		store, _ := newStore(t)
		require.NoError(t, store.Set(t.Context(), &state.SetRequest{Key: "a", Value: "a1"}))

		for _, req := range []*state.TransactionalStateRequest{
			{Operations: []state.TransactionalStateOperation{state.SetRequest{Key: "a", Value: "a2", ETag: ptr.Of("stale")}}},
			{Operations: []state.TransactionalStateOperation{state.SetRequest{Key: "a", Value: "a2", Options: state.SetStateOption{Concurrency: state.FirstWrite}}}},
		} {
			requireMismatch(t, store.Multi(t.Context(), req))
			requireMismatch(t, store.Multi(t.Context(), req))
		}

		res, err := store.Get(t.Context(), &state.GetRequest{Key: "a"})
		require.NoError(t, err)
		assert.JSONEq(t, `"a1"`, string(res.Data))
	})
}

// Close must return when it runs at the moment the background goroutine wakes
// up to remove expired items. The goroutine wakes up one second after Init, so
// the stores are closed at small steps around that second.
func TestCloseDuringExpiredItemsCleanup(t *testing.T) {
	const (
		stores = 100
		items  = 5000
		step   = 200 * time.Microsecond
	)

	closed := make(chan struct{}, stores)
	for i := range stores {
		store := newStateStore(logger.NewLogger("test"))
		for j := range items {
			store.items[strconv.Itoa(j)] = &inMemStateStoreItem{}
		}

		go func() {
			assert.NoError(t, store.Init(t.Context(), state.Metadata{}))
			time.Sleep(time.Second + time.Duration(i-stores/2)*step)
			assert.NoError(t, store.Close())
			closed <- struct{}{}
		}()
	}

	timeout := time.After(10 * time.Second)
	for i := range stores {
		select {
		case <-closed:
		case <-timeout:
			require.Failf(t, "Close did not return", "%d of %d stores still closing", stores-i, stores)
		}
	}
}
