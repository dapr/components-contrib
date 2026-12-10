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
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonredis "github.com/dapr/components-contrib/common/component/redis"
	mdata "github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/pubsub"
	"github.com/dapr/kit/logger"
	kitmd "github.com/dapr/kit/metadata"
)

// TestPublishWhenClosedIsTerminal verifies that publishing through a closed
// component returns a terminal (codes.FailedPrecondition) error so the runtime
// does not retry it.
func TestPublishWhenClosedIsTerminal(t *testing.T) {
	rs := &redisStreams{closeCh: make(chan struct{})}
	rs.closed.Store(true)

	err := rs.Publish(context.Background(), &pubsub.PublishRequest{Topic: "topic"})
	require.Error(t, err)
	s, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.FailedPrecondition, s.Code())
}

func getFakeProperties() map[string]string {
	return map[string]string{
		consumerID:   "fakeConsumer",
		enableTLS:    "true",
		maxLenApprox: "1000",
		streamTTL:    "1h",
	}
}

func TestParseRedisMetadata(t *testing.T) {
	t.Run("metadata is correct", func(t *testing.T) {
		fakeProperties := getFakeProperties()

		fakeMetaData := pubsub.Metadata{
			Base: mdata.Base{Properties: fakeProperties},
		}

		// act
		m := commonredis.Settings{}
		err := kitmd.DecodeMetadata(fakeMetaData, &m)

		// assert
		require.NoError(t, err)
		assert.Equal(t, fakeProperties[consumerID], m.ConsumerID)
		assert.Equal(t, int64(1000), m.MaxLenApprox)
		assert.Equal(t, 1*time.Hour, m.StreamTTL)
	})

	// TODO: fix the code to return the error for the missing property to make this test work
	// t.Run("consumerID is not given", func(t *testing.T) {
	// 	fakeProperties := getFakeProperties()

	// 	fakeMetaData := pubsub.Metadata{
	// 		Base: mdata.Base{Properties: fakeProperties},
	// 	}
	// 	fakeMetaData.Properties[consumerID] = ""

	// 	// act
	// 	m := commonredis.Settings{}
	// 	err := kitmd.DecodeMetadata(fakeMetaData, &m)
	// 	// assert
	// 	require.ErrorIs(t, err, errors.New("redis streams error: missing consumerID"))
	// 	assert.Empty(t, m.ConsumerID)
	// })
}

func TestProcessStreams(t *testing.T) {
	fakeConsumerID := "fakeConsumer"
	messageCount := 0
	expectedData := "testData"
	expectedMetadata := "testMetadata"

	var wg sync.WaitGroup
	wg.Add(3)

	fakeHandler := func(ctx context.Context, msg *pubsub.NewMessage) error {
		defer wg.Done()

		messageCount++

		// assert
		assert.Equal(t, expectedData, string(msg.Data))
		assert.Equal(t, expectedMetadata, msg.Metadata["mymetadata"])

		// return fake error to skip executing redis client command
		return errors.New("fake error")
	}

	// act
	testRedisStream := &redisStreams{
		logger:         logger.NewLogger("test"),
		client:         &stubRedisClient{},
		clientSettings: &commonredis.Settings{ConsumerID: "group"},
	}
	testRedisStream.queue = make(chan redisMessageWrapper, 10)
	go testRedisStream.worker()
	testRedisStream.enqueueMessages(t.Context(), fakeConsumerID, fakeHandler, generateRedisStreamTestData(3, expectedData, expectedMetadata))

	// Wait for the handler to finish processing
	wg.Wait()

	// assert
	assert.Equal(t, 3, messageCount)
}

func TestProcessStreamsWithoutEventMetadata(t *testing.T) {
	fakeConsumerID := "fakeConsumer"
	messageCount := 0
	expectedData := "testData"

	var wg sync.WaitGroup
	wg.Add(3)

	fakeHandler := func(ctx context.Context, msg *pubsub.NewMessage) error {
		defer wg.Done()

		messageCount++

		// assert
		assert.Equal(t, expectedData, string(msg.Data))

		assert.Nil(t, msg.Metadata)

		// return fake error to skip executing redis client command
		return errors.New("fake error")
	}

	// act
	testRedisStream := &redisStreams{
		logger:         logger.NewLogger("test"),
		client:         &stubRedisClient{},
		clientSettings: &commonredis.Settings{ConsumerID: "group"},
	}
	testRedisStream.queue = make(chan redisMessageWrapper, 10)
	go testRedisStream.worker()
	testRedisStream.enqueueMessages(t.Context(), fakeConsumerID, fakeHandler, generateRedisStreamTestData(3, expectedData, ""))

	// Wait for the handler to finish processing
	wg.Wait()

	// assert
	assert.Equal(t, 3, messageCount)
}

func TestProcessMessageAcksOnError(t *testing.T) {
	client := &stubRedisClient{}
	rs := &redisStreams{
		logger: logger.NewLogger("test"),
		client: client,
		clientSettings: &commonredis.Settings{
			ConsumerID: "group",
		},
	}

	msg := redisMessageWrapper{
		ctx:       t.Context(),
		messageID: "1-0",
		message: pubsub.NewMessage{
			Topic: "topic",
		},
		handler: func(context.Context, *pubsub.NewMessage) error {
			return errors.New("retry")
		},
	}

	err := rs.processMessage(msg)

	require.NoError(t, err)
	assert.Equal(t, 1, client.ackCount)
	assert.Equal(t, "topic", client.ackStream)
	assert.Equal(t, "group", client.ackGroup)
	assert.Equal(t, "1-0", client.ackMessageID)
}

func TestProcessMessageAckFailureOnError(t *testing.T) {
	client := &stubRedisClient{
		ackErr: errors.New("ack-failed"),
	}
	rs := &redisStreams{
		logger: logger.NewLogger("test"),
		client: client,
		clientSettings: &commonredis.Settings{
			ConsumerID: "group",
		},
	}

	msg := redisMessageWrapper{
		ctx:       t.Context(),
		messageID: "1-0",
		message: pubsub.NewMessage{
			Topic: "topic",
		},
		handler: func(context.Context, *pubsub.NewMessage) error {
			return errors.New("retry")
		},
	}

	err := rs.processMessage(msg)

	require.Error(t, err)
	assert.Equal(t, client.ackErr, err)
	assert.Equal(t, 1, client.ackCount)
}

// TestReclaimPendingMessagesWhenXClaimReturnsRedisNil ensures that when XClaimResult returns
// redis "key does not exist" (redis: nil), we treat it as message no longer exists and call XAck
// instead of propagating the error to users.
func TestReclaimPendingMessagesWhenXClaimReturnsRedisNil(t *testing.T) {
	client := &stubRedisClient{
		nilValueErrStr: "redis: nil",
		pendingResult: []commonredis.RedisXPendingExt{
			{ID: "1-0", Consumer: "c", Idle: time.Minute, RetryCount: 0},
		},
		claimErr: commonredis.RedisError("redis: nil"),
	}
	rs := &redisStreams{
		logger: logger.NewLogger("test"),
		client: client,
		clientSettings: &commonredis.Settings{
			ConsumerID:        "group",
			ProcessingTimeout: time.Second,
			RedeliverInterval: time.Hour,
			QueueDepth:        10,
		},
	}

	rs.reclaimPendingMessages(t.Context(), "stream", func(ctx context.Context, msg *pubsub.NewMessage) error {
		return nil
	})

	// When XClaim returns redis nil, we ack the message to remove it from pending
	assert.GreaterOrEqual(t, client.ackCount, 1, "expected XAck to be called for message that no longer exists")
}

// TestReclaimPendingMessagesWhenXPendingExtReturnsRedisNil ensures that when XPendingExtResult
// returns redis "key does not exist" (redis: nil), we do not log it as an error and the loop exits
func TestReclaimPendingMessagesWhenXPendingExtReturnsRedisNil(t *testing.T) {
	client := &stubRedisClient{
		nilValueErrStr: "redis: nil",
		xPendingErr:    commonredis.RedisError("redis: nil"),
	}
	rs := &redisStreams{
		logger: logger.NewLogger("test"),
		client: client,
		clientSettings: &commonredis.Settings{
			ConsumerID:        "group",
			ProcessingTimeout: time.Second,
			RedeliverInterval: time.Hour,
			QueueDepth:        10,
		},
	}

	// treat as not pending and break when XPending returns redis nil
	rs.reclaimPendingMessages(t.Context(), "stream", func(ctx context.Context, msg *pubsub.NewMessage) error {
		return nil
	})
}

// TestPollNewMessagesLoopWhenXReadGroupResultReturnsRedisNil ensures that when XReadGroupResult
// returns redis "key does not exist" (redis: nil), we do not log it and the loop continues until ctx is canceled
func TestPollNewMessagesLoopWhenXReadGroupResultReturnsRedisNil(t *testing.T) {
	client := &stubRedisClient{
		nilValueErrStr: "redis: nil",
		readGroupErr:   commonredis.RedisError("redis: nil"),
	}
	rs := &redisStreams{
		logger: logger.NewLogger("test"),
		client: client,
		clientSettings: &commonredis.Settings{
			ConsumerID:  "group",
			QueueDepth:  10,
			ReadTimeout: commonredis.Duration(time.Second),
		},
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		rs.pollNewMessagesLoop(ctx, "stream", func(context.Context, *pubsub.NewMessage) error { return nil })
		close(done)
	}()
	time.Sleep(2 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pollNewMessagesLoop did not exit after context cancel")
	}
}

// TestPollNewMessagesLoopBlocksWithNegativeReadTimeout checks that readTimeout "-1" (no socket
// timeout) still makes XREADGROUP block, instead of an idle subscription polling in a tight loop.
func TestPollNewMessagesLoopBlocksWithNegativeReadTimeout(t *testing.T) {
	srv := miniredis.RunT(t)
	log := logger.NewLogger("test")
	client, settings, err := commonredis.ParseClientFromProperties(map[string]string{
		"redisHost":   srv.Addr(),
		"readTimeout": "-1",
	}, mdata.PubSubType, t.Context(), &log)
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	require.Negative(t, time.Duration(settings.ReadTimeout))

	settings.ConsumerID = "group"
	require.NoError(t, client.XGroupCreateMkStream(t.Context(), "stream", "group", "0"))
	rs := &redisStreams{logger: log, client: client, clientSettings: settings}

	before := srv.CommandCount()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		rs.pollNewMessagesLoop(ctx, "stream", func(context.Context, *pubsub.NewMessage) error { return nil })
		close(done)
	}()
	time.Sleep(300 * time.Millisecond)
	calls := srv.CommandCount() - before
	cancel()
	// Closing the client ends the blocked XREADGROUP, which ignores ctx cancelation.
	client.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pollNewMessagesLoop did not exit after context cancel")
	}

	// A blocking read stays in one XREADGROUP for the whole window (at most 2 if the window
	// starts just as a call returns). A non-blocking read loops thousands of times.
	assert.LessOrEqual(t, calls, 2, "XREADGROUP calls in 300ms of idle polling")
}

func generateRedisStreamTestData(messageCount int, data string, metadata string) []commonredis.RedisXMessage {
	generateXMessage := func(id int) commonredis.RedisXMessage {
		values := map[string]interface{}{
			"data": data,
		}

		if metadata != "" {
			values["metadata"] = "{\"mymetadata\": \"" + metadata + "\"}"
		}

		return commonredis.RedisXMessage{
			ID:     strconv.Itoa(id),
			Values: values,
		}
	}

	xmessageArray := make([]commonredis.RedisXMessage, messageCount)
	for i := range xmessageArray {
		xmessageArray[i] = generateXMessage(i)
	}

	return xmessageArray
}

type stubRedisClient struct {
	ackCount       int
	ackErr         error
	ackStream      string
	ackGroup       string
	ackMessageID   string
	nilValueErrStr string // default "nil", used "redis: nil" to test nil key handling
	pendingResult  []commonredis.RedisXPendingExt
	claimErr       error // if set, XClaimResult returns (nil, claimErr)
	xPendingErr    error // if set, XPendingExtResult returns (nil, xPendingErr)
	readGroupErr   error // if set, XReadGroupResult returns (nil, readGroupErr)

	justIDLock  sync.Mutex
	justIDCalls [][]string // message IDs passed to each XClaimJustIDResult call
}

func (s *stubRedisClient) recordedJustIDCalls() [][]string {
	s.justIDLock.Lock()
	defer s.justIDLock.Unlock()

	return append([][]string(nil), s.justIDCalls...)
}

func (s *stubRedisClient) IsNilValueError(err error) bool {
	return err != nil && err.Error() == s.nilValueErrStr
}

func (s *stubRedisClient) Context() context.Context {
	return context.Background()
}

func (s *stubRedisClient) DoRead(context.Context, ...interface{}) (interface{}, error) {
	return nil, nil
}

func (s *stubRedisClient) DoWrite(context.Context, ...interface{}) error {
	return nil
}

func (s *stubRedisClient) Del(context.Context, ...string) error {
	return nil
}

func (s *stubRedisClient) Get(context.Context, string) (string, error) {
	return "", nil
}

func (s *stubRedisClient) GetDel(context.Context, string) (string, error) {
	return "", nil
}

func (s *stubRedisClient) Close() error {
	return nil
}

func (s *stubRedisClient) PingResult(context.Context) (string, error) {
	return "", nil
}

func (s *stubRedisClient) ConfigurationSubscribe(context.Context, *commonredis.ConfigurationSubscribeArgs) {
}

func (s *stubRedisClient) SetNX(context.Context, string, interface{}, time.Duration) (*bool, error) {
	return nil, nil
}

func (s *stubRedisClient) EvalInt(context.Context, string, []string, ...interface{}) (*int, error, error) {
	i := 0
	return &i, nil, nil
}

func (s *stubRedisClient) XAdd(context.Context, string, int64, string, map[string]interface{}) (string, error) {
	return "", nil
}

func (s *stubRedisClient) XGroupCreateMkStream(context.Context, string, string, string) error {
	return nil
}

func (s *stubRedisClient) XAck(ctx context.Context, stream string, group string, messageID string) error {
	s.ackCount++
	s.ackStream = stream
	s.ackGroup = group
	s.ackMessageID = messageID
	return s.ackErr
}

func (s *stubRedisClient) XReadGroupResult(context.Context, string, string, []string, int64, time.Duration) ([]commonredis.RedisXStream, error) {
	if s.readGroupErr != nil {
		return nil, s.readGroupErr
	}
	return nil, nil
}

func (s *stubRedisClient) XPendingExtResult(context.Context, string, string, string, string, int64) ([]commonredis.RedisXPendingExt, error) {
	if s.xPendingErr != nil {
		return nil, s.xPendingErr
	}
	if s.pendingResult != nil {
		result := s.pendingResult
		s.pendingResult = nil // so next call returns empty and reclaimPendingMessages loop exits
		return result, nil
	}
	return nil, nil
}

func (s *stubRedisClient) XClaimResult(context.Context, string, string, string, time.Duration, []string) ([]commonredis.RedisXMessage, error) {
	if s.claimErr != nil {
		return nil, s.claimErr
	}
	return nil, nil
}

func (s *stubRedisClient) XClaimJustIDResult(_ context.Context, _ string, _ string, _ string, _ time.Duration, messageIDs []string) ([]string, error) {
	s.justIDLock.Lock()
	defer s.justIDLock.Unlock()

	s.justIDCalls = append(s.justIDCalls, append([]string(nil), messageIDs...))

	return messageIDs, nil
}

func (s *stubRedisClient) TxPipeline() commonredis.RedisPipeliner {
	return &stubRedisPipeliner{}
}

func (s *stubRedisClient) TTLResult(context.Context, string) (time.Duration, error) {
	return 0, nil
}

type stubRedisPipeliner struct{}

func (p *stubRedisPipeliner) Exec(context.Context) error {
	return nil
}

func (p *stubRedisPipeliner) Do(context.Context, ...interface{}) {}

// TestKeepAliveResetsIdleTimeOfHeldEntries covers the case this keep-alive exists for: messages
// that have been read from the stream but are still waiting for a free worker. Their idle time
// is already running, so without the keep-alive they cross processingTimeout and are redelivered
// while the first delivery is still outstanding.
func TestKeepAliveResetsIdleTimeOfHeldEntries(t *testing.T) {
	client := &stubRedisClient{}
	testRedisStream := &redisStreams{
		logger: logger.NewLogger("test"),
		client: client,
		clientSettings: &commonredis.Settings{
			ConsumerID:             "group",
			ProcessingTimeout:      time.Minute,
			RedeliverInterval:      time.Second,
			EntryKeepAliveInterval: 10 * time.Millisecond,
		},
	}
	// Queue depth of 1 against no workers, so the second message stays buffered: exactly the
	// state that used to age out of processingTimeout unnoticed.
	testRedisStream.queue = make(chan redisMessageWrapper, 1)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go testRedisStream.keepAliveLoop(ctx, "stream")

	handler := func(context.Context, *pubsub.NewMessage) error { return nil }
	go testRedisStream.enqueueMessages(ctx, "stream", handler, generateRedisStreamTestData(2, "data", "md"))

	require.Eventually(t, func() bool {
		for _, ids := range client.recordedJustIDCalls() {
			if len(ids) == 2 {
				return true
			}
		}

		return false
	}, time.Second, 10*time.Millisecond, "both the buffered and the queued entry should be kept alive")

	// Draining and acknowledging a message must stop the keep-alive for it, so that a message
	// this consumer is no longer working on can still be reclaimed.
	msg := <-testRedisStream.queue
	require.NoError(t, testRedisStream.processMessage(msg))

	assert.Len(t, testRedisStream.heldEntries("stream"), 1)
}

// TestKeepAliveDisabled verifies the opt-out restores the previous behaviour.
func TestKeepAliveDisabled(t *testing.T) {
	client := &stubRedisClient{}
	testRedisStream := &redisStreams{
		logger: logger.NewLogger("test"),
		client: client,
		clientSettings: &commonredis.Settings{
			ConsumerID:             "group",
			ProcessingTimeout:      time.Minute,
			RedeliverInterval:      time.Second,
			EntryKeepAliveInterval: 0,
		},
	}
	testRedisStream.queue = make(chan redisMessageWrapper, 10)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	handler := func(context.Context, *pubsub.NewMessage) error { return nil }
	testRedisStream.enqueueMessages(ctx, "stream", handler, generateRedisStreamTestData(2, "data", "md"))

	done := make(chan struct{})
	go func() {
		defer close(done)
		testRedisStream.keepAliveLoop(ctx, "stream")
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("keepAliveLoop should return immediately when disabled")
	}

	assert.Empty(t, client.recordedJustIDCalls())
}

// TestHeldEntryRefcounting covers a message being held more than once, which happens when an
// entry is reclaimed while a previous delivery of it is still outstanding. The first delivery
// finishing must not stop the keep-alive for the one still in flight.
func TestHeldEntryRefcounting(t *testing.T) {
	r := &redisStreams{logger: logger.NewLogger("test")}

	assert.Empty(t, r.heldEntries("stream"), "no entries held yet")

	r.holdEntry("stream", "1-0")
	r.holdEntry("stream", "1-0")
	r.holdEntry("stream", "2-0")
	assert.ElementsMatch(t, []string{"1-0", "2-0"}, r.heldEntries("stream"))

	// Releasing one of the two holds on 1-0 must keep it alive for the other.
	r.releaseEntry("stream", "1-0")
	assert.ElementsMatch(t, []string{"1-0", "2-0"}, r.heldEntries("stream"))

	r.releaseEntry("stream", "1-0")
	assert.Equal(t, []string{"2-0"}, r.heldEntries("stream"))

	r.releaseEntry("stream", "2-0")
	assert.Empty(t, r.heldEntries("stream"))

	// Releasing an entry that is not held, or one on an unknown stream, is a no-op.
	r.releaseEntry("stream", "2-0")
	r.releaseEntry("other", "1-0")
	assert.Empty(t, r.heldEntries("stream"))
	assert.Empty(t, r.heldEntries("other"))
}

// TestEnqueueHoldsWholeBatchWhileBlocked covers the case where the queue fills part-way through a
// batch. Every message the read returned is already pending in Redis, so all of them must be kept
// alive even while enqueueMessages is blocked on the channel, not just the ones handed to a worker.
func TestEnqueueHoldsWholeBatchWhileBlocked(t *testing.T) {
	r := &redisStreams{
		logger:         logger.NewLogger("test"),
		client:         &stubRedisClient{},
		clientSettings: &commonredis.Settings{ConsumerID: "group"},
	}
	// Capacity 1 against a batch of 3 and no workers draining, so the send blocks on the
	// second message with the third still untouched.
	r.queue = make(chan redisMessageWrapper, 1)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		r.enqueueMessages(ctx, "stream", func(context.Context, *pubsub.NewMessage) error { return nil },
			generateRedisStreamTestData(3, "data", "md"))
	}()

	// Wait until the first message is on the queue as well as all three being held, so the
	// enqueue is genuinely blocked on the second. Without the queue check, cancelling could
	// land while the loop is still on the first message, where the send is also ready.
	require.Eventually(t, func() bool {
		return len(r.heldEntries("stream")) == 3 && len(r.queue) == 1
	}, time.Second, 10*time.Millisecond, "all three entries should be held while the enqueue is blocked")

	// Cancelling must release the entries that never made it onto the queue, so that a
	// consumer which is going away stops keeping them alive and they can be reclaimed.
	cancel()
	<-done

	assert.Len(t, r.heldEntries("stream"), 1, "only the message already queued should still be held")
}
