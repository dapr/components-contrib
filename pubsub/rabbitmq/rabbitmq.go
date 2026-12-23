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

package rabbitmq

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	amqp "github.com/rabbitmq/amqp091-go"

	common "github.com/dapr/components-contrib/common/component/rabbitmq"
	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/pubsub"
	"github.com/dapr/kit/logger"
	kitstrings "github.com/dapr/kit/strings"
)

const (
	fanoutExchangeKind              = "fanout"
	logMessagePrefix                = "rabbitmq pub/sub:"
	errorMessagePrefix              = "rabbitmq pub/sub error:"
	errorChannelNotInitialized      = "channel not initialized"
	errorChannelConnection          = "channel/connection is not open"
	errorInvalidQueueType           = "invalid queue type"
	defaultDeadLetterExchangeFormat = "dlx-%s"
	defaultDeadLetterQueueFormat    = "dlq-%s"

	publishMaxRetries       = 3
	publishRetryWaitSeconds = 2
	defaultHeartbeat        = 10 * time.Second
	defaultLocale           = "en_US"

	argQueueMode                       = "x-queue-mode"
	argMaxLength                       = "x-max-length"
	argMaxLengthBytes                  = "x-max-length-bytes"
	argDeadLetterExchange              = "x-dead-letter-exchange"
	argMaxPriority                     = "x-max-priority"
	argSingleActiveConsumer            = "x-single-active-consumer"
	propertyClientName                 = "connection_name"
	queueModeLazy                      = "lazy"
	reqMetadataRoutingKey              = "routingKey"
	reqMetadataQueueTypeKey            = "queueType" // at the moment, only supporting classic and quorum queues
	reqMetadataSingleActiveConsumerKey = "singleActiveConsumer"
	reqMetadataMaxLenKey               = "maxLen"
	reqMetadataMaxLenBytesKey          = "maxLenBytes"
)

// errTerminalSubscription marks a failure that retrying cannot fix, because it
// is caused by the component or subscription configuration rather than by the
// state of the broker. Retrying these is actively harmful on the subscribe
// path: a failed declare is a channel exception, so the retry redials and
// reset() drops the connection shared by every other subscription and
// publisher on this component.
var errTerminalSubscription = errors.New("subscription configuration is not valid")

// RabbitMQ allows sending/receiving messages in pub/sub format.
type rabbitMQ struct {
	connection        rabbitMQConnectionBroker
	channel           rabbitMQChannelBroker
	channelMutex      sync.RWMutex
	connectionCount   int
	metadata          *rabbitmqMetadata
	declaredExchanges map[string]bool

	connectionDial func(protocol, uri, clientName string, heartBeat time.Duration, tlsCfg *tls.Config, externalSasl bool) (rabbitMQConnectionBroker, rabbitMQChannelBroker, error)
	closeCh        chan struct{}
	closed         atomic.Bool
	wg             sync.WaitGroup

	logger logger.Logger
}

// interface used to allow unit testing.
//
//nolint:interfacebloat
type rabbitMQChannelBroker interface {
	PublishWithContext(ctx context.Context, exchange string, key string, mandatory bool, immediate bool, msg amqp.Publishing) error
	PublishWithDeferredConfirmWithContext(ctx context.Context, exchange string, key string, mandatory bool, immediate bool, msg amqp.Publishing) (*amqp.DeferredConfirmation, error)
	QueueDeclare(name string, durable bool, autoDelete bool, exclusive bool, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueDeclarePassive(name string, durable bool, autoDelete bool, exclusive bool, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueBind(name string, key string, exchange string, noWait bool, args amqp.Table) error
	Consume(queue string, consumer string, autoAck bool, exclusive bool, noLocal bool, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error)
	Cancel(consumer string, noWait bool) error
	Nack(tag uint64, multiple bool, requeue bool) error
	Ack(tag uint64, multiple bool) error
	ExchangeDeclare(name string, kind string, durable bool, autoDelete bool, internal bool, noWait bool, args amqp.Table) error
	ExchangeDeclarePassive(name string, kind string, durable bool, autoDelete bool, internal bool, noWait bool, args amqp.Table) error
	Qos(prefetchCount, prefetchSize int, global bool) error
	Confirm(noWait bool) error
	Close() error
	IsClosed() bool
}

// interface used to allow unit testing.
type rabbitMQConnectionBroker interface {
	Close() error
	// MaxFrameSize returns the negotiated maximum frame size in bytes, or 0 if
	// there is no limit.
	MaxFrameSize() int
}

// amqpConnection adapts *amqp.Connection to rabbitMQConnectionBroker.
type amqpConnection struct {
	*amqp.Connection
}

func (c amqpConnection) MaxFrameSize() int {
	return c.Config.FrameSize
}

// NewRabbitMQ creates a new RabbitMQ pub/sub.
func NewRabbitMQ(logger logger.Logger) pubsub.PubSub {
	return &rabbitMQ{
		declaredExchanges: make(map[string]bool),
		logger:            logger,
		connectionDial:    dial,
		closeCh:           make(chan struct{}),
	}
}

func dial(protocol, uri, clientName string, heartBeat time.Duration, tlsCfg *tls.Config, externalSasl bool) (rabbitMQConnectionBroker, rabbitMQChannelBroker, error) {
	var (
		conn *amqp.Connection
		ch   *amqp.Channel
		err  error
		cfg  = amqp.Config{Heartbeat: heartBeat, Locale: defaultLocale} // use default locale of amqp091-go
	)
	if len(clientName) > 0 {
		cfg.Properties = map[string]interface{}{
			propertyClientName: clientName,
		}
	}

	if protocol == protocolAMQPS {
		cfg.TLSClientConfig = tlsCfg
		if externalSasl {
			cfg.SASL = []amqp.Authentication{&amqp.ExternalAuth{}}
		}
	}
	conn, err = amqp.DialConfig(uri, cfg)
	if err != nil {
		return nil, nil, err
	}

	ch, err = conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}

	return amqpConnection{conn}, ch, nil
}

// Init does metadata parsing and connection creation.
func (r *rabbitMQ) Init(_ context.Context, metadata pubsub.Metadata) error {
	meta, err := createMetadata(metadata, r.logger)
	if err != nil {
		return err
	}

	r.metadata = meta

	if meta.ExchangeKind == exchangeKindConsistentHash {
		r.logger.Infof("%s exchange kind is %s: publishers must set the '%s' publish metadata to the partition key, and subscribers must set it to the queue's bucket weight", logMessagePrefix, exchangeKindConsistentHash, reqMetadataRoutingKey)
	}

	if err := r.reconnect(0); err != nil {
		return err
	}

	return nil
}

func (r *rabbitMQ) reconnect(connectionCount int) error {
	r.channelMutex.Lock()
	defer r.channelMutex.Unlock()

	if r.isStopped() {
		// Do not reconnect on stopped service.
		return errors.New("cannot connect after component is stopped")
	}

	r.logger.Infof("%s connectionCount: current=%d reference=%d", logMessagePrefix, r.connectionCount, connectionCount)
	if connectionCount != r.connectionCount {
		// Reconnection request is old.
		r.logger.Infof("%s stale reconnect attempt", logMessagePrefix)

		return nil
	}

	err := r.reset()
	if err != nil {
		return err
	}

	tlsCfg, err := pubsub.ConvertTLSPropertiesToTLSConfig(r.metadata.TLSProperties)
	if err != nil {
		return err
	}

	r.connection, r.channel, err = r.connectionDial(r.metadata.internalProtocol, r.metadata.connectionURI(), r.metadata.ClientName, r.metadata.HeartBeat, tlsCfg, r.metadata.SaslExternal)
	if err != nil {
		_ = r.reset()

		return err
	}

	if r.metadata.PublisherConfirm {
		err = r.channel.Confirm(false)
		if err != nil {
			_ = r.reset()

			return err
		}
	}

	r.connectionCount++

	r.logger.Infof("%s connected with connectionCount=%d", logMessagePrefix, r.connectionCount)

	return nil
}

// nonHeaderPublishKeys are request metadata keys that Dapr or this component
// consume themselves, either as controls (routing key, TTL, priority, raw
// payload) or as AMQP message properties. They are never set as headers.
// CC and BCC are sender-selected distribution headers that RabbitMQ accepts
// only as an array; any other type makes the broker close the channel.
// pubsubName is added by the Dapr runtime when it republishes to a dead-letter
// topic.
var nonHeaderPublishKeys = []string{
	metadata.RawPayloadKey,
	reqMetadataRoutingKey,
	metadata.TTLMetadataKey,
	metadata.TTLInSecondsMetadataKey,
	metadata.PriorityMetadataKey,
	common.MetadataKeyContentType,
	common.MetadataKeyMessageID,
	common.MetadataKeyCorrelationID,
	common.MetadataKeyType,
	"CC",
	"BCC",
	"pubsubName",
}

const (
	// cloudEventMetadataPrefix is the prefix of the keys the Dapr runtime
	// reads to override CloudEvent fields. Their values are already in the body.
	cloudEventMetadataPrefix = "cloudevent."
	// maxHeaderKeyLength is the maximum length of an AMQP field-table key.
	maxHeaderKeyLength = 255
	// defaultMaxPublishHeadersSize is the maximum estimated size of the encoded
	// headers table when the negotiated frame size is unknown. It is below the
	// default frame_max of RabbitMQ (131072 bytes).
	defaultMaxPublishHeadersSize = 120 * 1024
	// framePropertiesOverhead is reserved in a frame for the frame header and the
	// other message properties, which share the content header frame with the
	// headers table.
	framePropertiesOverhead = 1024
)

// publishHeaders builds the AMQP headers for a publish request from its
// metadata. It skips the keys in nonHeaderPublishKeys (case-insensitive), keys
// starting with "cloudevent.", empty values, keys longer than 255 bytes
// (which AMQP cannot encode) and keys matching the excludeHeaderMetaRegex
// component metadata. It returns nil when there is nothing to set and an error
// when the headers are larger than maxSize bytes, which cannot be sent.
func (r *rabbitMQ) publishHeaders(reqMetadata map[string]string, maxSize int) (amqp.Table, error) {
	var (
		headers amqp.Table
		size    int
	)
	for k, v := range reqMetadata {
		if v == "" || isNonHeaderPublishKey(k) || strings.HasPrefix(k, cloudEventMetadataPrefix) {
			continue
		}
		if len(k) > maxHeaderKeyLength {
			r.logger.Debugf("%s metadata key %q is longer than %d bytes and is not set as a header", logMessagePrefix, k[:32]+"...", maxHeaderKeyLength)

			continue
		}
		if r.metadata.excludeHeaderMetaRegex != nil && r.metadata.excludeHeaderMetaRegex.MatchString(k) {
			continue
		}
		// key (1 + len), value type (1), value (4 + len)
		size += len(k) + len(v) + 6
		if size > maxSize {
			return nil, fmt.Errorf("%s publish metadata set as headers exceeds the maximum size of %d bytes", errorMessagePrefix, maxSize)
		}
		if headers == nil {
			headers = make(amqp.Table, len(reqMetadata))
		}
		headers[k] = v
	}

	return headers, nil
}

// maxPublishHeadersSize returns the maximum size of the headers table, derived
// from the frame size negotiated with the broker.
func (r *rabbitMQ) maxPublishHeadersSize() int {
	r.channelMutex.RLock()
	defer r.channelMutex.RUnlock()

	if r.connection != nil {
		if frameSize := r.connection.MaxFrameSize(); frameSize > framePropertiesOverhead {
			return frameSize - framePropertiesOverhead
		}
	}

	return defaultMaxPublishHeadersSize
}

func isNonHeaderPublishKey(key string) bool {
	return slices.ContainsFunc(nonHeaderPublishKeys, func(k string) bool {
		return strings.EqualFold(k, key)
	})
}

func (r *rabbitMQ) publishSync(ctx context.Context, req *pubsub.PublishRequest, headers amqp.Table) (rabbitMQChannelBroker, int, error) {
	r.channelMutex.Lock()
	defer r.channelMutex.Unlock()

	if r.channel == nil {
		return r.channel, r.connectionCount, errors.New(errorChannelNotInitialized)
	}

	if err := r.ensureExchangeDeclared(r.channel, req.Topic, r.metadata.ExchangeKind, r.metadata.Durable, r.metadata.DeleteWhenUnused, r.metadata.isPassiveExchangeDeclare()); err != nil {
		r.logger.Errorf("%s publishing to %s failed in ensureExchangeDeclared: %v", logMessagePrefix, req.Topic, err)

		return r.channel, r.connectionCount, err
	}
	routingKey := ""
	if val, ok := req.Metadata[reqMetadataRoutingKey]; ok && val != "" {
		routingKey = val
	}

	ttl, ok, err := metadata.TryGetTTL(req.Metadata)
	if err != nil {
		r.logger.Warnf("%s publishing to %s failed to parse TryGetTTL: %v, it is ignored.", logMessagePrefix, req.Topic, err)
	}
	var expiration string
	if ok {
		// RabbitMQ expects the duration in ms
		expiration = strconv.FormatInt(ttl.Milliseconds(), 10)
	} else if r.metadata.DefaultQueueTTL != nil {
		expiration = strconv.FormatInt(r.metadata.DefaultQueueTTL.Milliseconds(), 10)
	}

	p := amqp.Publishing{
		ContentType:  "text/plain",
		Body:         req.Data,
		DeliveryMode: r.metadata.DeliveryMode,
		Expiration:   expiration,
	}

	// Pass the request metadata through as AMQP message headers. This lets
	// callers propagate values such as traceparent/tracestate or custom headers
	// to consumers and headers exchanges.
	p.Headers = headers

	priority, ok, err := metadata.TryGetPriority(req.Metadata)
	if err != nil {
		r.logger.Warnf("%s publishing to %s failed to parse priority: %v, it is ignored.", logMessagePrefix, req.Topic, err)
	}

	if ok {
		p.Priority = priority
	}

	common.ApplyMetadataToPublishing(req.Metadata, &p)

	confirm, err := r.channel.PublishWithDeferredConfirmWithContext(ctx, req.Topic, routingKey, false, false, p)
	if err != nil {
		r.logger.Errorf("%s publishing to %s failed in channel.Publish: %v", logMessagePrefix, req.Topic, err)

		return r.channel, r.connectionCount, err
	}

	// confirm will be nil if are not requesting publish confirmations
	if confirm != nil {
		// Blocks until the server confirms
		if err = confirmationError(confirm); err != nil {
			r.logger.Errorf("%s publishing to %s failed: %v", logMessagePrefix, req.Topic, err)

			return r.channel, r.connectionCount, err
		}
	}

	return r.channel, r.connectionCount, nil
}

// confirmationError waits for the broker's confirmation and returns an error if the broker did not ack the message.
func confirmationError(confirm interface{ Wait() bool }) error {
	if !confirm.Wait() {
		return errors.New("did not receive confirmation of publishing")
	}

	return nil
}

func (r *rabbitMQ) Publish(ctx context.Context, req *pubsub.PublishRequest) error {
	if r.closed.Load() {
		return pubsub.NewTerminalError(errors.New("component is closed"))
	}

	r.logger.Debugf("%s publishing message to %s", logMessagePrefix, req.Topic)

	// Build and validate the headers once: a failure here cannot be fixed by a retry.
	var headers amqp.Table
	if r.metadata.PublishMetadataAsHeaders {
		var err error
		headers, err = r.publishHeaders(req.Metadata, r.maxPublishHeadersSize())
		if err != nil {
			return pubsub.NewTerminalError(err)
		}
	}

	attempt := 0
	for {
		attempt++
		channel, connectionCount, err := r.publishSync(ctx, req, headers)
		if err == nil {
			return nil
		}
		if attempt >= publishMaxRetries {
			r.logger.Errorf("%s publishing failed: %v", logMessagePrefix, err)
			return pubsub.NewRetriableError(err)
		}
		if mustReconnect(channel, err) {
			r.logger.Warnf("%s publisher is reconnecting in %s ...", logMessagePrefix, r.metadata.ReconnectWait.String())
			select {
			case <-time.After(r.metadata.ReconnectWait):
			case <-ctx.Done():
				return nil
			}

			_ = r.reconnect(connectionCount) //nolint:errcheck // legacy behavior preserved
		} else {
			r.logger.Warnf("%s publishing attempt (%d/%d) failed: %v", logMessagePrefix, attempt, publishMaxRetries, err)
			select {
			case <-time.After(publishRetryWaitSeconds * time.Second):
			case <-ctx.Done():
				return nil
			}
		}
	}
}

func (r *rabbitMQ) Subscribe(ctx context.Context, req pubsub.SubscribeRequest, handler pubsub.Handler) error {
	if r.closed.Load() {
		return errors.New("component is closed")
	}

	queueName := req.Metadata[metadataQueueNameKey]
	if queueName == "" {
		if r.metadata.ConsumerID == "" {
			return errors.New("consumerID is required for subscriptions that don't specify a queue name")
		}
		queueName = fmt.Sprintf("%s-%s", r.metadata.ConsumerID, req.Topic)
	}

	r.logger.Infof("%s subscribe to topic/queue '%s/%s'", logMessagePrefix, req.Topic, queueName)

	// Do not set a timeout on the context, as we're just waiting for the first ack; we're using a semaphore instead
	// Buffered and never closed: subscribeForever sends at most once, and
	// closing here would race that send once the timeout below fires, which
	// panics the sidecar.
	ackCh := make(chan error, 1)

	subctx, cancel := context.WithCancel(ctx)
	r.wg.Add(2)
	go func() {
		defer r.wg.Done()
		r.subscribeForever(subctx, req, queueName, handler, ackCh)
	}()
	go func() {
		defer r.wg.Done()
		defer cancel()
		select {
		case <-subctx.Done():
		case <-r.closeCh:
		}
	}()

	// Wait for the ack for 1 minute or return an error
	select {
	case <-time.After(time.Minute):
		return fmt.Errorf("failed to subscribe to %s", queueName)
	case err := <-ackCh:
		if err != nil {
			return fmt.Errorf("error not retriable for %s: %w", queueName, err)
		}

		return nil
	}
}

// this function call should be wrapped by channelMutex.
func (r *rabbitMQ) prepareSubscription(channel rabbitMQChannelBroker, req pubsub.SubscribeRequest, queueName string) (*amqp.Queue, error) {
	routingKeys := strings.Split(req.Metadata[reqMetadataRoutingKey], ",")
	// Validated before anything is declared on the broker, so an unusable
	// subscription never leaves a queue behind.
	if err := r.validateBindingRoutingKeys(req.Topic, queueName, routingKeys); err != nil {
		return nil, err
	}

	err := r.ensureExchangeDeclared(channel, req.Topic, r.metadata.ExchangeKind, r.metadata.Durable, r.metadata.DeleteWhenUnused, r.metadata.isPassiveExchangeDeclare())
	if err != nil {
		r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in ensureExchangeDeclared: %v", logMessagePrefix, req.Topic, queueName, err)

		return nil, err
	}

	// In passive mode the queue and its arguments belong to the external owner
	// and RabbitMQ ignores every argument but the name, so none of the argument
	// handling below applies - including its validation, which would otherwise
	// reject queue types this component cannot declare but can consume from.
	if r.metadata.isPassiveQueueDeclare() {
		return r.preparePassiveSubscription(channel, req, queueName)
	}

	queueType := r.metadata.QueueType
	if val := strings.ToLower(req.Metadata[reqMetadataQueueTypeKey]); val != "" {
		if !queueTypeValid(val) {
			return nil, fmt.Errorf("invalid queue type %s. Valid types are %s and %s", val, amqp.QueueTypeClassic, amqp.QueueTypeQuorum)
		}
		queueType = val
	}

	if queueType == amqp.QueueTypeQuorum {
		if !r.metadata.Durable {
			return nil, fmt.Errorf("%s quorum queues require %s to be true and queue '%s' resolved to %s: %w", errorMessagePrefix, metadataDurableKey, queueName, amqp.QueueTypeQuorum, errTerminalSubscription)
		}
		if r.metadata.DeleteWhenUnused {
			return nil, fmt.Errorf("%s quorum queues require %s to be false and queue '%s' resolved to %s: %w", errorMessagePrefix, metadataDeleteWhenUnusedKey, queueName, amqp.QueueTypeQuorum, errTerminalSubscription)
		}
		if val, ok := req.Metadata[metadataMaxPriority]; ok && val != "" {
			return nil, fmt.Errorf("%s %s is only supported by %s queues and queue '%s' resolved to %s: %w", errorMessagePrefix, metadataMaxPriority, amqp.QueueTypeClassic, queueName, amqp.QueueTypeQuorum, errTerminalSubscription)
		}
	}

	var args amqp.Table
	if r.metadata.EnableDeadLetter {
		// declare dead letter exchange
		dlxName := fmt.Sprintf(defaultDeadLetterExchangeFormat, queueName)
		dlqName := fmt.Sprintf(defaultDeadLetterQueueFormat, queueName)
		// dead letter exchange is always durable
		// The dead letter exchange is named from consumerID and topic at
		// runtime, so it is this component's object regardless of who owns the
		// topic exchange: always declare it actively.
		err = r.ensureExchangeDeclared(channel, dlxName, fanoutExchangeKind, true, r.metadata.DeleteWhenUnused, false)
		if err != nil {
			r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in ensureExchangeDeclared: %v", logMessagePrefix, req.Topic, dlqName, err)

			return nil, err
		}
		var q amqp.Queue
		dlqArgs := r.metadata.formatQueueDeclareArgs(nil)
		// the dead letter queue is quorum only when the component-level
		// queueType is quorum: deployments that predate this field have a
		// classic dead letter queue on the broker even when the subscription
		// sets queueType, and typing it now would fail its redeclaration
		if r.metadata.QueueType == amqp.QueueTypeQuorum && queueType == amqp.QueueTypeQuorum {
			dlqArgs[amqp.QueueTypeArg] = amqp.QueueTypeQuorum
		} else {
			// dead letter queue use lazy mode, keeping as many messages as possible on disk to reduce RAM usage
			// (x-queue-mode is a classic-queue-only argument)
			dlqArgs[argQueueMode] = queueModeLazy
		}
		q, err = r.declareQueue(channel, dlqName, true, r.metadata.DeleteWhenUnused, dlqArgs)
		if err != nil {
			r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in queue declare: %v", logMessagePrefix, req.Topic, dlqName, err)

			return nil, err
		}
		err = channel.QueueBind(q.Name, "", dlxName, false, nil)
		if err != nil {
			r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in channel.QueueBind: %v", logMessagePrefix, req.Topic, dlqName, err)

			return nil, err
		}
		r.logger.Infof("%s declared dead letter exchange for queue '%s' bind dead letter queue '%s' to dead letter exchange '%s'", logMessagePrefix, queueName, dlqName, dlxName)
		args = amqp.Table{argDeadLetterExchange: dlxName}
	}
	args = r.metadata.formatQueueDeclareArgs(args)

	// use priority queue if configured on subscription
	if val, ok := req.Metadata[metadataMaxPriority]; ok && val != "" {
		parsedVal, pErr := strconv.ParseUint(val, 10, 0)
		if pErr != nil {
			r.logger.Errorf("%s prepareSubscription error: can't parse maxPriority %s value on subscription metadata for topic/queue `%s/%s`: %s", logMessagePrefix, val, req.Topic, queueName, pErr)
			return nil, pErr
		}

		var mp uint8
		if parsedVal > 255 {
			mp = math.MaxUint8
		} else {
			mp = uint8(parsedVal) // bounded by check above
		}

		args[argMaxPriority] = mp
	}

	args[amqp.QueueTypeArg] = queueType

	// Applying x-single-active-consumer if defined at subscription level
	if val := req.Metadata[reqMetadataSingleActiveConsumerKey]; kitstrings.IsTruthy(val) {
		args[argSingleActiveConsumer] = true
	}

	// Applying x-max-length-bytes if defined at subscription level
	if val, ok := req.Metadata[reqMetadataMaxLenBytesKey]; ok && val != "" {
		parsedVal, pErr := strconv.ParseUint(val, 10, 0)
		if pErr != nil {
			r.logger.Errorf("%s prepareSubscription error: can't parse %s value on subscription metadata for topic/queue `%s/%s`: %s", logMessagePrefix, argMaxLengthBytes, req.Topic, queueName, pErr)
			return nil, pErr
		}
		args[argMaxLengthBytes] = parsedVal
	}

	// Applying x-max-length if defined at subscription level
	if val, ok := req.Metadata[reqMetadataMaxLenKey]; ok && val != "" {
		parsedVal, pErr := strconv.ParseUint(val, 10, 0)
		if pErr != nil {
			r.logger.Errorf("%s prepareSubscription error: can't parse %s value on subscription metadata for topic/queue `%s/%s`: %s", logMessagePrefix, argMaxLength, req.Topic, queueName, pErr)
			return nil, pErr
		}
		args[argMaxLength] = parsedVal
	}

	q, err := r.declareQueue(channel, queueName, r.metadata.Durable, r.metadata.DeleteWhenUnused, args)
	if err != nil {
		r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in queue declare: %v", logMessagePrefix, req.Topic, queueName, err)

		return nil, err
	}

	if r.metadata.PrefetchCount > 0 {
		r.logger.Infof("%s setting prefetch count to %s", logMessagePrefix, strconv.Itoa(int(r.metadata.PrefetchCount)))
		err = channel.Qos(int(r.metadata.PrefetchCount), 0, false)
		if err != nil {
			r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in channel.Qos: %v", logMessagePrefix, req.Topic, queueName, err)

			return nil, err
		}
	}

	for i := range routingKeys {
		routingKey := routingKeys[i]
		r.logger.Debugf("%s binding queue '%s' to exchange '%s' with routing key '%s'", logMessagePrefix, q.Name, req.Topic, routingKey)
		err = channel.QueueBind(q.Name, routingKey, req.Topic, false, nil)
		if err != nil {
			r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in channel.QueueBind: %v", logMessagePrefix, req.Topic, queueName, err)

			return nil, err
		}
	}

	return &q, nil
}

// preparePassiveSubscription binds to a queue that is managed outside of Dapr:
// it asserts the queue (and, when dead lettering is enabled, the dead letter
// queue) exists and applies QoS, leaving every declaration and binding to the
// external owner.
func (r *rabbitMQ) preparePassiveSubscription(channel rabbitMQChannelBroker, req pubsub.SubscribeRequest, queueName string) (*amqp.Queue, error) {
	// Dead lettering is part of the queue's definition, so under a passive
	// queue it belongs entirely to the external owner: the component neither
	// declares nor asserts the dead letter objects, and does not require them
	// to follow its own naming convention.
	if r.metadata.EnableDeadLetter {
		r.logger.Warnf("%s %s is '%s': %s is ignored, dead lettering is part of the externally managed definition of queue '%s'", logMessagePrefix, metadataQueueDeclareModeKey, queueDeclareModePassive, metadataEnableDeadLetterKey, queueName)
	}

	q, err := r.declareQueue(channel, queueName, r.metadata.Durable, r.metadata.DeleteWhenUnused, nil)
	if err != nil {
		r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in queue declare: %v", logMessagePrefix, req.Topic, queueName, err)

		return nil, err
	}

	if r.metadata.PrefetchCount > 0 {
		r.logger.Infof("%s setting prefetch count to %s", logMessagePrefix, strconv.Itoa(int(r.metadata.PrefetchCount)))
		if err = channel.Qos(int(r.metadata.PrefetchCount), 0, false); err != nil {
			r.logger.Errorf("%s prepareSubscription for topic/queue '%s/%s' failed in channel.Qos: %v", logMessagePrefix, req.Topic, queueName, err)

			return nil, err
		}
	}

	r.logger.Debugf("%s %s is '%s': leaving the bindings of queue '%s' to their external owner", logMessagePrefix, metadataQueueDeclareModeKey, queueDeclareModePassive, q.Name)

	return &q, nil
}

// declareQueue creates the queue, or asserts that an externally managed one
// exists when queueDeclareMode is passive. RabbitMQ ignores every argument but
// the name on a passive declare, so queue arguments are the external owner's
// responsibility in that mode.
func (r *rabbitMQ) declareQueue(channel rabbitMQChannelBroker, queueName string, durable, autoDelete bool, args amqp.Table) (amqp.Queue, error) {
	if !r.metadata.isPassiveQueueDeclare() {
		r.logger.Infof("%s declaring queue '%s'", logMessagePrefix, queueName)
		q, err := channel.QueueDeclare(queueName, durable, autoDelete, false, false, args)
		if err != nil {
			var amqpErr *amqp.Error
			if errors.As(err, &amqpErr) && amqpErr.Code == amqp.PreconditionFailed {
				return q, fmt.Errorf(
					"%w: queue '%s' already exists with properties that differ from the ones this component declares (durable=%t, autoDelete=%t, arguments=%v). "+
						"Either align the existing queue with those properties, or set %s to %q so that this component uses the existing queue instead of declaring its own: %w",
					err, queueName, durable, autoDelete, args, metadataQueueDeclareModeKey, queueDeclareModePassive, errTerminalSubscription)
			}
		}

		return q, err
	}

	r.logger.Debugf("%s passively declaring queue '%s'", logMessagePrefix, queueName)
	q, err := channel.QueueDeclarePassive(queueName, durable, autoDelete, false, false, nil)
	if err != nil {
		var amqpErr *amqp.Error
		if errors.As(err, &amqpErr) && amqpErr.Code == amqp.NotFound {
			return q, fmt.Errorf(
				"%w: queue '%s' does not exist and %s is %q, so this component will not create it. "+
					"Create the queue and its bindings out-of-band (for example with the RabbitMQ Cluster Kubernetes Topology Operator), or remove %s to let this component declare them: %w",
				err, queueName, metadataQueueDeclareModeKey, queueDeclareModePassive, metadataQueueDeclareModeKey, errTerminalSubscription)
		}
	}

	return q, err
}

// validateBindingRoutingKeys rejects binding keys that the configured exchange
// kind cannot accept, so that the failure is reported against the component
// configuration rather than as an opaque channel error from the broker.
func (r *rabbitMQ) validateBindingRoutingKeys(topic, queueName string, routingKeys []string) error {
	// Not our binding to make.
	if r.metadata.isPassiveQueueDeclare() {
		return nil
	}

	if r.metadata.ExchangeKind != exchangeKindConsistentHash {
		return nil
	}

	// A consistent hash exchange has one effective ring binding per
	// destination, so a list of weights would silently leave only one of them
	// in force.
	if len(routingKeys) != 1 {
		return fmt.Errorf(
			"%s prepareSubscription for topic/queue '%s/%s': exchange kind %s takes exactly one '%s' value, the bucket weight of this queue, got %d: %w",
			errorMessagePrefix, topic, queueName, exchangeKindConsistentHash, reqMetadataRoutingKey, len(routingKeys), errTerminalSubscription)
	}

	// For a consistent hash exchange the binding key is the weight of the bound
	// queue, which must be a positive integer.
	// Validate the exact values that will be bound: trimming here but binding
	// the original would let " 10 " pass and still reach the broker as a
	// non-integer binding key.
	for _, routingKey := range routingKeys {
		weight, err := strconv.ParseUint(routingKey, 10, 32)
		if err != nil || weight == 0 {
			return fmt.Errorf(
				"%s prepareSubscription for topic/queue '%s/%s': exchange kind %s requires the '%s' subscription metadata to be a positive integer bucket weight, got %q: %w",
				errorMessagePrefix, topic, queueName, exchangeKindConsistentHash, reqMetadataRoutingKey, routingKey, errTerminalSubscription)
		}
	}

	return nil
}

// ensureSubscription declares the subscription's topology and registers its
// consumer in one critical section. Every subscription and publisher of this
// component shares one channel, and amqp091-go pairs a synchronous method with
// whichever reply reaches the channel next, so a basic.consume issued while
// another subscription is declaring its queue can take that subscription's
// reply and both fail with "unexpected command received" (#4724). step names
// the call that failed.
func (r *rabbitMQ) ensureSubscription(req pubsub.SubscribeRequest, queueName, consumerTag string) (channel rabbitMQChannelBroker, connectionCount int, msgs <-chan amqp.Delivery, step string, err error) {
	r.channelMutex.Lock()
	defer r.channelMutex.Unlock()

	if r.channel == nil {
		return nil, r.connectionCount, nil, "ensureSubscription", errors.New(errorChannelNotInitialized)
	}

	q, err := r.prepareSubscription(r.channel, req, queueName)
	if err != nil {
		return r.channel, r.connectionCount, nil, "ensureSubscription", err
	}

	msgs, err = r.channel.Consume(
		q.Name,
		consumerTag,        // unique consumerID per subscription attempt
		r.metadata.AutoAck, // autoAck
		false,              // exclusive
		false,              // noLocal
		false,              // noWait
		nil,
	)
	if err != nil {
		// The broker can accept the registration even when Consume reports an
		// error, so do not leave a registration that did land behind holding
		// its prefetch allowance.
		r.cancelConsumer(r.channel, consumerTag)
		return r.channel, r.connectionCount, nil, "channel.Consume", err
	}

	r.logger.Debugf("%s registered consumer %s for queue %s", logMessagePrefix, consumerTag, q.Name)

	return r.channel, r.connectionCount, msgs, "", nil
}

// cancelConsumer cancels with noWait=true: that sends basic.cancel without
// waiting for a reply, so it cannot take another command's reply and needs no
// channelMutex, and it does not block if the channel is closing.
func (r *rabbitMQ) cancelConsumer(channel rabbitMQChannelBroker, consumerTag string) {
	if err := channel.Cancel(consumerTag, true); err != nil {
		r.logger.Debugf("%s failed to cancel consumer %s: %v", logMessagePrefix, consumerTag, err)
	}
}

func (r *rabbitMQ) subscribeForever(ctx context.Context, req pubsub.SubscribeRequest, queueName string, handler pubsub.Handler, ackCh chan error) {
	for {
		var (
			err             error
			errFuncName     string
			connectionCount int
			channel         rabbitMQChannelBroker
			msgs            <-chan amqp.Delivery
		)
		for {
			// Generate a unique consumer tag to avoid "attempt to reuse consumer tag"
			// errors when re-subscribing, which would cause a connection-level exception
			// and disrupt all other subscriptions sharing this channel.
			// AMQP 0-9-1 limits consumer tags to 255 bytes. Truncate from the
			// left so the UUID suffix (which guarantees uniqueness) is preserved.
			consumerTag := queueName + "-" + uuid.NewString()
			const maxConsumerTagLen = 255
			if len(consumerTag) > maxConsumerTagLen {
				consumerTag = consumerTag[len(consumerTag)-maxConsumerTagLen:]
			}
			channel, connectionCount, msgs, errFuncName, err = r.ensureSubscription(req, queueName, consumerTag)
			if err != nil {
				break
			}

			// one-time notification on successful subscribe
			if ackCh != nil {
				ackCh <- nil
				ackCh = nil
			}

			err = r.listenMessages(ctx, channel, msgs, req.Topic, handler)
			r.cancelConsumer(channel, consumerTag)
			if err != nil {
				errFuncName = "listenMessages"
				break
			}
		}

		if err != nil && (errors.Is(err, errTerminalSubscription) || strings.Contains(err.Error(), errorInvalidQueueType)) {
			r.logger.Errorf("%s error in subscription for %s in %s, giving up: %v", logMessagePrefix, queueName, errFuncName, err)
			if ackCh != nil {
				ackCh <- err
			}
			return
		}

		if err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			// Subscription context was canceled
			r.logger.Infof("%s subscription for %s has context canceled", logMessagePrefix, queueName)
			return
		}

		if r.isStopped() {
			r.logger.Infof("%s subscriber for %s is stopped", logMessagePrefix, queueName)
			return
		}

		// print the error if the subscriber is running.
		if err != nil {
			r.logger.Errorf("%s error in subscriber for %s in %s: %v", logMessagePrefix, queueName, errFuncName, err)
		}

		if mustReconnect(channel, err) {
			r.logger.Warnf("%s subscriber is reconnecting in %s ...", logMessagePrefix, r.metadata.ReconnectWait.String())
			select {
			case <-time.After(r.metadata.ReconnectWait):
			case <-ctx.Done():
				r.logger.Infof("%s subscription for %s has context canceled", logMessagePrefix, queueName)
				return
			}
			_ = r.reconnect(connectionCount) //nolint:errcheck // legacy behavior preserved
		}
	}
}

func (r *rabbitMQ) listenMessages(ctx context.Context, channel rabbitMQChannelBroker, msgCh <-chan amqp.Delivery, topic string, handler pubsub.Handler) error {
	var err error
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, more := <-msgCh:
			// Handle case of channel closed
			if !more {
				r.logger.Debugf("%s subscriber channel closed for topic %s", logMessagePrefix, topic)
				return nil
			}

			switch r.metadata.Concurrency {
			case pubsub.Single:
				err = r.handleMessage(ctx, d, topic, handler)
				if err != nil && mustReconnect(channel, err) {
					return err
				}
			case pubsub.Parallel:
				r.wg.Add(1)
				go func(d amqp.Delivery) {
					defer r.wg.Done()
					if err := r.handleMessage(ctx, d, topic, handler); err != nil {
						if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
							r.logger.Errorf("%s error handling message: %v", logMessagePrefix, err)
						}
					}
				}(d)
			}
		}
	}
}

func (r *rabbitMQ) handleMessage(ctx context.Context, d amqp.Delivery, topic string, handler pubsub.Handler) error {
	pubsubMsg := &pubsub.NewMessage{
		Data:     d.Body,
		Topic:    topic,
		Metadata: map[string]string{},
	}

	if r.metadata.PublishMessagePropertiesToMetadata {
		pubsubMsg.Metadata = addAMQPPropertiesToMetadata(d)
	}

	err := handler(ctx, pubsubMsg)

	if err != nil {
		if ctx.Err() != nil {
			r.logger.Debugf("%s context done while handling message from topic '%s'; skipping ack/nack to allow redelivery", logMessagePrefix, topic)
			return err
		}

		r.logger.Errorf("%s handling message from topic '%s', %s", errorMessagePrefix, topic, err)

		if !r.metadata.AutoAck {
			// if message is not auto acked we need to ack/nack
			r.logger.Debugf("%s nacking message '%s' from topic '%s', requeue=%t", logMessagePrefix, d.MessageId, topic, r.metadata.RequeueInFailure)
			if r.metadata.RequeueInFailure {
				// basic.reject marks the delivery as failed, so RabbitMQ >= 4.3 counts it against a quorum queue's
				// delivery-limit. basic.nack with requeue=true is an explicit return there and is never limited.
				err = d.Reject(true)
			} else {
				err = d.Nack(false, false)
			}
			if err != nil {
				r.logger.Errorf("%s error nacking message '%s' from topic '%s', %s", logMessagePrefix, d.MessageId, topic, err)
			}
		}
	} else if !r.metadata.AutoAck {
		// if message is not auto acked we need to ack/nack
		r.logger.Debugf("%s acking message '%s' from topic '%s'", logMessagePrefix, d.MessageId, topic)
		if err = d.Ack(false); err != nil {
			r.logger.Errorf("%s error acking message '%s' from topic '%s', %s", logMessagePrefix, d.MessageId, topic, err)
		}
	}

	return err
}

// this function call should be wrapped by channelMutex.
func (r *rabbitMQ) ensureExchangeDeclared(channel rabbitMQChannelBroker, exchange, exchangeKind string, durable bool, autoDelete bool, passive bool) error {
	if r.containsExchange(exchange) {
		return nil
	}

	var err error
	if passive {
		// The exchange is managed outside of Dapr: only assert that it exists.
		// RabbitMQ ignores every argument but the name on a passive declare, so
		// an externally created exchange of any kind - including plugin kinds
		// such as x-consistent-hash - is accepted as-is.
		r.logger.Debugf("%s passively declaring exchange '%s'", logMessagePrefix, exchange)
		err = channel.ExchangeDeclarePassive(exchange, exchangeKind, durable, autoDelete, false, false, nil)
	} else {
		r.logger.Debugf("%s declaring exchange '%s' of kind '%s'", logMessagePrefix, exchange, exchangeKind)
		err = channel.ExchangeDeclare(exchange, exchangeKind, durable, autoDelete, false, false, nil)
	}
	if err != nil {
		err = r.decorateExchangeDeclareError(exchange, exchangeKind, durable, autoDelete, passive, err)
		r.logger.Errorf("%s ensureExchangeDeclared: %v", logMessagePrefix, err)

		return err
	}

	r.putExchange(exchange)

	return nil
}

// decorateExchangeDeclareError turns the two AMQP failures that are specific to
// externally managed topologies into actionable messages. Any other error is
// returned untouched.
func (r *rabbitMQ) decorateExchangeDeclareError(exchange, exchangeKind string, durable, autoDelete, passive bool, err error) error {
	var amqpErr *amqp.Error
	if !errors.As(err, &amqpErr) {
		return err
	}

	switch amqpErr.Code {
	case amqp.PreconditionFailed:
		// The exchange already exists with different properties. Dapr's declare
		// is idempotent only when every property matches.
		return fmt.Errorf(
			"%w: exchange '%s' already exists with properties that differ from the ones this component declares (kind=%s, durable=%t, autoDelete=%t). "+
				"Either align the existing exchange with those properties, or set %s to %q so that this component uses the existing exchange instead of declaring its own: %w",
			err, exchange, exchangeKind, durable, autoDelete, metadataExchangeDeclareModeKey, exchangeDeclareModePassive, errTerminalSubscription)
	case amqp.NotFound:
		if passive {
			return fmt.Errorf(
				"%w: exchange '%s' does not exist and %s is %q, so this component will not create it. "+
					"Create the exchange out-of-band (for example with the RabbitMQ Cluster Kubernetes Topology Operator), or remove %s to let this component declare it: %w",
				err, exchange, metadataExchangeDeclareModeKey, exchangeDeclareModePassive, metadataExchangeDeclareModeKey, errTerminalSubscription)
		}
	}

	return err
}

// this function call should be wrapped by channelMutex.
func (r *rabbitMQ) containsExchange(exchange string) bool {
	_, exists := r.declaredExchanges[exchange]

	return exists
}

// this function call should be wrapped by channelMutex.
func (r *rabbitMQ) putExchange(exchange string) {
	r.declaredExchanges[exchange] = true
}

// this function call should be wrapped by channelMutex.
func (r *rabbitMQ) reset() (err error) {
	if len(r.declaredExchanges) > 0 {
		r.declaredExchanges = make(map[string]bool)
	}

	if r.channel != nil {
		if err = r.channel.Close(); err != nil {
			r.logger.Errorf("%s reset: channel.Close() failed: %v", logMessagePrefix, err)
		}
		r.channel = nil
	}
	if r.connection != nil {
		if err2 := r.connection.Close(); err2 != nil {
			// AMQP servers can respond to connection-close with a
			// transient CHANNEL_ERROR (504) when the channel was already
			// closed above. The underlying resources are released either
			// way, so log it but do not propagate it as a Close failure.
			r.logger.Warnf("%s reset: connection.Close() returned: %v", logMessagePrefix, err2)
		}
		r.connection = nil
	}

	return
}

func (r *rabbitMQ) isStopped() bool {
	return r.closed.Load()
}

// Close closes the rabbitMQ connection. Blocks until all go routines are done.
func (r *rabbitMQ) Close() error {
	// Mark the component stopped before taking channelMutex, and wait for the
	// subscribers only after releasing it: a subscriber can be on its way into
	// reconnect or ensureSubscription, both of which take channelMutex, and
	// would otherwise wait forever for a lock Close holds while it waits for
	// them. Once the channel is reset they find it nil, or reconnect finds the
	// component stopped, and exit.
	if r.closed.CompareAndSwap(false, true) {
		close(r.closeCh)
	}

	r.channelMutex.Lock()
	err := r.reset()
	r.channelMutex.Unlock()

	r.wg.Wait()

	return err
}

func (r *rabbitMQ) Features() []pubsub.Feature {
	return []pubsub.Feature{pubsub.FeatureMessageTTL}
}

func mustReconnect(channel rabbitMQChannelBroker, err error) bool {
	if channel == nil {
		return true
	}

	if err == nil {
		return false
	}

	// Any AMQP error is a channel exception, so the broker has already closed
	// the channel even when the message does not say so.
	var amqpErr *amqp.Error
	if errors.As(err, &amqpErr) {
		return true
	}

	return strings.Contains(err.Error(), errorChannelConnection)
}

// GetComponentMetadata returns the metadata of the component.
func (r *rabbitMQ) GetComponentMetadata() (metadataInfo metadata.MetadataMap) {
	metadataStruct := rabbitmqMetadata{}
	_ = metadata.GetMetadataInfoFromStructType(reflect.TypeOf(metadataStruct), &metadataInfo, metadata.PubSubType)
	return
}

func queueTypeValid(qType string) bool {
	return qType == amqp.QueueTypeClassic || qType == amqp.QueueTypeQuorum
}

// Add this function to extract metadata from AMQP delivery
func addAMQPPropertiesToMetadata(delivery amqp.Delivery) map[string]string {
	metadata := map[string]string{}

	// Add message properties as metadata
	if delivery.MessageId != "" {
		metadata["metadata.messageid"] = delivery.MessageId
	}

	if delivery.CorrelationId != "" {
		metadata["metadata.correlationid"] = delivery.CorrelationId
	}

	if delivery.Type != "" {
		metadata["metadata.type"] = delivery.Type
	}

	if delivery.ContentType != "" {
		metadata["metadata.contenttype"] = delivery.ContentType
	}

	// Add any custom headers
	for k, v := range delivery.Headers {
		metadataPrefixedKey := "metadata." + k
		if v != nil {
			switch value := v.(type) {
			case string:
				metadata[metadataPrefixedKey] = value
			case []byte:
				metadata[metadataPrefixedKey] = string(value)
			default:
				// Try to convert other types to string
				metadata[metadataPrefixedKey] = fmt.Sprintf("%v", v)
			}
		}
	}

	return metadata
}
