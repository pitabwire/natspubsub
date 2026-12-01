package connections

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/pitabwire/natspubsub/errorutil"
	"gocloud.dev/pubsub/driver"
)

func NewJetstream(natsConn *nats.Conn) (Connection, error) {

	js, err := jetstream.New(natsConn)
	if err != nil {
		return nil, errorutil.Wrapf(err, "natspubsub: failed to convert connection to jetstream")
	}

	return &jetstreamConnection{jetStream: js}, nil
}

type jetstreamConnection struct {
	// Connection to use for communication with the server.
	jetStream jetstream.JetStream
}

func (c *jetstreamConnection) Close() error {
	// Only drain the underlying connection if no one else needs it. It may be being used by other components
	// Actual connection cleanup should is managed at a higher level, using the Connector implementation in URLOpener
	if c == nil || c.jetStream == nil {
		return nil
	}

	conn := c.jetStream.Conn()
	// Drain the connection if we have one
	if conn != nil {
		return conn.Drain()
	}

	return nil
}

func (c *jetstreamConnection) Raw() any {
	return c.jetStream
}

func (c *jetstreamConnection) CreateTopic(ctx context.Context, opts *TopicOptions, connector Connector) (Topic, error) {

	if opts.StreamConfig.Name != "" {
		_, err := c.processStreamConfig(ctx, opts.StreamConfig)
		if err != nil {
			return nil, err
		}
	}

	return &jetstreamTopic{subject: opts.Subject, subjectExtHeader: opts.HeaderExtendingSubject, jetStream: c.jetStream, connector: connector}, nil
}

func (c *jetstreamConnection) CreateSubscription(ctx context.Context, opts *SubscriptionOptions, connector Connector) (Queue, error) {

	stream, err := c.processStreamConfig(ctx, opts.StreamConfig)
	if err != nil {
		return nil, err
	}
	// Create durable consumer
	consumer, err := stream.CreateOrUpdateConsumer(ctx, opts.ConsumerConfig)
	if err != nil {
		return nil, errorutil.Wrapf(err, "failed to create or update consumer %s", opts.ConsumerConfig.Name)
	}

	return newJetstreamConsumer(connector, consumer, opts.ReceiveWaitTimeOut), nil

}

func (c *jetstreamConnection) processStreamConfig(ctx context.Context, opts jetstream.StreamConfig) (jetstream.Stream, error) {

	stream, err := c.jetStream.Stream(ctx, opts.Name)
	if err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, errorutil.Wrapf(err, "failed to get stream %s", opts.Name)
	}

	if stream == nil {
		stream, err = c.jetStream.CreateOrUpdateStream(ctx, opts)
		if err != nil {
			return nil, errorutil.Wrapf(err, "failed to create or update stream %s", opts.Name)
		}
	}
	return stream, nil
}

func (c *jetstreamConnection) DeleteSubscription(ctx context.Context, opts *SubscriptionOptions) error {
	err := c.jetStream.DeleteConsumer(ctx, opts.StreamConfig.Name, opts.ConsumerConfig.Name)
	if err != nil {
		return errorutil.Wrapf(err, "failed to delete consumer %s from stream %s", opts.ConsumerConfig.Name, opts.StreamConfig.Name)
	}
	return nil
}

type jetstreamTopic struct {
	subject          string
	subjectExtHeader string
	jetStream        jetstream.JetStream
	connector        Connector
}

func (t *jetstreamTopic) As(i any) bool {
	if p, ok := i.(*Connector); ok {
		*p = t.connector
		return true
	}

	if p, ok := i.(*Connection); ok {
		*p = t.connector.Connection()
		return true
	}

	if p, ok := i.(*jetstream.JetStream); ok {
		*p = t.jetStream
		return true
	}

	if p, ok := i.(**nats.Conn); ok {
		*p = t.jetStream.Conn()
		return true
	}

	return false
}

func (t *jetstreamTopic) Close() error {
	// Nothing to close for the jetstreamTopic as the underlying JetStream connection
	// is managed by the jetstreamConnection and should be closed there
	if t == nil || t.connector == nil {
		return nil
	}

	return t.connector.ConfirmClose()
}

func (t *jetstreamTopic) Encode(dm *driver.Message) (*nats.Msg, error) {
	subject := t.Subject()
	if t.subjectExtHeader != "" {
		subject = subject + subjectExtension(t.subjectExtHeader, dm.Metadata)
	}
	return encodeMessage(dm, subject)
}
func (t *jetstreamTopic) Subject() string {
	return t.subject
}

func (t *jetstreamTopic) PublishMessage(ctx context.Context, msg *nats.Msg) (string, error) {

	ack, err := t.jetStream.PublishMsg(ctx, msg)
	if err != nil {
		return "", errorutil.Wrapf(err, "failed to publish message to subject %s", msg.Subject)
	}
	return createLoggableID(ack.Stream, ack.Sequence), nil
}

type jetstreamConsumer struct {
	connector Connector

	consumer    jetstream.Consumer
	activeBatch jetstream.MessageBatch
	mu          sync.RWMutex

	pullWaitTimeout time.Duration
}

func (jc *jetstreamConsumer) As(i any) bool {

	if p, ok := i.(*Connector); ok {
		*p = jc.connector
		return true
	}

	if p, ok := i.(*Connection); ok {
		*p = jc.connector.Connection()
		return true
	}

	if p, ok := i.(*jetstream.Consumer); ok {
		*p = jc.consumer
		return true
	}

	if p, ok := i.(*jetstream.JetStream); ok {
		if jsConn, ok := jc.connector.Connection().(*jetstreamConnection); ok {
			*p = jsConn.jetStream
			return true
		}
		return false
	}

	if p, ok := i.(**nats.Conn); ok {
		if jsConn, ok := jc.connector.Connection().(*jetstreamConnection); ok {
			natsConn := jsConn.jetStream.Conn()
			*p = natsConn
			return true
		}
		return false
	}

	return false
}

func newJetstreamConsumer(connector Connector, consumer jetstream.Consumer, pullWaitTimeout time.Duration) *jetstreamConsumer {
	return &jetstreamConsumer{
		connector:       connector,
		consumer:        consumer,
		pullWaitTimeout: pullWaitTimeout,
	}
}

func (jc *jetstreamConsumer) Close() error {
	// We don't have direct access to close the consumer since the consumer is managed by
	// the stream. Instead, we should make sure all pending messages have been properly
	// acknowledged before closing.

	// Return nil as the actual consumer lifetime is managed by the JetStream server
	// and its configuration (TTL, interest, etc.)
	if jc == nil || jc.connector == nil {
		return nil
	}
	return jc.connector.ConfirmClose()
}

func (jc *jetstreamConsumer) CanNack() bool {
	return true
}

func (jc *jetstreamConsumer) Unsubscribe() error {
	return nil
}

func (jc *jetstreamConsumer) getActiveBatch() jetstream.MessageBatch {
	jc.mu.RLock()
	batch := jc.activeBatch
	jc.mu.RUnlock()
	return batch
}

func (jc *jetstreamConsumer) setActiveBatch(batch jetstream.MessageBatch) {
	jc.mu.Lock()
	jc.activeBatch = batch
	jc.mu.Unlock()
}

func (jc *jetstreamConsumer) setupActiveBatch(ctx context.Context, batchCount int, batchTimeout time.Duration) (jetstream.MessageBatch, error) {
	// Fast path: check if we already have an active batch with a read lock.
	if batch := jc.getActiveBatch(); batch != nil {
		return batch, nil
	}

	// Check under write lock whether another goroutine already created the batch.
	jc.mu.Lock()
	if jc.activeBatch != nil {
		batch := jc.activeBatch
		jc.mu.Unlock()
		return batch, nil
	}
	jc.mu.Unlock()

	// Check for context cancellation before the potentially blocking call.
	if err := ctx.Err(); err != nil {
		return nil, errorutil.Wrap(err, "context canceled while setting up batch")
	}

	// Perform the Fetch outside the lock to avoid holding the mutex during network I/O.
	batch, err := jc.consumer.Fetch(batchCount, jetstream.FetchMaxWait(batchTimeout))
	if err != nil {
		if errors.Is(err, nats.ErrConnectionClosed) || errors.Is(err, nats.ErrConnectionDraining) {
			return nil, errorutil.Wrap(err, "connection issue while setting up batch")
		}
		return nil, errorutil.Wrap(err, "failed to setup fetch from consumer")
	}

	// Re-acquire lock to store the batch, checking again in case of a race.
	jc.mu.Lock()
	if jc.activeBatch != nil {
		// Another goroutine won the race; use its batch.
		existing := jc.activeBatch
		jc.mu.Unlock()
		return existing, nil
	}
	jc.activeBatch = batch
	jc.mu.Unlock()
	return batch, nil
}

func (jc *jetstreamConsumer) clearActiveBatch() {
	jc.setActiveBatch(nil)
}

func (jc *jetstreamConsumer) pullMessages(ctx context.Context, batchCount int, batchTimeout time.Duration) ([]*driver.Message, error) {
	messages := make([]*driver.Message, 0, batchCount)

	activeBatch, err := jc.setupActiveBatch(ctx, batchCount, batchTimeout)
	if err != nil {
		return nil, errorutil.Wrap(err, "active batch is nil")
	}

	for {
		select {
		case <-ctx.Done():
			// Timeout is not an error - return messages collected so far
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return messages, nil
			}
			// Return messages along with cancellation error to signal unhealthy source
			// per gocloud.dev/pubsub/driver ReceiveBatch semantics
			return messages, errorutil.Wrap(ctx.Err(), "context canceled while processing messages")

		case msg, ok := <-activeBatch.Messages():
			if !ok {
				// Channel closed, we've processed all messages
				// Let setupActiveBatch manage the activeBatch field
				jc.clearActiveBatch()
				return messages, nil
			}

			// Decode and append the message first so it is not lost if the
			// batch has an error or if we need to return early.
			drvMsg, err0 := decodeJsMessage(msg)
			if err0 != nil {
				// Terminate poison messages to prevent infinite redelivery.
				_ = msg.Term()
				continue
			}
			messages = append(messages, drvMsg)

			// Check for batch-level errors after processing the current message.
			if batchErr := activeBatch.Error(); batchErr != nil {
				// Clear the batch on error to allow retry on next call
				jc.clearActiveBatch()
				return messages, errorutil.Wrap(batchErr, "batch fetch error")
			}

			metadata, err0 := msg.Metadata()
			if err0 != nil {
				return messages, nil
			}

			if len(messages) >= batchCount || metadata.NumPending == 0 {
				return messages, nil
			}
		}
	}
}

func (jc *jetstreamConsumer) ReceiveMessages(ctx context.Context, batchCount int) ([]*driver.Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, errorutil.Wrap(err, "context canceled")
	}

	if batchCount <= 0 {
		batchCount = 1
	}

	// Pull messages
	messages, err := jc.pullMessages(ctx, batchCount, jc.pullWaitTimeout)

	// Special handling for no messages case
	if err == nil && len(messages) == 0 {
		// This is an acceptable condition - no messages available
		return messages, nil
	}

	return messages, err
}

func (jc *jetstreamConsumer) Ack(ctx context.Context, ids []driver.AckID) error {
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return errorutil.Wrap(err, "context canceled during ack")
		}

		msg, ok := id.(jetstream.Msg)
		if !ok {
			continue
		}

		// Ack errors are typically non-fatal (e.g., double-ack, connection issues)
		// and the gocloud.dev pubsub interface expects idempotent ack behaviour
		_ = msg.Ack()
	}
	return nil
}

func (jc *jetstreamConsumer) Nack(ctx context.Context, ids []driver.AckID) error {
	delay := jc.nakDelay()
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return errorutil.Wrap(err, "context canceled during nack")
		}

		msg, ok := id.(jetstream.Msg)
		if !ok {
			continue
		}

		// Nack errors are typically non-fatal (e.g., already acked/nacked)
		// and the gocloud.dev pubsub interface expects idempotent behaviour
		if delay > 0 {
			_ = msg.NakWithDelay(delay)
		} else {
			_ = msg.Nak()
		}
	}
	return nil
}

// nakDelay returns the delay to send with a Nak so that JetStream redelivers
// the message on the consumer's BackOff schedule, or 0 when the consumer has
// no BackOff, which keeps the immediate redelivery of a plain Nak.
//
// JetStream applies BackOff only to ack timeouts; a plain Nak is redelivered
// at once, so a handler that keeps failing (a dependency outage) would use up
// MaxDeliver within milliseconds.
//
// The delay is the consumer's AckWait, not a BackOff entry. nats-server
// (v2.15.x, consumer.processNak and checkPending) stores a delayed Nak as
// delivered at now - AckWait + delay and redelivers once that is older than
// BackOff[deliveries-1] (the last entry once deliveries outnumber it); with
// BackOff set the server forces AckWait = BackOff[0]. A delay of AckWait
// therefore records the message as delivered now, and the wait is exactly
// the BackOff entry for this delivery. Sending BackOff[n-1] instead would wait
// 2*BackOff[n-1] - BackOff[0]. Should a server ever treat the delay as
// absolute, the wait degrades to BackOff[0], never to an immediate retry.
func (jc *jetstreamConsumer) nakDelay() time.Duration {
	if jc.consumer == nil {
		return 0
	}
	info := jc.consumer.CachedInfo()
	if info == nil || len(info.Config.BackOff) == 0 {
		return 0
	}
	if info.Config.AckWait > 0 {
		return info.Config.AckWait
	}
	return info.Config.BackOff[0]
}

func jsMessageAsFunc(msg jetstream.Msg) func(any) bool {
	return func(i any) bool {
		if p, ok := i.(*jetstream.Msg); ok {
			*p = msg
			return true
		}

		return false
	}
}

func decodeJsMessage(msg jetstream.Msg) (*driver.Message, error) {
	if msg == nil {
		return nil, errorutil.Wrap(nats.ErrInvalidMsg, "invalid message: nil message")
	}

	dm := &driver.Message{
		AsFunc: jsMessageAsFunc(msg),
		Body:   msg.Data(),
		AckID:  msg,
	}

	h := msg.Headers()

	if h != nil {
		dm.Metadata = make(map[string]string, len(h))

		for k, v := range h {
			var sv string
			if len(v) > 0 {
				sv = v[0]
			}

			decodedKey, err0 := url.QueryUnescape(k)
			if err0 != nil {
				decodedKey = k
			}

			decodedValue, err0 := url.QueryUnescape(sv)
			if err0 != nil {
				decodedValue = sv
			}

			dm.Metadata[decodedKey] = decodedValue
		}
	}

	md, err := msg.Metadata()
	if err == nil {
		dm.LoggableID = createLoggableID(md.Stream, md.Sequence.Stream)
	}

	return dm, nil
}

func createLoggableID(streamName string, streamID uint64) string {
	return fmt.Sprintf("%s/%d", streamName, streamID)
}
