package natspubsub

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"

	"github.com/pitabwire/natspubsub/connections"
)

// openNakSubscription opens a JetStream subscription on a fresh work-queue
// stream with the given consumer BackOff (nil: none) and publishes one message.
func openNakSubscription(ctx context.Context, t *testing.T, backoff []time.Duration) *pubsub.Subscription {
	t.Helper()
	dh, err := newJetstreamHarness(ctx, t)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dh.Close)
	h := dh.(*harness)

	opts := defaultSubOptions("nak.backoff", t.Name())
	opts.StreamConfig.Retention = jetstream.WorkQueuePolicy
	opts.ConsumerConfig.Durable = opts.ConsumerConfig.Name
	opts.ConsumerConfig.AckPolicy = jetstream.AckExplicitPolicy
	opts.ConsumerConfig.AckWait = 30 * time.Second
	opts.ConsumerConfig.MaxDeliver = -1
	opts.ConsumerConfig.BackOff = backoff

	sub, err := OpenSubscription(ctx, h, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Shutdown(context.Background()) })

	top, err := OpenTopic(ctx, h, &connections.TopicOptions{Subject: "nak.backoff"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = top.Shutdown(context.Background()) })
	if err = top.Send(ctx, &pubsub.Message{Body: []byte("payload")}); err != nil {
		t.Fatal(err)
	}
	return sub
}

// receiveWithin returns the next message, or nil if none arrives within d.
func receiveWithin(t *testing.T, sub *pubsub.Subscription, d time.Duration) *pubsub.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	msg, err := sub.Receive(ctx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return nil
		}
		t.Fatalf("receive: %v", err)
	}
	return msg
}

func numDelivered(t *testing.T, msg *pubsub.Message) uint64 {
	t.Helper()
	var jm jetstream.Msg
	if !msg.As(&jm) {
		t.Fatal("message is not a jetstream.Msg")
	}
	md, err := jm.Metadata()
	if err != nil {
		t.Fatal(err)
	}
	return md.NumDelivered
}

func TestNackWithoutBackoffRedeliversImmediately(t *testing.T) {
	ctx := context.Background()
	sub := openNakSubscription(ctx, t, nil)

	first := receiveWithin(t, sub, 5*time.Second)
	if first == nil {
		t.Fatal("first delivery did not arrive")
	}
	first.Nack()

	again := receiveWithin(t, sub, 2*time.Second)
	if again == nil {
		t.Fatal("a nacked message on a consumer without BackOff must be redelivered at once")
	}
	defer again.Ack()
	if n := numDelivered(t, again); n != 2 {
		t.Fatalf("NumDelivered = %d, want 2", n)
	}
}

func TestNackFollowsConsumerBackoff(t *testing.T) {
	ctx := context.Background()
	sub := openNakSubscription(ctx, t, []time.Duration{2 * time.Second, 30 * time.Second})

	first := receiveWithin(t, sub, 5*time.Second)
	if first == nil {
		t.Fatal("first delivery did not arrive")
	}
	nackedAt := time.Now()
	first.Nack()

	if early := receiveWithin(t, sub, time.Second); early != nil {
		early.Ack()
		t.Fatalf("redelivered after %s, want no redelivery before the first BackOff entry (2s)", time.Since(nackedAt))
	}
	again := receiveWithin(t, sub, 5*time.Second)
	if again == nil {
		t.Fatal("not redelivered after the first BackOff entry")
	}
	if waited := time.Since(nackedAt); waited < 2*time.Second {
		t.Fatalf("redelivered after %s, want >= 2s", waited)
	}
	if n := numDelivered(t, again); n != 2 {
		t.Fatalf("NumDelivered = %d, want 2", n)
	}

	// The second failure uses the second entry: nothing within 5s.
	again.Nack()
	if early := receiveWithin(t, sub, 5*time.Second); early != nil {
		early.Ack()
		t.Fatal("second redelivery came before the second BackOff entry (30s)")
	}
}
