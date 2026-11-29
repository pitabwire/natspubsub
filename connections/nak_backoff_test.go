package connections

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// fakeMsg carries only delivery metadata; the other jetstream.Msg methods are
// not used by backoffForDelivery.
type fakeMsg struct {
	jetstream.Msg
	md  *jetstream.MsgMetadata
	err error
}

func (f fakeMsg) Metadata() (*jetstream.MsgMetadata, error) { return f.md, f.err }

func TestBackoffForDelivery(t *testing.T) {
	backoff := []time.Duration{time.Second, time.Minute, time.Hour}
	tests := []struct {
		name string
		msg  fakeMsg
		want time.Duration
	}{
		{"first delivery", fakeMsg{md: &jetstream.MsgMetadata{NumDelivered: 1}}, time.Second},
		{"second delivery", fakeMsg{md: &jetstream.MsgMetadata{NumDelivered: 2}}, time.Minute},
		{"last entry", fakeMsg{md: &jetstream.MsgMetadata{NumDelivered: 3}}, time.Hour},
		{"beyond the list keeps the last entry", fakeMsg{md: &jetstream.MsgMetadata{NumDelivered: 40}}, time.Hour},
		{"zero count maps to the first entry", fakeMsg{md: &jetstream.MsgMetadata{NumDelivered: 0}}, time.Second},
		{"metadata error maps to the first entry", fakeMsg{err: errors.New("not a jetstream message")}, time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := backoffForDelivery(backoff, tt.msg); got != tt.want {
				t.Fatalf("backoffForDelivery = %s, want %s", got, tt.want)
			}
		})
	}
}
