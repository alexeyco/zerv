package zerv_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/alexeyco/zerv"
	"github.com/nats-io/nats.go/jetstream"
)

type testConsumer struct {
	jetstream.Consumer
	info     *jetstream.ConsumerInfo
	messages jetstream.MessagesContext
	err      error
	pull     []jetstream.PullMessagesOpt
}

func (c *testConsumer) CachedInfo() *jetstream.ConsumerInfo {
	return c.info
}

func (c *testConsumer) Messages(options ...jetstream.PullMessagesOpt) (jetstream.MessagesContext, error) {
	c.pull = options
	return c.messages, c.err
}

type testMessages struct {
	jetstream.MessagesContext
	next    func() (jetstream.Msg, error)
	stopped bool
}

func (m *testMessages) Next(...jetstream.NextOpt) (jetstream.Msg, error) {
	return m.next()
}

func (m *testMessages) Stop() {
	m.stopped = true
}

type testMessage struct {
	jetstream.Msg
	ackErr error
	nakErr error
	retry  time.Duration
	acked  bool
	nacked bool
}

func (m *testMessage) DoubleAck(context.Context) error {
	m.acked = true
	return m.ackErr
}

func (m *testMessage) NakWithDelay(delay time.Duration) error {
	m.nacked = true
	m.retry = delay
	return m.nakErr
}

func (m *testMessage) Nak() error {
	m.nacked = true
	return m.nakErr
}

func TestJetStreamConfiguration(t *testing.T) {
	consumer := &testConsumer{info: &jetstream.ConsumerInfo{}}
	handle := func(context.Context, zerv.Message) error { return nil }

	for _, tc := range []struct {
		name   string
		server *zerv.Server
	}{
		{"nil consumer", zerv.NewServer().JetStream("email", nil, handle)},
		{"nil handler", zerv.NewServer().JetStream("email", consumer, nil)},
		{"missing info", zerv.NewServer().JetStream("email", &testConsumer{}, handle)},
		{"implicit acknowledgments", zerv.NewServer().JetStream("email", &testConsumer{
			info: &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{AckPolicy: jetstream.AckNonePolicy}},
		}, handle)},
		{"nil option", zerv.NewServer().JetStream("email", consumer, handle, nil)},
		{"negative delay", zerv.NewServer().JetStream("email", consumer, handle, zerv.RetryDelay(-time.Second))},
		{"nil pull option", zerv.NewServer().JetStream("email", consumer, handle, zerv.PullOptions(nil))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			if err := tc.server.Run(ctx); err == nil || !strings.Contains(err.Error(), "email") {
				t.Fatalf("expected a configuration error for email, got %v", err)
			}
		})
	}
}

func TestJetStreamPullLimits(t *testing.T) {
	heartbeat := jetstream.PullHeartbeat(5 * time.Second)
	one := jetstream.PullMaxMessages(1)
	count := jetstream.PullMaxMessages(4)
	bytes := jetstream.PullMaxBytes(4096)
	combined := jetstream.PullMaxMessagesWithBytesLimit(2, 4096)
	for _, tc := range []struct {
		name    string
		options []zerv.JetStreamOption
		want    []jetstream.PullMessagesOpt
	}{
		{"default", nil, []jetstream.PullMessagesOpt{one}},
		{"heartbeat", []zerv.JetStreamOption{zerv.PullOptions(heartbeat)}, []jetstream.PullMessagesOpt{heartbeat, one}},
		{"count", []zerv.JetStreamOption{zerv.PullOptions(count)}, []jetstream.PullMessagesOpt{count}},
		{"bytes", []zerv.JetStreamOption{zerv.PullOptions(bytes)}, []jetstream.PullMessagesOpt{bytes}},
		{"pointer", []zerv.JetStreamOption{zerv.PullOptions(&bytes)}, []jetstream.PullMessagesOpt{&bytes}},
		{"combined", []zerv.JetStreamOption{zerv.PullOptions(heartbeat), zerv.PullOptions(combined)}, []jetstream.PullMessagesOpt{heartbeat, combined}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Stop at subscription so the test observes the exact options
			// passed to the broker without waiting for a delivery.
			failure := errors.New("stop at subscription")
			consumer := &testConsumer{info: &jetstream.ConsumerInfo{}, err: failure}
			handle := func(context.Context, zerv.Message) error { return nil }
			err := zerv.NewServer().JetStream("email", consumer, handle, tc.options...).Run(t.Context())
			if !errors.Is(err, failure) || !reflect.DeepEqual(consumer.pull, tc.want) {
				t.Fatalf("pull options = %v, want %v, error = %v", consumer.pull, tc.want, err)
			}
		})
	}
}

func TestMessageMethods(t *testing.T) {
	methods := reflect.TypeFor[zerv.Message]()
	for _, name := range []string{"Ack", "DoubleAck", "Nak", "NakWithDelay", "Term", "TermWithReason", "InProgress", "Reply"} {
		if _, ok := methods.MethodByName(name); ok {
			t.Errorf("handler can control settlement through %s", name)
		}
	}
}

func TestJetStreamErrors(t *testing.T) {
	failure := errors.New("broker unavailable")
	deliveryErr := errors.New("delivery failed")

	for _, tc := range []struct {
		name                                 string
		subscribe, receive, handle, ack, nak error
	}{
		{name: "subscribe", subscribe: failure},
		{name: "receive", receive: failure},
		{name: "ack", ack: failure},
		{name: "retry", handle: deliveryErr, nak: failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := &testMessage{ackErr: tc.ack, nakErr: tc.nak}
			messages := &testMessages{next: func() (jetstream.Msg, error) { return msg, tc.receive }}
			consumer := &testConsumer{info: &jetstream.ConsumerInfo{}, messages: messages, err: tc.subscribe}
			handle := func(context.Context, zerv.Message) error { return tc.handle }

			err := zerv.NewServer().JetStream("email", consumer, handle).Run(t.Context())
			if !errors.Is(err, failure) || !strings.Contains(err.Error(), "email") {
				t.Fatalf("unexpected worker error: %v", err)
			}

			if tc.handle != nil && (!errors.Is(err, deliveryErr) || msg.retry != time.Second) {
				t.Fatalf("retry = %v, error = %v", msg.retry, err)
			}

			if messages.stopped != (tc.subscribe == nil) {
				t.Fatalf("iterator stopped = %v", messages.stopped)
			}
		})
	}
}

func TestJetStreamRedeliveryFailureDuringCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	failure := errors.New("redelivery failed")
	msg := &testMessage{nakErr: failure}
	messages := &testMessages{next: func() (jetstream.Msg, error) { return msg, nil }}
	consumer := &testConsumer{info: &jetstream.ConsumerInfo{}, messages: messages}
	err := zerv.NewServer().JetStream("email", consumer, func(context.Context, zerv.Message) error {
		cancel()
		return context.Canceled
	}).Run(ctx)

	if !errors.Is(err, failure) || !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "email") {
		t.Fatalf("expected both causes and the worker name, got %v", err)
	}

	if !msg.nacked || !messages.stopped {
		t.Fatal("expected a redelivery attempt and a closed iterator")
	}
}

func TestJetStreamCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	msg := &testMessage{}
	messages := &testMessages{next: func() (jetstream.Msg, error) {
		cancel()
		return msg, nil
	}}
	consumer := &testConsumer{info: &jetstream.ConsumerInfo{}, messages: messages}
	handle := func(context.Context, zerv.Message) error {
		t.Error("started a delivery after cancellation")
		return nil
	}

	if err := zerv.NewServer().JetStream("email", consumer, handle).Run(ctx); err != nil {
		t.Fatal(err)
	}

	if msg.acked || !msg.nacked || !messages.stopped {
		t.Fatal("expected redelivery and a closed iterator")
	}
}

func TestJetStreamDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	msg := &testMessage{}
	messages := &testMessages{next: func() (jetstream.Msg, error) { return msg, nil }}
	consumer := &testConsumer{info: &jetstream.ConsumerInfo{}, messages: messages}
	handle := func(delivery context.Context, _ zerv.Message) error {
		cancel()
		if err := delivery.Err(); err != nil {
			t.Errorf("delivery interrupted: %v", err)
		}

		return nil
	}

	if err := zerv.NewServer().JetStream("email", consumer, handle).Run(ctx); err != nil {
		t.Fatal(err)
	}

	if !msg.acked || msg.nacked || !messages.stopped {
		t.Fatal("expected an acknowledgment and a closed iterator")
	}
}

func TestJetStreamDrainDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	msg := &testMessage{}
	messages := &testMessages{next: func() (jetstream.Msg, error) { return msg, nil }}
	consumer := &testConsumer{info: &jetstream.ConsumerInfo{}, messages: messages}
	interrupted := make(chan struct{})
	handle := func(delivery context.Context, _ zerv.Message) error {
		cancel()
		<-delivery.Done()
		close(interrupted)
		return delivery.Err()
	}

	err := zerv.NewServer().JetStream("email", consumer, handle).
		ShutdownTimeout(50 * time.Millisecond).
		Run(ctx)
	if !errors.Is(err, zerv.ErrShutdownTimeout) {
		t.Fatalf("expected shutdown timeout, got %v", err)
	}

	select {
	case <-interrupted:
	case <-time.After(time.Second):
		t.Fatal("delivery did not receive cancellation")
	}
}
