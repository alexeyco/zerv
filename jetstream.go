package zerv

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Message exposes the contents of a JetStream delivery. The worker handles
// acknowledgments and redelivery based on the handler's return value.
type Message struct {
	msg jetstream.Msg
}

// Data returns the message body.
func (m Message) Data() []byte {
	return m.msg.Data()
}

// Subject returns the subject on which the message was published.
func (m Message) Subject() string {
	return m.msg.Subject()
}

// Headers returns the message headers.
func (m Message) Headers() nats.Header {
	return m.msg.Headers()
}

// Metadata returns delivery information, including the stream sequence and
// attempt count.
func (m Message) Metadata() (*jetstream.MsgMetadata, error) {
	return m.msg.Metadata()
}

// JetStreamOption configures one JetStream worker.
type JetStreamOption func(*subscription) error

type subscription struct {
	consumer   jetstream.Consumer
	handle     func(context.Context, Message) error
	messages   jetstream.MessagesContext
	pull       []jetstream.PullMessagesOpt
	retryDelay time.Duration
}

// JetStream runs a pull consumer with explicit acknowledgments. The caller
// owns the consumer and connection. The worker owns its message iterator.
// A nil handler result acknowledges the message. An error requests redelivery.
func (s *Server) JetStream(name string, consumer jetstream.Consumer, handle func(context.Context, Message) error, options ...JetStreamOption) *Server {
	sub := &subscription{
		consumer:   consumer,
		handle:     handle,
		retryDelay: time.Second,
	}

	return s.addWorker(name, sub.run, Start(func() error {
		return sub.subscribe(options)
	}), Stop(func() {
		sub.messages.Stop()
	}))
}

// RetryDelay sets the redelivery delay after a handler error. Zero requests
// immediate redelivery. The default is one second.
func RetryDelay(delay time.Duration) JetStreamOption {
	return func(sub *subscription) error {
		if delay < 0 {
			return errors.New("retry delay must be non-negative")
		}

		sub.retryDelay = delay

		return nil
	}
}

// PullOptions passes native options to the consumer's Messages call.
// The default buffer holds one message unless an explicit limit is supplied.
func PullOptions(options ...jetstream.PullMessagesOpt) JetStreamOption {
	return func(sub *subscription) error {
		for _, option := range options {
			if isNil(option) {
				return errors.New("nil pull option")
			}
		}

		sub.pull = append(sub.pull, options...)

		return nil
	}
}

func (sub *subscription) subscribe(options []JetStreamOption) error {
	if isNil(sub.consumer) || sub.handle == nil {
		return errors.New("expected a consumer and a message handler")
	}

	info := sub.consumer.CachedInfo()
	if info == nil || info.Config.AckPolicy != jetstream.AckExplicitPolicy {
		return errors.New("JetStream requires explicit acknowledgments")
	}

	for _, option := range options {
		if option == nil {
			return errors.New("nil JetStream option")
		}

		if err := option(sub); err != nil {
			return err
		}
	}

	messages, err := sub.consumer.Messages(pullOptions(sub.pull)...)
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	sub.messages = messages

	return nil
}

func pullOptions(options []jetstream.PullMessagesOpt) []jetstream.PullMessagesOpt {
	// The combined limit has an unexported type and rejects an existing
	// message count. Match its concrete type without inspecting its fields.
	combined := reflect.TypeOf(jetstream.PullMaxMessagesWithBytesLimit(1, 1))
	for _, option := range options {
		limit := reflect.TypeOf(option)
		if limit.Kind() == reflect.Pointer {
			limit = limit.Elem()
		}

		switch limit {
		case reflect.TypeFor[jetstream.PullMaxMessages](), reflect.TypeFor[jetstream.PullMaxBytes](), combined:
			return options
		}
	}

	return append(options, jetstream.PullMaxMessages(1))
}

func (sub *subscription) run(ctx, delivery context.Context) error {
	for ctx.Err() == nil {
		msg, err := sub.messages.Next(jetstream.NextContext(ctx))
		if err != nil {
			return fmt.Errorf("receive message: %w", err)
		}

		if ctx.Err() != nil {
			return msg.Nak()
		}

		if err := sub.process(delivery, msg); err != nil {
			return err
		}
	}

	return nil
}

func (sub *subscription) process(ctx context.Context, msg jetstream.Msg) error {
	err := sub.handle(ctx, Message{msg: msg})
	if err == nil {
		if err := msg.DoubleAck(ctx); err != nil {
			return fmt.Errorf("acknowledge message: %w", err)
		}

		return nil
	}

	if retryErr := msg.NakWithDelay(sub.retryDelay); retryErr != nil {
		return errors.Join(err, fmt.Errorf("request redelivery: %w", retryErr))
	}

	return nil
}
