# JetStream

## Purpose

Process messages from a pull consumer with explicit acknowledgments.

## Global Constraints

- The caller owns the connection and consumer.
- Each worker processes one message at a time.
- The broker controls the maximum number of deliveries.
- The default buffer holds one message.

## Requirements

### Open a subscription

The worker SHALL subscribe to the supplied consumer and close its subscription
when it exits. It SHALL reject consumers without explicit acknowledgments.

#### Use an implicit acknowledgment policy

- **WHEN** a consumer uses an implicit acknowledgment policy
- **THEN** startup fails without invoking the handler

### Preserve the default buffer

The worker SHALL retain the one-message limit unless the caller supplies an
explicit count or byte limit.

#### Configure a heartbeat

- **WHEN** a caller changes only the heartbeat interval
- **THEN** the buffer still holds one message

#### Set an explicit limit

- **WHEN** a caller supplies a count, byte limit, or combined limit
- **THEN** the subscription uses that limit without adding the default count

### Settle deliveries

The handler SHALL receive the body, subject, headers, and metadata. The worker
SHALL control settlement through the handler's result. On success it SHALL wait
for an acknowledgment. On error it SHALL request redelivery with the configured
delay. The default delay is one second.

#### Inspect a message

- **WHEN** a message arrives with a body and headers
- **THEN** the handler can read its contents and delivery metadata
- **AND** only the worker can acknowledge or reject that delivery

#### Retry a delivery

- **WHEN** the first attempt fails and the next succeeds
- **THEN** the broker records two deliveries and one acknowledged message
- **AND** no acknowledgment remains pending

### Report broker errors

Subscription, receive and settlement failures SHALL stop the worker and preserve
the underlying error.

#### Fail to request redelivery

- **WHEN** both the handler and the redelivery request fail
- **THEN** the server returns both errors with the worker name

#### Fail to request redelivery during cancellation

- **WHEN** the handler returns a cancellation error and the redelivery request
  fails
- **THEN** the server returns the worker name, cancellation and broker error

### Drain the active delivery

The worker SHALL stop receiving on cancellation and let an active handler finish
within the shutdown phase.

#### Cancel during a handler call

- **WHEN** cancellation occurs during processing and the handler succeeds
- **THEN** the worker acknowledges the message before closing the subscription

#### Exceed the shutdown budget

- **WHEN** the handler is still running at the shutdown deadline
- **THEN** its context is canceled and the server reports a timeout
