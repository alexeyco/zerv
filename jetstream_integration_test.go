package zerv_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/alexeyco/zerv"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func localJetStream(t *testing.T) jetstream.JetStream {
	t.Helper()

	if _, err := exec.LookPath("nats-server"); err != nil {
		t.Skip("nats-server is required for the JetStream integration test")
	}

	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	cmd := exec.CommandContext(ctx, "nats-server", "-a", "127.0.0.1", "-p", "-1", "-js", "-sd", ".", "--ports_file_dir", ".")
	cmd.Dir = dir
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 2 * time.Second
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cancel()
		if err := cmd.Wait(); err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})

	path := fmt.Sprintf("nats-server_%d.ports", cmd.Process.Pid)
	var ports struct{ Nats []string }
	deadline := time.Now().Add(5 * time.Second)
	for len(ports.Nats) == 0 {
		data, err := root.ReadFile(path)
		if err == nil {
			if err := json.Unmarshal(data, &ports); err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}

		if time.Now().After(deadline) {
			t.Fatal("nats-server did not publish its address")
		}

		time.Sleep(10 * time.Millisecond)
	}

	conn, err := nats.Connect(ports.Nats[0], nats.NoReconnect())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}

	return js
}

func TestJetStreamDelivery(t *testing.T) {
	js := localJetStream(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "MAIL", Subjects: []string{"mail.send"}, Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "email", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	outgoing := nats.NewMsg("mail.send")
	outgoing.Data = []byte("hello")
	outgoing.Header.Set("X-Task", "welcome")
	if _, err := js.PublishMsg(ctx, outgoing); err != nil {
		t.Fatal(err)
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()

	deliver := func(_ context.Context, msg zerv.Message) error {
		info, err := msg.Metadata()
		if err != nil {
			t.Error(err)
			stop()
			return err
		}

		if string(msg.Data()) != "hello" || msg.Subject() != "mail.send" || msg.Headers().Get("X-Task") != "welcome" {
			t.Error("message contents differ from the published delivery")
		}

		if info.NumDelivered == 1 {
			return errors.New("temporary failure")
		}

		stop()
		return nil
	}

	err = zerv.NewServer().
		JetStream("email", consumer, deliver,
			zerv.RetryDelay(20*time.Millisecond),
			zerv.PullOptions(jetstream.PullHeartbeat(5*time.Second)),
		).
		Run(runCtx)
	if err != nil {
		t.Fatal(err)
	}

	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if info.AckFloor.Stream != 1 || info.Delivered.Consumer != 2 || info.NumAckPending != 0 {
		t.Fatalf("delivery = %+v, ack floor = %+v, pending = %d", info.Delivered, info.AckFloor, info.NumAckPending)
	}
}
