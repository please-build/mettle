package common

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gocloud.dev/pubsub"
)

func TestIsRabbit(t *testing.T) {
	assert.True(t, isRabbit("rabbit://mettle-requests"))
	assert.False(t, isRabbit("gcppubsub://projects/mettle/subscriptions/mettle-requests"))
	assert.False(t, isRabbit("mem://requests"))
}

func TestReleasableSubscriptionNonRabbit(t *testing.T) {
	ctx := context.Background()
	topic := MustOpenTopic(ctx, "mem://releasable")
	s, err := OpenReleasableSubscription(ctx, "mem://releasable", 1)
	require.NoError(t, err)
	s.Release() // No-op for anything other than RabbitMQ; the subscription must stay usable.
	require.NoError(t, topic.Send(ctx, &pubsub.Message{Body: []byte("hello")}))
	msg, err := s.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, "hello", string(msg.Body))
	msg.Ack()
	assert.NoError(t, s.Shutdown(ctx))
}

func TestReleasableSubscriptionRabbitNoServer(t *testing.T) {
	t.Setenv("RABBIT_SERVER_URL", "")
	_, err := OpenReleasableSubscription(context.Background(), "rabbit://mettle-requests", 1)
	assert.Error(t, err)
}

// TestReleasableSubscriptionRabbit runs against a real RabbitMQ server, given by RABBIT_SERVER_URL.
func TestReleasableSubscriptionRabbit(t *testing.T) {
	serverURL := os.Getenv("RABBIT_SERVER_URL")
	if serverURL == "" {
		t.Skip("RABBIT_SERVER_URL not set")
	}
	ctx := context.Background()
	conn, err := amqp.Dial(serverURL)
	require.NoError(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	queue := fmt.Sprintf("mettle-releasable-test-%d", time.Now().UnixNano())
	_, err = ch.QueueDeclare(queue, false, false, false, false, nil)
	require.NoError(t, err)
	defer ch.QueueDelete(queue, false, false, false) //nolint:errcheck
	publish := func(body string) {
		require.NoError(t, ch.PublishWithContext(ctx, "", queue, false, false, amqp.Publishing{Body: []byte(body)}))
	}
	// waitFor waits until the queue has the given number of ready messages and consumers.
	waitFor := func(ready, consumers int) {
		assert.Eventually(t, func() bool {
			q, err := ch.QueueDeclarePassive(queue, false, false, false, false, nil)
			require.NoError(t, err)
			return q.Messages == ready && q.Consumers == consumers
		}, 10*time.Second, 50*time.Millisecond, "waiting for %d ready messages and %d consumers", ready, consumers)
	}

	s, err := OpenReleasableSubscription(ctx, "rabbit://"+queue, 1)
	require.NoError(t, err)
	publish("first")
	msg, err := s.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, "first", string(msg.Body))
	msg.Ack()

	// The broker pushes this to us straight away, where it sits unacked until we release it.
	publish("second")
	waitFor(0, 1)
	s.Release()
	waitFor(1, 0)

	// Receiving again reopens the subscription and gets the released message, not the acked one.
	msg, err = s.Receive(ctx)
	require.NoError(t, err)
	assert.Equal(t, "second", string(msg.Body))
	msg.Ack()
	require.NoError(t, s.Shutdown(ctx))
	waitFor(0, 0)
}
