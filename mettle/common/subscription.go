package common

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/rabbitpubsub"
)

// A Subscription is the subset of *pubsub.Subscription that we use.
type Subscription interface {
	Receive(ctx context.Context) (*pubsub.Message, error)
	Shutdown(ctx context.Context) error
	As(i any) bool
}

// A Releasable subscription can hand back messages it has been delivered but not yet received,
// for when its owner can't process them for a while.
type Releasable interface {
	// Release returns any messages delivered to this subscription that haven't been received to the queue.
	// Any received messages must be acked or nacked first.
	Release()
}

// OpenSubscription opens a subscription. RabbitMQ subscriptions also implement Releasable.
func OpenSubscription(ctx context.Context, url string, batchSize uint) (Subscription, error) {
	if !isRabbit(url) {
		return MustOpenSubscription(ctx, url, batchSize), nil
	}
	s := &rabbitSubscription{url: url, batchSize: batchSize}
	return s, s.open(ctx)
}

// A rabbitSubscription is a RabbitMQ subscription with its own connection, so it can be released.
//
// RabbitMQ pushes messages to consumers ahead of them being received and only redelivers them
// elsewhere once acked, nacked or the consumer's connection closes. Release therefore closes the
// connection and Receive reopens it.
type rabbitSubscription struct {
	url       string
	batchSize uint
	sub       *pubsub.Subscription
	conn      *amqp.Connection
}

// Receive receives a single message, reopening the subscription if it has been released.
func (s *rabbitSubscription) Receive(ctx context.Context) (*pubsub.Message, error) {
	if s.sub == nil {
		if err := s.open(ctx); err != nil {
			return nil, err
		}
	}
	return s.sub.Receive(ctx)
}

// Release implements Releasable.
func (s *rabbitSubscription) Release() {
	if s.sub == nil {
		return
	}
	log.Notice("Releasing request subscription until we can accept tasks again")
	if err := s.close(context.Background()); err != nil {
		log.Warning("Failed to release subscription: %s", err)
	}
}

// Shutdown shuts down the subscription.
func (s *rabbitSubscription) Shutdown(ctx context.Context) error {
	if s.sub == nil {
		return nil
	}
	return s.close(ctx)
}

// As converts the underlying subscription to driver-specific types. It returns false if the subscription is released.
func (s *rabbitSubscription) As(i any) bool {
	return s.sub != nil && s.sub.As(i)
}

func (s *rabbitSubscription) open(ctx context.Context) error {
	u, err := url.Parse(limitBatchSize(s.url, strconv.Itoa(int(s.batchSize))))
	if err != nil {
		return err
	}
	// Dial the same way rabbitpubsub's default opener does, but on a connection of our own.
	serverURL := os.Getenv("RABBIT_SERVER_URL")
	if serverURL == "" {
		return fmt.Errorf("RABBIT_SERVER_URL environment variable not set")
	}
	conn, err := amqp.Dial(serverURL)
	if err != nil {
		return fmt.Errorf("Failed to connect to RabbitMQ: %w", err)
	}
	sub, err := (&rabbitpubsub.URLOpener{Connection: conn}).OpenSubscriptionURL(ctx, u)
	if err != nil {
		conn.Close()
		return fmt.Errorf("Failed to open subscription %s: %w", s.url, err)
	}
	log.Debug("Opened subscription to %s", s.url)
	s.sub = sub
	s.conn = conn
	return nil
}

// close shuts down the subscription and closes its connection, which makes the broker requeue
// any messages it has delivered to us that are unacked.
func (s *rabbitSubscription) close(ctx context.Context) error {
	// Shutting down the subscription flushes any pending acks; it must happen before the connection
	// closes or the broker will requeue those messages too.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	shutdownErr := s.sub.Shutdown(ctx)
	closeErr := s.conn.Close()
	s.sub = nil
	s.conn = nil
	if shutdownErr != nil {
		return shutdownErr
	}
	return closeErr
}

func isRabbit(queueURL string) bool {
	u, err := url.Parse(queueURL)
	return err == nil && u.Scheme == rabbitpubsub.Scheme
}
