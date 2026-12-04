package common

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
)

func TestCheckPath(t *testing.T) {
	assert.NoError(t, CheckPath("test"))
	assert.NoError(t, CheckPath("test/test2"))
	assert.NoError(t, CheckPath("test/./test2")) // Bit dodgy but not actually a problem
	assert.Error(t, CheckPath("/test"))
	assert.Error(t, CheckPath("/.."))
	assert.Error(t, CheckPath(".."))
	assert.Error(t, CheckPath("../"))
	assert.Error(t, CheckPath("../test"))
	assert.Error(t, CheckPath("test/../test"))
}

func TestLimitBatchSize(t *testing.T) {
	assert.Equal(t, "gcppubsub://projects/mettle/subscriptions/mettle-requests?max_recv_batch_size=1", limitBatchSize("gcppubsub://projects/mettle/subscriptions/mettle-requests", "1"))
}

func TestLimitBatchSizeRabbit(t *testing.T) {
	assert.Equal(t, "rabbit://mettle-requests?prefetch_count=1", limitBatchSize("rabbit://mettle-requests", "1"))
}

func TestSetRabbitProperties(t *testing.T) {
	pub := amqp.Publishing{}
	asFunc := func(i interface{}) bool {
		if p, ok := i.(**amqp.Publishing); ok {
			*p = &pub
			return true
		}
		return false
	}
	before := time.Now().UnixMilli()
	assert.True(t, setRabbitProperties(asFunc))
	assert.Equal(t, amqp.Persistent, pub.DeliveryMode)
	assert.GreaterOrEqual(t, pub.Headers[rabbitTimestampHeader], before)
	assert.False(t, setRabbitProperties(func(interface{}) bool { return false }))
}
