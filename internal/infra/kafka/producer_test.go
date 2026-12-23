package kafka_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
)

const (
	fakeTopic = "trip.events.v1"
	// publishLimit: таймаут одной публикации в тестах
	publishLimit = 300 * time.Millisecond
	// hangLimit: если Publish не вернулся за это время, таймаут не соблюдён.
	// Запас нужен медленной машине, но он меньше внутренних пауз franz-go (1–5 с)
	hangLimit = 900 * time.Millisecond
)

// newFakeProducer поднимает брокер в памяти и producer к нему
func newFakeProducer(t *testing.T) (*kfake.Cluster, *kafka.Producer) {
	t.Helper()

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, fakeTopic))
	require.NoError(t, err)
	p, err := kafka.New(kafka.Config{Brokers: cluster.ListenAddrs(), Timeout: publishLimit})
	require.NoError(t, err)
	t.Cleanup(func() {
		// Сначала брокер: зависшая публикация не должна держать Close producer
		cluster.Close()
		p.Close()
	})
	return cluster, p
}

// publish вызывает Publish в горутине, чтобы зависание провалило тест, а не
// остановило весь прогон
func publish(t *testing.T, p *kafka.Producer) error {
	t.Helper()

	done := make(chan error, 1)
	go func() {
		done <- p.Publish(context.Background(), fakeTopic, []byte("key"), nil, []byte("{}"))
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(hangLimit):
		require.FailNow(t, "Publish не вернулся после таймаута")
		return nil
	}
}

// Брокер получил запись, но ответ потерялся: исход неизвестен, и
// идемпотентный producer по умолчанию ждал бы его дольше таймаута
func TestProducer_Publish_LostAckReturnsByTimeout(t *testing.T) {
	t.Parallel()
	cluster, p := newFakeProducer(t)
	var received atomic.Int32
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		received.Add(1)
		return nil, nil, true // запрос принят, ответа не будет
	})

	err := publish(t, p)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Positive(t, received.Load(), "запрос должен был дойти до брокера")
}

// Соединение рвётся после отправки: Publish укладывается в таймаут, а после
// восстановления брокера тот же producer снова публикует
func TestProducer_Publish_ConnectionLostThenRecovers(t *testing.T) {
	t.Parallel()
	cluster, p := newFakeProducer(t)
	var broken atomic.Bool
	broken.Store(true)
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if broken.Load() {
			return nil, errors.New("connection lost"), true
		}
		return nil, nil, false
	})
	require.ErrorIs(t, publish(t, p), context.DeadlineExceeded)

	broken.Store(false)

	// Клиент восстанавливается не мгновенно, до этого публикации честно
	// падают по таймауту
	require.Eventually(t, func() bool {
		return p.Publish(context.Background(), fakeTopic, []byte("key"), nil, []byte("{}")) == nil
	}, 15*time.Second, 10*time.Millisecond)
}
