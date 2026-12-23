package kafka

import (
	"context"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// maxPendingBatches: сколько пачек партиции может ждать воркера. Дальше чтение
// этой партиции ставится на паузу, остальные читаются как обычно
const maxPendingBatches = 4

// partitionWorker обрабатывает одну партицию: записи строго по порядку, свой
// коммит. Застрявший воркер не мешает остальным
type partitionWorker struct {
	c         *Consumer
	partition int32

	ctx    context.Context //nolint:containedctx // время жизни воркера, а не запроса
	cancel context.CancelFunc
	done   chan struct{}
	wake   chan struct{} // буфер 1: в очереди появилась работа

	mu     sync.Mutex
	queue  [][]*kgo.Record
	paused bool

	// last: последняя доведённая до конца, но ещё не закоммиченная запись.
	// Трогает только горутина воркера
	last *kgo.Record
}

// dispatch раздаёт пачку воркерам партиций и никогда не ждёт обработку.
// Воркер создаётся при первой записи партиции
func (c *Consumer) dispatch(ctx context.Context, fetches kgo.Fetches) {
	c.workersMu.Lock()
	defer c.workersMu.Unlock()

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		w, ok := c.workers[p.Partition]
		if !ok {
			w = c.newWorker(ctx, p.Partition)
			c.workers[p.Partition] = w
			go w.run()
		}
		w.enqueue(p.Records)
	})
}

// newWorker готовит воркер; ctx отменяется при остановке сервиса или когда
// партицию отобрали
func (c *Consumer) newWorker(ctx context.Context, partition int32) *partitionWorker {
	w := &partitionWorker{
		c: c, partition: partition,
		done: make(chan struct{}),
		wake: make(chan struct{}, 1),
	}
	w.ctx, w.cancel = context.WithCancel(ctx)
	return w
}

// stopWorkers останавливает воркеры партиций и ждёт, пока они доработают
// текущую запись и закоммитят сделанное. Необработанный остаток очереди
// отбрасывается: оффсет за ним не ушёл, его получит следующий владелец.
// Принудительная остановка сервиса ожидание прерывает
func (c *Consumer) stopWorkers(partitions []int32) {
	c.workersMu.Lock()
	stopping := make([]*partitionWorker, 0, len(partitions))
	for _, p := range partitions {
		if w, ok := c.workers[p]; ok {
			stopping = append(stopping, w)
			delete(c.workers, p)
		}
	}
	c.workersMu.Unlock()

	for _, w := range stopping {
		w.cancel()
	}
	for _, w := range stopping {
		select {
		case <-w.done:
		case <-c.abort:
			return
		}
	}
}

func (c *Consumer) stopAllWorkers() {
	c.workersMu.Lock()
	all := make([]int32, 0, len(c.workers))
	for p := range c.workers {
		all = append(all, p)
	}
	c.workersMu.Unlock()
	c.stopWorkers(all)
}

// onPartitionsGone вызывает franz-go, когда партиции отобрали (ребалансировка)
// или членство в группе потеряно. Пока функция не вернулась, партиция не
// перейдёт к другому consumer'у, поэтому двое её не обрабатывают
func (c *Consumer) onPartitionsGone(_ context.Context, _ *kgo.Client, gone map[string][]int32) {
	c.stopWorkers(gone[c.cfg.Topic])
}

func (w *partitionWorker) enqueue(records []*kgo.Record) {
	w.mu.Lock()
	w.queue = append(w.queue, records)
	if len(w.queue) >= maxPendingBatches && !w.paused {
		w.paused = true
		w.c.client.PauseFetchPartitions(w.fetchKey())
	}
	w.mu.Unlock()

	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// next забирает следующую пачку; nil, если очередь пуста. Место появилось:
// чтение партиции возобновляется
func (w *partitionWorker) next() []*kgo.Record {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.queue) == 0 {
		return nil
	}
	records := w.queue[0]
	w.queue = w.queue[1:]
	w.resumeLocked()
	return records
}

// resumeLocked снимает паузу. Клиент помнит её и после отзыва партиции,
// поэтому снимать надо и при остановке воркера
func (w *partitionWorker) resumeLocked() {
	if w.paused {
		w.paused = false
		w.c.client.ResumeFetchPartitions(w.fetchKey())
	}
}

func (w *partitionWorker) fetchKey() map[string][]int32 {
	return map[string][]int32{w.c.cfg.Topic: {w.partition}}
}

func (w *partitionWorker) run() {
	defer close(w.done)
	defer func() {
		w.commit()
		w.mu.Lock()
		w.resumeLocked()
		w.mu.Unlock()
	}()

	for {
		for records := w.next(); records != nil; records = w.next() {
			if !w.process(records) {
				return
			}
			w.commit()
		}
		select {
		case <-w.ctx.Done():
			return
		case <-w.wake:
		}
	}
}

// process обрабатывает записи по порядку. false, если воркер остановлен: за
// первой недоведённой записью оффсет не уходит никогда
func (w *partitionWorker) process(records []*kgo.Record) bool {
	for _, rec := range records {
		// commit перед отправкой в DLQ: она может ждать сколько угодно, а
		// готовые записи не должны ждать вместе с ней
		if w.ctx.Err() != nil || !w.c.processRecord(w.ctx, rec, w.commit) {
			return false
		}
		w.last = rec
	}
	return true
}

// commit синхронно коммитит оффсет последней обработанной записи + 1
func (w *partitionWorker) commit() {
	if w.last == nil {
		return
	}
	w.c.commit(w.ctx, w.last)
	w.last = nil
}
