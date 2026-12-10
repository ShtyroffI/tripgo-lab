// Package positions реализует фоновый сканер активных поездок без свежих координат
// и ограниченный пул воркеров для отправки запросов REQUEST_POSITION в Push Service
package positions

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

const (
	tracerName = "github.com/ShtyroffI/tripgo-lab/internal/worker/positions"

	resultQueued    = "queued"
	resultDuplicate = "duplicate"
	resultDropped   = "dropped"
	resultSuccess   = "success"
	resultError     = "error"
)

// Config задаёт параметры сканера и пула воркеров
type Config struct {
	CheckInterval  time.Duration
	StaleAfter     time.Duration
	Workers        int
	QueueSize      int
	RequestTimeout time.Duration
	TracerProvider trace.TracerProvider
	// Ticker опционален: в тестах подставляется фейковый тикер, в работе используется time.NewTicker
	Ticker Ticker
}

type job struct {
	trip        trip.StaleTrip
	scanSpanCtx trace.SpanContext
	token       uint64
}

type realTicker struct {
	t *time.Ticker
}

func (r *realTicker) C() <-chan time.Time { return r.t.C }
func (r *realTicker) Stop()               { r.t.Stop() }

// Pool сканирует зависшие активные поездки и рассылает запросы координат через пул воркеров
type Pool struct {
	finder  staleTripsFinder
	push    pushSender
	metrics metrics
	log     *slog.Logger
	cfg     Config
	tracer  trace.Tracer

	queue chan job

	mu        sync.Mutex
	inFlight  map[uuid.UUID]uint64
	nextToken uint64

	activeWorkers atomic.Int64

	scannerWg     sync.WaitGroup
	workersWg     sync.WaitGroup
	scannerCancel context.CancelFunc
	workersCancel context.CancelFunc

	stopOnce sync.Once
	stopErr  error
}

// New создаёт пул воркеров опроса координат с буферизованной очередью и дедупликацией
func New(
	finder staleTripsFinder,
	push pushSender,
	m metrics,
	log *slog.Logger,
	cfg Config,
) *Pool {
	tp := cfg.TracerProvider
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}

	return &Pool{
		finder:   finder,
		push:     push,
		metrics:  m,
		log:      log,
		cfg:      cfg,
		tracer:   tp.Tracer(tracerName),
		queue:    make(chan job, cfg.QueueSize),
		inFlight: make(map[uuid.UUID]uint64),
	}
}

// Start запускает горутины воркеров и сканера
func (p *Pool) Start(ctx context.Context) {
	scannerCtx, scannerCancel := context.WithCancel(ctx)
	workersCtx, workersCancel := context.WithCancel(ctx)
	p.scannerCancel = scannerCancel
	p.workersCancel = workersCancel

	for range p.cfg.Workers {
		p.workersWg.Add(1)
		go func() {
			defer p.workersWg.Done()
			p.runWorker(workersCtx)
		}()
	}

	p.scannerWg.Add(1)
	go func() {
		defer p.scannerWg.Done()
		p.runScanner(scannerCtx)
	}()

	p.log.InfoContext(ctx, "position scanner and workers started",
		"workers", p.cfg.Workers,
		"queue_size", p.cfg.QueueSize,
		"check_interval", p.cfg.CheckInterval,
		"stale_after", p.cfg.StaleAfter,
	)
}

// Cancel снимает поездку с обработки (вызывается после сохранения свежей координаты).
// Если задача ещё лежит в очереди, воркер пропустит её при выборе
func (p *Pool) Cancel(tripID uuid.UUID) {
	p.mu.Lock()
	delete(p.inFlight, tripID)
	p.mu.Unlock()
}

// Stop останавливает сканер, закрывает очередь и дожидается завершения воркеров
// в пределах ctx; при истечении ctx форсирует остановку активных запросов.
// Повторные вызовы Stop идемпотентны и возвращают результат первой остановки
func (p *Pool) Stop(ctx context.Context) error {
	p.stopOnce.Do(func() {
		if p.scannerCancel != nil {
			p.scannerCancel()
		}
		p.scannerWg.Wait()
		p.log.Info("position scanner stopped")

		close(p.queue)

		done := make(chan struct{})
		go func() {
			p.workersWg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-ctx.Done():
			if p.workersCancel != nil {
				p.workersCancel()
			}
			<-done
			p.stopErr = ctx.Err()
		}

		p.log.Info("position workers stopped")
	})

	return p.stopErr
}

func (p *Pool) runScanner(scannerCtx context.Context) {
	t := p.cfg.Ticker
	if t == nil {
		t = &realTicker{t: time.NewTicker(p.cfg.CheckInterval)}
	}
	defer t.Stop()

	for {
		select {
		case <-scannerCtx.Done():
			return
		case <-t.C():
			if scannerCtx.Err() != nil {
				return
			}
			p.scanOnce(scannerCtx)
		}
	}
}

func (p *Pool) scanOnce(ctx context.Context) {
	scanCtx, span := p.tracer.Start(ctx, "positions.scan")
	defer span.End()

	stale, err := p.finder.FindStaleActive(scanCtx, p.cfg.StaleAfter)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		p.log.WarnContext(scanCtx, "find stale active trips failed", "error", err)
		return
	}

	for _, st := range stale {
		p.enqueue(scanCtx, st, span.SpanContext())
	}
}

func (p *Pool) enqueue(ctx context.Context, st trip.StaleTrip, scanSpanCtx trace.SpanContext) {
	p.mu.Lock()
	if _, ok := p.inFlight[st.ID]; ok {
		p.mu.Unlock()
		p.metrics.StaleCheck(ctx, resultDuplicate)
		return
	}

	tok := p.nextToken + 1
	select {
	case p.queue <- job{trip: st, scanSpanCtx: scanSpanCtx, token: tok}:
		p.nextToken = tok
		p.inFlight[st.ID] = tok
		qLen := len(p.queue)
		p.mu.Unlock()
		p.metrics.QueueSize(ctx, qLen)
		p.metrics.StaleCheck(ctx, resultQueued)
	default:
		p.mu.Unlock()
		p.metrics.StaleCheck(ctx, resultDropped)
		p.metrics.PositionRequest(ctx, resultDropped)
		p.log.WarnContext(ctx, "position request queue full, dropping trip",
			"trip_id", st.ID,
			"driver_id", st.DriverID,
		)
	}
}

func (p *Pool) runWorker(workersCtx context.Context) {
	for j := range p.queue {
		if workersCtx.Err() != nil {
			return
		}

		p.metrics.QueueSize(workersCtx, len(p.queue))

		p.mu.Lock()
		tok, ok := p.inFlight[j.trip.ID]
		p.mu.Unlock()
		if !ok || tok != j.token {
			continue
		}

		p.processJob(workersCtx, j)
	}
}

func (p *Pool) processJob(ctx context.Context, j job) {
	active := p.activeWorkers.Add(1)
	p.metrics.ActiveWorkers(ctx, active)
	defer func() {
		// Удаляем из inFlight строго после завершения обработки задачи и только свой токен,
		// чтобы не затереть запись от повторно поставленной задачи после Cancel
		p.mu.Lock()
		if p.inFlight[j.trip.ID] == j.token {
			delete(p.inFlight, j.trip.ID)
		}
		p.mu.Unlock()

		remaining := p.activeWorkers.Add(-1)
		p.metrics.ActiveWorkers(ctx, remaining)
	}()

	spanOpts := []trace.SpanStartOption{
		trace.WithNewRoot(),
		trace.WithAttributes(
			attribute.String("trip_id", j.trip.ID.String()),
			attribute.String("driver_id", j.trip.DriverID.String()),
		),
	}
	if j.scanSpanCtx.IsValid() {
		spanOpts = append(spanOpts, trace.WithLinks(trace.Link{SpanContext: j.scanSpanCtx}))
	}

	jobCtx, span := p.tracer.Start(ctx, "positions.request", spanOpts...)
	defer span.End()

	reqCtx, cancel := context.WithTimeout(jobCtx, p.cfg.RequestTimeout)
	defer cancel()

	start := time.Now()
	err := p.push.RequestPosition(reqCtx, j.trip.ID, j.trip.DriverID)
	duration := time.Since(start)

	result := resultSuccess
	if err != nil {
		result = resultError
		span.SetStatus(codes.Error, err.Error())
		p.log.WarnContext(jobCtx, "push position request failed",
			"trip_id", j.trip.ID,
			"driver_id", j.trip.DriverID,
			"error", err,
		)
	}

	p.metrics.PositionRequest(jobCtx, result)
	p.metrics.PositionRequestDuration(jobCtx, result, duration)
}
