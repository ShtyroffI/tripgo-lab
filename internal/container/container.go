// Package container: единственное место, где создаются конкретные
// реализации и связываются между собой. Остальной код получает зависимости
// аргументами конструктора и знает только интерфейсы
package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/ShtyroffI/tripgo-lab/internal/config"
	"github.com/ShtyroffI/tripgo-lab/internal/consumer/tripcommands"
	"github.com/ShtyroffI/tripgo-lab/internal/events/tripevents"
	"github.com/ShtyroffI/tripgo-lab/internal/gateway/push"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/interceptor"
	grpcserver "github.com/ShtyroffI/tripgo-lab/internal/grpc/server"
	grpcaddpos "github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/addposition"
	grpccreate "github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/create"
	grpcfinish "github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/finish"
	grpcget "github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/get"
	grpclistpos "github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/listpositions"
	"github.com/ShtyroffI/tripgo-lab/internal/http/middleware"
	"github.com/ShtyroffI/tripgo-lab/internal/http/server"
	"github.com/ShtyroffI/tripgo-lab/internal/http/service"
	httpaddpos "github.com/ShtyroffI/tripgo-lab/internal/http/trip/addposition"
	httpcreate "github.com/ShtyroffI/tripgo-lab/internal/http/trip/create"
	httpfinish "github.com/ShtyroffI/tripgo-lab/internal/http/trip/finish"
	httpget "github.com/ShtyroffI/tripgo-lab/internal/http/trip/get"
	httplistpos "github.com/ShtyroffI/tripgo-lab/internal/http/trip/listpositions"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/postgres"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/postgres/transaction"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/telemetry"
	triprepo "github.com/ShtyroffI/tripgo-lab/internal/repository/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/addposition"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/create"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/finish"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/get"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/listpositions"
	"github.com/ShtyroffI/tripgo-lab/internal/worker/positions"
)

// publishTimeout: предел одной публикации события. Она идёт внутри запроса
// завершения поездки, поэтому брокера ждём недолго
const publishTimeout = 3 * time.Second

type Container struct {
	Log    *slog.Logger
	Server *http.Server
	// GRPCServer: второй транспорт поверх тех же usecase
	GRPCServer *grpcserver.Server

	telemetry  *telemetry.Telemetry
	pool       *pgxpool.Pool
	positions  *positions.Pool
	pushClient *push.Client
	producer   *kafka.Producer
	consumer   *kafka.Consumer
}

// New собирает сервис. ctx нужен для подключения к бд при старте
func New(ctx context.Context, cfg config.Config) (*Container, error) {
	log := telemetry.NewLogger(os.Stdout, cfg.LogLevel, cfg.OtelServiceName)

	tel, err := telemetry.Setup(ctx, telemetry.Config{
		Protocol:       cfg.OtelExporterProtocol,
		ServiceVersion: cfg.ServiceVersion,
	}, log)
	if err != nil {
		return nil, fmt.Errorf("setup telemetry: %w", err)
	}

	c, err := build(ctx, cfg, log, tel)
	if err != nil {
		// Телеметрия уже поднята: останавливаем, чтобы не оставить горутины
		return nil, errors.Join(err, tel.Shutdown(ctx))
	}
	return c, nil
}

func build(ctx context.Context, cfg config.Config, log *slog.Logger, tel *telemetry.Telemetry) (*Container, error) {
	pool, err := postgres.New(ctx, postgres.Config{
		URL:             cfg.DatabaseURL,
		MaxConns:        cfg.DatabaseMaxConns,
		MinConns:        cfg.DatabaseMinConns,
		MaxConnLifetime: cfg.DatabaseMaxConnLifetime,
		ConnectTimeout:  cfg.DatabaseConnectTimeout,
		TracerProvider:  tel.TracerProvider,
		MeterProvider:   tel.MeterProvider,
	})
	if err != nil {
		return nil, err
	}

	// Брокер лениво: недоступный Redpanda старту не мешает, публикация
	// событий деградирует до лога и счётчика result=error
	producer, err := kafka.New(kafka.Config{
		Brokers:        cfg.BrokerBrokers,
		Timeout:        publishTimeout,
		TracerProvider: tel.TracerProvider,
		MeterProvider:  tel.MeterProvider,
		Propagator:     tel.Propagator,
	})
	if err != nil {
		pool.Close()
		return nil, err
	}

	srv, grpcSrv, posPool, pushClient, createUC, err := buildServer(cfg, log, tel, pool, producer)
	if err != nil {
		producer.Close()
		pool.Close()
		return nil, err
	}

	consumer, err := buildConsumer(cfg, log, tel, createUC, producer)
	if err != nil {
		_ = pushClient.Close()
		producer.Close()
		pool.Close()
		return nil, err
	}

	return &Container{
		Log:        log,
		Server:     srv,
		GRPCServer: grpcSrv,
		telemetry:  tel,
		pool:       pool,
		positions:  posPool,
		pushClient: pushClient,
		producer:   producer,
		consumer:   consumer,
	}, nil
}

// buildConsumer собирает consumer команд: обработчик поверх usecase create,
// DLQ через общий producer, метрики consumed и lag
func buildConsumer(cfg config.Config, log *slog.Logger, tel *telemetry.Telemetry, createUC *create.Usecase, producer *kafka.Producer) (*kafka.Consumer, error) {
	cmdMetrics, err := telemetry.NewCommandMetrics(tel.MeterProvider)
	if err != nil {
		return nil, err
	}

	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:        cfg.BrokerBrokers,
		Group:          cfg.ConsumerGroup,
		Topic:          cfg.TripCommandsTopic,
		DLQTopic:       cfg.TripCommandsDLQTopic,
		Handler:        tripcommands.New(createUC, log),
		DLQ:            producer,
		Metrics:        cmdMetrics,
		Log:            log,
		TracerProvider: tel.TracerProvider,
		Propagator:     tel.Propagator,
	})
	if err != nil {
		return nil, err
	}

	if err := telemetry.RegisterConsumerLag(tel.MeterProvider, consumer); err != nil {
		_ = consumer.Stop(context.Background()) // цикл не запускали, только закрываем клиент
		return nil, err
	}
	return consumer, nil
}

func buildServer(cfg config.Config, log *slog.Logger, tel *telemetry.Telemetry, pool *pgxpool.Pool, producer *kafka.Producer) (*http.Server, *grpcserver.Server, *positions.Pool, *push.Client, *create.Usecase, error) {
	txManager := transaction.New(pool)
	trips := triprepo.New(txManager, cfg.DatabaseQueryTimeout)

	tripMetrics, err := telemetry.NewTripMetrics(tel.MeterProvider, trips)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}

	posMetrics, err := telemetry.NewPositionMetrics(tel.MeterProvider)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}

	eventMetrics, err := telemetry.NewEventMetrics(tel.MeterProvider)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	events := tripevents.NewPublisher(producer, eventMetrics, cfg.TripEventsTopic)

	pushClient, err := push.New(push.Config{
		Addr:           cfg.PushGRPCAddr,
		Timeout:        cfg.PushRequestTimeout,
		TracerProvider: tel.TracerProvider,
		MeterProvider:  tel.MeterProvider,
		Propagator:     tel.Propagator,
	})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}

	posPool := positions.New(trips, pushClient, posMetrics, log, positions.Config{
		CheckInterval:  cfg.PositionCheckInterval,
		StaleAfter:     cfg.PositionStaleAfter,
		Workers:        cfg.PositionWorkers,
		QueueSize:      cfg.PositionQueueSize,
		RequestTimeout: cfg.PushRequestTimeout,
		TracerProvider: tel.TracerProvider,
	})

	createUC := create.New(trips, txManager, tripMetrics, log)
	getUC := get.New(trips)
	finishUC := finish.New(trips, txManager, events, tripMetrics, log)
	addPosUC := addposition.New(trips, txManager, posPool, tripMetrics, log)
	listPosUC := listpositions.New(trips)

	httpMetrics, err := middleware.Metrics(tel.MeterProvider)
	if err != nil {
		_ = pushClient.Close()
		return nil, nil, nil, nil, nil, err
	}

	srv := server.New(cfg.HTTPAddr, server.Handlers{
		Create:        httpcreate.New(createUC, log),
		Get:           httpget.New(getUC, log),
		Finish:        httpfinish.New(finishUC, log),
		AddPosition:   httpaddpos.New(addPosUC, log),
		ListPositions: httplistpos.New(listPosUC, log),
		Service:       service.New(pool, cfg.DatabaseQueryTimeout),
	}, log,
		// Порядок фиксирован заданием: Recover → Tracing → Logging → Metrics
		middleware.Recover(log),
		middleware.Tracing(tel.TracerProvider, tel.Propagator),
		middleware.Logging(log),
		httpMetrics,
	)

	grpcSrv, err := buildGRPCServer(cfg, log, tel, grpcUseCases{
		create: createUC, get: getUC, finish: finishUC, addPos: addPosUC, listPos: listPosUC,
	})
	if err != nil {
		_ = pushClient.Close()
		return nil, nil, nil, nil, nil, err
	}

	return srv, grpcSrv, posPool, pushClient, createUC, nil
}

// grpcUseCases: те же экземпляры usecase, что и у HTTP
type grpcUseCases struct {
	create  *create.Usecase
	get     *get.Usecase
	finish  *finish.Usecase
	addPos  *addposition.Usecase
	listPos *listpositions.Usecase
}

func buildGRPCServer(cfg config.Config, log *slog.Logger, tel *telemetry.Telemetry, uc grpcUseCases) (*grpcserver.Server, error) {
	rpcMetrics, err := interceptor.Metrics(tel.MeterProvider)
	if err != nil {
		return nil, err
	}

	return grpcserver.New(cfg.GRPCAddr, grpcserver.Handlers{
		Create:        grpccreate.New(uc.create, log),
		Get:           grpcget.New(uc.get, log),
		Finish:        grpcfinish.New(uc.finish, log),
		AddPosition:   grpcaddpos.New(uc.addPos, log),
		ListPositions: grpclistpos.New(uc.listPos, log),
	},
		// Tracing: stats-хендлер, он срабатывает раньше перехватчиков и
		// кладёт спан в ctx, поэтому Recover и Logging пишут trace_id
		interceptor.Tracing(tel.TracerProvider, tel.Propagator),
		// Порядок фиксирован заданием: Recover → Tracing → Logging → Metrics
		grpc.ChainUnaryInterceptor(
			interceptor.Recover(log),
			interceptor.Logging(log),
			rpcMetrics,
		),
	), nil
}

// Start запускает фоновый сканер устаревших координат, пул воркеров и
// consumer команд
func (c *Container) Start(ctx context.Context) {
	c.positions.Start(ctx)
	c.consumer.Start(ctx)
}

// Close освобождает ресурсы после остановки HTTP и gRPC-серверов:
// сначала останавливает consumer (он дорабатывает текущую запись, коммитит
// оффсеты и покидает группу; ему ещё нужны пул бд для usecase и producer для
// DLQ, поэтому первым), затем сканер и воркеров, затем закрывает producer (дописывает
// буфер, пока запросы уже не приходят; публикации синхронные, поэтому
// ничего не теряется), затем дописывает телеметрию, чтобы в неё попали
// спаны и метрики последних публикаций
// (последний сбор метрик ходит в бд), закрывает gRPC-соединение с Push Service и пул бд.
// Телеметрия не критичная зависимость: если коллектор недоступен,
// остаток данных теряется, это Warn, а не ошибка остановки
func (c *Container) Close(ctx context.Context) {
	if err := c.consumer.Stop(ctx); err != nil {
		c.Log.Warn("command consumer shutdown timed out", "error", err)
	}
	if err := c.positions.Stop(ctx); err != nil {
		c.Log.Warn("position worker pool shutdown timed out", "error", err)
	}
	c.producer.Close()
	if err := c.telemetry.Shutdown(ctx); err != nil {
		c.Log.Warn("telemetry shutdown failed, unsent data dropped", "error", err)
	}
	if err := c.pushClient.Close(); err != nil {
		c.Log.Warn("push grpc client close failed", "error", err)
	}
	c.pool.Close()
}
