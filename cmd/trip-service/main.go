// Command trip-service: HTTP и gRPC API поездок. main только читает конфигурацию,
// собирает контейнер, запускает серверы и ждёт сигнала остановки
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/ShtyroffI/tripgo-lab/internal/config"
	"github.com/ShtyroffI/tripgo-lab/internal/container"
)

// version: версия сборки для атрибута service.version.
// Проставляется при сборке: go build -ldflags "-X main.version=..."
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	cfg.ServiceVersion = version

	// Отменяется по SIGINT/SIGTERM
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	c, err := container.New(ctx, cfg)
	if err != nil {
		return fmt.Errorf("build service: %w", err)
	}

	// Передаём фоновый контекст: при SIGINT сначала штатно останавливается HTTP-сервер,
	// а затем c.Close(ctx) останавливает сканер и даёт воркерам доработать очередь
	c.Start(context.Background())

	// Буфер на оба сервера: горутина не зависнет, если читать уже некому
	serverErr := make(chan error, 2)
	go func() {
		c.Log.Info("service started", "transport", "http", "addr", cfg.HTTPAddr, "version", version)
		if err := c.Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- fmt.Errorf("http server: %w", err)
		}
	}()
	go func() {
		c.Log.Info("service started", "transport", "grpc", "addr", cfg.GRPCAddr, "version", version)
		if err := c.GRPCServer.ListenAndServe(); err != nil {
			serverErr <- fmt.Errorf("grpc server: %w", err)
		}
	}()

	// Любой сервер упал: останавливаем весь сервис, второй транспорт без
	// первого не оставляем
	var runErr error
	select {
	case <-ctx.Done():
		c.Log.Info("shutdown signal received")
	case err := <-serverErr:
		runErr = err
	}

	return errors.Join(runErr, shutdown(c, cfg))
}

// shutdown: перестаём принимать запросы на обоих транспортах и ждём текущие
// (HTTP Shutdown и gRPC GracefulStop идут параллельно), затем дописываем
// телеметрию и закрываем пул. Общий бюджет SHUTDOWN_TIMEOUT: по его истечении
// gRPC обрывается через Stop, выходим принудительно и пишем об этом в лог
func shutdown(c *container.Container, cfg config.Config) error {
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	var (
		wg               sync.WaitGroup
		httpErr, grpcErr error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		httpErr = c.Server.Shutdown(ctx)
	}()
	go func() {
		defer wg.Done()
		grpcErr = c.GRPCServer.Shutdown(ctx)
	}()
	wg.Wait()

	err := errors.Join(wrap("http", httpErr), wrap("grpc", grpcErr))
	if err != nil {
		c.Log.Error("graceful shutdown timed out, forcing exit", "error", err)
		err = fmt.Errorf("graceful shutdown: %w", err)
	}
	c.Close(ctx)

	if err == nil {
		c.Log.Info("service stopped")
	}
	return err
}

func wrap(transport string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", transport, err)
}
