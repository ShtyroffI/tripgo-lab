//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/ShtyroffI/tripgo-lab/internal/infra/postgres"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/postgres/transaction"
	triprepo "github.com/ShtyroffI/tripgo-lab/internal/repository/trip"
)

const (
	redpandaImage = "docker.redpanda.com/redpandadata/redpanda:v25.2.4"
	migrationsDir = "../../migrations"
	queryTimeout  = 5 * time.Second
	// Общий предел на ожидание результата в тесте
	testTimeout = 30 * time.Second
)

// Общие для всех тестов пакета: по одному контейнеру Postgres и Redpanda
var (
	testPool   *pgxpool.Pool
	testTx     *transaction.Manager
	testRepo   *triprepo.Repository
	testBroker string
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

// run отдельно от TestMain, чтобы defer отработали до os.Exit
func run(m *testing.M) int {
	ctx := context.Background()

	pg, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("tripgo_test"),
		tcpostgres.WithUsername("test"),
		tcpostgres.WithPassword("test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "start postgres container:", err)
		return 1
	}
	defer func() {
		if err := testcontainers.TerminateContainer(pg); err != nil {
			fmt.Fprintln(os.Stderr, "terminate postgres container:", err)
		}
	}()

	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		fmt.Fprintln(os.Stderr, "connection string:", err)
		return 1
	}

	testPool, err = postgres.New(ctx, postgres.Config{
		URL:             dsn,
		MaxConns:        10,
		MinConns:        1,
		MaxConnLifetime: time.Hour,
		ConnectTimeout:  10 * time.Second,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "create pool:", err)
		return 1
	}
	defer testPool.Close()

	if err := migrate(ctx, testPool); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		return 1
	}
	testTx = transaction.New(testPool)
	testRepo = triprepo.New(testTx, queryTimeout)

	rp, err := redpanda.Run(ctx, redpandaImage)
	if err != nil {
		fmt.Fprintln(os.Stderr, "start redpanda container:", err)
		return 1
	}
	defer func() {
		if err := testcontainers.TerminateContainer(rp); err != nil {
			fmt.Fprintln(os.Stderr, "terminate redpanda container:", err)
		}
	}()

	testBroker, err = rp.KafkaSeedBroker(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "kafka seed broker:", err)
		return 1
	}

	return m.Run()
}

// migrate накатывает настоящие миграции из migrations/
func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()

	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	return goose.UpContext(ctx, db, migrationsDir)
}
