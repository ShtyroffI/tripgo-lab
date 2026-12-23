# TripGo: Trip Service

Учебный сервис такси (курс «Разработка микросервисов на Go»). В этом README:
как поднять сервис и прогнать тесты, какие переменные окружения он читает, как
устроен код, что сделано в каждой работе и какие приняты решения.

## Лабораторная работа 4: gRPC и события

Сервис отвечает по gRPC рядом с HTTP, ходит в Push Service по gRPC,
публикует событие о завершении поездки в Kafka (Redpanda) и создаёт поездки
по командам из Kafka.

Сделано:

- gRPC-контракт `contracts/proto/trip/v1/trip_service.proto`, код в
  `internal/generated` через `make generate` (см. [gRPC-транспорт](#grpc-транспорт));
- gRPC-сервер на тех же usecase: interceptor'ы Recover → Tracing → Logging →
  Metrics, health, reflection, `GracefulStop` в общем shutdown; маппинг ошибок
  в одном месте, `internal/grpc/grpcerror`;
- push-гейтвей переведён с HTTP на gRPC без диффа в `internal/usecase` и
  `internal/worker` (см. [Push Service по gRPC](#push-service-по-grpc));
- producer `trip.completed` в `trip.events.v1` после коммита `finish`, где
  событие может потеряться — в [Публикация событий](#публикация-событий-kafka);
- inbox `processed_commands` и идемпотентный `CreateFromCommand`
  (см. [Идемпотентное создание](#идемпотентное-создание-поездки-по-команде-inbox));
- consumer `trip.commands.v1` с ручным коммитом оффсетов и DLQ
  `trip.commands.v1.dlq` (см. [Consumer команд и DLQ](#consumer-команд-и-dlq));
- метрики `rpc.server.duration`, `rpc.client.duration`,
  `messaging.publish.duration`, `tripgo.events.published`,
  `tripgo.commands.consumed`, `tripgo.consumer.lag`;
- тесты: gomock и bufconn для gRPC, testcontainers с Redpanda и Postgres для
  producer, consumer и сквозного сценария `internal/e2e`.

## Лабораторная работа 3: координаты и опрос устаревших поездок

Сервис принимает координаты активных поездок, отдаёт маршрут и фоново
опрашивает водителей, от которых давно не приходили обновления.

Сделано:

- ручки `POST /api/v1/trips/{tripId}/positions` (`201`) и
  `GET /api/v1/trips/{tripId}/positions` (`200`) по контракту OpenAPI
  (`addposition`, `listpositions`);
- миграции `00003_add_trip_positions.sql` (колонка `last_position_at` и таблица
  `trip_positions`) и `00004_create_trips_stale_idx.sql` (частичный индекс
  `trips_active_stale_idx` через `CREATE INDEX CONCURRENTLY` без транзакции);
- клиент Push Service (`internal/gateway/push`): в ЛР3 был HTTP, в ЛР4
  переведён на gRPC (см. «Push Service по gRPC»);
- фоновый сканер и пул воркеров (`internal/worker/positions`) с буферизованной
  очередью, дедупликацией и отменой через `inFlight` с токеном поколения
  (подробности в разделе «Опрос устаревших поездок»);
- телеметрия ЛР3: 6 новых метрик, клиентский спан вызова Push Service,
  связь спанов `positions.scan` → `positions.request`;
- unit-тесты на новые компоненты (включая `goleak` в `internal/worker/positions`)
  и интеграционные тесты репозитория (включая `EXPLAIN` для
  `trips_active_stale_idx`).

Задания со звёздочкой не делались.

## Лабораторная работа 2: архитектура, тесты, observability

Снаружи сервис ведёт себя так же, как после работы 1: те же ручки, контракт
не менялся, новых миграций нет. Изменилось устройство кода внутри.

Сделано:

- код разложен по слоям: домен, usecase, транспорт, репозиторий,
  инфраструктура (раздел «Архитектура»);
- доменная модель с переходом статусов `Trip.Finish` и доменными ошибками,
  перевод ошибки в HTTP-ответ собран в одном месте (`internal/http/domainerror`);
- интерфейсы зависимостей объявлены на стороне потребителя, все зависимости
  собираются вручную в `internal/container`, `main` только запускает;
- `golangci-lint` с конфигом курса, правила слоёв проверяет `depguard`;
- тесты: unit на домен, usecase (`gomock`), маппинг ошибок, хендлеры
  (`httptest`) и middleware; интеграционные на репозиторий с настоящим
  PostgreSQL (`testcontainers-go`), включая откат транзакции;
- OpenTelemetry: трейсы HTTP и запросов в БД, метрики из каталога курса,
  экспорт по OTLP в коллектор; логи `slog` в JSON с `trace_id` и `span_id`;
- middleware `Recover → Tracing → Logging → Metrics`.

Задание со звёздочкой (мутационное тестирование) не делалось.

## Лабораторная работа 1: HTTP API и PostgreSQL

- `POST /api/v1/trips`, `GET /api/v1/trips/{tripId}`,
  `POST /api/v1/trips/{tripId}/finish`, `GET /health`, `GET /ready` по контракту
  `contracts/openapi/trip-service.openapi.yaml`, код сгенерирован `oapi-codegen`;
- миграции `goose` для `trips` и `trip_status_history`;
- `pgxpool`, `squirrel` и собственный менеджер транзакций;
- ошибки в формате `application/problem+json` (RFC 9457) с полем `code`;
- graceful shutdown по `SIGINT` и `SIGTERM`;
- со звёздочкой: многостадийный `Dockerfile`. `Idempotency-Key` сервис
  принимает, но игнорирует.

## Требования

- Go (версия указана в `go.mod`)
- Docker: нужен `tripgoctl` и интеграционным тестам (`testcontainers` поднимает PostgreSQL)
- `tripgoctl`: PostgreSQL, коллектор OpenTelemetry, Jaeger, Prometheus, Grafana
- `make`, `golangci-lint` v2
- `protoc` для `make generate` (`brew install protobuf`)
- `curl`, `jq`, `psql` для ручной проверки (по желанию)

`oapi-codegen`, `goose` и `mockgen` ставить не нужно: это tool-зависимости из
`go.mod`, они запускаются через `go tool`. Так же подключены плагины
`protoc-gen-go` и `protoc-gen-go-grpc`: `make generate` генерирует gRPC-код из
`contracts/proto` в `internal/generated`, ставить плагины глобально не нужно.

## Как запустить

```bash
tripgoctl cluster start          # один раз на машине
tripgoctl environment start      # поднимает окружение лабы и создаёт .env
tripgoctl connect                # адреса и ссылки на Jaeger, Grafana, Prometheus

make migrate                     # накатить миграции
make run                         # запустить сервис
```

`make` сам читает настройки из `.env`. Остановить окружение:

```bash
tripgoctl environment stop
```

Команды:

| Команда | Что делает |
|---|---|
| `make run` | запускает сервис |
| `make migrate` / `make migrate-down` | накатывает / откатывает все миграции |
| `make generate` | вся кодогенерация: `api/api.gen.go` из OpenAPI, gRPC-код из proto в `internal/generated` (нужен `protoc`) и моки `mocks_test.go` (`go generate`) |
| `make lint` | `golangci-lint run ./...` с конфигом `.golangci.yml` |
| `make test` | unit-тесты с `-race` (без Docker); в конце печатает общее покрытие и покрытие `domain` + `usecase` |
| `make test-integration` | интеграционные тесты: репозиторий (PostgreSQL), producer и consumer (Redpanda) и сквозной e2e «команда в Redpanda → поездка в PostgreSQL»; нужен Docker |

## Тесты

`make test` запускает только unit-тесты (`go test -race -coverprofile=coverage.out ./...`)
без Docker и PostgreSQL, а в конце печатает общее покрытие и покрытие `domain` + `usecase`.

Интеграционные тесты помечены `//go:build integration` и лежат в
`internal/repository/trip/*_integration_test.go`, `internal/infra/kafka/*_integration_test.go` и
`internal/e2e/*_integration_test.go`.
Их запускает `make test-integration`
(`go test -race -tags integration ./internal/repository/... ./internal/infra/kafka/... ./internal/e2e/...`).
Для этого нужен запущенный Docker, `tripgoctl` не нужен: интеграционные тесты сами поднимают
PostgreSQL 16 и Redpanda в контейнерах (`testcontainers-go`) и накатывают на PostgreSQL
миграции из `migrations/`. Первый запуск скачивает образы `postgres:16-alpine` и
`docker.redpanda.com/redpandadata/redpanda:v25.2.4`.

Каждый интеграционный тест создаёт свои данные с новыми UUID и удаляет их в
`t.Cleanup`, поэтому тесты не зависят друг от друга и проходят при повторном
запуске (`-count=2`).

Где какие сценарии:

| Сценарий | Тест |
|---|---|
| создание поездки, успех | `usecase/trip/create`: `TestUsecase_Create_Success`; `http/trip/create`: `TestHandler_CreateTrip_Created` |
| водитель занят → `ErrDriverBusy` → `409` | `TestUsecase_Create_DriverBusy`; `TestHandler_CreateTrip_UsecaseErrors`; репозиторий: `TestSaveSecondActiveTripForDriverReturnsDriverBusy` |
| завершение активной поездки | `TestUsecase_Finish_ActiveTrip_Success`; `TestHandler_FinishTrip_Success`; `TestFinishFlowInTransaction` |
| завершение завершённой → `ErrTripCompleted` → `409` | `TestUsecase_Finish_AlreadyCompleted_ErrTripCompleted`; `TestHandler_FinishTrip_Errors`; домен: `TestFinish` |
| несуществующая → `ErrTripNotFound` → `404` | `TestUsecase_Get_Errors`; `TestHandler_GetTrip_Errors`; `TestGetUnknownTripReturnsNotFound` |
| невалидное тело → `400 invalid_request` | `TestHandler_CreateTrip_InvalidBody_400InvalidRequest`; домен: `TestParamsValidate` |
| ошибка репозитория → `500` без деталей в ответе | `TestUsecase_Create_RepositoryError`, `TestUsecase_Finish_RepositoryError`, `TestUsecase_Get_Errors`; `TestHandler_*_Errors`, `TestHandler_CreateTrip_UsecaseErrors`; `domainerror`: `TestProblem_UnknownErrorHidesDetails`, `TestWrite` |
| откат обоих `INSERT` при ошибке | `TestCreateRollsBackBothInsertsOnHistoryFailure` |
| сохранение координаты активной поездки | `domain`: `TestNewPosition`, `TestCanRecordPosition`; `usecase/trip/addposition`: `TestUsecase_Add_Success`; `http/trip/addposition`: `TestHandler_CreateTripPosition_Created`, `TestHandler_CreateTripPosition_ZeroCoordinatesAccepted`; репозиторий: `TestSavePositionUpdatesLastPositionAtWithoutGoingBackwards`, `TestSavePositionRollsBackTransactionOnError` |
| координата на несуществующую/завершённую поездку | `usecase/trip/addposition`: `TestUsecase_Add_TripNotFound`, `TestUsecase_Add_TripCompleted`; `http/trip/addposition`: `TestHandler_CreateTripPosition_UsecaseErrors`, `TestHandler_CreateTripPosition_InvalidBody_400InvalidRequest` |
| список координат поездки | `usecase/trip/listpositions`: `TestUsecase_List_Success`, `TestUsecase_List_TripNotFound`, `TestUsecase_List_RepositoryError`; `http/trip/listpositions`: `TestHandler_ListTripPositions_Empty`, `TestHandler_ListTripPositions_NonEmpty`, `TestHandler_ListTripPositions_Errors` |
| выборка устаревших поездок и индекс | `TestFindStaleActiveFiltersAndOrdersByOldest`, `TestFindStaleActiveUsesIndex` |
| gRPC-клиент Push Service (`bufconn`) и конфиг | `gateway/push`: `TestRequestPosition_Success`, `TestRequestPosition_ErrorCodes` (`Unavailable`, `ResourceExhausted`, `InvalidArgument`), `TestRequestPosition_Timeout`, `TestRequestPosition_TracePropagation`, `TestRequestPosition_DurationMetric`, `TestClient_Close`; `config`: `TestLoadInvalidPositionAndPush` |
| фоновый пул опроса, дедупликация, переполнение очереди, остановка и отсутствие утечек горутин (`goleak`) | `worker/positions`: `TestMain` (`goleak.VerifyTestMain`), `TestPool_Deduplication`, `TestPool_CancelBeforeWorkerReadsQueue`, `TestPool_CancelAndReenqueueDoesNotReviveOldJob`, `TestPool_QueueOverflowDropsWithoutBlockingScanner`, `TestPool_FixedWorkerPoolConcurrency`, `TestPool_GracefulShutdownDrainsQueue`, `TestPool_ForcedShutdownOnCancelledContext`, `TestPool_SpanLinkAndRootSpan`, `TestPool_DefaultRealTickerNoLeak` |

Сквозной тест `internal/e2e` поднимает PostgreSQL и Redpanda и собирает настоящую
цепочку: consumer, обработчик команд, usecase `CreateFromCommand`, менеджер
транзакций, репозиторий. Сценарии: валидная команда создаёт активную поездку и
запись в `processed_commands` (`TestE2E_ValidCommandCreatesTrip`); повтор того же
`command_id` поездку не дублирует (`TestE2E_DuplicateCommandCreatesOneTrip`); битый
JSON уезжает в DLQ с заголовками `dlq.*`, следующая команда обрабатывается
(`TestE2E_BrokenJSONGoesToDLQAndNextCommandProcessed`); новая команда для занятого
водителя уезжает в DLQ с причиной `driver_busy`
(`TestE2E_NewCommandForBusyDriverGoesToDLQ`). Результат ждём опросом с дедлайном
(`require.Eventually`), в конце проверяем закоммиченные оффсеты группы.

Покрытие `internal/domain` и `internal/usecase`: 100%.

## Архитектура

### Слои

```
cmd/trip-service/        main: конфиг → container.New → c.Start → сигнал → shutdown
internal/
  config/                разбор и проверка переменных окружения
  container/             создаёт все реализации и связывает их
  domain/trip/           поездка, координаты (Position), статусы, правила, доменные ошибки
  model/                 структуры между слоями (CreateTripInput, AddPositionInput)
  usecase/trip/          create, get, finish, addposition, listpositions: бизнес-сценарии
  http/
    trip/                create, get, finish, addposition, listpositions: пакет на ручку
    service/             /health, /ready
    server/              роутер chi, http.Server, таймауты
    domainerror/         ошибка → problem+json, одно место
    middleware/          Recover, Tracing, Logging, Metrics
    response/            запись JSON и перевод поездки/координат в тип контракта
  gateway/push/          gRPC-клиент Push Service (PushService/SendPush, otelgrpc)
  worker/positions/      фоновый сканер устаревших поездок и пул воркеров
  repository/trip/       SQL на squirrel + pgx
  infra/
    postgres/            пул pgx и инструментирование запросов
      transaction/       менеджер транзакций
    telemetry/           OpenTelemetry: трейсы, метрики, логгер
api/                     код, сгенерированный из OpenAPI
```

Как идёт запрос на создание поездки:

```
HTTP → middleware → http/trip/create (разбор JSON → model.CreateTripInput)
     → usecase/trip/create (trip.New: правила домена; tx.Do: Save + AddStatusHistory)
     → repository/trip (SQL) → pgxpool
ошибка из любого слоя → http/domainerror → problem+json
```

### Кто от кого зависит

Зависимости направлены внутрь:

```
http ─────────► usecase ─────► domain ◄──── repository ◄──── infra
  │               │                              ▲
  └──► domain     └──► model ──► domain          │
container ──► всё (единственное место сборки)  ──┘
```

- `domain` не импортирует ничего из сервиса и никакой инфраструктуры: ни
  `net/http`, ни `chi`, ни `pgx`, ни `squirrel`, ни `otel`, ни `api`. Это видно
  так:
  ```bash
  go list -deps ./internal/domain/... | grep -E 'jackc/pgx|go-chi|net/http'
  ```
- `usecase` знает домен и `model`, но не транспорт, не бд и не сгенерированный
  `api`.
- `http` знает usecase только через свои интерфейсы, переводит запрос в
  `model` и не импортирует `repository` и `infra`.
- `repository` знает домен и менеджер транзакций из `infra`.

Правила закреплены в `.golangci.yml` (`depguard`): нарушение ломает
`make lint`. В выданный курсом конфиг добавлены правила из таблицы задания,
которых в нём не было: `domain` и `usecase` не импортируют `api`, `http` не
импортирует `repository` и `infra`.

### Где объявлены интерфейсы и почему там

Интерфейсы объявляет потребитель, в `contract.go` своего пакета, и они
неэкспортируемые. Например, `usecase/trip/finish/contract.go` описывает
`tripRepository` с тремя методами, которые нужны именно завершению поездки, и
`txManager` с одним `Do`. Реализация (`repository/trip.Repository`) про эти
интерфейсы не знает, Go проверяет совпадение методов при сборке в `container`.

Почему так:

- usecase формулирует, что ему нужно, а не подстраивается под реализацию.
  Интерфейсы узкие: у `get` один метод, у `finish` три, вместо одного общего
  `Storage`. Их легко мокать, и они точно показывают зависимость;
- моки (`mockgen` через `go:generate`) генерируются рядом в `mocks_test.go`:
  они нужны только тестам этого пакета;
- пакеты не мешают друг другу: изменение интерфейса `create` не трогает `get`.

Так же устроены остальные слои: хендлеры объявляют интерфейс `usecase`,
`http/server` собирает ручки через интерфейсы, `http/service` зависит от
`pinger`, репозиторий от `executorProvider`, usecase от `metrics`.

Все конкретные реализации создаются в одном месте, `internal/container`:
только там вызывается `postgres.New` (пул) и конструкторы репозитория, usecase,
хендлеров и сервера. DI-фреймворка нет, глобальных синглтонов нет: логгер,
провайдеры телеметрии и пул передаются аргументами конструкторов.

### gRPC-транспорт

Второй транспорт работает рядом с HTTP на `GRPC_ADDR` (в окружении `:9091`).
Домен, usecase и репозиторий общие: `container` создаёт один набор usecase и
отдаёт его обоим серверам. gRPC-слой только разбирает protobuf, зовёт usecase
и переводит ошибку в код.

Раскладка:

- `internal/grpc/trip/{create,get,finish,addposition,listpositions}`: ручки,
  каждая со своим узким интерфейсом usecase в `contract.go`;
- `internal/grpc/convert`: protobuf ↔ модель (UUID, `Timestamp`, статус);
- `internal/grpc/grpcerror`: единственный `switch` «ошибка → код gRPC»;
- `internal/grpc/interceptor`: `Recover`, `Tracing`, `Logging`, `Metrics`;
- `internal/grpc/server`: адаптер `tripv1.TripServiceServer`, health,
  reflection, запуск и остановка.

**Методы** (сервис `tripgo.trip.v1.TripService`): `CreateTrip`, `GetTrip`,
`FinishTrip`, `AddPosition`, `ListPositions`. Те же операции, что и в HTTP;
фильтров у `ListPositions` нет, как и в HTTP-контракте.

**Вызов через grpcurl** (reflection включён, `.proto` не нужен):

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext localhost:9091 describe tripgo.trip.v1.CreateTripRequest
grpcurl -plaintext localhost:9091 grpc.health.v1.Health/Check

grpcurl -plaintext -d '{
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "a3c2e8f4-1b6d-4c3a-9e5f-0d7b8a1c2e34",
  "start_point": {"latitude": 55.75, "longitude": 37.61},
  "end_point": {"latitude": 55.80, "longitude": 37.70},
  "price": 1500
}' localhost:9091 tripgo.trip.v1.TripService/CreateTrip

grpcurl -plaintext -d '{"trip_id": "<id>"}' localhost:9091 tripgo.trip.v1.TripService/GetTrip
grpcurl -plaintext -d '{"trip_id": "<id>", "coordinates": {"latitude": 55.76, "longitude": 37.62}, "recorded_at": "2026-12-10T19:00:00Z"}' \
  localhost:9091 tripgo.trip.v1.TripService/AddPosition
grpcurl -plaintext -d '{"trip_id": "<id>"}' localhost:9091 tripgo.trip.v1.TripService/ListPositions
grpcurl -plaintext -d '{"trip_id": "<id>"}' localhost:9091 tripgo.trip.v1.TripService/FinishTrip
```

**Ошибки → коды gRPC** (одно место, `internal/grpc/grpcerror`):

| Ошибка | Код |
|---|---|
| `*trip.ValidationError`, ошибка разбора запроса (не UUID, нет вложенного сообщения) | `InvalidArgument` |
| `ErrTripNotFound` | `NotFound` |
| `ErrTripCompleted` | `FailedPrecondition` |
| `ErrDriverBusy` | `AlreadyExists` |
| всё остальное, в том числе паника | `Internal` без деталей, подробности в логе |

**Interceptor'ы.** Порядок такой же, как у HTTP: Recover → Tracing → Logging →
Metrics → ручка.

- `Tracing` это stats-хендлер `otelgrpc` (`grpc.StatsHandler`). Он срабатывает
  до перехватчиков и кладёт спан в `ctx`, поэтому остальные видят его снаружи
  и внутри цепочки: записи `Recover` и `Logging` получают `trace_id` и
  `span_id`, а паника, превращённая в `Internal`, помечает спан ошибкой. Имя
  спана `tripgo.trip.v1.TripService/CreateTrip`, контекст трейса приходит в
  метаданных (W3C TraceContext). Метрики `otelgrpc` выключены (как у
  `otelhttp`): гистограмму пишет `Metrics`.
- `Recover` превращает панику в `Internal "internal error"`, пишет значение и
  стектрейс в лог один раз, процесс не падает.
- `Logging`: одна запись `rpc handled` на вызов (`rpc.service`, `rpc.method`,
  `rpc.grpc.status_code`, `grpc_code`, `duration_ms`). `Error` для `Internal`,
  `Unknown`, `DataLoss`, остальное `Info`, как 4xx в HTTP.
- `Metrics`: `rpc.server.duration` (см. Observability).

Перехватчики unary: у сервиса стримов нет. Reflection работает по стриму и
мимо них проходит (спан для него создаёт stats-хендлер), а unary-вызов
`Health/Check` проходит всю цепочку и попадает в лог и метрику, как `/health`
в HTTP.

**Health и reflection.** Зарегистрирован `grpc.health.v1.Health`: статус
`SERVING` для `""` и `tripgo.trip.v1.TripService` выставляется при старте,
при остановке `NOT_SERVING` ставится до `GracefulStop`. Reflection включён
через `reflection.Register`.

**Запуск и остановка.** `main` запускает HTTP и gRPC в отдельных горутинах;
если любой из них упал (например, занят порт), останавливается весь сервис.
По сигналу параллельно идут `http.Server.Shutdown` и gRPC `Shutdown` (health
`NOT_SERVING`, затем `GracefulStop`); если бюджет `SHUTDOWN_TIMEOUT` кончился,
gRPC обрывается через `Stop`. Только после остановки обоих транспортов
выполняется `container.Close` (воркеры, телеметрия, пул).

### Отступления от раскладки из задания

Где задание и сквозные требования курса (`docs/conventions.md`) расходятся,
сделано по сквозным требованиям:

- точка входа `cmd/trip-service/`, а не `cmd/service/`: так в разделе 8
  `conventions.md`;
- сгенерированный код в `api/`, а не в `internal/generated/`: так в разделе 8
  `conventions.md`, и именно `api/` исключён из линтера в конфиге курса;
- `container.New(ctx, cfg)` принимает `ctx`: при сборке сервис подключается к
  бд, а по разделу 2 `conventions.md` каждая функция с I/O принимает `ctx`;
- добавлен пакет `internal/http/response`: запись JSON и перевод поездки в
  `api.Trip` общие для трёх ручек, поэтому у `get` и `finish` нет своих
  `convert.go`.

## Опрос устаревших поездок

Фоновый контур (`internal/worker/positions`) периодически ищет активные
поездки без свежих координат и отправляет водителям команду
`REQUEST_POSITION` через Push Service (`internal/gateway/push`):

```
сканер (tick POSITION_CHECK_INTERVAL)
  │  FindStaleActive(POSITION_STALE_AFTER)
  ▼
inFlight[tripID] = token ──► очередь (chan job, POSITION_QUEUE_SIZE) ──► воркеры (POSITION_WORKERS) ──► Push Service (gRPC SendPush)
  ▲                                                                                                        (таймаут PUSH_REQUEST_TIMEOUT)
  │  Cancel(tripID) удаляет запись из inFlight
POST /api/v1/trips/{tripId}/positions (usecase addposition)
```

### Конфигурация

| Переменная | Что задаёт | Ограничения |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | период запуска сканера | `> 0` |
| `POSITION_STALE_AFTER` | порог устаревания `COALESCE(last_position_at, started_at)` | `> 0` |
| `POSITION_WORKERS` | количество горутин-воркеров | `>= 1` |
| `POSITION_QUEUE_SIZE` | ёмкость буферизованной очереди задач | `>= 1` |
| `PUSH_GRPC_ADDR` | адрес gRPC Push Service, `host:port` | не пустой |
| `PUSH_ADMIN_URL` | админ-URL мок-сервера Push Service (в `.env` для окружения `tripgoctl`; сам сервис не читает) | — |
| `PUSH_REQUEST_TIMEOUT` | таймаут одного gRPC-вызова Push Service | `> 0` |

### Push Service по gRPC

С ЛР4 `internal/gateway/push` ходит в Push Service по gRPC
(`tripgo.push.v1.PushService/SendPush`), адрес берётся из `PUSH_GRPC_ADDR`.
Интерфейс `pushSender.RequestPosition(ctx, tripID, driverID)` остался прежним,
поэтому `internal/usecase` и `internal/worker` не менялись
(`git diff -- internal/usecase internal/worker` пуст).

- Соединение создаётся один раз в `container` через `grpc.NewClient` и
  переиспользуется всеми воркерами, закрывается в `Container.Close`.
- На каждый вызов `context.WithTimeout(PUSH_REQUEST_TIMEOUT)`, ровно одна попытка
  без ретраев: политикой повторов управляет вызывающий слой.
- Запрос: `request_id` (новый UUID), `recipient_id` (водитель),
  `kind=PUSH_KIND_REQUEST_POSITION`, `data{trip_id}`.
- Успех (`OK`) возвращает `nil`. Любой другой исход возвращается как
  `*push.Error{Code, Msg}` с исходной ошибкой gRPC внутри (`Unwrap`). Код входит
  в текст ошибки, который воркер пишет в Warn-лог, поэтому `Unavailable`,
  `DeadlineExceeded` и `ResourceExhausted` различаются в логе. Клиентские ошибки
  (`InvalidArgument`) тоже приходят как `*push.Error` с соответствующим кодом.
- Метрика `rpc.client.duration` (секунды; `rpc.system`, `rpc.service`,
  `rpc.method`, `rpc.grpc.status_code`) пишется клиентским перехватчиком внутри
  гейтвея, потому что метрики воркера менять нельзя. Метрики самого `otelgrpc`
  отключены, как и у сервера.
- Трассировка: `otelgrpc.NewClientHandler`, W3C `traceparent` уходит в метаданных.

**Почему HTTP-реализацию удалили.** Две реализации одного гейтвея, выбираемые по
env, удваивают код, тесты и конфиг (отдельный URL) ради транспорта, который в
сервисе больше не нужен. Интерфейс потребителя узкий, так что при необходимости
вернуть HTTP можно из истории git, не трогая воркер.

### Очередь, дедупликация и отмена

- **Переполнение очереди.** Запись в `queue` выполняется неблокирующим `select` с
  веткой `default`. Если буфер заполнен, задача отбрасывается: сканер и HTTP
  API не блокируются. При дропе увеличиваются счётчики
  `tripgo.stale_checks{result="dropped"}` и
  `tripgo.position_requests{result="dropped"}`, в лог пишется `Warn` с
  `trip_id` и `driver_id`.
- **Дедупликация и отмена через `inFlight` с токеном поколения.** Перед
  отправкой в очередь сканер под мьютексом проверяет `inFlight[tripID]`. Если
  поездка уже в очереди или обрабатывается воркером, дубль не ставится
  (`tripgo.stale_checks{result="duplicate"}`). При постановке задаче выдаётся
  монотонный `token`. После успешного `POST /api/v1/trips/{tripId}/positions`
  usecase вызывает `Cancel(tripID)`, удаляющий запись из `inFlight`: воркер,
  доставая задачу из очереди, сверяет `inFlight[tripID] == job.token` и
  пропускает отменённую задачу. По завершении обработки воркер удаляет из
  `inFlight` только свой `token`, чтобы не затереть задачу нового поколения.

### Graceful shutdown и утечки горутин

По сигналу `SIGINT` / `SIGTERM` остановка идёт в следующем порядке (общий
бюджет `SHUTDOWN_TIMEOUT`):

1. `http.Server.Shutdown(ctx)` и gRPC `Shutdown(ctx)` (health `NOT_SERVING`,
   `GracefulStop`, по истечении бюджета `Stop`) идут параллельно: перестаём
   принимать новые запросы и ждём текущие (включая `POST .../positions`,
   которые могут вызывать `Cancel`).
2. Остановка сканера (`scannerCancel` + ожидание `scannerWg`) и закрытие
   `queue`.
3. Доработка оставшихся задач в очереди воркерами (`workersWg`). При истечении
   `ctx` отменяется `workersCancel`, обрывая активные запросы к Push Service.
4. `producer.Close()` — закрытие клиента брокера. Публикации синхронные и
   запросы уже остановлены, поэтому в буфере ничего нет; закрываем до
   телеметрии, чтобы спаны и метрики последних публикаций попали в экспорт.
5. `telemetry.Shutdown(ctx)` — дозапись накопленных трейсов и последний сбор
   метрик (`tripgo.trips.active` ходит в БД).
6. `pushClient.Close()` — закрытие gRPC-соединения с Push Service.
7. `pool.Close()` — закрытие пула PostgreSQL.

Отсутствие утечек горутин во всех режимах работы и остановки проверяет
`goleak.VerifyTestMain` в `internal/worker/positions/main_test.go`.

## Публикация событий (Kafka)

При завершении поездки сервис публикует `TripCompletedEvent` в Redpanda.
Формат задаёт `contracts/events/README.md`: тело JSON (не protobuf), поэтому
сообщение читается глазами в Redpanda Console.

| Параметр | Значение |
|---|---|
| Топик | `TRIP_EVENTS_TOPIC`, `trip.events.v1` |
| Ключ | `trip_id` |
| Заголовки | `event_type=trip.completed`, `event_id` (новый UUID на событие), `content-type: application/json`, `traceparent` (W3C TraceContext) |
| Тело | `event_id`, `event_type`, `trip_id`, `user_id`, `driver_id`, `price`, `started_at`, `finished_at`, `occurred_at`; время RFC 3339 в UTC |

Раскладка по слоям:

- `internal/infra/kafka`: `Producer` поверх `kgo.Client` (franz-go). Метод
  `Publish(ctx, topic, key, headers, value)` синхронный с таймаутом 3 с,
  `acks=all` и идемпотентный producer (по умолчанию в franz-go). Таймаут
  соблюдается, даже если запись ушла, а ответ потерялся: `Publish` ждёт исхода
  не дольше контекста, а `AllowIdempotentProduceCancellation` разрешает
  клиенту отменить такую запись. Здесь же спан `publish` (kind `PRODUCER`, `messaging.system`,
  `messaging.destination.name`), гистограмма `messaging.publish.duration` и
  запись `traceparent` в заголовки. Про формат сообщений пакет не знает.
- `internal/events/tripevents`: превращает доменную `trip.Trip` в ключ,
  заголовки и JSON, считает `tripgo.events.published`.
- Usecase `finish` знает только интерфейс `eventPublisher` с методом
  `PublishTripCompleted(ctx, trip.Trip)`. Публикация идёт после коммита,
  вне `tx.Do`: брокер нельзя откатить вместе с базой.

Брокер подключается лениво, при старте `Ping` не делаем: недоступный Redpanda
не мешает запуску, как и недоступный коллектор. Событие в этом случае теряется
и видно в логе и метрике.

**Гарантия доставки: at-most-once, best effort.** Ошибка публикации пишется в
лог уровнем `Error`, считается в `tripgo.events.published{result="error"}`, но
поездку не откатывает: клиент получает `200`, завершение уже закоммичено. Но
событие может потеряться:

1. процесс упал между `COMMIT` и `Publish`: поездка завершена, события нет;
2. брокер недоступен или не ответил за 3 с: `Publish` вернул ошибку, повтора
   нет;
3. запрос на публикацию отправлен, но подтверждение не дошло за 3 с: `Publish`
   вернул ошибку, а исход неизвестен, запись могла попасть в топик.

Повторов на уровне сервиса нет, поэтому дублей события мы не создаём, но
повторную доставку потребитель всё равно должен отсекать по `event_id`.
Потерю закрывает transactional outbox в лабораторной работе 5: событие
пишется в ту же транзакцию, что и смена статуса, а отдельный воркер публикует
его после коммита.

Отмена контекста запроса публикацию не обрывает (`context.WithoutCancel`):
клиент мог отключиться, а поездка уже завершена. Предел один, таймаут 3 с.
Если брокер лежит, `finish` из-за этого отвечает на 3 с дольше.

Как посмотреть: `rpk topic consume trip.events.v1 --num 1 --brokers "$BROKER_BROKERS"`
или Redpanda Console (URL в `tripgoctl connect`) → Topics → `trip.events.v1` →
Messages: там виден ключ, заголовки и JSON. Трейс с спаном `publish` лежит в
Jaeger в одном трейсе с `POST /api/v1/trips/{tripId}/finish`.

## Идемпотентное создание поездки по команде (inbox)

Команда `trip.commands.v1` может прийти повторно (at-least-once), поэтому
создание по команде идемпотентно. Миграция
`00005_create_processed_commands.sql` добавляет таблицу `processed_commands`:

| Колонка | Тип | Назначение |
|---|---|---|
| `command_id` | `UUID PRIMARY KEY` | идентификатор команды, по нему отличают повтор |
| `trip_id` | `UUID NOT NULL REFERENCES trips(id) ON DELETE CASCADE` | поездка, созданная по команде |
| `processed_at` | `TIMESTAMPTZ NOT NULL DEFAULT now()` | время обработки, есть индекс `processed_commands_processed_at_idx` |

`Usecase.CreateFromCommand` в одной транзакции делает:

1. `IsCommandProcessed`: команда уже есть → `ErrDuplicateCommand`, поездка не
   создаётся;
2. `trip.New` → `Save` → `AddStatusHistory` (то же тело, что у `Create`);
3. `MarkCommandProcessed`: `INSERT ... ON CONFLICT (command_id) DO NOTHING`,
   вставка не прошла → `ErrDuplicateCommand` и откат.

**Гонка двух доставок.** Одновременные транзакции с одной командой могут обе
увидеть пустой inbox. Первая создаёт поездку, вторая ждёт на индексе активной
поездки и получает `ErrDriverBusy`, до шага 3 она не доходит. Поэтому при
`ErrDriverBusy` inbox проверяется ещё раз, уже после отката (после ошибки
`INSERT` транзакция непригодна для запросов): команда там есть →
`ErrDuplicateCommand`, нет → водитель действительно занят другой поездкой.
Гонку на настоящем PostgreSQL проверяет
`TestCreateFromCommand_ConcurrentSameCommand_IsDuplicate` в `internal/e2e`.

Порядок «сначала проверка» важен. Если сначала создать поездку, повтор
команды упрётся в `trips_one_active_per_driver_idx`, `Save` вернёт
`ErrDriverBusy` раньше, чем мы поймём, что это дубль, и сообщение уедет в DLQ.
`ON CONFLICT DO NOTHING` не даёт `23505`, поэтому конфликт по `command_id`
никогда не превращается в `ErrDriverBusy`. Метрика `TripCreated` растёт только
после коммита. `ErrDuplicateCommand` видит только consumer, HTTP и gRPC его
не получают. HTTP- и gRPC-поведение `Create` не менялось.

## Consumer команд и DLQ

Сервис читает `trip.commands.v1` (`TRIP_COMMANDS_TOPIC`) в группе `trip-service`
(`CONSUMER_GROUP`) и создаёт поездки идемпотентно (см. раздел про inbox выше).
Формат команды задаёт `contracts/events/README.md`.

Раскладка по слоям:

- `internal/consumer/tripcommands`: обработчик одного сообщения. Разбирает
  JSON (неизвестные поля игнорируются), проверяет обязательные поля и UUID,
  вызывает `CreateFromCommand` и возвращает `Result` (`ok`,
  `duplicate` или `dlq` с причиной). Про брокер не знает.
- `internal/infra/kafka/consumer.go` и `partition_worker.go`: цикл чтения на
  `kgo.Client` с `ConsumerGroup`, `DisableAutoCommit()` и
  `BlockRebalanceOnPoll()` и воркеры партиций. Спан `consume` (kind
  `CONSUMER`) продолжает трейс из заголовка `traceparent`, то есть `publish` →
  `consume` → запросы в бд лежат в одном трейсе.
- `internal/container`: собирает обработчик и consumer, запускает его в
  `Start`, останавливает первым в `Close`.

**Цикл.** Чтение и обработка разделены, у каждой партиции свой воркер:

```
                      ┌─ очередь P0 → воркер P0 → коммит P0
PollFetches → раздача ┼─ очередь P1 → воркер P1 → коммит P1
     ↑            │   └─ очередь P2 → воркер P2 → коммит P2
     └────────────┘ обработку не ждёт
```

- **Порядок.** Внутри партиции записи идут строго по одной. Ключ `driver_id`
  держит команды одного водителя в одной партиции, а значит и в одном порядке.
- **Коммит.** Воркер синхронно коммитит последнюю обработанную запись своей
  партиции (`CommitRecords`) после каждой пачки и перед отправкой в DLQ. Оффсет
  никогда не уходит за необработанную запись.
- **Независимость.** Если партиция застряла (DLQ недоступен), остальные
  получают новые команды и коммитят их. Когда у неё накопилось 4 пачки, чтение
  только этой партиции ставится на паузу (`PauseFetchPartitions`) и
  возобновляется, как только воркер возьмёт следующую пачку.
- **Предел параллелизма.** Одновременно обрабатывается не больше 8 команд на все
  партиции. Ожидание DLQ места в этом пределе не занимает.
- **Ребалансировка.** `BlockRebalanceOnPoll` держит её только на время раздачи
  пачки. При отзыве партиции воркер дорабатывает текущую команду, коммитит её и
  отбрасывает очередь. Партиция уходит другому consumer'у после этого, и он
  начинает с первой незакоммиченной записи.
- **Остановка.** То же самое для всех воркеров сразу. Если они не уложились в
  срок, клиент закрывается принудительно, а необработанное придёт снова.

**Гарантия.** At-least-once: между обработкой и коммитом может случиться
ребалансировка или рестарт, запись придёт второй раз. Вместе с таблицей
`processed_commands` (идемпотентность в одной транзакции с созданием поездки)
получается effectively-once: поездка создаётся один раз.

**Что делаем с исходом.** Ретраев в этой работе нет (п. 5.4 и 5.7 задания):
любая необработанная команда уезжает в DLQ, оффсет коммитится.

| Исход | Когда | Что делаем | `tripgo.commands.consumed` |
|---|---|---|---|
| `ok` | поездка создана | коммит | `result=ok` |
| `duplicate` | `command_id` уже есть в `processed_commands`, в том числе если параллельная доставка успела первой | коммит, лог `Info` | `result=duplicate` |
| `dlq`, `invalid_json` | тело не JSON, лишние данные после объекта, неверный тип поля | DLQ, коммит, лог `Error` | `result=dlq` |
| `dlq`, `invalid_payload` | нет `command_id`, `user_id`, `driver_id`, `start_point`, `end_point`, `price`, `issued_at` или координаты, битый UUID, `issued_at` не RFC 3339 | DLQ, коммит | `result=dlq` |
| `dlq`, `validation_error` | домен отверг данные (диапазон координат, цена и т. д.), та же валидация, что у `POST /api/v1/trips` | DLQ, коммит | `result=dlq` |
| `dlq`, `driver_busy` | новый `command_id`, но у водителя уже есть активная поездка | DLQ, коммит | `result=dlq` |
| `dlq`, `processing_error` | любая другая ошибка usecase (бд недоступна, таймаут, обрыв транзакции) и паника обработчика | DLQ, коммит | `result=dlq` |

**Почему DLQ, а не бесконечный ретрай.** Сообщение, которое не получается
обработать, нельзя оставлять в партиции и пробовать снова и снова: оффсет не
двинется, и вся партиция встанет, а вместе с ней все команды за ним (ядовитое
сообщение, poison message). DLQ убирает такую запись с дороги, партиция
продолжает работать, а сообщение сохраняется для разбора.

Цена упрощения: команда, которая не прошла из-за моргнувшей бд, тоже уедет в
DLQ, хотя со второй попытки прошла бы. Что делать с DLQ дальше: смотреть
сообщения по `dlq.reason` и `dlq.error`, исправлять причину (данные или код) и
класть команду обратно в `trip.commands.v1` (с тем же `command_id` повтор
безопасен, его отсекает inbox). В проде перед DLQ делают ретраи с backoff,
отдельный retry-топик для временных сбоев и автоматический реплей; это
задел на лабораторную работу 5.

**DLQ.** Топик `trip.commands.v1.dlq` (`TRIP_COMMANDS_DLQ_TOPIC`). Сообщение
уезжает как есть (ключ, тело и исходные заголовки), плюс заголовки:

| Заголовок | Значение |
|---|---|
| `dlq.reason` | `invalid_json`, `invalid_payload`, `validation_error` или `driver_busy` |
| `dlq.error` | текст ошибки (до 1 КБ) |
| `dlq.original_topic` | исходный топик |
| `dlq.original_partition` | партиция |
| `dlq.original_offset` | оффсет |
| `dlq.occurred_at` | время отправки в DLQ, RFC 3339 UTC |

Отправка синхронная (`Producer.Publish`, `acks=all`), логируется уровнем
`Error`, коммит только после подтверждения брокера. **Если DLQ недоступен**,
запись не коммитится: партиция стоит, отправка повторяется с той же
экспоненциальной паузой (0,5 с, потолок 10 с), пока брокер не ответит (обработчик второй раз не
вызывается), это не повтор обработки сообщения, а ожидание брокера. Сообщение,
которое нигде не сохранено, пропускать нельзя. Если DLQ принял запись, а
подтверждение потерялось, повтор положит её второй раз: дубль в DLQ лучше
потери, а различить их можно по `dlq.original_partition` и `dlq.original_offset`.

**Остановка.** Контекст опроса отменяется, цикл дорабатывает текущую запись
(ожидание доступности DLQ прерывается), коммитит то, что обработано, и только потом
`Close()` клиента: он покидает группу. Порядок в `Container.Close`: consumer →
сканер и воркеры → producer → телеметрия → gRPC-клиент Push → пул бд. Consumer
первым, потому что ему нужны пул бд (usecase) и producer (DLQ), а HTTP и gRPC
к этому моменту уже остановлены. Если `SHUTDOWN_TIMEOUT` истёк раньше, клиент
закрывается принудительно, необработанные записи придут снова.

**Метрики.** `tripgo.commands.consumed{result}` считает исход после того, как
он доведён до конца (для `dlq` после подтверждения DLQ).
`tripgo.consumer.lag` снимается при сборе метрик через `kadm.Client.Lag`:
сумма отставания группы по топику команд, таймаут запроса 3 с.

**Как отправить команду.** Redpanda Console (URL в `tripgoctl connect`) →
Topics → `trip.commands.v1` → Actions → Publish message: ключ `driver_id`,
значение JSON из `contracts/events/README.md` с новым `command_id`. Три
сценария: валидная команда создаёт поездку; та же команда ещё раз ничего не
создаёт (`result=duplicate`); битое сообщение (например `{broken`) появляется в
`trip.commands.v1.dlq` с заголовками `dlq.*` и не блокирует партицию.

## Observability

Сервис отдаёт метрики и трейсы по OTLP в коллектор из окружения `tripgoctl`,
дальше они идут в Prometheus (смотреть в Grafana) и Jaeger. В коде нет ни
Prometheus, ни Jaeger, только OpenTelemetry. Ссылки на интерфейсы печатает
`tripgoctl connect`.

**Логи.** `log/slog`, JSON в stdout, уровень из `LOG_LEVEL`. В каждой записи
`time`, `level`, `msg`, `service`; если запись сделана внутри запроса, то и
`trace_id`, `span_id`. Логгер передаётся зависимостью.

- На каждый HTTP-запрос одна запись `request handled` после ответа: `method`,
  `route` (шаблон, без `tripId`), `status`, `duration_ms`. Тела запроса и
  ответа не пишем. `Info` для 2xx и 4xx, `Error` для 5xx.
- Бизнес-события пишет usecase: `trip created`, `trip completed` с `trip_id`.
- Внутренняя ошибка (500) логируется один раз, в `domainerror.Write`; клиенту
  уходит только `internal_error`.
- Паника: `panic recovered` со стектрейсом, клиенту `500 internal_error`.
- Старт и остановка: `service started`, `service stopped`.

**Трейсы.**

- Корневой спан на запрос создаёт `otelhttp`, имя `{method} {http.route}`,
  например `POST /api/v1/trips/{tripId}/finish`. Контекст трейса принимается из
  заголовков W3C TraceContext.
- Каждый запрос в БД — дочерний спан (`otelpgx` на уровне пула) с
  `db.operation.name` и `db.collection.name`. Репозиторий про телеметрию не
  знает.
- Фоновый опрос: спан сканера `positions.scan` и корневой спан воркера
  `positions.request` связаны через `SpanLink` (`positions.scan` →
  `positions.request`), чтобы трейс сканирования не держался открытым на время
  выполнения очереди. Внутри `positions.request` stats-хендлер `otelgrpc` создаёт
  клиентский спан вызова `tripgo.push.v1.PushService/SendPush` и прокидывает
  `traceparent` в метаданных gRPC.
- Ошибка помечает спан `codes.Error` и пишет `error.type`: для ответа 5xx код
  статуса, для ошибки БД код SQLSTATE (например, `23505` у занятого водителя).
- Сэмплирование задаёт `OTEL_TRACES_SAMPLER`.

**Метрики.**

| Метрика | Тип | Лейблы |
|---|---|---|
| `http.server.request.duration` | histogram, с | `http.request.method`, `http.route`, `http.response.status_code` |
| `http.server.active_requests` | up-down counter | `http.request.method`, `http.route` |
| `rpc.server.duration` | histogram, с | `rpc.system`, `rpc.service`, `rpc.method`, `rpc.grpc.status_code` |
| `rpc.client.duration` | histogram, с | `rpc.system`, `rpc.service`, `rpc.method`, `rpc.grpc.status_code` |
| `db.client.operation.duration` | histogram, с | `db.operation.name`, `db.collection.name`, `error.type` |
| `tripgo.trips.created` | counter | — |
| `tripgo.trips.completed` | counter | — |
| `tripgo.trips.active` | gauge | — |
| `tripgo.positions.saved` | counter | — |
| `messaging.publish.duration` | histogram, с | `messaging.destination.name` |
| `tripgo.events.published` | counter | `event_type`, `result` (`ok`, `error`); `error` значит, что событие потеряно |
| `tripgo.commands.consumed` | counter | `result` (`ok`, `duplicate`, `dlq`) |
| `tripgo.consumer.lag` | gauge | — |
| `tripgo.stale_checks` | counter | `result` (`queued`, `duplicate`, `dropped`) |
| `tripgo.position_requests.queue.size` | gauge | — |
| `tripgo.position_requests.workers.active` | gauge | — |
| `tripgo.position_requests` | counter | `result` (`success`, `error`, `dropped`) |
| `tripgo.position_requests.duration` | histogram, с | `result` (`success`, `error`) |

В `http.route` только шаблон маршрута: если класть туда путь с `tripId`, на
каждую поездку заведётся своя временная серия, метрика перестанет
агрегироваться и раздует хранилище. Запрос на несуществующий путь получает
метрику без `http.route`. В Prometheus имена с точками превращаются в
`http_server_request_duration_seconds`, `tripgo_trips_created_total` и т.д.

**Без коллектора** сервис работает: экспорт идёт фоном, при старте к коллектору
не подключаемся. Ошибки отправки пишутся в лог как `Warn`, при остановке
неотправленный остаток теряется (тоже `Warn`), код выхода 0.

Как проверить:

1. `make run`, создать поездку (раздел «Как проверить» ниже).
2. Jaeger: сервис `trip-service`, трейс `POST /api/v1/trips` со спанами
   `BEGIN`, `INSERT` в `trips`, `INSERT` в `trip_status_history`, `COMMIT`.
3. Взять `trace_id` из записи `request handled` и найти трейс в Jaeger.
4. Grafana → Explore → Prometheus: `http_server_request_duration_seconds_count`,
   `tripgo_trips_created_total`.

## Docker

`deploy/Dockerfile`: многостадийная сборка. Первая стадия (`golang:1.27.1-alpine`)
собирает статический бинарь, вторая (`gcr.io/distroless/static-debian12:nonroot`)
содержит только его. В итоговом образе нет исходников, Go, кэша сборки и shell,
процесс запускается от пользователя `nonroot` (uid 65532). `.dockerignore` не
пускает в контекст сборки `.git`, `.env*`, `.tripgo`, тесты, документацию и
локальные файлы.

Размер итогового образа: **35.6 МБ** (в работе 1 был 20.8 МБ, добавился
OpenTelemetry SDK с экспортёрами).

Сборка из корня репозитория, `VERSION` попадает в атрибут `service.version`:

```bash
docker build -f deploy/Dockerfile --build-arg VERSION=lab2 -t trip-service:lab2 .
```

Запуск рядом с окружением `tripgoctl`. Контейнер подключается к Docker-сети
`kind`, где живёт узел кластера, а PostgreSQL и коллектор доступны на его
NodePort. Из `.env` берём все переменные, а адреса подменяем: `localhost`
внутри контейнера означает сам контейнер. NodePort у каждой лабы свой, для
лабы 2: PostgreSQL `30203`, OTLP HTTP `30206`.

```bash
NODE_IP=$(docker inspect tripgo-local-control-plane \
  --format '{{ .NetworkSettings.Networks.kind.IPAddress }}')

docker run --rm --name trip-service --network kind -p 8080:8080 \
  --env-file .env \
  -e DATABASE_URL="postgres://tripgo:tripgo@${NODE_IP}:30203/tripgo?sslmode=disable" \
  -e OTEL_EXPORTER_OTLP_ENDPOINT="http://${NODE_IP}:30206" \
  trip-service:lab2

curl -sS -i localhost:8080/ready
```

Миграции контейнер не накатывает, их выполняет `make migrate`.

## Переменные окружения

Список и значения по умолчанию для локального запуска: `.env.example`.
Реальный `.env` создаёт `tripgoctl environment start`, в git он не попадает.

| Переменная | Что задаёт |
|---|---|
| `HTTP_ADDR` | адрес HTTP-сервера, например `:8080` |
| `GRPC_ADDR` | адрес gRPC-сервера, например `:9091` |
| `LOG_LEVEL` | уровень логов: `debug`, `info`, `warn`, `error` |
| `SHUTDOWN_TIMEOUT` | общий бюджет на остановку: текущие запросы, отправка телеметрии |
| `DATABASE_URL` | строка подключения к PostgreSQL |
| `DATABASE_MAX_CONNS`, `DATABASE_MIN_CONNS` | размер пула |
| `DATABASE_MAX_CONN_LIFETIME` | время жизни соединения |
| `DATABASE_CONNECT_TIMEOUT` | таймаут подключения и `Ping` на старте |
| `DATABASE_QUERY_TIMEOUT` | таймаут каждого запроса в БД, включая проверку в `/ready` и подсчёт `tripgo.trips.active` |
| `OTEL_SERVICE_NAME` | `service.name` в телеметрии и поле `service` в логах |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | адрес коллектора |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` или `grpc` |
| `OTEL_RESOURCE_ATTRIBUTES` | `service.namespace`, `deployment.environment` |
| `OTEL_TRACES_SAMPLER` | сэмплер трейсов, например `parentbased_always_on` |
| `POSITION_CHECK_INTERVAL`, `POSITION_STALE_AFTER` | период сканера и порог устаревания координат |
| `POSITION_WORKERS`, `POSITION_QUEUE_SIZE` | число воркеров и размер очереди опроса |
| `PUSH_REQUEST_TIMEOUT` | таймаут одного вызова Push Service (см. «Опрос устаревших поездок») |
| `PUSH_ADMIN_URL` | админ-URL мок-сервера Push Service в `.env` (сервис не читает) |
| `PUSH_GRPC_ADDR` | адрес gRPC Push Service, `host:port` |
| `BROKER_BROKERS` | адреса брокеров через запятую, например `localhost:24092`; пробелы вокруг адресов обрезаются, пустой элемент списка ошибка |
| `TRIP_EVENTS_TOPIC` | топик событий поездок, `trip.events.v1` |
| `TRIP_COMMANDS_TOPIC` | топик команд, `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | топик необработанных команд (DLQ), `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | группа потребителей команд, `trip-service` |

`OTEL_*` — стандартные переменные OpenTelemetry: адрес, атрибуты и сэмплер
SDK читает из окружения сам, сервис только проверяет, что они заданы.

Все переменные обязательные. Если какой-то нет, её нельзя разобрать или
значение не имеет смысла (таймаут не больше 0, `DATABASE_MAX_CONNS` меньше 1,
`DATABASE_MIN_CONNS` больше максимума, неизвестный протокол OTLP), сервис не
стартует и печатает, что именно не так. Если при старте не отвечает БД
(`Ping`), сервис тоже не стартует. Недоступный коллектор старту не мешает.

## Как проверить

```bash
# создание, ожидаем 201 и заголовок Location
curl -sS -i -X POST localhost:8080/api/v1/trips \
  -H 'content-type: application/json' \
  -d '{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
       "driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
       "start_point":{"latitude":59.9398,"longitude":30.3146},
       "end_point":{"latitude":59.9290,"longitude":30.3626},
       "price":1450}'

# тот же запрос ещё раз: 409 driver_busy

curl -sS localhost:8080/api/v1/trips/$TRIP_ID | jq
curl -sS -i -X POST localhost:8080/api/v1/trips/$TRIP_ID/positions \
  -H 'content-type: application/json' \
  -d '{"coordinates":{"latitude":59.9350,"longitude":30.3300},
       "recorded_at":"2026-11-29T18:00:00Z"}'                 # 201
curl -sS localhost:8080/api/v1/trips/$TRIP_ID/positions | jq  # 200
curl -sS -i -X POST localhost:8080/api/v1/trips/$TRIP_ID/finish   # 200
curl -sS -i -X POST localhost:8080/api/v1/trips/$TRIP_ID/finish   # 409 trip_completed
curl -sS -i localhost:8080/health
curl -sS -i localhost:8080/ready
```

Гонка на одного водителя: ровно один `201`, остальные `409`
(в `trip.json` лежит тело запроса из примера выше).

```bash
seq 20 | xargs -P20 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST localhost:8080/api/v1/trips -H 'content-type: application/json' \
  -d @trip.json | sort | uniq -c
```

Коды ошибок:

| HTTP | `code` | Когда |
|---|---|---|
| 400 | `invalid_request` | тело не прошло валидацию или `tripId` не UUID |
| 404 | `trip_not_found` | поездки нет |
| 409 | `trip_completed` | поездка уже завершена |
| 409 | `driver_busy` | у водителя уже есть активная поездка |
| 500 | `internal_error` | остальное, подробности только в логе |

## Решения

**Ошибки.** Доменные ошибки (`ErrTripNotFound`, `ErrTripCompleted`,
`ErrDriverBusy`) и тип `*ValidationError` с полем и причиной объявлены в
`internal/domain/trip/errors.go`. Про HTTP домен не знает. Usecase оборачивает
ошибки с контекстом (`fmt.Errorf("finish trip: %w", err)`), хендлер не
разбирает их, а отдаёт в `domainerror`. Там единственный `switch` по
`errors.Is` / `errors.As`; всё неизвестное становится `500 internal_error` с
общим текстом, а сама ошибка уходит в лог. Ошибки разбора на уровне
транспорта (не JSON, `tripId` не UUID) — тип `domainerror.BadRequestError`,
тоже `400 invalid_request`.

**Валидация.** Разбор JSON остаётся в транспорте: обязательные поля
(отсутствующее поле и `null` отклоняются, настоящие `0` в `price` и
координатах допустимы) и запрет неизвестных полей (клиент не может передать
свой `id`). Правила значений (непустые UUID, диапазоны координат,
`price >= 0`) проверяет домен в `trip.New`, они не зависят от транспорта и
будут работать и для gRPC. Время в ответах всегда в UTC.

**Уровень изоляции.** `Read Committed`, стандартный для PostgreSQL. Серьёзнее
изоляция здесь не нужна: от гонки при создании защищает уникальный индекс в
БД, а от двойного `finish` блокировка строки. Оба механизма работают на
`Read Committed`. `Serializable` добавил бы только ретраи при конфликтах
сериализации. Уровень задаётся один раз, в `Do`.

**Менеджер транзакций** (`internal/infra/postgres/transaction`). `Do(ctx, fn)`
открывает транзакцию, кладёт её в контекст под приватным ключом и вызывает
`fn` с этим контекстом. Если `fn` вернула `nil`, делается `COMMIT`. Если
вернула ошибку или запаниковала, делается `ROLLBACK`, ошибка или паника уходят
наружу. Репозиторий транзакцию аргументом не получает: перед каждым запросом
он спрашивает исполнителя у менеджера (`Executor(ctx)`). Есть транзакция в
контексте — работает через неё, нет — через пул. Вложенный `Do` видит
транзакцию в контексте и просто вызывает `fn` в ней. Usecase знает только
интерфейс с методом `Do`, про `pgx` он не знает.

**Атомарное создание.** Usecase `create` делает `INSERT` в `trips` и `INSERT`
в `trip_status_history` в одном `Do`. Если вторая вставка падает,
откатывается и первая; это проверяет интеграционный тест
`TestCreateRollsBackBothInsertsOnHistoryFailure`. `finish` тоже пишет в
журнал в одной транзакции со сменой статуса.

**Запрет двух активных поездок.** Частичный уникальный индекс
`trips_one_active_per_driver_idx ON trips (driver_id) WHERE status = 'active'`
(миграция `00001_create_trips.sql`). Проверка `SELECT` перед `INSERT` не
подходит: между ней и вставкой пролезет параллельный запрос. Индекс
проверяется атомарно, поэтому из параллельных `INSERT` на одного водителя
проходит один, а остальные получают ошибку PostgreSQL `23505`. Репозиторий
превращает её в `ErrDriverBusy`, транспорт отдаёт `409 driver_busy`.

**Завершение поездки и гонка.** Правило «завершить можно только активную
поездку» описано в домене, `Trip.Finish`. Usecase в одной транзакции:

1. `SELECT ... FOR UPDATE`: читает поездку и блокирует строку до конца
   транзакции (нет строки — `ErrTripNotFound`, `404`);
2. `trip.Finish(now)`: домен решает, можно ли (нет — `ErrTripCompleted`,
   `409`);
3. `UPDATE ... WHERE id = $1 AND status = 'active'` и запись в журнал.

Параллельный `finish` ждёт на блокировке, а после коммита первого читает уже
завершённую поездку и получает `409`. Условие `status = 'active'` в `UPDATE`
оставлено страховкой: если кто-то вызовет сохранение без блокировки, второй
запрос всё равно получит 0 строк и `ErrTripCompleted`. В работе 1 правило
жило только в SQL, теперь его видно в доменной модели и его можно проверить
тестом без бд.

**Бизнес-метрики через интерфейс.** Счётчики созданных и завершённых поездок
увеличивает usecase, но через свой интерфейс `metrics` с одним методом:
usecase не зависит от OpenTelemetry, а в тестах мок проверяет, что счётчик
растёт только при успехе. Gauge `tripgo.trips.active` снимается в момент
сбора метрик запросом `count(*)` с таймаутом `DATABASE_QUERY_TIMEOUT`.

**Инструментирование БД.** Спаны создаёт `otelpgx`, он подключён трейсером к
пулу, поэтому покрыт каждый запрос, включая `BEGIN` и `COMMIT`. `otelpgx` не
ставит `db.collection.name` и `error.type`, а его метрика длительности без
этих лейблов. Поэтому поверх него обёртка в `internal/infra/postgres/tracer.go`:
добавляет эти атрибуты в спан и сама пишет `db.client.operation.duration`.
Таблицу и операцию берём из SQL: запросы строит `squirrel`, у них простая
форма. Значения параметров в атрибуты не попадают, в SQL только плейсхолдеры.

**Порядок middleware.** `Recover → Tracing → Logging → Metrics`, все
подключены через `chi.Router.Use`, то есть работают внутри роутера: после
обработки запроса им известен шаблон маршрута. `Recover` снаружи всех, чтобы
поймать панику и в самих middleware; внутренние middleware при панике успевают
записать спан, лог и метрику со статусом 500 и пробрасывают её дальше.

**Глобальное состояние.** Провайдеры трейсов и метрик не регистрируются
глобально, `container` передаёт их явно в middleware и пул. Исключение одно:
обработчик ошибок экспорта OpenTelemetry (`otel.SetErrorHandler`) бывает
только глобальным; без него недоступность коллектора печаталась бы в stderr
не в JSON.

**Остановка.** По сигналу: `http.Server.Shutdown` (перестаём принимать
запросы, ждём текущие), затем остановка сканера и доработка очереди воркерами,
затем отправка оставшейся телеметрии, затем закрытие gRPC-соединения с Push Service
и пула БД. Телеметрия раньше пула, потому что последний сбор метрик ходит в бд
за `tripgo.trips.active`. Общий бюджет `SHUTDOWN_TIMEOUT`.

**`/health` и `/ready`.** `/health` отвечает `200`, пока жив процесс, и не
ходит в БД: иначе оркестратор перезапускал бы здоровый сервис из-за проблем
базы. `/ready` делает `Ping` БД и отвечает `503`, если она недоступна:
оркестратор не шлёт трафик, но и не убивает процесс.

**Таймауты HTTP-сервера.** Заданы константами в `internal/http/server/server.go`:
`ReadHeaderTimeout` 5 с, `ReadTimeout` 10 с, `WriteTimeout` 10 с,
`IdleTimeout` 60 с. Отдельных переменных окружения для них в курсе нет.

**Особенность ответа.** Поля `finished_at` и `last_position_at` у активной
поездки в JSON не приходят (в примерах задания они `null`). Так генерирует
`oapi-codegen` для необязательных nullable-полей, контракт при этом не
нарушается.
