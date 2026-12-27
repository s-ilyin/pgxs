# pgxs

Легковесная библиотека шардирования PostgreSQL поверх [`pgx`](https://github.com/jackc/pgx).

`pgxs` даёт прозрачный доступ к кластеру PostgreSQL, разбитому на **шарды** и **бакеты** (схемы), с типобезопасным API на дженериках, пакетными операциями через `pgx.Batch`, параллельной обработкой шардов и автоматической подстановкой имени схемы в SQL.

---

## Возможности

- **Фиксированные бакеты.** Число бакетов задаётся заранее и не меняется при добавлении шардов. Каждый бакет — отдельная PostgreSQL-схема.
- **Согласованное распределение.** Ключ хешируется `xxhash`, результат маппится на бакет и шард.
- **Дженерики.** `Query[T, R]`, `Exec[T]`, `ForEachRow[R]` — типобезопасный API без рефлексии.
- **Пакетные операции.** Все вставки в рамках шарда идут одним `pgx.Batch`.
- **Параллелизм по шардам.** Шарды обрабатываются параллельно через `errgroup` с ограничением `WithConcurrency`.
- **Транзакции на уровне шарда.** Опция `WithBatchTx(true)` оборачивает каждый батч в `BEGIN…COMMIT` (включая `ForEachRow`).
- **Автоматическая подстановка схемы.** В SQL достаточно писать `{schema}`, остальное библиотека подставит сама.
- Массовые функции принимают интерфейс `BatchRunner`, а для репозиториев есть объект `Bucket` с `pgx`-подобным API.
- **Роли кластера.** У шарда можно указать DSN мастера, синхронной и асинхронной реплик, а затем получить role-bound представление `*Client` через `WithRole` (`master`, `sync`, `async`).
- **Без внутренних retry.** Повторные попытки — ответственность вызывающей стороны.
- **Классификация и структурированные ошибки.** `ErrorKind`, `ClassifyError`, `IsRetryable` и `SQLState` помогают безопасно решать, какие ошибки можно повторять, а `ShardError`/`MultiShardError` сохраняют ошибки по каждому шарду без парсинга текста.
- **Наблюдаемость.** Хук `Observer` для трассировки, метрик и логов операций pgxs, `WithPoolTracer` для SQL-трассировки pgx, `Ping` и `Stats` для здоровья и статистики пулов.
- **Жизненный цикл и graceful shutdown.** Состояния `open → draining → closed`, идемпотентный `Shutdown(ctx)` с ожиданием in-flight операций и таймаутом, `State()` и `InFlight()` для readiness probe и метрик.

---

## Как это работает

```
              ┌────────────────────────────────────────────┐
              │                  Client                     │
              │  ┌──────────┐  ┌──────────┐  ┌──────────┐   │
   key ───►  xxhash ──►│ bucket 0 │  │ bucket 1 │ … │ bucket N │   │
              │  └────┬─────┘  └────┬─────┘  └────┬─────┘   │
              │       │              │              │         │
              │       ▼              ▼              ▼         │
              │   mapping: bucketID ──► shardName           │
              │       │              │              │         │
              │       ▼              ▼              ▼         │
              │  ┌────────┐    ┌────────┐    ┌────────┐      │
              │  │shard_1 │    │shard_2 │ …  │shard_M │      │
              │  │  pool  │    │  pool  │    │  pool  │      │
              │  └────────┘    └────────┘    └────────┘      │
              └────────────────────────────────────────────┘
```

1. Пользователь передаёт ключ (реализует `Prehasher`).
2. `xxhash` вычисляет bucketID.
3. Маппинг превращает bucketID в имя шарда.
4. Все записи одного шарда идут в **один `pgx.Batch`**.
5. Батч выполняется параллельно на всех задействованных шардах.

**Бакеты — это схемы в PostgreSQL.** Например, при `SchemaPrefix = "bucket_"` и 4 бакетах получаются схемы `bucket_0`, `bucket_1`, `bucket_2`, `bucket_3`. В SQL-шаблоне пишется `{schema}`, и библиотека подставляет нужную схему в зависимости от bucketID ключа.

---

## Установка

```bash
go get github.com/s-ilyin/pgxs
```

Требуется Go 1.25+ и `pgx/v5`.

---

## Быстрый старт

### 1. Конфигурация

```go
cfg := pgxs.Config{
    Buckets:      4,
    SchemaPrefix: "bucket_", // обязателен
    Shards: []pgxs.Shard{
        {
            Name:      "shard_1",
            MasterDSN: "postgres://user:pass@host1:5432/db", // мастер
            SyncDSN:   "postgres://user:pass@host1:5433/db", // синхронная реплика (опционально)
            AsyncDSN:  "postgres://user:pass@host1:5434/db", // асинхронная реплика (опционально)
        },
        {Name: "shard_2", MasterDSN: "postgres://user:pass@host2:5432/db"},
    },
    Mapping: []pgxs.BucketMapping{
        {Bucket: 0, Shard: "shard_1"},
        {Bucket: 1, Shard: "shard_1"},
        {Bucket: 2, Shard: "shard_2"},
        {Bucket: 3, Shard: "shard_2"},
    },
}
```

### 2. Создание клиента

```go
client, err := pgxs.New(ctx, cfg,
    pgxs.WithConcurrency(4),
    pgxs.WithBatchTx(true),
)
if err != nil {
    log.Fatal(err)
}
// При завершении работы вызовите Shutdown(ctx): он перестанет принимать
// новые операции, дождётся in-flight и закроет пулы.
defer func() {
    shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    if err := client.Shutdown(shutdownCtx); err != nil {
        log.Printf("pgxs shutdown: %v", err)
    }
}()
```

Подробнее о graceful shutdown — в разделе [Жизненный цикл и graceful shutdown](#жизненный-цикл-и-graceful-shutdown).

### 3. Определение модели

Модель должна реализовать `Prehasher`:

```go
type UserID string

func (u UserID) Prehash() []byte { return []byte(u) }

type User struct {
    ID   UserID
    Name string
    Age  int
}
```

### 4. Массовая вставка

```go
users := []User{
    {ID: "user_1", Name: "Alice", Age: 30},
    {ID: "user_2", Name: "Bob", Age: 25},
    // …
}

results, err := pgxs.Query(ctx, client, users,
    func(u User) []byte { return u.ID.Prehash() },
    func(bucket pgxs.BucketID, u User) (string, []any) {
        return `INSERT INTO {schema}.users (id, name, age)
                VALUES ($1, $2, $3) RETURNING id`,
            []any{u.ID, u.Name, u.Age}
    },
    func(rows pgx.Rows) (string, error) {
        var id string
        err := rows.Scan(&id)
        return id, err
    },
)
```

### 5. Одиночные операции через API бакета

```go
bucket, err := client.ResolveKey(userID) // или client.ResolveID(bucketID)
if err != nil {
    return err
}

// Вставка
tag, err := bucket.Exec(ctx,
    `INSERT INTO {schema}.users (id, name) VALUES ($1, $2)`,
    userID, "Alice")

// Выборка
rows, err := bucket.Query(ctx,
    `SELECT id FROM {schema}.users WHERE id = $1`, userID)

// Одна строка
row := bucket.QueryRow(ctx,
    `SELECT name FROM {schema}.users WHERE id = $1`, userID)
```

Также доступны методы клиента:

```go
client.ExecBucket(ctx, bucketID, sql, args...)
client.QueryBucket(ctx, bucketID, sql, args...)
client.QueryRowBucket(ctx, bucketID, sql, args...)

client.ExecPrehasher(ctx, key, sql, args...)
client.QueryPrehasher(ctx, key, sql, args...)
client.QueryRowPrehasher(ctx, key, sql, args...)

```

### 6. Запрос ко всем бакетам

```go
ids, err := pgxs.ForEachRow(ctx, client,
    func(rows pgx.Rows) (string, error) {
        var id string
        err := rows.Scan(&id)
        return id, err
    },
    `SELECT id FROM {schema}.users WHERE age > $1`,
    18,
)
```

---

## Работа из репозиториев микросервиса

### Одиночные операции и транзакции: `Bucket`

`*pgxs.Bucket` привязан к бакету и уже подставляет схему. Репозиторий объявляет свой узкий интерфейс и не зависит от `*pgxs.Client`:

```go
package usersrepo

type DB interface {
    Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
    Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
    QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type UserRepo struct {
    db DB
}

func NewUserRepo(db DB) *UserRepo {
    return &UserRepo{db: db}
}
```

В сервисе (composition root):

```go
bucket, err := client.ResolveKey(userID) // выбирает бакет по ключу
if err != nil {
    return err
}
repo := usersrepo.NewUserRepo(bucket)
user, err := repo.Get(ctx, userID)
```

Транзакция:

```go
bucket, err := client.ResolveKey(userID)
if err != nil {
    return err
}
tx, err := bucket.Begin(ctx) // tx реализует pgx.Tx и подставляет {schema}
if err != nil {
    return err
}
defer tx.Rollback(ctx)

// tx также удовлетворяет интерфейсу DB из примера выше
repo := usersrepo.NewUserRepo(tx)
if _, err := repo.Create(ctx, user); err != nil {
    return err
}
return tx.Commit(ctx)
```

Или через callback-вариант — библиотека сама сделает `Commit` при успехе и `Rollback` при ошибке или панике:

```go
return bucket.BeginTxFunc(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
    repo := usersrepo.NewUserRepo(tx)
    _, err := repo.Create(ctx, user)
    return err
})
```

`*pgxs.Client` и `*pgxs.Bucket` реализуют `pgx`-совместимые методы, поэтому в тестах репозитория можно использовать обычные моки/фейки без поднятия `pgxs.Client`.

### Массовые операции: интерфейс `BatchRunner`

Массовые функции не требуют `*Client` — им нужен интерфейс `pgxs.BatchRunner`:

```go
type Sharder interface {
    Buckets() MaxBucketID
    ShardFor(bucket BucketID) (string, error)
    SchemaFor(bucket BucketID) string
    ReplaceSchema(sql, schema string) string
}

type BatchRunner interface {
    Sharder
    Concurrency() int
    RunBatch(
        ctx context.Context,
        shard string,
        build func(*pgx.Batch),
        consume func(br pgx.BatchResults, batchLen int) error,
    ) error
}
```

`*pgxs.Client` реализует `BatchRunner`. Сервис может принимать `pgxs.BatchRunner` напрямую или объявить собственный интерфейс с тем же набором методов:

```go
type UserBulkWriter interface {
    pgxs.BatchRunner
}

func (s *UserService) BulkCreate(ctx context.Context, users []User) error {
    _, err := pgxs.Exec(ctx, s.db, users,
        func(u User) []byte { return u.ID.Prehash() },
        func(bucket pgxs.BucketID, u User) (string, []any) {
            return `INSERT INTO {schema}.users (id, name, age) VALUES ($1, $2, $3)`,
                []any{u.ID, u.Name, u.Age}
        },
    )
    return err
}
```

В unit-тестах сервиса достаточно фейка, реализующего `BatchRunner` (или отдельный интерфейс `BulkWriter`), без реального `Client` и БД.

---

## Конфигурация

### `Config`

| Поле | Описание |
|---|---|
| `Buckets` | Число виртуальных бакетов (схем). Не меняется при добавлении шардов. |
| `SchemaPrefix` | Префикс имени схемы. Обязателен, не может быть пустым. |
| `Shards` | Список шардов: имя, `MasterDSN` мастера (обязателен), опциональные `SyncDSN` и `AsyncDSN` реплик. |
| `Mapping` | Соответствие `BucketID → shardName`. Должно покрывать все бакеты. |

`New` принимает `Config` по значению и глубоко копирует его (включая срезы `Shards` и `Mapping`), поэтому последующие изменения исходной структуры не влияют на клиент.

### Опции клиента

| Опция | Описание |
|---|---|
| `WithConcurrency(n)` | Максимум одновременных шардов. |
| `WithBatchTx(enabled)` | Оборачивать каждый батч в транзакцию. По умолчанию `true`. |
| `WithSchemaReplacer(fn)` | Кастомная функция подстановки `{schema}`. |
| `WithPoolOptions(opts...)` | Настройки пула `pgxpool`. |
| `WithObserver(observer)` | Хук наблюдаемости операций pgxs (трассировка, метрики, логи). |

### Опции пула

| Опция | Описание |
|---|---|
| `WithPoolMaxConns(n)` | Максимум соединений в пуле. |
| `WithPoolMinConns(n)` | Минимум соединений. |
| `WithPoolMaxConnIdleTime(d)` | Время жизни неактивного соединения. |
| `WithPoolHealthCheckPeriod(d)` | Интервал проверки здоровья. |
| `WithPoolMaxConnLifetime(d)` | Максимальное время жизни соединения. |
| `WithPoolTracer(tracer)` | Устанавливает `pgx.QueryTracer` (включая `BatchTracer`) на соединения пула. |

---

## API

### Массовые операции

```go
func Query[T any, R any](
    ctx context.Context,
    db BatchRunner,
    src []T,
    prehasher func(T) []byte,
    query func(BucketID, T) (sql string, args []any),
    scanRows func(pgx.Rows) (R, error),
) ([]R, error)

func Exec[T any](
    ctx context.Context,
    db BatchRunner,
    rows []T,
    prehasher func(T) []byte,
    query func(BucketID, T) (sql string, args []any),
) (*ExecResult, error)

func ForEachRow[R any](
    ctx context.Context,
    db BatchRunner,
    scanRows func(pgx.Rows) (R, error),
    sql string,
    args ...any,
) ([]R, error)
```

`Exec` возвращает и `*ExecResult` (детали по шардам: `BatchResults`, `RowsAffected`, `Total`), и `*MultiShardError` по всем упавшим шардам. Даже при ошибке результат содержит частичные данные успешных шардов и ошибки по неуспешным в `BatchResults`.

`Query` и `ForEachRow` при ошибке хотя бы одного шарда возвращают `nil` и `*MultiShardError`.

`MultiShardError` содержит по одному `*ShardError` на каждый упавший шард. `errors.Is`/`errors.As` работают по всем шардам, а `Shards()` возвращает map `имя шарда -> ошибка` для пошардового разбора и retry. В `ExecResult.BatchResults[shard].Err` хранится исходная ошибка шарда; `result.Err()` и `BatchResults.Err()` оборачивают её в `*ShardError` с именем шарда.

### Ручка бакета

```go
func (c *Client) ResolveID(id BucketID) (*Bucket, error)
func (c *Client) ResolveKey(key Prehasher) (*Bucket, error)

func (b *Bucket) ID() BucketID
func (b *Bucket) Schema() string
func (b *Bucket) Exec(ctx, sql, args...) (pgconn.CommandTag, error)
func (b *Bucket) Query(ctx, sql, args...) (pgx.Rows, error)
func (b *Bucket) QueryRow(ctx, sql, args...) pgx.Row
func (b *Bucket) SendBatch(ctx, batch *pgx.Batch) pgx.BatchResults
func (b *Bucket) Begin(ctx) (pgx.Tx, error)
func (b *Bucket) BeginTx(ctx, opts pgx.TxOptions) (pgx.Tx, error)
func (b *Bucket) BeginFunc(ctx, fn func(pgx.Tx) error) error
func (b *Bucket) BeginTxFunc(ctx, opts pgx.TxOptions, fn func(pgx.Tx) error) error
```

`Bucket.SendBatch` не изменяет переданный `*pgx.Batch`, поэтому батч можно переиспользовать для разных бакетов.

### Роли кластера

```go
type ClusterRole int

const (
    RoleMaster ClusterRole = iota // 0 — нулевое значение роли
    RoleSync
    RoleAsync
)

var (
    ErrRoleUnavailable = errors.New("pgxs: cluster role unavailable")
    ErrInvalidRole     = errors.New("pgxs: invalid cluster role")
)

func (r ClusterRole) String() string

func (c *Client) Role() ClusterRole
func (c *Client) WithRole(role ClusterRole) (*Client, error)
```

`ClusterRole` — закрытый enum на основе `iota`; `String()` возвращает `"master"`, `"sync"`, `"async"` (для неизвестного значения — `ClusterRole(N)`). Нулевое значение `ClusterRole` равно `RoleMaster`.

`WithRole` возвращает неизменяемое role-bound представление клиента с типом `*Client`. Представление разделяет с исходным клиентом конфигурацию, пулы, `Observer` и lifecycle, но все его операции выполняют на выбранной роли: `ResolveID`/`ResolveKey` (возвращают `*Bucket`, привязанный к роли), `ExecBucket`/`QueryBucket`/`QueryRowBucket`, `ExecPrehasher`/`QueryPrehasher`/`QueryRowPrehasher`, `SendBatchBucket`, `BeginBucket`/`BeginTxBucket`/`BeginPrehasher`/`BeginTxPrehasher`, callback-варианты `Begin*Func`, `RunBatch` (и массовые функции через `BatchRunner`), `Ping` и `Stats`. Исходный клиент продолжает работать на своей роли. `WithRole` можно вызывать повторно, в том числе на представлении.

```go
master, err := client.WithRole(pgxs.RoleMaster)
syncDB, err := client.WithRole(pgxs.RoleSync)
asyncDB, err := client.WithRole(pgxs.RoleAsync)
if err != nil { /* роль не настроена: errors.Is(err, pgxs.ErrRoleUnavailable) */ }

// Репозиторий получает уже role-bound зависимость и не знает о ролях.
bucket, err := syncDB.ResolveKey(userID)
repo := usersrepo.NewUserRepo(bucket)

// Массовые операции идут через пул выбранной роли.
results, err := pgxs.Query(ctx, asyncDB, users, ...)
```

Семантика:

- `MasterDSN` шарда — мастер; `SyncDSN`/`AsyncDSN` опциональны. Для каждой настроенной роли создаётся отдельный пул (`pgxpool`), все пулы закрываются общим `Shutdown(ctx)` базового клиента.
- `WithRole(role)` проверяет, что роль настроена хотя бы для одного шарда (мастер доступен всегда). Если роль не настроена ни для одного шарда — возвращается ошибка с `ErrRoleUnavailable`; для неизвестной роли — с `ErrInvalidRole`.
- **Автоматического fallback на мастер нет.** Если роль не настроена для конкретного шарда, `ResolveID`/`ResolveKey`/`RunBatch` возвращают ошибку с `ErrRoleUnavailable`. `Ping`/`PingRole` на представлении включают такие шарды в `*MultiShardError` с `*ShardError`, оборачивающей `ErrRoleUnavailable`.
- Корневой `*Client` работает с `RoleMaster`; представление из `WithRole` использует выбранную роль во всех методах, включая `Ping` и `Stats`. Для явной проверки/статистики конкретной роли независимо от представления доступны `PingRole(ctx, role)` и `StatsForRole(role)`.
- Все представления разделяют lifecycle базового клиента: после начала `Shutdown` на любом из них операции всех представлений возвращают `ErrClientClosed`.
- `WithRole` не выполняет retry и не переключает роли. Выбор роли — ответственность приложения на этапе сборки (composition root).

> **Согласованность.** `sync` — это обычный пул к адресу, который вы указали как синхронную реплику; библиотека не управляет `synchronous_commit`/`synchronous_standby_names` и не гарантирует read-your-writes автоматически. Для записи используйте `RoleMaster`, для чтения — роль, чьи гарантии соответствуют требованиям. `RoleAsync` даёт eventual consistency и может отставать от мастера.

### Транзакции

```go
func (c *Client) BeginBucket(ctx, bucketID) (pgx.Tx, error)
func (c *Client) BeginTxBucket(ctx, bucketID, opts pgx.TxOptions) (pgx.Tx, error)
func (c *Client) BeginPrehasher(ctx, key) (pgx.Tx, error)
func (c *Client) BeginTxPrehasher(ctx, key, opts pgx.TxOptions) (pgx.Tx, error)

func (c *Client) BeginBucketFunc(ctx, bucketID, fn func(pgx.Tx) error) error
func (c *Client) BeginTxBucketFunc(ctx, bucketID, opts pgx.TxOptions, fn func(pgx.Tx) error) error
func (c *Client) BeginPrehasherFunc(ctx, key, fn func(pgx.Tx) error) error
func (c *Client) BeginTxPrehasherFunc(ctx, key, opts pgx.TxOptions, fn func(pgx.Tx) error) error
```

Транзакция привязана к одному бакету. Схема подставляется автоматически в `Exec`, `Query`, `QueryRow`, `SendBatch`, `Prepare`, `CopyFrom` и вложенные `Begin`.

Callback-варианты (`BeginFunc`, `BeginTxFunc` и их аналоги на `Client`) коммитят транзакцию, если callback вернул `nil`, и откатывают её при ошибке или панике. Ошибка `Rollback` объединяется с ошибкой callback через `errors.Join`.

### Наблюдаемость и здоровье

```go
func WithObserver(observer Observer) ClientOption
func WithPoolTracer(tracer pgx.QueryTracer) PoolOption

type Observer interface {
    StartOperation(ctx context.Context, info OperationInfo) (context.Context, func(err error))
}

type ObserverFunc func(ctx context.Context, info OperationInfo) (context.Context, func(err error))

func (c *Client) Ping(ctx context.Context) error
func (c *Client) PingRole(ctx context.Context, role ClusterRole) error
func (c *Client) Stats() map[string]*pgxpool.Stat
func (c *Client) StatsForRole(role ClusterRole) map[string]*pgxpool.Stat
```

`Ping` параллельно проверяет доступность пулов роли этого клиента на всех шардах (для корневого — мастер-пулов) и возвращает `*MultiShardError` с `*ShardError` по каждому недоступному шарду (или `nil`). `PingRole` делает то же для явно указанной роли без fallback на мастер. `Stats` возвращает статистику пулов роли этого клиента, `StatsForRole` — по явно указанной роли. Подробнее — в разделе [Наблюдаемость](#наблюдаемость).

### Методы жизненного цикла

```go
var ErrClientClosed error

type ClientState int

const (
    StateOpen ClientState = iota
    StateDraining
    StateClosed
)

func (s ClientState) String() string

func (c *Client) Shutdown(ctx context.Context) error
func (c *Client) State() ClientState
func (c *Client) InFlight() int
```

`Shutdown(ctx)` переводит клиент в `StateDraining`, дожидается завершения in-flight операций, затем параллельно закрывает пулы всех шардов и переводит клиент в `StateClosed`. Метод идемпотентен. Для остановки клиента используйте `Shutdown(ctx)`. Подробнее — в разделе [Жизненный цикл и graceful shutdown](#жизненный-цикл-и-graceful-shutdown).

### Классификация ошибок

```go
type ErrorKind int

const (
    ErrorKindNone ErrorKind = iota
    ErrorKindRetryable
    ErrorKindAmbiguous
    ErrorKindPermanent
    ErrorKindCanceled
    ErrorKindTimeout
    ErrorKindUnknown
)

func (k ErrorKind) String() string
func ClassifyError(err error) ErrorKind
func IsRetryable(err error) bool
func SQLState(err error) string

type ShardError struct {
    Shard string
    Role  ClusterRole
    Err   error
}

func (e *ShardError) Error() string
func (e *ShardError) Unwrap() error

type MultiShardError struct {
    Errs []*ShardError
}

func (e *MultiShardError) Error() string
func (e *MultiShardError) Unwrap() []error
func (e *MultiShardError) Shards() map[string]error
```

Классификация не выполняет retry — она только помогает вызывающему коду принять решение. `Query`, `ForEachRow`, `Ping`, `ExecResult.Err()` и `BatchResults.Err()` возвращают `*MultiShardError` при ошибке хотя бы одного шарда. Подробнее — в разделе [Классификация ошибок и retry](#классификация-ошибок-и-retry).

---

## Наблюдаемость

`pgxs` не добавляет в ядро зависимостей на OpenTelemetry, Prometheus или логгеры. Вместо этого есть три уровня наблюдаемости:

| Уровень | Инструмент | Что показывает |
|---|---|---|
| Операции pgxs | `WithObserver` | Длительность и ошибки `Exec`/`Query`/`QueryRow`/`SendBatch`, транзакций, массовых батчей `RunBatch` и `Ping`; шард, бакет, схема, роль кластера, размер батча. |
| SQL и соединения | `WithPoolTracer` / `WithPoolConnConfig` | Низкоуровневые события `pgx`: запросы, батчи, `CopyFrom`, `Prepare`, захват соединения из пула, логи `tracelog`. |
| Здоровье и пулы | `Ping` / `PingRole` / `Stats` / `StatsForRole` | Доступность шардов и ролей, занятые/свободные соединения, ожидание захвата, отмены и ошибки пула. |

### `Observer`: операции pgxs

`Observer.StartOperation` вызывается синхронно перед операцией. Он получает контекст и `OperationInfo`, а возвращает контекст для операции (например, со span) и функцию завершения. Функция завершения вызывается **один раз** после операции с ошибкой операции (`nil` при успехе).

```go
type OperationInfo struct {
    Operation Operation // тип операции
    Shard     string      // имя шарда
    Bucket    BucketID    // ID бакета (для операций бакета и его транзакций)
    Schema    string      // имя схемы (для операций бакета и его транзакций)
    Role      ClusterRole // роль кластера: RoleMaster для корневого *Client, иначе роль представления WithRole
    BatchSize int         // число запросов в батче (для OpBatch)
}
```

Константы операций:

| `Operation` | Где возникает | `Shard` / `Bucket` / `Schema` / `BatchSize` | Когда вызывается `finish` |
|---|---|---|---|
| `OpExec` | `Bucket.Exec`, `wrapTx.Exec` | `+` / `+` / `+` / `-` | После выполнения `Exec`. |
| `OpQuery` | `Bucket.Query`, `wrapTx.Query` | `+` / `+` / `+` / `-` | После возврата `Query` (до обхода строк). |
| `OpQueryRow` | `Bucket.QueryRow`, `wrapTx.QueryRow` | `+` / `+` / `+` / `-` | При вызове `Scan` у результата (ошибка `Scan` — ошибка операции). |
| `OpSendBatch` | `Bucket.SendBatch`, `wrapTx.SendBatch` | `+` / `+` / `+` / `-` | При вызове `Close` у `BatchResults`; в ошибку попадает первая ошибка `Exec`/`Query`/`QueryRow`/`Close`. |
| `OpBegin` | `Bucket.Begin`, вложенный `wrapTx.Begin` | `+` / `+` / `+` / `-` | После выполнения `BEGIN` / savepoint. |
| `OpBeginTx` | `Bucket.BeginTx` | `+` / `+` / `+` / `-` | После выполнения `BEGIN` с опциями. |
| `OpCommit` | `wrapTx.Commit` | `+` / `+` / `+` / `-` | После выполнения `COMMIT`. |
| `OpRollback` | `wrapTx.Rollback` | `+` / `+` / `+` / `-` | После выполнения `ROLLBACK`. |
| `OpPrepare` | `wrapTx.Prepare` | `+` / `+` / `+` / `-` | После выполнения `Prepare`. |
| `OpCopyFrom` | `wrapTx.CopyFrom` | `+` / `+` / `+` / `-` | После выполнения `CopyFrom`. |
| `OpBatch` | `Client.RunBatch` (используется `Exec`, `Query`, `ForEachRow`) | `+` / `-` / `-` / `+` | После завершения батча на шарде, включая захват соединения, транзакцию, `Close` и `Commit`. |
| `OpPing` | `Client.Ping`, `Client.PingRole` | `+` / `-` / `-` / `-` | После `Ping` конкретного шарда. |

Особенности:

- `Observer` должен быть безопасен для одновременных вызовов из нескольких горутин: `Query`/`Exec`/`ForEachRow` обрабатывают шарды параллельно, `Ping` тоже.
- `OperationInfo.Role` заполнен всегда: `RoleMaster` для операций корневого `*Client`, выбранная роль для представления из `WithRole`. В `ShardError` роль `RoleMaster` (включая нулевое значение) не выводится в текст (`"shard X: ..."`), для реплик формат — `"shard X (sync): ..."` / `"shard X (async): ..."`.
- Если `StartOperation` вернул `nil` вместо контекста или `nil` вместо `finish`, используются исходный контекст и пустая функция завершения.
- `WithObserver(nil)` отключает хук.
- Если `RunBatch` паникует внутри `consume`, паника передаётся в `finish` как ошибка и пробрасывается дальше.
- События создаются для операций с уже разрешённым бакетом/шардом. Ошибки `ResolveID`/`ResolveKey` и маппинга до вызова БД в `Observer` не попадают.
- `Observer` вызывается синхронно в горячем пути: не делайте в нём тяжёлую работу (сетевые вызовы, блокирующую запись в лог). Используйте буферизованные экспортёры или быстрые счётчики.

#### Пример: логи и метрики

```go
var opDuration = prometheus.NewHistogramVec(
    prometheus.HistogramOpts{Name: "pgxs_operation_duration_seconds"},
    []string{"operation", "shard", "result"},
)

observer := pgxs.ObserverFunc(func(ctx context.Context, info pgxs.OperationInfo) (context.Context, func(error)) {
    start := time.Now()
    return ctx, func(err error) {
        result := "ok"
        if err != nil {
            result = "error"
            slog.WarnContext(ctx, "pgxs operation failed",
                "operation", info.Operation,
                "shard", info.Shard,
                "bucket", info.Bucket,
                "schema", info.Schema,
                "batch_size", info.BatchSize,
                "error", err,
            )
        }
        opDuration.WithLabelValues(string(info.Operation), info.Shard, result).
            Observe(time.Since(start).Seconds())
    }
})

client, err := pgxs.New(ctx, cfg, pgxs.WithObserver(observer))
```

#### Пример: OpenTelemetry span

```go
observer := pgxs.ObserverFunc(func(ctx context.Context, info pgxs.OperationInfo) (context.Context, func(error)) {
    ctx, span := tracer.Start(ctx, "pgxs."+string(info.Operation),
        trace.WithAttributes(
            attribute.String("db.shard", info.Shard),
            attribute.Int("db.bucket", int(info.Bucket)),
            attribute.String("db.schema", info.Schema),
            attribute.Int("pgxs.batch_size", info.BatchSize),
        ),
    )
    return ctx, func(err error) {
        if err != nil {
            span.RecordError(err)
            span.SetStatus(codes.Error, err.Error())
        }
        span.End()
    }
})
```

Для `QueryRow` span завершится при `Scan`, для `SendBatch` — при `Close`. Если не вызвать `Scan`/`Close`, операция останется незавершённой.

### `pgx`: SQL-трассировка и логи

Для низкоуровневых событий `pgx` используйте `WithPoolTracer` (или `WithPoolConnConfig` для доступа ко всему `pgxpool.Config`). Трассировщик должен реализовывать `pgx.QueryTracer`; если он также реализует `pgx.BatchTracer`, `CopyFromTracer`, `PrepareTracer` и т. п., `pgx` задействует и их.

```go
client, err := pgxs.New(ctx, cfg,
    pgxs.WithObserver(observer),
    pgxs.WithPoolOptions(
        pgxs.WithPoolTracer(otelpgxTracer), // реализует pgx.QueryTracer / BatchTracer
        pgxs.WithPoolMaxConns(20),
    ),
)
```

Логи запросов через встроенный `tracelog`:

```go
import (
    "github.com/jackc/pgx/v5/tracelog"
)

logTracer := &tracelog.TraceLog{
    Logger: tracelog.LoggerFunc(func(ctx context.Context, level tracelog.LogLevel, msg string, data map[string]any) {
        slog.InfoContext(ctx, msg, "pgx_level", level.String(), "pgx_data", data)
    }),
    LogLevel: tracelog.LogLevelWarn,
}

client, err := pgxs.New(ctx, cfg,
    pgxs.WithPoolOptions(pgxs.WithPoolTracer(logTracer)),
)
```

`WithPoolTracer` применяется к пулам всех шардов. Для более тонкой настройки (несколько трассировщиков, TLS, параметры соединения) используйте `WithPoolConnConfig(func(cfg *pgxpool.Config) { ... })`.

### Здоровье шардов и статистика пулов

```go
if err := client.Ping(ctx); err != nil {
    // один или несколько шардов недоступны; *MultiShardError содержит
    // ошибку по каждому шарду (multi.Shards())
}

for shard, st := range client.Stats() {
    slog.Info("pool stats",
        "shard", shard,
        "total", st.TotalConns(),
        "acquired", st.AcquiredConns(),
        "idle", st.IdleConns(),
        "max", st.MaxConns(),
        "empty_acquires", st.EmptyAcquireCount(),
        "canceled_acquires", st.CanceledAcquireCount(),
        "acquire_duration", st.AcquireDuration(),
    )
}
```

`Ping` выполняет проверку пулов роли этого клиента (для корневого — мастер-пулов) параллельно, `PingRole` — пулов явно выбранной роли; каждый шард создаёт событие `OpPing` с соответствующей `Role` при подключённом `Observer`. `Stats`/`StatsForRole` возвращает статистику пулов роли по шардам.

---

## Жизненный цикл и graceful shutdown

Клиент проходит через три состояния. Переход в `StateDraining` означает, что **новые** операции больше не принимаются, а уже начатые (in-flight) операции получают возможность завершиться штатно.

```
                       Shutdown(ctx)
     StateOpen ─────────────────────────────────────▶ StateDraining
        │                                                 │
        │                                                 │ InFlight() == 0
        │                                                 │ и пулы закрыты
        │                                                 ▼
        └────────────────────────────────────────────▶ StateClosed
```

### Состояния клиента

| Состояние | Новые операции | Уже начатые операции | Что происходит внутри |
|---|---|---|---|
| `StateOpen` | Выполняются | Выполняются | Обычная работа клиента. |
| `StateDraining` | Сразу возвращают `ErrClientClosed` | Продолжают работать и завершаются | `Shutdown` ждёт `InFlight() == 0`, затем закрывает пулы. |
| `StateClosed` | Возвращают `ErrClientClosed` | Завершены; пулы закрыты | `wrapPool.Close()` завершён, клиент полностью остановлен. |

`ErrClientClosed` — отдельная экспортируемая ошибка:

```go
var ErrClientClosed = errors.New("pgxs: client is closed")
```

Её можно проверять через `errors.Is(err, pgxs.ErrClientClosed)` и отличать остановку клиента от ошибок БД, маппинга или конфигурации.

### Как работает `Shutdown(ctx)`

```
Shutdown(ctx)
  │
  ├─ клиент уже StateClosed? ──▶ вернуть nil
  │
  ├─ StateOpen ──▶ StateDraining
  │                 новые операции ──▶ ErrClientClosed
  │
  ├─ ждать завершения in-flight операций (InFlight() == 0)
  │     ├─ ctx истёк ──▶ запустить закрытие пулов в фоне ──▶ вернуть ctx.Err()
  │     └─ все операции завершены
  │
  ├─ закрыть пулы всех шардов параллельно (wrapPool.Close)
  │     ├─ ctx истёк ──▶ вернуть ctx.Err() (закрытие продолжается в фоне)
  │     └─ пулы закрыты
  │
  └─ StateClosed ──▶ вернуть nil
```

Ключевые свойства:

- **Идемпотентность.** Повторный вызов `Shutdown` после завершения возвращает `nil`. Конкурентные вызовы `Shutdown` разделяют одни и те же каналы ожидания и один вызов `wrapPool.Close()`.
- **Новые операции блокируются сразу.** Как только начался `Shutdown`, `ResolveID`, `ResolveKey`, `Bucket.*`, `RunBatch` и `Ping` возвращают `ErrClientClosed`. Уже открытые `Rows`, `QueryRow`, `BatchResults`, транзакции и `RunBatch` продолжают работу.
- **Ожидание реального завершения.** Lease удерживается не только на время вызова метода, но и пока результат удерживает соединение: до `Close`/исчерпания `Rows`, до `Scan` у `QueryRow`, до `Close` у `BatchResults`, до `Commit`/`Rollback` транзакции.
- **Таймаут.** Если `ctx` истёк во время draining, `Shutdown` запускает закрытие пулов в фоновой горутине и возвращает `ctx.Err()` (обычно `context.DeadlineExceeded`). Уже начатые операции не обрываются принудительно: `pgxpool.Close()` дождётся возврата занятых соединений. Если `ctx` истёк во время закрытия пулов, закрытие также продолжается в фоне.
- **Параллельное закрытие шардов.** `wrapPool.Close()` помечает менеджер закрытым под коротким мьютексом, забирает карту пулов и закрывает пулы в отдельных горутинах. `GetPool()`/`Stats()` во время закрытия не блокируются на мьютексе.

### Что считается in-flight

`InFlight()` возвращает число операций, удерживающих lifecycle-lease:

| Операция | Когда берётся lease | Когда освобождается |
|---|---|---|
| `Bucket.Exec` | Перед выполнением запроса | После возврата `Exec`. |
| `Bucket.Query` | Перед вызовом пула | При `rows.Close()` или когда `rows.Next()` вернул `false` (включая ошибку/конец строк). |
| `Bucket.QueryRow` | Перед вызовом пула | При вызове `Scan` у результата. |
| `Bucket.SendBatch` | Перед вызовом пула | При вызове `Close` у `BatchResults`; для `nil`-батча или `nil`-результата — сразу. |
| `Bucket.Begin`, `Bucket.BeginTx` | Перед `BEGIN` | При `Commit`/`Rollback` возвращённой транзакции (включая callback-варианты `BeginFunc`/`BeginTxFunc`). |
| `Client.RunBatch` | После проверки аргументов и `ctx`, перед вызовом `build` | После возврата из `RunBatch`, включая ошибки и панику. |
| `Client.Ping` | Перед запуском параллельной проверки шардов | После завершения проверки всех шардов. |

Особенности:

- Вложенная транзакция (`tx.Begin`) **не** создаёт отдельный lease: её покрывает lease внешней транзакции. Поэтому `InFlight()` не увеличивается.
- Операции внутри уже открытой транзакции (`tx.Exec`, `tx.Query`, `tx.QueryRow`, `tx.SendBatch`, `tx.Prepare`, `tx.CopyFrom`) не проверяют состояние клиента — транзакция может завершиться во время draining, после чего lease освобождается на `Commit`/`Rollback`.
- Если `QueryRow` создан, но `Scan` не вызван; `Rows` не закрыты и не исчерпаны; `BatchResults.Close()` не вызван; транзакция не завершена — lease остаётся активным, `InFlight() > 0`, и `Shutdown` будет ждать до таймаута. Это помогает обнаруживать утечки ресурсов.

### Что возвращает `ErrClientClosed` при draining/closed

| API | Поведение |
|---|---|
| `ResolveID`, `ResolveKey` | `nil, ErrClientClosed`; маппинг и пул не вызываются. |
| `Bucket.Exec`, `Bucket.Query`, `Bucket.Begin`, `Bucket.BeginTx` | `ErrClientClosed` (для `Query` — `nil, ErrClientClosed`). |
| `Bucket.QueryRow` | `pgx.Row`, у которого `Scan` возвращает `ErrClientClosed`. |
| `Bucket.SendBatch` | `pgx.BatchResults`, у которого `Exec`/`Query`/`QueryRow`/`Close` возвращают `ErrClientClosed`. |
| `Client.ExecBucket`, `QueryBucket`, `QueryRowBucket`, `SendBatchBucket`, `Begin*`, `ExecPrehasher`, `QueryPrehasher`, `QueryRowPrehasher`, `Begin*Prehasher` | Делегируют в `ResolveID`/`ResolveKey` и возвращают `ErrClientClosed` в соответствующей форме. |
| `Client.RunBatch` | `ErrClientClosed`; `build` и `consume` не вызываются (проверка `nil`-функций и `ctx.Err()` выполняется раньше). |
| `Client.Ping` | `ErrClientClosed`; события `OpPing` в `Observer` не создаются. |
| `Client.Stats` | После начала закрытия возвращает пустую map. |
| Уже начатая транзакция (`wrapTx`) | Продолжает работать; новые операции через ранее полученный `Bucket` отклоняются. |

`ShardFor`, `SchemaFor`, `Buckets`, `Concurrency`, `ReplaceSchema` — это операции над конфигурацией/метаданными, они не ходят в БД и не блокируются жизненным циклом.

### Пример: корректная остановка HTTP-сервиса

Рекомендуемый порядок:

1. Readiness probe начинает возвращать `503`, чтобы балансировщик убрал инстанс из ротации.
2. `http.Server.Shutdown(ctx)` перестаёт принимать новые запросы и ждёт завершения обработчиков.
3. `client.Shutdown(ctx)` дожидается оставшихся БД-операций и закрывает пулы.
4. Процесс завершается.

```go
func main() {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()

    startupCtx, cancelStartup := context.WithTimeout(context.Background(), 10*time.Second)
    client, err := pgxs.New(startupCtx, cfg, pgxs.WithConcurrency(4))
    cancelStartup()
    if err != nil {
        log.Fatal(err)
    }

    mux := http.NewServeMux()
    mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
        // Во время draining новый трафик не принимаем.
        if client.State() != pgxs.StateOpen {
            http.Error(w, "draining", http.StatusServiceUnavailable)
            return
        }
        pingCtx, cancel := context.WithTimeout(r.Context(), time.Second)
        defer cancel()
        if err := client.Ping(pingCtx); err != nil {
            http.Error(w, "database unavailable", http.StatusServiceUnavailable)
            return
        }
        w.WriteHeader(http.StatusOK)
    })

    srv := &http.Server{Addr: ":8080", Handler: mux}
    go func() {
        if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
            slog.Error("http server", "err", err)
        }
    }()

    <-ctx.Done()

    shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
    defer cancel()

    // 1. Сначала останавливаем приём HTTP-трафика и ждём handlers.
    if err := srv.Shutdown(shutdownCtx); err != nil {
        slog.Error("http shutdown", "err", err)
    }

    // 2. Затем завершаем работу с БД.
    if err := client.Shutdown(shutdownCtx); err != nil {
        slog.Error("pgxs shutdown",
            "err", err,
            "state", client.State().String(),
            "inflight", client.InFlight(),
        )
    }
}
```

> Важно: если запустить `client.Shutdown` **параллельно** с `http.Server.Shutdown`, то обработчики, которые ещё живы после начала draining, при новых обращениях к БД получат `ErrClientClosed`. Обычно сначала ждут завершения HTTP-обработчиков, а затем закрывают клиент. Если это невозможно, закладывайте в обработчики корректную обработку `ErrClientClosed`.

Более простой вариант с таймаутом только для клиента:

```go
shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
defer cancel()

if err := client.Shutdown(shutdownCtx); err != nil {
    if errors.Is(err, context.DeadlineExceeded) {
        slog.Error("pgxs drain timeout",
            "state", client.State().String(),
            "inflight", client.InFlight(),
        )
    }
}
```

### `State()` и `InFlight()` в метриках и логах

`State()` и `InFlight()` безопасны для конкурентных вызовов и подходят для readiness probe, метрик и диагностики зависшей остановки:

```go
// Readiness: принимать трафик только пока клиент открыт.
func (s *Server) Ready() bool {
    return s.db.State() == pgxs.StateOpen
}

// Периодический сбор метрик (например, раз в 5–15 секунд).
func observeClientLifecycle(client *pgxs.Client) {
    for _, state := range []pgxs.ClientState{
        pgxs.StateOpen,
        pgxs.StateDraining,
        pgxs.StateClosed,
    } {
        v := 0.0
        if client.State() == state {
            v = 1
        }
        clientStateGauge.WithLabelValues(state.String()).Set(v)
    }
    clientInFlightGauge.Set(float64(client.InFlight()))
}
```

Полезные сигналы:

- `pgxs_client_state{state="draining"}` держится долго и `pgxs_inflight_operations > 0` — какая-то операция не завершается (чаще всего забыт `rows.Close()`, `BatchResults.Close()` или `tx.Commit/Rollback`).
- `InFlight()` растёт и не возвращается к нулю — возможна утечка результата `Query`/`QueryRow`/`SendBatch`/транзакции.
- `Shutdown` вернул `DeadlineExceeded`, а `InFlight() > 0` — смотрите в `Observer`/`pgx`-трассировку, какая операция держит соединение, и ограничивайте её собственным `ctx` с дедлайном.

### Ограничения и рекомендации

- **Закрывайте результаты и транзакции.** `defer rows.Close()`, `defer br.Close()`, `defer tx.Rollback(ctx)` (или используйте `BeginFunc`/`BeginTxFunc`) обязательны, иначе `InFlight()` не уменьшится и `Shutdown` будет ждать до таймаута.
- **`Shutdown` не отменяет контексты in-flight операций.** Он лишь перестаёт принимать новые операции и ждёт завершения начатых. Чтобы долгий SQL не сорвал shutdown, задавайте дедлайн на уровне запроса/HTTP-обработчика.
- **Таймаут `Shutdown` не отменяет закрытие пулов.** После `ctx.Err()` закрытие продолжается в фоновой горутине. Принудительный выход процесса может оборвать незавершённые операции.
- **У клиента только `Shutdown(ctx)`.** Отдельного `Close()` нет: любая остановка должна проходить через `Shutdown` с контекстом, чтобы контролировать таймаут. Если in-flight операции не завершились до дедлайна, `Shutdown` вернёт `ctx.Err()`, а закрытие пулов продолжится в фоне.
- **После `Shutdown` клиент не переиспользуется.** Создайте новый `pgxs.Client`, если нужно снова работать с БД.
- **Rejected-операции не попадают в `Observer`.** Во время draining/closed `Observer.StartOperation` не вызывается, так как операция не начинается.

---

## Транзакции

Опция `WithBatchTx(true)` (по умолчанию) оборачивает каждый батч шарда в `BEGIN…COMMIT`.

### Что это даёт

- **Атомарность на уровне шарда.** Либо все записи шарда применяются, либо ни одна.
- **Более эффективная работа сервера.** PostgreSQL обрабатывает один явный `COMMIT` быстрее, чем эквивалентное число неявных коммитов через `Sync`.
- **Меньше накладных расходов на коммиты** на больших батчах: один `COMMIT` на шард вместо коммита на каждый запрос.

### Когда отключать

`WithBatchTx(false)` оправдан только если:

- Батч на каждый шард очень маленький (менее 500 записей).
- Атомарность на уровне шарда не требуется.

Правило выбора:

```
per_shard_n = n / shards

per_shard_n < 500  → WithBatchTx(false)
per_shard_n ≥ 500  → WithBatchTx(true)
```

---

## Классификация ошибок и retry

Библиотека **не выполняет retry автоматически**. Повторные попытки должен реализовать вызывающий код, но `pgxs` предоставляет классификатор, чтобы не писать в каждом сервисе собственную таблицу SQLSTATE-кодов и не парсить текст ошибок.

### Категории ошибок (`ErrorKind`)

| `ErrorKind` | Что означает | Примеры | Что делать |
|---|---|---|---|
| `ErrorKindRetryable` | Временная ошибка; повтор безопасен по классификации | `40001`, `40P01`, `55P03`, `57P01`, `57P02`, `57P03`, `53300`, `SafeToRetry == true` | Повторить с backoff и новым контекстом |
| `ErrorKindAmbiguous` | Исход операции неизвестен: запрос мог выполниться | `40003`, класс `08`, сетевой обрыв без `SafeToRetry` | Повторять только идемпотентную операцию |
| `ErrorKindPermanent` | Детерминированная ошибка данных/схемы/доступа | `22xxx`, `23xxx`, `25xxx`, `28xxx`, `3Fxxx`, `42xxx`, `P0xxx`, `58xxx`, `XXxxx` | Не повторять |
| `ErrorKindCanceled` | Отмена контекста или закрытие клиента | `context.Canceled`, `ErrClientClosed` | Не повторять с тем же контекстом/клиентом |
| `ErrorKindTimeout` | Истёк дедлайн или сработал timeout | `context.DeadlineExceeded`, `57014`, `net.Error.Timeout()` | Решает вызывающий; нужен новый дедлайн |
| `ErrorKindUnknown` | Ошибка не распознана | неизвестный SQLSTATE или произвольная ошибка | По умолчанию не повторять |
| `ErrorKindNone` | Ошибки нет (`nil`) | — | — |

`IsRetryable(err)` возвращает `true` только для `ErrorKindRetryable`. Он не проверяет идемпотентность операции: для `ErrorKindAmbiguous` и даже для `ErrorKindRetryable` после отправки запроса повтор неидемпотентной операции может создать дубликат.

### Ошибки шардов (`ShardError`, `MultiShardError`)

Массовые операции (`Query`, `ForEachRow`, `Ping`, `ExecResult.Err()`, `BatchResults.Err()`) возвращают `*MultiShardError`:

- каждый упавший шард представлен отдельным `*ShardError` с именем шарда и исходной ошибкой;
- `errors.Is`/`errors.As` работают по всем шардам через `Unwrap() []error`;
- `Errs` и текст ошибки отсортированы по имени шарда, поэтому результат детерминирован;
- `Shards()` возвращает копию map `имя шарда -> ошибка` без успешных шардов;
- `ClassifyError` обходит все шарды, поэтому `IsRetryable(err)` на верхнем уровне консервативен: он вернёт `false`, если хотя бы один шард упал с постоянной, неоднозначной, отменённой или timeout-ошибкой.

Извлечь ошибки по шардам и классифицировать их отдельно:

```go
var multi *pgxs.MultiShardError
if errors.As(err, &multi) {
    for shard, shardErr := range multi.Shards() {
        slog.Warn("shard failed",
            "shard", shard,
            "kind", pgxs.ClassifyError(shardErr).String(),
            "err", shardErr,
        )
    }
}
```

В `Exec` по-прежнему доступен частичный результат: `result.BatchResults[shard]` содержит `CommandTags` и исходную ошибку шарда в `Err`, а `result.BatchResults` — результат по каждому шарду, включая успешные.

### Как классифицируется составная ошибка

`ClassifyError` обходит всю цепочку `Unwrap()` и все ветки `errors.Join` и `MultiShardError`, включая вложенные. Для составной ошибки выбирается наиболее консервативная категория:

```text
Permanent > Canceled > Ambiguous > Timeout > Unknown > Retryable
```

Например:

- `errors.Join(40001, 23505)` → `ErrorKindPermanent`;
- `MultiShardError` с `40001` на `shard_1` и `23505` на `shard_2` → `ErrorKindPermanent`;
- `MultiShardError` с `40001` на обоих шардах → `ErrorKindRetryable`;
- `errors.Join(40001, 40003)` → `ErrorKindAmbiguous`;
- `errors.Join(40001, context.Canceled)` → `ErrorKindCanceled`;
- `errors.Join(40001, неизвестная ошибка)` → `ErrorKindUnknown` (безопаснее не повторять).

Причина в том, что `errors.As` по `errors.Join` находит только первое совпадение, а классификатор разбирает ветки отдельно, чтобы не пропустить постоянную ошибку или отмену. Для `MultiShardError` это означает, что верхнеуровневый `IsRetryable` безопасен только как консервативная оценка «можно ли повторять всё целиком»; для точечного retry используйте `multi.Shards()`.

### `SafeToRetry`

`pgconn.SafeToRetry(err)` проверяет marker-интерфейс `SafeToRetry() bool` в цепочке ошибок. `true` означает, что ошибка **гарантированно произошла до отправки данных на сервер** — запрос точно не выполнялся.

- `true` → `ErrorKindRetryable` (запрос не отправлялся);
- `false` у `*pgconn.PgError` с `40001`/`40P01` не мешает классифицировать ошибку как `Retryable`: сервер явно сообщил о конфликте;
- `false` у сетевой ошибки после отправки запроса → `ErrorKindAmbiguous`;
- `SafeToRetry == true` у `context.Canceled`/`ErrClientClosed` не делает операцию retryable: отмена/закрытый клиент имеют приоритет.

### `57014` и `55P03`

- `57014` (`query_canceled`) может означать как отмену контекста, так и `statement_timeout`. По умолчанию классифицируется как `ErrorKindTimeout`, то есть не является автоматически retryable. Повторять запрос после `statement_timeout` можно только осознанно, с новым дедлайном и с учётом идемпотентности.
- `55P03` (`lock_not_available`) считается временной ошибкой, но политика повтора зависит от приложения и используемых блокировок.

### Пример retry-цикла

Retry-цикл остаётся в прикладном коде. Важно: проверять `ctx.Err()` и `ErrClientClosed` до повтора, использовать backoff с jitter и не повторять неидемпотентные операции при `ErrorKindAmbiguous`.

```go
func retry(ctx context.Context, attempts int, op func(context.Context) error) error {
    var err error
    for attempt := 0; attempt < attempts; attempt++ {
        if attempt > 0 {
            delay := time.Duration(1<<uint(attempt-1)) * 100 * time.Millisecond
            select {
            case <-ctx.Done():
                return ctx.Err()
            case <-time.After(delay):
            }
        }

        err = op(ctx)
        if err == nil {
            return nil
        }
        if ctx.Err() != nil || errors.Is(err, pgxs.ErrClientClosed) {
            return err
        }

        switch pgxs.ClassifyError(err) {
        case pgxs.ErrorKindRetryable:
            // Можно повторить.
        case pgxs.ErrorKindAmbiguous:
            // Повторяем только идемпотентную операцию.
            // Если op неидемпотентна — верните ошибку.
            return err
        default:
            return err
        }
    }
    return err
}
```

Пример идемпотентной операции:

```go
_, err := pgxs.Exec(ctx, db, users,
    func(u User) []byte { return u.ID.Prehash() },
    func(bucket pgxs.BucketID, u User) (string, []any) {
        return `INSERT INTO {schema}.users (id, name, age)
                VALUES ($1, $2, $3)
                ON CONFLICT (id) DO NOTHING`,
            []any{u.ID, u.Name, u.Age}
    },
)
```

При `WithBatchTx(true)` повтор всего батча безопаснее: неполный батч откатывается, но side effects внутри SQL (например, триггеры/последовательности) всё равно стоит учитывать.

### Повтор только упавших шардов

Если часть шардов выполнилась успешно, повтор всей массовой операции может продублировать их изменения. `MultiShardError.Shards()` и `ExecResult.BatchResults` позволяют отобрать только элементы упавших шардов:

```go
_, err := pgxs.Exec(ctx, db, users, prehasher, queryBuilder)
if err != nil {
    var multi *pgxs.MultiShardError
    if !errors.As(err, &multi) {
        return err
    }

    failed := multi.Shards()
    var retryUsers []User
    for _, u := range users {
        bucket := pgxs.BucketIdFromHash(u.ID.Prehash(), db.Buckets())
        shard, mapErr := db.ShardFor(bucket)
        if mapErr != nil {
            return mapErr
        }

        shardErr, ok := failed[shard]
        if !ok {
            continue // шард успешен — его элементы не повторяем
        }
        if !pgxs.IsRetryable(shardErr) {
            return shardErr // этот шард повторять нельзя
        }
        retryUsers = append(retryUsers, u)
    }

    if len(retryUsers) == 0 {
        return nil
    }

    // retryUsers содержит только элементы упавших retryable-шардов;
    // повторяем их через retry-цикл с backoff и новым контекстом.
    return retry(ctx, attempts, func(ctx context.Context) error {
        _, err := pgxs.Exec(ctx, db, retryUsers, prehasher, queryBuilder)
        return err
    })
}
```

Если среди упавших шардов есть и `retryable`, и `permanent`, пример выше вернёт ошибку постоянного шарда и не повторит остальные. В реальном приложении можно собрать постоянные ошибки отдельно, а `retryable`-шарды повторить; главное — не повторять успешные шарды и проверять `IsRetryable` для каждого шарда отдельно.

### Метрики по категориям ошибок

Категорию удобно использовать в `Observer` и метриках:

```go
finish := func(err error) {
    if err == nil {
        return
    }
    operationErrors.WithLabelValues(pgxs.ClassifyError(err).String()).Inc()
}
```

Это позволяет отдельно видеть временные сбои БД, неоднозначные обрывы соединения, постоянные ошибки данных, отмены и таймауты.

---

## Рекомендации

### 1. Размер батча

Размер батча подбирайте под требуемую задержку и доступную память: `n = per_shard_n × shards`. Для интерактивных сценариев обычно достаточно сотен элементов на шард, для массовых загрузок — нескольких тысяч; конкретные значения зависят от железа и нагрузки, поэтому проверяйте их на своём окружении.

### 2. Число шардов

- **Равномерное распределение бакетов обязательно.** `buckets % shards == 0` и `buckets ≥ shards`.
- Если `buckets < shards`, часть шардов останется без данных и не даст параллелизма.

### 3. Параллелизм

```go
pgxs.WithConcurrency(4)
```

---

## Тестирование

### Юнит-тесты

```bash
go test -count=1 ./...
```

Юнит-тесты используют моки и не требуют PostgreSQL.

### Покрытие тестов

```bash
make coverage
```

`make coverage` запускает юнит-тесты с `-coverprofile`, печатает общее покрытие и покрытие изменённых statement'ов (если задан `COVERAGE_BASE_REF`) и завершается ошибкой при нарушении порогов:

- `COVERAGE_MIN_TOTAL` — минимальное общее покрытие, % (по умолчанию `90`);
- `COVERAGE_MIN_DIFF` — минимальное покрытие изменённых statement'ов, % (по умолчанию `80`);
- `COVERAGE_BASE_REF` — git ref для расчёта покрытия изменений, например `origin/master`; если не задан, проверяется только общее покрытие.

Покрытие считается по unit-тестам корневого пакета `github.com/s-ilyin/pgxs` (без `mocks` и интеграционных тестов). В CI это отдельная job `coverage`: пороги можно переопределить через repository variables `COVERAGE_MIN_TOTAL` и `COVERAGE_MIN_DIFF` либо через входы `coverage_min_total`, `coverage_min_diff`, `coverage_base_ref` при ручном `workflow_dispatch`. На PR покрытие изменений считается относительно base-коммита PR; если изменённые файлы не содержат исполняемых statement'ов (например, только тесты или документация), проверка покрытия изменений пропускается.

### Линтер

```bash
make lint
```

Если `golangci-lint` не установлен:

```bash
make lint-install
```

Конфигурация линтера лежит в `.golangci.yml`.

### Интеграционные тесты

Интеграционные тесты лежат в `pgxs_test/`, собраны с тегом `pgxs_integration` и работают с двумя реальными шардами PostgreSQL:

```bash
cp .env.example .env
make integration-test
```

`make integration-test` поднимает два шарда через `build/docker-compose.test.yml`, применяет миграции, запускает тесты и останавливает контейнеры. Тесты читают DSN из `PG_SHARD_1_DSN` и `PG_SHARD_2_DSN`; миграции из `pgxs_test/migrations` применяются автоматически и идемпотентно. Для проверки маршрутизации ролей синхронной и асинхронной реплик без отдельного standby используется DSN с `default_transaction_read_only=on`.

### Нагрузочный тест

Нагрузочный тест помечен тегами `pgxs_integration` и `pgxs_load` и запускается на тех же двух шардах. Поднимите шарды и экспортируйте DSN из `.env`:

```bash
cp .env.example .env
make up
set -a && source .env && set +a
go test -tags 'pgxs_integration pgxs_load' -count=1 -run '^TestLoad$' -v ./pgxs_test/
```

Тест создаёт смешанную конкурентную нагрузку: батчевые `INSERT` и `UPDATE`, callback-транзакции с коммитом и намеренным rollback, а также чтения через `Query` и `ForEachRow` на ролях `RoleMaster`, `RoleSync` и `RoleAsync`. Перед запуском в каждый бакет вставляются seed-пользователи. Для `UPDATE` батч сортируется по `id`, чтобы батчевые транзакции разных воркеров не создавали взаимных deadlock’ов.

Параметры задаются переменными окружения:

- `PGXS_LOAD_DURATION` — длительность нагрузки (по умолчанию `10s`);
- `PGXS_LOAD_WORKERS` — число воркеров (по умолчанию `8`);
- `PGXS_LOAD_BATCH_SIZE` — размер батча для `INSERT`/`UPDATE`/`Query` (по умолчанию `100`);
- `PGXS_LOAD_CONCURRENCY` — значение `WithConcurrency` (по умолчанию `4`);
- `PGXS_LOAD_READ_RATIO`, `PGXS_LOAD_UPDATE_RATIO`, `PGXS_LOAD_TX_RATIO` — доли чтений, обновлений и транзакций в процентах (по умолчанию `30`, `10`, `10`); остаток приходится на `INSERT`, сумма долей не должна превышать `100`;
- `PGXS_LOAD_TX_ROLLBACK_RATIO` — доля транзакций, которые намеренно откатываются (по умолчанию `25`%);
- `PGXS_LOAD_BATCH_TX` — значение `WithBatchTx` (по умолчанию `true`);
- `PGXS_LOAD_SEED` — seed генератора (если не задан, берётся текущее время и печатается в лог для воспроизводимости).

После завершения тест проверяет инварианты: отсутствие ошибок, точное число строк с учётом только закоммиченных вставок (откаты не должны оставлять строк), уникальность `id`, корректность прочитанных seed-строк и счётчиков по бакетам, отсутствие in-flight операций, статистику пулов всех ролей и корректное закрытие клиента. Дополнительно проверяются отмена контекста без утечки lease и `Shutdown` при активных операциях. Тест печатает throughput, перцентили latency по каждому типу операции (чтения — отдельно по ролям) и статистику пулов. Жёстких latency-гейтов нет — метрики публикуются для сравнения и диагностики.

### CI

GitHub Actions запускает отдельные job: `lint` (`gofmt`, `go vet`, `golangci-lint`), `unit tests` (юнит-тесты, race-тесты и compile-check интеграционных и нагрузочных тестов), `coverage` (общее покрытие и покрытие изменений) и `integration tests` на матрице версий PostgreSQL (service containers, два шарда). Проверки запускаются при открытии, переоткрытии и обновлении PR (новый коммит в ветку PR), при push в `master` и вручную через `workflow_dispatch`.

Нагрузочный тест доступен как опциональная job `load` в том же workflow: его можно запустить вручную через `workflow_dispatch` с `run_load=true` либо добавив метку `load-test` к PR. Пока метка `load-test` установлена на PR, job `load` запускается при каждом обновлении PR; чтобы отключить его, метку нужно снять. По расписанию и на обычных push/PR без метки он не запускается. В этой job DSN реплик настроены с `default_transaction_read_only=on`, поэтому чтения через `RoleSync` и `RoleAsync` дополнительно проверяют маршрутизацию в read-only пулы.

---

## Ограничения

- **Транзакция — на один бакет.** Кросс-бакетных транзакций нет. Атомарность между бакетами обеспечивается на уровне приложения.
- **Retry — ответственность вызывающей стороны.** `ClassifyError`/`IsRetryable` помогают принять решение, но не выполняют повтор; `scanRows` и `query` должны быть без побочных эффектов, если вызывающий код их повторяет.
- **Плейсхолдер `{schema}` обязателен**, если SQL должен попадать в нужную схему. Без него запрос пойдёт в `search_path` по умолчанию.
- **Mapping покрывает все бакеты.** `Config.Validate` вернёт ошибку, если хотя бы один бакет не замаплен.
- **Имена шардов уникальны.** Дубликаты вызовут ошибку валидации.
- **Бакеты не переносятся между шардами на лету.** Изменение маппинга требует пересоздания клиента и переливки данных.
- **Одновременно активных шардов не больше `WithConcurrency`.** При 16 шардах и дефолте 4 — библиотека обработает их в 4 прохода.
- **Незакрытые `Rows`, `BatchResults` и транзакции удерживают in-flight lease.** `Shutdown(ctx)` будет ждать их завершения до таймаута; всегда закрывайте результаты и завершайте транзакции.
