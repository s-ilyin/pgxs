package pgxs_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
)

// queuedQuery — снимок запроса из pgx.Batch для проверок в тестах.
type queuedQuery struct {
	SQL  string
	Args []any
}

// fakeRunner реализует pgxs.BatchRunner без *Client — заодно проверяет,
// что массовые операции действительно отвязаны от конкретного клиента.
type fakeRunner struct {
	buckets      pgxs.MaxBucketID
	schemaPrefix string
	mapping      map[pgxs.BucketID]string
	concurrency  int

	mu    sync.Mutex
	calls map[string][][]queuedQuery

	// run позволяет тесту подменить выполнение батча на шарде.
	run func(ctx context.Context, shard string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error
}

func newFakeRunner(mapping map[pgxs.BucketID]string) *fakeRunner {
	var buckets pgxs.MaxBucketID
	for b := range mapping {
		if b+1 > pgxs.BucketID(buckets) {
			buckets = pgxs.MaxBucketID(b + 1)
		}
	}
	return &fakeRunner{
		buckets:      buckets,
		schemaPrefix: "bucket_",
		mapping:      mapping,
		concurrency:  4,
		calls:        make(map[string][][]queuedQuery),
	}
}

func (f *fakeRunner) Buckets() pgxs.MaxBucketID { return f.buckets }

func (f *fakeRunner) ShardFor(bucket pgxs.BucketID) (string, error) {
	shard, ok := f.mapping[bucket]
	if !ok {
		return "", errors.New("no shard for bucket")
	}
	return shard, nil
}

func (f *fakeRunner) SchemaFor(bucket pgxs.BucketID) string {
	return f.schemaPrefix + strconv.Itoa(int(bucket))
}

func (f *fakeRunner) ReplaceSchema(sql, schema string) string {
	return strings.ReplaceAll(sql, pgxs.BucketPattern, schema)
}

func (f *fakeRunner) Concurrency() int { return f.concurrency }

func (f *fakeRunner) RunBatch(
	ctx context.Context,
	shard string,
	build func(*pgx.Batch),
	consume func(pgx.BatchResults, int) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	batch := &pgx.Batch{}
	build(batch)
	queries := make([]queuedQuery, len(batch.QueuedQueries))
	for i, q := range batch.QueuedQueries {
		queries[i] = queuedQuery{SQL: q.SQL, Args: q.Arguments}
	}

	f.mu.Lock()
	f.calls[shard] = append(f.calls[shard], queries)
	f.mu.Unlock()

	if f.run != nil {
		return f.run(ctx, shard, queries, consume)
	}
	return consume(&fakeBatchResults{results: make([]*fakeQueryResult, len(queries))}, len(queries))
}

func (f *fakeRunner) recorded() map[string][][]queuedQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string][][]queuedQuery, len(f.calls))
	for shard, calls := range f.calls {
		out[shard] = append([][]queuedQuery(nil), calls...)
	}
	return out
}

type fakeQueryResult struct {
	tag  pgconn.CommandTag
	rows pgx.Rows
	err  error
}

// fakeBatchResults реализует pgx.BatchResults для тестов.
type fakeBatchResults struct {
	mu       sync.Mutex
	results  []*fakeQueryResult
	idx      int
	closeErr error
	closed   int
}

func (f *fakeBatchResults) next() (*fakeQueryResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.idx >= len(f.results) {
		return nil, errors.New("no more results in fake batch")
	}
	r := f.results[f.idx]
	f.idx++
	if r == nil {
		return &fakeQueryResult{}, nil
	}
	return r, nil
}

func (f *fakeBatchResults) Exec() (pgconn.CommandTag, error) {
	r, err := f.next()
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	if r.err != nil {
		return pgconn.CommandTag{}, r.err
	}
	return r.tag, nil
}

func (f *fakeBatchResults) Query() (pgx.Rows, error) {
	r, err := f.next()
	if err != nil {
		return nil, err
	}
	if r.err != nil {
		return nil, r.err
	}
	return r.rows, nil
}

func (f *fakeBatchResults) QueryRow() pgx.Row {
	return &fakeErrorRow{err: errors.New("QueryRow not implemented in fakeBatchResults")}
}

func (f *fakeBatchResults) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed++
	return f.closeErr
}

// fakeErrorRow реализует pgx.Row, всегда возвращая ошибку.
type fakeErrorRow struct {
	err error
}

func (r *fakeErrorRow) Scan(_ ...any) error {
	return r.err
}
