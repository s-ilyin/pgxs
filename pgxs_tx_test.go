package pgxs_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/s-ilyin/pgxs/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestWrapTx(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	schema := "bucket_0"
	sqlWithPlaceholder := `SELECT * FROM {schema}.users WHERE id = $1`
	expectedSQL := `SELECT * FROM bucket_0.users WHERE id = $1`

	client := pgxs.NewTestClientWithReplacer(func(sql, schema string) string {
		return expectedSQL
	})

	t.Run("Exec", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			Exec(ctx, expectedSQL, []any{"123"}).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil)

		w := pgxs.NewWrapTxForTest(mockTx, schema, client)
		tag, err := w.Exec(ctx, sqlWithPlaceholder, "123")
		require.NoError(t, err)
		require.Equal(t, "UPDATE 1", tag.String())
	})

	t.Run("Query", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockRows := mocks.NewPgxRowsMock(t)
		mockRows.EXPECT().Close().Return().Once()
		mockTx.EXPECT().
			Query(ctx, expectedSQL, []any{"123"}).
			Return(mockRows, nil)

		w := pgxs.NewWrapTxForTest(mockTx, schema, client)
		rows, err := w.Query(ctx, sqlWithPlaceholder, "123")
		require.NoError(t, err)
		require.NotNil(t, rows)
		rows.Close()
	})

	t.Run("QueryRow", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockRow := mocks.NewPgxRowMock(t)
		mockTx.EXPECT().
			QueryRow(ctx, expectedSQL, []any{"123"}).
			Return(mockRow)

		mockRow.EXPECT().
			Scan(mock.Anything).
			Return(nil)

		w := pgxs.NewWrapTxForTest(mockTx, schema, client)
		row := w.QueryRow(ctx, sqlWithPlaceholder, "123")
		require.NotNil(t, row)

		var id string
		err := row.Scan(&id)
		require.NoError(t, err)
	})

	t.Run("Commit", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			Commit(mock.Anything).
			Return(nil)

		w := pgxs.NewWrapTxForTest(mockTx, schema, client)
		err := w.Commit(ctx)
		require.NoError(t, err)
	})

	t.Run("Rollback", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			Rollback(mock.Anything).
			Return(nil)

		w := pgxs.NewWrapTxForTest(mockTx, schema, client)
		err := w.Rollback(ctx)
		require.NoError(t, err)
	})
}

func TestWrapTx_SchemaSubstitution(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	client := pgxs.NewTestClientWithReplacer(stringsReplaceSchema)

	t.Run("SendBatch does not mutate input batch", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		br := mocks.NewPgxBatchResultsMock(t)
		mockTx.EXPECT().
			SendBatch(ctx, mock.MatchedBy(func(b *pgx.Batch) bool {
				return b.Len() == 1 && b.QueuedQueries[0].SQL == `SELECT * FROM bucket_0.users`
			})).
			Return(br)

		batch := &pgx.Batch{}
		batch.Queue(`SELECT * FROM {schema}.users`)

		w := pgxs.NewWrapTxForTest(mockTx, "bucket_0", client)
		got := w.SendBatch(ctx, batch)
		require.Same(t, br, got)
		require.Equal(t, `SELECT * FROM {schema}.users`, batch.QueuedQueries[0].SQL)
	})

	t.Run("SendBatch nil batch", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		w := pgxs.NewWrapTxForTest(mockTx, "bucket_0", client)
		require.Error(t, w.SendBatch(ctx, nil).Close())
	})

	t.Run("nested Begin returns wrapped tx with same schema", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockSub := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().Begin(ctx).Return(mockSub, nil)

		w := pgxs.NewWrapTxForTest(mockTx, "bucket_0", client)
		sub, err := w.Begin(ctx)
		require.NoError(t, err)
		inner, schema, ok := pgxs.UnwrapTxForTest(sub)
		require.True(t, ok)
		require.Equal(t, "bucket_0", schema)
		require.Same(t, mockSub, inner)
	})

	t.Run("Prepare substitutes schema", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			Prepare(ctx, "stmt1", `SELECT * FROM bucket_0.users`).
			Return(&pgconn.StatementDescription{Name: "stmt1"}, nil)

		w := pgxs.NewWrapTxForTest(mockTx, "bucket_0", client)
		sd, err := w.Prepare(ctx, "stmt1", `SELECT * FROM {schema}.users`)
		require.NoError(t, err)
		require.Equal(t, "stmt1", sd.Name)
	})

	t.Run("CopyFrom substitutes schema in table identifier", func(t *testing.T) {
		t.Parallel()
		mockTx := mocks.NewPgxTxMock(t)
		mockTx.EXPECT().
			CopyFrom(ctx, mock.MatchedBy(func(id pgx.Identifier) bool {
				return len(id) == 2 && id[0] == "bucket_0" && id[1] == "users"
			}), mock.Anything, mock.Anything).
			Return(int64(2), nil)

		w := pgxs.NewWrapTxForTest(mockTx, "bucket_0", client)
		n, err := w.CopyFrom(ctx, pgx.Identifier{"{schema}", "users"}, []string{"id"}, nil)
		require.NoError(t, err)
		require.Equal(t, int64(2), n)
	})
}

func stringsReplaceSchema(sql, schema string) string {
	return strings.ReplaceAll(sql, pgxs.BucketPattern, schema)
}
