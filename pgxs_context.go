package pgxs

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type ctxTxKey string

func ContextWithTx(ctx context.Context, tx pgx.Tx) context.Context {
	return context.WithValue(ctx, ctxTxKey("key_tx"), tx)
}

func FromContextTx(ctx context.Context) (pgx.Tx, bool) {
	v, ok := ctx.Value(ctxTxKey("key_tx")).(pgx.Tx)
	return v, ok
}
