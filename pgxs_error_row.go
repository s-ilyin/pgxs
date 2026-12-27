package pgxs

// errorRow — реализация pgx.Row, возвращающая заданную ошибку при Scan.
type errorRow struct{ err error }

// Scan возвращает сохранённую ошибку, не изменяя dest.
func (r *errorRow) Scan(dest ...any) error { return r.err }
