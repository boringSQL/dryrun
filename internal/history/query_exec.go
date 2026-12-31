package history

import (
	"context"
	"database/sql"
)

type (
	execer interface {
		Exec(string, ...any) (sql.Result, error)
	}

	execContexter interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}

	queryer interface {
		Query(string, ...any) (*sql.Rows, error)
	}

	queryContexter interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	}

	rowQuerier interface {
		QueryRow(string, ...any) *sql.Row
	}

	rowQueryContexter interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}
)

// Named embedded SQL only; values stay bound arguments.

func execQuery(db execer, name string, args ...any) (sql.Result, error) {
	return db.Exec(hq(name), args...) // NOSONAR
}

func execQueryContext(ctx context.Context, db execContexter, name string, args ...any) (sql.Result, error) {
	return db.ExecContext(ctx, hq(name), args...) // NOSONAR
}

func queryRows(db queryer, name string, args ...any) (*sql.Rows, error) {
	return db.Query(hq(name), args...) // NOSONAR
}

func queryRowsContext(ctx context.Context, db queryContexter, name string, args ...any) (*sql.Rows, error) {
	return db.QueryContext(ctx, hq(name), args...) // NOSONAR
}

func queryRow(db rowQuerier, name string, args ...any) *sql.Row {
	return db.QueryRow(hq(name), args...) // NOSONAR
}

func queryRowContext(ctx context.Context, db rowQueryContexter, name string, args ...any) *sql.Row {
	return db.QueryRowContext(ctx, hq(name), args...) // NOSONAR
}
