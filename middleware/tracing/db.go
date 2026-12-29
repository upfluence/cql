package tracing

import (
	"context"

	"github.com/upfluence/errors"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/cql"
)

type db struct {
	db cql.DB
	f  *Factory
}

func (d *db) Unwrap() cql.DB { return d.db }

func (d *db) Exec(ctx context.Context, stmt string, vs ...any) error {
	ctx, span := d.f.startCall(ctx, newStatement(methodExec, stmt, vs))
	err := d.db.Exec(ctx, stmt, vs...)

	endSpan(span, err)

	return err //nolint:wrapcheck
}

func (d *db) ExecCAS(ctx context.Context, stmt string, vs ...any) cql.CASScanner {
	ctx, span := d.f.startCall(ctx, newStatement(methodExecCAS, stmt, vs))

	return &casScanner{CASScanner: d.db.ExecCAS(ctx, stmt, vs...), span: span}
}

func (d *db) QueryRow(ctx context.Context, stmt string, vs ...any) cql.Scanner {
	ctx, span := d.f.startCall(ctx, newStatement(methodQueryRow, stmt, vs))

	return &scanner{Scanner: d.db.QueryRow(ctx, stmt, vs...), span: span}
}

func (d *db) Query(ctx context.Context, stmt string, vs ...any) cql.Cursor {
	ctx, span := d.f.startCall(ctx, newStatement(methodQuery, stmt, vs))

	return &cursor{Cursor: d.db.Query(ctx, stmt, vs...), span: span}
}

func (d *db) Batch(ctx context.Context, bt cql.BatchType, opts ...cql.Option) cql.Batch {
	return &batch{ctx: ctx, db: d.db, f: d.f, batchType: bt, opts: opts}
}

type casScanner struct {
	cql.CASScanner

	span tracing.Span
}

func (s *casScanner) ScanCAS(vs ...any) (bool, error) {
	applied, err := s.CASScanner.ScanCAS(vs...)

	endCAS(s.span, applied, err)

	return applied, err //nolint:wrapcheck
}

type scanner struct {
	cql.Scanner

	span tracing.Span
}

func (s *scanner) Scan(vs ...any) error {
	err := s.Scanner.Scan(vs...)

	if errors.Is(err, cql.ErrNoRows) {
		endSpan(s.span, nil)
	} else {
		endSpan(s.span, err)
	}

	return err //nolint:wrapcheck
}

// cursor ends the span on Close: a CQL cursor only reports the query error
// once it is closed.
type cursor struct {
	cql.Cursor

	span tracing.Span
	rows int
}

func (c *cursor) Scan(vs ...any) bool {
	ok := c.Cursor.Scan(vs...)

	if ok {
		c.rows++
	}

	return ok
}

func (c *cursor) Close() error {
	err := c.Cursor.Close()

	c.span.SetAttributes(record.Int(attrReturnedRows, c.rows))
	endSpan(c.span, err)

	return err //nolint:wrapcheck
}
