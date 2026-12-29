package tracing

import (
	"context"
	"strings"

	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/cql"
)

type batchQuery struct {
	stmt string
	vs   []any
}

// batch holds the queries until the batch is executed: the wrapped batch is
// bound to the context it is created with, which has to carry the span.
type batch struct {
	ctx context.Context //nolint:containedctx
	db  cql.DB
	f   *Factory

	batchType cql.BatchType
	opts      []cql.Option
	queries   []batchQuery
}

func (b *batch) Query(stmt string, vs ...any) {
	b.queries = append(b.queries, batchQuery{stmt: stmt, vs: vs})
}

func (b *batch) Exec() error {
	rawBatch, span := b.start(methodBatchExec)
	err := rawBatch.Exec()

	endSpan(span, err)

	return err //nolint:wrapcheck
}

func (b *batch) ExecCAS() (bool, cql.Cursor, error) {
	rawBatch, span := b.start(methodBatchExecCAS)
	applied, cur, err := rawBatch.ExecCAS()

	endCAS(span, applied, err)

	return applied, cur, err //nolint:wrapcheck
}

func (b *batch) start(method string) (cql.Batch, tracing.Span) {
	c := call{
		method:    method,
		operation: batchOperation,
		query:     b.queryText(),
		attrs:     []record.Attribute{record.Int(attrBatchSize, len(b.queries))},
	}

	for _, opt := range b.opts {
		c.apply(opt)
	}

	ctx, span := b.f.startCall(b.ctx, c)
	rawBatch := b.db.Batch(ctx, b.batchType, b.opts...)

	for _, q := range b.queries {
		rawBatch.Query(q.stmt, q.vs...)
	}

	return rawBatch, span
}

// queryText joins the distinct statements, in the order they were added.
func (b *batch) queryText() string {
	var (
		stmts []string
		seen  = make(map[string]struct{})
	)

	for _, q := range b.queries {
		if _, ok := seen[q.stmt]; ok {
			continue
		}

		seen[q.stmt] = struct{}{}
		stmts = append(stmts, q.stmt)
	}

	return strings.Join(stmts, "; ")
}
