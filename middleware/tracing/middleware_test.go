package tracing

import (
	"context"
	"testing"

	gocqldriver "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/errors"
	"github.com/upfluence/errors/errtest"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/cql"
	"github.com/upfluence/cql/backend/gocql"
	"github.com/upfluence/cql/internal/spantest"
)

const (
	createQuery = "CREATE TABLE foo (bar int PRIMARY KEY)"
	insertQuery = "INSERT INTO foo(bar) VALUES (?)"
	selectQuery = "SELECT bar FROM foo WHERE id = ?"
	updateQuery = "UPDATE foo SET bar = ? WHERE id = ? IF bar = ?"
)

type testError struct{}

func (testError) Error() string { return "boom" }

// fakeDB returns err from every call, once its result is consumed, and
// keeps the spans carried by the contexts it gets.
type fakeDB struct {
	err     error
	applied bool
	rows    int

	parents []record.SpanContext
	batches []*fakeBatch
}

func (db *fakeDB) observe(ctx context.Context) {
	db.parents = append(db.parents, tracing.SpanContextFromContext(ctx))
}

func (db *fakeDB) Exec(ctx context.Context, _ string, _ ...any) error {
	db.observe(ctx)

	return db.err
}

func (db *fakeDB) ExecCAS(ctx context.Context, _ string, _ ...any) cql.CASScanner {
	db.observe(ctx)

	return &fakeResult{err: db.err, applied: db.applied}
}

func (db *fakeDB) QueryRow(ctx context.Context, _ string, _ ...any) cql.Scanner {
	db.observe(ctx)

	return &fakeResult{err: db.err}
}

func (db *fakeDB) Query(ctx context.Context, _ string, _ ...any) cql.Cursor {
	db.observe(ctx)

	return &fakeCursor{err: db.err, rows: db.rows}
}

func (db *fakeDB) Batch(ctx context.Context, bt cql.BatchType, opts ...cql.Option) cql.Batch {
	db.observe(ctx)

	b := &fakeBatch{db: db, batchType: bt, opts: opts}
	db.batches = append(db.batches, b)

	return b
}

type fakeResult struct {
	err     error
	applied bool
}

func (r *fakeResult) Scan(...any) error { return r.err }

func (r *fakeResult) ScanCAS(...any) (bool, error) { return r.applied, r.err }

type fakeCursor struct {
	err  error
	rows int
}

func (c *fakeCursor) Close() error { return c.err }

func (c *fakeCursor) Scan(...any) bool {
	if c.rows == 0 {
		return false
	}

	c.rows--

	return true
}

type fakeBatch struct {
	db *fakeDB

	batchType cql.BatchType
	opts      []cql.Option
	queries   []batchQuery
}

func (b *fakeBatch) Query(stmt string, vs ...any) {
	b.queries = append(b.queries, batchQuery{stmt: stmt, vs: vs})
}

func (b *fakeBatch) Exec() error { return b.db.err }

func (b *fakeBatch) ExecCAS() (bool, cql.Cursor, error) {
	return b.db.applied, &fakeCursor{}, b.db.err
}

func clientSpan(name string, attrs []record.Attribute, opts ...spantest.SpanOption) record.Span {
	return spantest.Span(
		name,
		spantest.SpanContext(1, 1),
		append(
			[]spantest.SpanOption{
				spantest.WithKind(record.KindClient),
				spantest.WithAttributes(record.String("db.system.name", "cassandra")),
				spantest.WithAttributes(attrs...),
			},
			opts...,
		)...,
	)
}

func statementSpan(method, op, query string, opts ...spantest.SpanOption) record.Span {
	return clientSpan(
		op,
		[]record.Attribute{
			record.String("cql.method", method),
			record.String("db.operation.name", op),
			record.String("db.query.text", query),
		},
		opts...,
	)
}

func batchSpan(method, query string, size int, opts ...spantest.SpanOption) record.Span {
	return statementSpan(
		method,
		"BATCH",
		query,
		append(
			[]spantest.SpanOption{
				spantest.WithAttributes(record.Int("db.operation.batch.size", size)),
			},
			opts...,
		)...,
	)
}

func applied(v bool) spantest.SpanOption {
	return spantest.WithAttributes(record.Bool("cql.applied", v))
}

func returnedRows(n int) spantest.SpanOption {
	return spantest.WithAttributes(record.Int("db.response.returned_rows", n))
}

func exec(stmt string, vs ...any) func(context.Context, cql.DB) error {
	return func(ctx context.Context, db cql.DB) error {
		return db.Exec(ctx, stmt, vs...)
	}
}

func execCAS(ctx context.Context, db cql.DB) error {
	_, err := db.ExecCAS(ctx, updateQuery, 1, 2, 3).ScanCAS()

	return err
}

func queryRow(ctx context.Context, db cql.DB) error {
	return db.QueryRow(ctx, selectQuery, 42).Scan()
}

func query(ctx context.Context, db cql.DB) error {
	cur := db.Query(ctx, selectQuery, 42)

	for cur.Scan() {
	}

	return cur.Close()
}

func fooBatch(ctx context.Context, db cql.DB, opts ...cql.Option) cql.Batch {
	b := db.Batch(ctx, cql.UnloggedBatch, opts...)

	b.Query(insertQuery, 1)
	b.Query(updateQuery, 2, 3, 4)
	b.Query(insertQuery, 5)

	return b
}

func batchExec(opts ...cql.Option) func(context.Context, cql.DB) error {
	return func(ctx context.Context, db cql.DB) error {
		return fooBatch(ctx, db, opts...).Exec()
	}
}

func batchExecCAS(ctx context.Context, db cql.DB) error {
	_, _, err := fooBatch(ctx, db).ExecCAS()

	return err
}

func TestMiddleware(t *testing.T) {
	const batchText = insertQuery + "; " + updateQuery

	errExec := errors.Wrap(testError{}, "exec")

	for _, tt := range []struct {
		name string

		haveDB   fakeDB
		haveOpts []Option
		haveCall func(context.Context, cql.DB) error

		assertErr errtest.ErrorAssertion
		wantSpans []record.Span
	}{
		{
			name:      "exec",
			haveCall:  exec(insertQuery, 42),
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				statementSpan("exec", "INSERT", insertQuery),
			},
		},
		{
			name:      "exec of an unknown statement named after the method",
			haveCall:  exec(createQuery),
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				clientSpan(
					"exec",
					[]record.Attribute{
						record.String("cql.method", "exec"),
						record.String("db.query.text", createQuery),
					},
				),
			},
		},
		{
			name:      "exec error",
			haveDB:    fakeDB{err: errExec},
			haveCall:  exec(insertQuery, 42),
			assertErr: errtest.ErrorEqual(errExec),
			wantSpans: []record.Span{
				statementSpan(
					"exec",
					"INSERT",
					insertQuery,
					spantest.WithError(errExec),
				),
			},
		},
		{
			name: "exec with options",
			haveCall: exec(
				insertQuery,
				42,
				cql.NamedQuery("insert_foo"),
				cql.WithConsistency(cql.LocalQuorum),
			),
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				clientSpan(
					"insert_foo",
					[]record.Attribute{
						record.String("cql.method", "exec"),
						record.String("db.operation.name", "INSERT"),
						record.String("db.query.summary", "insert_foo"),
						record.String("db.query.text", insertQuery),
						record.String("cassandra.consistency.level", "local_quorum"),
					},
				),
			},
		},
		{
			name:      "without query text",
			haveOpts:  []Option{WithoutQueryText()},
			haveCall:  exec(insertQuery, 42),
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				clientSpan(
					"INSERT",
					[]record.Attribute{
						record.String("cql.method", "exec"),
						record.String("db.operation.name", "INSERT"),
					},
				),
			},
		},
		{
			name: "custom name and attributes",
			haveOpts: []Option{
				WithSpanNameFormatter(
					func(m, q string) string { return m + ": " + q },
				),
				WithAttributes(record.String("db.namespace", "ks")),
			},
			haveCall:  exec(createQuery, cql.NamedQuery("ignored")),
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				clientSpan(
					"exec: "+createQuery,
					[]record.Attribute{
						record.String("cql.method", "exec"),
						record.String("db.query.summary", "ignored"),
						record.String("db.query.text", createQuery),
						record.String("db.namespace", "ks"),
					},
				),
			},
		},
		{
			name:      "exec cas applied",
			haveDB:    fakeDB{applied: true},
			haveCall:  execCAS,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				statementSpan("exec_cas", "UPDATE", updateQuery, applied(true)),
			},
		},
		{
			name:      "exec cas not applied",
			haveCall:  execCAS,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				statementSpan("exec_cas", "UPDATE", updateQuery, applied(false)),
			},
		},
		{
			name:      "exec cas error",
			haveDB:    fakeDB{err: testError{}},
			haveCall:  execCAS,
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				statementSpan(
					"exec_cas",
					"UPDATE",
					updateQuery,
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name:      "query row",
			haveCall:  queryRow,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				statementSpan("query_row", "SELECT", selectQuery),
			},
		},
		{
			name:      "query row without rows",
			haveDB:    fakeDB{err: cql.ErrNoRows},
			haveCall:  queryRow,
			assertErr: errtest.ErrorEqual(cql.ErrNoRows),
			wantSpans: []record.Span{
				statementSpan("query_row", "SELECT", selectQuery),
			},
		},
		{
			name:      "query row error",
			haveDB:    fakeDB{err: testError{}},
			haveCall:  queryRow,
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				statementSpan(
					"query_row",
					"SELECT",
					selectQuery,
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name:      "query",
			haveDB:    fakeDB{rows: 2},
			haveCall:  query,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				statementSpan("query", "SELECT", selectQuery, returnedRows(2)),
			},
		},
		{
			name:   "query not closed",
			haveDB: fakeDB{rows: 1},
			haveCall: func(ctx context.Context, db cql.DB) error {
				db.Query(ctx, selectQuery, 42).Scan()

				return nil
			},
			assertErr: errtest.NoError(),
		},
		{
			name:      "query error",
			haveDB:    fakeDB{rows: 1, err: testError{}},
			haveCall:  query,
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				statementSpan(
					"query",
					"SELECT",
					selectQuery,
					returnedRows(1),
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name:      "batch",
			haveCall:  batchExec(),
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{batchSpan("batch_exec", batchText, 3)},
		},
		{
			name: "batch with options",
			haveCall: batchExec(
				cql.NamedQuery("save_foo"),
				cql.WithConsistency(cql.One),
			),
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				clientSpan(
					"save_foo",
					[]record.Attribute{
						record.String("cql.method", "batch_exec"),
						record.String("db.operation.name", "BATCH"),
						record.String("db.query.summary", "save_foo"),
						record.String("db.query.text", batchText),
						record.Int("db.operation.batch.size", 3),
						record.String("cassandra.consistency.level", "one"),
					},
				),
			},
		},
		{
			name:      "batch error",
			haveDB:    fakeDB{err: testError{}},
			haveCall:  batchExec(),
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				batchSpan(
					"batch_exec",
					batchText,
					3,
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name:      "batch cas",
			haveDB:    fakeDB{applied: true},
			haveCall:  batchExecCAS,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				batchSpan("batch_exec_cas", batchText, 3, applied(true)),
			},
		},
		{
			name: "batch not executed",
			haveCall: func(ctx context.Context, db cql.DB) error {
				fooBatch(ctx, db)

				return nil
			},
			assertErr: errtest.NoError(),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := spantest.NewRecorder()

			err := tt.haveCall(
				t.Context(),
				NewFactory(r.Tracer, tt.haveOpts...).Wrap(&tt.haveDB),
			)

			tt.assertErr.Assert(t, err)
			assert.Equal(t, tt.wantSpans, r.Spans())
		})
	}
}

// The wrapped database has to get the context carrying the span: the spans
// of the requests are its children.
func TestContext(t *testing.T) {
	for _, tt := range []struct {
		name     string
		haveCall func(context.Context, cql.DB) error
	}{
		{name: "exec", haveCall: exec(insertQuery, 42)},
		{name: "exec cas", haveCall: execCAS},
		{name: "query row", haveCall: queryRow},
		{name: "query", haveCall: query},
		{name: "batch", haveCall: batchExec()},
		{name: "batch cas", haveCall: batchExecCAS},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				rawDB fakeDB

				db = NewFactory(spantest.NewRecorder().Tracer).Wrap(&rawDB)
			)

			err := tt.haveCall(spantest.WithRemoteParent(t.Context()), db)

			require.NoError(t, err)
			assert.Equal(
				t,
				[]record.SpanContext{spantest.SpanContext(42, 1)},
				rawDB.parents,
			)
		})
	}
}

func TestBatchForwarded(t *testing.T) {
	var (
		rawDB fakeDB

		db = NewFactory(spantest.NewRecorder().Tracer).Wrap(&rawDB)
	)

	require.NoError(t, batchExec(cql.WithConsistency(cql.One))(t.Context(), db))
	assert.Equal(
		t,
		[]*fakeBatch{
			{
				db:        &rawDB,
				batchType: cql.UnloggedBatch,
				opts:      []cql.Option{cql.WithConsistency(cql.One)},
				queries: []batchQuery{
					{stmt: insertQuery, vs: []any{1}},
					{stmt: updateQuery, vs: []any{2, 3, 4}},
					{stmt: insertQuery, vs: []any{5}},
				},
			},
		},
		rawDB.batches,
	)
}

func TestWrapNoop(t *testing.T) {
	var db cql.DB = &fakeDB{}

	assert.Same(t, db, NewFactory(nil).Wrap(db))
}

func TestGetSession(t *testing.T) {
	var (
		sess = &gocqldriver.Session{}
		db   = NewFactory(spantest.NewRecorder().Tracer).Wrap(gocql.NewDB(sess))
	)

	assert.Same(t, sess, gocql.GetSession(db))
}
