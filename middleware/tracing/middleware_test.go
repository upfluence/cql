package tracing

import (
	"context"
	"net"
	"testing"
	"time"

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

// fakeDB returns itself as the result of every call. It keeps the queries of
// its batches and the spans carried by the contexts it gets.
type fakeDB struct {
	err     error
	applied bool
	rows    int

	parents   []record.SpanContext
	batchType cql.BatchType
	batchOpts []cql.Option
	queries   []batchQuery
}

func (db *fakeDB) observe(ctx context.Context) *fakeDB {
	db.parents = append(db.parents, tracing.SpanContextFromContext(ctx))

	return db
}

func (db *fakeDB) Exec(ctx context.Context, _ string, _ ...any) error {
	return db.observe(ctx).err
}

func (db *fakeDB) ExecCAS(ctx context.Context, _ string, _ ...any) cql.CASScanner {
	return fakeResult{db.observe(ctx)}
}

func (db *fakeDB) QueryRow(ctx context.Context, _ string, _ ...any) cql.Scanner {
	return fakeResult{db.observe(ctx)}
}

func (db *fakeDB) Query(ctx context.Context, _ string, _ ...any) cql.Cursor {
	return fakeCursor{db.observe(ctx)}
}

func (db *fakeDB) Batch(ctx context.Context, bt cql.BatchType, opts ...cql.Option) cql.Batch {
	db.batchType = bt
	db.batchOpts = opts

	return fakeBatch{db.observe(ctx)}
}

type fakeResult struct{ db *fakeDB }

func (r fakeResult) Scan(...any) error { return r.db.err }

func (r fakeResult) ScanCAS(...any) (bool, error) { return r.db.applied, r.db.err }

type fakeCursor struct{ db *fakeDB }

func (c fakeCursor) Close() error { return c.db.err }

func (c fakeCursor) Scan(...any) bool {
	c.db.rows--

	return c.db.rows >= 0
}

type fakeBatch struct{ db *fakeDB }

func (b fakeBatch) Query(stmt string, vs ...any) {
	b.db.queries = append(b.db.queries, batchQuery{stmt: stmt, vs: vs})
}

func (b fakeBatch) Exec() error { return b.db.err }

func (b fakeBatch) ExecCAS() (bool, cql.Cursor, error) {
	return b.db.applied, nil, b.db.err
}

// childSpan returns the first span started from a context carrying
// spantest.RemoteParent.
func childSpan(name string, attrs []record.Attribute, opts ...spantest.SpanOption) record.Span {
	return spantest.Span(
		name,
		spantest.SpanContext(42, 1),
		append(
			[]spantest.SpanOption{
				spantest.WithKind(record.KindClient),
				spantest.WithParent(spantest.RemoteParent),
				spantest.WithAttributes(record.String("db.system.name", "cassandra")),
				spantest.WithAttributes(attrs...),
			},
			opts...,
		)...,
	)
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

func fooBatch(ctx context.Context, db cql.DB) cql.Batch {
	b := db.Batch(
		ctx,
		cql.UnloggedBatch,
		cql.NamedQuery("save_foo"),
		cql.WithConsistency(cql.One),
	)

	b.Query(insertQuery, 1)
	b.Query(updateQuery, 2, 3, 4)
	b.Query(insertQuery, 5)

	return b
}

func TestMiddleware(t *testing.T) {
	var (
		errExec = errors.Wrap(testError{}, "exec")

		execCASAttributes = []record.Attribute{
			record.String("cql.method", "exec_cas"),
			record.String("db.operation.name", "UPDATE"),
			record.String("db.query.text", updateQuery),
		}
		queryRowAttributes = []record.Attribute{
			record.String("cql.method", "query_row"),
			record.String("db.operation.name", "SELECT"),
			record.String("db.query.text", selectQuery),
		}
		batchAttributes = func(method string) []record.Attribute {
			return []record.Attribute{
				record.String("cql.method", method),
				record.String("db.operation.name", "BATCH"),
				record.String("db.query.summary", "save_foo"),
				record.String("db.query.text", insertQuery+"; "+updateQuery),
				record.Int("db.operation.batch.size", 3),
				record.String("cassandra.consistency.level", "one"),
			}
		}
	)

	for _, tt := range []struct {
		name string

		haveDB   fakeDB
		haveOpts []Option
		haveCall func(context.Context, cql.DB) error

		assertErr errtest.ErrorAssertion
		want      record.Span
	}{
		{
			name:      "exec error",
			haveDB:    fakeDB{err: errExec},
			haveCall:  exec(insertQuery, 42),
			assertErr: errtest.ErrorEqual(errExec),
			want: childSpan(
				"INSERT",
				[]record.Attribute{
					record.String("cql.method", "exec"),
					record.String("db.operation.name", "INSERT"),
					record.String("db.query.text", insertQuery),
				},
				spantest.WithError(errExec),
			),
		},
		{
			name:      "unknown statement named after the method",
			haveCall:  exec(createQuery),
			assertErr: errtest.NoError(),
			want: childSpan(
				"exec",
				[]record.Attribute{
					record.String("cql.method", "exec"),
					record.String("db.query.text", createQuery),
				},
			),
		},
		{
			name: "factory options",
			haveOpts: []Option{
				WithSpanNameFormatter(
					func(m, q string) string { return m + ": " + q },
				),
				WithAttributes(record.String("db.namespace", "ks")),
				WithoutQueryText(),
			},
			haveCall:  exec(createQuery, cql.NamedQuery("create_foo")),
			assertErr: errtest.NoError(),
			want: childSpan(
				"exec: "+createQuery,
				[]record.Attribute{
					record.String("cql.method", "exec"),
					record.String("db.query.summary", "create_foo"),
					record.String("db.namespace", "ks"),
				},
			),
		},
		{
			name:      "exec cas not applied",
			haveCall:  execCAS,
			assertErr: errtest.NoError(),
			want: childSpan(
				"UPDATE",
				execCASAttributes,
				spantest.WithAttributes(record.Bool("cql.applied", false)),
			),
		},
		{
			name:      "exec cas error",
			haveDB:    fakeDB{err: testError{}},
			haveCall:  execCAS,
			assertErr: errtest.ErrorEqual(testError{}),
			want: childSpan(
				"UPDATE",
				execCASAttributes,
				spantest.WithError(testError{}),
			),
		},
		{
			name:      "query row without rows",
			haveDB:    fakeDB{err: cql.ErrNoRows},
			haveCall:  queryRow,
			assertErr: errtest.ErrorEqual(cql.ErrNoRows),
			want:      childSpan("SELECT", queryRowAttributes),
		},
		{
			name:      "query row error",
			haveDB:    fakeDB{err: testError{}},
			haveCall:  queryRow,
			assertErr: errtest.ErrorEqual(testError{}),
			want: childSpan(
				"SELECT",
				queryRowAttributes,
				spantest.WithError(testError{}),
			),
		},
		{
			name:      "query error",
			haveDB:    fakeDB{rows: 2, err: testError{}},
			haveCall:  query,
			assertErr: errtest.ErrorEqual(testError{}),
			want: childSpan(
				"SELECT",
				[]record.Attribute{
					record.String("cql.method", "query"),
					record.String("db.operation.name", "SELECT"),
					record.String("db.query.text", selectQuery),
					record.Int("db.response.returned_rows", 2),
				},
				spantest.WithError(testError{}),
			),
		},
		{
			name:   "batch error",
			haveDB: fakeDB{err: testError{}},
			haveCall: func(ctx context.Context, db cql.DB) error {
				return fooBatch(ctx, db).Exec()
			},
			assertErr: errtest.ErrorEqual(testError{}),
			want: childSpan(
				"save_foo",
				batchAttributes("batch_exec"),
				spantest.WithError(testError{}),
			),
		},
		{
			name:   "batch cas applied",
			haveDB: fakeDB{applied: true},
			haveCall: func(ctx context.Context, db cql.DB) error {
				_, _, err := fooBatch(ctx, db).ExecCAS()

				return err
			},
			assertErr: errtest.NoError(),
			want: childSpan(
				"save_foo",
				batchAttributes("batch_exec_cas"),
				spantest.WithAttributes(record.Bool("cql.applied", true)),
			),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := spantest.NewRecorder()

			err := tt.haveCall(
				spantest.WithRemoteParent(t.Context()),
				NewFactory(r.Tracer, tt.haveOpts...).Wrap(&tt.haveDB),
			)

			tt.assertErr.Assert(t, err)
			assert.Equal(t, []record.Span{tt.want}, r.Spans())

			// The driver hands the context to the observers.
			assert.Equal(
				t,
				[]record.SpanContext{tt.want.SpanContext},
				tt.haveDB.parents,
			)
		})
	}
}

func TestBatchForwarded(t *testing.T) {
	var rawDB fakeDB

	db := NewFactory(spantest.NewRecorder().Tracer).Wrap(&rawDB)
	err := fooBatch(spantest.WithRemoteParent(t.Context()), db).Exec()

	require.NoError(t, err)
	assert.Equal(
		t,
		fakeDB{
			parents:   []record.SpanContext{spantest.SpanContext(42, 1)},
			batchType: cql.UnloggedBatch,
			batchOpts: []cql.Option{
				cql.NamedQuery("save_foo"),
				cql.WithConsistency(cql.One),
			},
			queries: []batchQuery{
				{stmt: insertQuery, vs: []any{1}},
				{stmt: updateQuery, vs: []any{2, 3, 4}},
				{stmt: insertQuery, vs: []any{5}},
			},
		},
		rawDB,
	)
}

func TestObserver(t *testing.T) {
	host, err := gocqldriver.NewHostInfoFromAddrPort(net.IPv4(10, 0, 0, 1), 9042)

	require.NoError(t, err)

	var (
		start = spantest.T0.Add(-time.Second)

		retry = gocqldriver.ObservedQuery{
			Keyspace: "ks",
			Host:     host,
			Rows:     3,
			Attempt:  1,
			Err:      testError{},
			Start:    start,
			End:      spantest.T0,
		}
		batch = gocqldriver.ObservedBatch{
			Keyspace: "ks",
			Host:     host,
			Start:    start,
			End:      spantest.T0,
		}
		hostAttributes = []record.Attribute{
			record.String("db.namespace", "ks"),
			record.String("network.peer.address", "10.0.0.1"),
			record.Int("network.peer.port", 9042),
		}
	)

	for _, tt := range []struct {
		name        string
		haveObserve func(context.Context, *Factory)
		wantSpans   []record.Span
	}{
		{
			name: "failed retry of a statement",
			haveObserve: func(ctx context.Context, f *Factory) {
				f.ObserveQuery(spantest.WithRemoteParent(ctx), retry)
			},
			wantSpans: []record.Span{
				childSpan(
					"cassandra.request",
					hostAttributes,
					spantest.WithStartTime(start),
					spantest.WithAttributes(
						record.Int("cassandra.request.resend_count", 1),
						record.Int("db.response.returned_rows", 3),
					),
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name: "batch",
			haveObserve: func(ctx context.Context, f *Factory) {
				f.ObserveBatch(spantest.WithRemoteParent(ctx), batch)
			},
			wantSpans: []record.Span{
				childSpan(
					"cassandra.request",
					hostAttributes,
					spantest.WithStartTime(start),
				),
			},
		},
		{
			name: "without a parent span",
			haveObserve: func(ctx context.Context, f *Factory) {
				f.ObserveQuery(ctx, retry)
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := spantest.NewRecorder()

			tt.haveObserve(t.Context(), NewFactory(r.Tracer))

			assert.Equal(t, tt.wantSpans, r.Spans())
		})
	}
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
