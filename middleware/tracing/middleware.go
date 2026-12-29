// Package tracing creates a client span for each CQL statement and batch.
//
// The spans follow the OpenTelemetry database conventions: db.system.name,
// db.operation.name and db.query.text. The query text holds the
// placeholders, never the arguments. cql.method holds the name of the
// matching instrument of the stats middleware, e.g. exec or query_row.
//
// The span of a statement lasts until its result is consumed: the first Scan
// of QueryRow, the first ScanCAS of ExecCAS and the Close of the cursor of
// Query. The span of a batch only covers its execution, not the time spent
// adding its queries.
//
// Errors set error.type to the same value as the status label of the stats
// middleware. cql.ErrNoRows returned by the scanner of QueryRow is a regular
// result, not an error, and so is a compare-and-set which is not applied: it
// is recorded as cql.applied.
//
// The requests sent to the nodes show when the Factory is also set as the
// observer of the queries and the batches of the driver, as
// cqlutil.WithTracer does:
//
//	SELECT                    the statement, as seen by the caller
//	├── cassandra.request     the first page
//	└── cassandra.request     the second page, or another attempt
//
// They tell apart the time spent in Cassandra from the time spent consuming
// the rows, and which node was slow.
package tracing

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/upfluence/errors"
	errstats "github.com/upfluence/errors/stats"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/cql"
)

const (
	systemName = "cassandra"

	attrSystemName    = "db.system.name"
	attrOperationName = "db.operation.name"
	attrQueryText     = "db.query.text"
	attrQuerySummary  = "db.query.summary"
	attrBatchSize     = "db.operation.batch.size"
	attrReturnedRows  = "db.response.returned_rows"
	attrConsistency   = "cassandra.consistency.level"
	attrMethod        = "cql.method"
	attrApplied       = "cql.applied"
	attrErrorType     = "error.type"
	attrExceptionType = "exception.type"
	attrNamespace     = "db.namespace"
	attrPeerAddress   = "network.peer.address"
	attrPeerPort      = "network.peer.port"
	attrResendCount   = "cassandra.request.resend_count"

	// The methods match the instrument names of the stats middleware.
	methodExec         = "exec"
	methodExecCAS      = "exec_cas"
	methodQuery        = "query"
	methodQueryRow     = "query_row"
	methodBatchExec    = "batch_exec"
	methodBatchExecCAS = "batch_exec_cas"

	batchOperation = "BATCH"

	requestSpanName = "cassandra.request"
)

type config struct {
	nameFn      func(string, string) string
	attrs       []record.Attribute
	noQueryText bool
}

// Option configures the factory.
type Option func(*config)

// WithAttributes adds attrs to all the spans, e.g. db.namespace.
func WithAttributes(attrs ...record.Attribute) Option {
	return func(cfg *config) { cfg.attrs = append(cfg.attrs, attrs...) }
}

// WithSpanNameFormatter sets the function naming the spans of the statements
// and the batches from the method and the query, the distinct queries joined
// by "; " for a batch. Default is the cql.NamedQuery given to the call, then
// the operation name, e.g. SELECT or BATCH, then the method when the
// operation is not known. The name must have a low cardinality.
func WithSpanNameFormatter(fn func(string, string) string) Option {
	return func(cfg *config) { cfg.nameFn = fn }
}

// WithoutQueryText disables the db.query.text attribute.
func WithoutQueryText() Option {
	return func(cfg *config) { cfg.noQueryText = true }
}

var (
	_ cql.MiddlewareFactory = (*Factory)(nil)
	_ gocql.QueryObserver   = (*Factory)(nil)
	_ gocql.BatchObserver   = (*Factory)(nil)
)

// Factory wraps the databases and observes the driver to create the spans.
type Factory struct {
	tracer tracing.Tracer
	cfg    config
}

// NewFactory returns a factory creating the spans with tracer. When tracer
// is nil or tracing.NoopTracer, the databases are left unwrapped.
func NewFactory(tracer tracing.Tracer, opts ...Option) *Factory {
	var cfg config

	if tracer == nil {
		tracer = tracing.NoopTracer
	}

	for _, opt := range opts {
		opt(&cfg)
	}

	return &Factory{tracer: tracer, cfg: cfg}
}

// Wrap returns a database creating a span for each statement and batch.
func (f *Factory) Wrap(rawDB cql.DB) cql.DB {
	if f.tracer == tracing.NoopTracer {
		return rawDB
	}

	return &db{db: rawDB, f: f}
}

// ObserveQuery creates the span of a request sent to a node for a statement:
// one per page and per attempt. Only the requests whose context carries a
// span are traced, the driver also runs queries of its own.
func (f *Factory) ObserveQuery(ctx context.Context, q gocql.ObservedQuery) {
	f.observe(
		ctx,
		request{
			keyspace: q.Keyspace,
			host:     q.Host,
			attempt:  q.Attempt,
			start:    q.Start,
			end:      q.End,
			err:      q.Err,
		},
		record.Int(attrReturnedRows, q.Rows),
	)
}

// ObserveBatch creates the span of a request sent to a node for a batch, as
// ObserveQuery does for a statement.
func (f *Factory) ObserveBatch(ctx context.Context, b gocql.ObservedBatch) {
	f.observe(
		ctx,
		request{
			keyspace: b.Keyspace,
			host:     b.Host,
			attempt:  b.Attempt,
			start:    b.Start,
			end:      b.End,
			err:      b.Err,
		},
	)
}

type request struct {
	keyspace string
	host     *gocql.HostInfo
	attempt  int

	start time.Time
	end   time.Time
	err   error
}

func (r request) attributes() []record.Attribute {
	var attrs []record.Attribute

	if r.keyspace != "" {
		attrs = append(attrs, record.String(attrNamespace, r.keyspace))
	}

	if r.host != nil {
		attrs = append(
			attrs,
			record.Stringer(attrPeerAddress, r.host.ConnectAddress()),
			record.Int(attrPeerPort, r.host.Port()),
		)
	}

	if r.attempt > 0 {
		attrs = append(attrs, record.Int(attrResendCount, r.attempt))
	}

	return attrs
}

func (f *Factory) observe(ctx context.Context, r request, attrs ...record.Attribute) {
	if !tracing.SpanContextFromContext(ctx).IsValid() {
		return
	}

	_, span := f.start(
		ctx,
		requestSpanName,
		append(r.attributes(), attrs...),
		tracing.WithStartTime(r.start),
	)

	endSpan(span, r.err, tracing.WithEndTime(r.end))
}

// call describes a statement or a batch.
type call struct {
	method    string
	operation string
	query     string
	summary   string
	attrs     []record.Attribute
}

func newStatement(method, stmt string, vs []any) call {
	c := call{method: method, operation: operationName(stmt), query: stmt}

	for _, v := range vs {
		if opt, ok := v.(cql.Option); ok {
			c.apply(opt)
		}
	}

	return c
}

func (c *call) apply(opt cql.Option) {
	switch o := opt.(type) {
	case cql.NamedQuery:
		c.summary = string(o)
	case cql.WithConsistency:
		c.attrs = append(
			c.attrs,
			record.String(
				attrConsistency,
				strings.ToLower(gocql.Consistency(o).String()),
			),
		)
	}
}

func (f *Factory) startCall(ctx context.Context, c call) (context.Context, tracing.Span) {
	attrs := []record.Attribute{record.String(attrMethod, c.method)}

	if c.operation != "" {
		attrs = append(attrs, record.String(attrOperationName, c.operation))
	}

	if c.summary != "" {
		attrs = append(attrs, record.String(attrQuerySummary, c.summary))
	}

	if !f.cfg.noQueryText {
		attrs = append(attrs, record.String(attrQueryText, c.query))
	}

	return f.start(ctx, f.spanName(c), append(attrs, c.attrs...))
}

func (f *Factory) spanName(c call) string {
	switch {
	case f.cfg.nameFn != nil:
		return f.cfg.nameFn(c.method, c.query)
	case c.summary != "":
		return c.summary
	case c.operation != "":
		return c.operation
	}

	return c.method
}

// start starts a client span with db.system.name followed by attrs and the
// attributes of the config.
func (f *Factory) start(ctx context.Context, name string, attrs []record.Attribute, opts ...tracing.SpanOption) (context.Context, tracing.Span) {
	all := make([]record.Attribute, 0, len(attrs)+len(f.cfg.attrs)+1)

	all = append(all, record.String(attrSystemName, systemName))
	all = append(all, attrs...)
	all = append(all, f.cfg.attrs...)

	return f.tracer.Start(
		ctx,
		name,
		append(
			opts,
			tracing.WithKind(record.KindClient),
			tracing.WithAttributes(all...),
		)...,
	)
}

// operationName returns the operation of the DML statements and an empty
// string for the other ones.
func operationName(stmt string) string {
	word := strings.TrimLeftFunc(
		stmt,
		func(r rune) bool { return !unicode.IsLetter(r) },
	)

	if end := strings.IndexFunc(word, unicode.IsSpace); end != -1 {
		word = word[:end]
	}

	switch op := strings.ToUpper(word); op {
	case "SELECT", "INSERT", "UPDATE", "DELETE":
		return op
	}

	return ""
}

// endSpan records err, if any, on the span and ends it. The span ignores
// the calls once ended, so endSpan can be called more than once.
func endSpan(span tracing.Span, err error, opts ...tracing.EndOption) {
	if err != nil && span.IsRecording() {
		span.RecordError(
			err,
			record.String(attrExceptionType, fmt.Sprintf("%T", errors.Cause(err))),
		)

		span.SetAttributes(record.String(attrErrorType, errstats.GetStatus(err)))
		span.SetStatus(record.StatusError, err.Error())
	}

	span.End(opts...)
}

// endCAS ends the span of a compare-and-set, whose outcome is only known
// when it did not fail.
func endCAS(span tracing.Span, applied bool, err error) {
	if err == nil {
		span.SetAttributes(record.Bool(attrApplied, applied))
	}

	endSpan(span, err)
}
