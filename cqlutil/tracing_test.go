package cqlutil

import (
	"context"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/cql/internal/spantest"
)

type fakeObserver struct {
	queries []gocql.ObservedQuery
	batches []gocql.ObservedBatch
}

func (o *fakeObserver) ObserveQuery(_ context.Context, q gocql.ObservedQuery) {
	o.queries = append(o.queries, q)
}

func (o *fakeObserver) ObserveBatch(_ context.Context, b gocql.ObservedBatch) {
	o.batches = append(o.batches, b)
}

func withObserver(o *fakeObserver) Option {
	return WithCQLOption(
		func(cc *gocql.ClusterConfig) {
			cc.QueryObserver = o
			cc.BatchObserver = o
		},
	)
}

func requestSpan(span uint64, attrs ...record.Attribute) record.Span {
	return spantest.Span(
		"cassandra.request",
		spantest.SpanContext(42, span),
		spantest.WithKind(record.KindClient),
		spantest.WithParent(spantest.RemoteParent),
		spantest.WithAttributes(record.String("db.system.name", "cassandra")),
		spantest.WithAttributes(attrs...),
	)
}

func TestWithTracerObservers(t *testing.T) {
	var (
		query = gocql.ObservedQuery{Start: spantest.T0, End: spantest.T0}
		batch = gocql.ObservedBatch{Start: spantest.T0, End: spantest.T0}

		observed = fakeObserver{
			queries: []gocql.ObservedQuery{query},
			batches: []gocql.ObservedBatch{batch},
		}
	)

	for _, tt := range []struct {
		name        string
		haveOptions func(tracer, observer Option) []Option
		want        fakeObserver
	}{
		{
			name: "no other observer",
			haveOptions: func(tracer, _ Option) []Option {
				return []Option{tracer}
			},
		},
		{
			name: "observer set before",
			haveOptions: func(tracer, observer Option) []Option {
				return []Option{observer, tracer}
			},
			want: observed,
		},
		{
			name: "observer set after",
			haveOptions: func(tracer, observer Option) []Option {
				return []Option{tracer, observer}
			},
			want: observed,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				b builder
				o fakeObserver

				r   = spantest.NewRecorder()
				ctx = spantest.WithRemoteParent(t.Context())
			)

			for _, opt := range tt.haveOptions(WithTracer(r.Tracer), withObserver(&o)) {
				opt(&b)
			}

			cc := b.clusterConfig()

			cc.QueryObserver.ObserveQuery(ctx, query)
			cc.BatchObserver.ObserveBatch(ctx, batch)

			assert.Equal(t, tt.want, o)
			assert.Equal(
				t,
				[]record.Span{
					requestSpan(1, record.Int("db.response.returned_rows", 0)),
					requestSpan(2),
				},
				r.Spans(),
			)
		})
	}
}

func TestWithNoopTracer(t *testing.T) {
	for _, tt := range []struct {
		name       string
		haveTracer tracing.Tracer
	}{
		{name: "nil tracer"},
		{name: "noop tracer", haveTracer: tracing.NoopTracer},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var b builder

			WithTracer(tt.haveTracer)(&b)

			assert.Equal(t, builder{}, b)
		})
	}
}
