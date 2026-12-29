package cqlutil

import (
	"context"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/upfluence/tracing"

	"github.com/upfluence/cql/internal/spantest"
)

// fakeObserver counts its calls.
type fakeObserver struct{ queries, batches int }

func (o *fakeObserver) ObserveQuery(context.Context, gocql.ObservedQuery) { o.queries++ }
func (o *fakeObserver) ObserveBatch(context.Context, gocql.ObservedBatch) { o.batches++ }

func TestWithTracerObservers(t *testing.T) {
	for _, tt := range []struct {
		name        string
		haveOptions func(tracer, observer Option) []Option
		want        fakeObserver
	}{
		{
			name:        "no other observer",
			haveOptions: func(tracer, _ Option) []Option { return []Option{tracer} },
		},
		{
			name: "observer set before",
			haveOptions: func(tracer, observer Option) []Option {
				return []Option{observer, tracer}
			},
			want: fakeObserver{queries: 1, batches: 1},
		},
		{
			name: "observer set after",
			haveOptions: func(tracer, observer Option) []Option {
				return []Option{tracer, observer}
			},
			want: fakeObserver{queries: 1, batches: 1},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				b builder
				o fakeObserver

				r        = spantest.NewRecorder()
				ctx      = spantest.WithRemoteParent(t.Context())
				observer = WithCQLOption(
					func(cc *gocql.ClusterConfig) {
						cc.QueryObserver = &o
						cc.BatchObserver = &o
					},
				)
			)

			for _, opt := range tt.haveOptions(WithTracer(r.Tracer), observer) {
				opt(&b)
			}

			cc := b.clusterConfig()

			cc.QueryObserver.ObserveQuery(ctx, gocql.ObservedQuery{})
			assert.Len(t, r.Spans(), 1)

			cc.BatchObserver.ObserveBatch(ctx, gocql.ObservedBatch{})
			assert.Len(t, r.Spans(), 2)

			assert.Equal(t, tt.want, o)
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
