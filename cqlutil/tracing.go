package cqlutil

import (
	"context"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/upfluence/tracing"

	ttracing "github.com/upfluence/cql/middleware/tracing"
)

// WithTracer traces the statements and the batches of the database, along
// with the requests they send to the nodes, with tracer. The observers set
// with WithCQLOption are still called. A nil tracer or tracing.NoopTracer
// leaves the database opened as without WithTracer.
func WithTracer(t tracing.Tracer, opts ...ttracing.Option) Option {
	if t == nil || t == tracing.NoopTracer {
		return func(*builder) {}
	}

	f := ttracing.NewFactory(t, opts...)

	return func(b *builder) {
		b.middlewares = append(b.middlewares, f)
		b.observers = append(b.observers, f)
	}
}

type observer interface {
	gocql.QueryObserver
	gocql.BatchObserver
}

// addObserver sets o as an observer of cc, called after the one already set.
func addObserver(cc *gocql.ClusterConfig, o observer) {
	if cc.QueryObserver == nil {
		cc.QueryObserver = o
	} else {
		cc.QueryObserver = queryObservers{cc.QueryObserver, o}
	}

	if cc.BatchObserver == nil {
		cc.BatchObserver = o
	} else {
		cc.BatchObserver = batchObservers{cc.BatchObserver, o}
	}
}

type queryObservers []gocql.QueryObserver

func (os queryObservers) ObserveQuery(ctx context.Context, q gocql.ObservedQuery) {
	for _, o := range os {
		o.ObserveQuery(ctx, q)
	}
}

type batchObservers []gocql.BatchObserver

func (os batchObservers) ObserveBatch(ctx context.Context, b gocql.ObservedBatch) {
	for _, o := range os {
		o.ObserveBatch(ctx, b)
	}
}
