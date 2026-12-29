package tracing

import (
	"context"
	"net"
	"testing"
	"time"

	gocqldriver "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/cql/internal/spantest"
)

func requestSpan(attrs []record.Attribute, opts ...spantest.SpanOption) record.Span {
	return spantest.Span(
		"cassandra.request",
		spantest.SpanContext(42, 1),
		append(
			[]spantest.SpanOption{
				spantest.WithKind(record.KindClient),
				spantest.WithParent(spantest.RemoteParent),
				spantest.WithStartTime(spantest.T0.Add(-time.Second)),
				spantest.WithAttributes(
					record.String("db.system.name", "cassandra"),
					record.String("db.namespace", "ks"),
					record.String("network.peer.address", "10.0.0.1"),
					record.Int("network.peer.port", 9042),
				),
				spantest.WithAttributes(attrs...),
			},
			opts...,
		)...,
	)
}

func TestObserver(t *testing.T) {
	host, err := gocqldriver.NewHostInfoFromAddrPort(net.IPv4(10, 0, 0, 1), 9042)

	require.NoError(t, err)

	start := spantest.T0.Add(-time.Second)

	for _, tt := range []struct {
		name        string
		haveContext func(context.Context) context.Context
		haveObserve func(context.Context, *Factory)
		wantSpans   []record.Span
	}{
		{
			name:        "statement request",
			haveContext: spantest.WithRemoteParent,
			haveObserve: func(ctx context.Context, f *Factory) {
				f.ObserveQuery(
					ctx,
					gocqldriver.ObservedQuery{
						Keyspace: "ks",
						Host:     host,
						Rows:     3,
						Start:    start,
						End:      spantest.T0,
					},
				)
			},
			wantSpans: []record.Span{
				requestSpan(
					[]record.Attribute{record.Int("db.response.returned_rows", 3)},
				),
			},
		},
		{
			name:        "failed retry",
			haveContext: spantest.WithRemoteParent,
			haveObserve: func(ctx context.Context, f *Factory) {
				f.ObserveQuery(
					ctx,
					gocqldriver.ObservedQuery{
						Keyspace: "ks",
						Host:     host,
						Attempt:  1,
						Err:      testError{},
						Start:    start,
						End:      spantest.T0,
					},
				)
			},
			wantSpans: []record.Span{
				requestSpan(
					[]record.Attribute{
						record.Int("cassandra.request.resend_count", 1),
						record.Int("db.response.returned_rows", 0),
					},
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name:        "batch request",
			haveContext: spantest.WithRemoteParent,
			haveObserve: func(ctx context.Context, f *Factory) {
				f.ObserveBatch(
					ctx,
					gocqldriver.ObservedBatch{
						Keyspace: "ks",
						Host:     host,
						Start:    start,
						End:      spantest.T0,
					},
				)
			},
			wantSpans: []record.Span{requestSpan(nil)},
		},
		{
			name: "without a parent span",
			haveContext: func(ctx context.Context) context.Context {
				return ctx
			},
			haveObserve: func(ctx context.Context, f *Factory) {
				f.ObserveQuery(ctx, gocqldriver.ObservedQuery{Host: host})
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := spantest.NewRecorder()

			tt.haveObserve(tt.haveContext(t.Context()), NewFactory(r.Tracer))

			assert.Equal(t, tt.wantSpans, r.Spans())
		})
	}
}
