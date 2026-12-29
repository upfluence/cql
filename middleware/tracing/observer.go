package tracing

import (
	"context"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
)

const (
	requestSpanName = "cassandra.request"

	attrNamespace   = "db.namespace"
	attrPeerAddress = "network.peer.address"
	attrPeerPort    = "network.peer.port"
	attrResendCount = "cassandra.request.resend_count"
)

var (
	_ gocql.QueryObserver = (*Factory)(nil)
	_ gocql.BatchObserver = (*Factory)(nil)
)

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
