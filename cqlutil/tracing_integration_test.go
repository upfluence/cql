package cqlutil_test

import (
	"cmp"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/cql"
	"github.com/upfluence/cql/cqltest"
	"github.com/upfluence/cql/cqlutil"
	"github.com/upfluence/cql/internal/spantest"
	"github.com/upfluence/cql/x/migration"
)

// tracedCall is the part of a span which does not depend on the server.
type tracedCall struct {
	name   string
	sc     record.SpanContext
	parent record.SpanContext
	status record.Status
}

func tracedCalls(spans []record.Span) []tracedCall {
	calls := make([]tracedCall, len(spans))

	for i, s := range spans {
		calls[i] = tracedCall{
			name:   s.Name,
			sc:     s.SpanContext,
			parent: s.Parent,
			status: s.Status,
		}
	}

	return calls
}

func TestWithTracerIntegration(t *testing.T) {
	const (
		insertStmt  = "INSERT INTO traced(id) VALUES (?)"
		requestName = "cassandra.request"
	)

	cqltest.NewTestCase(
		cqltest.WithMigratorFunc(func(db cql.DB) migration.Migrator {
			return migration.NewMigrator(
				db,
				cqltest.StaticSource{
					MigrationUp:   "CREATE TABLE IF NOT EXISTS traced(id int PRIMARY KEY)",
					MigrationDown: "DROP TABLE traced",
				},
				migration.MigrationTable("tracing_integration_migrations"),
			)
		}),
	).Run(t, func(t *testing.T, _ cql.DB) {
		r := spantest.NewRecorder()

		db, err := cqlutil.Open(
			cqlutil.NoGossip,
			cqlutil.CassandraURL(cmp.Or(os.Getenv("CASSANDRA_IP"), "127.0.0.1")),
			cqlutil.Keyspace(os.Getenv("CASSANDRA_KEYSPACE")),
			cqlutil.WithTracer(r.Tracer),
		)

		require.NoError(t, err)
		require.NoError(t, db.Exec(t.Context(), insertStmt, 1))

		b := db.Batch(t.Context(), cql.LoggedBatch)

		b.Query(insertStmt, 2)
		b.Query(insertStmt, 3)

		require.NoError(t, b.Exec())

		var id int

		err = db.QueryRow(
			t.Context(),
			"SELECT id FROM traced WHERE id = ?",
			4,
		).Scan(&id)

		require.ErrorIs(t, err, cql.ErrNoRows)

		assert.ElementsMatch(
			t,
			[]tracedCall{
				{name: "INSERT", sc: spantest.SpanContext(1, 1)},
				{
					name:   requestName,
					sc:     spantest.SpanContext(1, 2),
					parent: spantest.SpanContext(1, 1),
				},
				{name: "BATCH", sc: spantest.SpanContext(2, 3)},
				{
					name:   requestName,
					sc:     spantest.SpanContext(2, 4),
					parent: spantest.SpanContext(2, 3),
				},
				{name: "SELECT", sc: spantest.SpanContext(3, 5)},
				{
					name:   requestName,
					sc:     spantest.SpanContext(3, 6),
					parent: spantest.SpanContext(3, 5),
				},
			},
			tracedCalls(r.Spans()),
		)
	})
}
