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

// spanPaths returns the name of each span, prefixed by the one of its parent.
func spanPaths(spans []record.Span) []string {
	var (
		names = make(map[record.SpanID]string, len(spans))
		paths = make([]string, len(spans))
	)

	for _, s := range spans {
		names[s.SpanContext.SpanID] = s.Name
	}

	for i, s := range spans {
		paths[i] = names[s.Parent.SpanID] + "/" + s.Name
	}

	return paths
}

func TestWithTracerIntegration(t *testing.T) {
	const insertStmt = "INSERT INTO traced(id) VALUES (?)"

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

		require.NoError(t, b.Exec())

		assert.ElementsMatch(
			t,
			[]string{
				"/INSERT",
				"INSERT/cassandra.request",
				"/BATCH",
				"BATCH/cassandra.request",
			},
			spanPaths(r.Spans()),
		)
	})
}
