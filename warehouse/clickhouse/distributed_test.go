//go:build clickhouse_distributed

package clickhouse

import (
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/rudderlabs/rudder-server/config"
	backendconfig "github.com/rudderlabs/rudder-server/config/backend-config"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
	"github.com/stretchr/testify/require"
)

// Exercises the base table plus Distributed table layout against a real clickhouse cluster.
// Behind a build tag because it needs a cluster with zookeeper and a shard macro on each node:
//
//	docker compose up -d
//	go test -tags clickhouse_distributed ./warehouse/clickhouse/ -run TestDistributed -v
const (
	testNamespace = "rudderdb"
	testCluster   = "rudder_cluster"
	testUser      = "rudder"
	testPassword  = "rudder-password"
)

func testWarehouse(t *testing.T, host, port string) warehouseutils.Warehouse {
	t.Helper()
	return warehouseutils.Warehouse{
		Namespace: testNamespace,
		Destination: backendconfig.DestinationT{
			ID: "test-destination",
			Config: map[string]interface{}{
				"host":     host,
				"port":     port,
				"database": testNamespace,
				"user":     testUser,
				"password": testPassword,
				"cluster":  testCluster,
			},
		},
	}
}

func testHandle(t *testing.T, host, port string) *HandleT {
	t.Helper()

	ch := &HandleT{
		Namespace: testNamespace,
		Warehouse: testWarehouse(t, host, port),
	}
	db, err := Connect(ch.getConnectionCredentials(), true)
	require.NoError(t, err)
	require.NoError(t, db.Ping(), "cannot reach clickhouse at %s:%s", host, port)
	t.Cleanup(func() { _ = db.Close() })
	ch.Db = db
	return ch
}

// setup turns the distributed layout on through the config package rather than by assigning the
// package vars, so a config reload cannot quietly switch it back off mid-test.
func setup(t *testing.T) (host, port string) {
	t.Helper()

	host, port = os.Getenv("CH_TEST_HOST"), os.Getenv("CH_TEST_PORT")
	if host == "" || port == "" {
		t.Skip("set CH_TEST_HOST and CH_TEST_PORT to run against a local clickhouse cluster")
	}

	config.Set("Warehouse.clickhouse.enableDistributedTables", true)
	config.Set("Warehouse.clickhouse.shardMacroInReplicaPath", true)
	Init()

	require.True(t, enableDistributedTables, "enableDistributedTables did not pick up the config")
	require.True(t, shardMacroInReplicaPath, "shardMacroInReplicaPath did not pick up the config")
	return host, port
}

func engineOf(t *testing.T, db *sql.DB, table string) string {
	t.Helper()
	var engine string
	err := db.QueryRow(fmt.Sprintf(
		`SELECT engine FROM system.tables WHERE database = '%s' AND name = '%s'`,
		testNamespace, table,
	)).Scan(&engine)
	if err == sql.ErrNoRows {
		return ""
	}
	require.NoError(t, err)
	return engine
}

func hasColumn(t *testing.T, db *sql.DB, table, column string) bool {
	t.Helper()
	var n uint64
	require.NoError(t, db.QueryRow(fmt.Sprintf(
		`SELECT count() FROM system.columns WHERE database = '%s' AND table = '%s' AND name = '%s'`,
		testNamespace, table, column,
	)).Scan(&n))
	return n == 1
}

func TestDistributedCreateTable(t *testing.T) {
	host, port := setup(t)
	ch := testHandle(t, host, port)

	table := "if_imp"
	base := baseTablePrefix + table
	t.Cleanup(func() { _ = ch.DropTable(table) })

	require.NoError(t, ch.CreateTable(table, map[string]string{
		"id":          "string",
		"received_at": "datetime",
		"user_id":     "string",
		"event":       "string",
	}))

	// the event name is the Distributed table rudder inserts into, the base_ table is physical
	require.Equal(t, "Distributed", engineOf(t, ch.Db, table))
	require.Equal(t, "ReplicatedReplacingMergeTree", engineOf(t, ch.Db, base))

	// the Distributed table must point at the base table, and the zookeeper path must be
	// per-shard or every shard would replicate the same rows instead of holding its own slice
	var createBase, createDist string
	require.NoError(t, ch.Db.QueryRow(fmt.Sprintf(
		`SELECT create_table_query FROM system.tables WHERE database = '%s' AND name = '%s'`,
		testNamespace, base)).Scan(&createBase))
	require.NoError(t, ch.Db.QueryRow(fmt.Sprintf(
		`SELECT create_table_query FROM system.tables WHERE database = '%s' AND name = '%s'`,
		testNamespace, table)).Scan(&createDist))

	t.Logf("base:        %s", createBase)
	t.Logf("distributed: %s", createDist)

	require.Contains(t, createBase, "/clickhouse/rudder_cluster/tables/01/rudderdb/"+base)
	require.Contains(t, createDist, base)
	require.Contains(t, createDist, "cityHash64(id)")
}

func TestDistributedAddColumns(t *testing.T) {
	host, port := setup(t)
	ch := testHandle(t, host, port)

	table := "if_alter"
	base := baseTablePrefix + table
	t.Cleanup(func() { _ = ch.DropTable(table) })

	require.NoError(t, ch.CreateTable(table, map[string]string{
		"id":          "string",
		"received_at": "datetime",
	}))
	require.NoError(t, ch.AddColumns(table, []warehouseutils.ColumnInfo{
		{Name: "new_prop", Type: "string"},
		{Name: "new_count", Type: "int"},
	}))

	// both tables must gain the column: ON CLUSTER only alters the table it names
	for _, tbl := range []string{base, table} {
		require.True(t, hasColumn(t, ch.Db, tbl, "new_prop"), "new_prop missing on %s", tbl)
		require.True(t, hasColumn(t, ch.Db, tbl, "new_count"), "new_count missing on %s", tbl)
	}
}

func TestDistributedFetchSchemaHidesBaseTables(t *testing.T) {
	host, port := setup(t)
	ch := testHandle(t, host, port)

	table := "if_schema"
	t.Cleanup(func() { _ = ch.DropTable(table) })

	require.NoError(t, ch.CreateTable(table, map[string]string{
		"id":          "string",
		"received_at": "datetime",
	}))

	schema, _, err := ch.FetchSchema(testWarehouse(t, host, port))
	require.NoError(t, err)

	require.Contains(t, schema, table, "the Distributed table should be part of the schema")
	require.NotContains(t, schema, baseTablePrefix+table, "base tables must not surface as tables of their own")
	require.Contains(t, schema[table], "received_at")
}

// TestDistributedShardsRows proves the rows actually split across shards rather than all landing
// on one. Needs the second node exposed as well, since it counts the local base table per node.
func TestDistributedShardsRows(t *testing.T) {
	host, port := setup(t)
	port2 := os.Getenv("CH_TEST_PORT2")
	if port2 == "" {
		t.Skip("set CH_TEST_PORT2 to the second node to check shard distribution")
	}

	ch := testHandle(t, host, port)
	ch2 := testHandle(t, host, port2)

	table := "if_shard"
	base := baseTablePrefix + table
	t.Cleanup(func() { _ = ch.DropTable(table) })

	require.NoError(t, ch.CreateTable(table, map[string]string{
		"id":          "string",
		"received_at": "datetime",
	}))

	const rows = 500
	txn, err := ch.Db.Begin()
	require.NoError(t, err)
	stmt, err := txn.Prepare(fmt.Sprintf(
		`INSERT INTO %q.%q ("id", "received_at") VALUES (?, ?)`, testNamespace, table))
	require.NoError(t, err)
	for i := 0; i < rows; i++ {
		_, err = stmt.Exec(fmt.Sprintf("id-%d", i), time.Now().UTC())
		require.NoError(t, err)
	}
	require.NoError(t, txn.Commit())

	// give the distributed insert a moment to flush to both shards
	var total, onShard1, onShard2 uint64
	for i := 0; i < 30; i++ {
		onShard1 = countRows(t, ch.Db, base)
		onShard2 = countRows(t, ch2.Db, base)
		total = onShard1 + onShard2
		if total == rows {
			break
		}
		time.Sleep(time.Second)
	}

	t.Logf("shard1=%d shard2=%d total=%d", onShard1, onShard2, total)
	require.EqualValues(t, rows, total, "rows lost or duplicated across shards")
	require.NotZero(t, onShard1, "shard 1 got nothing, sharding is not happening")
	require.NotZero(t, onShard2, "shard 2 got nothing, sharding is not happening")
}

func countRows(t *testing.T, db *sql.DB, table string) uint64 {
	t.Helper()
	var n uint64
	require.NoError(t, db.QueryRow(fmt.Sprintf(`SELECT count() FROM %q.%q`, testNamespace, table)).Scan(&n))
	return n
}
