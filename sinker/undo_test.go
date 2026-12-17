package sinker

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	sink "github.com/streamingfast/substreams-sink"
	pbdatabase "github.com/streamingfast/substreams-sink-database-changes/pb/sf/substreams/sink/database/v1"
	"github.com/streamingfast/substreams-sink-sql/db"
	pbsubstreamsrpc "github.com/streamingfast/substreams/pb/sf/substreams/rpc/v2"
	pbsubstreams "github.com/streamingfast/substreams/pb/sf/substreams/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The final block of every block and undo in these tests
const undoTestFinalBlock = 5

func TestStopAfterUndoFlushesOnlyValidBlocks(t *testing.T) {
	l, tx := db.NewTestLoaderWithFlushIntervals(logger, tracer, "testschema", db.TestTables("testschema"), 0, 1000, 10)
	sinker := newUndoTestSinker(t, l)

	ctx, cancel := context.WithCancel(context.Background())
	for _, num := range []uint64{10, 11} {
		handleLiveBlock(t, ctx, sinker, num, insertRowSinglePK("xfer", fmt.Sprint(num), "from", "sender", "to", "receiver"))
	}
	require.Empty(t, tx.Results())

	undoTo(t, ctx, sinker, 10)
	cancel()
	require.NoError(t, sinker.HandleBlockRangeCompletion(ctx, sink.MustNewCursor(simpleCursor(10, undoTestFinalBlock))))

	assert.Equal(t, []string{
		// The undo
		`SELECT op,table_name,pk,prev_value,block_num FROM "testschema"."substreams_history" WHERE "block_num" > 10 ORDER BY "block_num" DESC`,
		`DELETE FROM "testschema"."substreams_history" WHERE "block_num" > 10;`,
		`INSERT INTO "testschema"."substreams_history" (op,table_name,pk,block_num) values ('I','"testschema"."xfer"','{"id":"10"}',10);` +
			`INSERT INTO "testschema"."xfer" ("from","id","to") VALUES ('sender','10','receiver');`,
		`DELETE FROM "testschema"."substreams_history" WHERE block_num <= 5;`,
		updateCursorSQL(10, undoTestFinalBlock),
		`COMMIT`,
		// The stop, which has nothing left to write
		`DELETE FROM "testschema"."substreams_history" WHERE block_num <= 5;`,
		updateCursorSQL(10, undoTestFinalBlock),
		`COMMIT`,
	}, tx.Results())
}

// The rows left by blocks that write the same keys, then an undo, then a stop, must not depend on how many of these
// blocks were waiting for a flush.
func TestPostgresUndoRevertsWaitingAndFlushedBlocks(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip(`PG_DSN not set, please specify PG_DSN to run this test (it creates and drops its own schemas), example: PG_DSN="psql://postgres@localhost:5432/postgres?sslmode=disable"`)
	}

	pk := func(id string) map[string]string { return map[string]string{"id": id} }
	blocks := map[uint64][]*pbdatabase.TableChange{
		10: {
			insertRowSinglePK("xfer", "updated", "from", "10", "to", "10"),
			upsertRowSinglePK("xfer", "upserted", "from", "10", "to", "10"),
			insertRowSinglePK("xfer", "deleted", "from", "10", "to", "10"),
			insertRowSinglePK("xfer", "recreated", "from", "10", "to", "10"),
		},
		11: {
			updateRowMultiplePK("xfer", pk("updated"), "to", "11"),
			upsertRowSinglePK("xfer", "upserted", "to", "11"),
			insertRowSinglePK("xfer", "new", "from", "11", "to", "11"),
			deleteRowMultiplePK("xfer", pk("recreated")),
		},
		12: {
			updateRowMultiplePK("xfer", pk("updated"), "to", "12"),
			upsertRowSinglePK("xfer", "upserted", "to", "12"),
			deleteRowMultiplePK("xfer", pk("deleted")),
			insertRowSinglePK("xfer", "recreated", "from", "12", "to", "12"),
		},
	}

	expectRows := map[uint64]map[string]string{
		12: {"updated": "10-12", "upserted": "10-12", "new": "11-11", "recreated": "12-12"},
		11: {"updated": "10-11", "upserted": "10-11", "new": "11-11", "deleted": "10-10"},
		10: {"updated": "10-10", "upserted": "10-10", "deleted": "10-10", "recreated": "10-10"},
		9:  {},
	}

	for lastValidBlock, expect := range expectRows {
		for _, flushInterval := range []int{1, 2, 3, 10} {
			t.Run(fmt.Sprintf("undo to %d, flush interval %d", lastValidBlock, flushInterval), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				schema := fmt.Sprintf("sink_sql_test_%d", time.Now().UnixNano())
				l, err := db.NewLoader(dsn+"&schema="+schema, 1000, 1000, flushInterval, db.OnModuleHashMismatchIgnore, nil, logger, tracer)
				require.NoError(t, err)
				t.Cleanup(func() { l.Close() })
				_, err = l.ExecContext(ctx, "CREATE SCHEMA "+schema)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, err := l.ExecContext(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
					assert.NoError(t, err)
				})
				require.NoError(t, l.Setup(ctx, `CREATE TABLE `+schema+`.xfer (id text PRIMARY KEY, "from" text, "to" text)`, false))
				require.NoError(t, l.LoadTables())

				sinker := newUndoTestSinker(t, l)
				require.NoError(t, l.InsertCursor(ctx, sinker.OutputModuleHash(), sink.NewBlankCursor()))

				for num := uint64(10); num <= 12; num++ {
					handleLiveBlock(t, ctx, sinker, num, blocks[num]...)
				}
				undoTo(t, ctx, sinker, lastValidBlock)
				assertPostgresRows(t, l, schema, expect)

				// The blocks that replace the undone ones write the same keys
				for num := lastValidBlock + 1; num <= 12; num++ {
					handleLiveBlock(t, ctx, sinker, num, blocks[num]...)
				}
				cancel()
				require.NoError(t, sinker.HandleBlockRangeCompletion(ctx, sink.MustNewCursor(simpleCursor(12, undoTestFinalBlock))))
				assertPostgresRows(t, l, schema, expectRows[12])

				cursor, _, err := l.GetCursor(context.Background(), sinker.OutputModuleHash())
				require.NoError(t, err)
				assert.Equal(t, uint64(12), cursor.Block().Num())
			})
		}
	}
}

// Rows that are already in ClickHouse stay there after an undo, but those that wait for a flush must not be written.
func TestClickhouseUndoDropsWaitingBlocks(t *testing.T) {
	dsn := os.Getenv("CLICKHOUSE_DSN")
	if dsn == "" {
		t.Skip(`CLICKHOUSE_DSN not set, see TestClickhouseFlushesKeepEveryRow`)
	}

	for flushInterval, expectBalances := range map[int]map[string]uint64{
		10: {"a": 10},
		1:  {"a": 10, "b": 11},
	} {
		t.Run(fmt.Sprintf("flush interval %d", flushInterval), func(t *testing.T) {
			ctx := context.Background()
			l, err := db.NewLoader(newClickhouseTestDatabase(t, dsn), 1000, 1000, flushInterval, db.OnModuleHashMismatchIgnore, nil, logger, tracer)
			require.NoError(t, err)
			t.Cleanup(func() { l.Close() })
			require.NoError(t, l.Setup(ctx, clickhouseBalancesSchema, false))
			require.NoError(t, l.LoadTables())

			sinker := newUndoTestSinker(t, l)
			handleLiveBlock(t, ctx, sinker, 10, insertRowSinglePK("balances", "a", "block_num", "10", "balance", "10"))
			handleLiveBlock(t, ctx, sinker, 11, insertRowSinglePK("balances", "b", "block_num", "11", "balance", "11"))
			undoTo(t, ctx, sinker, 10)

			assert.Equal(t, expectBalances, queryClickhouseTotals(t, l, "SELECT address, balance FROM balances FINAL"))

			// The cursor of the undo must also win over the one of block 11 when that one was still queued
			_, err = l.Exec("SYSTEM FLUSH ASYNC INSERT QUEUE")
			require.NoError(t, err)
			cursor, _, err := l.GetCursor(ctx, sinker.OutputModuleHash())
			require.NoError(t, err)
			assert.Equal(t, uint64(10), cursor.Block().Num())

			awaitCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			require.NoError(t, l.AwaitCursor(awaitCtx, sinker.OutputModuleHash(), cursor))
			err = l.AwaitCursor(awaitCtx, sinker.OutputModuleHash(), sink.MustNewCursor(simpleCursor(11, undoTestFinalBlock)))
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}

func newUndoTestSinker(t *testing.T, loader *db.Loader) *SQLSinker {
	t.Helper()

	s, err := sink.New(sink.SubstreamsModeDevelopment, false, testPackage, testPackage.Modules.Modules[0], []byte("unused"), testClientConfig, logger, nil)
	require.NoError(t, err)
	sinker, err := New(s, loader, logger, nil, "", 0)
	require.NoError(t, err)

	return sinker
}

func handleLiveBlock(t *testing.T, ctx context.Context, sinker *SQLSinker, num uint64, changes ...*pbdatabase.TableChange) {
	t.Helper()

	isLive := true
	block := blockScopedData("db_out", changes, num, undoTestFinalBlock)
	require.NoError(t, sinker.HandleBlockScopedData(ctx, block, &isLive, sink.MustNewCursor(simpleCursor(num, undoTestFinalBlock))))
}

func undoTo(t *testing.T, ctx context.Context, sinker *SQLSinker, num uint64) {
	t.Helper()

	cursor := simpleCursor(num, undoTestFinalBlock)
	require.NoError(t, sinker.HandleBlockUndoSignal(ctx, &pbsubstreamsrpc.BlockUndoSignal{
		LastValidBlock:  &pbsubstreams.BlockRef{Id: fmt.Sprint(num), Number: num},
		LastValidCursor: cursor,
	}, sink.MustNewCursor(cursor)))
}

func assertPostgresRows(t *testing.T, loader *db.Loader, schema string, expect map[string]string) {
	t.Helper()

	rows, err := loader.Query(`SELECT id, "from" || '-' || "to" FROM ` + schema + `.xfer`)
	require.NoError(t, err)
	defer rows.Close()

	actual := map[string]string{}
	for rows.Next() {
		var id, value string
		require.NoError(t, rows.Scan(&id, &value))
		actual[id] = value
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, expect, actual)
}
