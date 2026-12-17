package sinker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/streamingfast/bstream"
	"github.com/streamingfast/dmetrics"
	sink "github.com/streamingfast/substreams-sink"
	pbdatabase "github.com/streamingfast/substreams-sink-database-changes/pb/sf/substreams/sink/database/v1"
	"github.com/streamingfast/substreams-sink-sql/db"
	"github.com/streamingfast/substreams/client"
	pbsubstreamsrpc "github.com/streamingfast/substreams/pb/sf/substreams/rpc/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestStopFlushesHandledBlocks(t *testing.T) {
	l, tx := db.NewTestLoaderWithFlushIntervals(logger, tracer, "testschema", db.TestTables("testschema"), 0, 1000, 0)
	s, err := sink.New(sink.SubstreamsModeDevelopment, false, testPackage, testPackage.Modules.Modules[0], []byte("unused"), testClientConfig, logger, nil)
	require.NoError(t, err)
	sinker, _ := New(s, l, logger, nil, "", 0)

	ctx, cancel := context.WithCancel(context.Background())
	isLive := true
	for _, num := range []uint64{10, 11} {
		changes := []*pbdatabase.TableChange{insertRowSinglePK("xfer", fmt.Sprint(num), "from", "sender", "to", "receiver")}
		require.NoError(t, sinker.HandleBlockScopedData(ctx, blockScopedData("db_out", changes, num, 5), &isLive, sink.MustNewCursor(simpleCursor(num, 5))))
	}
	require.Empty(t, tx.Results())

	cancel()
	require.NoError(t, sinker.HandleBlockRangeCompletion(ctx, sink.MustNewCursor(simpleCursor(11, 5))))

	// Block 11 is not final: the history of blocks 6 to 11 must survive the flush
	assert.Equal(t, []string{
		`INSERT INTO "testschema"."substreams_history" (op,table_name,pk,block_num) values ('I','"testschema"."xfer"','{"id":"10"}',10);` +
			`INSERT INTO "testschema"."xfer" ("from","id","to") VALUES ('sender','10','receiver');`,
		`INSERT INTO "testschema"."substreams_history" (op,table_name,pk,block_num) values ('I','"testschema"."xfer"','{"id":"11"}',11);` +
			`INSERT INTO "testschema"."xfer" ("from","id","to") VALUES ('sender','11','receiver');`,
		`DELETE FROM "testschema"."substreams_history" WHERE block_num <= 5;`,
		updateCursorSQL(11, 5),
		`COMMIT`,
	}, tx.Results())
}

func TestStopBeforeAnyBlock(t *testing.T) {
	l, tx := db.NewTestLoader(logger, tracer, "testschema", db.TestTables("testschema"))
	s, err := sink.New(sink.SubstreamsModeDevelopment, false, testPackage, testPackage.Modules.Modules[0], []byte("unused"), testClientConfig, logger, nil)
	require.NoError(t, err)
	sinker, _ := New(s, l, logger, nil, "", 0)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, sinker.HandleBlockRangeCompletion(ctx, sink.NewBlankCursor()))
	assert.Empty(t, tx.Results())
}

func TestAwaitRun(t *testing.T) {
	s, err := sink.New(sink.SubstreamsModeDevelopment, false, testPackage, testPackage.Modules.Modules[0], []byte("unused"), testClientConfig, logger, nil)
	require.NoError(t, err)
	sinker, err := New(s, nil, logger, nil, "", 0)
	require.NoError(t, err)

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, sinker.AwaitRun(expired), context.Canceled, "Run has not returned")

	close(sinker.runDone)
	require.NoError(t, sinker.AwaitRun(context.Background()), "Run returned before the stream started")
}

// Stops a sink that streams blocks 1 to 10 with an undo buffer of 3 and flushes every 4 blocks, so that
// when it is stopped blocks 1 to 4 are flushed, 5 to 7 wait for a flush and 8 to 10 are in the undo buffer.
// It is replaced at once by another one that streams up to block 20 and is stopped in turn.
func TestClickhouseStopSavesHandledBlocks(t *testing.T) {
	dsn := os.Getenv("CLICKHOUSE_DSN")
	if dsn == "" {
		t.Skip(`CLICKHOUSE_DSN not set, see TestClickhouseFlushesKeepEveryRow`)
	}

	tests := []struct {
		name             string
		options          []sink.Option
		invalidBlock     uint64
		expectLastBlocks [2]uint64
		expectErr        string
	}{
		{name: "undo buffer dropped", expectLastBlocks: [2]uint64{7, 17}},
		{name: "undo buffer drained", options: []sink.Option{sink.WithDrainUndoBufferOnStop()}, expectLastBlocks: [2]uint64{10, 20}},
		// Block 8 fills the second flush, which is done. Nothing is saved after it, and the failure must not go unnoticed.
		{name: "undo buffer not drained", options: []sink.Option{sink.WithDrainUndoBufferOnStop()}, invalidBlock: 9, expectLastBlocks: [2]uint64{8, 20}, expectErr: "a table named unknown"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// ClickHouse holds asynchronous inserts, like the one of the cursor, for 2s. Nothing below waits for that.
			testDSN, err := url.Parse(newClickhouseTestDatabase(t, dsn))
			require.NoError(t, err)
			query := testDSN.Query()
			query.Set("async_insert_use_adaptive_busy_timeout", "0")
			query.Set("async_insert_busy_timeout_max_ms", "2000")
			testDSN.RawQuery = query.Encode()

			loader := newClickhouseTestLoader(t, testDSN.String())
			require.NoError(t, loader.Setup(context.Background(), clickhouseBalancesSchema, false))

			err = runClickhouseSinkerUntilStopped(t, testDSN.String(), balancesStream{lastBlock: 10, invalidBlock: test.invalidBlock}, test.options...)
			if test.expectErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, test.expectErr)
				// Without a final flush, nothing waited for the cursor of the last regular one
				_, err = loader.Exec("SYSTEM FLUSH ASYNC INSERT QUEUE")
				require.NoError(t, err)
			}
			assertClickhouseSavedBlocks(t, testDSN.String(), test.expectLastBlocks[0])

			require.NoError(t, runClickhouseSinkerUntilStopped(t, testDSN.String(), balancesStream{lastBlock: 20}, test.options...))
			assertClickhouseSavedBlocks(t, testDSN.String(), test.expectLastBlocks[1])
		})
	}
}

// runClickhouseSinkerUntilStopped runs a sinker with its own connections, like a new process, until it has received all
// the blocks of the stream, then stops it. It returns the error of AwaitRun.
func runClickhouseSinkerUntilStopped(t *testing.T, dsn string, stream balancesStream, options ...sink.Option) error {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	pbsubstreamsrpc.RegisterStreamServer(server, stream)
	go server.Serve(listener)
	defer server.Stop()

	options = append([]sink.Option{
		sink.WithBlockRange(bstream.NewOpenRange(1)),
		sink.WithLivenessChecker(sink.NewDeltaLivenessChecker(time.Minute)),
		sink.WithBlockDataBuffer(3),
	}, options...)
	config := client.NewSubstreamsClientConfig(client.SubstreamsClientConfigOptions{Endpoint: listener.Addr().String(), PlainText: true})
	s, err := sink.New(sink.SubstreamsModeDevelopment, false, testPackage, testPackage.Modules.Modules[0], []byte("unused"), config, logger, tracer, options...)
	require.NoError(t, err)
	sinker, err := New(s, newClickhouseTestLoader(t, dsn), logger, tracer, "", 0)
	require.NoError(t, err)

	progressCount := dmetrics.NewValueFromMetric(sink.ProgressMessageCount, "msg")
	before := progressCount.ValueUint()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go sinker.Run(ctx)
	require.Eventually(t, func() bool { return progressCount.ValueUint() > before }, time.Minute, time.Millisecond)

	// Same order as on a signal: the sinker is terminated before its final flush
	stop()
	sinker.Shutdown(nil)
	awaitCtx, cancel := context.WithTimeout(context.Background(), RunStopTimeout)
	defer cancel()
	return sinker.AwaitRun(awaitCtx)
}

// newClickhouseTestLoader returns a loader that flushes every 4 blocks
func newClickhouseTestLoader(t *testing.T, dsn string) *db.Loader {
	t.Helper()

	loader, err := db.NewLoader(dsn, 4, 1000, 4, db.OnModuleHashMismatchIgnore, nil, logger, tracer)
	require.NoError(t, err)
	t.Cleanup(func() { loader.Close() })
	// There are no tables yet when the caller is about to set them up
	var missing *db.SystemTableError
	if err := loader.LoadTables(); !errors.As(err, &missing) {
		require.NoError(t, err)
	}

	return loader
}

// assertClickhouseSavedBlocks checks, on a new connection, the cursor and the rows that blocks 1 to lastBlock leave
func assertClickhouseSavedBlocks(t *testing.T, dsn string, lastBlock uint64) {
	t.Helper()

	loader := newClickhouseTestLoader(t, dsn)
	var cursorBlock uint64
	require.NoError(t, loader.QueryRow("SELECT toUInt64(block_num) FROM cursors FINAL").Scan(&cursorBlock))
	assert.Equal(t, lastBlock, cursorBlock)

	// Each block changes the same balance once: one change per block up to the cursor, none past it
	assert.Equal(t, map[string]uint64{"a": lastBlock}, queryClickhouseTotals(t, loader, "SELECT address, sum(transactions) FROM balance_changes GROUP BY address"))
	assert.Equal(t, map[string]uint64{"a": lastBlock}, queryClickhouseTotals(t, loader, "SELECT address, balance FROM balances FINAL"))
}

// balancesStream sends the blocks after the cursor of the request up to lastBlock, each setting the balance of "a" to
// its number, then a progress message, and stays open. Block invalidBlock, if not 0, changes a table that does not exist.
type balancesStream struct{ lastBlock, invalidBlock uint64 }

func (s balancesStream) Blocks(request *pbsubstreamsrpc.Request, stream grpc.ServerStreamingServer[pbsubstreamsrpc.Response]) error {
	cursor, err := sink.NewCursor(request.StartCursor)
	if err != nil {
		return err
	}
	firstBlock := uint64(1)
	if !cursor.IsBlank() {
		firstBlock = cursor.Block().Num() + 1
	}

	for num := firstBlock; num <= s.lastBlock; num++ {
		changes := []*pbdatabase.TableChange{insertRowSinglePK("balances", "a", "block_num", fmt.Sprint(num), "balance", fmt.Sprint(num))}
		if num == s.invalidBlock {
			changes[0].Table = "unknown"
		}
		block := blockScopedData("db_out", changes, num, 0)
		if err := stream.Send(&pbsubstreamsrpc.Response{Message: &pbsubstreamsrpc.Response_BlockScopedData{BlockScopedData: block}}); err != nil {
			return err
		}
	}
	if err := stream.Send(&pbsubstreamsrpc.Response{Message: &pbsubstreamsrpc.Response_Progress{Progress: &pbsubstreamsrpc.ModulesProgress{}}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}
