package sinker

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/streamingfast/logging"
	"github.com/streamingfast/shutter"
	sink "github.com/streamingfast/substreams-sink"
	pbdatabase "github.com/streamingfast/substreams-sink-database-changes/pb/sf/substreams/sink/database/v1"
	"github.com/streamingfast/substreams-sink-sql/db"
	pbsubstreamsrpc "github.com/streamingfast/substreams/pb/sf/substreams/rpc/v2"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const BLOCK_FLUSH_INTERVAL_DISABLED = 0

// FinalFlushTimeout bounds the flush of the blocks handled so far when the sinker is stopped.
const FinalFlushTimeout = 30 * time.Second

// RunStopTimeout is how long to wait for Run to return once the sinker is stopped, see [SQLSinker.AwaitRun]. It
// covers draining the undo buffer (10s at most) and the final flush. On Kubernetes, terminationGracePeriodSeconds
// must be above it, otherwise the pod can be killed in the middle of that flush.
const RunStopTimeout = FinalFlushTimeout + 10*time.Second

type SQLSinker struct {
	*shutter.Shutter
	*sink.Sinker

	loader *db.Loader
	logger *zap.Logger
	tracer logging.Tracer

	stats                      *Stats
	lastAppliedBlockNum        *uint64
	lastFinalBlockHeight       uint64
	flushedSinceStart          bool
	manifestPath               string
	liveDriftReconnectDuration time.Duration

	// runDone is closed when Run returns
	runDone chan struct{}
}

func New(sink *sink.Sinker, loader *db.Loader, logger *zap.Logger, tracer logging.Tracer, manifestPath string, liveDriftReconnectDuration time.Duration) (*SQLSinker, error) {
	return &SQLSinker{
		Shutter: shutter.New(),
		Sinker:  sink,

		loader: loader,
		logger: logger,
		tracer: tracer,

		stats:                      NewStats(logger),
		lastAppliedBlockNum:        nil,
		manifestPath:               manifestPath,
		liveDriftReconnectDuration: liveDriftReconnectDuration,
		runDone:                    make(chan struct{}),
	}, nil
}

// AwaitRun waits for Run, which must have been started, to return or for ctx to be done. It returns the error the
// stream ended with, if any, including a failure to drain the undo buffer or of the final flush.
//
// Stopping the sinker terminates it right away, while Run still has to flush the blocks handled so far. A process
// must wait here before it exits, or it cuts that flush short. A failure at that point also comes too late to be the
// termination error of the sinker, so it is only reported here.
func (s *SQLSinker) AwaitRun(ctx context.Context) error {
	select {
	case <-s.runDone:
		return s.Sinker.AwaitRun(ctx)
	case <-ctx.Done():
		return fmt.Errorf("sinker did not complete its final flush in time: %w", ctx.Err())
	}
}

func (s *SQLSinker) Run(ctx context.Context) {
	defer close(s.runDone)

	cursor, mistmatchDetected, err := s.loader.GetCursor(ctx, s.OutputModuleHash())
	if err != nil && !errors.Is(err, db.ErrCursorNotFound) {
		s.Shutdown(fmt.Errorf("unable to retrieve cursor: %w", err))
		return
	}

	// We write an empty cursor right away in the database because the flush logic
	// only performs an `update` operation so an initial cursor is required in the database
	// for the flush to work correctly.
	if errors.Is(err, db.ErrCursorNotFound) {
		if err := s.loader.InsertCursor(ctx, s.OutputModuleHash(), sink.NewBlankCursor()); err != nil {
			s.Shutdown(fmt.Errorf("unable to write initial empty cursor: %w", err))
			return
		}
	} else if mistmatchDetected {
		if err := s.loader.InsertCursor(ctx, s.OutputModuleHash(), cursor); err != nil {
			s.Shutdown(fmt.Errorf("unable to write new cursor after module mistmatch: %w", err))
			return
		}
	}

	s.Sinker.OnTerminating(s.Shutdown)
	s.OnTerminating(func(err error) {
		s.stats.LogNow()
		s.logger.Info("sql sinker terminating", zap.Stringer("last_block_written", s.stats.LastBlock()))
		s.Sinker.Shutdown(err)
	})

	s.OnTerminating(func(_ error) { s.stats.Close() })
	s.stats.OnTerminated(func(err error) { s.Shutdown(err) })

	logEach := 15 * time.Second
	if s.logger.Core().Enabled(zap.DebugLevel) {
		logEach = 5 * time.Second
	}

	s.stats.Start(logEach, cursor)

	s.logger.Info("starting sql sink",
		zap.Duration("stats_refresh_each", logEach),
		zap.Stringer("restarting_at", cursor.Block()),
		zap.String("database", s.loader.GetDatabase()),
		zap.String("schema", s.loader.GetSchema()),
	)

	endpoint, _, _ := s.EndpointConfig()
	endBlockStr := "open"
	if endBlock := s.BlockRange().EndBlock(); endBlock != nil {
		endBlockStr = strconv.FormatUint(*endBlock, 10)
	}

	substreamsRunCmd := fmt.Sprintf("substreams run %s %s -e %s -s %d --limit-processed-blocks 0 --production-mode --noop-mode",
		s.manifestPath,
		s.OutputModuleName(),
		endpoint,
		cursor.Block().Num())

	SinkInfo.SetInt64(1,
		endpoint,
		s.loader.GetDatabase(),
		s.loader.GetSchema(),
		s.loader.GetDatabaseHost(),
		s.manifestPath,
		s.OutputModuleName(),
		s.OutputModuleHash(),
		strconv.FormatUint(s.BlockRange().StartBlock(), 10),
		endBlockStr,
		strconv.FormatUint(cursor.Block().Num(), 10),
		substreamsRunCmd)
	s.Sinker.Run(ctx, cursor, s)
}

func (s *SQLSinker) HandleBlockScopedData(ctx context.Context, data *pbsubstreamsrpc.BlockScopedData, isLive *bool, cursor *sink.Cursor) error {
	output := data.Output

	if output.Name != s.OutputModuleName() {
		return fmt.Errorf("received data from wrong output module, expected to received from %q but got module's output for %q", s.OutputModuleName(), output.Name)
	}

	if s.liveDriftReconnectDuration > 0 && s.runningFromTier1(data.Clock.Number) {
		blockTime := data.Clock.GetTimestamp().AsTime()
		drift := time.Since(blockTime)
		if drift > s.liveDriftReconnectDuration {
			return fmt.Errorf("live mode drift exceeded threshold: block timestamp is %s behind current time (threshold: %s), triggering reconnect for backfilling", drift, s.liveDriftReconnectDuration)
		}
	}

	dbChanges := &pbdatabase.DatabaseChanges{}
	mapOutput := output.GetMapOutput()

	if mapOutput.String() != "" {
		if !mapOutput.MessageIs(dbChanges) && mapOutput.TypeUrl != "type.googleapis.com/sf.substreams.database.v1.DatabaseChanges" {
			return fmt.Errorf("mismatched message type: trying to unmarshal unknown type %q", mapOutput.MessageName())
		}

		// We do not use UnmarshalTo here because we need to parse an older proto type and
		// UnmarshalTo enforces the type check. So we check manually the `TypeUrl` above and we use
		// `Unmarshal` instead which only deals with the bytes value.
		if err := proto.Unmarshal(mapOutput.Value, dbChanges); err != nil {
			return fmt.Errorf("unmarshal database changes: %w", err)
		}

		if err := s.applyDatabaseChanges(dbChanges, data.Clock.Number, data.FinalBlockHeight); err != nil {
			return fmt.Errorf("apply database changes: %w", err)
		}
	}
	if s.lastAppliedBlockNum == nil {
		s.lastAppliedBlockNum = &data.Clock.Number
	}
	s.lastFinalBlockHeight = data.FinalBlockHeight

	blocksSinceLastFlush := data.Clock.Number - *s.lastAppliedBlockNum
	if !s.flushedSinceStart {
		// Until the first flush, lastAppliedBlockNum is the first block received, not a flushed
		// one. Count that block too, as if the block before it had been flushed: otherwise, even
		// at a flush interval of 1, the first block after every start is held back and only
		// flushed together with the second one.
		blocksSinceLastFlush++
	}

	blockFlushNeeded := s.batchBlockModulo(isLive) > 0 && blocksSinceLastFlush >= s.batchBlockModulo(isLive)
	rowFlushNeeded := s.loader.FlushNeeded()
	s.stats.UpdateBufferedRows(s.loader.GetBufferedRowCount())
	if blockFlushNeeded || rowFlushNeeded {
		s.logger.Debug("flushing to database",
			zap.Stringer("block", cursor.Block()),
			zap.Uint64("last_flushed_block", *s.lastAppliedBlockNum),
			zap.Bool("is_live", *isLive),
			zap.Bool("block_flush_interval_reached", blockFlushNeeded),
			zap.Bool("row_flush_interval_reached", rowFlushNeeded),
		)

		flushStart := time.Now()
		rowFlushedCount, err := s.loader.Flush(ctx, s.OutputModuleHash(), cursor, data.FinalBlockHeight)
		if err != nil {
			return fmt.Errorf("failed to flush at block %s: %w", cursor.Block(), err)
		}

		flushDuration := time.Since(flushStart)
		if flushDuration > 5*time.Second {
			level := zap.InfoLevel
			if flushDuration > 30*time.Second {
				level = zap.WarnLevel
			}

			s.logger.Check(level, "flush to database took a long time to complete, could cause long sync time along the road").Write(zap.Duration("took", flushDuration))
		}

		FlushCount.Inc()
		FlushedRowsCount.AddInt(rowFlushedCount)
		FlushDuration.AddInt64(flushDuration.Nanoseconds())
		HeadBlockTimeDrift.SetBlockTime(data.Clock.GetTimestamp().AsTime())
		HeadBlockNumber.SetUint64(data.Clock.GetNumber())

		s.stats.RecordBlock(cursor.Block())
		s.stats.RecordBlockTime(data.Clock.GetTimestamp().AsTime())
		s.stats.RecordRunningFromTier1(s.runningFromTier1(data.Clock.Number))
		s.stats.RecordFlush(flushDuration)
		s.lastAppliedBlockNum = &data.Clock.Number
		s.flushedSinceStart = true
	}

	return nil
}

func (s *SQLSinker) applyDatabaseChanges(dbChanges *pbdatabase.DatabaseChanges, blockNum, finalBlockNum uint64) error {
	for _, change := range dbChanges.TableChanges {
		if !s.loader.HasTable(change.Table) {
			return fmt.Errorf(
				"your Substreams sent us a change for a table named %s we don't know about on %s (available tables: %s)",
				change.Table,
				s.loader.GetIdentifier(),
				strings.Join(s.loader.GetAvailableTablesInSchema(), ", "),
			)
		}

		var primaryKeys map[string]string
		switch u := change.PrimaryKey.(type) {
		case *pbdatabase.TableChange_Pk:
			var err error
			primaryKeys, err = s.loader.GetPrimaryKey(change.Table, u.Pk)
			if err != nil {
				return err
			}
		case *pbdatabase.TableChange_CompositePk:
			primaryKeys = u.CompositePk.Keys
		default:
			return fmt.Errorf("unknown primary key type: %T", change.PrimaryKey)
		}

		changes := map[string]string{}
		for _, field := range change.Fields {
			changes[field.Name] = field.Value
		}

		var reversibleBlockNum *uint64
		if blockNum > finalBlockNum {
			reversibleBlockNum = &blockNum
		}

		switch change.Operation {
		case pbdatabase.TableChange_OPERATION_CREATE:
			err := s.loader.Insert(change.Table, primaryKeys, changes, blockNum, reversibleBlockNum)
			if err != nil {
				return fmt.Errorf("database insert: %w", err)
			}
		case pbdatabase.TableChange_OPERATION_UPSERT:
			err := s.loader.Upsert(change.Table, primaryKeys, changes, blockNum, reversibleBlockNum)
			if err != nil {
				return fmt.Errorf("database upsert: %w", err)
			}
		case pbdatabase.TableChange_OPERATION_UPDATE:
			err := s.loader.Update(change.Table, primaryKeys, changes, reversibleBlockNum)
			if err != nil {
				return fmt.Errorf("database update: %w", err)
			}
		case pbdatabase.TableChange_OPERATION_DELETE:
			err := s.loader.Delete(change.Table, primaryKeys, reversibleBlockNum)
			if err != nil {
				return fmt.Errorf("database delete: %w", err)
			}
		default:
			//case database.TableChange_UNSET:
		}
	}
	return nil
}

func (s *SQLSinker) HandleBlockRangeCompletion(ctx context.Context, cursor *sink.Cursor) error {
	if ctx.Err() != nil {
		return s.flushOnStop(ctx, cursor)
	}

	s.logger.Info("stream completed, flushing to database", zap.Stringer("block", cursor.Block()))
	_, err := s.loader.Flush(ctx, s.OutputModuleHash(), cursor, cursor.Block().Num())
	if err != nil {
		return fmt.Errorf("failed to flush %s block on completion: %w", cursor.Block(), err)
	}

	return nil
}

// flushOnStop saves the blocks handled since the last flush when the sinker is stopped, so that it resumes from the
// last one. The context it gets is canceled already.
func (s *SQLSinker) flushOnStop(ctx context.Context, cursor *sink.Cursor) error {
	if s.lastAppliedBlockNum == nil {
		s.logger.Info("stream stopped before any block was handled, nothing to flush")
		return nil
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), FinalFlushTimeout)
	defer cancel()

	s.logger.Info("stream stopped, flushing to database", zap.Stringer("block", cursor.Block()))
	flushStart := time.Now()

	// Unlike at the end of a range, the last block can still be reverted: using it as the final block would prune the
	// history needed to handle its undo after the restart.
	rowFlushedCount, err := s.loader.Flush(ctx, s.OutputModuleHash(), cursor, s.lastFinalBlockHeight)
	if err != nil {
		return fmt.Errorf("failed to flush %s block on stop: %w", cursor.Block(), err)
	}

	// The process can be replaced as soon as it exits, and the new one must not resume from an older cursor
	if err := s.loader.AwaitCursor(ctx, s.OutputModuleHash(), cursor); err != nil {
		return fmt.Errorf("flushed %s block on stop: %w", cursor.Block(), err)
	}

	s.logger.Info("flushed to database on stop",
		zap.Stringer("block", cursor.Block()),
		zap.Int("row_count", rowFlushedCount),
		zap.Duration("took", time.Since(flushStart)),
	)
	return nil
}

func (s *SQLSinker) HandleBlockUndoSignal(ctx context.Context, data *pbsubstreamsrpc.BlockUndoSignal, cursor *sink.Cursor) error {
	lastValidBlockNum := data.LastValidBlock.Number
	if err := s.loader.Revert(ctx, s.OutputModuleHash(), cursor, lastValidBlockNum, s.lastFinalBlockHeight); err != nil {
		return err
	}

	// The blocks that were waiting for a flush are either dropped or flushed
	s.lastAppliedBlockNum = &lastValidBlockNum
	s.flushedSinceStart = true
	return nil
}

// runningFromTier1 reports whether the given block is being produced by live (tier1)
// linear streaming rather than replayed from parallel (tier2) backprocessing. This is the
// same notion the sink library logs as `live` in its stream stats; we derive it from the
// block at which the remote endpoint hands off from parallel backprocessing to linear
// streaming (Response_Session.LinearHandoffBlock): any block at or beyond that height is
// live tier1 output.
//
// This is the condition under which we want --live-drift-reconnect to fire: when we are
// streaming live but have fallen behind, forcing a reconnect makes the endpoint spin up
// fresh tier2 parallel backprocessing to close the gap quickly. We deliberately do NOT
// use the `isLive` flag from the sink's DeltaLivenessChecker, which only latches once a
// block lands within --live-block-time-delta of wall-clock and so never arms while the
// stream is perpetually lagging — exactly the case we need to recover from.
//
// During a reconnect's catch-up the handoff block sits near the (new) head, so the
// replayed backprocessed blocks fall below it and we will not reconnect-loop. The
// handoff > 0 guard skips the brief window before the session has been initialized.
func (s *SQLSinker) runningFromTier1(blockNum uint64) bool {
	handoff := s.LinearHandoffBlock()
	return handoff > 0 && blockNum >= handoff
}

func (s *SQLSinker) batchBlockModulo(isLive *bool) uint64 {
	if isLive == nil {
		panic(fmt.Errorf("liveness checker has been disabled on the Sinker instance, this is invalid in the context of 'substreams-sink-sql'"))
	}

	if *isLive {
		return uint64(s.loader.LiveBlockFlushInterval())
	}

	if s.loader.BatchBlockFlushInterval() > 0 {
		return uint64(s.loader.BatchBlockFlushInterval())
	}

	return BLOCK_FLUSH_INTERVAL_DISABLED
}
