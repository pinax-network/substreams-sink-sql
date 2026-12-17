package db

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	sink "github.com/streamingfast/substreams-sink"
	"go.uber.org/zap"
)

func (l *Loader) Flush(ctx context.Context, outputModuleHash string, cursor *sink.Cursor, lastFinalBlock uint64) (rowFlushedCount int, err error) {
	var lastErr error
	startAt := time.Now()

	for attempt := range l.maxFlushRetries {
		rowFlushedCount, lastErr = l.attemptFlush(ctx, outputModuleHash, cursor, lastFinalBlock)
		if lastErr == nil {
			l.logger.Debug("flushed table(s) rows to database",
				zap.Int("table_count", l.entries.Len()+1),
				zap.Int("row_count", rowFlushedCount),
				zap.Duration("took", time.Since(startAt)),
			)
			return rowFlushedCount, nil
		}
		l.logger.Warn("Flush attempt failed",
			zap.Int("attempt", attempt+1),
			zap.Int("max_retries", l.maxFlushRetries),
			zap.Error(lastErr),
		)
		if attempt < l.maxFlushRetries-1 {
			_ = sleepContext(ctx, l.sleepBetweenFlushRetries)
		}
		if ctx.Err() != nil {
			return 0, fmt.Errorf("failed to flush, not retrying after %w: %w", ctx.Err(), lastErr)
		}
	}

	return 0, fmt.Errorf("failed to flush after %d attempts: %w", l.maxFlushRetries, lastErr)
}

// sleepContext waits for d, or returns the error of the context if it is done first.
func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// withoutDeadline is canceled when the context it wraps is, deadline included, but does not tell about the deadline.
type withoutDeadline struct{ context.Context }

func (withoutDeadline) Deadline() (deadline time.Time, ok bool) { return time.Time{}, false }

// cursorWriteContext returns the context that every write of the cursor after the first one must use.
//
// In ClickHouse, the cursor is written as an asynchronous insert, and the table keeps the last row inserted. ClickHouse
// only keeps asynchronous inserts in order when they have the same settings, and the driver turns the deadline of a
// context into one (max_execution_time). Hide it, otherwise the cursor of a flush that has a deadline can be written
// before the one of the flush just before it, which then wins: the sink would resume from there and insert the same
// rows again. A synchronous insert has the same problem, as it does not wait for the asynchronous ones.
func cursorWriteContext(ctx context.Context) context.Context {
	return clickhouse.Context(withoutDeadline{ctx}, clickhouse.WithStdAsync(false))
}

// attemptFlush performs a single attempt at flushing data to the database
func (l *Loader) attemptFlush(ctx context.Context, outputModuleHash string, cursor *sink.Cursor, lastFinalBlock uint64) (rowFlushedCount int, err error) {
	ctx = cursorWriteContext(ctx)
	tx, err := l.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to begin db transaction: %w", err)
	}
	defer func() {
		if err != nil {
			if err := tx.Rollback(); err != nil {
				l.logger.Warn("failed to rollback transaction", zap.Error(err))
			}
		}
	}()

	rowFlushedCount, err = l.getDialect().Flush(tx, ctx, l, outputModuleHash, lastFinalBlock)
	if err != nil {
		return 0, fmt.Errorf("dialect flush: %w", err)
	}

	rowFlushedCount += 1
	if err := l.UpdateCursor(ctx, tx, outputModuleHash, cursor); err != nil {
		return 0, fmt.Errorf("update cursor: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("failed to commit db transaction: %w", err)
	}
	l.reset()

	return rowFlushedCount, nil
}

// Revert undoes the blocks above lastValidBlock. Their operations that wait for a flush are dropped, and the ones already
// in the database are reverted if the dialect supports it. What still waits after that belongs to valid blocks, and is
// flushed with the cursor: the cursor must never be ahead of the rows in the database.
func (l *Loader) Revert(ctx context.Context, outputModuleHash string, cursor *sink.Cursor, lastValidBlock, lastFinalBlock uint64) (err error) {
	droppedCount := l.dropEntriesAbove(lastValidBlock)

	ctx = cursorWriteContext(ctx)
	tx, err := l.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to being db transaction: %w", err)
	}
	defer func() {
		if err != nil {
			if err := tx.Rollback(); err != nil {
				l.logger.Warn("failed to rollback transaction", zap.Error(err))
			}
		}
	}()

	if err := l.getDialect().Revert(tx, ctx, l, lastValidBlock); err != nil {
		return err
	}

	flushedCount := 0
	if l.GetBufferedRowCount() > 0 {
		flushedCount, err = l.getDialect().Flush(tx, ctx, l, outputModuleHash, lastFinalBlock)
		if err != nil {
			return fmt.Errorf("flush valid blocks after revert: %w", err)
		}
	}

	if err := l.UpdateCursor(ctx, tx, outputModuleHash, cursor); err != nil {
		return fmt.Errorf("update cursor after revert: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit db transaction: %w", err)
	}
	l.reset()

	l.logger.Debug("reverted changes to database",
		zap.Uint64("last_valid_block", lastValidBlock),
		zap.Int("dropped_row_count", droppedCount),
		zap.Int("flushed_row_count", flushedCount),
	)
	return nil
}

// dropEntriesAbove removes the operations of the blocks above lastValidBlock that wait for a flush, and returns their
// count. Final blocks cannot be undone, and when undos have to be handled, an operation never covers more than one
// reversible block, see entryKey.
func (l *Loader) dropEntriesAbove(lastValidBlock uint64) (count int) {
	for table := l.entries.Oldest(); table != nil; table = table.Next() {
		for entry := table.Value.Oldest(); entry != nil; {
			next := entry.Next()
			if block := entry.Value.reversibleBlockNum; block != nil && *block > lastValidBlock {
				table.Value.Delete(entry.Key)
				count++
			}
			entry = next
		}
	}
	return count
}

func (l *Loader) reset() {
	for entriesPair := l.entries.Oldest(); entriesPair != nil; entriesPair = entriesPair.Next() {
		l.entries.Set(entriesPair.Key, NewOrderedMap[string, *Operation]())
	}
}
