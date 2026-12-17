package sinker

import (
	"sync"
	"time"

	"github.com/streamingfast/bstream"
	"github.com/streamingfast/dmetrics"
	"github.com/streamingfast/shutter"
	sink "github.com/streamingfast/substreams-sink"
	"go.uber.org/zap"
)

type Stats struct {
	*shutter.Shutter

	dbFlushRate        *dmetrics.AvgRatePromCounter
	dbFlushAvgDuration *dmetrics.AvgDurationCounter
	flushedRows        *dmetrics.ValueFromMetric
	dbFlushedRowsRate  *dmetrics.AvgRatePromCounter
	logger             *zap.Logger

	// Blocks are recorded by the stream while the stats are logged periodically and on stop
	mu               sync.Mutex
	lastBlock        bstream.BlockRef
	lastBlockTime    time.Time
	runningFromTier1 bool
	bufferedRows     int
	lastFlushTime    time.Time
}

func NewStats(logger *zap.Logger) *Stats {
	return &Stats{
		Shutter: shutter.New(),

		dbFlushRate:        dmetrics.MustNewAvgRateFromPromCounter(FlushCount, 1*time.Second, 30*time.Second, "flush"),
		dbFlushAvgDuration: dmetrics.NewAvgDurationCounter(30*time.Second, dmetrics.InferUnit, "per flush"),
		flushedRows:        dmetrics.NewValueFromMetric(FlushedRowsCount, "rows"),
		dbFlushedRowsRate:  dmetrics.MustNewAvgRateFromPromCounter(FlushedRowsCount, 1*time.Second, 30*time.Second, "flushed rows"),
		logger:             logger,

		lastBlock:     unsetBlockRef{},
		lastFlushTime: time.Now(),
	}
}

func (s *Stats) RecordBlock(block bstream.BlockRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastBlock = block
}

func (s *Stats) LastBlock() bstream.BlockRef {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastBlock
}

func (s *Stats) RecordRunningFromTier1(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runningFromTier1 = v
}

func (s *Stats) RecordBlockTime(t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastBlockTime = t
}

func (s *Stats) RecordFlush(duration time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastFlushTime = time.Now()
	s.bufferedRows = 0
	s.dbFlushAvgDuration.AddDuration(duration)
}

func (s *Stats) UpdateBufferedRows(count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bufferedRows = count
}

func (s *Stats) Start(each time.Duration, cursor *sink.Cursor) {
	if !cursor.IsBlank() {
		s.RecordBlock(cursor.Block())
	}

	if s.IsTerminating() || s.IsTerminated() {
		panic("already shutdown, refusing to start again")
	}

	go func() {
		ticker := time.NewTicker(each)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				s.LogNow()
			case <-s.Terminating():
				return
			}
		}
	}()
}

func (s *Stats) LogNow() {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Logging fields order is important as it affects the final rendering, we carefully ordered
	// them so the development logs looks nicer.
	fields := []zap.Field{
		zap.Stringer("db_flush_rate", s.dbFlushRate),
		zap.Stringer("db_flush_duration_rate", s.dbFlushAvgDuration),
		zap.Uint64("flushed_rows", s.flushedRows.ValueUint()),
		zap.Stringer("db_flushed_rows_rate", s.dbFlushedRowsRate),
		zap.Int("buffered_rows", s.bufferedRows),
		zap.Duration("time_since_last_flush", time.Since(s.lastFlushTime)),
		zap.Stringer("last_block", s.lastBlock),
		zap.Bool("running_from_tier1", s.runningFromTier1),
	}
	if !s.lastBlockTime.IsZero() {
		fields = append(fields, zap.Duration("drift", time.Since(s.lastBlockTime)))
	}
	s.logger.Info("postgres sink stats", fields...)
}

func (s *Stats) Close() {
	s.Shutdown(nil)
}

type unsetBlockRef struct{}

func (unsetBlockRef) ID() string     { return "" }
func (unsetBlockRef) Num() uint64    { return 0 }
func (unsetBlockRef) String() string { return "<Unset>" }
