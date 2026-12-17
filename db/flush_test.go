package db

import (
	"context"
	"testing"
	"time"

	sink "github.com/streamingfast/substreams-sink"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFlushDoesNotRetryOnceCanceled(t *testing.T) {
	l, tx := NewTestLoader(zlog, tracer, "testschema", TestTables("testschema"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	_, err := l.Flush(ctx, "hash", sink.NewBlankCursor(), 0)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []string{"ROLLBACK"}, tx.Results())
	assert.Less(t, time.Since(start), l.sleepBetweenFlushRetries)
}

func TestFlushContextHidesItsDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()

	hidden := withoutDeadline{ctx}
	_, hasDeadline := hidden.Deadline()
	assert.False(t, hasDeadline)

	// It still ends with it, as do the contexts derived from it
	derived, cancelDerived := context.WithCancel(hidden)
	defer cancelDerived()
	<-derived.Done()
	assert.ErrorIs(t, derived.Err(), context.DeadlineExceeded)
}
