package db

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetPrimaryKey(t *testing.T) {
	tests := []struct {
		name        string
		in          []*ColumnInfo
		expectOut   map[string]string
		expectError bool
	}{
		{
			name:        "no primkey error",
			expectError: true,
		},
		{
			name: "more than one primkey error",
			in: []*ColumnInfo{
				{
					name: "one",
				},
				{
					name: "two",
				},
			},
			expectError: true,
		},
		{
			name: "single than primkey ok",
			in: []*ColumnInfo{
				{
					name: "id",
				},
			},
			expectOut: map[string]string{
				"id": "testval",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			l := &Loader{
				tables: map[string]*TableInfo{
					"test": {
						primaryColumns: test.in,
					},
				},
			}
			out, err := l.GetPrimaryKey("test", "testval")
			if test.expectError {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectOut, out)
			}

		})
	}

}

func TestUpsertUsesInsertForInsertOnlyDialects(t *testing.T) {
	l, err := NewLoader("clickhouse://user:pass@localhost:9000/testschema", 0, 0, 0, OnModuleHashMismatchIgnore, nil, zlog, tracer)
	require.NoError(t, err)

	l.tables = TestTables("testschema")

	err = l.Upsert("xfer", map[string]string{"id": "1234"}, map[string]string{"from": "sender1", "to": "receiver1"}, 10, nil)
	require.NoError(t, err)

	entry, found := l.entries.Get("xfer")
	require.True(t, found)

	op, found := entry.Get("1234@10")
	require.True(t, found)
	assert.Equal(t, OperationTypeInsert, op.opType)
	assert.Equal(t, map[string]string{"from": "sender1", "id": "1234", "to": "receiver1"}, op.data)
}

func TestInsertKeepsARowPerBlockForInsertOnlyDialects(t *testing.T) {
	l, err := NewLoader("clickhouse://user:pass@localhost:9000/testschema", 0, 0, 0, OnModuleHashMismatchIgnore, nil, zlog, tracer)
	require.NoError(t, err)

	l.tables = TestTables("testschema")

	// Blocks 10 to 12 wait for the same flush. Key 1234 is written in each of them, and twice in
	// block 12; key 2345 only in block 10.
	insert := func(id, from string, blockNum uint64) {
		require.NoError(t, l.Insert("xfer", map[string]string{"id": id}, map[string]string{"from": from, "to": "receiver"}, blockNum, nil))
	}
	insert("1234", "sender10", 10)
	insert("2345", "sender10", 10)
	require.NoError(t, l.Upsert("xfer", map[string]string{"id": "1234"}, map[string]string{"from": "sender11", "to": "receiver"}, 11, nil))
	insert("1234", "sender12", 12)
	insert("1234", "sender12-last", 12)

	assert.Equal(t, 4, l.GetBufferedRowCount())

	// The rows exactly as the ClickHouse flush sends them, columns sorted by name (from, id, to):
	// one per key and block, in block order, the last write winning within a block.
	entry, found := l.entries.Get("xfer")
	require.True(t, found)

	var rows [][]any
	for pair := entry.Oldest(); pair != nil; pair = pair.Next() {
		values, err := convertOpToClickhouseValues(pair.Value)
		require.NoError(t, err)
		rows = append(rows, values)
	}

	assert.Equal(t, [][]any{
		{"sender10", "1234", "receiver"},
		{"sender10", "2345", "receiver"},
		{"sender11", "1234", "receiver"},
		{"sender12-last", "1234", "receiver"},
	}, rows)
}

func TestOperationsOfReversibleBlocksAreNotMerged(t *testing.T) {
	upsertBlocks := func(t *testing.T, handleReorgs bool) (senders []string) {
		l, err := NewLoader("psql://x:5432/x", 0, 0, 0, OnModuleHashMismatchIgnore, &handleReorgs, zlog, tracer)
		require.NoError(t, err)
		l.tables = TestTables("testschema")

		// Blocks 12 and 13 can still be undone when they are received, while blocks 14 and 15 are final already
		for _, block := range []struct {
			num        uint64
			reversible bool
		}{{10, false}, {11, false}, {12, true}, {12, true}, {13, true}, {14, false}, {15, false}} {
			var reversibleBlockNum *uint64
			if block.reversible {
				reversibleBlockNum = &block.num
			}
			require.NoError(t, l.Upsert("xfer", map[string]string{"id": "1"}, map[string]string{"from": fmt.Sprint(block.num)}, block.num, reversibleBlockNum))
		}

		entries, found := l.entries.Get("xfer")
		require.True(t, found)
		for entry := entries.Oldest(); entry != nil; entry = entry.Next() {
			senders = append(senders, entry.Value.data["from"])
		}
		return senders
	}

	assert.Equal(t, []string{"11", "12", "13", "15"}, upsertBlocks(t, true))
	assert.Equal(t, []string{"15"}, upsertBlocks(t, false), "with an undo buffer, the database never handles an undo")
}
