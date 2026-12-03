package sqlite_test

import (
	"context"
	"testing"

	"ella.to/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpenConnIsPreparedAndOwned(t *testing.T) {
	db := newFileDB(t, sqlite.WithCacheSize(1234))
	ctx := context.Background()

	conn, err := db.OpenConn(ctx)
	require.NoError(t, err)

	// prepared like the pooled connections
	stmt, err := conn.Prepare(ctx, "PRAGMA cache_size;")
	require.NoError(t, err)
	_, err = stmt.Step()
	require.NoError(t, err)
	assert.Equal(t, int64(-1234), stmt.ColumnInt64(0))
	require.NoError(t, stmt.Reset())

	// it is not one of the pool's: every pooled reader is still free
	held := make([]*sqlite.Conn, 0, 4)
	for range 4 {
		c, err := db.Conn(ctx)
		require.NoError(t, err)
		held = append(held, c)
	}
	for _, c := range held {
		c.Done()
	}

	require.NoError(t, conn.Close())
	require.NoError(t, conn.Close(), "closing twice is a no-op")

	pooled, err := db.Conn(ctx)
	require.NoError(t, err)
	defer pooled.Done()
	assert.Error(t, pooled.Close(), "a pooled connection goes back with Done")
}

func TestOpenConnInterruptedByContext(t *testing.T) {
	db := newFileDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	conn, err := db.OpenConn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	cancel()
	stmt, err := conn.Prepare(context.Background(), "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c;")
	if err == nil {
		_, err = stmt.Step()
	}
	assert.Error(t, err, "statements stop once the context is done")
}
