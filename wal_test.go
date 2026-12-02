package sqlite_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"ella.to/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pragmaText(t *testing.T, db *sqlite.Database, name string) string {
	t.Helper()
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Done()
	stmt, err := conn.PrepareTransient(context.Background(), "PRAGMA "+name+";")
	require.NoError(t, err)
	defer stmt.Finalize()
	hasRow, err := stmt.Step()
	require.NoError(t, err)
	require.True(t, hasRow)
	return stmt.ColumnText(0)
}

func TestFileDatabaseIsInWALMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.db")
	db, err := sqlite.New(context.Background(), sqlite.WithFile(path), sqlite.WithPoolSize(4))
	require.NoError(t, err)
	defer db.Close()

	assert.Equal(t, "wal", pragmaText(t, db, "journal_mode"))

	require.NoError(t, sqlite.RunScript(context.Background(), db, "CREATE TABLE t (v INTEGER);"))
	require.NoError(t, db.Write(context.Background(), func(ctx context.Context, conn *sqlite.Conn) error {
		return conn.ExecScript("INSERT INTO t (v) VALUES (1);")
	}))

	// committed pages go to the log, not the database file, until a checkpoint
	_, err = os.Stat(path + "-wal")
	assert.NoError(t, err, "a write in WAL mode leaves a -wal file next to the database")
	_, err = os.Stat(path + "-shm")
	assert.NoError(t, err, "WAL mode keeps its index in a -shm file")
}

// TestWALReaderRunsDuringWrite is the property WAL exists for: a reader is not
// blocked by a writer that holds an open transaction, and it sees the last
// committed snapshot, not the writer's uncommitted rows.
func TestWALReaderRunsDuringWrite(t *testing.T) {
	db := newFileDB(t)
	ctx := context.Background()
	require.NoError(t, sqlite.RunScript(ctx, db, "CREATE TABLE t (v INTEGER); INSERT INTO t (v) VALUES (1);"))

	inWrite := make(chan struct{})
	releaseWrite := make(chan struct{})
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			if err := conn.ExecScript("INSERT INTO t (v) VALUES (2);"); err != nil {
				close(inWrite)
				return err
			}
			close(inWrite)
			<-releaseWrite
			return nil
		})
	}()

	<-inWrite
	var seen int64
	readDone := make(chan error, 1)
	go func() {
		readDone <- db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			seen = countOne(t, conn, "SELECT count(*) AS c FROM t;")
			return nil
		})
	}()

	// the reader has to finish while the write transaction is still open;
	// releasing the writer only afterwards keeps a blocked reader from
	// passing by waiting for the commit
	select {
	case err := <-readDone:
		close(releaseWrite)
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		close(releaseWrite)
		<-readDone
		<-writeDone
		t.Fatal("a reader was blocked by an open write transaction")
	}
	assert.Equal(t, int64(1), seen, "the reader sees the snapshot before the uncommitted insert")
	require.NoError(t, <-writeDone)

	require.NoError(t, db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		assert.Equal(t, int64(2), countOne(t, conn, "SELECT count(*) AS c FROM t;"))
		return nil
	}))
}

func TestWALDataSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reopen.db")
	ctx := context.Background()

	db, err := sqlite.New(ctx, sqlite.WithFile(path), sqlite.WithPoolSize(2))
	require.NoError(t, err)
	require.NoError(t, sqlite.RunScript(ctx, db, "CREATE TABLE t (v INTEGER);"))
	for i := range 100 {
		require.NoError(t, db.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			stmt, err := conn.Prepare(ctx, "INSERT INTO t (v) VALUES (?);", i)
			if err != nil {
				return err
			}
			_, err = stmt.Step()
			return err
		}))
	}
	require.NoError(t, db.Close())

	db, err = sqlite.New(ctx, sqlite.WithFile(path), sqlite.WithPoolSize(2))
	require.NoError(t, err)
	defer db.Close()
	assert.Equal(t, "wal", pragmaText(t, db, "journal_mode"), "WAL mode is persistent in the database file")
	require.NoError(t, db.Read(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
		assert.Equal(t, int64(100), countOne(t, conn, "SELECT count(*) AS c FROM t;"))
		return nil
	}))
}
