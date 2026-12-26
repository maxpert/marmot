package db

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/maxpert/marmot/cfg"
	"github.com/stretchr/testify/require"
)

// openOutsideReader opens the file at path with a page cache of its own, as
// another process would, and holds a read transaction on it.
func openOutsideReader(t *testing.T, path string) *sql.Tx {
	t.Helper()
	reader, err := sql.Open("sqlite3", "file:"+path+"?cache=private")
	require.NoError(t, err)
	t.Cleanup(func() { reader.Close() })
	tx, err := reader.Begin()
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	var n int
	require.NoError(t, tx.QueryRow("SELECT count(*) FROM items").Scan(&n))
	return tx
}

func setupCheckpointTest(t *testing.T) (*DatabaseManager, *ReplicatedDatabase, string) {
	t.Helper()
	originalTimeout := cfg.Config.Transaction.LockWaitTimeoutSeconds
	cfg.Config.Transaction.LockWaitTimeoutSeconds = 1
	t.Cleanup(func() { cfg.Config.Transaction.LockWaitTimeoutSeconds = originalTimeout })

	dm, dataDir := setupTestDatabaseManager(t)
	t.Cleanup(func() { dm.Close() })
	require.NoError(t, dm.CreateDatabase("app"))
	app, err := dm.GetDatabase("app")
	require.NoError(t, err)
	_, err = app.GetDB().Exec("CREATE TABLE items (id INTEGER PRIMARY KEY)")
	require.NoError(t, err)
	return dm, app, filepath.Join(dataDir, "databases", "app.db")
}

// A reader on an older snapshot stops the checkpoint short of the newest
// commits. The pragma reports that in its busy column only, and a copy of the
// main file then lacks those commits.
func TestSnapshotsRefuseAnIncompleteCheckpoint(t *testing.T) {
	dm, app, path := setupCheckpointTest(t)
	reader := openOutsideReader(t, path)
	_, err := app.GetDB().Exec("INSERT INTO items (id) VALUES (1)")
	require.NoError(t, err)

	_, _, err = dm.TakeSnapshotForDatabase(t.TempDir(), "app")
	require.ErrorIs(t, err, ErrCheckpointIncomplete)
	_, _, err = dm.TakeDatabaseSnapshotInfo("app")
	require.ErrorIs(t, err, ErrCheckpointIncomplete)
	_, _, err = dm.TakeSnapshot()
	require.ErrorIs(t, err, ErrCheckpointIncomplete)
	_, _, err = dm.TakeSnapshotToDir(t.TempDir())
	require.ErrorIs(t, err, ErrCheckpointIncomplete)

	require.NoError(t, reader.Rollback())
	info, _, err := dm.TakeSnapshotForDatabase(t.TempDir(), "app")
	require.NoError(t, err)
	require.Equal(t, 1, countItems(t, info.FullPath))
}

// A reader on the newest commit only keeps the WAL file from being truncated.
// Every frame is in the main file, so the snapshot is complete.
func TestSnapshotAllowsAReaderOnTheNewestCommit(t *testing.T) {
	dm, app, path := setupCheckpointTest(t)
	_, err := app.GetDB().Exec("INSERT INTO items (id) VALUES (1)")
	require.NoError(t, err)
	openOutsideReader(t, path)

	info, _, err := dm.TakeSnapshotForDatabase(t.TempDir(), "app")
	require.NoError(t, err)
	require.Equal(t, 1, countItems(t, info.FullPath))
}

func countItems(t *testing.T, path string) int {
	t.Helper()
	copied, err := sql.Open("sqlite3", "file:"+path+"?mode=ro")
	require.NoError(t, err)
	defer copied.Close()
	var n int
	require.NoError(t, copied.QueryRow("SELECT count(*) FROM items").Scan(&n))
	return n
}
