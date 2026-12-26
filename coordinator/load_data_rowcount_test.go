//go:build sqlite_preupdate_hook
// +build sqlite_preupdate_hook

package coordinator_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestLoadDataReportsEveryRow pins that LOAD DATA into a table replicated as a
// statement reports the rows it loads, like the INSERTs of a narrow table do.
func TestLoadDataReportsEveryRow(t *testing.T) {
	const load = "LOAD DATA LOCAL INFILE 'rows.csv' INTO TABLE bulk FIELDS TERMINATED BY ',' IGNORE 1 LINES (id, name)"

	rowsIn := func(t *testing.T, s *noopDMLSetup) (n int) {
		t.Helper()
		require.NoError(t, s.conn.QueryRow("SELECT COUNT(*) FROM bulk").Scan(&n))
		return n
	}
	setup := func(t *testing.T) *noopDMLSetup {
		t.Helper()
		s := setupNoopDML(t)
		_, err := s.handler.HandleQuery(s.session, "CREATE TABLE bulk (id BIGINT PRIMARY KEY, name TEXT)", nil)
		require.NoError(t, err)
		return s
	}

	t.Run("autocommit", func(t *testing.T) {
		s := setup(t)
		rs, err := s.handler.HandleLoadData(s.session, load, []byte("id,name\n1,a\n2,b\n3,c\n4,d\n5,e\n"))
		require.NoError(t, err)
		require.EqualValues(t, 5, rs.RowsAffected)
		require.Equal(t, 5, rowsIn(t, s))
	})

	t.Run("in a transaction", func(t *testing.T) {
		s := setup(t)
		_, err := s.handler.HandleQuery(s.session, "BEGIN", nil)
		require.NoError(t, err)
		rs, err := s.handler.HandleLoadData(s.session, load, []byte("id,name\n1,a\n2,b\n3,c\n"))
		require.NoError(t, err)
		require.EqualValues(t, 3, rs.RowsAffected)
		_, err = s.handler.HandleQuery(s.session, "COMMIT", nil)
		require.NoError(t, err)
		require.Equal(t, 3, rowsIn(t, s))
	})

	t.Run("no rows", func(t *testing.T) {
		s := setup(t)
		rs, err := s.handler.HandleLoadData(s.session, load, []byte("id,name\n"))
		require.NoError(t, err)
		require.Zero(t, rs.RowsAffected)
	})

	t.Run("a row that does not fit the column list", func(t *testing.T) {
		s := setup(t)
		_, err := s.handler.HandleLoadData(s.session, load, []byte("id,name\n1,a\n2\n"))
		require.ErrorContains(t, err, "row column mismatch")
		require.Zero(t, rowsIn(t, s))
	})
}
