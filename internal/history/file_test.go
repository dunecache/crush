package history

import (
	"database/sql"
	"testing"

	"github.com/charmbracelet/crush/internal/db"
	"github.com/stretchr/testify/require"
)

func newTestHistoryService(t *testing.T) (Service, *sql.DB) {
	t.Helper()
	dataDir := t.TempDir()
	t.Cleanup(func() { _ = db.Release(dataDir) })
	conn, err := db.Connect(t.Context(), dataDir)
	require.NoError(t, err)
	return NewService(db.New(conn), conn), conn
}

func mustCreateSessionRows(t *testing.T, conn *sql.DB, ids ...string) {
	t.Helper()
	for _, id := range ids {
		_, err := conn.ExecContext(t.Context(), `INSERT INTO sessions (id, title, updated_at, created_at) VALUES (?, ?, 0, 0)`, id, id)
		require.NoError(t, err)
	}
}

// TestCreateVersionPerSessionSequence verifies version numbers are scoped
// per (session, path), not global across sessions sharing a path (#32).
func TestCreateVersionPerSessionSequence(t *testing.T) {
	t.Parallel()

	svc, conn := newTestHistoryService(t)
	mustCreateSessionRows(t, conn, "sess-a", "sess-b")

	a1, err := svc.CreateVersion(t.Context(), "sess-a", "/tmp/f.txt", "a1")
	require.NoError(t, err)
	a2, err := svc.CreateVersion(t.Context(), "sess-a", "/tmp/f.txt", "a2")
	require.NoError(t, err)
	// Session B starts its own sequence for the same path.
	b1, err := svc.CreateVersion(t.Context(), "sess-b", "/tmp/f.txt", "b1")
	require.NoError(t, err)

	require.EqualValues(t, 0, a1.Version)
	require.EqualValues(t, 1, a2.Version)
	require.EqualValues(t, 0, b1.Version, "versions must be per-session, not global")

	got, err := svc.GetByPathAndSession(t.Context(), "/tmp/f.txt", "sess-b")
	require.NoError(t, err)
	require.Equal(t, "b1", got.Content)
}
