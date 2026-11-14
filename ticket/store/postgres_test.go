package store_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hpcsc/push"
	"github.com/hpcsc/push/ticket"
	"github.com/hpcsc/push/ticket/store"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

func TestPostgres(t *testing.T) {
	testStore(t, func(t *testing.T, ttl time.Duration) ticket.Store {
		return store.NewPostgres(openDatabase(t), ttl)
	})

	t.Run("delete expired", func(t *testing.T) {
		t.Run("deletes only the tickets that expired", func(t *testing.T) {
			db := openDatabase(t)
			_, err := store.NewPostgres(db, -time.Second).Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)
			tickets := store.NewPostgres(db, time.Minute)
			valid, err := tickets.Issue(context.Background(), push.Auth{User: "bob"})
			require.NoError(t, err)

			deleted, err := tickets.DeleteExpired(context.Background())

			require.NoError(t, err)
			require.Equal(t, int64(1), deleted)
			auth, err := tickets.Redeem(context.Background(), valid)
			require.NoError(t, err)
			require.Equal(t, "bob", auth.User)
		})
	})
}

// openDatabase creates a new schema with the ticket table in the database of TEST_DATABASE_URL, and drops the
// schema when the test ends.
func openDatabase(t *testing.T) *sql.DB {
	t.Helper()

	address := os.Getenv("TEST_DATABASE_URL")
	if address == "" {
		t.Skip("TEST_DATABASE_URL is not set: task test starts Postgres and sets it")
	}

	admin, err := sql.Open("pgx", address)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })

	schema := "test_" + strings.ToLower(rand.Text())
	_, err = admin.Exec("CREATE SCHEMA " + schema)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = admin.Exec("DROP SCHEMA " + schema + " CASCADE") })

	parsed, err := url.Parse(address)
	require.NoError(t, err)
	query := parsed.Query()
	query.Set("search_path", schema)
	parsed.RawQuery = query.Encode()

	db, err := sql.Open("pgx", parsed.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// open the connections before the test, so that the callers of a test can reach the database at the same time
	db.SetMaxIdleConns(10)
	pings := make(chan error, 10)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() { pings <- db.Ping() })
	}
	wg.Wait()
	close(pings)
	for err := range pings {
		require.NoError(t, err)
	}

	_, err = db.Exec(store.PostgresSchema)
	require.NoError(t, err)

	return db
}
