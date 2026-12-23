/*
Copyright 2023 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sqlite

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/nameresolution"
	"github.com/dapr/kit/logger"
)

func TestSqliteNameResolver(t *testing.T) {
	nr := NewResolver(logger.NewLogger("test")).(*resolver)

	t.Run("Init", func(t *testing.T) {
		err := nr.Init(t.Context(), nameresolution.Metadata{
			Instance: nameresolution.Instance{
				Address:          "127.0.0.1",
				DaprInternalPort: 1234,
				AppID:            "myapp",
			},
			Configuration: map[string]string{
				"connectionString": ":memory:",
				"cleanupInterval":  "0",
				"updateInterval":   "120s",
			},
		})

		require.NoError(t, err)
	})

	require.False(t, t.Failed(), "Cannot continue if init step failed")

	t.Run("Populate test data", func(t *testing.T) {
		// Note updateInterval is 120s
		now := time.Now().Unix()
		rows := [][]any{
			{"2cb5f837", "1.1.1.1:1", "app-1", "", now},
			{"4d1e7b11", "1.1.1.1:2", "app-1", "", now},
			{"05add1fa", "1.1.1.1:3", "app-1", "", now},
			{"f1b24d4b", "2.2.2.2:1", "app-2", "", now},
			{"23fb164f", "2.2.2.2:2", "app-2", "", now - 200},
			{"db50a29e", "3.3.3.3:1", "app-3", "", now},
			{"eef793d4", "4.4.4.4:1", "app-4", "", now - 200},
			{"ef06eb49", "5.5.5.5:1", "app-5", "", now},
			{"b0e6cd89", "6.6.6.6:1", "app-6", "", now},
			{"36e99c68", "7.7.7.7:1", "app-7", "", now},
			{"f77ed318", "8.8.8.8:1", "app-8", "", now - 100},
		}
		for i, r := range rows {
			_, err := nr.db.Exec("INSERT INTO hosts VALUES (?, ?, ?, ?, ?)", r...)
			require.NoErrorf(t, err, "Failed to insert row %d", i)
		}
	})

	if t.Failed() {
		_ = nr.Close()
		require.Fail(t, "Cannot continue if populate test data step failed")
	}

	t.Run("Resolve", func(t *testing.T) {
		type testCase struct {
			appID       string
			expectEmpty bool
			expectOne   string
			expectAny   []string
		}
		tt := map[string]testCase{
			"single host resolved 1": {appID: "app-5", expectOne: "5.5.5.5:1"},
			"single host resolved 2": {appID: "app-8", expectAny: []string{"8.8.8.8:1"}}, // Use expectAny to make the test run multiple times
			"not found":              {appID: "notfound", expectEmpty: true},
			"host expired":           {appID: "app-4", expectEmpty: true},
			"multiple hosts found":   {appID: "app-1", expectAny: []string{"1.1.1.1:1", "1.1.1.1:2", "1.1.1.1:3"}},
			"one host expired":       {appID: "app-2", expectAny: []string{"2.2.2.2:1"}}, // Use expectAny to make the test run multiple times
		}
		for name, tc := range tt {
			t.Run(name, func(t *testing.T) {
				if len(tc.expectAny) == 0 {
					res, err := nr.ResolveID(t.Context(), nameresolution.ResolveRequest{ID: tc.appID})

					if tc.expectEmpty {
						require.Error(t, err)
						require.ErrorIs(t, err, ErrNoHost)
						require.Empty(t, res)
					} else {
						require.NoError(t, err)
						require.Equal(t, tc.expectOne, res)
					}
				} else {
					for i := range 20 {
						res, err := nr.ResolveID(t.Context(), nameresolution.ResolveRequest{ID: tc.appID})
						require.NoErrorf(t, err, "Error on iteration %d", i)
						require.Contains(t, tc.expectAny, res)
					}
				}
			})
		}
	})

	// Simulate the ticker
	t.Run("Renew registration", func(t *testing.T) {
		t.Run("Succeess", func(t *testing.T) {
			const addr = "127.0.0.1:1234"

			// Get current last_update value
			var lastUpdate int
			err := nr.db.QueryRow("SELECT last_update FROM hosts WHERE address = ?", addr).Scan(&lastUpdate)
			require.NoError(t, err)

			// Must sleep for 1s
			time.Sleep(time.Second)

			// Renew
			err = nr.doRenewRegistration(t.Context(), addr)
			require.NoError(t, err)

			// Get updated last_update
			var newLastUpdate int
			err = nr.db.QueryRow("SELECT last_update FROM hosts WHERE address = ?", addr).Scan(&newLastUpdate)
			require.NoError(t, err)

			// Should have increased
			require.Greater(t, newLastUpdate, lastUpdate)
		})

		t.Run("Lost registration", func(t *testing.T) {
			// Renew
			err := nr.doRenewRegistration(t.Context(), "fail")
			require.Error(t, err)
			require.ErrorIs(t, err, errRegistrationLost)
		})
	})

	t.Run("Close", func(t *testing.T) {
		err := nr.Close()
		require.NoError(t, err)
	})
}

func TestSqliteNameResolverCleanup(t *testing.T) {
	nr := NewResolver(logger.NewLogger("test")).(*resolver)

	// Use a file so this test does not share the process-wide in-memory database
	err := nr.Init(t.Context(), nameresolution.Metadata{
		Instance: nameresolution.Instance{
			Address:          "127.0.0.1",
			DaprInternalPort: 1234,
			AppID:            "myapp",
		},
		Configuration: map[string]string{
			"connectionString": filepath.Join(t.TempDir(), "nr.db"),
			"cleanupInterval":  "1h",
			"updateInterval":   "120s",
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, nr.Close())
	})

	insertHost := func(t *testing.T, address string, age int64) {
		t.Helper()
		_, err := nr.db.Exec("INSERT INTO hosts VALUES (?, ?, ?, ?, ?)",
			address, address, "app-"+address, "", time.Now().Unix()-age)
		require.NoError(t, err)
	}
	hostExists := func(t *testing.T, address string) bool {
		t.Helper()
		var n int
		err := nr.db.QueryRow("SELECT COUNT(*) FROM hosts WHERE address = ?", address).Scan(&n)
		require.NoError(t, err)
		return n > 0
	}

	// Note updateInterval is 120s
	insertHost(t, "live:1", 0)
	insertHost(t, "recent:1", 100)
	insertHost(t, "stale:1", 1000)

	t.Run("deletes only expired hosts", func(t *testing.T) {
		require.NoError(t, nr.gc.CleanupExpired())

		assert.True(t, hostExists(t, "127.0.0.1:1234"), "own registration must be kept")
		assert.True(t, hostExists(t, "live:1"), "live host must be kept")
		assert.True(t, hostExists(t, "recent:1"), "recent host must be kept")
		assert.False(t, hostExists(t, "stale:1"), "stale host must be deleted")
	})

	t.Run("skips a run before the cleanup interval has passed", func(t *testing.T) {
		insertHost(t, "stale:2", 1000)
		require.NoError(t, nr.gc.CleanupExpired())

		assert.True(t, hostExists(t, "stale:2"), "cleanup must not run again so soon")
	})

	t.Run("runs again after the cleanup interval has passed", func(t *testing.T) {
		_, err := nr.db.Exec("UPDATE metadata SET value = datetime('now', '-2 hours') WHERE key = 'nr-last-cleanup'")
		require.NoError(t, err)
		require.NoError(t, nr.gc.CleanupExpired())

		assert.False(t, hostExists(t, "stale:2"), "stale host must be deleted")
		assert.True(t, hostExists(t, "live:1"), "live host must be kept")
	})
}

func TestSqliteNameResolverCleanupBoundary(t *testing.T) {
	nr := NewResolver(logger.NewLogger("test")).(*resolver)

	err := nr.Init(t.Context(), nameresolution.Metadata{
		Instance: nameresolution.Instance{
			Address:          "127.0.0.1",
			DaprInternalPort: 1234,
			AppID:            "myapp",
		},
		Configuration: map[string]string{
			"connectionString": filepath.Join(t.TempDir(), "nr.db"),
			"cleanupInterval":  "1h",
			"updateInterval":   "120s",
			"timeout":          "5s",
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, nr.Close())
	})

	// Threshold is updateInterval (120s) + timeout (5s) + cleanupSafetyMargin (1s) = 126s
	now := time.Now().Unix()
	_, err = nr.db.Exec("INSERT INTO hosts VALUES ('in-grace', 'in-grace', 'app', '', ?), ('expired', 'expired', 'app', '', ?)",
		now-123, now-130)
	require.NoError(t, err)

	require.NoError(t, nr.gc.CleanupExpired())

	var addresses []string
	rows, err := nr.db.Query("SELECT address FROM hosts ORDER BY address")
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var a string
		require.NoError(t, rows.Scan(&a))
		addresses = append(addresses, a)
	}
	require.NoError(t, rows.Err())

	// A host past updateInterval but within the timeout and safety margin may still be renewing, so it is kept
	assert.Equal(t, []string{"127.0.0.1:1234", "in-grace"}, addresses)
}

func TestFirstRenewalDelay(t *testing.T) {
	d := 3 * time.Second
	for range 1000 {
		got := firstRenewalDelay(d)
		require.GreaterOrEqual(t, got, d/2)
		require.LessOrEqual(t, got, d)
	}

	// Too small to jitter
	assert.Equal(t, time.Duration(1), firstRenewalDelay(1))
}

// initWithBlockedRenewals returns a resolver whose renewals fail until the block_renewal trigger is dropped
// Each failed attempt adds a row to the attempts table, because RAISE(FAIL) keeps earlier changes of the statement
func initWithBlockedRenewals(t *testing.T, updateInterval string, timeout string) *resolver {
	t.Helper()

	nr := NewResolver(logger.NewLogger("test")).(*resolver)
	err := nr.Init(t.Context(), nameresolution.Metadata{
		Instance: nameresolution.Instance{
			Address:          "127.0.0.1",
			DaprInternalPort: 1234,
			AppID:            "myapp",
		},
		Configuration: map[string]string{
			"connectionString": filepath.Join(t.TempDir(), "nr.db"),
			"cleanupInterval":  "0",
			"updateInterval":   updateInterval,
			"timeout":          timeout,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, nr.Close())
	})

	for _, query := range []string{
		"UPDATE hosts SET last_update = 0",
		"CREATE TABLE attempts (id INTEGER PRIMARY KEY)",
		`CREATE TRIGGER block_renewal BEFORE UPDATE ON hosts BEGIN
			INSERT INTO attempts (id) VALUES (NULL);
			SELECT RAISE(FAIL, 'blocked');
		END`,
	} {
		_, err = nr.db.Exec(query)
		require.NoError(t, err)
	}

	return nr
}

func waitForRenewalAttempt(t *testing.T, nr *resolver) {
	t.Helper()
	require.Eventually(t, func() bool {
		var n int
		err := nr.db.QueryRow("SELECT COUNT(*) FROM attempts").Scan(&n)
		return err == nil && n > 0
	}, 10*time.Second, 10*time.Millisecond, "no renewal was attempted")
}

func TestSqliteNameResolverRenewsAfterFailure(t *testing.T) {
	nr := initWithBlockedRenewals(t, "3s", "1s")
	waitForRenewalAttempt(t, nr)

	// Let the first renewal use up its timeout (1s) and fail
	// The second one starts 2s after the first
	time.Sleep(1500 * time.Millisecond)

	_, err := nr.db.Exec("DROP TRIGGER block_renewal")
	require.NoError(t, err)

	assert.Eventually(t, func() bool {
		var lastUpdate int64
		err := nr.db.QueryRow("SELECT last_update FROM hosts WHERE registration_id = ?", nr.registrationID).Scan(&lastUpdate)
		return err == nil && lastUpdate > 0
	}, 10*time.Second, 50*time.Millisecond, "a later renewal must run after one fails")
}

func TestSqliteNameResolverCloseCancelsRenewal(t *testing.T) {
	// The blocked renewal retries for the whole timeout (10s) unless Close cancels it
	nr := initWithBlockedRenewals(t, "12s", "10s")
	waitForRenewalAttempt(t, nr)

	start := time.Now()
	require.NoError(t, nr.Close())
	assert.Less(t, time.Since(start), 2*time.Second, "Close must cancel the renewal in progress")
}

func TestSqliteNameResolverInitFailure(t *testing.T) {
	md := func(dbPath string) nameresolution.Metadata {
		return nameresolution.Metadata{
			Instance: nameresolution.Instance{
				Address:          "127.0.0.1",
				DaprInternalPort: 1234,
				AppID:            "myapp",
			},
			Configuration: map[string]string{
				"connectionString": dbPath,
				"cleanupInterval":  "1h",
				"busyTimeout":      "100ms",
			},
		}
	}
	execRaw := func(t *testing.T, dbPath string, query string) {
		t.Helper()
		db, err := sql.Open("sqlite", "file:"+dbPath)
		require.NoError(t, err)
		defer db.Close()
		_, err = db.Exec(query)
		require.NoError(t, err)
	}

	t.Run("migration failure keeps the database open", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "nr.db")
		// A hosts table that the migrations did not create makes migration 0 fail
		execRaw(t, dbPath, "CREATE TABLE hosts (id INTEGER)")

		nr := NewResolver(logger.NewLogger("test")).(*resolver)
		err := nr.Init(t.Context(), md(dbPath))
		require.ErrorContains(t, err, "failed to perform migrations")
		t.Cleanup(func() { require.NoError(t, nr.Close()) })
		require.NotNil(t, nr.db)
		require.NoError(t, nr.db.PingContext(t.Context()))
	})

	t.Run("lookups work after a busy database fails the migrations", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "nr.db")

		// Run the migrations once, so the hosts table exists
		first := NewResolver(logger.NewLogger("test")).(*resolver)
		require.NoError(t, first.Init(t.Context(), md(dbPath)))
		require.NoError(t, first.Close())

		// Hold the write lock on another connection for longer than busyTimeout
		// Closing db also releases the lock if the test fails before the rollback
		db, err := sql.Open("sqlite", "file:"+dbPath)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		_, err = conn.ExecContext(t.Context(), "BEGIN EXCLUSIVE")
		require.NoError(t, err)

		nr := NewResolver(logger.NewLogger("test")).(*resolver)
		err = nr.Init(t.Context(), md(dbPath))
		require.ErrorContains(t, err, "failed to perform migrations")
		require.ErrorContains(t, err, "SQLITE_BUSY")
		t.Cleanup(func() { require.NoError(t, nr.Close()) })

		_, err = conn.ExecContext(t.Context(), "ROLLBACK")
		require.NoError(t, err)

		execRaw(t, dbPath, "INSERT INTO hosts VALUES ('other', 'other:1', 'otherapp', '', unixepoch(CURRENT_TIMESTAMP))")
		addr, err := nr.ResolveID(t.Context(), nameresolution.ResolveRequest{ID: "otherapp"})
		require.NoError(t, err)
		assert.Equal(t, "other:1", addr)
	})

	t.Run("registration failure keeps the database open for lookups", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "nr.db")

		// Run the migrations once, then block inserts into the hosts table
		first := NewResolver(logger.NewLogger("test")).(*resolver)
		require.NoError(t, first.Init(t.Context(), md(dbPath)))
		require.NoError(t, first.Close())
		execRaw(t, dbPath, "CREATE TRIGGER block_insert BEFORE INSERT ON hosts BEGIN SELECT RAISE(FAIL, 'blocked'); END")

		nr := NewResolver(logger.NewLogger("test")).(*resolver)
		err := nr.Init(t.Context(), md(dbPath))
		require.ErrorContains(t, err, "failed to register host")
		// daprd keeps the resolver after a failed Init and still calls ResolveID for outbound invocations
		t.Cleanup(func() { require.NoError(t, nr.Close()) })
		assert.Empty(t, nr.registrationID, "a host that was never registered must not be deregistered")

		execRaw(t, dbPath, "DROP TRIGGER block_insert")
		execRaw(t, dbPath, "INSERT INTO hosts VALUES ('other', 'other:1', 'otherapp', '', unixepoch(CURRENT_TIMESTAMP))")
		addr, err := nr.ResolveID(t.Context(), nameresolution.ResolveRequest{ID: "otherapp"})
		require.NoError(t, err)
		assert.Equal(t, "other:1", addr)
	})
}

func TestSqliteNameResolverClose(t *testing.T) {
	initResolver := func(t *testing.T) (*resolver, string) {
		t.Helper()

		dbPath := filepath.Join(t.TempDir(), "nr.db")
		nr := NewResolver(logger.NewLogger("test")).(*resolver)
		require.NoError(t, nr.Init(t.Context(), nameresolution.Metadata{
			Instance: nameresolution.Instance{
				Address:          "127.0.0.1",
				DaprInternalPort: 1234,
				AppID:            "myapp",
			},
			Configuration: map[string]string{
				"connectionString": dbPath,
				"cleanupInterval":  "0",
				"updateInterval":   "120s",
				"busyTimeout":      "100ms",
			},
		}))
		// Close can run twice, so this only releases the resolver on a failure path
		t.Cleanup(func() { require.NoError(t, nr.Close()) })
		return nr, dbPath
	}

	openDB := func(t *testing.T, dbPath string) *sql.DB {
		t.Helper()

		db, err := sql.Open("sqlite", "file:"+dbPath)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}

	type queryer interface {
		QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	}
	countHosts := func(t *testing.T, q queryer) int {
		t.Helper()

		var n int
		require.NoError(t, q.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM hosts WHERE address = ?", "127.0.0.1:1234").Scan(&n))
		return n
	}

	t.Run("deletes the host registration", func(t *testing.T) {
		nr, dbPath := initResolver(t)
		db := openDB(t, dbPath)
		require.Equal(t, 1, countHosts(t, db))

		require.NoError(t, nr.Close())
		assert.Equal(t, 0, countHosts(t, db))
	})

	t.Run("another connection holds the write lock", func(t *testing.T) {
		nr, dbPath := initResolver(t)

		conn, err := openDB(t, dbPath).Conn(t.Context())
		require.NoError(t, err)
		_, err = conn.ExecContext(t.Context(), "BEGIN EXCLUSIVE")
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := conn.ExecContext(context.Background(), "ROLLBACK")
			require.NoError(t, err)
			require.NoError(t, conn.Close())
		})

		require.NoError(t, nr.Close())
		// The deregistration failed, so the row is still there
		assert.Equal(t, 1, countHosts(t, conn))
	})

	t.Run("the registration is already deleted", func(t *testing.T) {
		nr, dbPath := initResolver(t)

		_, err := openDB(t, dbPath).ExecContext(t.Context(), "DELETE FROM hosts")
		require.NoError(t, err)

		require.NoError(t, nr.Close())
	})
}
