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
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"

	"github.com/dapr/components-contrib/common/authentication/sqlite"
	commonsql "github.com/dapr/components-contrib/common/component/sql"
	"github.com/dapr/components-contrib/nameresolution"
	"github.com/dapr/kit/logger"
)

// ErrNoHost is returned by ResolveID when no host can be found.
var ErrNoHost = errors.New("no host found with the given ID")

// Internally-used error to indicate the registration was lost
var errRegistrationLost = errors.New("host registration lost")

// cleanupSafetyMargin is added to the clean-up threshold on top of UpdateInterval + Timeout.
// It keeps a host whose renewal is still in progress when the clean-up runs.
// last_update has a resolution of one second, so one second is enough.
const cleanupSafetyMargin = time.Second

type resolver struct {
	logger         logger.Logger
	metadata       sqliteMetadata
	db             *sql.DB
	gc             commonsql.GarbageCollector
	registrationID string
	renewing       atomic.Bool
	closed         atomic.Bool
	closeCh        chan struct{}
	wg             sync.WaitGroup
}

// NewResolver creates a name resolver that is based on a SQLite DB.
func NewResolver(logger logger.Logger) nameresolution.Resolver {
	return &resolver{
		logger:  logger,
		closeCh: make(chan struct{}),
	}
}

// Init initializes the name resolver.
func (s *resolver) Init(ctx context.Context, md nameresolution.Metadata) error {
	if s.closed.Load() {
		return errors.New("component is closed")
	}

	err := s.metadata.InitWithMetadata(md)
	if err != nil {
		return err
	}

	connString, err := s.metadata.GetConnectionString(s.logger, sqlite.GetConnectionStringOpts{})
	if err != nil {
		// Already logged
		return err
	}

	// Show a warning if SQLite is configured with an in-memory DB
	if s.metadata.IsInMemoryDB() {
		s.logger.Warn("Configuring name resolution with an in-memory SQLite database. Service invocation across different apps will not work.")
	} else {
		s.logger.Infof("Configuring SQLite name resolution with path %s", connString[len("file:"):strings.Index(connString, "?")])
	}

	s.db, err = sql.Open("sqlite", connString)
	if err != nil {
		return fmt.Errorf("failed to create connection: %w", err)
	}

	// Performs migrations
	err = performMigrations(ctx, s.db, s.logger, migrationOptions{
		HostsTableName:    s.metadata.TableName,
		MetadataTableName: s.metadata.MetadataTableName,
	})
	if err != nil {
		// Keep the connection open: daprd keeps the resolver after a failed Init and calls ResolveID for outbound invocations
		// Migrations also fail when another sidecar holds the write lock, and lookups work again once it is released
		return fmt.Errorf("failed to perform migrations: %w", err)
	}

	// Init the background GC
	err = s.initGC()
	if err != nil {
		return err
	}

	// Register the host and update in background
	// If this fails, keep the connection open: daprd keeps the resolver after a failed Init and calls ResolveID for outbound invocations
	err = s.registerHost(ctx)
	if err != nil {
		return err
	}

	s.wg.Add(1)
	go s.renewRegistration() //nolint:gosec // G118: the registration is renewed until Close, not for the life of the init context.

	return nil
}

func (s *resolver) initGC() (err error) {
	s.gc, err = commonsql.ScheduleGarbageCollector(commonsql.GCOptions{
		Logger: s.logger,
		UpdateLastCleanupQuery: func(arg any) (string, any) {
			return fmt.Sprintf(`INSERT INTO %s (key, value)
				VALUES ('nr-last-cleanup', CURRENT_TIMESTAMP)
				ON CONFLICT (key)
				DO UPDATE SET value = CURRENT_TIMESTAMP
					-- unixepoch returns seconds; the garbage collector passes the interval in milliseconds
					WHERE (unixepoch(CURRENT_TIMESTAMP) - unixepoch(value)) * 1000 > ?;`,
				s.metadata.MetadataTableName,
			), arg
		},
		// ResolveID already ignores hosts older than UpdateInterval.
		// The extra Timeout + cleanupSafetyMargin keeps a host whose renewal is still in progress.
		DeleteExpiredValuesQuery: fmt.Sprintf(
			`DELETE FROM %s WHERE unixepoch(CURRENT_TIMESTAMP) - last_update >= %d`,
			s.metadata.TableName,
			int(s.metadata.UpdateInterval.Seconds())+
				int(math.Ceil(s.metadata.Timeout.Seconds()))+
				int(cleanupSafetyMargin/time.Second),
		),
		CleanupInterval: s.metadata.CleanupInterval,
		DB:              commonsql.AdaptDatabaseSQLConn(s.db),
	})
	return err
}

// Registers the host
func (s *resolver) registerHost(ctx context.Context) error {
	// Get the registration ID
	u, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("failed to generate registration ID: %w", err)
	}
	registrationID := u.String()

	queryCtx, queryCancel := context.WithTimeout(ctx, s.metadata.Timeout)
	defer queryCancel()

	// There's a unique index on address
	// We use REPLACE to take over any previous registration for that address
	// TODO: Add support for namespacing. See https://github.com/dapr/components-contrib/issues/3179
	_, err = s.db.ExecContext(queryCtx,
		fmt.Sprintf("REPLACE INTO %s (registration_id, address, app_id, namespace, last_update) VALUES (?, ?, ?, ?, unixepoch(CURRENT_TIMESTAMP))", s.metadata.TableName),
		registrationID, s.metadata.GetAddress(), s.metadata.appID, "",
	)
	if err != nil {
		return fmt.Errorf("failed to register host: %w", err)
	}

	// Set only on success, so Close does not try to deregister a host that was never registered
	s.registrationID = registrationID

	return nil
}

// In backgrounds, periodically renews the host's registration
// Should be invoked in a background goroutine
func (s *resolver) renewRegistration() {
	defer s.wg.Done()

	addr := s.metadata.GetAddress()

	// Update every UpdateInterval - Timeout
	// This is because the record has to be updated every UpdateInterval, but we allow up to "timeout" for it to be performed
	// The "- 1" subtracts one nanosecond, which only keeps the period strictly below UpdateInterval - Timeout
	// Validation requires UpdateInterval - Timeout >= 1s, so the period is always positive
	d := s.metadata.UpdateInterval - s.metadata.Timeout - 1
	s.logger.Debugf("Started renewing host registration in background with interval %v", s.metadata.UpdateInterval)

	// Sidecars that share a database and start together would otherwise renew at the same time
	// The first renewal is moved earlier by a random amount, which spreads the writes and never shortens the margin before expiry
	t := time.NewTimer(firstRenewalDelay(d))
	defer t.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for {
		select {
		case <-s.closeCh:
			// Component is closing
			s.logger.Debug("Stopped renewing host registration: component is closing")
			return

		case <-t.C:
			// Renew on the timer
			t.Reset(d)
			s.startRenewal(ctx, addr)
		}
	}
}

// firstRenewalDelay returns a random delay in [d/2, d] for the first renewal
func firstRenewalDelay(d time.Duration) time.Duration {
	if d/2 <= 0 {
		return d
	}
	return d - rand.N(d/2+1) //nolint:gosec // Jitter does not need a secure random source
}

// startRenewal renews the registration in a background goroutine
// It does nothing and returns false if the previous renewal is still running
// The period (UpdateInterval - Timeout) can be shorter than Timeout, so a slow renewal can still be running at the next tick
func (s *resolver) startRenewal(ctx context.Context, addr string) bool {
	if !s.renewing.CompareAndSwap(false, true) {
		s.logger.Debug("Skipped host registration renewal: the previous renewal is still running")
		return false
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.renewing.Store(false)

		err := s.doRenewRegistration(ctx, addr)
		if err != nil {
			// Log errors
			s.logger.Errorf("Failed to update host registration: %v", err)

			if errors.Is(err, errRegistrationLost) {
				// This means that our registration has been taken over by another host
				// It should never happen unless there's something really bad going on
				// Panicking here to force a restart of Dapr
				s.logger.Fatalf("Host registration lost")
			}
		}
	}()
	return true
}

func (s *resolver) doRenewRegistration(ctx context.Context, addr string) error {
	// We retry this query in case of database error, up to the timeout
	queryCtx, queryCancel := context.WithTimeout(ctx, s.metadata.Timeout)
	defer queryCancel()

	// We use string formatting here for the table name only
	//nolint:gosec
	query := fmt.Sprintf("UPDATE %s SET last_update = unixepoch(CURRENT_TIMESTAMP) WHERE registration_id = ? AND address = ?", s.metadata.TableName)

	b := backoff.WithContext(backoff.NewConstantBackOff(50*time.Millisecond), queryCtx)
	return backoff.Retry(func() error {
		res, err := s.db.ExecContext(queryCtx, query, s.registrationID, addr)
		if err != nil {
			return fmt.Errorf("database error: %w", err)
		}

		n, _ := res.RowsAffected()
		if n == 0 {
			// This is a permanent error
			return backoff.Permanent(errRegistrationLost)
		}

		return nil
	}, b)
}

// ResolveID resolves name to address.
func (s *resolver) ResolveID(ctx context.Context, req nameresolution.ResolveRequest) (addr string, err error) {
	queryCtx, queryCancel := context.WithTimeout(ctx, s.metadata.Timeout)
	defer queryCancel()

	//nolint:gosec
	q := fmt.Sprintf(
		// See: https://stackoverflow.com/a/24591696
		`SELECT address
		FROM %[1]s
		WHERE
			ROWID = (
				SELECT ROWID
				FROM %[1]s
				WHERE
					app_id = ?
					AND unixepoch(CURRENT_TIMESTAMP) - last_update < %[2]d
				ORDER BY RANDOM()
				LIMIT 1
			)`,
		s.metadata.TableName,
		int(s.metadata.UpdateInterval.Seconds()),
	)

	err = s.db.QueryRowContext(queryCtx, q, req.ID).Scan(&addr)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrNoHost
		}
		return "", fmt.Errorf("failed to look up address: %w", err)
	}

	return addr, nil
}

// Removes the registration for the host
func (s *resolver) deregisterHost(ctx context.Context) error {
	if s.registrationID == "" {
		// We never registered
		return nil
	}

	queryCtx, queryCancel := context.WithTimeout(ctx, s.metadata.Timeout)
	defer queryCancel()

	res, err := s.db.ExecContext(queryCtx,
		fmt.Sprintf("DELETE FROM %s WHERE registration_id = ? AND address = ?", s.metadata.TableName),
		s.registrationID, s.metadata.GetAddress(),
	)
	if err != nil {
		return fmt.Errorf("failed to unregister host: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errors.New("failed to unregister host: no row deleted")
	}

	return nil
}

// Close implements io.Closer.
func (s *resolver) Close() (err error) {
	if !s.closed.CompareAndSwap(false, true) {
		s.wg.Wait()
		return nil
	}

	close(s.closeCh)
	s.wg.Wait()

	errs := make([]error, 0)

	if s.gc != nil {
		err = s.gc.Close()
		if err != nil {
			errs = append(errs, err)
		}
	}

	if s.db != nil {
		// A failed deregistration is not an error of Close. Other hosts stop
		// resolving this host when its last renewal is older than
		// UpdateInterval, as for a host that stopped without a deregistration.
		// If Close returned this error, daprd would exit with an error code at
		// shutdown, for example when another sidecar holds the write lock of a
		// shared database (SQLITE_BUSY).
		err := s.deregisterHost(context.Background())
		if err != nil {
			s.logger.Warnf("Failed to remove the host registration at shutdown: %v", err)
		}

		err = s.db.Close()
		if err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}
