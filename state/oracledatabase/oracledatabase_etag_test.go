/*
Copyright 2026 The Dapr Authors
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

package oracledatabase

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/state"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/ptr"
)

func newMockStore(t *testing.T) (*OracleDatabase, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	dba := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}
	return newOracleDatabaseStateStore(logger.NewLogger("test"), dba), mock
}

func requireETagMismatch(t *testing.T, err error) {
	t.Helper()
	var etagErr *state.ETagError
	require.ErrorAs(t, err, &etagErr)
	assert.Equal(t, state.ETagMismatch, etagErr.Kind())
}

func TestETagSkipsExpiredRows(t *testing.T) {
	const updateSQL = `UPDATE state SET .+WHERE key = :key\s+AND etag = :etag\s+AND \(expiration_time IS NULL OR expiration_time > systimestamp\)`
	const deleteSQL = `DELETE FROM state WHERE key = :key AND etag = :etag AND \(expiration_time IS NULL OR expiration_time > systimestamp\)`

	t.Run("set", func(t *testing.T) {
		s, mock := newMockStore(t)
		mock.ExpectExec(updateSQL).WillReturnResult(sqlmock.NewResult(0, 0))

		err := s.Set(t.Context(), &state.SetRequest{Key: "a", Value: "a", ETag: ptr.Of("e")})
		requireETagMismatch(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("delete", func(t *testing.T) {
		s, mock := newMockStore(t)
		mock.ExpectExec(deleteSQL).WithArgs("a", "e").WillReturnResult(sqlmock.NewResult(0, 0))

		err := s.Delete(t.Context(), &state.DeleteRequest{Key: "a", ETag: ptr.Of("e")})
		requireETagMismatch(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("multi", func(t *testing.T) {
		s, mock := newMockStore(t)
		mock.ExpectBegin()
		mock.ExpectExec(updateSQL).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec(deleteSQL).WithArgs("b", "e").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectRollback()

		err := s.Multi(t.Context(), &state.TransactionalStateRequest{Operations: []state.TransactionalStateOperation{
			state.SetRequest{Key: "a", Value: "a", ETag: ptr.Of("e")},
			state.DeleteRequest{Key: "b", ETag: ptr.Of("e")},
		}})
		requireETagMismatch(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestFirstWriteOnExistingKey(t *testing.T) {
	const mergeSQL = `MERGE INTO state t .* WHEN MATCHED THEN UPDATE SET .* WHERE t.expiration_time IS NOT NULL AND t.expiration_time <= systimestamp\s+WHEN NOT MATCHED THEN INSERT`
	req := &state.SetRequest{Key: "a", Value: "a", Options: state.SetStateOption{Concurrency: state.FirstWrite}}

	t.Run("live row is an etag mismatch", func(t *testing.T) {
		s, mock := newMockStore(t)
		mock.ExpectExec(mergeSQL).WillReturnResult(sqlmock.NewResult(0, 0))

		err := s.Set(t.Context(), req)
		requireETagMismatch(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("missing or expired row is written", func(t *testing.T) {
		s, mock := newMockStore(t)
		mock.ExpectExec(mergeSQL).WillReturnResult(sqlmock.NewResult(0, 1))

		require.NoError(t, s.Set(t.Context(), req))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ttl is set before the expired-row condition", func(t *testing.T) {
		s, mock := newMockStore(t)
		mock.ExpectExec(`t.expiration_time = systimestamp \+ numtodsinterval\(60, 'SECOND'\) WHERE t.expiration_time IS NOT NULL AND t.expiration_time <= systimestamp\s+WHEN NOT MATCHED`).
			WillReturnResult(sqlmock.NewResult(0, 1))

		ttlReq := &state.SetRequest{Key: "a", Value: "a", Metadata: map[string]string{"ttlInSeconds": "60"}, Options: state.SetStateOption{Concurrency: state.FirstWrite}}
		require.NoError(t, s.Set(t.Context(), ttlReq))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("last-write updates a live row", func(t *testing.T) {
		s, mock := newMockStore(t)
		// No expired-row condition between the UPDATE SET and WHEN NOT MATCHED.
		mock.ExpectExec(`WHEN MATCHED THEN UPDATE SET .* t.expiration_time = NULL\s+WHEN NOT MATCHED THEN INSERT`).
			WillReturnResult(sqlmock.NewResult(0, 1))

		require.NoError(t, s.Set(t.Context(), &state.SetRequest{Key: "a", Value: "a"}))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("concurrent insert (unique constraint violation) is an etag mismatch", func(t *testing.T) {
		s, mock := newMockStore(t)
		mock.ExpectExec(mergeSQL).WillReturnError(&network.OracleError{ErrCode: 1, ErrMsg: "ORA-00001: unique constraint violated"})

		err := s.Set(t.Context(), req)
		requireETagMismatch(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("other errors are returned unchanged", func(t *testing.T) {
		s, mock := newMockStore(t)
		oErr := &network.OracleError{ErrCode: 942, ErrMsg: "ORA-00942: table or view does not exist"}
		mock.ExpectExec(mergeSQL).WillReturnError(oErr)

		err := s.Set(t.Context(), req)
		require.ErrorIs(t, err, oErr)
		var etagErr *state.ETagError
		require.NotErrorAs(t, err, &etagErr)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
