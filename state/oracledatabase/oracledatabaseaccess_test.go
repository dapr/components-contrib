/*
Copyright 2025 The Dapr Authors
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
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/state"
	"github.com/dapr/kit/logger"
)

func TestConnectionString(t *testing.T) {
	tests := []struct {
		name           string
		metadata       map[string]string
		expectedConn   string
		expectedError  string
		withWallet     bool
		walletLocation string
		traceFile      string
	}{
		{
			name: "Simple URL format",
			metadata: map[string]string{
				"connectionString": "oracle://system:pass@localhost:1521/FREEPDB1",
			},
			expectedConn: "oracle://system:pass@localhost:1521/FREEPDB1?",
		},
		{
			name: "Pure descriptor format",
			metadata: map[string]string{
				"connectionString": "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=localhost)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))",
			},
			expectedConn: "oracle://:@:0/?connStr=%28DESCRIPTION%3D%28ADDRESS%3D%28PROTOCOL%3DTCP%29%28HOST%3Dlocalhost%29%28PORT%3D1521%29%29%28CONNECT_DATA%3D%28SERVICE_NAME%3DFREEPDB1%29%29%29",
		},
		{
			name: "URL with descriptor format",
			metadata: map[string]string{
				"connectionString": "oracle://system:pass@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=localhost)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))",
			},
			expectedConn: "oracle://system:pass@:0/?connStr=%28DESCRIPTION%3D%28ADDRESS%3D%28PROTOCOL%3DTCP%29%28HOST%3Dlocalhost%29%28PORT%3D1521%29%29%28CONNECT_DATA%3D%28SERVICE_NAME%3DFREEPDB1%29%29%29",
		},
		{
			name: "Complex descriptor with load balancing and failover",
			metadata: map[string]string{
				"connectionString": "(DESCRIPTION=(CONNECT_TIMEOUT=30)(RETRY_COUNT=20)(RETRY_DELAY=3)(FAILOVER=ON)(LOAD_BALANCE=OFF)(ADDRESS_LIST=(LOAD_BALANCE=ON)(ADDRESS=(PROTOCOL=TCP)(HOST=db1.example.com)(PORT=1521)))(ADDRESS_LIST=(LOAD_BALANCE=ON)(ADDRESS=(PROTOCOL=TCP)(HOST=db2.example.com)(PORT=1521)))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1_service)))",
			},
			expectedConn: "oracle://:@:0/?connStr=%28DESCRIPTION%3D%28CONNECT_TIMEOUT%3D30%29%28RETRY_COUNT%3D20%29%28RETRY_DELAY%3D3%29%28FAILOVER%3DON%29%28LOAD_BALANCE%3DOFF%29%28ADDRESS_LIST%3D%28LOAD_BALANCE%3DON%29%28ADDRESS%3D%28PROTOCOL%3DTCP%29%28HOST%3Ddb1.example.com%29%28PORT%3D1521%29%29%29%28ADDRESS_LIST%3D%28LOAD_BALANCE%3DON%29%28ADDRESS%3D%28PROTOCOL%3DTCP%29%28HOST%3Ddb2.example.com%29%28PORT%3D1521%29%29%29%28CONNECT_DATA%3D%28SERVICE_NAME%3DFREEPDB1_service%29%29%29",
		},
		{
			name: "Simple URL with wallet",
			metadata: map[string]string{
				"connectionString":     "oracle://system:pass@localhost:1521/service",
				"oracleWalletLocation": "/path/to/wallet",
			},
			withWallet:     true,
			walletLocation: "/path/to/wallet",
			expectedConn:   "oracle://system:pass@localhost:1521/service?WALLET=%2Fpath%2Fto%2Fwallet&SSL=enable&SSL Verify=false",
		},
		{
			name: "Descriptor with wallet",
			metadata: map[string]string{
				"connectionString":     "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=test.example.com)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))",
				"oracleWalletLocation": "/path/to/wallet",
			},
			withWallet:     true,
			walletLocation: "/path/to/wallet",
			expectedConn:   "oracle://:@:0/?WALLET=%2Fpath%2Fto%2Fwallet&SSL=enable&SSL Verify=false&connStr=%28DESCRIPTION%3D%28ADDRESS%3D%28PROTOCOL%3DTCP%29%28HOST%3Dtest.example.com%29%28PORT%3D1521%29%29%28CONNECT_DATA%3D%28SERVICE_NAME%3DFREEPDB1%29%29%29",
		},
		{
			name: "URL with descriptor and existing parameters",
			metadata: map[string]string{
				"connectionString":     "oracle://system:pass@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=test.example.com)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))?param1=value1",
				"oracleWalletLocation": "/path/to/wallet",
			},
			withWallet:     true,
			walletLocation: "/path/to/wallet",
			expectedConn:   "oracle://system:pass@:0/?param1=value1&SSL=enable&SSL Verify=false&WALLET=%2Fpath%2Fto%2Fwallet&connStr=%28DESCRIPTION%3D%28ADDRESS%3D%28PROTOCOL%3DTCP%29%28HOST%3Dtest.example.com%29%28PORT%3D1521%29%29%28CONNECT_DATA%3D%28SERVICE_NAME%3DFREEPDB1%29%29%29",
		},
		{
			name: "URL with wallet keeps the trace file of the connection string",
			metadata: map[string]string{
				"connectionString":     "oracle://system:pass@localhost:1521/service?TRACE%20FILE=%2Fvar%2Flog%2Foracle%2Ftrace.log",
				"oracleWalletLocation": "/path/to/wallet",
			},
			withWallet:     true,
			walletLocation: "/path/to/wallet",
			traceFile:      "/var/log/oracle/trace.log",
			expectedConn:   "oracle://system:pass@localhost:1521/service?TRACE FILE=%2Fvar%2Flog%2Foracle%2Ftrace.log&WALLET=%2Fpath%2Fto%2Fwallet&SSL=enable&SSL Verify=false",
		},
		{
			name: "Compressed descriptor format",
			metadata: map[string]string{
				"connectionString": "(DESCRIPTION=(CONNECT_TIMEOUT=90)(RETRY_COUNT=20)(RETRY_DELAY=3)(TRANSPORT_CONNECT_TIMEOUT=3)(ADDRESS=(PROTOCOL=TCP)(HOST=db.example.com)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=MYSERVICE)))",
			},
			expectedConn: "oracle://@:0/?connStr=%28DESCRIPTION%3D%28CONNECT_TIMEOUT%3D90%29%28RETRY_COUNT%3D20%29%28RETRY_DELAY%3D3%29%28TRANSPORT_CONNECT_TIMEOUT%3D3%29%28ADDRESS%3D%28PROTOCOL%3DTCP%29%28HOST%3Ddb.example.com%29%28PORT%3D1521%29%29%28CONNECT_DATA%3D%28SERVICE_NAME%3DMYSERVICE%29%29%29",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create metadata
			metadata := state.Metadata{
				Base: metadata.Base{
					Properties: tt.metadata,
				},
			}

			meta, err := parseMetadata(metadata.Properties)
			require.NoError(t, err)

			actualConnectionString, err := parseConnectionString(meta)
			require.NoError(t, err)

			if tt.expectedError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectedError)
				return
			} else {
				require.NoError(t, err)
			}

			expectedURL, err := url.Parse(tt.expectedConn)
			require.NoError(t, err)
			actualURL, err := url.Parse(actualConnectionString)
			require.NoError(t, err)

			assert.Equal(t, expectedURL.Scheme, actualURL.Scheme)
			assert.Equal(t, expectedURL.Host, actualURL.Host)
			assert.Equal(t, expectedURL.Path, actualURL.Path)
			assert.Equal(t, expectedURL.User.Username(), actualURL.User.Username())
			ep, _ := expectedURL.User.Password()
			ap, _ := actualURL.User.Password()
			assert.Equal(t, ep, ap)

			query, err := url.ParseQuery(expectedURL.RawQuery)
			require.NoError(t, err)

			for k, v := range query {
				assert.Equal(t, v, actualURL.Query()[k])
			}

			if tt.withWallet {
				assert.Equal(t, tt.walletLocation, meta.OracleWalletLocation)
				assert.Contains(t, actualConnectionString, "WALLET=")
				assert.Contains(t, actualConnectionString, "SSL=enable")
				// The wallet must not turn on driver tracing. Only a TRACE FILE
				// set in the connection string is passed to the driver.
				assert.Equal(t, tt.traceFile, actualURL.Query().Get("TRACE FILE"))
			}
		})
	}
}

func TestBulkGetQueryFailure(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	mock.ExpectQuery("SELECT").WillReturnError(errors.New("connection refused"))

	req := []state.GetRequest{
		{Key: "key1"},
		{Key: "key2"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 2)

	for _, r := range res {
		assert.NotEmpty(t, r.Error)
		assert.Contains(t, r.Error, "bulk get query failed:")
		assert.Contains(t, r.Error, "connection refused")
		assert.Nil(t, r.Data)
		assert.Nil(t, r.ETag)
	}
	assert.Equal(t, "key1", res[0].Key)
	assert.Equal(t, "key2", res[1].Key)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetBinaryDecodeFailure(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	// First row: valid non-binary data
	// Second row: binary flag "Y" but value is not valid JSON-encoded base64
	// Third row: valid binary data
	validBinaryValue, _ := json.Marshal(base64.StdEncoding.EncodeToString([]byte("hello")))
	rows := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key1", `"plain text"`, "N", "etag1", nil).
		AddRow("key2", `not-valid-json`, "Y", "etag2", nil).
		AddRow("key3", string(validBinaryValue), "Y", "etag3", nil)

	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	req := []state.GetRequest{
		{Key: "key1"},
		{Key: "key2"},
		{Key: "key3"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 3)

	// key1 should succeed
	assert.Equal(t, "key1", res[0].Key)
	assert.Empty(t, res[0].Error)
	assert.NotNil(t, res[0].Data)

	// key2 should have an error with clean struct (no ETag/Metadata leaking)
	assert.Equal(t, "key2", res[1].Key)
	assert.NotEmpty(t, res[1].Error)
	assert.Nil(t, res[1].ETag, "error response should not leak ETag")
	assert.Nil(t, res[1].Metadata, "error response should not leak Metadata")

	// key3 should succeed
	assert.Equal(t, "key3", res[2].Key)
	assert.Empty(t, res[2].Error)
	assert.Equal(t, []byte("hello"), res[2].Data)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetBinaryBase64DecodeFailure(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	// Value is valid JSON string but not valid base64
	rows := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key1", `"not-valid-base64!!!"`, "Y", "etag1", nil)

	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	req := []state.GetRequest{
		{Key: "key1"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 1)

	assert.Equal(t, "key1", res[0].Key)
	assert.NotEmpty(t, res[0].Error)
	assert.Nil(t, res[0].ETag, "error response should not leak ETag")
	assert.Nil(t, res[0].Metadata, "error response should not leak Metadata")

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetRowsErrFailure(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	// sqlmock's RowError(N, err) causes rows.Next() to return false (with the
	// error surfaced via rows.Err()) when attempting to read row at index N.
	// We need at least N+1 rows added for RowError(N) to fire; the error
	// prevents the Nth row from being read. So we add a dummy second row
	// (key2) and set RowError(1, ...) -- key1 at index 0 is scanned
	// successfully, then the attempt to advance to index 1 fails.
	rows := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key1", `"value1"`, "N", "etag1", nil).
		AddRow("key2", `"value2"`, "N", "etag2", nil).
		RowError(1, errors.New("network timeout"))

	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	req := []state.GetRequest{
		{Key: "key1"},
		{Key: "key2"},
		{Key: "key3"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 3)

	// Build a map for easier assertion regardless of ordering.
	byKey := make(map[string]state.BulkGetResponse, len(res))
	for _, r := range res {
		byKey[r.Key] = r
	}

	// key1 was scanned successfully before the error.
	successfulResult := byKey["key1"]
	assert.Empty(t, successfulResult.Error)
	assert.NotNil(t, successfulResult.Data)

	// key2 and key3 were never returned by the DB; they should carry the
	// rows.Err() message as per-key errors.
	for _, k := range []string{"key2", "key3"} {
		r := byKey[k]
		assert.Equal(t, k, r.Key)
		assert.NotEmpty(t, r.Error, "unfound key %q should have an error from rows.Err()", k)
		assert.Contains(t, r.Error, "rows iteration failed:")
		assert.Contains(t, r.Error, "network timeout")
		assert.Nil(t, r.Data, "error entry should have nil data")
	}

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetRowsErrAfterAllRowsProcessed(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	// Return the one requested row successfully, then trigger rows.Err().
	// This tests the warning-log path where all requested keys are found but
	// rows.Err() still reports an error (e.g. a late network hiccup).
	//
	// sqlmock limitation: CloseError only sets the error returned by
	// rows.Close(), NOT rows.Err(). To make rows.Err() return an error we
	// must use RowError. RowError(N) requires at least N+1 rows to be added
	// so that sqlmock actually attempts to advance to index N. We add a
	// dummy second row and set RowError(1, ...) -- row 0 (key1) is read
	// successfully, then the attempt to advance to row 1 fails, and
	// rows.Err() reports the error.
	rows := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key1", `"value1"`, "N", "etag1", nil).
		AddRow("dummy", `"dummy"`, "N", "dummy", nil).
		RowError(1, errors.New("late network error"))

	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	req := []state.GetRequest{
		{Key: "key1"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	// key1 was found before the error, so the warning-log branch is taken
	// (no unfound keys to attach the error to). The result should still
	// contain the successfully scanned key.
	require.Len(t, res, 1)
	assert.Equal(t, "key1", res[0].Key)
	assert.Empty(t, res[0].Error)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetWithExpiration(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	expTime := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
	rows := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key1", `"value1"`, "N", "etag1", expTime)

	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	req := []state.GetRequest{
		{Key: "key1"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, "key1", res[0].Key)
	assert.Empty(t, res[0].Error)
	assert.NotNil(t, res[0].Metadata)
	assert.Contains(t, res[0].Metadata, state.GetRespMetaKeyTTLExpireTime)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetEmpty(t *testing.T) {
	t.Parallel()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	res, err := o.BulkGet(t.Context(), []state.GetRequest{})
	require.NoError(t, err)
	assert.Empty(t, res)
}

func TestBulkGetMissingKeys(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	// DB only returns key2; key1 and key3 are not in the database.
	rows := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key2", `"value2"`, "N", "etag2", nil)

	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	req := []state.GetRequest{
		{Key: "key1"},
		{Key: "key2"},
		{Key: "key3"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 3)

	// Build a map for easier assertion regardless of ordering.
	byKey := make(map[string]state.BulkGetResponse, len(res))
	for _, r := range res {
		byKey[r.Key] = r
	}

	// key2 was returned by the DB — should have data and etag.
	r2 := byKey["key2"]
	assert.Empty(t, r2.Error)
	assert.NotNil(t, r2.Data)
	assert.NotNil(t, r2.ETag)

	// key1 and key3 were not in the DB — should be empty entries with no error.
	for _, k := range []string{"key1", "key3"} {
		r := byKey[k]
		assert.Equal(t, k, r.Key)
		assert.Empty(t, r.Error, "missing key should not have an error")
		assert.Nil(t, r.Data, "missing key should have nil data")
		assert.Nil(t, r.ETag, "missing key should have nil etag")
		assert.Nil(t, r.Metadata, "missing key should have nil metadata")
	}

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetRowsScanFailure(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	// To trigger a Scan error, pass a string for the expiration_time column.
	// sql.NullTime.Scan cannot convert a plain string to time.Time,
	// so rows.Scan() will return an error for that row.
	rows := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key1", `"value1"`, "N", "etag1", nil).                // valid row
		AddRow("key2", `"value2"`, "N", "etag2", "not-a-time-value"). // expiration_time is a string — Scan will fail
		AddRow("key3", `"value3"`, "N", "etag3", nil)                 // valid row

	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	req := []state.GetRequest{
		{Key: "key1"},
		{Key: "key2"},
		{Key: "key3"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 3)

	// key1 should succeed.
	assert.Equal(t, "key1", res[0].Key)
	assert.Empty(t, res[0].Error)
	assert.NotNil(t, res[0].Data)

	// key2 should have a per-key scan error.
	assert.NotEmpty(t, res[1].Error, "scan failure should produce a per-key error")
	assert.Nil(t, res[1].Data, "scan failure entry should have nil data")

	// key3 should succeed despite key2's failure.
	assert.Equal(t, "key3", res[2].Key)
	assert.Empty(t, res[2].Error)
	assert.NotNil(t, res[2].Data)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetEmptyKeyValidation(t *testing.T) {
	t.Parallel()

	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: defaultBulkGetChunkSize},
	}

	req := []state.GetRequest{
		{Key: "key1"},
		{Key: ""},
		{Key: "key3"},
	}

	res, err := o.BulkGet(t.Context(), req)
	require.Error(t, err)
	assert.Nil(t, res)
	assert.Equal(t, "missing key in bulk get operation", err.Error())
}

func TestNormalizeBulkGetChunkSize(t *testing.T) {
	t.Parallel()

	log := logger.NewLogger("test")

	tests := []struct {
		name       string
		configured int
		expected   int
	}{
		{
			name:       "zero defaults to default",
			configured: 0,
			expected:   defaultBulkGetChunkSize,
		},
		{
			name:       "negative defaults to default",
			configured: -1,
			expected:   defaultBulkGetChunkSize,
		},
		{
			name:       "valid value 100",
			configured: 100,
			expected:   100,
		},
		{
			name:       "valid value 500",
			configured: 500,
			expected:   500,
		},
		{
			name:       "exact max boundary",
			configured: maxBulkGetChunkSize,
			expected:   maxBulkGetChunkSize,
		},
		{
			name:       "above max clamped to max",
			configured: maxBulkGetChunkSize + 1,
			expected:   maxBulkGetChunkSize,
		},
		{
			name:       "one is valid minimum",
			configured: 1,
			expected:   1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := normalizeBulkGetChunkSize(log, tt.configured)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestParseMetadata_BulkGetChunkSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    map[string]string
		expected int
	}{
		{
			name:     "not set defaults to zero",
			input:    map[string]string{"connectionString": "x"},
			expected: 0,
		},
		{
			name:     "explicit value decoded",
			input:    map[string]string{"connectionString": "x", "bulkGetChunkSize": "200"},
			expected: 200,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, err := parseMetadata(tt.input)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, m.BulkGetChunkSize)
		})
	}
}

func TestBulkGetChunking_MultipleChunks(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	chunkSize := 3
	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: chunkSize},
	}

	// 7 keys → 3 chunks: [key1,key2,key3], [key4,key5,key6], [key7]
	req := make([]state.GetRequest, 7)
	for i := range req {
		req[i] = state.GetRequest{Key: fmt.Sprintf("key%d", i+1)}
	}

	// Chunk 1: returns key1, key2, key3
	rows1 := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key1", `"v1"`, "N", "e1", nil).
		AddRow("key2", `"v2"`, "N", "e2", nil).
		AddRow("key3", `"v3"`, "N", "e3", nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows1)

	// Chunk 2: returns key4, key6 — key5 is missing
	rows2 := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key4", `"v4"`, "N", "e4", nil).
		AddRow("key6", `"v6"`, "N", "e6", nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows2)

	// Chunk 3: returns key7
	rows3 := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("key7", `"v7"`, "N", "e7", nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows3)

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 7)

	// Build map for flexible assertion
	byKey := make(map[string]state.BulkGetResponse, len(res))
	for _, r := range res {
		byKey[r.Key] = r
	}

	// All 7 keys present
	for i := 1; i <= 7; i++ {
		k := fmt.Sprintf("key%d", i)
		_, ok := byKey[k]
		assert.True(t, ok, "key %s should be in results", k)
	}

	// Found keys have data
	for _, k := range []string{"key1", "key2", "key3", "key4", "key6", "key7"} {
		r := byKey[k]
		assert.Empty(t, r.Error, "key %s should not have error", k)
		assert.NotNil(t, r.Data, "key %s should have data", k)
		assert.NotNil(t, r.ETag, "key %s should have etag", k)
	}

	// Missing key5 has empty response
	r5 := byKey["key5"]
	assert.Empty(t, r5.Error)
	assert.Nil(t, r5.Data)
	assert.Nil(t, r5.ETag)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetChunking_ExactMultiple(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	chunkSize := 2
	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: chunkSize},
	}

	// 4 keys → 2 chunks of exactly 2
	req := []state.GetRequest{
		{Key: "k1"}, {Key: "k2"}, {Key: "k3"}, {Key: "k4"},
	}

	rows1 := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("k1", `"v1"`, "N", "e1", nil).
		AddRow("k2", `"v2"`, "N", "e2", nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows1)

	rows2 := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("k3", `"v3"`, "N", "e3", nil).
		AddRow("k4", `"v4"`, "N", "e4", nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows2)

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 4)

	for _, r := range res {
		assert.Empty(t, r.Error)
		assert.NotNil(t, r.Data)
		assert.NotNil(t, r.ETag)
	}

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetChunking_MiddleChunkFails(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	chunkSize := 2
	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: chunkSize},
	}

	// 6 keys → 3 chunks: [k1,k2], [k3,k4], [k5,k6]
	req := []state.GetRequest{
		{Key: "k1"},
		{Key: "k2"},
		{Key: "k3"},
		{Key: "k4"},
		{Key: "k5"},
		{Key: "k6"},
	}

	// Chunk 1 succeeds
	rows1 := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("k1", `"v1"`, "N", "e1", nil).
		AddRow("k2", `"v2"`, "N", "e2", nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows1)

	// Chunk 2 fails
	mock.ExpectQuery("SELECT").WillReturnError(errors.New("connection reset"))

	// Chunk 3 succeeds
	rows3 := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("k5", `"v5"`, "N", "e5", nil).
		AddRow("k6", `"v6"`, "N", "e6", nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows3)

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 6)

	byKey := make(map[string]state.BulkGetResponse, len(res))
	for _, r := range res {
		byKey[r.Key] = r
	}

	// Chunks 1 and 3 succeeded
	for _, k := range []string{"k1", "k2", "k5", "k6"} {
		r := byKey[k]
		assert.Empty(t, r.Error, "key %s should not have error", k)
		assert.NotNil(t, r.Data, "key %s should have data", k)
	}

	// Chunk 2 keys have per-key errors
	for _, k := range []string{"k3", "k4"} {
		r := byKey[k]
		assert.NotEmpty(t, r.Error, "key %s should have error", k)
		assert.Contains(t, r.Error, "bulk get query failed:")
		assert.Contains(t, r.Error, "connection reset")
	}

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetChunking_ContextCancelled(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	chunkSize := 2
	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: chunkSize},
	}

	// 4 keys → chunked path (4 > chunkSize 2)
	req := []state.GetRequest{
		{Key: "k1"}, {Key: "k2"}, {Key: "k3"}, {Key: "k4"},
	}

	// Pre-cancel the context — the ctx.Err() check at the top of the chunk
	// loop fires before any query is issued.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	res, err := o.BulkGet(ctx, req)
	require.NoError(t, err)
	require.Len(t, res, 4)

	for _, r := range res {
		assert.NotEmpty(t, r.Error, "key %s should have ctx error", r.Key)
		assert.Contains(t, r.Error, "context canceled")
	}

	// No queries should have been issued
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBulkGetChunking_SingleChunkFastPath(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	chunkSize := 10
	o := &oracleDatabaseAccess{
		logger:   logger.NewLogger("test"),
		db:       db,
		metadata: oracleDatabaseMetadata{TableName: "state", BulkGetChunkSize: chunkSize},
	}

	// 3 keys < chunkSize 10 → fast path, single query
	req := []state.GetRequest{
		{Key: "k1"}, {Key: "k2"}, {Key: "k3"},
	}

	rows := sqlmock.NewRows([]string{"key", "value", "binary_yn", "etag", "expiration_time"}).
		AddRow("k1", `"v1"`, "N", "e1", nil).
		AddRow("k2", `"v2"`, "N", "e2", nil).
		AddRow("k3", `"v3"`, "N", "e3", nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	res, err := o.BulkGet(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res, 3)

	for _, r := range res {
		assert.Empty(t, r.Error)
		assert.NotNil(t, r.Data)
	}

	// Only one query issued
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestParseMetadataConnectionPool verifies that connection pool fields are parsed
// correctly from the metadata properties map.
func TestParseMetadataConnectionPool(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		props           map[string]string
		wantMaxOpen     int
		wantMaxIdle     int
		wantMaxLifetime time.Duration
		wantMaxIdleTime time.Duration
	}{
		{
			name: "all pool options set",
			props: map[string]string{
				"connectionString": "oracle://user:pass@localhost:1521/svc",
				"maxOpenConns":     "20",
				"maxIdleConns":     "5",
				"connMaxLifetime":  "30m",
				"connMaxIdleTime":  "10m",
			},
			wantMaxOpen:     20,
			wantMaxIdle:     5,
			wantMaxLifetime: 30 * time.Minute,
			wantMaxIdleTime: 10 * time.Minute,
		},
		{
			name: "no pool options — zero values, Go defaults apply",
			props: map[string]string{
				"connectionString": "oracle://user:pass@localhost:1521/svc",
			},
			wantMaxOpen:     0,
			wantMaxIdle:     0,
			wantMaxLifetime: 0,
			wantMaxIdleTime: 0,
		},
		{
			name: "only maxOpenConns set",
			props: map[string]string{
				"connectionString": "oracle://user:pass@localhost:1521/svc",
				"maxOpenConns":     "100",
			},
			wantMaxOpen:     100,
			wantMaxIdle:     0,
			wantMaxLifetime: 0,
			wantMaxIdleTime: 0,
		},
		{
			name: "duration using seconds shorthand",
			props: map[string]string{
				"connectionString": "oracle://user:pass@localhost:1521/svc",
				"connMaxLifetime":  "90s",
				"connMaxIdleTime":  "45s",
			},
			wantMaxOpen:     0,
			wantMaxIdle:     0,
			wantMaxLifetime: 90 * time.Second,
			wantMaxIdleTime: 45 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			meta, err := parseMetadata(tt.props)
			require.NoError(t, err)
			assert.Equal(t, tt.wantMaxOpen, meta.MaxOpenConns, "MaxOpenConns")
			assert.Equal(t, tt.wantMaxIdle, meta.MaxIdleConns, "MaxIdleConns")
			assert.Equal(t, tt.wantMaxLifetime, meta.ConnMaxLifetime, "ConnMaxLifetime")
			assert.Equal(t, tt.wantMaxIdleTime, meta.ConnMaxIdleTime, "ConnMaxIdleTime")
		})
	}
}

// TestApplyConnectionPool_MaxOpenConns verifies that applyConnectionPool sets
// MaxOpenConns on the *sql.DB when provided, and that the value is reflected in
// db.Stats().MaxOpenConnections (the only pool field exposed by database/sql).
func TestApplyConnectionPool_MaxOpenConns(t *testing.T) {
	t.Parallel()

	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	meta := oracleDatabaseMetadata{
		ConnectionString: "oracle://user:pass@localhost:1521/svc",
		TableName:        defaultTableName,
		BulkGetChunkSize: defaultBulkGetChunkSize,
		MaxOpenConns:     25,
		MaxIdleConns:     8,
		ConnMaxLifetime:  15 * time.Minute,
		ConnMaxIdleTime:  5 * time.Minute,
	}

	// Exercise production helper — not inline guard logic.
	applyConnectionPool(db, &meta)

	stats := db.Stats()
	assert.Equal(t, 25, stats.MaxOpenConnections,
		"MaxOpenConns should be reflected in db.Stats().MaxOpenConnections")
	// database/sql does not expose MaxIdleConns, ConnMaxLifetime, or
	// ConnMaxIdleTime in DBStats; coverage for those fields comes from the
	// parsing tests (TestParseMetadataConnectionPool) which verify decoding,
	// and from the helper running without error on a sqlmock DB (no panic).
}

// TestApplyConnectionPool_ZeroValuesSkipped verifies that zero-value pool
// options are skipped by applyConnectionPool, leaving Go's built-in defaults.
func TestApplyConnectionPool_ZeroValuesSkipped(t *testing.T) {
	t.Parallel()

	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	meta := oracleDatabaseMetadata{
		ConnectionString: "oracle://user:pass@localhost:1521/svc",
		TableName:        defaultTableName,
		BulkGetChunkSize: defaultBulkGetChunkSize,
		// all pool options are zero — applyConnectionPool must skip setters
	}

	// Exercise production helper — must not panic, must preserve defaults.
	applyConnectionPool(db, &meta)

	// MaxOpenConnections of 0 means unlimited (Go default).
	stats := db.Stats()
	assert.Equal(t, 0, stats.MaxOpenConnections,
		"zero MaxOpenConns should leave Go default (unlimited)")
}

func TestCleanupIntervalMetadata(t *testing.T) {
	store, _ := newMockStore(t)
	assert.Contains(t, store.GetComponentMetadata(), "cleanupInterval")
	_, err := parseMetadata(map[string]string{"cleanupInterval": "not-a-duration"})
	require.Error(t, err)
}

func TestCleanupIntervalBounds(t *testing.T) {
	for _, val := range []string{"1ns", "100ms", "999ms"} {
		t.Run("reject="+val, func(t *testing.T) {
			_, err := parseMetadata(map[string]string{"cleanupInterval": val})
			require.ErrorContains(t, err, "cleanupInterval")
		})
	}
	for _, val := range []string{"1", "1s", "1000ms"} {
		meta, err := parseMetadata(map[string]string{"cleanupInterval": val})
		require.NoError(t, err, val)
		assert.Equal(t, time.Second, meta.CleanupInterval, val)
	}
}

func TestCleanupDisabled(t *testing.T) {
	for _, value := range []string{"", "0", "-1s"} {
		t.Run("interval="+value, func(t *testing.T) {
			store, mock := newMockStore(t)
			dba := store.GetDBAccess()
			props := map[string]string{}
			if value != "" {
				props["cleanupInterval"] = value
			}
			meta, err := parseMetadata(props)
			require.NoError(t, err)
			dba.metadata = meta
			mock.ExpectQuery("SELECT 1 FROM state WHERE ROWNUM = 1").WillReturnRows(sqlmock.NewRows([]string{"1"}))
			require.NoError(t, dba.initTables(t.Context()))
			assert.Nil(t, dba.gc)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCleanupTableKey(t *testing.T) {
	assert.Equal(t, "STATE", cleanupTableKey("state"))
	assert.Equal(t, "STATE", cleanupTableKey("STATE"))
	assert.Equal(t, "HR.ORDERS", cleanupTableKey("hr.Orders"))
	assert.Equal(t, `"Orders"`, cleanupTableKey(`"Orders"`))
	assert.NotEqual(t, cleanupTableKey(`"Orders"`), cleanupTableKey(`"orders"`))
}

func TestCleanupCoordinatesSidecars(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, mock := newMockStore(t)
		dba := store.GetDBAccess()
		meta, err := parseMetadata(map[string]string{"tableName": "orders", "cleanupInterval": "1s"})
		require.NoError(t, err)
		dba.metadata = meta
		mock.ExpectQuery("SELECT 1 FROM orders").WillReturnRows(sqlmock.NewRows([]string{"1"}))
		mock.ExpectQuery("SELECT 1 FROM dapr_state_cleanup WHERE state_table = :1").WithArgs("ORDERS").
			WillReturnError(&network.OracleError{ErrCode: 942})
		mock.ExpectExec("CREATE TABLE dapr_state_cleanup").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("INSERT INTO dapr_state_cleanup").WithArgs("ORDERS").WillReturnResult(sqlmock.NewResult(0, 1))

		// The shared collector subtracts a 100ms buffer from the one-second minimum.
		const update = `UPDATE dapr_state_cleanup SET last_cleanup = SYSTIMESTAMP WHERE state_table = :1 ` +
			`AND \(last_cleanup IS NULL OR last_cleanup <= SYSTIMESTAMP - NUMTODSINTERVAL\(900 / 1000, 'SECOND'\)\)`
		// One tick wins the update. A second tick finds a recent cleanup by another sidecar.
		mock.ExpectExec(update).WithArgs("ORDERS").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("DELETE FROM orders WHERE expiration_time <= SYSTIMESTAMP$").WillReturnResult(sqlmock.NewResult(0, 2))
		mock.ExpectExec(update).WithArgs("ORDERS").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectClose()

		require.NoError(t, dba.initTables(t.Context()))
		synctest.Wait()
		time.Sleep(2 * time.Second)
		synctest.Wait()

		require.NoError(t, store.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCleanupConcurrentInit(t *testing.T) {
	store, mock := newMockStore(t)
	dba := store.GetDBAccess()
	dba.metadata.CleanupInterval = time.Hour
	mock.ExpectQuery("SELECT 1 FROM state").WillReturnRows(sqlmock.NewRows([]string{"1"}))
	mock.ExpectQuery("SELECT 1 FROM dapr_state_cleanup WHERE state_table = :1").WillReturnError(&network.OracleError{ErrCode: 942})
	mock.ExpectExec("CREATE TABLE dapr_state_cleanup").WillReturnError(&network.OracleError{ErrCode: 955})
	mock.ExpectExec("INSERT INTO dapr_state_cleanup").WithArgs("STATE").WillReturnError(&network.OracleError{ErrCode: 1})
	require.NoError(t, dba.initTables(t.Context()))
	t.Cleanup(func() { assert.NoError(t, store.Close()) })

	mock.ExpectExec("UPDATE dapr_state_cleanup").WithArgs("STATE").WillReturnResult(sqlmock.NewResult(0, 0))
	require.NoError(t, dba.gc.CleanupExpired())
	mock.ExpectClose()
	require.NoError(t, store.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCleanupExistingTable(t *testing.T) {
	store, mock := newMockStore(t)
	dba := store.GetDBAccess()
	dba.metadata.CleanupInterval = time.Hour
	mock.ExpectQuery("SELECT 1 FROM state").WillReturnRows(sqlmock.NewRows([]string{"1"}))
	mock.ExpectQuery("SELECT 1 FROM dapr_state_cleanup").WithArgs("STATE").
		WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
	require.NoError(t, dba.initTables(t.Context()))
	t.Cleanup(func() { assert.NoError(t, store.Close()) })

	mock.ExpectExec("UPDATE dapr_state_cleanup").WillReturnError(errors.New("update failed"))
	require.ErrorContains(t, dba.gc.CleanupExpired(), "update failed")
	mock.ExpectExec("UPDATE dapr_state_cleanup").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("DELETE FROM state WHERE expiration_time <= SYSTIMESTAMP$").WillReturnError(errors.New("delete failed"))
	require.ErrorContains(t, dba.gc.CleanupExpired(), "delete failed")
	mock.ExpectClose()
	require.NoError(t, store.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCleanupInitError(t *testing.T) {
	store, mock := newMockStore(t)
	dba := store.GetDBAccess()
	dba.metadata.CleanupInterval = time.Hour
	mock.ExpectQuery("SELECT 1 FROM state").WillReturnRows(sqlmock.NewRows([]string{"1"}))
	mock.ExpectQuery("SELECT 1 FROM dapr_state_cleanup").WithArgs("STATE").
		WillReturnRows(sqlmock.NewRows([]string{"1"}))
	mock.ExpectExec("INSERT INTO dapr_state_cleanup").WillReturnError(errors.New("insert failed"))
	require.ErrorContains(t, dba.initTables(t.Context()), "insert failed")
	assert.Nil(t, dba.gc)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCleanupCloseCancelsDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, mock := newMockStore(t)
		dba := store.GetDBAccess()
		dba.metadata.CleanupInterval = time.Minute
		mock.ExpectQuery("SELECT 1 FROM state").WillReturnRows(sqlmock.NewRows([]string{"1"}))
		mock.ExpectQuery("SELECT 1 FROM dapr_state_cleanup").WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
		mock.ExpectExec("UPDATE dapr_state_cleanup").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("DELETE FROM state").WillDelayFor(time.Hour).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectClose()

		require.NoError(t, dba.initTables(t.Context()))
		synctest.Wait()
		time.Sleep(time.Minute)
		synctest.Wait()

		start := time.Now()
		require.NoError(t, store.Close())
		assert.Zero(t, time.Since(start), "Close should cancel the active cleanup without waiting for its timeout")
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
