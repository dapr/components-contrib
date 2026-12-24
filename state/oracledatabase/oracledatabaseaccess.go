/*
Copyright 2021 The Dapr Authors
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
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	commonsql "github.com/dapr/components-contrib/common/component/sql"
	"github.com/dapr/components-contrib/state"
	stateutils "github.com/dapr/components-contrib/state/utils"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/metadata"

	"github.com/google/uuid"
	goora "github.com/sijms/go-ora/v2"
	"github.com/sijms/go-ora/v2/network"
)

const (
	connectionStringKey        = "connectionString"
	oracleWalletLocationKey    = "oracleWalletLocation"
	errMissingConnectionString = "missing connection string"
	defaultTableName           = "state"
	// defaultBulkGetChunkSize is the default per-chunk size for BulkGet
	// requests. Matches Oracle's documented IN-list expression limit so that
	// requests with this many keys or fewer execute as a single query,
	// preserving pre-chunking behavior.
	// Invariant: defaultBulkGetChunkSize <= maxBulkGetChunkSize.
	defaultBulkGetChunkSize = 1000
	// maxBulkGetChunkSize is Oracle's hard limit on the number of
	// expressions in a SQL IN list, per the Oracle SQL Language Reference.
	// Values above this limit are rejected by Oracle with ORA-01795
	// ("maximum number of expressions in a list is 1000").
	maxBulkGetChunkSize = 1000
)

// oracleDatabaseAccess implements dbaccess.
type oracleDatabaseAccess struct {
	logger           logger.Logger
	metadata         oracleDatabaseMetadata
	db               *sql.DB
	gc               commonsql.GarbageCollector
	connectionString string
}

type oracleDatabaseMetadata struct {
	ConnectionString     string `json:"connectionString"     mapstructure:"connectionString"`
	OracleWalletLocation string `json:"oracleWalletLocation" mapstructure:"oracleWalletLocation"`
	TableName            string `json:"tableName"            mapstructure:"tableName"`
	// BulkGetChunkSize controls the maximum number of keys included in each
	// internal SQL query issued by BulkGet. When the number of requested
	// keys exceeds this value, BulkGet issues multiple chunked queries
	// sequentially (not in parallel) and merges the results. Values less
	// than or equal to 0 default to 1000; values above 1000 are clamped.
	// See normalizeBulkGetChunkSize.
	BulkGetChunkSize int `json:"bulkGetChunkSize" mapstructure:"bulkGetChunkSize"`

	// CleanupInterval controls physical deletion of expired rows. Disabled by default.
	CleanupInterval time.Duration `mapstructure:"cleanupInterval"`

	// Connection pool options — map to database/sql setters.
	// A zero value means "not provided"; the corresponding setter is skipped
	// to avoid overriding Go's built-in defaults unintentionally.

	// MaxOpenConns is the maximum number of open connections to the database.
	// Maps to db.SetMaxOpenConns. A value of 0 leaves the Go default (unlimited).
	MaxOpenConns int `mapstructure:"maxOpenConns"`

	// MaxIdleConns is the maximum number of connections in the idle connection pool.
	// Maps to db.SetMaxIdleConns. When the value is 0 (not provided), the setter
	// is skipped entirely so Go's database/sql default of 2 idle connections applies.
	// Note: calling SetMaxIdleConns(0) would DISABLE idle connections, which is why
	// we skip the call rather than passing the zero value through.
	MaxIdleConns int `mapstructure:"maxIdleConns"`

	// ConnMaxLifetime is the maximum amount of time a connection may be reused.
	// Maps to db.SetConnMaxLifetime. A value of 0 leaves the Go default (unlimited).
	ConnMaxLifetime time.Duration `mapstructure:"connMaxLifetime"`

	// ConnMaxIdleTime is the maximum amount of time a connection may be idle.
	// Maps to db.SetConnMaxIdleTime. A value of 0 leaves the Go default (unlimited).
	ConnMaxIdleTime time.Duration `mapstructure:"connMaxIdleTime"`
}

// newOracleDatabaseAccess creates a new instance of oracleDatabaseAccess.
func newOracleDatabaseAccess(logger logger.Logger) *oracleDatabaseAccess {
	return &oracleDatabaseAccess{
		logger: logger,
	}
}

func (o *oracleDatabaseAccess) Ping(ctx context.Context) error {
	return o.db.PingContext(ctx)
}

func parseMetadata(meta map[string]string) (oracleDatabaseMetadata, error) {
	m := oracleDatabaseMetadata{
		TableName: defaultTableName,
	}
	if err := metadata.DecodeMetadata(meta, &m); err != nil {
		return m, err
	}
	// The shared collector subtracts 100ms from the interval when checking
	// the last cleanup. Keep a positive coordination window across sidecars.
	if m.CleanupInterval > 0 && m.CleanupInterval < time.Second {
		return m, errors.New("cleanupInterval must be at least 1s when enabled")
	}
	return m, nil
}

// normalizeBulkGetChunkSize applies defaults and clamping to the configured
// chunk size. Values <= 0 default to defaultBulkGetChunkSize; values above
// Oracle's IN-list limit are clamped to maxBulkGetChunkSize with a warning.
func normalizeBulkGetChunkSize(log logger.Logger, configured int) int {
	if configured <= 0 {
		return defaultBulkGetChunkSize
	}
	if configured > maxBulkGetChunkSize {
		log.Warnf("bulkGetChunkSize %d exceeds Oracle's IN-list limit of %d; clamping to %d",
			configured, maxBulkGetChunkSize, maxBulkGetChunkSize)
		return maxBulkGetChunkSize
	}
	return configured
}

// applyConnectionPool applies positive connection pool settings to db.
// Values <= 0 (zero or negative) are skipped so Go's built-in defaults are preserved.
// Called by Init after sql.Open and before PingContext.
func applyConnectionPool(db *sql.DB, m *oracleDatabaseMetadata) {
	if m.MaxOpenConns > 0 {
		db.SetMaxOpenConns(m.MaxOpenConns)
	}
	if m.MaxIdleConns > 0 {
		db.SetMaxIdleConns(m.MaxIdleConns)
	}
	if m.ConnMaxLifetime > 0 {
		db.SetConnMaxLifetime(m.ConnMaxLifetime)
	}
	if m.ConnMaxIdleTime > 0 {
		db.SetConnMaxIdleTime(m.ConnMaxIdleTime)
	}
}

// Init sets up OracleDatabase connection and ensures that the state table exists.
func (o *oracleDatabaseAccess) Init(ctx context.Context, metadata state.Metadata) error {
	meta, err := parseMetadata(metadata.Properties)
	if err != nil {
		return err
	}

	meta.BulkGetChunkSize = normalizeBulkGetChunkSize(o.logger, meta.BulkGetChunkSize)
	o.metadata = meta

	if o.metadata.ConnectionString == "" {
		o.logger.Error("Missing Oracle Database connection string")
		return errors.New(errMissingConnectionString)
	}

	o.connectionString, err = parseConnectionString(meta)
	if err != nil {
		o.logger.Error(err)
		return err
	}

	db, err := sql.Open("oracle", o.connectionString)
	if err != nil {
		o.logger.Error(err)
		return err
	}

	// Apply connection pool settings only when the user explicitly provided them,
	// so we don't override Go's built-in defaults with zero values unintentionally.
	applyConnectionPool(db, &meta)

	// Ping before assigning o.db so that a failed ping does not leave an
	// unreachable *sql.DB handle in the struct (DB handle leak fix).
	if err = db.PingContext(ctx); err != nil {
		_ = db.Close()
		return err
	}

	o.db = db

	if err = o.initTables(ctx); err != nil {
		_ = o.db.Close()
		o.db = nil
		return err
	}
	return nil
}

func parseConnectionString(meta oracleDatabaseMetadata) (string, error) {
	username := ""
	password := ""
	host := ""
	port := 0
	serviceName := ""
	query := url.Values{}
	options := make(map[string]string)

	connectionStringURL, err := url.Parse(meta.ConnectionString)
	if err != nil {
		return "", err
	}

	isURL := connectionStringURL.Scheme != "" && connectionStringURL.Host != ""
	if isURL {
		username = connectionStringURL.User.Username()
		password, _ = connectionStringURL.User.Password()
		query = connectionStringURL.Query()
		serviceName = strings.TrimPrefix(connectionStringURL.Path, "/")
		if strings.Contains(connectionStringURL.Host, ":") {
			host = strings.Split(connectionStringURL.Host, ":")[0]
		} else {
			host = connectionStringURL.Host
		}
	} else {
		host = connectionStringURL.Path
	}

	if connectionStringURL.Port() != "" {
		port, err = strconv.Atoi(connectionStringURL.Port())
		if err != nil {
			return "", err
		}
	}

	for k, v := range query {
		options[k] = v[0]
	}

	if meta.OracleWalletLocation != "" {
		options["WALLET"] = meta.OracleWalletLocation
		options["SSL"] = "enable"
		options["SSL Verify"] = "false"
	}

	if strings.Contains(host, "(DESCRIPTION") {
		// the connection string is a URL that contains the descriptor and authentication info
		return goora.BuildJDBC(username, password, host, options), nil
	} else {
		return goora.BuildUrl(host, port, serviceName, username, password, options), nil
	}
}

// Set makes an insert or update to the database.
func (o *oracleDatabaseAccess) Set(ctx context.Context, req *state.SetRequest) error {
	return o.doSet(ctx, o.db, req)
}

func (o *oracleDatabaseAccess) doSet(ctx context.Context, db querier, req *state.SetRequest) error {
	err := state.CheckRequestOptions(req.Options)
	if err != nil {
		return err
	}

	if req.Key == "" {
		return errors.New("missing key in set operation")
	}

	requestValue := req.Value
	byteArray, isBinary := req.Value.([]uint8)
	binaryYN := "N"
	if isBinary {
		requestValue = base64.StdEncoding.EncodeToString(byteArray)
		binaryYN = "Y"
	}

	// Convert to json string
	bt, _ := stateutils.Marshal(requestValue, json.Marshal)
	value := string(bt)

	// TTL
	var ttlSeconds int
	ttl, err := stateutils.ParseTTL(req.Metadata)
	if err != nil {
		return fmt.Errorf("error parsing TTL: %w", err)
	}
	if ttl != nil {
		ttlSeconds = *ttl
	}
	ttlStatement := "NULL"
	if ttlSeconds > 0 {
		// We're passing ttlStatements via string concatenation - no risk of SQL injection because we control the value and make sure it's a number
		ttlStatement = "systimestamp + numtodsinterval(" + strconv.Itoa(ttlSeconds) + ", 'SECOND')"
	}

	// Generate new etag
	etagObj, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("failed to generate UUID: %w", err)
	}
	etag := etagObj.String()

	var result sql.Result
	if !req.HasETag() {
		// Sprintf is required for table name because sql.DB does not substitute parameters for table names.
		// Other parameters use sql.DB parameter substitution.
		// With concurrency as first-write, an existing row is updated only if it's expired,
		// because expired rows are hidden from reads but not deleted.
		var matchedWhere string
		if req.Options.Concurrency == state.FirstWrite {
			matchedWhere = ` WHERE t.expiration_time IS NOT NULL AND t.expiration_time <= systimestamp`
		}
		// As per Discord Thread https://discord.com/channels/778680217417809931/901141713089863710/938520959562952735 expiration time is reset in case of an update.
		stmt := `MERGE INTO ` + o.metadata.TableName + ` t
			USING (SELECT :key key, :value value, :binary_yn binary_yn, :etag etag FROM dual) new_state_to_store
			ON (t.key = new_state_to_store.key)
			WHEN MATCHED THEN UPDATE SET value = new_state_to_store.value, binary_yn = new_state_to_store.binary_yn, update_time = systimestamp, etag = new_state_to_store.etag, t.expiration_time = ` + ttlStatement + matchedWhere + `
			WHEN NOT MATCHED THEN INSERT (t.key, t.value, t.binary_yn, t.etag, t.expiration_time) VALUES (new_state_to_store.key, new_state_to_store.value, new_state_to_store.binary_yn, new_state_to_store.etag, ` + ttlStatement + ` ) `
		result, err = db.ExecContext(ctx, stmt, req.Key, value, binaryYN, etag)
		if req.Options.Concurrency == state.FirstWrite && isFirstWriteConflict(err) {
			return state.NewETagError(state.ETagMismatch, err)
		}
	} else {
		// When first write policy is indicated, an existing record has to be updated - one that has the etag provided.
		updateStatement := `UPDATE ` + o.metadata.TableName + ` SET
			  value = :value,
			  binary_yn = :binary_yn,
			  etag = :new_etag,
			  update_time = systimestamp,
			  expiration_time = ` + ttlStatement + `
			 WHERE key = :key
			   AND etag = :etag
			   AND (expiration_time IS NULL OR expiration_time > systimestamp)`
		result, err = db.ExecContext(ctx, updateStatement, value, binaryYN, etag, req.Key, *req.ETag)
	}
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		if req.HasETag() || req.Options.Concurrency == state.FirstWrite {
			return state.NewETagError(state.ETagMismatch, err)
		}
		return errors.New("no item was updated")
	}
	return nil
}

// isFirstWriteConflict reports whether err is ORA-00001 (unique constraint violated),
// which the first-write MERGE returns when another writer inserts the key concurrently.
func isFirstWriteConflict(err error) bool {
	var oErr *network.OracleError
	return errors.As(err, &oErr) && oErr.ErrCode == 1
}

// Get returns data from the database. If data does not exist for the key an empty state.GetResponse will be returned.
func (o *oracleDatabaseAccess) Get(ctx context.Context, req *state.GetRequest) (*state.GetResponse, error) {
	if req.Key == "" {
		return nil, errors.New("missing key in get operation")
	}
	var (
		value      string
		binaryYN   string
		etag       string
		expireTime sql.NullTime
	)
	err := o.db.QueryRowContext(ctx, "SELECT value, binary_yn, etag, expiration_time FROM "+o.metadata.TableName+" WHERE key = :key AND (expiration_time IS NULL OR expiration_time > systimestamp)", req.Key).Scan(&value, &binaryYN, &etag, &expireTime)
	if err != nil {
		// If no rows exist, return an empty response, otherwise return the error.
		if err == sql.ErrNoRows {
			return &state.GetResponse{}, nil
		}
		return nil, err
	}

	var metadata map[string]string
	if expireTime.Valid {
		metadata = map[string]string{
			state.GetRespMetaKeyTTLExpireTime: expireTime.Time.UTC().Format(time.RFC3339),
		}
	}
	if binaryYN == "Y" {
		var (
			s    string
			data []byte
		)
		if err = json.Unmarshal([]byte(value), &s); err != nil {
			return nil, err
		}
		if data, err = base64.StdEncoding.DecodeString(s); err != nil {
			return nil, err
		}
		return &state.GetResponse{
			Data:     data,
			ETag:     &etag,
			Metadata: metadata,
		}, nil
	}
	return &state.GetResponse{
		Data:     []byte(value),
		ETag:     &etag,
		Metadata: metadata,
	}, nil
}

// BulkGet retrieves multiple keys. When the number of requested keys exceeds
// the configured BulkGetChunkSize, BulkGet issues multiple chunked queries
// sequentially (not in parallel) and merges the results. This avoids Oracle's
// hard 1000-expression limit on IN lists and reduces index pressure for large
// key sets.
//
// The default chunk size equals Oracle's IN-list limit (1000), so callers
// with <= 1000 keys see identical behavior to the pre-chunking implementation.
func (o *oracleDatabaseAccess) BulkGet(ctx context.Context, req []state.GetRequest) ([]state.BulkGetResponse, error) {
	if len(req) == 0 {
		return []state.BulkGetResponse{}, nil
	}

	// Validate all keys upfront — an empty key is a programmer bug, not a
	// per-key data issue, so we fail fast before issuing any query.
	for _, r := range req {
		if r.Key == "" {
			return nil, errors.New("missing key in bulk get operation")
		}
	}

	chunkSize := o.metadata.BulkGetChunkSize

	// Fast path: input fits in one chunk — no allocation overhead.
	if len(req) <= chunkSize {
		return o.bulkGetChunk(ctx, req), nil
	}

	// Chunked path: sequential chunks, results concatenated.
	res := make([]state.BulkGetResponse, 0, len(req))
	for start := 0; start < len(req); start += chunkSize {
		// Check context between chunks so a cancelled context stops promptly
		// instead of issuing wasted round-trips.
		if err := ctx.Err(); err != nil {
			for _, r := range req[start:] {
				res = append(res, state.BulkGetResponse{
					Key:   r.Key,
					Error: err.Error(),
				})
			}
			return res, nil
		}

		end := start + chunkSize
		if end > len(req) {
			end = len(req)
		}

		res = append(res, o.bulkGetChunk(ctx, req[start:end])...)
	}
	return res, nil
}

// bulkGetChunk executes a single IN-clause query for the given requests.
// Pre-condition: req is non-empty and all keys are non-empty.
//
// Errors surface as per-key Error entries in the response (consistent with
// other state stores like Redis and SQL Server), so this helper never returns
// a hard error.
func (o *oracleDatabaseAccess) bulkGetChunk(ctx context.Context, req []state.GetRequest) []state.BulkGetResponse {
	// Oracle supports the IN operator for bulk operations
	// Build the IN clause with bind variables
	// Oracle uses :1, :2, etc. for bind variables in the IN clause
	params := make([]any, len(req))
	bindVars := make([]string, len(req))
	for i, r := range req {
		params[i] = r.Key
		bindVars[i] = ":" + strconv.Itoa(i+1)
	}

	inClause := strings.Join(bindVars, ",")
	// Concatenation is required for table name because sql.DB does not substitute parameters for table names.
	//nolint:gosec
	query := "SELECT key, value, binary_yn, etag, expiration_time FROM " + o.metadata.TableName + " WHERE key IN (" + inClause + ") AND (expiration_time IS NULL OR expiration_time > systimestamp)"

	rows, err := o.db.QueryContext(ctx, query, params...)
	if err != nil {
		// If the query fails, return per-key error entries instead of
		// propagating the error, for consistency with other state stores
		// (e.g. Redis, SQL Server) which return HTTP 200 with per-key errors.
		res := make([]state.BulkGetResponse, len(req))
		for i, r := range req {
			res[i] = state.BulkGetResponse{
				Key:   r.Key,
				Error: "bulk get query failed: " + err.Error(),
			}
		}
		return res
	}
	defer rows.Close()

	var n int
	res := make([]state.BulkGetResponse, len(req))
	foundKeys := make(map[string]struct{}, len(req))

	for rows.Next() {
		if n >= len(req) {
			// Defensive: Oracle returned more rows than we have slots for.
			// Not expected (PK-on-key, bind params are distinct), but drop
			// the extras rather than panic so the collected results survive.
			o.logger.Warnf("Oracle BulkGet: query returned more records than expected (%d), discarding extras", len(req))
			break
		}

		var (
			key        string
			value      string
			binaryYN   string
			etag       string
			expireTime sql.NullTime
		)

		err = rows.Scan(&key, &value, &binaryYN, &etag, &expireTime)
		if err != nil {
			res[n] = state.BulkGetResponse{
				Key:   key,
				Error: err.Error(),
			}
		} else {
			response := state.BulkGetResponse{
				Key:  key,
				ETag: &etag,
			}

			if expireTime.Valid {
				response.Metadata = map[string]string{
					state.GetRespMetaKeyTTLExpireTime: expireTime.Time.UTC().Format(time.RFC3339),
				}
			}

			if binaryYN == "Y" {
				var (
					s    string
					data []byte
				)
				if err = json.Unmarshal([]byte(value), &s); err != nil {
					res[n] = state.BulkGetResponse{
						Key:   key,
						Error: "failed to decode binary value: " + err.Error(),
					}
					foundKeys[key] = struct{}{}
					n++
					continue
				}
				if data, err = base64.StdEncoding.DecodeString(s); err != nil {
					res[n] = state.BulkGetResponse{
						Key:   key,
						Error: "failed to decode binary value: " + err.Error(),
					}
					foundKeys[key] = struct{}{}
					n++
					continue
				}
				response.Data = data
			} else {
				response.Data = []byte(value)
			}

			res[n] = response
		}

		foundKeys[key] = struct{}{}
		n++
	}

	// rows.Err() reports errors from iteration; return what we have as per-key
	// errors for any keys not yet found, for consistency with other stores.
	if err = rows.Err(); err != nil {
		errMsg := err.Error()
		anyUnfound := false
		for _, r := range req {
			if _, ok := foundKeys[r.Key]; !ok {
				anyUnfound = true
				if n >= len(req) {
					break
				}
				res[n] = state.BulkGetResponse{
					Key:   r.Key,
					Error: "rows iteration failed: " + errMsg,
				}
				foundKeys[r.Key] = struct{}{}
				n++
			}
		}
		if !anyUnfound {
			o.logger.Warnf("Oracle BulkGet: rows iteration error after all rows processed: %v", err)
		}
		return res[:n]
	}

	// Populate missing keys with empty values
	// This is to ensure consistency with the other state stores that implement BulkGet as a loop over Get, and with the Get method
	if len(foundKeys) < len(req) {
		for _, r := range req {
			if _, ok := foundKeys[r.Key]; !ok {
				res[n] = state.BulkGetResponse{
					Key: r.Key,
				}
				n++
			}
		}
	}

	return res[:n]
}

// Delete removes an item from the state store.
func (o *oracleDatabaseAccess) Delete(ctx context.Context, req *state.DeleteRequest) error {
	return o.doDelete(ctx, o.db, req)
}

func (o *oracleDatabaseAccess) doDelete(ctx context.Context, db querier, req *state.DeleteRequest) (err error) {
	if req.Key == "" {
		return errors.New("missing key in delete operation")
	}

	var result sql.Result
	if !req.HasETag() {
		result, err = db.ExecContext(ctx, "DELETE FROM "+o.metadata.TableName+" WHERE key = :key", req.Key)
	} else {
		result, err = db.ExecContext(ctx, "DELETE FROM "+o.metadata.TableName+" WHERE key = :key AND etag = :etag AND (expiration_time IS NULL OR expiration_time > systimestamp)", req.Key, *req.ETag)
	}
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 && req.ETag != nil && *req.ETag != "" {
		return state.NewETagError(state.ETagMismatch, nil)
	}
	return nil
}

func (o *oracleDatabaseAccess) ExecuteMulti(parentCtx context.Context, reqs []state.TransactionalStateOperation) error {
	tx, err := o.db.BeginTx(parentCtx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, op := range reqs {
		switch req := op.(type) {
		case state.SetRequest:
			err = o.doSet(parentCtx, tx, &req)
			if err != nil {
				return err
			}
		case state.DeleteRequest:
			err = o.doDelete(parentCtx, tx, &req)
			if err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported operation: %s", req.Operation())
		}
	}
	return tx.Commit()
}

func (o *oracleDatabaseAccess) initTables(ctx context.Context) error {
	if err := o.ensureStateTable(o.metadata.TableName); err != nil {
		return err
	}
	if o.metadata.CleanupInterval <= 0 {
		return nil
	}
	key := cleanupTableKey(o.metadata.TableName)
	if err := o.ensureCleanupRow(ctx, key); err != nil {
		return fmt.Errorf("initializing state cleanup: %w", err)
	}

	var err error
	o.gc, err = commonsql.ScheduleGarbageCollector(commonsql.GCOptions{
		Logger: o.logger,
		UpdateLastCleanupQuery: func(intervalMS any) (string, any) {
			// Only the sidecar that advances this timestamp will issue the DELETE.
			return fmt.Sprintf(`UPDATE dapr_state_cleanup SET last_cleanup = SYSTIMESTAMP
				WHERE state_table = :1 AND (last_cleanup IS NULL OR
				last_cleanup <= SYSTIMESTAMP - NUMTODSINTERVAL(%d / 1000, 'SECOND'))`, intervalMS), key
		},
		DeleteExpiredValuesQuery: "DELETE FROM " + o.metadata.TableName + " WHERE expiration_time <= SYSTIMESTAMP",
		CleanupInterval:          o.metadata.CleanupInterval,
		DB:                       commonsql.AdaptDatabaseSQLConn(o.db),
	})
	return err
}

// Oracle folds unquoted names to uppercase. Keep the spelling of quoted
// identifiers and leave the table reference used in SQL unchanged.
func cleanupTableKey(table string) string {
	table = strings.TrimSpace(table)
	if strings.ContainsRune(table, '"') {
		return table
	}
	return strings.ToUpper(table)
}

// Keep one timestamp per state table outside the application key space.
func (o *oracleDatabaseAccess) ensureCleanupRow(ctx context.Context, key string) error {
	const findRow = "SELECT 1 FROM dapr_state_cleanup WHERE state_table = :1"
	var exists int
	err := o.db.QueryRowContext(ctx, findRow, key).Scan(&exists)
	var oracleErr *network.OracleError
	if errors.As(err, &oracleErr) && oracleErr.ErrCode == 942 { // ORA-00942: table does not exist
		_, err = o.db.ExecContext(ctx, `CREATE TABLE dapr_state_cleanup (
			state_table VARCHAR2(512) PRIMARY KEY,
			last_cleanup TIMESTAMP WITH TIME ZONE NULL)`)
		// Another sidecar may have created the table after our lookup.
		if err != nil && (!errors.As(err, &oracleErr) || oracleErr.ErrCode != 955) {
			return err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	_, err = o.db.ExecContext(ctx, "INSERT INTO dapr_state_cleanup (state_table) VALUES (:1)", key)
	if errors.As(err, &oracleErr) && oracleErr.ErrCode == 1 { // Another sidecar inserted the same primary key.
		return nil
	}
	return err
}

// Close implements io.Closer. Stop cleanup before closing its database.
func (o *oracleDatabaseAccess) Close() error {
	var err error
	if o.gc != nil {
		err = o.gc.Close()
	}
	if o.db != nil {
		return errors.Join(err, o.db.Close())
	}
	return err
}

func (o *oracleDatabaseAccess) ensureStateTable(stateTableName string) error {
	// TODO: This is not atomic and can lead to race conditions if multiple sidecars are starting up at the same time
	exists, err := tableExists(o.db, stateTableName)
	if err != nil {
		return err
	}
	if !exists {
		o.logger.Info("Creating state table")
		//nolint:gosec // DDL: table name not parameterizable, comes from validated component config
		createTable := `CREATE TABLE ` + stateTableName + ` (
						key varchar2(100) NOT NULL PRIMARY KEY,
						value clob NOT NULL,
						binary_yn varchar2(1) NOT NULL,
						etag varchar2(50)  NOT NULL,
						creation_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL ,
						expiration_time TIMESTAMP WITH TIME ZONE NULL,
						update_time TIMESTAMP WITH TIME ZONE NULL)`
		_, err = o.db.Exec(createTable)
		if err != nil {
			return err
		}
	}
	return nil
}

func tableExists(db *sql.DB, tableName string) (bool, error) {
	//nolint:gosec
	query := fmt.Sprintf("SELECT 1 FROM %s WHERE ROWNUM = 1", tableName)

	var dummy int
	err := db.QueryRow(query).Scan(&dummy)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil // Table exists but is empty
		}
		return false, nil // Likely a table does not exist error
	}
	return true, nil
}

func (o *oracleDatabaseAccess) KeysLike(ctx context.Context, req *state.KeysLikeRequest) (*state.KeysLikeResponse, error) {
	if len(req.Pattern) == 0 {
		return nil, state.ErrKeysLikeEmptyPattern
	}
	if o.db == nil {
		return nil, errors.New("oracle db not initialized")
	}

	table := o.metadata.TableName

	baseWhere := " WHERE key LIKE :pat ESCAPE '\\' AND (expiration_time IS NULL OR expiration_time > SYSTIMESTAMP) "

	args := []any{req.Pattern}

	seek := ""
	if req.ContinuationToken != nil && *req.ContinuationToken != "" {
		seek = " AND key > :token "
		args = append(args, *req.ContinuationToken)
	}

	orderBy := " ORDER BY key ASC "

	var query string
	var pageSize uint32

	if req.PageSize != nil && *req.PageSize > 0 {
		pageSize = *req.PageSize
		take := int64(pageSize) + 1

		query = fmt.Sprintf(`
SELECT key FROM (
  SELECT key
  FROM %s
  %s%s%s
)
WHERE ROWNUM <= :take
`, table, baseWhere, seek, orderBy)

		args = append(args, take)
	} else {
		query = fmt.Sprintf(`
SELECT key
FROM %s
%s%s%s
`, table, baseWhere, seek, orderBy)
	}

	rows, err := o.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	keys := make([]string, 0, 256)
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	resp := &state.KeysLikeResponse{
		Keys: make([]string, 0, len(keys)),
	}

	//nolint:gosec
	if pageSize > 0 && uint32(len(keys)) > pageSize {
		keys = keys[:pageSize]
		// The next page seeks with key > token, so the token is the last returned key.
		last := keys[pageSize-1]
		resp.ContinuationToken = &last
	}

	resp.Keys = append(resp.Keys, keys...)
	return resp, nil
}
