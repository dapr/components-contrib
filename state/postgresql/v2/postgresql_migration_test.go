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

package postgresql

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	pgxmock "github.com/pashagolub/pgxmock/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsUnsupportedIdentityErr(t *testing.T) {
	t.Run("feature not supported pg error", func(t *testing.T) {
		err := &pgconn.PgError{Code: pgerrcode.FeatureNotSupported, Message: "unimplemented"}
		assert.True(t, isUnsupportedIdentityErr(err))
	})

	t.Run("syntax error pg error", func(t *testing.T) {
		err := &pgconn.PgError{Code: pgerrcode.SyntaxError, Message: "syntax error at or near generated"}
		assert.True(t, isUnsupportedIdentityErr(err))
	})

	t.Run("unimplemented message", func(t *testing.T) {
		assert.True(t, isUnsupportedIdentityErr(errors.New("ERROR: unimplemented: ... (SQLSTATE 0A000)")))
	})

	t.Run("unrelated error", func(t *testing.T) {
		assert.False(t, isUnsupportedIdentityErr(errors.New("connection refused")))
	})
}

func TestSetRowIDSequenceVal(t *testing.T) {
	db, err := pgxmock.NewPool()
	require.NoError(t, err)
	defer db.Close()

	db.ExpectExec(`SELECT setval\(\$1::regclass, COALESCE\(\(SELECT MAX\(row_id\) FROM "public"\."state"\), 0\) \+ 1, false\)`).
		WithArgs("public.state_row_id_seq").
		WillReturnResult(pgxmock.NewResult("SELECT", 1))

	err = setRowIDSequenceVal(context.Background(), db, `"public"."state"`, "public.state_row_id_seq")
	require.NoError(t, err)
	require.NoError(t, db.ExpectationsWereMet())
}
