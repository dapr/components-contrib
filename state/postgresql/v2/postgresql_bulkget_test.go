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
	"errors"
	"testing"

	pgxmock "github.com/pashagolub/pgxmock/v2"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/state"
)

func TestBulkGetReturnsRowsError(t *testing.T) {
	p, db := newETagMock(t)

	rowErr := errors.New("connection reset by peer")
	db.ExpectQuery("SELECT").WithArgs([]string{"a", "b"}).WillReturnRows(
		pgxmock.NewRows([]string{"key", "value", "etag", "expires_at"}).
			AddRow("a", []byte(`"a"`), testETag, nil).
			RowError(1, rowErr))

	_, err := p.BulkGet(t.Context(), []state.GetRequest{{Key: "a"}, {Key: "b"}}, state.BulkGetOpts{})
	require.ErrorIs(t, err, rowErr)
}
