/*
Copyright 2022 The Dapr Authors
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

package postgres

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/pashagolub/pgxmock/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	pgauth "github.com/dapr/components-contrib/common/authentication/postgresql"
	"github.com/dapr/components-contrib/configuration"
	metadatapkg "github.com/dapr/components-contrib/metadata"
	"github.com/dapr/kit/logger"
)

func TestSelectAllQuery(t *testing.T) {
	g := &configuration.GetRequest{}
	expected := "SELECT * FROM cfgtbl"
	query, _, err := buildQuery(g, "cfgtbl")
	if err != nil {
		t.Errorf("Error building query: %v ", err)
	}
	assert.Equal(t, expected, query, "did not get expected result. Got: '%v' , Expected: '%v'", query, expected)

	g = &configuration.GetRequest{
		Keys: []string{},
		Metadata: map[string]string{
			"Version": "1.0",
		},
	}
	query, _, err = buildQuery(g, "cfgtbl")
	if err != nil {
		t.Errorf("Error building query: %v ", err)
	}
	require.NoError(t, err, "Error building query: %v ", err)
	assert.Equal(t, expected, query, "did not get expected result. Got: '%v' , Expected: '%v'", query, expected)
}

func TestPostgresbuildQuery(t *testing.T) {
	g := &configuration.GetRequest{
		Keys: []string{"someKey"},
		Metadata: map[string]string{
			"Version": "1.0",
		},
	}

	query, params, err := buildQuery(g, "cfgtbl")
	_ = params
	require.NoError(t, err, "Error building query: %v ", err)
	expected := "SELECT * FROM cfgtbl WHERE KEY IN ($1) AND $2 = $3"
	assert.Equal(t, expected, query, "did not get expected result. Got: '%v' , Expected: '%v'", query, expected)
	i := 0
	for _, v := range params {
		got := v.(string)
		switch i {
		case 0:
			expected := "someKey"
			assert.Equal(t, expected, got, "Did not get expected result. Got: '%v' , Expected: '%v'", got, expected)
		case 1:
			expected := "Version"
			assert.Equal(t, expected, got, "Did not get expected result. Got: '%v' , Expected: '%v'", got, expected)
		case 2:
			expected := "1.0"
			assert.Equal(t, expected, got, "Did not get expected result. Got: '%v' , Expected: '%v'", got, expected)
		}
		i++
	}
}

func TestConnectAndQuery(t *testing.T) {
	m := metadata{
		PostgresAuthMetadata: pgauth.PostgresAuthMetadata{
			ConnectionString: "mockConnectionString",
		},
		ConfigTable: "mockConfigTable",
	}

	mock, err := pgxmock.NewPool()
	require.NoError(t, err)
	defer mock.Close()

	query := "SELECT EXISTS (SELECT FROM pg_tables where tablename = '" + m.ConfigTable + "'"
	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WillReturnRows(pgxmock.NewRows(
			[]string{"exists"}).
			AddRow(string("t")),
		)
	rows := mock.QueryRow(t.Context(), query)
	var id string
	err = rows.Scan(&id)
	require.NoError(t, err, "error in scan")
	err = mock.ExpectationsWereMet()
	require.NoError(t, err, "pgxmock error in expectations were met")
}

func TestValidateInput(t *testing.T) {
	keys := []string{"testKey1", "testKey2"}
	require.NoError(t, validateInput(keys), "incorrect input provided: %v", keys)

	var keys2 []string
	require.NoError(t, validateInput(keys), "incorrect input provided: %v", keys2)

	keys3 := []string{"Name 1=1"}
	require.Error(t, validateInput(keys3), "invalid key : 'Name 1=1'")
}

func TestMetadataNotifyChannel(t *testing.T) {
	t.Run("custom notifyChannel is parsed correctly", func(t *testing.T) {
		m := metadata{}
		props := map[string]string{
			"connectionString": "host=localhost user=postgres password=example port=5432 database=testdb",
			"table":            "configtable",
			"notifyChannel":    "myconfig",
		}
		err := m.InitWithMetadata(props)
		require.NoError(t, err)
		assert.Equal(t, "myconfig", m.NotifyChannel)
	})

	t.Run("legacy pgNotifyChannel alias is parsed correctly", func(t *testing.T) {
		m := metadata{}
		props := map[string]string{
			"connectionString": "host=localhost user=postgres password=example port=5432 database=testdb",
			"table":            "configtable",
			"pgNotifyChannel":  "myconfig",
		}
		err := m.InitWithMetadata(props)
		require.NoError(t, err)
		assert.Equal(t, "myconfig", m.NotifyChannel)
	})

	t.Run("missing notifyChannel is allowed at init", func(t *testing.T) {
		m := metadata{}
		props := map[string]string{
			"connectionString": "host=localhost user=postgres password=example port=5432 database=testdb",
			"table":            "configtable",
		}
		err := m.InitWithMetadata(props)
		require.NoError(t, err)
		assert.Empty(t, m.NotifyChannel)
	})

	t.Run("invalid NotifyChannel with uppercase fails", func(t *testing.T) {
		m := metadata{}
		props := map[string]string{
			"connectionString": "host=localhost user=postgres password=example port=5432 database=testdb",
			"table":            "configtable",
			"notifyChannel":    "MyConfig",
		}
		err := m.InitWithMetadata(props)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid notifyChannel name")
	})

	t.Run("invalid notifyChannel with special chars fails", func(t *testing.T) {
		m := metadata{}
		props := map[string]string{
			"connectionString": "host=localhost user=postgres password=example port=5432 database=testdb",
			"table":            "configtable",
			"notifyChannel":    "config; DROP TABLE--",
		}
		err := m.InitWithMetadata(props)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid notifyChannel name")
	})

	t.Run("notifyChannel exceeding max length fails", func(t *testing.T) {
		m := metadata{}
		longName := strings.Repeat("a", maxIdentifierLength+1)
		props := map[string]string{
			"connectionString": "host=localhost user=postgres password=example port=5432 database=testdb",
			"table":            "configtable",
			"notifyChannel":    longName,
		}
		err := m.InitWithMetadata(props)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "notifyChannel name is too long")
	})
}

func TestSubscribeNotifyChannelPrecedence(t *testing.T) {
	// newStore creates a minimal ConfigurationStore with metadata set but no
	// DB connection. This is sufficient to exercise the channel resolution and
	// validation logic in Subscribe, which runs before any DB call.
	newStore := func(componentChannel string) *ConfigurationStore {
		return &ConfigurationStore{
			metadata: metadata{
				ConfigTable:   "cfgtbl",
				NotifyChannel: componentChannel,
			},
			ActiveSubscriptions: make(map[string]*subscription),
		}
	}

	t.Run("component metadata takes precedence over request pgNotifyChannel", func(t *testing.T) {
		store := newStore("COMPONENT_UPPER")
		_, err := store.Subscribe(t.Context(),
			&configuration.SubscribeRequest{
				Keys: []string{"key1"},
				Metadata: map[string]string{
					"pgNotifyChannel": "validlegacy",
				},
			}, func(ctx context.Context, e *configuration.UpdateEvent) error { return nil })
		require.Error(t, err)
		assert.Contains(t, err.Error(), "COMPONENT_UPPER", "expected component metadata to take precedence")
	})

	t.Run("legacy pgNotifyChannel in request is used when component metadata is empty", func(t *testing.T) {
		store := newStore("")
		_, err := store.Subscribe(t.Context(),
			&configuration.SubscribeRequest{
				Keys: []string{"key1"},
				Metadata: map[string]string{
					"pgNotifyChannel": "LEGACY_UPPER",
				},
			}, func(ctx context.Context, e *configuration.UpdateEvent) error { return nil })
		require.Error(t, err)
		assert.Contains(t, err.Error(), "LEGACY_UPPER", "expected the legacy key value to be used")
	})

	t.Run("component metadata is used when no request metadata keys set", func(t *testing.T) {
		store := newStore("COMPONENT_UPPER")
		_, err := store.Subscribe(t.Context(),
			&configuration.SubscribeRequest{
				Keys:     []string{"key1"},
				Metadata: map[string]string{},
			}, func(ctx context.Context, e *configuration.UpdateEvent) error { return nil })
		require.Error(t, err)
		assert.Contains(t, err.Error(), "COMPONENT_UPPER", "expected the component metadata value to be used")
	})

	t.Run("error when no channel set anywhere", func(t *testing.T) {
		store := newStore("")
		_, err := store.Subscribe(t.Context(),
			&configuration.SubscribeRequest{
				Keys:     []string{"key1"},
				Metadata: map[string]string{},
			}, func(ctx context.Context, e *configuration.UpdateEvent) error { return nil })
		require.Error(t, err)
		assert.Contains(t, err.Error(), "notifyChannel must be set")
	})
}

func TestHandleSubscribedChange(t *testing.T) {
	row := func(metadata string) string {
		return `{"table": "cfgtbl", "action": "UPDATE", "data": {"key": "key1", "value": "v1", "version": "2", "metadata": ` + metadata + `}}`
	}
	item := func(metadata map[string]string) *configuration.Item {
		return &configuration.Item{Value: "v1", Version: "2", Metadata: metadata}
	}
	tests := map[string]struct {
		payload string
		want    *configuration.Item
	}{
		"metadata with strings": {
			payload: row(`{"team": "shop"}`),
			want:    item(map[string]string{"team": "shop"}),
		},
		"metadata with other types": {
			payload: row(`{"team": "shop", "id": 12345678901234567890, "enabled": true, "owner": null, "tags": ["a", "b"]}`),
			want: item(map[string]string{
				"team": "shop", "id": "12345678901234567890", "enabled": "true", "owner": "", "tags": `["a", "b"]`,
			}),
		},
		"no metadata": {
			payload: row(`null`),
			want:    item(map[string]string{}),
		},
		"value and version that are not strings": {
			payload: `{"data": {"key": "key1", "value": 5, "version": 2, "metadata": {}}}`,
			want:    &configuration.Item{Value: "5", Version: "2", Metadata: map[string]string{}},
		},
		"value and version that are null": {
			payload: `{"data": {"key": "key1", "value": null, "version": null}}`,
			want:    &configuration.Item{Metadata: map[string]string{}},
		},
		"upper case columns": {
			payload: `{"data": {"KEY": "key1", "VALUE": "v1", "VERSION": "2", "METADATA": {"team": "shop"}}}`,
			want:    item(map[string]string{"team": "shop"}),
		},
		"metadata that is not an object": {payload: row(`["a"]`)},
		"another key":                    {payload: `{"data": {"key": "key2", "value": null, "metadata": {"id": 1}}}`},
		"key that is null":               {payload: `{"data": {"key": null, "value": "v1"}}`},
		"no data":                        {payload: `{"table": "cfgtbl"}`},
		"data that is not an object":     {payload: `{"data": "key1"}`},
		"not JSON":                       {payload: `key1`},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			store := &ConfigurationStore{
				logger: logger.NewLogger("test"),
				ActiveSubscriptions: map[string]*subscription{
					"id1": {channel: "cfgchannel", keys: []string{"key1"}},
				},
			}
			var got *configuration.UpdateEvent
			handler := func(_ context.Context, e *configuration.UpdateEvent) error {
				got = e
				return nil
			}
			store.handleSubscribedChange(t.Context(), handler, &pgconn.Notification{Payload: tc.payload}, "cfgchannel", "id1")
			if tc.want == nil {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, "id1", got.ID)
			assert.Equal(t, map[string]*configuration.Item{"key1": tc.want}, got.Items)
		})
	}
}

func TestScanMetadata(t *testing.T) {
	scan := func(src []byte) (map[string]string, error) {
		var metadata map[string]string
		err := pgtype.NewMap().Scan(pgtype.JSONOID, pgtype.TextFormatCode, src, (*stringMetadata)(&metadata))
		return metadata, err
	}

	metadata, err := scan([]byte(`{"team": "shop", "retries": 3, "enabled": true}`))
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "shop", "retries": "3", "enabled": "true"}, metadata)

	metadata, err = scan(nil)
	require.NoError(t, err)
	assert.Nil(t, metadata)
}

func TestPostgresConfigurationWithIAM(t *testing.T) {
	// testcontainers spins up Linux containers (moto, postgres) that rely on the
	// bridge network driver. On Windows, Docker runs in Windows-container mode and
	// does not ship the bridge plugin, so container creation fails even when the
	// Docker daemon is reachable. Skip explicitly rather than letting the test hang
	// or produce a confusing "plugin not found" error.
	if runtime.GOOS != "linux" {
		t.Skip("testcontainers bridge network unavailable on non-Linux platforms")
	}

	ctx := t.Context()

	// Testing use of moto to mock AWS services for IAM authentication
	motoContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "motoserver/moto:5.1.19",
			ExposedPorts: []string{"5000/tcp"},
			WaitingFor:   wait.ForLog("Running on http://127.0.0.1:5000"),
		},
		Started: true,
	})
	require.NoError(t, err)
	defer func() { _ = motoContainer.Terminate(ctx) }()

	motoHost, err := motoContainer.Host(ctx)
	require.NoError(t, err)
	motoPort, err := motoContainer.MappedPort(ctx, "5000")
	require.NoError(t, err)
	motoURL := "http://" + net.JoinHostPort(motoHost, motoPort.Port())

	t.Setenv("AWS_ENDPOINT_URL", motoURL)
	t.Setenv("AWS_ACCESS_KEY_ID", "testing")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "testing")
	t.Setenv("AWS_REGION", "us-east-1")

	pgContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:18",
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_PASSWORD": "password",
				"POSTGRES_DB":       "testdb",
			},
			WaitingFor: wait.ForAll(
				wait.ForListeningPort("5432/tcp"),
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
			),
		},
		Started: true,
	})
	require.NoError(t, err)
	defer func() { _ = pgContainer.Terminate(ctx) }()

	pgHost, err := pgContainer.Host(ctx)
	require.NoError(t, err)
	pgPort, err := pgContainer.MappedPort(ctx, "5432")
	require.NoError(t, err)

	pgConnString := "postgres://postgres:password@" + net.JoinHostPort(pgHost, pgPort.Port()) + "/testdb?sslmode=disable"

	pgConn, err := pgx.Connect(ctx, pgConnString)
	require.NoError(t, err)
	defer func() { _ = pgConn.Close(ctx) }()

	cfg, err := config.LoadDefaultConfig(ctx)
	require.NoError(t, err)

	token, err := auth.BuildAuthToken(ctx, net.JoinHostPort(pgHost, pgPort.Port()), "us-east-1", "testuser", cfg.Credentials)
	require.NoError(t, err)

	_, err = pgConn.Exec(ctx, fmt.Sprintf("CREATE USER testuser WITH PASSWORD '%s'", token))
	require.NoError(t, err)

	_, err = pgConn.Exec(ctx, "CREATE TABLE config_table (key TEXT PRIMARY KEY, value TEXT, version TEXT, metadata JSONB)")
	require.NoError(t, err)

	_, err = pgConn.Exec(ctx, "GRANT ALL ON config_table TO testuser")
	require.NoError(t, err)

	t.Run("Valid IAM Authentication", func(t *testing.T) {
		metadata := map[string]string{
			"connectionString": "postgres://testuser@" + net.JoinHostPort(pgHost, pgPort.Port()) + "/testdb?sslmode=disable",
			"table":            "config_table",
			"useAWSIAM":        "true",
			"awsRegion":        "us-east-1",
			"awsAccessKey":     "testing",
			"awsSecretKey":     "testing",
		}

		store := NewPostgresConfigurationStore(logger.NewLogger("test"))
		err := store.Init(ctx, configuration.Metadata{Base: metadatapkg.Base{Properties: metadata}})
		require.NoError(t, err)

		t.Run("Get Request", func(t *testing.T) {
			resp, err2 := store.Get(ctx, &configuration.GetRequest{})
			require.NoError(t, err2)
			assert.Empty(t, resp.Items)
		})

		err = store.Close()
		require.NoError(t, err)
	})

	t.Run("Invalid IAM Authentication", func(t *testing.T) {
		metadata := map[string]string{
			"connectionString": "postgres://testuser@" + net.JoinHostPort(pgHost, pgPort.Port()) + "/testdb?sslmode=disable",
			"table":            "config_table",
			"useAWSIAM":        "true",
			"awsRegion":        "us-east-1",
			"awsAccessKey":     "testingincorrect",
			"awsSecretKey":     "testingincorrect",
		}

		store := NewPostgresConfigurationStore(logger.NewLogger("test"))
		err := store.Init(ctx, configuration.Metadata{Base: metadatapkg.Base{Properties: metadata}})
		require.Error(t, err)

		err = store.Close()
		require.NoError(t, err)
	})
}
