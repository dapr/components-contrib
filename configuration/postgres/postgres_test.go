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
	"errors"
	"fmt"
	"net"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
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

// fakePostgres is a server that supports LISTEN and has a configuration table with one item.
// Reading the table is not allowed if no value is set.
type fakePostgres struct {
	net.Listener
	value     atomic.Value
	version   atomic.Int32
	listening chan *fakePostgresConn
	// ignoreQuery makes the server stop responding when the table is read
	ignoreQuery atomic.Bool
	// changes has values that are set while the table is read, one for each read
	changes chan string
}

type fakePostgresConn struct {
	net.Conn
	*pgproto3.Backend
}

func newFakePostgres(t *testing.T) *fakePostgres {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })

	f := &fakePostgres{Listener: l, listening: make(chan *fakePostgresConn, 10), changes: make(chan string, 10)}
	f.version.Store(1)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go f.serve(&fakePostgresConn{Conn: conn, Backend: pgproto3.NewBackend(conn, conn)})
		}
	}()
	return f
}

func (f *fakePostgres) serve(c *fakePostgresConn) {
	defer c.Close()
	if _, err := c.ReceiveStartupMessage(); err != nil {
		return
	}
	c.Send(&pgproto3.AuthenticationOk{})
	c.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	c.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	c.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})

	for c.Flush() == nil {
		msg, err := c.Receive()
		if err != nil {
			return
		}
		query, ok := msg.(*pgproto3.Query)
		if !ok {
			return
		}

		isListen := strings.HasPrefix(query.String, "listen ")
		switch {
		case isListen:
			c.Send(&pgproto3.CommandComplete{CommandTag: []byte("LISTEN")})
		case strings.HasPrefix(query.String, "SELECT * FROM cfgtbl") && f.ignoreQuery.CompareAndSwap(true, false):
			_, _ = c.Receive()
			return
		case strings.HasPrefix(query.String, "SELECT * FROM cfgtbl") && f.value.Load() == nil:
			c.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: pgerrcode.InsufficientPrivilege, Message: "permission denied"})
		case strings.HasPrefix(query.String, "SELECT * FROM cfgtbl"):
			current := f.value.Load().(string)
			if len(f.changes) > 0 {
				value := <-f.changes
				f.value.Store(value)
				c.Send(newNotification(value))
			}
			c.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
				{Name: []byte("key"), DataTypeOID: pgtype.TextOID},
				{Name: []byte("value"), DataTypeOID: pgtype.TextOID},
				{Name: []byte("version"), DataTypeOID: pgtype.TextOID},
				{Name: []byte("metadata"), DataTypeOID: pgtype.JSONOID},
			}})
			c.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("key1"), []byte(current), []byte(strconv.Itoa(int(f.version.Load()))), []byte("{}")}})
			c.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		default:
			c.Send(&pgproto3.EmptyQueryResponse{})
		}
		c.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if isListen {
			if c.Flush() != nil {
				return
			}
			f.listening <- c
		}
	}
}

func newNotification(value string) *pgproto3.NotificationResponse {
	return &pgproto3.NotificationResponse{
		Channel: "cfgchannel",
		Payload: `{"data": {"key": "key1", "value": "` + value + `", "version": "1", "metadata": {}}}`,
	}
}

func (c *fakePostgresConn) notify(t *testing.T, value string) {
	t.Helper()
	buf, err := newNotification(value).Encode(nil)
	require.NoError(t, err)
	_, err = c.Write(buf)
	require.NoError(t, err)
}

func (f *fakePostgres) newStore(t *testing.T) *ConfigurationStore {
	t.Helper()
	config, err := pgxpool.ParseConfig("postgres://user@" + f.Addr().String() + "/db?sslmode=disable&pool_max_conns=1")
	require.NoError(t, err)
	config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	client, err := pgxpool.NewWithConfig(t.Context(), config)
	require.NoError(t, err)

	store := &ConfigurationStore{
		metadata:            metadata{ConfigTable: "cfgtbl", NotifyChannel: "cfgchannel", Timeout: defaultTimeout},
		client:              client,
		logger:              logger.NewLogger("test"),
		ActiveSubscriptions: make(map[string]*subscription),
	}
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out")
		panic("unreachable")
	}
}

func TestSubscribeAfterConnectionLoss(t *testing.T) {
	req := &configuration.SubscribeRequest{Keys: []string{"key1"}}

	t.Run("subscribes again and sends missed changes", func(t *testing.T) {
		server := newFakePostgres(t)
		store := server.newStore(t)
		events := make(chan *configuration.UpdateEvent, 10)
		id, err := store.Subscribe(t.Context(), req, func(_ context.Context, e *configuration.UpdateEvent) error {
			events <- e
			return nil
		})
		require.NoError(t, err)

		requireEvent := func(value string) {
			t.Helper()
			e := receive(t, events)
			assert.Equal(t, id, e.ID)
			require.Contains(t, e.Items, "key1")
			assert.Equal(t, value, e.Items["key1"].Value)
		}

		conn := receive(t, server.listening)
		conn.notify(t, "v1")
		requireEvent("v1")

		// Changed while the subscription is not connected
		server.value.Store("v2")
		require.NoError(t, conn.Close())

		conn = receive(t, server.listening)
		requireEvent("v2")
		conn.notify(t, "v3")
		requireEvent("v3")
	})

	t.Run("handles notifications while the current values cannot be read", func(t *testing.T) {
		server := newFakePostgres(t)
		store := server.newStore(t)
		events := make(chan *configuration.UpdateEvent, 10)
		_, err := store.Subscribe(t.Context(), req, func(_ context.Context, e *configuration.UpdateEvent) error {
			events <- e
			return nil
		})
		require.NoError(t, err)

		require.NoError(t, receive(t, server.listening).Close())
		receive(t, server.listening).notify(t, "v1")
		assert.Equal(t, "v1", receive(t, events).Items["key1"].Value)

		// The values are read again on the same connection
		server.value.Store("v2")
		assert.Equal(t, "v2", receive(t, events).Items["key1"].Value)
		assert.Empty(t, server.listening)
	})

	t.Run("sends the current values again if the handler fails", func(t *testing.T) {
		server := newFakePostgres(t)
		store := server.newStore(t)
		calls := make(chan string, 10)
		_, err := store.Subscribe(t.Context(), req, func(_ context.Context, e *configuration.UpdateEvent) error {
			calls <- e.Items["key1"].Value
			if len(calls) == 1 {
				return errors.New("failed")
			}
			return nil
		})
		require.NoError(t, err)

		server.value.Store("v1")
		require.NoError(t, receive(t, server.listening).Close())
		require.Eventually(t, func() bool { return len(calls) == 2 }, 10*time.Second, 10*time.Millisecond)
		assert.Equal(t, "v1", <-calls)
		assert.Equal(t, "v1", <-calls)
	})

	t.Run("does not send an older value after a newer one", func(t *testing.T) {
		server := newFakePostgres(t)
		store := server.newStore(t)
		events := make(chan string, 10)
		_, err := store.Subscribe(t.Context(), req, func(_ context.Context, e *configuration.UpdateEvent) error {
			events <- e.Items["key1"].Value
			return nil
		})
		require.NoError(t, err)

		server.value.Store("v0")
		for _, value := range []string{"v1", "v2", "v3", "v4", "v5"} {
			server.changes <- value
		}
		require.NoError(t, receive(t, server.listening).Close())
		var values []string
		require.Eventually(t, func() bool {
			for len(events) > 0 {
				values = append(values, <-events)
			}
			return len(values) > 0 && len(events) == 0
		}, 10*time.Second, 200*time.Millisecond)
		assert.IsIncreasing(t, append([]string{"v0"}, values...))
		assert.Equal(t, server.value.Load(), values[len(values)-1])
	})

	t.Run("sends the current value after a notification for an older version", func(t *testing.T) {
		server := newFakePostgres(t)
		store := server.newStore(t)
		events := make(chan *configuration.UpdateEvent, 10)
		_, err := store.Subscribe(t.Context(), req, func(_ context.Context, e *configuration.UpdateEvent) error {
			events <- e
			return nil
		})
		require.NoError(t, err)

		server.value.Store("new")
		server.version.Store(2)
		server.changes <- "old"
		require.NoError(t, receive(t, server.listening).Close())
		assert.Equal(t, "old", receive(t, events).Items["key1"].Value)
		assert.Equal(t, "new", receive(t, events).Items["key1"].Value)
	})

	t.Run("subscribes again if the connection stops responding", func(t *testing.T) {
		server := newFakePostgres(t)
		store := server.newStore(t)
		store.metadata.Timeout = 100 * time.Millisecond
		events := make(chan *configuration.UpdateEvent, 10)
		_, err := store.Subscribe(t.Context(), req, func(_ context.Context, e *configuration.UpdateEvent) error {
			events <- e
			return nil
		})
		require.NoError(t, err)

		server.value.Store("v1")
		server.ignoreQuery.Store(true)
		require.NoError(t, receive(t, server.listening).Close())
		assert.Equal(t, "v1", receive(t, events).Items["key1"].Value)
	})

	t.Run("does not reuse the connection of a canceled subscription", func(t *testing.T) {
		server := newFakePostgres(t)
		store := server.newStore(t)
		events := make(chan *configuration.UpdateEvent, 10)
		handler := func(_ context.Context, e *configuration.UpdateEvent) error {
			events <- e
			return nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		_, err := store.Subscribe(ctx, req, handler)
		require.NoError(t, err)
		canceled := receive(t, server.listening)
		canceled.notify(t, "v1")
		receive(t, events)
		cancel()
		store.wg.Wait()

		_, err = store.Subscribe(t.Context(), req, handler)
		require.NoError(t, err)
		assert.NotSame(t, canceled, receive(t, server.listening))
	})

	t.Run("stops retrying when the subscription is canceled", func(t *testing.T) {
		server := newFakePostgres(t)
		store := server.newStore(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		_, err := store.Subscribe(ctx, req, func(context.Context, *configuration.UpdateEvent) error { return nil })
		require.NoError(t, err)

		conn := receive(t, server.listening)
		require.NoError(t, server.Close())
		require.NoError(t, conn.Close())
		cancel()

		stopped := make(chan struct{})
		go func() {
			store.wg.Wait()
			close(stopped)
		}()
		receive(t, stopped)
	})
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

func TestUnsubscribeWithoutFreeConnection(t *testing.T) {
	req := &configuration.SubscribeRequest{Keys: []string{"key1"}}
	server := newFakePostgres(t)
	store := server.newStore(t)
	events := make(chan *configuration.UpdateEvent, 10)
	handler := func(_ context.Context, e *configuration.UpdateEvent) error {
		events <- e
		return nil
	}

	// The first subscription uses the only connection of the pool
	_, err := store.Subscribe(t.Context(), req, handler)
	require.NoError(t, err)
	conn := receive(t, server.listening)
	id, err := store.Subscribe(t.Context(), req, handler)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, store.Unsubscribe(ctx, &configuration.UnsubscribeRequest{ID: id}))
	require.Error(t, store.Unsubscribe(ctx, &configuration.UnsubscribeRequest{ID: id}))

	conn.notify(t, "v1")
	assert.Equal(t, "v1", receive(t, events).Items["key1"].Value)
}
