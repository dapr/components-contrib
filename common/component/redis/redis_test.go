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

package redis

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDoReadPipeline(t *testing.T) {
	clients := []struct {
		name string
		new  func(*Settings) (RedisClient, error)
	}{{"v8", newV8Client}, {"v9", newV9Client}}

	for _, c := range clients {
		t.Run(c.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			require.NoError(t, server.Set("legacy", "value"))
			client, err := c.new(&Settings{Host: server.Addr()})
			require.NoError(t, err)

			commands := [][]any{{"HGETALL", "legacy"}, {"GET", "missing"}, {"GET", "legacy"}}
			results, err := client.DoReadPipeline(t.Context(), commands)
			require.NoError(t, err)
			require.Len(t, results, len(commands))
			require.ErrorContains(t, results[0].Err, "WRONGTYPE")
			assert.True(t, client.IsNilValueError(results[1].Err))
			assert.Equal(t, ReadResult{Value: "value"}, results[2])

			require.NoError(t, client.Close())
			_, err = client.DoReadPipeline(t.Context(), commands)
			require.ErrorContains(t, err, "client is closed")
		})
	}
}

const (
	host                  = "redisHost"
	password              = "redisPassword"
	username              = "redisUsername"
	sentinelUsername      = "sentinelUsername"
	sentinelPassword      = "sentinelPassword"
	db                    = "redisDB"
	redisType             = "redisType"
	redisMaxRetries       = "redisMaxRetries"
	redisMinRetryInterval = "redisMinRetryInterval"
	redisMaxRetryInterval = "redisMaxRetryInterval"
	dialTimeout           = "dialTimeout"
	readTimeout           = "readTimeout"
	writeTimeout          = "writeTimeout"
	poolSize              = "poolSize"
	minIdleConns          = "minIdleConns"
	poolTimeout           = "poolTimeout"
	idleTimeout           = "idleTimeout"
	idleCheckFrequency    = "idleCheckFrequency"
	maxConnAge            = "maxConnAge"
	enableTLS             = "enableTLS"
	clientCert            = "clientCert"
	clientKey             = "clientKey"
	failover              = "failover"
	sentinelMasterName    = "sentinelMasterName"
)

func getFakeProperties() map[string]string {
	return map[string]string{
		host:                  "fake.redis.com:6379",
		password:              "fakePassword",
		username:              "fakeUsername",
		sentinelUsername:      "fakeSentinelUsername",
		sentinelPassword:      "fakeSentinelPassword",
		redisType:             "node",
		enableTLS:             "true",
		clientCert:            "fakeCert",
		clientKey:             "fakeKey",
		dialTimeout:           "5s",
		readTimeout:           "5s",
		writeTimeout:          "50000",
		poolSize:              "20",
		maxConnAge:            "200s",
		db:                    "1",
		redisMaxRetries:       "1",
		redisMinRetryInterval: "8ms",
		redisMaxRetryInterval: "1s",
		minIdleConns:          "1",
		poolTimeout:           "1s",
		idleTimeout:           "1s",
		idleCheckFrequency:    "1s",
		failover:              "true",
		sentinelMasterName:    "master",
	}
}

func TestParseRedisMetadata(t *testing.T) {
	t.Run("ClientMetadata is correct", func(t *testing.T) {
		fakeProperties := getFakeProperties()

		// act
		m := &Settings{}
		err := m.Decode(fakeProperties)

		// assert
		require.NoError(t, err)
		assert.Equal(t, fakeProperties[host], m.Host)
		assert.Equal(t, fakeProperties[password], m.Password)
		assert.Equal(t, fakeProperties[username], m.Username)
		assert.Equal(t, fakeProperties[sentinelUsername], m.SentinelUsername)
		assert.Equal(t, fakeProperties[sentinelPassword], m.SentinelPassword)
		assert.Equal(t, fakeProperties[redisType], m.RedisType)
		assert.True(t, m.EnableTLS)
		assert.Equal(t, fakeProperties[clientCert], m.ClientCert)
		assert.Equal(t, fakeProperties[clientKey], m.ClientKey)
		assert.Equal(t, 5*time.Second, time.Duration(m.DialTimeout))
		assert.Equal(t, 5*time.Second, time.Duration(m.ReadTimeout))
		assert.Equal(t, 50000*time.Millisecond, time.Duration(m.WriteTimeout))
		assert.Equal(t, 20, m.PoolSize)
		assert.Equal(t, 200*time.Second, time.Duration(m.MaxConnAge))
		assert.Equal(t, 1, m.DB)
		assert.Equal(t, 1, m.RedisMaxRetries)
		assert.Equal(t, 8*time.Millisecond, time.Duration(m.RedisMinRetryInterval))
		assert.Equal(t, 1*time.Second, time.Duration(m.RedisMaxRetryInterval))
		assert.Equal(t, 1, m.MinIdleConns)
		assert.Equal(t, 1*time.Second, time.Duration(m.PoolTimeout))
		assert.Equal(t, 1*time.Second, time.Duration(m.IdleTimeout))
		assert.Equal(t, 1*time.Second, time.Duration(m.IdleCheckFrequency))
		assert.True(t, m.Failover)
		assert.Equal(t, "master", m.SentinelMasterName)
		assert.False(t, m.UseEntraID)
		assert.False(t, m.InsecureSkipTLSVerify, "InsecureSkipTLSVerify should default to false when not set")
	})

	t.Run("insecureSkipTLSVerify is set to true", func(t *testing.T) {
		fakeProperties := getFakeProperties()
		fakeProperties["insecureSkipTLSVerify"] = "true"

		m := &Settings{}
		err := m.Decode(fakeProperties)

		require.NoError(t, err)
		assert.True(t, m.InsecureSkipTLSVerify)
	})

	// TODO: Refactor shared redis code to throw error for missing properties
	// t.Run("host is not given", func(t *testing.T) {
	// 	fakeProperties := getFakeProperties()

	// 	fakeProperties[host] = ""

	// 	// act
	// 	m := &Settings{}
	// 	err := m.Decode(fakeProperties)

	// 	// assert
	// 	require.ErrorIs(t, err, errors.New("redis streams error: missing host address"))
	// 	assert.Empty(t, m.Host)
	// })

	t.Run("check values can be set as -1", func(t *testing.T) {
		fakeProperties := getFakeProperties()

		fakeProperties[readTimeout] = "-1"
		fakeProperties[idleTimeout] = "-1"
		fakeProperties[idleCheckFrequency] = "-1"
		fakeProperties[redisMaxRetryInterval] = "-1"
		fakeProperties[redisMinRetryInterval] = "-1"

		// act
		m := &Settings{}
		err := m.Decode(fakeProperties)
		// assert
		require.NoError(t, err)
		assert.EqualValues(t, -1, m.ReadTimeout)
		assert.EqualValues(t, -1, m.IdleTimeout)
		assert.EqualValues(t, -1, m.IdleCheckFrequency)
		assert.EqualValues(t, -1, m.RedisMaxRetryInterval)
		assert.EqualValues(t, -1, m.RedisMinRetryInterval)
	})
}
