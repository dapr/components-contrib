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
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/cenkalti/backoff/v4"
	"github.com/lestrrat-go/jwx/v3/jwt"
	"golang.org/x/mod/semver"
	"golang.org/x/oauth2"

	"github.com/dapr/components-contrib/common/authentication/azure"
	"github.com/dapr/components-contrib/configuration"
	"github.com/dapr/components-contrib/metadata"
	kitlogger "github.com/dapr/kit/logger"
	kitretry "github.com/dapr/kit/retry"
)

const (
	ClusterType = "cluster"
	NodeType    = "node"

	processingTimeoutKey      = "processingTimeout"
	redeliverIntervalKey      = "redeliverInterval"
	entryKeepAliveIntervalKey = "entryKeepAliveInterval"
	redisMinRetryIntervalKey  = "redisMinRetryInterval"
	maxRetryBackoffKey        = "maxRetryBackoff"
	redisMaxRetriesKey        = "redisMaxRetries"
	maxRetriesKey             = "maxRetries"
)

type RedisXMessage struct {
	ID     string
	Values map[string]interface{}
}

type RedisXStream struct {
	Stream   string
	Messages []RedisXMessage
}

type RedisXPendingExt struct {
	ID         string
	Consumer   string
	Idle       time.Duration
	RetryCount int64
}

type RedisPipeliner interface {
	Exec(ctx context.Context) error
	Do(ctx context.Context, args ...interface{})
}

type ReadResult struct {
	Value any
	Err   error
}

//nolint:interfacebloat
type RedisClient interface {
	IsNilValueError(error) bool
	Context() context.Context
	DoRead(ctx context.Context, args ...interface{}) (interface{}, error)
	// DoReadPipeline returns results in command order, with Redis reply errors on
	// the individual results and client or transport errors returned separately.
	DoReadPipeline(ctx context.Context, commands [][]any) ([]ReadResult, error)
	DoWrite(ctx context.Context, args ...interface{}) error
	Del(ctx context.Context, keys ...string) error
	Get(ctx context.Context, key string) (string, error)
	GetDel(ctx context.Context, key string) (string, error)
	Close() error
	PingResult(ctx context.Context) (string, error)
	ConfigurationSubscribe(ctx context.Context, args *ConfigurationSubscribeArgs)
	SetNX(ctx context.Context, key string, value interface{}, expiration time.Duration) (*bool, error)
	EvalInt(ctx context.Context, script string, keys []string, args ...interface{}) (*int, error, error)
	XAdd(ctx context.Context, stream string, maxLenApprox int64, streamTTL string, values map[string]interface{}) (string, error)
	XGroupCreateMkStream(ctx context.Context, stream string, group string, start string) error
	XAck(ctx context.Context, stream string, group string, messageID string) error
	XReadGroupResult(ctx context.Context, group string, consumer string, streams []string, count int64, block time.Duration) ([]RedisXStream, error)
	XPendingExtResult(ctx context.Context, stream string, group string, start string, end string, count int64) ([]RedisXPendingExt, error)
	XClaimResult(ctx context.Context, stream string, group string, consumer string, minIdleTime time.Duration, messageIDs []string) ([]RedisXMessage, error)
	XClaimJustIDResult(ctx context.Context, stream string, group string, consumer string, minIdleTime time.Duration, messageIDs []string) ([]string, error)
	TxPipeline() RedisPipeliner
	TTLResult(ctx context.Context, key string) (time.Duration, error)
}

func readPipelineResults[T interface{ Result() (any, error) }](commands []T, execErr error) ([]ReadResult, error) {
	if isPipelineFailure(execErr) {
		return nil, execErr
	}

	results := make([]ReadResult, len(commands))
	for i, cmd := range commands {
		value, err := cmd.Result()
		// Exec can return an earlier command's Redis error when a later command
		// fails on a different cluster node.
		if isPipelineFailure(err) {
			return nil, err
		}
		results[i] = ReadResult{Value: value, Err: err}
	}
	return results, nil
}

func isPipelineFailure(err error) bool {
	// Both go-redis versions use this interface for Redis reply errors, including redis.Nil.
	var replyErr interface {
		error
		RedisError()
	}
	return err != nil && !errors.As(err, &replyErr)
}

type ConfigurationSubscribeArgs struct {
	HandleSubscribedChange func(ctx context.Context, req *configuration.SubscribeRequest, handler configuration.UpdateHandler, channel string, id string)
	Req                    *configuration.SubscribeRequest
	Handler                configuration.UpdateHandler
	RedisChannel           string
	IsAllKeysChannel       bool
	ID                     string
}

func ParseClientFromProperties(properties map[string]string, componentType metadata.ComponentType, ctx context.Context, logger *kitlogger.Logger) (RedisClient, *Settings, error) {
	settings := Settings{}

	// upgrade legacy metadata properties and set defaults
	switch componentType {
	case metadata.ConfigurationStoreType:
		// Apply legacy defaults
		settings.RedisMaxRetries = 3
		settings.RedisMaxRetryInterval = Duration(2 * time.Second)
		settings.RedisMinRetryInterval = Duration(8 * time.Millisecond)
	case metadata.StateStoreType, metadata.LockStoreType:
		// Apply legacy defaults
		settings.RedisMaxRetries = 3
		settings.RedisMinRetryInterval = Duration(2 * time.Second)
		// Parse legacy keys
		if properties[redisMinRetryIntervalKey] == "" {
			if properties[maxRetryBackoffKey] != "" {
				// due to different duration formats, do not simply change the key name
				parsedVal, err := strconv.ParseInt(properties[maxRetryBackoffKey], 10, 0)
				if err != nil {
					return nil, nil, fmt.Errorf("redis store error: can't parse maxRetryBackoff field: %s", err)
				}
				settings.RedisMinRetryInterval = Duration(time.Duration(parsedVal))
			}
		}
		if properties[redisMaxRetriesKey] == "" {
			if properties[maxRetriesKey] != "" {
				properties[redisMaxRetriesKey] = properties[maxRetriesKey]
			}
		}

	case metadata.PubSubType:
		settings.ProcessingTimeout = 60 * time.Second
		settings.RedeliverInterval = 15 * time.Second
		settings.QueueDepth = 100
		settings.Concurrency = 10
	}

	err := settings.Decode(properties)
	if err != nil {
		return nil, nil, fmt.Errorf("redis client configuration error: %w", err)
	}

	switch componentType {
	case metadata.PubSubType:
		// 0 means the default, as documented on ReadTimeout. Applied here, after Decode, so an
		// explicit "0" gets it too. It also bounds the XREADGROUP block, which would otherwise be BLOCK 0.
		if settings.ReadTimeout == 0 {
			settings.ReadTimeout = Duration(3 * time.Second)
		}

		if val, ok := properties[processingTimeoutKey]; ok && val != "" {
			if processingTimeoutMs, parseErr := strconv.ParseUint(val, 10, 64); parseErr == nil {
				// because of legacy reasons, we need to interpret a number as milliseconds
				// the library would default to seconds otherwise
				settings.ProcessingTimeout = time.Duration(processingTimeoutMs) * time.Millisecond //nolint:gosec
			}
			// if there was an error we would try to interpret it as a duration string, which was already done in Decode()
		}

		if val, ok := properties[redeliverIntervalKey]; ok && val != "" {
			if redeliverIntervalMs, parseErr := strconv.ParseUint(val, 10, 64); parseErr == nil {
				// because of legacy reasons, we need to interpret a number as milliseconds
				// the library would default to seconds otherwise
				settings.RedeliverInterval = time.Duration(redeliverIntervalMs) * time.Millisecond //nolint:gosec
			}
			// if there was an error we would try to interpret it as a duration string, which was already done in Decode()
		}

		// Unless the operator set it explicitly, keep the held entries alive at half the
		// reclaim threshold, which is frequent enough to stay well clear of it.
		if _, ok := properties[entryKeepAliveIntervalKey]; !ok {
			settings.EntryKeepAliveInterval = settings.ProcessingTimeout / 2
		}

		// Decode accepts negative durations, and a negative redeliverInterval reaches
		// time.NewTicker, which panics. The gates downstream only test for zero, so reject
		// negatives here rather than let them through.
		for _, d := range []struct {
			key   string
			value time.Duration
		}{
			{processingTimeoutKey, settings.ProcessingTimeout},
			{redeliverIntervalKey, settings.RedeliverInterval},
			{entryKeepAliveIntervalKey, settings.EntryKeepAliveInterval},
		} {
			if d.value < 0 {
				return nil, nil, fmt.Errorf(
					"redis client configuration error: %s cannot be negative, got %s", d.key, d.value)
			}
		}

		// A keep-alive that is not comfortably shorter than the reclaim threshold cannot do
		// its job: the entry becomes reclaimable before the first renewal, and an interval
		// equal to the threshold races the reclaim ticker. Either reproduces the duplicate
		// delivery this setting exists to prevent, so reject it rather than appear to work.
		if settings.RedeliverInterval > 0 && settings.ProcessingTimeout > 0 &&
			settings.EntryKeepAliveInterval >= settings.ProcessingTimeout {
			return nil, nil, fmt.Errorf(
				"redis client configuration error: %s (%s) must be shorter than %s (%s), otherwise held messages are reclaimed before the first keep-alive",
				entryKeepAliveIntervalKey, settings.EntryKeepAliveInterval,
				processingTimeoutKey, settings.ProcessingTimeout)
		}
	}
	var oidcTokenSource *OAuthTokenSourcePrivateKeyJWT
	var oidcTokenExpiry time.Time
	if settings.UseOIDC {
		oidcTokenSource, oidcTokenExpiry, err = settings.GetOIDCTokenSource(ctx, logger)
		if err != nil {
			return nil, nil, err
		}
	}

	var entraIDTokenExpiry time.Time
	if settings.UseEntraID {
		entraIDTokenExpiry, err = settings.InitEntraID(ctx, &properties)
		if err != nil {
			return nil, nil, err
		}
	}

	var c RedisClient
	newClientFunc := newV8Client
	if settings.Failover {
		newClientFunc = newV8FailoverClient
	}

	// go-redis v8 copies OnConnect onto Sentinel connections, which would send the
	// token to Sentinel, so token auth with failover always uses the v9 client.
	useNewClient := settings.Failover && settings.fetchToken != nil
	if !useNewClient {
		c, err = newClientFunc(&settings)
		if err != nil {
			return nil, nil, fmt.Errorf("redis client configuration error: %w", err)
		}

		var version string
		version, err = GetServerVersion(c)
		closeErr := c.Close() // close the client to avoid leaking connections
		if closeErr != nil {
			return nil, nil, closeErr
		}

		if err != nil {
			// we couldn't query the server version, so we will assume the v8 client is not supported
			useNewClient = true
		} else if semver.Compare("v"+version, "v7.0.0") > -1 {
			// if the server version is >= 7, we will use the v9 client
			useNewClient = true
		}
	}

	if useNewClient {
		newClientFunc = newV9Client
		if settings.Failover {
			newClientFunc = newV9FailoverClient
		}
	}
	c, err = newClientFunc(&settings)
	if err != nil {
		return nil, nil, fmt.Errorf("redis client configuration error: %w", err)
	}

	// start the token refresh goroutine

	if settings.UseEntraID {
		go runTokenRefreshLoop(c, settings.Username, entraIDTokenExpiry, logger, "entraID", settings.fetchToken) //nolint:gosec // G118: the token refresh loop runs for the life of the client, not of the init context.
	}
	if settings.UseOIDC {
		StartOIDCTokenRefreshBackgroundRoutine(c, settings.Username, oidcTokenExpiry, oidcTokenSource, logger)
	}
	return c, &settings, nil
}

func entraTokenFetch(cred azcore.TokenCredential) func(ctx context.Context) (string, time.Time, error) {
	return func(ctx context.Context) (string, time.Time, error) {
		token, err := cred.GetToken(ctx, policy.TokenRequestOptions{
			Scopes: []string{"https://redis.azure.com/.default"},
		})
		return token.Token, token.ExpiresOn, err
	}
}

// InitEntraID validates the Entra ID settings, uses the initial token's object ID
// as the ACL username, and sets fetchToken so that each new connection
// authenticates with a fresh token. It returns the initial token's expiry so a
// refresh routine can be scheduled.
func (s *Settings) InitEntraID(ctx context.Context, properties *map[string]string) (time.Time, error) {
	if len(s.Password) > 0 || len(s.Username) > 0 {
		return time.Time{}, errors.New(
			"redis client configuration error: username or password must not be specified when using Entra ID authentication",
		)
	}
	envSettings, err := azure.NewEnvironmentSettings(*properties)
	if err != nil {
		return time.Time{}, fmt.Errorf("redis client configuration error: %w", err)
	}
	cred, err := envSettings.GetTokenCredential()
	if err != nil {
		return time.Time{}, fmt.Errorf("redis client configuration error: %w", err)
	}

	s.fetchToken = entraTokenFetch(cred)
	token, expiry, err := s.fetchToken(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("redis client configuration error: %w", err)
	}

	// This token has already been validated by EntraID. We use insecure parsing to get the object ID.
	parsedToken, err := jwt.ParseString(token, jwt.WithVerify(false), jwt.WithValidate(false))
	if err != nil {
		return time.Time{}, fmt.Errorf("redis client configuration error: %w", err)
	}
	var oid string
	_ = parsedToken.Get("oid", &oid)
	if oid == "" {
		return time.Time{}, errors.New("redis client configuration error: could not parse object ID from Auth token")
	}
	s.Username = oid
	return expiry, nil
}

// GetOIDCTokenSource validates the OIDC private_key_jwt settings, builds the token
// source, fetches the initial access token and sets fetchToken so that each new
// connection authenticates with the current token. It returns the token source and
// the expiry of the initial token so a refresh routine can be scheduled.
func (s *Settings) GetOIDCTokenSource(ctx context.Context, logger *kitlogger.Logger) (*OAuthTokenSourcePrivateKeyJWT, time.Time, error) {
	if s.UseEntraID {
		return nil, time.Time{}, errors.New("redis client configuration error: useEntraID and useOIDC must not be enabled at the same time")
	}
	if len(s.Password) > 0 {
		return nil, time.Time{}, errors.New("redis client configuration error: password must not be specified when using OIDC authentication")
	}
	if s.OidcTokenEndpoint == "" {
		return nil, time.Time{}, errors.New("redis client configuration error: missing oidcTokenEndpoint for OIDC authentication")
	}
	if s.OidcClientID == "" {
		return nil, time.Time{}, errors.New("redis client configuration error: missing oidcClientID for OIDC authentication")
	}
	if s.OidcClientAssertionCert == "" {
		return nil, time.Time{}, errors.New("redis client configuration error: missing oidcClientAssertionCert for OIDC authentication")
	}
	if s.OidcClientAssertionKey == "" {
		return nil, time.Time{}, errors.New("redis client configuration error: missing oidcClientAssertionKey for OIDC authentication")
	}

	// Leave Username empty unless the operator set one explicitly. An empty
	// username makes the client send the 1-argument AUTH <token> form, which the
	// widest range of RESP-compatible auth layers accept; a configured username
	// switches to the 2-argument AUTH <username> <token> (ACL) form.

	// Parse the comma-delimited scopes, trimming whitespace and dropping empty entries.
	s.internalOidcScopes = nil
	for _, scope := range strings.Split(s.OidcScopes, ",") {
		if scope = strings.TrimSpace(scope); scope != "" {
			s.internalOidcScopes = append(s.internalOidcScopes, scope)
		}
	}
	if len(s.internalOidcScopes) == 0 {
		(*logger).Warn("redis client: no OIDC scopes specified, using default 'openid' scope only. This is a security risk for token reuse.")
		s.internalOidcScopes = []string{"openid"}
	}

	tokenSource := &OAuthTokenSourcePrivateKeyJWT{
		TokenEndpoint:       oauth2.Endpoint{TokenURL: s.OidcTokenEndpoint},
		ClientID:            s.OidcClientID,
		Scopes:              s.internalOidcScopes,
		ClientAssertionCert: s.OidcClientAssertionCert,
		ClientAssertionKey:  s.OidcClientAssertionKey,
		Resource:            s.OidcResource,
		Audience:            s.OidcAudience,
		Kid:                 s.OidcKid,
	}
	if s.OidcCACert != "" {
		if err := tokenSource.addCa(s.OidcCACert); err != nil {
			return nil, time.Time{}, fmt.Errorf("redis client configuration error: %w", err)
		}
	}

	// Token serves the cached token until it expires, and the refresh routine
	// replaces that cache via ForceToken, so new connections pick up its result.
	s.fetchToken = func(ctx context.Context) (string, time.Time, error) {
		token, err := tokenSource.Token(ctx)
		if err != nil {
			return "", time.Time{}, err
		}
		return token.AccessToken, token.Expiry, nil
	}
	_, expiry, err := s.fetchToken(ctx)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("redis client configuration error: %w", err)
	}

	return tokenSource, expiry, nil
}

// StartOIDCTokenRefreshBackgroundRoutine refreshes the OIDC access token before it
// expires and re-authenticates the live Redis connection pool with it.
func StartOIDCTokenRefreshBackgroundRoutine(client RedisClient, username string, nextExpiration time.Time, tokenSource *OAuthTokenSourcePrivateKeyJWT, logger *kitlogger.Logger) {
	go runTokenRefreshLoop(client, username, nextExpiration, logger, "OIDC", func(ctx context.Context) (string, time.Time, error) {
		token, err := tokenSource.ForceToken(ctx)
		if err != nil {
			return "", time.Time{}, err
		}
		return token.AccessToken, token.Expiry, nil
	})
}

const (
	// maxRefreshGracePeriod is the longest a refresh is brought forward ahead of
	// token expiry. Long-lived tokens refresh exactly this far in advance.
	maxRefreshGracePeriod = 5 * time.Minute
	// minTokenRefreshInterval floors the wait between refreshes so a token that
	// is already expired, or so short-lived that even a halved grace period
	// leaves no room, cannot drive the loop into a tight refresh+AUTH spin
	// against the IdP and Redis.
	minTokenRefreshInterval = 5 * time.Second
)

// nextTokenRefreshInterval returns how long to wait before refreshing a token
// with the given remaining lifetime.
//
// The grace period scales with the lifetime rather than being fixed: a token is
// refreshed maxRefreshGracePeriod early, but never earlier than its own
// midpoint. A fixed grace period would collapse to the floor for every IdP
// issuing tokens at or under that period -- a 5 minute token would refresh
// every minTokenRefreshInterval forever, hammering the token endpoint.
func nextTokenRefreshInterval(lifetime time.Duration) time.Duration {
	grace := maxRefreshGracePeriod
	if half := lifetime / 2; half < grace {
		grace = half
	}
	if d := lifetime - grace; d > minTokenRefreshInterval {
		return d
	}
	return minTokenRefreshInterval
}

// runTokenRefreshLoop periodically refreshes an authentication token before it
// expires and re-authenticates the existing Redis connection pool via the AUTH
// command. fetch must return a fresh token and its expiry. On definitive failure
// (after retries) the client is closed and the process is terminated.
func runTokenRefreshLoop(client RedisClient, username string, nextExpiration time.Time, logger *kitlogger.Logger, label string, fetch func(ctx context.Context) (string, time.Time, error)) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backoffConfig := kitretry.DefaultConfig()
	backoffConfig.MaxRetries = 3
	backoffConfig.Policy = kitretry.PolicyExponential

	var backoffManager backoff.BackOff
	tokenRefreshDuration := nextTokenRefreshInterval(time.Until(nextExpiration))

	(*logger).Debugf("redis client: starting %s token refresh loop", label)

	for {
		(*logger).Debugf("redis client: next %s token refresh: %v", label, tokenRefreshDuration)
		select {
		case <-ctx.Done():
			(*logger).Infof("redis client: %s token refresh stopped due to context cancellation", label)
			return
		case <-time.After(tokenRefreshDuration):
			(*logger).Debugf("redis client: refreshing %s token", label)
			// Get a new access token
			var newToken string
			var newExpiry time.Time
			backoffManager = backoffConfig.NewBackOffWithContext(ctx)
			tokenErr := kitretry.NotifyRecover(
				func() error {
					var innerTokenErr error
					newToken, newExpiry, innerTokenErr = fetch(ctx)
					return innerTokenErr
				},
				backoffManager,
				func(err error, _ time.Duration) {
					(*logger).Debugf("redis client: %s token acquisition failed with error: %v. Retrying...", label, err)
				},
				func() {
					(*logger).Debugf("redis client: %s token acquisition succeeded after error", label)
				},
			)
			if tokenErr != nil {
				_ = client.Close()
				(*logger).Fatalf("redis client: %s token acquisition failed: %v", label, tokenErr)
				return
			}

			// Re-authenticate the connection with the new token via the Redis AUTH
			// command. With no username we send the 1-argument AUTH <token> form;
			// with one we send AUTH <username> <token>.
			backoffManager = backoffConfig.NewBackOffWithContext(ctx)
			authErr := kitretry.NotifyRecover(
				func() error {
					if username == "" {
						return client.DoWrite(ctx, "AUTH", newToken)
					}
					return client.DoWrite(ctx, "AUTH", username, newToken)
				},
				backoffManager,
				func(err error, _ time.Duration) {
					(*logger).Debugf("redis client: %s auth failed with error: %v. Retrying...", label, err)
				},
				func() {
					(*logger).Debugf("redis client: %s auth succeeded after error", label)
				},
			)
			if authErr != nil {
				_ = client.Close()
				(*logger).Fatalf("redis client: %s auth failed: %v", label, authErr)
				return
			}

			(*logger).Debugf("redis client: %s auth token successfully refreshed with the server", label)

			// Schedule the next refresh based on the new token's expiry
			tokenRefreshDuration = nextTokenRefreshInterval(time.Until(newExpiry))
		}
	}
}

func ClientHasJSONSupport(c RedisClient) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := c.DoWrite(ctx, "JSON.GET")
	if err == nil {
		return true
	}

	if strings.HasPrefix(err.Error(), "ERR unknown command") {
		return false
	}
	return true
}

func GetServerVersion(c RedisClient) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := c.DoRead(ctx, "INFO", "server")
	if err != nil {
		return "", err
	}
	// get row in string res beginning with "redis_version"
	rows := strings.Split(res.(string), "\n")
	for _, row := range rows {
		if strings.HasPrefix(row, "redis_version:") {
			return strings.TrimSpace(strings.Split(row, ":")[1]), nil
		}
	}
	return "", errors.New("could not find redis_version in redis info response")
}

// GetConnectedSlaves returns the number of slaves connected to the Redis master.
func GetConnectedSlaves(ctx context.Context, c RedisClient) (int, error) {
	const connectedSlavesReplicas = "connected_slaves:"

	res, err := c.DoRead(ctx, "INFO", "replication")
	if err != nil {
		return 0, err
	}

	// Response example: https://redis.io/commands/info#return-value
	// # Replication\r\nrole:master\r\nconnected_slaves:1\r\n
	s, _ := strconv.Unquote(fmt.Sprintf("%q", res))
	if len(s) == 0 {
		return 0, nil
	}

	infos := strings.Split(s, "\r\n")
	for _, info := range infos {
		if strings.HasPrefix(info, connectedSlavesReplicas) {
			parsedReplicas, _ := strconv.ParseInt(info[len(connectedSlavesReplicas):], 10, 32)
			return int(parsedReplicas), nil
		}
	}

	return 0, nil
}

type RedisError string

func (e RedisError) Error() string { return string(e) }

func (RedisError) RedisError() {}
