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
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"
	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	pgauth "github.com/dapr/components-contrib/common/authentication/postgresql"
	awsAuth "github.com/dapr/components-contrib/common/aws/auth"
	"github.com/dapr/components-contrib/configuration"
	contribMetadata "github.com/dapr/components-contrib/metadata"
	"github.com/dapr/kit/logger"
)

type ConfigurationStore struct {
	metadata            metadata
	client              *pgxpool.Pool
	logger              logger.Logger
	configLock          sync.RWMutex
	ActiveSubscriptions map[string]*subscription

	cancelMap sync.Map
	wg        sync.WaitGroup
	closed    atomic.Bool
	lock      sync.RWMutex

	enableAzureAD   bool
	enableAWSIAM    bool
	awsAuthProvider awsAuth.CredentialProvider
}

type subscription struct {
	channel string
	keys    []string
}

// querier is implemented by both the connection pool and a single connection.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

type pgResponse struct {
	key  string
	item *configuration.Item
}

const (
	payloadDataKey      = "data"
	QueryTableExists    = "SELECT EXISTS (SELECT FROM pg_tables where tablename = $1)"
	maxIdentifierLength = 64 // https://www.postgresql.org/docs/current/limits.html

	maxResubscribeInterval = 30 * time.Second
	maxCurrentItemsReads   = 5
)

var (
	allowedChars          = regexp.MustCompile(`^[a-zA-Z0-9./_]*$`)
	allowedTableNameChars = regexp.MustCompile(`^[a-z0-9./_]*$`)
)

type Options struct {
	// Disables support for authenticating with Azure AD
	NoAzureAD bool

	// Disables support for authenticating with AWS IAM
	NoAWSIAM bool
}

func NewPostgresConfigurationStore(logger logger.Logger) configuration.Store {
	return NewPostgresConfigurationStoreWithOptions(logger, Options{})
}

// NewPostgresConfigurationStoreWithOptions creates a new instance of PostgreSQL store with options.
func NewPostgresConfigurationStoreWithOptions(logger logger.Logger, opts Options) configuration.Store {
	return &ConfigurationStore{
		logger:        logger,
		enableAzureAD: !opts.NoAzureAD,
		enableAWSIAM:  !opts.NoAWSIAM,
	}
}

func (p *ConfigurationStore) Init(ctx context.Context, metadata configuration.Metadata) error {
	opts := pgauth.InitWithMetadataOpts{
		AzureADEnabled: p.enableAzureAD,
		AWSIAMEnabled:  p.enableAWSIAM,
	}
	err := p.metadata.InitWithMetadata(metadata.Properties)
	if err != nil {
		p.logger.Error(err)
		return err
	}

	p.ActiveSubscriptions = make(map[string]*subscription)
	config, err := p.metadata.GetPgxPoolConfig()
	if err != nil {
		return fmt.Errorf("PostgreSQL configuration store connection error: %s", err)
	}

	if opts.AWSIAMEnabled && p.metadata.UseAWSIAM {
		opts, validateErr := p.metadata.BuildAwsIamOptions(p.logger, metadata.Properties)
		if validateErr != nil {
			return fmt.Errorf("failed to validate AWS IAM authentication fields: %w", validateErr)
		}

		configOpts := awsAuth.Options{
			Logger:                p.logger,
			Properties:            metadata.Properties,
			Region:                opts.Region,
			AccessKey:             opts.AccessKey,
			SecretKey:             opts.SecretKey,
			SessionToken:          opts.SessionToken,
			AssumeRoleArn:         opts.AssumeRoleArn,
			AssumeRoleSessionName: opts.AssumeRoleSessionName,
			Endpoint:              opts.Endpoint,
		}

		provider, providerErr := awsAuth.NewCredentialProvider(ctx, configOpts, nil)
		if providerErr != nil {
			return providerErr
		}

		p.awsAuthProvider = provider
		region := configOpts.Region
		config.MaxConnLifetime = time.Minute * 10
		config.BeforeConnect = func(ctx context.Context, pgConfig *pgx.ConnConfig) error {
			pwd, tokenErr := auth.BuildAuthToken(ctx, fmt.Sprintf("%s:%d", pgConfig.Host, pgConfig.Port), region, pgConfig.User, p.awsAuthProvider)
			if tokenErr != nil {
				return fmt.Errorf("failed to get database token: %w", tokenErr)
			}

			pgConfig.Password = pwd
			return nil
		}
	}

	connCtx, connCancel := context.WithTimeout(ctx, p.metadata.Timeout)
	defer connCancel()
	p.client, err = pgxpool.NewWithConfig(connCtx, config)
	if err != nil {
		return fmt.Errorf("PostgreSQL configuration store connection error: %w", err)
	}

	pingCtx, pingCancel := context.WithTimeout(ctx, p.metadata.Timeout)
	defer pingCancel()
	err = p.client.Ping(pingCtx)
	if err != nil {
		return fmt.Errorf("PostgreSQL configuration store ping error: %w", err)
	}

	// check if table exists
	exists := false
	err = p.client.QueryRow(ctx, QueryTableExists, p.metadata.ConfigTable).Scan(&exists)
	if err != nil {
		return fmt.Errorf("error in checking if configtable '%s' exists: '%w'", p.metadata.ConfigTable, err)
	}
	if !exists {
		return fmt.Errorf("postgreSQL configuration table '%s' does not exist", p.metadata.ConfigTable)
	}
	return nil
}

// If version is a valid number, return the number
// If version is not a valid number, return -1
func getNumericVersion(version string) int {
	num, err := strconv.Atoi(version)
	if err != nil {
		num = -1
	}
	return num
}

// Returns a map of unique items per key
func getUniqueItemPerKey(res []pgResponse) map[string]*configuration.Item {
	items := make(map[string]*configuration.Item)
	latestNumericVersion := make(map[string]int)
	for _, r := range res {
		if items[r.key] == nil {
			items[r.key] = r.item
			latestNumericVersion[r.key] = getNumericVersion(r.item.Version)
		} else {
			newNumericVersion := getNumericVersion(r.item.Version)
			if newNumericVersion > latestNumericVersion[r.key] {
				items[r.key] = r.item
				latestNumericVersion[r.key] = newNumericVersion
			}
		}
	}
	return items
}

func (p *ConfigurationStore) Get(ctx context.Context, req *configuration.GetRequest) (*configuration.GetResponse, error) {
	if err := validateInput(req.Keys); err != nil {
		p.logger.Error(err)
		return nil, err
	}
	return p.getItems(ctx, p.client, req)
}

func (p *ConfigurationStore) getItems(ctx context.Context, db querier, req *configuration.GetRequest) (*configuration.GetResponse, error) {
	query, params, err := buildQuery(req, p.metadata.ConfigTable)
	if err != nil {
		p.logger.Error(err)
		return nil, fmt.Errorf("error in configuration store query: '%w' ", err)
	}
	rows, err := db.Query(ctx, query, params...)
	if err != nil {
		// If no rows exist, return an empty response, otherwise return the error.
		if errors.Is(err, pgx.ErrNoRows) {
			return &configuration.GetResponse{}, nil
		}
		return nil, fmt.Errorf("error in querying configuration store: '%w'", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (pgResponse, error) {
		res := pgResponse{
			item: new(configuration.Item),
		}
		if innerErr := row.Scan(&res.key, &res.item.Value, &res.item.Version, &res.item.Metadata); innerErr != nil {
			return pgResponse{}, fmt.Errorf("error in reading data from configuration store: '%w'", innerErr)
		}
		return res, nil
	})
	if err != nil {
		return nil, fmt.Errorf("unable to parse response from configuration store - %w", err)
	}
	result := getUniqueItemPerKey(items)
	return &configuration.GetResponse{
		Items: result,
	}, nil
}

func (p *ConfigurationStore) Subscribe(ctx context.Context, req *configuration.SubscribeRequest, handler configuration.UpdateHandler) (string, error) {
	p.lock.RLock()
	defer p.lock.RUnlock()

	if p.closed.Load() {
		return "", errors.New("configuration store is closed")
	}

	// Component metadata is authoritative. Fall back to request metadata
	// "pgNotifyChannel" for backwards compatibility only.
	notifyChannel := p.metadata.NotifyChannel
	if notifyChannel == "" {
		for k, v := range req.Metadata {
			if strings.EqualFold(k, "pgNotifyChannel") {
				notifyChannel = v
				break
			}
		}
	}
	if notifyChannel == "" {
		return "", fmt.Errorf("unable to subscribe to %q. notifyChannel must be set in component metadata or request metadata", p.metadata.ConfigTable)
	}
	if len(notifyChannel) > maxIdentifierLength {
		return "", fmt.Errorf("notifyChannel name is too long - %q. max allowed length is %d", notifyChannel, maxIdentifierLength)
	}
	if !allowedTableNameChars.MatchString(notifyChannel) {
		return "", fmt.Errorf("invalid notifyChannel name %q. non-alphanumerics or upper cased names are not supported", notifyChannel)
	}
	return p.subscribeToChannel(ctx, notifyChannel, req, handler)
}

func (p *ConfigurationStore) Unsubscribe(_ context.Context, req *configuration.UnsubscribeRequest) error {
	p.lock.Lock()
	defer p.lock.Unlock()

	if p.closed.Load() {
		return errors.New("configuration store is closed")
	}

	p.configLock.Lock()
	defer p.configLock.Unlock()

	if p.ActiveSubscriptions[req.ID] == nil {
		return fmt.Errorf("unable to find subscription with ID : %v", req.ID)
	}
	delete(p.ActiveSubscriptions, req.ID)

	// This also closes the connection of the subscription, so there is no need to unlisten
	if cancelContext, ok := p.cancelMap.Load(req.ID); ok {
		cancelContext.(context.CancelFunc)()
	}
	return nil
}

func newResubscribeBackOff() backoff.BackOff {
	return backoff.NewExponentialBackOff(
		backoff.WithMaxInterval(maxResubscribeInterval),
		backoff.WithMaxElapsedTime(0),
	)
}

// doSubscribe listens for notifications until ctx is canceled. If the connection
// is lost it subscribes again, as the caller is not told about errors.
func (p *ConfigurationStore) doSubscribe(ctx context.Context, keys []string, handler configuration.UpdateHandler, command string, channel string, subscription string) {
	bo := newResubscribeBackOff()

	// PostgreSQL does not keep notifications for a client that is not connected,
	// so changes can only be missed before a retry.
	missedChanges := false
	for {
		err := p.listen(ctx, keys, handler, command, channel, subscription, bo, missedChanges)
		if ctx.Err() != nil {
			return
		}

		delay := bo.NextBackOff()
		p.logger.Errorf("subscription to channel %s failed, retrying in %s: %v", channel, delay, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		missedChanges = true
	}
}

// listen subscribes to the channel and handles its notifications. It only returns on errors.
// If changes were missed, it also sends the current items. When that fails, it tries again
// later and keeps handling notifications in the meantime.
func (p *ConfigurationStore) listen(ctx context.Context, keys []string, handler configuration.UpdateHandler, command string, channel string, subscription string, bo backoff.BackOff, missedChanges bool) error {
	conn, err := p.client.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("error acquiring connection: %w", err)
	}
	defer func() {
		// Close the connection, otherwise the next user of it still listens to the channel
		_ = conn.Conn().Close(ctx)
		conn.Release()
	}()
	setupCtx, cancelSetup := context.WithTimeout(ctx, p.metadata.Timeout)
	defer cancelSetup()
	if _, err = conn.Exec(setupCtx, command); err != nil {
		return fmt.Errorf("error listening to channel: %w", err)
	}

	if missedChanges {
		// The deadline of a context would close the connection
		_, err = conn.Exec(setupCtx, "SET statement_timeout TO "+strconv.FormatInt(p.metadata.Timeout.Milliseconds(), 10))
		if err != nil {
			return fmt.Errorf("error setting statement timeout: %w", err)
		}
	}
	readBackOff := newResubscribeBackOff()
	for missedChanges {
		err = p.sendCurrentItems(ctx, conn, keys, handler, channel, subscription)
		if err == nil {
			bo.Reset()
			p.logger.Infof("subscribed to channel %s again", channel)
			break
		}
		if conn.Conn().IsClosed() {
			return err
		}

		delay := readBackOff.NextBackOff()
		p.logger.Errorf("changes on channel %s may have been missed, sending the current configuration again in %s: %v", channel, delay, err)
		waitCtx, cancel := context.WithTimeout(ctx, delay)
		err = p.handleNotifications(waitCtx, ctx, conn, handler, channel, subscription)
		cancel()
		if ctx.Err() != nil || conn.Conn().IsClosed() {
			return err
		}
	}
	return p.handleNotifications(ctx, ctx, conn, handler, channel, subscription)
}

// handleNotifications handles notifications until waitCtx is done or the connection fails.
func (p *ConfigurationStore) handleNotifications(waitCtx context.Context, ctx context.Context, conn *pgxpool.Conn, handler configuration.UpdateHandler, channel string, subscription string) error {
	for {
		notification, err := conn.Conn().WaitForNotification(waitCtx)
		if err != nil {
			return fmt.Errorf("error waiting for notification: %w", err)
		}
		p.handleSubscribedChange(ctx, handler, notification, channel, subscription)
	}
}

// handleQueuedNotifications handles the notifications that were already received.
// It returns false if there were none.
func (p *ConfigurationStore) handleQueuedNotifications(ctx context.Context, conn *pgxpool.Conn, handler configuration.UpdateHandler, channel string, subscription string) bool {
	doneCtx, cancel := context.WithCancel(ctx)
	cancel()
	handled := false
	for {
		// Queued notifications are returned even if the context is done
		notification, err := conn.Conn().WaitForNotification(doneCtx)
		if err != nil {
			return handled
		}
		p.handleSubscribedChange(ctx, handler, notification, channel, subscription)
		handled = true
	}
}

// sendCurrentItems sends the current value of the subscribed keys to the handler.
// It uses the connection of the subscription, because the pool may have no other one left.
func (p *ConfigurationStore) sendCurrentItems(ctx context.Context, conn *pgxpool.Conn, keys []string, handler configuration.UpdateHandler, channel string, subscription string) error {
	var res *configuration.GetResponse
	for range maxCurrentItemsReads {
		// PostgreSQL stops the query after the timeout, unless the connection doesn't respond
		queryCtx, cancel := context.WithTimeout(ctx, 2*p.metadata.Timeout)
		var err error
		res, err = p.getItems(queryCtx, conn, &configuration.GetRequest{Keys: keys})
		cancel()
		if err != nil {
			return err
		}
		// Notifications received by now can be older than the items. Handle them
		// first, and read again as they can also be newer.
		if !p.handleQueuedNotifications(ctx, conn, handler, channel, subscription) {
			break
		}
	}
	if len(res.Items) == 0 {
		return nil
	}
	err := handler(ctx, &configuration.UpdateEvent{Items: res.Items, ID: subscription})
	if err != nil {
		return fmt.Errorf("failed to call notify event handler: %w", err)
	}
	return nil
}

func (p *ConfigurationStore) handleSubscribedChange(ctx context.Context, handler configuration.UpdateHandler, msg *pgconn.Notification, channel string, subscriptionID string) {
	payload := make(map[string]interface{})
	err := json.Unmarshal([]byte(msg.Payload), &payload)
	if err != nil {
		p.logger.Errorf("error in unmarshal: %v", err)
		return
	}
	var key, value, version string
	m := make(map[string]string)
	// trigger should encapsulate the row in "data" field in the notification
	row := reflect.ValueOf(payload[payloadDataKey])
	if row.Kind() == reflect.Map {
		for _, k := range row.MapKeys() {
			v := row.MapIndex(k)
			strKey := k.Interface().(string)
			switch strings.ToLower(strKey) {
			case "key":
				key = v.Interface().(string)
				if yes := p.isSubscribed(subscriptionID, channel, key); !yes {
					p.logger.Debugf("ignoring notification for %v", key)
					return
				}
			case "value":
				value = v.Interface().(string)
			case "version":
				version = v.Interface().(string)
			case "metadata":
				if v.Interface() == nil {
					continue
				}
				a := v.Interface().(map[string]interface{})
				for k, v := range a {
					m[k] = v.(string)
				}
			}
		}
		e := &configuration.UpdateEvent{
			Items: map[string]*configuration.Item{
				key: {
					Value:    value,
					Version:  version,
					Metadata: m,
				},
			},
			ID: subscriptionID,
		}
		err = handler(ctx, e)
		if err != nil {
			p.logger.Errorf("failed to call notify event handler : %v", err)
		}
	} else {
		p.logger.Infof("unknown format of data received in notify event - '%s'", msg.Payload)
	}
}

func buildQuery(req *configuration.GetRequest, configTable string) (string, []interface{}, error) {
	var query string
	var params []interface{}
	if len(req.Keys) == 0 {
		query = "SELECT * FROM " + configTable
	} else {
		var queryBuilder strings.Builder
		queryBuilder.WriteString("SELECT * FROM " + configTable + " WHERE KEY IN (")
		paramWildcard := make([]string, 0, len(req.Keys))
		paramPosition := 1
		for _, v := range req.Keys {
			paramWildcard = append(paramWildcard, "$"+strconv.Itoa(paramPosition))
			params = append(params, v)
			paramPosition++
		}
		queryBuilder.WriteString(strings.Join(paramWildcard, " , "))
		queryBuilder.WriteString(")")
		query = queryBuilder.String()

		if len(req.Metadata) > 0 {
			var s strings.Builder
			i, j := len(req.Metadata), 0
			s.WriteString(" AND ")
			for k, v := range req.Metadata {
				temp := "$" + strconv.Itoa(paramPosition) + " = " + "$" + strconv.Itoa(paramPosition+1)
				s.WriteString(temp)
				params = append(params, k, v)
				paramPosition += 2
				if j++; j < i {
					s.WriteString(" AND ")
				}
			}
			query += s.String()
		}
	}
	return query, params, nil
}

func (p *ConfigurationStore) isSubscribed(subscriptionID string, channel string, key string) bool {
	p.configLock.RLock()
	defer p.configLock.RUnlock()
	val := p.ActiveSubscriptions[subscriptionID]
	if val != nil && val.channel == channel && (slices.Contains(val.keys, key) || len(val.keys) == 0) {
		return true
	}
	return false
}

func validateInput(keys []string) error {
	for _, key := range keys {
		if !allowedChars.MatchString(key) {
			return fmt.Errorf("invalid key : '%v'", key)
		}
	}
	return nil
}

func (p *ConfigurationStore) subscribeToChannel(ctx context.Context, notifyChannel string, req *configuration.SubscribeRequest, handler configuration.UpdateHandler) (string, error) {
	p.configLock.Lock()
	defer p.configLock.Unlock()

	var subscribeID string
	pgNotifyCmd := "listen " + notifyChannel
	subscribeUID, err := uuid.NewRandom()
	if err != nil {
		return "", fmt.Errorf("unable to generate subscription id - %w", err)
	}
	subscribeID = subscribeUID.String()

	childContext, cancel := context.WithCancel(ctx)
	p.cancelMap.Store(subscribeID, cancel)

	keys := slices.Clone(req.Keys)
	p.ActiveSubscriptions[subscribeID] = &subscription{
		channel: notifyChannel,
		keys:    keys,
	}

	p.wg.Add(1)
	go func() {
		p.doSubscribe(childContext, keys, handler, pgNotifyCmd, notifyChannel, subscribeID)
		p.configLock.Lock()
		delete(p.ActiveSubscriptions, subscribeID)
		p.configLock.Unlock()
		p.cancelMap.Delete(subscribeID)
		p.wg.Done()
	}()
	return subscribeID, nil
}

// GetComponentMetadata returns the metadata of the component.
func (p *ConfigurationStore) GetComponentMetadata() (metadataInfo contribMetadata.MetadataMap) {
	metadataStruct := metadata{}
	_ = contribMetadata.GetMetadataInfoFromStructType(reflect.TypeOf(metadataStruct), &metadataInfo, contribMetadata.ConfigurationStoreType)
	return
}

func (p *ConfigurationStore) Close() error {
	defer p.wg.Wait()
	p.closed.Store(true)

	p.lock.Lock()
	defer p.lock.Unlock()

	p.cancelMap.Range(func(id any, cancel any) bool {
		cancel.(context.CancelFunc)()
		return true
	})
	p.cancelMap.Clear()

	if p.client != nil {
		p.client.Close()
	}

	return nil
}
