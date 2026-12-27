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

type pgResponse struct {
	key  string
	item *configuration.Item
}

// notificationPayload is the payload that the trigger sends. The changed row is in the "data" field.
type notificationPayload struct {
	Data *struct {
		Key      jsonString     `json:"key"`
		Value    jsonString     `json:"value"`
		Version  jsonString     `json:"version"`
		Metadata stringMetadata `json:"metadata"`
	} `json:"data"`
}

// jsonString is a string that can be read from any JSON value. Values that are not
// a string are kept as JSON, for example 3 is read as "3". null is read as "".
type jsonString string

func (s *jsonString) UnmarshalJSON(data []byte) error {
	switch {
	case string(data) == "null":
		*s = ""
	case data[0] == '"':
		return json.Unmarshal(data, (*string)(s))
	default:
		*s = jsonString(data)
	}
	return nil
}

// stringMetadata is the metadata of an item. The metadata column can have any JSON object.
type stringMetadata map[string]string

func (m *stringMetadata) UnmarshalJSON(data []byte) error {
	var values map[string]jsonString
	if err := json.Unmarshal(data, &values); err != nil {
		return err
	}
	if values == nil {
		*m = nil
		return nil
	}
	*m = make(stringMetadata, len(values))
	for k, v := range values {
		(*m)[k] = string(v)
	}
	return nil
}

const (
	QueryTableExists    = "SELECT EXISTS (SELECT FROM pg_tables where tablename = $1)"
	maxIdentifierLength = 64 // https://www.postgresql.org/docs/current/limits.html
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
	query, params, err := buildQuery(req, p.metadata.ConfigTable)
	if err != nil {
		p.logger.Error(err)
		return nil, fmt.Errorf("error in configuration store query: '%w' ", err)
	}
	rows, err := p.client.Query(ctx, query, params...)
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
		if innerErr := row.Scan(&res.key, &res.item.Value, &res.item.Version, (*stringMetadata)(&res.item.Metadata)); innerErr != nil {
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

func (p *ConfigurationStore) Unsubscribe(ctx context.Context, req *configuration.UnsubscribeRequest) error {
	p.lock.Lock()
	defer p.lock.Unlock()

	if p.closed.Load() {
		return errors.New("configuration store is closed")
	}

	p.configLock.Lock()
	defer p.configLock.Unlock()

	sub := p.ActiveSubscriptions[req.ID]
	if sub == nil {
		return fmt.Errorf("unable to find subscription with ID : %v", req.ID)
	}

	if cancelContext, ok := p.cancelMap.Load(req.ID); ok {
		cancelContext.(context.CancelFunc)()
	}

	pgChannel := "UNLISTEN " + sub.channel
	conn, err := p.client.Acquire(ctx)
	if err != nil {
		p.logger.Error("error acquiring connection:", err)
		return fmt.Errorf("error acquiring connection: %w ", err)
	}
	defer conn.Release()
	_, err = conn.Exec(ctx, pgChannel)
	if err != nil {
		p.logger.Error("error un-listening to channel:", err)
		return fmt.Errorf("error un-listening to channel: %w", err)
	}
	return nil
}

func (p *ConfigurationStore) doSubscribe(ctx context.Context, req *configuration.SubscribeRequest, handler configuration.UpdateHandler, command string, channel string, subscription string) {
	conn, err := p.client.Acquire(ctx)
	if err != nil {
		p.logger.Errorf("error acquiring connection: %v", err)
		return
	}
	defer conn.Release()
	if _, err = conn.Exec(ctx, command); err != nil {
		p.logger.Errorf("error listening to channel: %v", err)
		return
	}
	for {
		notification, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			if !pgconn.Timeout(err) && !errors.Is(err, context.Canceled) {
				p.logger.Errorf("error waiting for notification: %v", err)
			}
			return
		}
		p.handleSubscribedChange(ctx, handler, notification, channel, subscription)
	}
}

func (p *ConfigurationStore) handleSubscribedChange(ctx context.Context, handler configuration.UpdateHandler, msg *pgconn.Notification, channel string, subscriptionID string) {
	var payload notificationPayload
	err := json.Unmarshal([]byte(msg.Payload), &payload)
	if err != nil {
		p.logger.Errorf("error in unmarshal: %v", err)
		return
	}
	row := payload.Data
	if row == nil {
		p.logger.Infof("unknown format of data received in notify event - '%s'", msg.Payload)
		return
	}
	key := string(row.Key)
	if !p.isSubscribed(subscriptionID, channel, key) {
		p.logger.Debugf("ignoring notification for %v", key)
		return
	}
	metadata := row.Metadata
	if metadata == nil {
		metadata = stringMetadata{}
	}
	e := &configuration.UpdateEvent{
		Items: map[string]*configuration.Item{
			key: {
				Value:    string(row.Value),
				Version:  string(row.Version),
				Metadata: metadata,
			},
		},
		ID: subscriptionID,
	}
	err = handler(ctx, e)
	if err != nil {
		p.logger.Errorf("failed to call notify event handler : %v", err)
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

	p.ActiveSubscriptions[subscribeID] = &subscription{
		channel: notifyChannel,
		keys:    req.Keys,
	}

	p.wg.Add(1)
	go func() {
		p.doSubscribe(childContext, req, handler, pgNotifyCmd, notifyChannel, subscribeID)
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
