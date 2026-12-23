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

package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/binarystore"
	"github.com/dapr/components-contrib/binarystore/internal/storetest"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/ptr"
)

func newTestStore(client s3StoreClient, prefix string) *AWSS3 {
	return &AWSS3{
		metadata:      &s3Metadata{Bucket: "test-bucket", Prefix: prefix},
		client:        client,
		logger:        logger.NewLogger("test"),
		maxObjectSize: effectiveMaxObjectSize(binarystore.DefaultUploadPartSize),
	}
}

// --- shared behaviour suite ---

func TestStoreBehaviour(t *testing.T) {
	storetest.RunSuite(t, func(t *testing.T, prefix string) storetest.Harness {
		client := newFakeS3Client()
		return storetest.Harness{
			Store:  newTestStore(client, prefix),
			Prefix: prefix,
			Names:  client.names,
		}
	})
}

// --- interface compliance and constructor ---

func TestImplementsBinaryStore(t *testing.T) {
	var _ binarystore.BinaryStore = (*AWSS3)(nil)
}

func TestNewAWSS3(t *testing.T) {
	require.NotNil(t, NewAWSS3(logger.NewLogger("test")))
}

// --- Close ---

func TestClose(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		store := NewAWSS3(logger.NewLogger("test"))
		require.NoError(t, store.Close())
	})

	t.Run("configured client", func(t *testing.T) {
		client := newFakeS3Client()
		require.NoError(t, newTestStore(client, "").Close())
		assert.True(t, client.closed)
	})
}

// --- provider specific behaviour ---

func TestDeleteWithoutReadPermission(t *testing.T) {
	// S3 answers HeadObject with 403 rather than 404 when the caller lacks
	// s3:ListBucket, so a delete-only policy must still be able to delete.
	client := newFakeS3Client()
	client.objects["file.bin"] = []byte("payload")
	client.headErr = &fakeAPIError{code: "AccessDenied"}
	store := newTestStore(client, "")

	require.NoError(t, store.Delete(t.Context(), &binarystore.DeleteRequest{FileName: "file.bin"}))
	assert.NotContains(t, client.objects, "file.bin")
}

func TestDeleteSurfacesUnexpectedHeadErrors(t *testing.T) {
	client := newFakeS3Client()
	client.objects["file.bin"] = []byte("payload")
	client.headErr = errors.New("boom")
	store := newTestStore(client, "")

	err := store.Delete(t.Context(), &binarystore.DeleteRequest{FileName: "file.bin"})
	require.Error(t, err)
	require.NotErrorIs(t, err, binarystore.ErrFileNotFound)
	assert.Contains(t, client.objects, "file.bin")
}

func TestSetOverwriteDoesNotMaskConflicts(t *testing.T) {
	// A conflict raised while overwriting (e.g. OperationAborted from racing
	// writers) is unrelated to object existence and must not be reported as
	// ErrFileAlreadyExists.
	client := newFakeS3Client()
	client.putErr = &fakeAPIError{code: "ConditionalRequestConflict"}
	store := newTestStore(client, "")

	err := store.Set(t.Context(), &binarystore.SetRequest{
		FileName:  "file.bin",
		Data:      bytes.NewReader([]byte("payload")),
		Overwrite: true,
	})
	require.Error(t, err)
	require.NotErrorIs(t, err, binarystore.ErrFileAlreadyExists)
}

func TestSetEnforcesObjectSizeLimit(t *testing.T) {
	client := newFakeS3Client()
	store := newTestStore(client, "")
	store.maxObjectSize = 7

	require.NoError(t, store.Set(t.Context(), &binarystore.SetRequest{
		FileName: "allowed.bin",
		Data:     bytes.NewReader([]byte("payload")),
	}))

	err := store.Set(t.Context(), &binarystore.SetRequest{
		FileName: "large.bin",
		Data:     bytes.NewReader([]byte("too large")),
	})
	require.ErrorIs(t, err, binarystore.ErrFileTooLarge)
	assert.NotContains(t, client.objects, "large.bin")
}

// --- metadata ---

func TestParseMetadata(t *testing.T) {
	t.Run("missing bucket", func(t *testing.T) {
		_, err := parseMetadata(map[string]string{})
		require.Error(t, err)
	})

	t.Run("bucket and prefix", func(t *testing.T) {
		m, err := parseMetadata(map[string]string{"bucket": "my-bucket", "PREFIX": "tenant-a"})
		require.NoError(t, err)
		assert.Equal(t, "my-bucket", m.Bucket)
		assert.Equal(t, "tenant-a", m.Prefix, "metadata keys must be matched case-insensitively")
		assert.Equal(t, binarystore.DefaultUploadPartSize, m.partSizeBytes, "partSize must default to the shared default")
	})

	t.Run("partSize accepts byte size quantities", func(t *testing.T) {
		m, err := parseMetadata(map[string]string{"bucket": "my-bucket", "partSize": "32Mi"})
		require.NoError(t, err)
		assert.Equal(t, int64(32<<20), m.partSizeBytes)
	})

	t.Run("partSize below the S3 minimum is rejected", func(t *testing.T) {
		_, err := parseMetadata(map[string]string{"bucket": "my-bucket", "partSize": "1Mi"})
		require.ErrorContains(t, err, "partSize")
	})

	t.Run("serverSideEncryption with a KMS key", func(t *testing.T) {
		m, err := parseMetadata(map[string]string{
			"bucket":               "my-bucket",
			"serverSideEncryption": "aws:kms",
			"sseKmsKeyId":          testKMSKeyARN,
		})
		require.NoError(t, err)
		assert.Equal(t, "aws:kms", m.ServerSideEncryption)
		assert.Equal(t, testKMSKeyARN, m.SSEKMSKeyID)
	})

	t.Run("serverSideEncryption rejects an unknown algorithm", func(t *testing.T) {
		_, err := parseMetadata(map[string]string{"bucket": "my-bucket", "serverSideEncryption": "kms"})
		require.ErrorContains(t, err, "serverSideEncryption")
	})

	t.Run("sseKmsKeyId requires a KMS algorithm", func(t *testing.T) {
		_, err := parseMetadata(map[string]string{"bucket": "my-bucket", "sseKmsKeyId": testKMSKeyARN})
		require.ErrorContains(t, err, "sseKmsKeyId")

		_, err = parseMetadata(map[string]string{
			"bucket":               "my-bucket",
			"serverSideEncryption": "AES256",
			"sseKmsKeyId":          testKMSKeyARN,
		})
		require.ErrorContains(t, err, "sseKmsKeyId")
	})

	t.Run("disableSSL adds an http scheme", func(t *testing.T) {
		m, err := parseMetadata(map[string]string{
			"bucket":     "my-bucket",
			"endpoint":   "localhost:9000",
			"disableSSL": "true",
		})
		require.NoError(t, err)
		assert.Equal(t, "http://localhost:9000", m.Endpoint)
	})

	t.Run("disableSSL preserves an existing scheme", func(t *testing.T) {
		m, err := parseMetadata(map[string]string{
			"bucket":     "my-bucket",
			"endpoint":   "https://localhost:9000",
			"disableSSL": "true",
		})
		require.NoError(t, err)
		assert.Equal(t, "https://localhost:9000", m.Endpoint)
	})
}

func TestGetComponentMetadata(t *testing.T) {
	md := newTestStore(newFakeS3Client(), "").GetComponentMetadata()
	require.NotNil(t, md)
	assert.Contains(t, md, "bucket")
	assert.Contains(t, md, "prefix")
}

// --- server-side encryption ---

const (
	headerServerSideEncryption = "X-Amz-Server-Side-Encryption"
	headerSSEKMSKeyID          = "X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"
	testKMSKeyARN              = "arn:aws:kms:us-east-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"
)

type recordedRequest struct {
	method  string
	query   url.Values
	headers http.Header
}

// newRecordingS3Client returns an awsS3Client pointed at a fake endpoint that
// accepts single and multipart uploads and records every request it receives.
func newRecordingS3Client(t *testing.T, partSize int64) (*awsS3Client, func() []recordedRequest) {
	t.Helper()
	var mu sync.Mutex
	var requests []recordedRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		//nolint:errcheck
		io.Copy(io.Discard, r.Body)
		mu.Lock()
		requests = append(requests, recordedRequest{method: r.Method, query: r.URL.Query(), headers: r.Header.Clone()})
		mu.Unlock()

		switch {
		case r.Method == http.MethodPut:
			w.Header().Set("ETag", `"etag"`)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Query().Has("uploads"):
			w.Header().Set("Content-Type", "application/xml")
			//nolint:errcheck
			w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>key</Key><UploadId>upload-id</UploadId></InitiateMultipartUploadResult>`))
		case r.Method == http.MethodPost && r.URL.Query().Has("uploadId"):
			w.Header().Set("Content-Type", "application/xml")
			//nolint:errcheck
			w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>test-bucket</Bucket><Key>key</Key><ETag>"etag"</ETag></CompleteMultipartUploadResult>`))
		default:
			http.Error(w, "unsupported request", http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)

	s3Client := s3.NewFromConfig(aws.Config{
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("AKID", "SECRET", ""),
		BaseEndpoint: ptr.Of(srv.URL),
	}, func(o *s3.Options) {
		o.UsePathStyle = true
	})

	client := &awsS3Client{
		bucket:   "test-bucket",
		s3Client: s3Client,
		tmClient: transfermanager.New(s3Client, func(o *transfermanager.Options) {
			o.PartSizeBytes = partSize
		}),
	}

	return client, func() []recordedRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]recordedRequest(nil), requests...)
	}
}

func TestPutObjectServerSideEncryption(t *testing.T) {
	t.Run("sends no encryption headers by default", func(t *testing.T) {
		client, requests := newRecordingS3Client(t, minPartSize)

		require.NoError(t, client.putObject(t.Context(), "plain.bin", strings.NewReader("hello"), true))

		recorded := requests()
		require.Len(t, recorded, 1)
		assert.Equal(t, http.MethodPut, recorded[0].method)
		assert.Empty(t, recorded[0].headers.Get(headerServerSideEncryption))
		assert.Empty(t, recorded[0].headers.Get(headerSSEKMSKeyID))
	})

	t.Run("sends the encryption headers on a single upload", func(t *testing.T) {
		client, requests := newRecordingS3Client(t, minPartSize)
		client.serverSideEncryption = tmtypes.ServerSideEncryptionAwsKms
		client.sseKMSKeyID = testKMSKeyARN

		require.NoError(t, client.putObject(t.Context(), "kms.bin", strings.NewReader("hello"), true))

		recorded := requests()
		require.Len(t, recorded, 1)
		assert.Equal(t, http.MethodPut, recorded[0].method)
		assert.Equal(t, "aws:kms", recorded[0].headers.Get(headerServerSideEncryption))
		assert.Equal(t, testKMSKeyARN, recorded[0].headers.Get(headerSSEKMSKeyID))
	})

	t.Run("sends the encryption headers when starting a multipart upload", func(t *testing.T) {
		client, requests := newRecordingS3Client(t, minPartSize)
		client.serverSideEncryption = tmtypes.ServerSideEncryptionAwsKms
		client.sseKMSKeyID = testKMSKeyARN

		data := bytes.NewReader(make([]byte, minPartSize+1))
		require.NoError(t, client.putObject(t.Context(), "large.bin", data, true))

		var initiated bool
		for _, r := range requests() {
			if r.method != http.MethodPost || !r.query.Has("uploads") {
				continue
			}
			initiated = true
			assert.Equal(t, "aws:kms", r.headers.Get(headerServerSideEncryption))
			assert.Equal(t, testKMSKeyARN, r.headers.Get(headerSSEKMSKeyID))
		}
		assert.True(t, initiated, "expected a CreateMultipartUpload request")
	})
}

// --- error classification ---

func TestErrorClassification(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		assert.True(t, isNotFound(&types.NoSuchKey{}))
		assert.True(t, isNotFound(&fakeAPIError{code: "NoSuchKey"}))
		assert.True(t, isNotFound(&fakeAPIError{code: "NotFound"}))
		assert.True(t, isNotFound(&fakeHTTPError{status: http.StatusNotFound}))
		assert.False(t, isNotFound(errors.New("boom")))
	})

	t.Run("precondition failed", func(t *testing.T) {
		assert.True(t, isPreconditionFailed(&fakeAPIError{code: "PreconditionFailed"}))
		assert.True(t, isPreconditionFailed(&fakeAPIError{code: "ConditionalRequestConflict"}))
		assert.True(t, isPreconditionFailed(&fakeHTTPError{status: http.StatusPreconditionFailed}))
		// 409 alone is not an existence conflict on S3.
		assert.False(t, isPreconditionFailed(&fakeHTTPError{status: http.StatusConflict}))
		assert.False(t, isPreconditionFailed(errors.New("boom")))
	})

	t.Run("access denied", func(t *testing.T) {
		assert.True(t, isAccessDenied(&fakeAPIError{code: "AccessDenied"}))
		assert.True(t, isAccessDenied(&fakeHTTPError{status: http.StatusForbidden}))
		assert.False(t, isAccessDenied(errors.New("boom")))
	})
}

// --- fakes ---

type fakeS3Client struct {
	// mu makes the fake backend atomic, mirroring the server-side
	// precondition the real service applies to create-only writes.
	mu      sync.Mutex
	objects map[string][]byte
	putErr  error
	headErr error
	closed  bool
}

func newFakeS3Client() *fakeS3Client {
	return &fakeS3Client{objects: map[string][]byte{}}
}

func (f *fakeS3Client) names() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	names := make([]string, 0, len(f.objects))
	for name := range f.objects {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (f *fakeS3Client) putObject(_ context.Context, name string, data io.Reader, overwrite bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.putErr != nil {
		return f.putErr
	}
	if _, ok := f.objects[name]; ok && !overwrite {
		return &fakeAPIError{code: "PreconditionFailed"}
	}
	b, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	f.objects[name] = b
	return nil
}

func (f *fakeS3Client) getObject(_ context.Context, name string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	data, ok := f.objects[name]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (f *fakeS3Client) headObject(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.headErr != nil {
		return f.headErr
	}
	if _, ok := f.objects[name]; !ok {
		return &fakeAPIError{code: "NotFound"}
	}
	return nil
}

func (f *fakeS3Client) deleteObject(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	delete(f.objects, name)
	return nil
}

func (f *fakeS3Client) close() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.closed = true
	return nil
}

type fakeAPIError struct {
	code string
}

func (e *fakeAPIError) Error() string                 { return e.code }
func (e *fakeAPIError) ErrorCode() string             { return e.code }
func (e *fakeAPIError) ErrorMessage() string          { return e.code }
func (e *fakeAPIError) ErrorFault() smithy.ErrorFault { return smithy.FaultUnknown }

type fakeHTTPError struct {
	status int
}

func (e *fakeHTTPError) Error() string       { return http.StatusText(e.status) }
func (e *fakeHTTPError) HTTPStatusCode() int { return e.status }
