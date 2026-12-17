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
	"errors"
	"fmt"
	"strings"

	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"

	"github.com/dapr/components-contrib/binarystore"
	kitmd "github.com/dapr/kit/metadata"
)

// s3Metadata contains the parsed metadata used to construct an S3 (or
// S3-compatible) client.
type s3Metadata struct {
	// Ignored by metadata parser because included in built-in authentication profile
	AccessKey    string `json:"accessKey" mapstructure:"accessKey" mdignore:"true"`
	SecretKey    string `json:"secretKey" mapstructure:"secretKey" mdignore:"true"`
	SessionToken string `json:"sessionToken" mapstructure:"sessionToken" mdignore:"true"`

	Region         string `json:"region" mapstructure:"region" mapstructurealiases:"awsRegion" mdignore:"true"`
	Endpoint       string `json:"endpoint" mapstructure:"endpoint"`
	Bucket         string `json:"bucket" mapstructure:"bucket"`
	Prefix         string `json:"prefix" mapstructure:"prefix"`
	ForcePathStyle bool   `json:"forcePathStyle,string" mapstructure:"forcePathStyle"`
	DisableSSL     bool   `json:"disableSSL,string" mapstructure:"disableSSL"`
	InsecureSSL    bool   `json:"insecureSSL,string" mapstructure:"insecureSSL"`
	// PartSize is the multipart upload part size, as a byte size quantity.
	// Larger parts raise the maximum uploadable object size (10,000 parts per
	// upload) at the cost of more memory per in-flight upload.
	PartSize kitmd.ByteSize `json:"partSize" mapstructure:"partSize"`
	// ServerSideEncryption is sent as the x-amz-server-side-encryption header
	// on every upload. Empty means no header is sent.
	ServerSideEncryption string `json:"serverSideEncryption" mapstructure:"serverSideEncryption"`
	// SSEKMSKeyID is sent as the x-amz-server-side-encryption-aws-kms-key-id
	// header. Only valid with a KMS ServerSideEncryption value.
	SSEKMSKeyID string `json:"sseKmsKeyId" mapstructure:"sseKmsKeyId"`

	partSizeBytes int64
}

func parseMetadata(meta map[string]string) (*s3Metadata, error) {
	m := s3Metadata{
		PartSize: kitmd.NewByteSize(binarystore.DefaultUploadPartSize),
	}
	decodeErr := kitmd.DecodeMetadata(meta, &m)
	if decodeErr != nil {
		return nil, fmt.Errorf("failed to decode metadata: %w", decodeErr)
	}

	partSize, err := m.PartSize.GetBytes()
	if err != nil {
		return nil, fmt.Errorf("invalid value for partSize: %w", err)
	}
	if partSize < minPartSize || partSize > maxPartSize {
		return nil, fmt.Errorf("partSize must be between %d and %d bytes", minPartSize, maxPartSize)
	}
	m.partSizeBytes = partSize

	if m.Bucket == "" {
		return nil, errors.New("missing or empty bucket field from metadata")
	}

	switch tmtypes.ServerSideEncryption(m.ServerSideEncryption) {
	case "", tmtypes.ServerSideEncryptionAes256:
		if m.SSEKMSKeyID != "" {
			return nil, fmt.Errorf("sseKmsKeyId requires serverSideEncryption to be %q or %q",
				tmtypes.ServerSideEncryptionAwsKms, tmtypes.ServerSideEncryptionAwsKmsDsse)
		}
	case tmtypes.ServerSideEncryptionAwsKms, tmtypes.ServerSideEncryptionAwsKmsDsse:
	default:
		return nil, fmt.Errorf("invalid serverSideEncryption %q: must be %q, %q or %q", m.ServerSideEncryption,
			tmtypes.ServerSideEncryptionAes256, tmtypes.ServerSideEncryptionAwsKms, tmtypes.ServerSideEncryptionAwsKmsDsse)
	}

	if m.DisableSSL && m.Endpoint != "" && !strings.HasPrefix(m.Endpoint, "http://") && !strings.HasPrefix(m.Endpoint, "https://") {
		m.Endpoint = "http://" + m.Endpoint
	}

	return &m, nil
}
