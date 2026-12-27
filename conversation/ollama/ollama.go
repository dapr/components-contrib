/*
Copyright 2024 The Dapr Authors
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
package ollama

import (
	"context"
	"reflect"

	"github.com/tmc/langchaingo/llms/openai"

	"github.com/dapr/components-contrib/conversation"
	"github.com/dapr/components-contrib/conversation/langchaingokit"
	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/kit/logger"
	kmeta "github.com/dapr/kit/metadata"
)

type Ollama struct {
	langchaingokit.LLM

	logger logger.Logger
}

const (
	defaultEndpoint = "http://localhost:11434/v1"
)

func NewOllama(logger logger.Logger) conversation.Conversation {
	o := &Ollama{
		logger: logger,
		LLM:    langchaingokit.New(logger),
	}

	return o
}

func (o *Ollama) Init(ctx context.Context, meta conversation.Metadata) error {
	md := conversation.LangchainMetadata{}
	err := kmeta.DecodeMetadata(meta.Properties, &md)
	if err != nil {
		return err
	}

	// The key is ignored for ollama, but required by openai.
	// Therefore, we set a default to prevent an err.
	// ref: https://docs.ollama.com/api/openai-compatibility
	if md.Key == "" {
		md.Key = "ollama"
	}

	if md.Endpoint == "" {
		md.Endpoint = defaultEndpoint
	}

	headers, err := conversation.ParseHeaders(md.Headers)
	if err != nil {
		return err
	}

	model := conversation.GetOllamaModel(md.Model)
	options := conversation.BuildOpenAIClientOptions(model, md.Key, md.Endpoint, headers)
	// Ollama returns the model's reasoning in message.reasoning and reads it back
	// from the same field on assistant messages; langchaingo's client knows
	// neither, so this client replaces the one set above.
	options = append(options, openai.WithHTTPClient(conversation.WithReasoningField(
		conversation.WithHeaders(conversation.BuildHTTPClient(), headers), conversation.ReasoningField)))
	llm, err := openai.New(options...)
	if err != nil {
		return err
	}

	o.Model = llm
	o.SetModel(model)
	o.SetDefaultMaxTokens(md.MaxTokens)
	// Ollama's OpenAI-compatible endpoint ignores the modern
	// max_completion_tokens field (verified against ollama 0.32); only the
	// legacy max_tokens field caps output.
	o.SetPostCallOptions(openai.WithLegacyMaxTokensField())

	if md.ResponseCacheTTL != nil {
		cachedModel, cacheErr := conversation.CacheResponsesWithReasoning(ctx, md.ResponseCacheTTL, o.Model)
		if cacheErr != nil {
			return cacheErr
		}

		o.Model = cachedModel
	}
	return nil
}

func (o *Ollama) GetComponentMetadata() (metadataInfo metadata.MetadataMap) {
	metadataStruct := conversation.LangchainMetadata{}
	_ = metadata.GetMetadataInfoFromStructType(reflect.TypeOf(metadataStruct), &metadataInfo, metadata.ConversationType)
	return
}

func (o *Ollama) Close() error {
	return nil
}
