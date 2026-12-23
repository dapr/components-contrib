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

package openrouter_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tmc/langchaingo/llms"

	"github.com/dapr/components-contrib/conversation"
	"github.com/dapr/components-contrib/conversation/openrouter"
	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/kit/logger"
)

// TestOpenRouterConversation is a live smoke test against the OpenRouter API.
// It needs OPENROUTER_API_KEY; the CI workflows set it from the
// OpenRouterAPIKey secret.
func TestOpenRouterConversation(t *testing.T) {
	key := os.Getenv("OPENROUTER_API_KEY")
	require.NotEmpty(t, key, "OPENROUTER_API_KEY must be set for certification tests")

	t.Run("default model", func(t *testing.T) {
		response := converse(t, map[string]string{"key": key})
		require.Equal(t, conversation.GetOpenRouterModel(""), response.Model)
	})

	// OpenRouter's routing and attribution settings are not part of the OpenAI
	// API: the component adds them to the request body and headers. This checks
	// that OpenRouter accepts the request they produce.
	t.Run("routing and attribution", func(t *testing.T) {
		converse(t, map[string]string{
			"key":                    key,
			"fallbackModels":         "openai/gpt-4.1-nano",
			"providerSort":           "price",
			"allowProviderFallbacks": "true",
			"appURL":                 "https://dapr.io",
			"appTitle":               "Dapr certification tests",
		})
	})

	t.Run("invalid key is rejected", func(t *testing.T) {
		component := initComponent(t, map[string]string{"key": "sk-or-v1-invalid"})
		_, err := component.Converse(t.Context(), pingRequest())
		require.Error(t, err)
	})
}

func initComponent(t *testing.T, props map[string]string) conversation.Conversation {
	t.Helper()

	component := openrouter.NewOpenRouter(logger.NewLogger("dapr.components.conversation.openrouter.certification"))
	t.Cleanup(func() {
		require.NoError(t, component.Close())
	})
	require.NoError(t, component.Init(t.Context(), conversation.Metadata{Base: metadata.Base{Properties: props}}))
	return component
}

func converse(t *testing.T, props map[string]string) *conversation.Response {
	t.Helper()

	component := initComponent(t, props)

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	response, err := component.Converse(ctx, pingRequest())
	require.NoError(t, err)
	require.NotNil(t, response)
	require.NotEmpty(t, response.Outputs)
	require.NotEmpty(t, response.Outputs[0].Choices)
	require.NotEmpty(t, response.Outputs[0].Choices[0].Message.Content)
	return response
}

func pingRequest() *conversation.Request {
	messages := []llms.MessageContent{
		llms.TextParts(llms.ChatMessageTypeHuman, "Reply with the single word: pong"),
	}
	return &conversation.Request{Message: &messages}
}
