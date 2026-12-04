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

package conversation_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/dapr/components-contrib/conversation"
)

// TestModelPrecedence checks that every model getter resolves the model as
// environment variable > metadata value > default.
func TestModelPrecedence(t *testing.T) {
	getters := []struct {
		name         string
		envVar       string
		defaultModel string
		get          func(string) string
	}{
		{"openai", "OPENAI_MODEL", conversation.DefaultOpenAIModel, conversation.GetOpenAIModel},
		{"azureopenai", "AZURE_OPENAI_MODEL", conversation.DefaultAzureOpenAIModel, conversation.GetAzureOpenAIModel},
		{"anthropic", "ANTHROPIC_MODEL", conversation.DefaultAnthropicModel, conversation.GetAnthropicModel},
		{"googleai", "GOOGLEAI_MODEL", conversation.DefaultGoogleAIModel, conversation.GetGoogleAIModel},
		{"mistral", "MISTRAL_MODEL", conversation.DefaultMistralModel, conversation.GetMistralModel},
		{"huggingface", "HUGGINGFACE_MODEL", conversation.DefaultHuggingFaceModel, conversation.GetHuggingFaceModel},
		{"ollama", "OLLAMA_MODEL", conversation.DefaultOllamaModel, conversation.GetOllamaModel},
		{"openrouter", "OPENROUTER_MODEL", conversation.DefaultOpenRouterModel, conversation.GetOpenRouterModel},
	}

	const (
		envModel      = "model-from-env"
		metadataModel = "model-from-metadata"
	)

	for _, g := range getters {
		t.Run(g.name, func(t *testing.T) {
			t.Run("default when neither env var nor metadata is set", func(t *testing.T) {
				t.Setenv(g.envVar, "")
				assert.Equal(t, g.defaultModel, g.get(""))
			})

			t.Run("metadata when env var is not set", func(t *testing.T) {
				t.Setenv(g.envVar, "")
				assert.Equal(t, metadataModel, g.get(metadataModel))
			})

			t.Run("env var when metadata is not set", func(t *testing.T) {
				t.Setenv(g.envVar, envModel)
				assert.Equal(t, envModel, g.get(""))
			})

			t.Run("env var wins over metadata", func(t *testing.T) {
				t.Setenv(g.envVar, envModel)
				assert.Equal(t, envModel, g.get(metadataModel))
			})
		})
	}
}
