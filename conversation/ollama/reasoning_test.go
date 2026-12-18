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

package ollama

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tmc/langchaingo/llms"

	"github.com/dapr/components-contrib/conversation"
	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/kit/logger"
)

// TestReasoningOnTheWire verifies the reasoning round trip against Ollama's
// OpenAI-compatible API, which returns it in message.reasoning and reads it
// back from the same field on assistant messages. The reply is a real
// glm-5.3:cloud response from Ollama Cloud, trimmed.
func TestReasoningOnTheWire(t *testing.T) {
	var requests []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v1/chat/completions", r.URL.Path)
		raw, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		var body map[string]any
		assert.NoError(t, json.Unmarshal(raw, &body))
		requests = append(requests, body)

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","model":"glm-5.3:cloud",` +
			`"choices":[{"index":0,"message":{"role":"assistant","content":"391",` +
			`"reasoning":"17 * 23 = 17 * 20 + 17 * 3 = 340 + 51 = 391"},"finish_reason":"stop"}]}`))
	}))
	defer server.Close()

	o := NewOllama(logger.NewLogger("test")).(*Ollama)
	require.NoError(t, o.Init(t.Context(), conversation.Metadata{
		Base: metadata.Base{Properties: map[string]string{"endpoint": server.URL + "/v1", "model": "glm-5.3:cloud"}},
	}))

	question := llms.MessageContent{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "What is 17 * 23?"}}}
	first, err := o.Converse(t.Context(), &conversation.Request{Message: &[]llms.MessageContent{question}})
	require.NoError(t, err)
	require.Len(t, first.Outputs, 1)
	require.Len(t, first.Outputs[0].Choices, 1)
	answer := first.Outputs[0].Choices[0].Message
	assert.Equal(t, "391", answer.Content)
	assert.Equal(t, "17 * 23 = 17 * 20 + 17 * 3 = 340 + 51 = 391", answer.Reasoning)

	// The reasoning goes back on the assistant message of the next turn.
	_, err = o.Converse(t.Context(), &conversation.Request{Message: &[]llms.MessageContent{
		question,
		{Role: llms.ChatMessageTypeAI, Parts: []llms.ContentPart{
			conversation.ReasoningContent{Text: answer.Reasoning},
			llms.TextContent{Text: answer.Content},
		}},
		{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "And 17 * 24?"}}},
	}})
	require.NoError(t, err)

	require.Len(t, requests, 2)
	messages, ok := requests[1]["messages"].([]any)
	require.True(t, ok)
	require.Len(t, messages, 3)
	assistant, ok := messages[1].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "assistant", assistant["role"])
	assert.Equal(t, answer.Reasoning, assistant[conversation.ReasoningField])
	assert.NotContains(t, assistant, conversation.ReasoningContentField)
	for _, i := range []int{0, 2} {
		assert.NotContains(t, messages[i], conversation.ReasoningField)
	}
}

// TestReasoningWithResponseCache verifies that two otherwise identical turns
// with different reasoning each reach the provider when responses are cached.
func TestReasoningWithResponseCache(t *testing.T) {
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"1","object":"chat.completion","model":"m","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"answer %d"}}]}`, calls)
	}))
	defer server.Close()

	o := NewOllama(logger.NewLogger("test")).(*Ollama)
	require.NoError(t, o.Init(t.Context(), conversation.Metadata{
		Base: metadata.Base{Properties: map[string]string{"key": "test-key", "endpoint": server.URL, "model": "m", "responseCacheTTL": "10m"}},
	}))

	answer := func(reasoning string) string {
		t.Helper()
		resp, err := o.Converse(t.Context(), &conversation.Request{Message: &[]llms.MessageContent{
			{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q1"}}},
			{Role: llms.ChatMessageTypeAI, Parts: []llms.ContentPart{conversation.ReasoningContent{Text: reasoning}, llms.TextContent{Text: "a1"}}},
			{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q2"}}},
		}})
		require.NoError(t, err)
		return resp.Outputs[0].Choices[0].Message.Content
	}

	assert.Equal(t, "answer 1", answer("one thought"))
	assert.Equal(t, "answer 2", answer("another thought"))
	assert.Equal(t, "answer 1", answer("one thought"), "the same turn is served from the cache")
	assert.Equal(t, 2, calls)
}
