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

package openai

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

// TestReasoningSentBackOnTheWire verifies that reasoning sent back on an
// assistant message reaches the chat completions body as reasoning_content,
// the field DeepSeek-style servers read, and that a request without it is
// unchanged.
func TestReasoningSentBackOnTheWire(t *testing.T) {
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		body = nil
		assert.NoError(t, json.Unmarshal(raw, &body))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","model":"m","choices":[{"index":0,"finish_reason":"stop",` +
			`"message":{"role":"assistant","content":"answer"}}]}`))
	}))
	defer server.Close()

	o := NewOpenAI(logger.NewLogger("test")).(*OpenAI)
	require.NoError(t, o.Init(t.Context(), conversation.Metadata{
		Base: metadata.Base{Properties: map[string]string{"key": "test-key", "endpoint": server.URL, "model": "m"}},
	}))

	assistantMessage := func(t *testing.T) map[string]any {
		t.Helper()
		messages, ok := body["messages"].([]any)
		require.True(t, ok)
		require.Len(t, messages, 3)
		assistant, ok := messages[1].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "assistant", assistant["role"])
		return assistant
	}
	conversationWith := func(assistantParts ...llms.ContentPart) *conversation.Request {
		return &conversation.Request{Message: &[]llms.MessageContent{
			{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q1"}}},
			{Role: llms.ChatMessageTypeAI, Parts: assistantParts},
			{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q2"}}},
		}}
	}

	_, err := o.Converse(t.Context(), conversationWith(conversation.ReasoningContent{Text: "thought"}, llms.TextContent{Text: "a1"}))
	require.NoError(t, err)
	assistant := assistantMessage(t)
	assert.Equal(t, "thought", assistant[conversation.ReasoningContentField])
	assert.NotContains(t, assistant, conversation.ReasoningField)

	_, err = o.Converse(t.Context(), conversationWith(llms.TextContent{Text: "a1"}))
	require.NoError(t, err)
	assert.NotContains(t, assistantMessage(t), conversation.ReasoningContentField)
}

// TestReasoningSentBackKeepsHeaders verifies the client that sends the
// reasoning back still sets the component's headers.
func TestReasoningSentBackKeepsHeaders(t *testing.T) {
	var tenant string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant = r.Header.Get("X-Tenant-ID")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","model":"m","choices":[{"index":0,"finish_reason":"stop",` +
			`"message":{"role":"assistant","content":"answer"}}]}`))
	}))
	defer server.Close()

	o := NewOpenAI(logger.NewLogger("test")).(*OpenAI)
	require.NoError(t, o.Init(t.Context(), conversation.Metadata{
		Base: metadata.Base{Properties: map[string]string{
			"key": "test-key", "endpoint": server.URL, "model": "m",
			"headers": `{"X-Tenant-ID":"tenant-a"}`,
		}},
	}))

	_, err := o.Converse(t.Context(), &conversation.Request{Message: &[]llms.MessageContent{
		{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q1"}}},
		{Role: llms.ChatMessageTypeAI, Parts: []llms.ContentPart{conversation.ReasoningContent{Text: "thought"}, llms.TextContent{Text: "a1"}}},
		{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q2"}}},
	}})
	require.NoError(t, err)
	assert.Equal(t, "tenant-a", tenant)
}

// TestReasoningFieldReadFromResponse verifies the reasoning an Ollama server
// returns in message.reasoning comes back on the result message when the
// openai component is pointed at Ollama's OpenAI-compatible API.
func TestReasoningFieldReadFromResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","model":"glm-5.3:cloud","choices":[{"index":0,"finish_reason":"stop",` +
			`"message":{"role":"assistant","content":"391","reasoning":"17 * 23 = 391"}}]}`))
	}))
	defer server.Close()

	o := NewOpenAI(logger.NewLogger("test")).(*OpenAI)
	require.NoError(t, o.Init(t.Context(), conversation.Metadata{
		Base: metadata.Base{Properties: map[string]string{"key": "test-key", "endpoint": server.URL, "model": "glm-5.3:cloud"}},
	}))

	resp, err := o.Converse(t.Context(), &conversation.Request{Message: &[]llms.MessageContent{
		{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "What is 17 * 23?"}}},
	}})
	require.NoError(t, err)
	require.Len(t, resp.Outputs, 1)
	require.Len(t, resp.Outputs[0].Choices, 1)
	assert.Equal(t, "17 * 23 = 391", resp.Outputs[0].Choices[0].Message.Reasoning)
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

	o := NewOpenAI(logger.NewLogger("test")).(*OpenAI)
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

// TestReasoningWithResponseCacheOnResponsesAPI verifies that turns that differ
// only in reasoning share a cache entry with useResponsesAPI, which does not
// send it: both are the same request.
func TestReasoningWithResponseCacheOnResponsesAPI(t *testing.T) {
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","status":"completed","model":"m","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}]}`))
	}))
	defer server.Close()

	o := NewOpenAI(logger.NewLogger("test")).(*OpenAI)
	require.NoError(t, o.Init(t.Context(), conversation.Metadata{
		Base: metadata.Base{Properties: map[string]string{
			"key": "test-key", "endpoint": server.URL, "model": "m", "responseCacheTTL": "10m", "useResponsesAPI": "true",
		}},
	}))

	for _, reasoning := range []string{"one thought", "another thought"} {
		_, err := o.Converse(t.Context(), &conversation.Request{Message: &[]llms.MessageContent{
			{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q1"}}},
			{Role: llms.ChatMessageTypeAI, Parts: []llms.ContentPart{conversation.ReasoningContent{Text: reasoning}, llms.TextContent{Text: "a1"}}},
			{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q2"}}},
		}})
		require.NoError(t, err)
	}
	assert.Equal(t, 1, calls)
}
