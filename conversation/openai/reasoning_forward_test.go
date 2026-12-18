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
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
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

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// TestReasoningNotSentToOpenAI verifies that reasoning a caller got from
// another provider is not sent to OpenAI or Azure OpenAI, whose Chat
// Completions APIs have no field for it, nor added to the cache key there.
func TestReasoningNotSentToOpenAI(t *testing.T) {
	const azure = "https://test.openai.azure.com"

	tests := []struct {
		name     string
		props    map[string]string
		env      map[string]string
		wantURL  string
		wantSent bool
		// wantInitOnly is for an endpoint no request can be sent to.
		wantInitOnly bool
	}{
		{name: "default endpoint", wantURL: "https://api.openai.com/v1/"},
		{name: "explicit endpoint", props: map[string]string{"endpoint": "https://API.openai.com:443/v1"}, wantURL: "https://API.openai.com:443/v1/"},
		{name: "regional endpoint", props: map[string]string{"endpoint": "https://eu.api.openai.com/v1"}, wantURL: "https://eu.api.openai.com/v1/"},
		{name: "azure api type", props: map[string]string{"endpoint": "https://gateway.test", "apiType": "azure", "apiVersion": "2025-01-01"}, wantURL: "https://gateway.test/openai/deployments/"},
		{name: "azure host", props: map[string]string{"endpoint": azure + "/openai/v1"}, wantURL: azure + "/openai/v1/"},
		{name: "compatible server", props: map[string]string{"endpoint": "https://ollama.com/v1"}, wantURL: "https://ollama.com/v1/", wantSent: true},
		{name: "OpenAI host with a trailing dot", props: map[string]string{"endpoint": "https://api.openai.com./v1"}, wantURL: "https://api.openai.com./v1/"},
		{name: "Azure OpenAI host with a trailing dot", props: map[string]string{"endpoint": "https://test.openai.azure.com./openai/v1"}, wantURL: "https://test.openai.azure.com./openai/v1/"},
		{name: "host that only contains the name", props: map[string]string{"endpoint": "https://notapi.openai.com.test/v1"}, wantURL: "https://notapi.openai.com.test/v1/", wantSent: true},
		{name: "compatible server from OPENAI_BASE_URL", env: map[string]string{"OPENAI_BASE_URL": "https://ollama.com/v1"}, wantURL: "https://ollama.com/v1/", wantSent: true},
		{name: "compatible server from OPENAI_API_BASE", env: map[string]string{"OPENAI_API_BASE": "https://ollama.com/v1"}, wantURL: "https://ollama.com/v1/", wantSent: true},
		{name: "an endpoint that cannot be parsed", props: map[string]string{"endpoint": "https://llm test/v1"}, wantURL: "unused", wantInitOnly: true},
		{name: "endpoint wins over the environment", props: map[string]string{"endpoint": "https://api.openai.com/v1"}, env: map[string]string{"OPENAI_BASE_URL": "https://ollama.com/v1"}, wantURL: "https://api.openai.com/v1/"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{"OPENAI_BASE_URL", "OPENAI_API_BASE"} {
				// Setenv restores the variable after the test; langchaingo tells an
				// empty one from one that is not set.
				t.Setenv(name, tt.env[name])
				if tt.env[name] == "" {
					require.NoError(t, os.Unsetenv(name))
				}
			}

			// The component's client wraps http.DefaultTransport, so this stands in
			// for every host.
			var calls, withReasoning int
			original := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = original })
			http.DefaultTransport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				assert.True(t, strings.HasPrefix(req.URL.String(), tt.wantURL), "unexpected URL %s", req.URL)
				raw, err := io.ReadAll(req.Body)
				if err != nil {
					return nil, err
				}
				if strings.Contains(string(raw), "thought") {
					withReasoning++
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body: io.NopCloser(strings.NewReader(`{"id":"1","object":"chat.completion","model":"m","choices":[{"index":0,` +
						`"finish_reason":"stop","message":{"role":"assistant","content":"answer"}}]}`)),
				}, nil
			})

			props := map[string]string{"key": "test-key", "model": "m", "responseCacheTTL": "10m"}
			maps.Copy(props, tt.props)
			o := NewOpenAI(logger.NewLogger("test")).(*OpenAI)
			require.NoError(t, o.Init(t.Context(), conversation.Metadata{Base: metadata.Base{Properties: props}}))

			if tt.wantInitOnly {
				assert.False(t, acceptsReasoning(o.md))
				return
			}

			for _, reasoning := range []string{"one thought", "another thought"} {
				_, err := o.Converse(t.Context(), &conversation.Request{Message: &[]llms.MessageContent{
					{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q1"}}},
					{Role: llms.ChatMessageTypeAI, Parts: []llms.ContentPart{conversation.ReasoningContent{Text: reasoning}, llms.TextContent{Text: "a1"}}},
					{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q2"}}},
				}})
				require.NoError(t, err)
			}

			if tt.wantSent {
				assert.Equal(t, 2, withReasoning, "the reasoning must be sent")
				return
			}
			assert.Equal(t, 0, withReasoning, "the reasoning must not be sent")
			assert.Equal(t, 1, calls, "both turns are the same request")
		})
	}
}
