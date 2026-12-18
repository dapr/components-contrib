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

package conversation

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tmc/langchaingo/llms"
)

// countingModel answers every call with the number of calls it has received.
type countingModel struct{ calls int }

func (m *countingModel) GenerateContent(context.Context, []llms.MessageContent, ...llms.CallOption) (*llms.ContentResponse, error) {
	m.calls++
	return &llms.ContentResponse{Choices: []*llms.ContentChoice{{Content: strconv.Itoa(m.calls)}}}, nil
}

func (m *countingModel) Call(context.Context, string, ...llms.CallOption) (string, error) {
	return "", nil
}

// TestCacheResponsesWithReasoning verifies that the reasoning sent back on the
// assistant messages, which travels in the context, is part of the cache key.
func TestCacheResponsesWithReasoning(t *testing.T) {
	model := &countingModel{}
	ttl := time.Minute
	cached, err := CacheResponsesWithReasoning(t.Context(), &ttl, model)
	require.NoError(t, err)

	messages := []llms.MessageContent{{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q"}}}}
	answer := func(reasoning []string) string {
		t.Helper()
		ctx := t.Context()
		if reasoning != nil {
			ctx = ContextWithAssistantReasoning(ctx, reasoning)
		}
		resp, err := cached.GenerateContent(ctx, messages)
		require.NoError(t, err)
		return resp.Choices[0].Content
	}

	assert.Equal(t, "1", answer(nil))
	assert.Equal(t, "2", answer([]string{"a", ""}))
	assert.Equal(t, "3", answer([]string{"b", ""}), "other reasoning is another request")
	assert.Equal(t, "4", answer([]string{"", "a"}), "the message the reasoning belongs to counts")

	assert.Equal(t, "1", answer(nil), "a request without reasoning is still cached")
	assert.Equal(t, "1", answer([]string{"", ""}), "empty reasoning is not sent, so it is the same request")
	assert.Equal(t, "2", answer([]string{"a", ""}), "a request with the same reasoning is served from the cache")
	assert.Equal(t, 4, model.calls)
}

// TestCacheResponsesIgnoresReasoning verifies that a provider that is not sent
// the reasoning still gets cache hits for requests that differ only in it.
func TestCacheResponsesIgnoresReasoning(t *testing.T) {
	model := &countingModel{}
	ttl := time.Minute
	cached, err := CacheResponses(t.Context(), &ttl, model)
	require.NoError(t, err)

	messages := []llms.MessageContent{{Role: llms.ChatMessageTypeHuman, Parts: []llms.ContentPart{llms.TextContent{Text: "q"}}}}
	for _, reasoning := range []string{"a", "b"} {
		_, err = cached.GenerateContent(ContextWithAssistantReasoning(t.Context(), []string{reasoning}), messages)
		require.NoError(t, err)
	}
	assert.Equal(t, 1, model.calls)
}
