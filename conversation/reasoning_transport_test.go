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
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// roundTripFunc records the request it receives and answers with respond.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

const chatRequest = `{"model":"m","stream":false,"messages":[` +
	`{"role":"system","content":"be brief"},` +
	`{"role":"user","content":"q1"},` +
	`{"role":"assistant","content":"a1"},` +
	`{"role":"user","content":"q2"},` +
	`{"role":"assistant","content":"","tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]},` +
	`{"role":"tool","tool_call_id":"c1","content":"42"}]}`

func jsonResponse(status int, contentType, body string) *http.Response {
	return &http.Response{
		StatusCode:    status,
		Header:        http.Header{"Content-Type": []string{contentType}},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
	}
}

// sendThrough sends body to path through a client built with WithReasoningField
// and returns the request body the server received.
func sendThrough(t *testing.T, field, path, body string, reasoning []string) []byte {
	t.Helper()

	var got []byte
	client := WithReasoningField(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		var err error
		got, err = io.ReadAll(req.Body)
		require.NoError(t, err)
		assert.Equal(t, int64(len(got)), req.ContentLength)
		if req.GetBody != nil {
			again, err := req.GetBody()
			require.NoError(t, err)
			replay, err := io.ReadAll(again)
			require.NoError(t, err)
			assert.Equal(t, got, replay, "GetBody must return the body that was sent")
		}
		return jsonResponse(http.StatusOK, "application/json", `{"choices":[]}`), nil
	})}, field)

	ctx := t.Context()
	if reasoning != nil {
		ctx = ContextWithAssistantReasoning(ctx, reasoning)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://llm.test"+path, bytes.NewReader([]byte(body)))
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	return got
}

func messagesOf(t *testing.T, body []byte) []map[string]any {
	t.Helper()
	var decoded struct {
		Messages []map[string]any `json:"messages"`
	}
	require.NoError(t, json.Unmarshal(body, &decoded))
	return decoded.Messages
}

func TestReasoningFieldRequest(t *testing.T) {
	t.Run("sets the field on assistant messages in order", func(t *testing.T) {
		for _, field := range []string{ReasoningField, ReasoningContentField} {
			t.Run(field, func(t *testing.T) {
				got := sendThrough(t, field, "/v1/chat/completions", chatRequest, []string{"thought 1", "thought 2"})

				messages := messagesOf(t, got)
				require.Len(t, messages, 6)
				assert.Equal(t, "thought 1", messages[2][field])
				assert.Equal(t, "thought 2", messages[4][field])
				for _, i := range []int{0, 1, 3, 5} {
					assert.NotContains(t, messages[i], field, "message %d is not an assistant message", i)
				}

				// Everything else is sent as it was.
				assert.Equal(t, "a1", messages[2]["content"])
				assert.Len(t, messages[4]["tool_calls"], 1)
				var decoded map[string]any
				require.NoError(t, json.Unmarshal(got, &decoded))
				assert.Equal(t, "m", decoded["model"])
				assert.Equal(t, false, decoded["stream"])
			})
		}
	})

	t.Run("an assistant message without reasoning gets none", func(t *testing.T) {
		got := sendThrough(t, ReasoningField, "/v1/chat/completions", chatRequest, []string{"", "thought 2"})

		messages := messagesOf(t, got)
		assert.NotContains(t, messages[2], ReasoningField)
		assert.Equal(t, "thought 2", messages[4][ReasoningField])
	})

	t.Run("fewer entries than assistant messages leaves the rest alone", func(t *testing.T) {
		got := sendThrough(t, ReasoningField, "/v1/chat/completions", chatRequest, []string{"thought 1"})

		messages := messagesOf(t, got)
		assert.Equal(t, "thought 1", messages[2][ReasoningField])
		assert.NotContains(t, messages[4], ReasoningField)
	})

	t.Run("the body is sent byte for byte without reasoning in the context", func(t *testing.T) {
		assert.True(t, bytes.Equal([]byte(chatRequest), sendThrough(t, ReasoningField, "/v1/chat/completions", chatRequest, nil)), "the body must be sent byte for byte")
		assert.True(t, bytes.Equal([]byte(chatRequest), sendThrough(t, ReasoningField, "/v1/chat/completions", chatRequest, []string{"", ""})), "the body must be sent byte for byte")
	})

	t.Run("other endpoints are not touched", func(t *testing.T) {
		assert.True(t, bytes.Equal([]byte(chatRequest), sendThrough(t, ReasoningField, "/v1/embeddings", chatRequest, []string{"thought 1"})), "the body must be sent byte for byte")
	})

	t.Run("a body that is not a chat request is sent as is", func(t *testing.T) {
		for _, body := range []string{`not json`, `{"model":"m"}`, `{"messages":"nope"}`} {
			assert.Equal(t, []byte(body), sendThrough(t, ReasoningField, "/v1/chat/completions", body, []string{"thought"}))
		}
	})
}

// receiveThrough returns the response body a client built with
// WithReasoningField hands to its caller when the server answers with body.
func receiveThrough(t *testing.T, field string, status int, contentType, body string) []byte {
	t.Helper()

	client := WithReasoningField(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return jsonResponse(status, contentType, body), nil
	})}, field)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://llm.test/v1/chat/completions", strings.NewReader(`{}`))
	require.NoError(t, err)
	got, err := client.Do(req)
	require.NoError(t, err)
	defer got.Body.Close()
	received, err := io.ReadAll(got.Body)
	require.NoError(t, err)
	assert.Equal(t, int64(len(received)), got.ContentLength)
	return received
}

func TestReasoningFieldResponse(t *testing.T) {
	const ollamaReply = `{"id":"1","choices":[{"index":0,"finish_reason":"stop",` +
		`"message":{"role":"assistant","content":"391","reasoning":"17 * 23 = 391"}}]}`

	t.Run("copies the field to reasoning_content", func(t *testing.T) {
		body := receiveThrough(t, ReasoningField, http.StatusOK, "application/json; charset=utf-8", ollamaReply)

		var decoded struct {
			ID      string `json:"id"`
			Choices []struct {
				Message map[string]any `json:"message"`
			} `json:"choices"`
		}
		require.NoError(t, json.Unmarshal(body, &decoded))
		assert.Equal(t, "1", decoded.ID)
		require.Len(t, decoded.Choices, 1)
		assert.Equal(t, "17 * 23 = 391", decoded.Choices[0].Message[ReasoningContentField])
		assert.Equal(t, "17 * 23 = 391", decoded.Choices[0].Message[ReasoningField])
		assert.Equal(t, "391", decoded.Choices[0].Message["content"])
	})

	t.Run("an existing reasoning_content is kept", func(t *testing.T) {
		reply := `{"choices":[{"message":{"role":"assistant","content":"x","reasoning":"a","reasoning_content":"b"}}]}`
		assert.True(t, bytes.Equal([]byte(reply), receiveThrough(t, ReasoningField, http.StatusOK, "application/json", reply)), "the body must be returned byte for byte")
	})

	t.Run("an empty or non-string field is not copied", func(t *testing.T) {
		for _, reply := range []string{
			`{"choices":[{"message":{"role":"assistant","content":"x","reasoning":""}}]}`,
			`{"choices":[{"message":{"role":"assistant","content":"x","reasoning":null}}]}`,
			`{"choices":[{"message":{"role":"assistant","content":"x","reasoning":{"text":"a"}}}]}`,
			`{"choices":[{"message":{"role":"assistant","content":"x"}}]}`,
		} {
			assert.True(t, bytes.Equal([]byte(reply), receiveThrough(t, ReasoningField, http.StatusOK, "application/json", reply)), "the body must be returned byte for byte")
		}
	})

	t.Run("a reasoning_content client maps it too", func(t *testing.T) {
		body := receiveThrough(t, ReasoningContentField, http.StatusOK, "application/json", ollamaReply)
		var decoded struct {
			Choices []struct {
				Message map[string]any `json:"message"`
			} `json:"choices"`
		}
		require.NoError(t, json.Unmarshal(body, &decoded))
		require.Len(t, decoded.Choices, 1)
		assert.Equal(t, "17 * 23 = 391", decoded.Choices[0].Message[ReasoningContentField])
	})

	t.Run("streams and errors are left alone", func(t *testing.T) {
		stream := "data: " + ollamaReply + "\n\n"
		assert.True(t, bytes.Equal([]byte(stream), receiveThrough(t, ReasoningField, http.StatusOK, "text/event-stream", stream)), "the body must be returned byte for byte")
		assert.True(t, bytes.Equal([]byte(ollamaReply), receiveThrough(t, ReasoningField, http.StatusBadRequest, "application/json", ollamaReply)), "the body must be returned byte for byte")
	})
}

// errReader fails every read.
type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

func (errReader) Close() error { return nil }

func TestReasoningFieldEdgeCases(t *testing.T) {
	t.Run("a client without a transport uses the default one", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Contains(t, string(raw), `"reasoning":"thought 1"`)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"choices":[]}`))
		}))
		defer server.Close()

		client := WithReasoningField(&http.Client{}, ReasoningField)
		ctx := ContextWithAssistantReasoning(t.Context(), []string{"thought 1"})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(chatRequest))
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	})

	t.Run("a transport error is returned", func(t *testing.T) {
		client := WithReasoningField(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("connection refused")
		})}, ReasoningField)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://llm.test/v1/chat/completions", strings.NewReader(chatRequest))
		require.NoError(t, err)
		resp, err := client.Do(req) //nolint:bodyclose // there is no response
		require.ErrorContains(t, err, "connection refused")
		assert.Nil(t, resp)
	})

	t.Run("a request body that cannot be read fails the request", func(t *testing.T) {
		client := WithReasoningField(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			require.Fail(t, "the request must not be sent")
			return nil, nil
		})}, ReasoningField)
		ctx := ContextWithAssistantReasoning(t.Context(), []string{"thought 1"})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://llm.test/v1/chat/completions", errReader{})
		require.NoError(t, err)
		resp, err := client.Do(req) //nolint:bodyclose // there is no response
		require.ErrorContains(t, err, "read failed")
		assert.Nil(t, resp)
	})

	t.Run("a response body that cannot be read fails the request", func(t *testing.T) {
		client := WithReasoningField(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       errReader{},
			}, nil
		})}, ReasoningField)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://llm.test/v1/chat/completions", strings.NewReader(chatRequest))
		require.NoError(t, err)
		resp, err := client.Do(req) //nolint:bodyclose // there is no response
		require.ErrorContains(t, err, "read failed")
		assert.Nil(t, resp)
	})

	t.Run("a response that is not a chat completion is returned as is", func(t *testing.T) {
		for _, reply := range []string{
			`not json`,
			`{"error":{"message":"model not found"}}`,
			`{"choices":"nope"}`,
			`{"choices":[{"message":"nope"}]}`,
		} {
			assert.True(t, bytes.Equal([]byte(reply), receiveThrough(t, ReasoningField, http.StatusOK, "application/json", reply)), "the body must be returned byte for byte: %s", reply)
		}
	})
}
