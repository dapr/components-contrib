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
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
	"time"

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

	t.Run("reasoning for an assistant message that is not there is not sent", func(t *testing.T) {
		got := sendThrough(t, ReasoningField, "/v1/chat/completions", chatRequest, []string{"", "", "thought 3"})
		assert.True(t, bytes.Equal([]byte(chatRequest), got), "the body must be sent byte for byte")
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
	if got.ContentLength >= 0 {
		assert.Equal(t, int64(len(received)), got.ContentLength)
	}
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

	t.Run("a response body that cannot be read fails on read", func(t *testing.T) {
		received, err := readThrough(t, errReader{})
		require.ErrorContains(t, err, "read failed")
		assert.Empty(t, received)
	})

	t.Run("a response that is not a chat completion is returned as is", func(t *testing.T) {
		for _, reply := range []string{
			`not json`,
			`{"error":{"message":"model not found"}}`,
			`{"choices":"nope"}`,
			`{"choices":[{"message":"nope"}]}`,
			`["reasoning"]`,
			`{"choices":"nope","reasoning":"a"}`,
			`{"choices":[{"message":"nope","reasoning":"a"}]}`,
		} {
			assert.True(t, bytes.Equal([]byte(reply), receiveThrough(t, ReasoningField, http.StatusOK, "application/json", reply)), "the body must be returned byte for byte: %s", reply)
		}
	})
}

// readThrough returns what a caller reads from a successful JSON response with
// the given body, received through a client built with WithReasoningField.
func readThrough(t *testing.T, body io.ReadCloser) ([]byte, error) {
	t.Helper()

	client := WithReasoningField(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        http.Header{"Content-Type": []string{"application/json"}},
			Body:          body,
			ContentLength: -1,
		}, nil
	})}, ReasoningField)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://llm.test/v1/chat/completions", strings.NewReader(`{}`))
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

// failOnce returns its data and an error in one read, and EOF after that.
type failOnce struct {
	data string
	done bool
}

func (f *failOnce) Read(p []byte) (int, error) {
	if f.done {
		return 0, io.EOF
	}
	f.done = true
	return copy(p, f.data), errors.New("read failed")
}

func (f *failOnce) Close() error { return nil }

// closeTracker records whether the body was closed.
type closeTracker struct {
	io.Reader

	closed bool
}

func (c *closeTracker) Close() error {
	c.closed = true
	return nil
}

func TestReasoningFieldResponseBody(t *testing.T) {
	const (
		plain         = `{"choices":[{"message":{"role":"assistant","content":"x"}}]}`
		withReasoning = `{"choices":[{"message":{"role":"assistant","content":"x","reasoning":"a"}}]}`
	)

	t.Run("a read failure after the JSON value reaches the caller after the value", func(t *testing.T) {
		for _, reply := range []string{plain, withReasoning} {
			received, err := readThrough(t, &closeTracker{Reader: io.MultiReader(strings.NewReader(reply), errReader{})})
			require.ErrorContains(t, err, "read failed")
			assert.True(t, json.Valid(received), "the whole value must be delivered: %s", received)
		}
	})

	t.Run("a read failure is kept when the body reports it only once", func(t *testing.T) {
		for _, reply := range []string{plain, withReasoning, `{"choices":[`} {
			received, err := readThrough(t, &failOnce{data: reply})
			require.ErrorContains(t, err, "read failed")
			assert.NotEmpty(t, received)
		}
	})

	t.Run("a truncated value is delivered as it was, with its error", func(t *testing.T) {
		received, err := readThrough(t, &closeTracker{Reader: io.MultiReader(strings.NewReader(`{"choices":[`), errReader{})})
		require.ErrorContains(t, err, "read failed")
		assert.True(t, bytes.Equal([]byte(`{"choices":[`), received), "the body must be returned byte for byte: %s", received)
	})

	t.Run("bytes after the value are kept", func(t *testing.T) {
		received, err := readThrough(t, &closeTracker{Reader: strings.NewReader(withReasoning + "\n trailing")})
		require.NoError(t, err)
		assert.Contains(t, string(received), `"reasoning_content":"a"`)
		assert.True(t, bytes.HasSuffix(received, []byte("}\n trailing")))
	})

	t.Run("the response does not wait for the end of the body", func(t *testing.T) {
		for _, reply := range []string{plain, withReasoning} {
			stalled, w := io.Pipe()
			go func() { _, _ = io.WriteString(w, reply) }()

			client := WithReasoningField(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       stalled,
				}, nil
			})}, ReasoningField)
			done := make(chan error, 1)
			go func() {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://llm.test/v1/chat/completions", strings.NewReader(`{}`))
				if err != nil {
					done <- err
					return
				}
				resp, err := client.Do(req)
				if err != nil {
					done <- err
					return
				}
				defer resp.Body.Close()
				var value map[string]any
				done <- json.NewDecoder(resp.Body).Decode(&value)
			}()

			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				_ = stalled.Close()
				require.Fail(t, "the response waited for the end of a stalled body")
			}
		}
	})

	t.Run("the end of the value is found whatever its strings hold and however it arrives", func(t *testing.T) {
		const reply = ` {"choices":[{"message":{"content":"} ] \" }} \\","reasoning":"a \"}\" b"}}]}`
		received, err := readThrough(t, &closeTracker{Reader: io.MultiReader(iotest.OneByteReader(strings.NewReader(reply)), errReader{})})
		require.ErrorContains(t, err, "read failed")

		var decoded struct {
			Choices []struct {
				Message map[string]string `json:"message"`
			} `json:"choices"`
		}
		require.NoError(t, json.Unmarshal(received, &decoded))
		require.Len(t, decoded.Choices, 1)
		assert.Equal(t, map[string]string{
			"content":             `} ] " }} \`,
			ReasoningField:        `a "}" b`,
			ReasoningContentField: `a "}" b`,
		}, decoded.Choices[0].Message)
	})

	t.Run("a large ordinary response is returned byte for byte", func(t *testing.T) {
		large := `{"choices":[{"message":{"role":"assistant","content":"` + strings.Repeat("x", 5<<20) + `"}}]}`
		received, err := readThrough(t, &closeTracker{Reader: strings.NewReader(large)})
		require.NoError(t, err)
		assert.True(t, bytes.Equal([]byte(large), received))
	})

	t.Run("closing the response closes the provider's body", func(t *testing.T) {
		for _, reply := range []string{plain, withReasoning, "not json"} {
			body := &closeTracker{Reader: strings.NewReader(reply)}
			_, err := readThrough(t, body)
			require.NoError(t, err)
			assert.True(t, body.closed)
		}
	})
}

// TestReasoningFieldRedirect verifies that reasoning is not sent to another
// origin, and that redirects of requests without reasoning are unchanged.
func TestReasoningFieldRedirect(t *testing.T) {
	errPolicy := errors.New("refused by the client's own policy")

	tests := []struct {
		name          string
		crossOrigin   bool
		reasoning     []string
		checkRedirect func(*http.Request, []*http.Request) error
		wantErr       string
		wantReasoning bool
	}{
		{name: "cross-origin with reasoning is refused", crossOrigin: true, reasoning: []string{"thought"}, wantErr: "another origin"},
		{name: "cross-origin without reasoning is followed", crossOrigin: true},
		{name: "cross-origin with only empty reasoning is followed", crossOrigin: true, reasoning: []string{""}},
		{name: "same origin with reasoning is followed", reasoning: []string{"thought"}, wantReasoning: true},
		{
			name:          "the client's own policy still applies",
			reasoning:     []string{"thought"},
			checkRedirect: func(*http.Request, []*http.Request) error { return errPolicy },
			wantErr:       errPolicy.Error(),
		},
	}

	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		for _, tt := range tests {
			t.Run(strconv.Itoa(status)+" "+tt.name, func(t *testing.T) {
				var final []byte
				answer := func(w http.ResponseWriter, r *http.Request) {
					final, _ = io.ReadAll(r.Body)
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"choices":[]}`))
				}
				other := httptest.NewServer(http.HandlerFunc(answer))
				defer other.Close()

				var target string
				mux := http.NewServeMux()
				mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, target, status)
				})
				mux.HandleFunc("/v2/chat/completions", answer)
				first := httptest.NewServer(mux)
				defer first.Close()
				target = first.URL + "/v2/chat/completions"
				if tt.crossOrigin {
					target = other.URL + "/v1/chat/completions"
				}

				client := WithReasoningField(&http.Client{CheckRedirect: tt.checkRedirect}, ReasoningField)
				ctx := ContextWithAssistantReasoning(t.Context(), tt.reasoning)
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, first.URL+"/v1/chat/completions", strings.NewReader(chatRequest))
				require.NoError(t, err)
				resp, err := client.Do(req)
				if resp != nil {
					defer resp.Body.Close()
				}

				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
					assert.Empty(t, final, "nothing must reach the redirect target")
					return
				}
				require.NoError(t, err)
				require.NotEmpty(t, final)
				assert.Equal(t, tt.wantReasoning, strings.Contains(string(final), `"reasoning":"thought"`))
			})
		}
	}

	t.Run("a cross-origin redirect that drops the body is followed", func(t *testing.T) {
		var method string
		other := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { method = r.Method }))
		defer other.Close()
		first := httptest.NewServer(http.RedirectHandler(other.URL+"/v1/chat/completions", http.StatusSeeOther))
		defer first.Close()

		ctx := ContextWithAssistantReasoning(t.Context(), []string{"thought"})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, first.URL+"/v1/chat/completions", strings.NewReader(chatRequest))
		require.NoError(t, err)
		resp, err := WithReasoningField(&http.Client{}, ReasoningField).Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, http.MethodGet, method)
	})

	t.Run("a redirect loop is stopped", func(t *testing.T) {
		requests := 0
		loop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests++
			http.Redirect(w, r, "/v1/chat/completions", http.StatusTemporaryRedirect)
		}))
		defer loop.Close()

		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, loop.URL+"/v1/chat/completions", strings.NewReader(chatRequest))
		require.NoError(t, err)
		resp, err := WithReasoningField(&http.Client{}, ReasoningField).Do(req)
		if resp != nil {
			defer resp.Body.Close()
		}
		require.ErrorContains(t, err, "stopped after 10 redirects")
		assert.Equal(t, 10, requests)
	})
}
