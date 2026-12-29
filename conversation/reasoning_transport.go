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
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"
)

// Fields that OpenAI-compatible servers use for the reasoning on a chat
// completion message. OpenAI's own Chat Completions API has neither.
const (
	// ReasoningContentField is used by DeepSeek-style servers, and is the only
	// one langchaingo's OpenAI client reads from a response.
	ReasoningContentField = "reasoning_content"
	// ReasoningField is used by Ollama's OpenAI-compatible API, which returns
	// reasoning in it and reads it back from it or from reasoning_content.
	ReasoningField = "reasoning"
)

type assistantReasoningKey struct{}

// ContextWithAssistantReasoning returns a context carrying the reasoning to send
// back on the assistant messages of a chat completion request: reasoning[i]
// belongs to the i-th assistant message, and an empty string means none. A
// client built with WithReasoningField writes it into the request body.
func ContextWithAssistantReasoning(ctx context.Context, reasoning []string) context.Context {
	return context.WithValue(ctx, assistantReasoningKey{}, reasoning)
}

// AssistantReasoningFromContext returns the reasoning set by
// ContextWithAssistantReasoning, or nil.
func AssistantReasoningFromContext(ctx context.Context) []string {
	reasoning, _ := ctx.Value(assistantReasoningKey{}).([]string)
	return reasoning
}

// WithReasoningField returns a copy of client that carries reasoning on the
// chat completion messages of an OpenAI-compatible server. langchaingo's OpenAI
// client sends none and reads only reasoning_content, so the client handles it
// on the wire:
//   - On requests, it sets field on each assistant message from the reasoning
//     in the request context (see ContextWithAssistantReasoning).
//   - On responses, it copies the reasoning field Ollama returns to
//     reasoning_content, the field langchaingo reads, unless that is already set.
//
// Streamed responses are left as they are. Any other response is read up to the
// end of its JSON value, as langchaingo does, and is only rewritten when it
// carries reasoning to copy.
//
// A redirect that would send the reasoning to another origin is refused. The
// redirect policy of client also applies.
func WithReasoningField(client *http.Client, field string) *http.Client {
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}

	c := *client
	c.Transport = &reasoningTransport{base: base, field: field}
	check := client.CheckRedirect
	if check == nil {
		check = defaultRedirect
	}
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if err := check(req, via); err != nil {
			return err
		}
		// Only 307 and 308 redirects keep the POST and its body.
		if req.Method == http.MethodPost && hasReasoning(AssistantReasoningFromContext(req.Context())) {
			return sameOriginRedirect(req, via)
		}
		return nil
	}
	return &c
}

// defaultRedirect is the policy of an http.Client with no CheckRedirect.
func defaultRedirect(_ *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	return nil
}

// hasReasoning reports whether any assistant message has reasoning to send.
func hasReasoning(reasoning []string) bool {
	return slices.ContainsFunc(reasoning, func(text string) bool { return text != "" })
}

type reasoningTransport struct {
	base  http.RoundTripper
	field string
}

func (t *reasoningTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodPost || !strings.HasSuffix(req.URL.Path, "/chat/completions") {
		return t.base.RoundTrip(req)
	}

	if reasoning := AssistantReasoningFromContext(req.Context()); hasReasoning(reasoning) && req.Body != nil {
		var err error
		req, err = t.withReasoning(req, reasoning)
		if err != nil {
			return nil, err
		}
	}

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	mapResponseReasoning(resp)
	return resp, nil
}

// withReasoning returns a copy of req whose body carries reasoning on its
// assistant messages. A body it cannot parse is sent unchanged.
func (t *reasoningTransport) withReasoning(req *http.Request, reasoning []string) (*http.Request, error) {
	raw, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		return nil, err
	}

	body := raw
	if updated, ok := setAssistantReasoning(raw, t.field, reasoning); ok {
		body = updated
	}

	req = req.Clone(req.Context())
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(body)), nil
	}
	req.ContentLength = int64(len(body))
	req.Header.Del("Content-Length")
	return req, nil
}

// setAssistantReasoning sets field on the assistant messages of a chat
// completion request body. It reports false when the body is not a request it
// understands or no message gets reasoning, in which case the body is sent as is.
func setAssistantReasoning(raw []byte, field string, reasoning []string) ([]byte, bool) {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, false
	}
	var messages []map[string]json.RawMessage
	if err := json.Unmarshal(body["messages"], &messages); err != nil {
		return nil, false
	}

	assistant := 0
	changed := false
	for _, message := range messages {
		var role string
		if err := json.Unmarshal(message["role"], &role); err != nil || role != "assistant" {
			continue
		}
		if assistant < len(reasoning) && reasoning[assistant] != "" {
			text, err := json.Marshal(reasoning[assistant])
			if err != nil {
				return nil, false
			}
			message[field] = text
			changed = true
		}
		assistant++
	}
	if !changed {
		return nil, false
	}

	encoded, err := json.Marshal(messages)
	if err != nil {
		return nil, false
	}
	body["messages"] = encoded
	updated, err := json.Marshal(body)
	if err != nil {
		return nil, false
	}
	return updated, true
}

// failedReader returns err on every read.
type failedReader struct{ err error }

func (r failedReader) Read([]byte) (int, error) { return 0, r.err }

// mapResponseReasoning copies the reasoning field to reasoning_content on the
// messages of a successful JSON chat completion response. Any other response is
// left unchanged.
//
// It reads the body only up to the end of the JSON value, which langchaingo's
// decoder holds in memory too, and leaves the rest to the caller. A response
// that is complete but whose body then stalls or fails is therefore delivered,
// as it is without this client.
func mapResponseReasoning(resp *http.Response) {
	if resp.StatusCode < 200 || resp.StatusCode > 299 || resp.Body == nil {
		return
	}
	if !isJSON(resp.Header.Get("Content-Type")) {
		return
	}

	var read bytes.Buffer
	end, err := readJSONObject(resp.Body, &read)

	// Whatever happens, the caller reads the same bytes, and then any error of
	// the body itself.
	tail := io.Reader(resp.Body)
	if err != nil {
		tail = failedReader{err}
	}
	body := io.MultiReader(&read, tail)
	if end > 0 {
		value, rest := read.Bytes()[:end], read.Bytes()[end:]
		if updated, changed := copyReasoningToReasoningContent(value); changed {
			body = io.MultiReader(bytes.NewReader(updated), bytes.NewReader(rest), tail)
			resp.ContentLength = -1
			resp.Header.Del("Content-Length")
		}
	}
	resp.Body = struct {
		io.Reader
		io.Closer
	}{body, resp.Body}
}

// readJSONObject reads from r into buf until buf holds a whole JSON object, and
// returns where the object ends in buf, or 0 when r holds something else or ends
// first. It may read past that end. The error is the one r returned, if any,
// also when buf holds the whole object. It only finds the end and does not
// validate the object, so buf is the only copy it makes.
func readJSONObject(r io.Reader, buf *bytes.Buffer) (int, error) {
	depth := 0
	inString, escaped := false, false
	for {
		buf.Grow(bytes.MinRead)
		chunk := buf.AvailableBuffer()
		n, err := r.Read(chunk[:cap(chunk)])
		chunk = chunk[:n]
		start := buf.Len()
		buf.Write(chunk)

		for i, c := range chunk {
			switch {
			case escaped:
				escaped = false
			case inString:
				escaped = c == '\\'
				inString = c != '"'
			case c == '{' || (c == '[' && depth > 0):
				depth++
			case depth == 0:
				if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
					return 0, err
				}
			case c == '"':
				inString = true
			case c == '}' || c == ']':
				depth--
				if depth == 0 {
					return start + i + 1, err
				}
			}
		}
		if err != nil {
			return 0, err
		}
	}
}

// copyReasoningToReasoningContent reports false when the body is not a
// response it understands or no message carries reasoning to copy.
func copyReasoningToReasoningContent(raw []byte) ([]byte, bool) {
	// Most responses carry no reasoning: skip parsing them.
	if !bytes.Contains(raw, []byte(`"`+ReasoningField+`"`)) {
		return nil, false
	}

	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, false
	}
	var choices []map[string]json.RawMessage
	if err := json.Unmarshal(body["choices"], &choices); err != nil {
		return nil, false
	}

	changed := false
	for _, choice := range choices {
		var message map[string]json.RawMessage
		if err := json.Unmarshal(choice["message"], &message); err != nil {
			continue
		}
		// Only a non-empty string is copied: langchaingo fails on anything else.
		if nonEmptyJSONString(message[ReasoningField]) == "" || nonEmptyJSONString(message[ReasoningContentField]) != "" {
			continue
		}
		message[ReasoningContentField] = message[ReasoningField]
		encoded, err := json.Marshal(message)
		if err != nil {
			return nil, false
		}
		choice["message"] = encoded
		changed = true
	}
	if !changed {
		return nil, false
	}

	encoded, err := json.Marshal(choices)
	if err != nil {
		return nil, false
	}
	body["choices"] = encoded
	updated, err := json.Marshal(body)
	if err != nil {
		return nil, false
	}
	return updated, true
}

// isJSON reports whether contentType is application/json. A stream is
// text/event-stream.
func isJSON(contentType string) bool {
	mediaType, _, err := mime.ParseMediaType(contentType)
	return err == nil && mediaType == "application/json"
}

// nonEmptyJSONString returns the string v holds, or "" when v is absent, null
// or not a string.
func nonEmptyJSONString(v json.RawMessage) string {
	var s string
	if len(v) == 0 || json.Unmarshal(v, &s) != nil {
		return ""
	}
	return s
}
