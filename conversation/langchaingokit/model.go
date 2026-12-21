/*
Copyright 2025 The Dapr Authors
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
package langchaingokit

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/tmc/langchaingo/llms"

	"github.com/dapr/kit/logger"

	"github.com/dapr/components-contrib/conversation"
)

// Provider identifies the upstream LLM API so that request options can be translated
// into the wire format it expects. The zero value means no translation is applied.
type Provider string

const ProviderAnthropic Provider = "anthropic"

// LLM is a helper struct that wraps a LangChain Go model
type LLM struct {
	llms.Model
	model    string
	provider Provider
	// defaultMaxTokens is either nil or positive: SetDefaultMaxTokens is the
	// only writer and discards non-positive values, so callers do not need to
	// re-validate it.
	defaultMaxTokens *int64
	postCallOptions  []llms.CallOption
	// reasoningEffortOptions is nil unless the component opted in through
	// SetReasoningEffortOptions.
	reasoningEffortOptions ReasoningEffortOptions
	logger                 logger.Logger
}

func New(logger logger.Logger) LLM {
	return LLM{
		logger: logger,
	}
}

// SetModel sets the resolved model name that will be returned in conversation responses.
func (a *LLM) SetModel(model string) {
	a.model = model
}

func (a *LLM) GetModel() string {
	return a.model
}

// SetDefaultMaxTokens sets the component-level default cap on generated tokens.
// It is applied to every request unless the request carries its own positive
// MaxTokens, which then takes precedence (langchaingo applies call options in
// order; later wins). A request-level MaxTokens of zero or a negative value is
// treated as unset and leaves this default (if any) in effect. A non-positive
// default is discarded with a warning, leaving the component with no default.
func (a *LLM) SetDefaultMaxTokens(maxTokens *int64) {
	if maxTokens != nil && *maxTokens <= 0 {
		a.logger.Warnf("ignoring non-positive maxTokens component default %d", *maxTokens)
		maxTokens = nil
	}
	a.defaultMaxTokens = maxTokens
}

// SetPostCallOptions sets provider-specific call options appended after all
// request-derived options on every Converse call. Options that piggyback on
// CallOptions.Metadata — e.g. langchaingo's openai.WithLegacyMaxTokensField()
// — must be applied here: a request-level llms.WithMetadata(...) replaces the
// metadata map wholesale and would wipe them if they were applied first.
//
// Because these options always run last, do not pass options here that set a
// CallOptions field a request can also set (e.g. llms.WithMaxTokens,
// llms.WithTemperature): doing so silently overrides whatever the request
// specified for that field on every call. Reserve this hook for options that
// only add to CallOptions.Metadata.
func (a *LLM) SetPostCallOptions(opts ...llms.CallOption) {
	a.postCallOptions = opts
}

// capMaxTokens narrows a positive int64 max-tokens value to int without
// wrapping on 32-bit platforms, where a bare int(...) conversion of a value
// above math.MaxInt32 could silently remove or scramble the cap.
func capMaxTokens(v int64) int {
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	return int(v)
}

// SetProvider records which upstream API this model talks to so that request
// options needing a provider-specific wire format are translated correctly.
func (a *LLM) SetProvider(provider Provider) {
	a.provider = provider
}

func (a *LLM) GetProvider() Provider {
	return a.provider
}

func (a *LLM) Converse(ctx context.Context, r *conversation.Request) (res *conversation.Response, err error) {
	var baseOpts []llms.CallOption
	if a.defaultMaxTokens != nil {
		baseOpts = append(baseOpts, llms.WithMaxTokens(capMaxTokens(*a.defaultMaxTokens)))
	}
	opts := getOptionsFromRequest(r, a.provider, a.logger, baseOpts...)
	opts = append(opts, a.reasoningEffortCallOptions(r.ReasoningEffort)...)
	opts = append(opts, a.postCallOptions...)

	var messages []llms.MessageContent
	if r.Message != nil {
		// langchaingo has no field for reasoning sent back on an assistant
		// message, so it is taken out here and passed on in the context. A
		// component whose client is built with conversation.WithReasoningField
		// writes it into the request; any other drops it.
		var reasoning map[int]string
		messages, reasoning = SplitReasoning(*r.Message)
		if perAssistant := assistantReasoning(messages, reasoning); perAssistant != nil {
			ctx = conversation.ContextWithAssistantReasoning(ctx, perAssistant)
		}
	}

	resp, err := a.GenerateContent(ctx, messages, opts...)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, errors.New("LLM returned a nil response")
	}

	outputs, usage, err := a.NormalizeConverseResult(resp.Choices)
	if err != nil {
		return nil, err
	}

	// If tools were provided but the LLM returned neither content nor tool calls
	// across any choice, treat it as a retriable error rather than silently succeeding.
	if r.ToolChoice != nil && (*r.ToolChoice == "required" || *r.ToolChoice == "any") && r.Tools != nil && len(*r.Tools) > 0 {
		hasUsefulResponse := false
		for _, output := range outputs {
			for _, choice := range output.Choices {
				if choice.Message.Content != "" ||
					(choice.Message.ToolCallRequest != nil && len(*choice.Message.ToolCallRequest) > 0) {
					hasUsefulResponse = true
					break
				}
			}
			if hasUsefulResponse {
				break
			}
		}
		if !hasUsefulResponse {
			return nil, fmt.Errorf("LLM returned empty response with no tool calls despite %d tools being available", len(*r.Tools))
		}
	}

	return &conversation.Response{
		Model:   a.model,
		Outputs: outputs,
		Usage:   usage,
	}, nil
}

// NOTE: ollama does not provide a stop reason at all,
// so server side best we can do is say unknown if this is empty.
func normalizeFinishReason(stopReason string) string {
	if stopReason == "" {
		return "unknown"
	}
	return stopReason
}

func (a *LLM) NormalizeConverseResult(choices []*llms.ContentChoice) ([]conversation.Result, *conversation.Usage, error) {
	if len(choices) == 0 {
		return nil, nil, nil
	}

	// Extract usage from the first choice's GenerationInfo (all choices share the same usage)
	var usage *conversation.Usage
	if choices[0].GenerationInfo != nil {
		var err error
		usage, err = extractUsageFromLangchainGenerationInfo(choices[0].GenerationInfo)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to extract usage metrics: %v", err)
		}
	}

	outputs := make([]conversation.Result, 0, len(choices))
	for i := range choices {
		finishReason := normalizeFinishReason(choices[i].StopReason)
		choice := conversation.Choice{
			FinishReason: finishReason,
			Index:        int64(i),
		}

		if choices[i].Content != "" {
			choice.Message.Content = choices[i].Content
		}

		if choices[i].ToolCalls != nil {
			choice.Message.ToolCallRequest = &choices[i].ToolCalls
		}

		choice.Message.Reasoning = reasoningFromChoice(choices[i])

		output := conversation.Result{
			StopReason: finishReason,
			Choices:    []conversation.Choice{choice},
		}

		outputs = append(outputs, output)
	}

	return outputs, usage, nil
}

func getOptionsFromRequest(r *conversation.Request, provider Provider, logger logger.Logger, opts ...llms.CallOption) []llms.CallOption {
	if opts == nil {
		opts = make([]llms.CallOption, 0)
	}

	if r.Temperature > 0 {
		opts = append(opts, llms.WithTemperature(r.Temperature))
	}

	if r.Tools != nil {
		opts = append(opts, llms.WithTools(*r.Tools))
	}

	if r.ToolChoice != nil {
		hasTools := r.Tools != nil && len(*r.Tools) > 0
		if toolChoice := translateToolChoice(*r.ToolChoice, provider, hasTools); toolChoice != nil {
			opts = append(opts, llms.WithToolChoice(toolChoice))
		}
	}

	if r.MaxTokens != nil && *r.MaxTokens > 0 {
		opts = append(opts, llms.WithMaxTokens(capMaxTokens(*r.MaxTokens)))
	}

	if r.ResponseFormatAsJSONSchema != nil {
		structuredOutput, err := convertToStructuredOutputDefinition(r.ResponseFormatAsJSONSchema)
		if err != nil {
			logger.Warnf("failed to convert response format to structured output, will continue without structured output: %v", err)
		} else {
			opts = append(opts, llms.WithStructuredOutput(structuredOutput))
		}
		// Note: WithJSONMode() is not needed when using WithStructuredOutput,
		// as structured output already returns JSON so do NOT add that here in this block!
	}

	// NOTE: we can add these in future! There are others...
	// llms.WithThinkingMode()
	// llms.WithCacheControl()
	// llms.WithMaxLength()
	// llms.WithMinLength()

	// Handle prompt cache retention for OpenAI's extended prompt caching feature
	if r.PromptCacheRetention != nil {
		if r.Metadata == nil {
			r.Metadata = make(map[string]string)
		}
		// OpenAI expects this as a top-level parameter, but we are forced to pass it via metadata,
		// and langchaingo should forward it to the OpenAI client.
		// NOTE: This is absolutely a complete hack that I guarantee you does work.
		// In langchain there is a llms.WithPromptCaching(true) option that is incompatible with Openai yielding an err bc then it tries to use a bool instead of a string,
		// because openai expects this to be a time duration string but used with langchain with their llms.WithPromptCachine(true) does not translate properly.
		// When Langchain fixes this then we can update accordingly :)
		const metadataPromptCacheKey = "prompt_cache_retention"
		r.Metadata[metadataPromptCacheKey] = r.PromptCacheRetention.String()
	}

	// Openai accepts this as map[string]string but langchain expects map[string]any,
	// so we go with openai for our type opinion here, and therefore I convert accordingly.
	if r.Metadata != nil {
		opts = append(opts, llms.WithMetadata(stringMapToAny(r.Metadata)))
	}

	return opts
}

func stringMapToAny(m map[string]string) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
