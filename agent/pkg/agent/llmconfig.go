package agent

import (
	"fmt"
	"net/http"
	"strings"
)

// LLMClientConfig is the set of knobs every LLM implementation shares, so one
// option list configures any of them: where the endpoint is, which HTTP client
// runs the requests, and the capability defaults of the endpoint. Each client
// (OpenAISDK, AnthropicSDK, GeminiSDK) implements it; an option applies itself
// through the interface and never reaches into a concrete type.
type LLMClientConfig interface {
	SetBaseURL(url string)
	SetHTTPClient(client *http.Client)
	SetCapabilities(caps Capabilities)
	// SetTaskRole carries the opening message of a task-opened arc under an
	// operator role. Providers without one keep `user`, which every provider
	// accepts.
	SetTaskRole(role string)
	// SetAPI selects the wire protocol where a source offers more than one;
	// providers with a single protocol ignore it.
	SetAPI(api API)
}

// LLMClientOption configures any LLM client through LLMClientConfig.
type LLMClientOption func(LLMClientConfig)

// WithBaseURL points the client at a different API root, e.g. an
// OpenAI-compatible local endpoint. Without it the SDK's own default endpoint
// applies.
func WithBaseURL(url string) LLMClientOption {
	return func(c LLMClientConfig) { c.SetBaseURL(strings.TrimSuffix(url, "/")) }
}

// WithHTTPClient supplies the HTTP client the SDK uses for requests, which is
// where timeouts and transport-level instrumentation belong.
func WithHTTPClient(client *http.Client) LLMClientOption {
	return func(c LLMClientConfig) { c.SetHTTPClient(client) }
}

// WithCapabilities sets capability defaults of the client for an endpoint that
// differs from the API's baseline. The model's declared capabilities override
// these per field.
func WithCapabilities(caps Capabilities) LLMClientOption {
	return func(c LLMClientConfig) { c.SetCapabilities(caps) }
}

// WithAPI selects the wire protocol where the source offers more than one
// (OpenAI: chat completions vs the Responses API). Providers with a single
// protocol ignore it.
func WithAPI(api API) LLMClientOption {
	return func(c LLMClientConfig) { c.SetAPI(api) }
}

// WithTaskRole carries the opening message of a task-opened arc under the named
// role rather than `user`, for providers with an operator role such as
// `developer`. The role must be one the provider accepts; anything else panics
// here rather than at request time.
func WithTaskRole(role string) LLMClientOption {
	return func(c LLMClientConfig) {
		switch role {
		case openAIRoleUser, openAIRoleDeveloper, openAIRoleSystem:
			c.SetTaskRole(role)
		default:
			panic(fmt.Sprintf("not an OpenAI message role: %q", role))
		}
	}
}
