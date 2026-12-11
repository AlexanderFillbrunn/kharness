package agent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	openai "github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/responses"
	"github.com/openai/openai-go/v3/shared"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// This file is the Responses API implementation, self-contained: the client
// type, its request items and its streamed events. Nothing here depends on the
// Chat Completions implementation in openai_chat.go, so the two can be used and
// removed independently. The Responses API carries the conversation as a flat
// `input` list of items — messages, function_call and function_call_output —
// instead of a messages array with per-call tool messages.

// OpenAIResponses is an LLM backed by the official openai-go SDK, speaking the
// Responses API. The zero value is not usable; build one with
// NewOpenAIResponses.
type OpenAIResponses struct {
	Model string

	conn         *openAIConn
	media        common.MediaStore
	taskRole     string
	capabilities Capabilities
}

// NewOpenAIResponses returns a Responses API client for one model. The media
// store is required: every client is built for one run, and that run's session
// store is what the encoder resolves media references through.
func NewOpenAIResponses(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *OpenAIResponses {
	if media == nil {
		panic("NewOpenAIResponses: a model client needs a media store")
	}
	llm := &OpenAIResponses{
		Model:        model,
		conn:         newOpenAIConn(apiKey, http.DefaultClient),
		media:        media,
		capabilities: Capabilities{Tools: new(true)},
	}
	for _, opt := range opts {
		opt(llm)
	}
	llm.conn.build()
	return llm
}

var _ LLM = (*OpenAIResponses)(nil)

// Capabilities returns the client's effective capability set: the wire baseline merged
// with the API's and the model's declared capabilities at construction.
func (o *OpenAIResponses) Capabilities() Capabilities { return o.capabilities }

// BaseURL returns the API root the client is pointed at, empty where the SDK
// default applies.
func (o *OpenAIResponses) BaseURL() string { return o.conn.baseURL }

// SetBaseURL points the client at a different API root.
func (o *OpenAIResponses) SetBaseURL(url string) { o.conn.setBaseURL(url) }

// SetHTTPClient supplies the HTTP client the SDK uses for requests.
func (o *OpenAIResponses) SetHTTPClient(client *http.Client) { o.conn.httpClient = client }

// SetCapabilities sets capability defaults of the client.
func (o *OpenAIResponses) SetCapabilities(caps Capabilities) {
	o.capabilities = o.capabilities.Or(caps)
}

// SetTaskRole carries task-opened arc openings under the named role.
func (o *OpenAIResponses) SetTaskRole(role string) { o.taskRole = role }

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (o *OpenAIResponses) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return o.streamResponses(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (o *OpenAIResponses) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return o.callResponses(ctx, t, opts)
}

func (o *OpenAIResponses) responsesParams(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (responses.ResponseNewParams, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}
	input, err := o.encodeTranscript(ctx, t, opts.SystemPrompt, opts.Tools)
	if err != nil {
		return responses.ResponseNewParams{}, err
	}
	params := responses.ResponseNewParams{
		Model: shared.ResponsesModel(o.Model),
		Input: responses.ResponseNewParamsInputUnion{OfInputItemList: input},
	}
	if tools := o.encodeTools(opts.Tools); len(tools) > 0 {
		params.Tools = tools
	}
	return params, nil
}

func (o *OpenAIResponses) callResponses(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	params, err := o.responsesParams(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	reply, err := o.conn.client.Responses.New(ctx, params)
	if err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	return lengthStop(responsesReplyResponse(reply, o.Model), responsesFinish(reply.Status))
}

func (o *OpenAIResponses) streamResponses(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	params, err := o.responsesParams(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	stream := o.conn.client.Responses.NewStreaming(ctx, params)
	defer stream.Close()

	reply := &LLMResponse{}
	status := responses.ResponseStatus("")
	tokCounter := 0
	for stream.Next() {
		event := stream.Current()
		switch event.Type {
		case "response.output_text.delta":
			reply.Content += event.Delta
			tokSink.Consume(ctx, Token{Content: event.Delta, Seq: tokCounter})
			tokCounter++
		case "response.output_item.added":
			if event.Item.Type == "function_call" {
				call := event.Item.AsFunctionCall()
				reply.ToolCalls = append(reply.ToolCalls, LLMToolCall{
					VendorID: call.CallID,
					ToolName: call.Name,
					Args:     decodeArguments(call.Arguments),
				})
			}
		case "response.completed":
			status = event.Response.Status
			final := responsesReplyResponse(&event.Response, o.Model)
			if final.ModelID != "" {
				reply.ModelID = final.ModelID
			}
			if final.VendorID != nil {
				reply.VendorID = final.VendorID
			}
			reply.StopReason = final.StopReason
			reply.Usage = final.Usage
			if len(final.ToolCalls) > 0 {
				reply.ToolCalls = final.ToolCalls
			}
		}
	}
	if err := stream.Err(); err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	if reply.ModelID == "" {
		reply.ModelID = o.Model
	}
	return lengthStop(reply, responsesFinish(status))
}

// responsesFinish maps the Responses API status to the stop reason the agent
// records: completed is a normal stop, incomplete is a length stop.
func responsesFinish(status responses.ResponseStatus) string {
	switch status {
	case responses.ResponseStatusCompleted:
		return "stop"
	case responses.ResponseStatusIncomplete:
		return "length"
	default:
		return string(status)
	}
}

// responsesReplyResponse turns a non-streamed SDK reply into the reply the
// agent records.
func responsesReplyResponse(reply *responses.Response, fallbackModel string) *LLMResponse {
	response := &LLMResponse{ModelID: string(reply.Model), StopReason: responsesFinish(reply.Status)}
	if response.ModelID == "" {
		response.ModelID = fallbackModel
	}
	if reply.ID != "" {
		response.VendorID = &reply.ID
	}
	if reply.Usage.InputTokens != 0 || reply.Usage.OutputTokens != 0 {
		response.Usage = &events.TokenUsage{
			Input:       int(reply.Usage.InputTokens),
			CachedInput: int(reply.Usage.InputTokensDetails.CachedTokens),
			Output:      int(reply.Usage.OutputTokens),
		}
	}
	for _, item := range reply.Output {
		switch item.Type {
		case "message":
			message := item.AsMessage()
			for _, part := range message.Content {
				if text := part.AsOutputText(); text.Text != "" {
					response.Content += text.Text
				}
			}
		case "function_call":
			call := item.AsFunctionCall()
			response.ToolCalls = append(response.ToolCalls, LLMToolCall{
				VendorID: call.CallID,
				ToolName: call.Name,
				Args:     decodeArguments(call.Arguments),
			})
		}
	}
	return response
}

// CompactTranscript asks the Responses compaction endpoint to compact the
// transcript: the transcript goes as the flat input list the Responses API
// uses, and the reply is read like any other Responses reply.
func (o *OpenAIResponses) CompactTranscript(ctx context.Context, t history.ModelTranscript) (*LLMResponse, error) {
	input, err := o.encodeTranscript(ctx, &t, "", nil)
	if err != nil {
		return nil, err
	}
	payload, err := o.conn.postRaw(ctx, "/responses/compact", map[string]any{
		"model": o.Model,
		"input": input,
	})
	if err != nil {
		return nil, err
	}
	var reply responses.Response
	if err := json.Unmarshal(payload, &reply); err != nil {
		return nil, fmt.Errorf("decode compact reply: %w", err)
	}
	return lengthStop(responsesReplyResponse(&reply, o.Model), responsesFinish(reply.Status))
}

// encodeTranscript renders a transcript as the Responses API's flat input
// item list of one request, in the SDK's parameter types. The system prompt is
// prepended as a system message. Notes are not, since a note belongs at the
// position it was raised. It decides how the transcript is carried, never what
// the model is told.
func (o *OpenAIResponses) encodeTranscript(ctx context.Context, transcript *history.ModelTranscript, systemPrompt string, set ToolSet) (responses.ResponseInputParam, error) {
	vendorIDs := vendorToolCallIDs(transcript)
	input := make(responses.ResponseInputParam, 0, len(transcript.Messages)+1)
	if systemPrompt != "" {
		input = append(input, o.messageItem(responses.EasyInputMessageRoleSystem, systemPrompt))
	}
	for _, message := range transcript.Messages {
		items, err := encodeResponsesMessage(ctx, o, vendorIDs, set, message)
		if err != nil {
			return nil, err
		}
		input = append(input, items...)
	}
	return input, nil
}

// encodeResponsesMessage renders one transcript message: a text message becomes
// one message item, an assistant message becomes a message item plus one
// function_call item per call, a tool result becomes a function_call_output
// item addressed by call_id, and an activation becomes an additional_tools
// item at this position.
func encodeResponsesMessage(ctx context.Context, o *OpenAIResponses, vendorIDs map[string]string, set ToolSet, message history.ModelMessage) ([]responses.ResponseInputItemUnionParam, error) {
	switch m := message.(type) {
	case history.ModelTextMessage:
		role := responses.EasyInputMessageRoleUser
		switch m.Role() {
		case history.ModelRoleInstruction:
			role = responses.EasyInputMessageRoleSystem
		case history.ModelRoleTask:
			if o.taskRole != "" {
				role = responses.EasyInputMessageRole(o.taskRole)
			}
		}
		item, err := o.encodeTextItem(ctx, role, m.Parts)
		if err != nil {
			return nil, err
		}
		return []responses.ResponseInputItemUnionParam{item}, nil

	case history.ModelNoteMessage:
		return []responses.ResponseInputItemUnionParam{o.messageItem(responses.EasyInputMessageRole(openAIRoleDeveloper), m.Content)}, nil

	case history.ModelAssistantMessage:
		var items []responses.ResponseInputItemUnionParam
		if m.Content != "" {
			items = append(items, o.messageItem(responses.EasyInputMessageRoleAssistant, m.Content))
		}
		for _, call := range m.ToolCalls {
			args, err := json.Marshal(call.Args)
			if err != nil {
				return nil, fmt.Errorf("encode arguments of tool call %s: %w", call.ID, err)
			}
			items = append(items, responses.ResponseInputItemUnionParam{OfFunctionCall: &responses.ResponseFunctionToolCallParam{
				CallID:    openAIToolCallID(vendorIDs, call.ID),
				Name:      call.Name,
				Arguments: string(args),
			}})
		}
		return items, nil

	case history.ModelAdditionalToolsMessage:
		// A deferred-tool activation becomes an additional_tools item at this
		// position in the input, so the prefix before it stays stable for the
		// provider's cache.
		if item := additionalToolsItem(o, set, m.ToolNames); item != nil {
			return []responses.ResponseInputItemUnionParam{*item}, nil
		}
		return nil, nil

	case history.ModelRemovedToolsMessage:
		// The wire has no removal item; tools once offered stay in the
		// conversation. The active set for single-array providers is derived
		// from the transcript's activations minus withdrawals.
		return nil, nil

	case history.ModelToolMessage:
		// A tool result carries text only: the wire has no media part for a
		// function_call_output, so media degrades to a placeholder via
		// PartsText.
		return []responses.ResponseInputItemUnionParam{{OfFunctionCallOutput: &responses.ResponseInputItemFunctionCallOutputParam{
			CallID: openai.String(openAIToolCallID(vendorIDs, m.ToolCallID)),
			Output: responses.ResponseInputItemFunctionCallOutputOutputUnionParam{OfString: openai.String(events.PartsText(m.Parts))},
		}}}, nil
	}
	return nil, fmt.Errorf("cannot encode model message of type %T", message)
}

// messageItem renders a plain text message as one input item.
func (o *OpenAIResponses) messageItem(role responses.EasyInputMessageRole, text string) responses.ResponseInputItemUnionParam {
	return responses.ResponseInputItemUnionParam{OfMessage: &responses.EasyInputMessageParam{
		Role:    role,
		Content: responses.EasyInputMessageContentUnionParam{OfString: openai.String(text)},
	}}
}

// encodeTextItem renders a message whose parts may carry media: a plain string
// where no part carries media the model supports, a content list where it does.
// Images go as input_image data URLs; the input wire has no audio part, so
// audio degrades to a text placeholder.
func (o *OpenAIResponses) encodeTextItem(ctx context.Context, role responses.EasyInputMessageRole, parts []events.ContentPart) (responses.ResponseInputItemUnionParam, error) {
	if !openAIHasSupportedMedia(parts, o.capabilities) {
		return o.messageItem(role, events.PartsText(parts)), nil
	}
	content := make(responses.ResponseInputMessageContentListParam, 0, len(parts))
	for _, part := range parts {
		if part.Media == nil {
			content = append(content, responses.ResponseInputContentUnionParam{OfInputText: &responses.ResponseInputTextParam{Text: part.Text}})
			continue
		}
		data, mime, err := openAIResolveMedia(ctx, o.media, part)
		if err != nil {
			return responses.ResponseInputItemUnionParam{}, err
		}
		if strings.HasPrefix(mime, "image/") {
			content = append(content, responses.ResponseInputContentUnionParam{OfInputImage: &responses.ResponseInputImageParam{
				ImageURL: openai.String("data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(data)),
			}})
			continue
		}
		content = append(content, responses.ResponseInputContentUnionParam{OfInputText: &responses.ResponseInputTextParam{Text: openAIMediaPlaceholder(mime, part.Media.Key)}})
	}
	return responses.ResponseInputItemUnionParam{OfMessage: &responses.EasyInputMessageParam{
		Role:    role,
		Content: responses.EasyInputMessageContentUnionParam{OfInputItemContentList: content},
	}}, nil
}

// additionalToolsItem resolves an activation's tool names against the
// request's tool set and renders them as an additional_tools input item. With
// no tool set (compaction), or where the model's capabilities name no native
// channel, there is nothing to transcribe here.
func additionalToolsItem(o *OpenAIResponses, set ToolSet, names []string) *responses.ResponseInputItemUnionParam {
	if set == nil || !o.capabilities.SupportsAdditionalTools() {
		return nil
	}
	var defs []*mcp.Tool
	for _, tool := range set.All() {
		for _, name := range names {
			if tool.Name == name {
				defs = append(defs, tool)
			}
		}
	}
	if len(defs) == 0 {
		return nil
	}
	return &responses.ResponseInputItemUnionParam{OfAdditionalTools: &responses.ResponseInputItemAdditionalToolsParam{
		Tools: encodeResponseToolList(defs),
	}}
}

// encodeTools renders the registry as the request's top-level tools array
// plus, where the model's capabilities name the Responses API's native channel,
// an additional_tools input item carrying the activated deferred tools — so
// the top-level array's prefix stays byte-identical across activations, which
// is what the provider's prefix cache keys on. Without the channel, the
// activated tools are appended to the top-level array.
func (o *OpenAIResponses) encodeTools(set ToolSet) []responses.ToolUnionParam {
	topLevel, deferred := splitRequestTools(set, o.capabilities)
	if o.capabilities.SupportsAdditionalTools() {
		// Activated deferred tools are transcribed as additional_tools input
		// items at their activation positions; the top-level array stays
		// prefix-stable.
		return encodeResponseToolList(topLevel)
	}
	return encodeResponseToolList(append(topLevel, deferred...))
}

// encodeResponseToolList renders one tool list in the Responses wire format.
func encodeResponseToolList(tools []*mcp.Tool) []responses.ToolUnionParam {
	out := make([]responses.ToolUnionParam, 0, len(tools))
	for _, tool := range tools {
		out = append(out, responses.ToolUnionParam{OfFunction: &responses.FunctionToolParam{
			Type:        "function",
			Name:        tool.Name,
			Description: openai.String(tool.Description),
			Parameters:  openAISchemaMap(tool.InputSchema),
		}})
	}
	return out
}
