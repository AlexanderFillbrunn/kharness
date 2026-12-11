package agent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	openai "github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/shared"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// OpenAIChat is an LLM backed by the official openai-go SDK, speaking Chat
// Completions. It is self-contained: nothing in it depends on the Responses
// implementation, so the two can be used and removed independently. The zero
// value is not usable; build one with NewOpenAIChat.
type OpenAIChat struct {
	Model string

	conn         *openAIConn
	media        common.MediaStore
	taskRole     string
	capabilities Capabilities
}

// NewOpenAIChat returns a Chat Completions client for one model. The media
// store is required: every client is built for one run, and that run's session
// store is what the encoder resolves media references through.
func NewOpenAIChat(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *OpenAIChat {
	if media == nil {
		panic("NewOpenAIChat: a model client needs a media store")
	}
	llm := &OpenAIChat{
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

var _ LLM = (*OpenAIChat)(nil)

// Capabilities returns the client's effective capability set: the wire baseline merged
// with the API's and the model's declared capabilities at construction.
func (o *OpenAIChat) Capabilities() Capabilities { return o.capabilities }

// BaseURL returns the API root the client is pointed at, empty where the SDK
// default applies.
func (o *OpenAIChat) BaseURL() string { return o.conn.baseURL }

// SetBaseURL points the client at a different API root.
func (o *OpenAIChat) SetBaseURL(url string) { o.conn.setBaseURL(url) }

// SetHTTPClient supplies the HTTP client the SDK uses for requests.
func (o *OpenAIChat) SetHTTPClient(client *http.Client) { o.conn.httpClient = client }

// SetCapabilities sets capability defaults of the client.
func (o *OpenAIChat) SetCapabilities(caps Capabilities) {
	o.capabilities = o.capabilities.Or(caps)
}

// SetTaskRole carries task-opened arc openings under the named role.
func (o *OpenAIChat) SetTaskRole(role string) { o.taskRole = role }

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (o *OpenAIChat) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return o.streamChat(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (o *OpenAIChat) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return o.callChat(ctx, t, opts)
}

func (o *OpenAIChat) callChat(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}
	messages, err := o.encoder().encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return nil, err
	}
	tools := encodeChatTools(opts.Tools, o.capabilities)
	if err != nil {
		return nil, err
	}
	params := openai.ChatCompletionNewParams{
		Model:    shared.ChatModel(o.Model),
		Messages: messages,
	}
	if len(tools) > 0 {
		params.Tools = tools
	}
	completion, err := o.conn.client.Chat.Completions.New(ctx, params)
	if err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	return lengthStop(chatResponse(completion, o.Model), string(completion.Choices[0].FinishReason))
}

func (o *OpenAIChat) streamChat(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}
	messages, err := o.encoder().encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return nil, err
	}
	tools := encodeChatTools(opts.Tools, o.capabilities)
	if err != nil {
		return nil, err
	}
	params := openai.ChatCompletionNewParams{
		Model:         shared.ChatModel(o.Model),
		Messages:      messages,
		StreamOptions: openai.ChatCompletionStreamOptionsParam{IncludeUsage: openai.Bool(true)},
	}
	if len(tools) > 0 {
		params.Tools = tools
	}
	stream := o.conn.client.Chat.Completions.NewStreaming(ctx, params)
	defer stream.Close()

	reply := &LLMResponse{ModelID: o.Model}
	calls := map[int]*LLMToolCall{}
	rawArgs := map[int]string{}
	var order []int
	tokCounter := 0
	for stream.Next() {
		chunk := stream.Current()
		if chunk.ID != "" {
			vendorID := chunk.ID
			reply.VendorID = &vendorID
		}
		if chunk.Model != "" {
			reply.ModelID = string(chunk.Model)
		}
		if usage := completionUsage(chunk.Usage); usage != nil {
			reply.Usage = usage
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		choice := chunk.Choices[0]
		if choice.FinishReason != "" {
			reply.StopReason = string(choice.FinishReason)
		}
		if choice.Delta.Content != "" {
			reply.Content += choice.Delta.Content
			tokSink.Consume(ctx, Token{Content: choice.Delta.Content, Seq: tokCounter})
			tokCounter++
		}
		for _, delta := range choice.Delta.ToolCalls {
			index := int(delta.Index)
			call, ok := calls[index]
			if !ok {
				call = &LLMToolCall{}
				calls[index] = call
				order = append(order, index)
			}
			if delta.ID != "" {
				call.VendorID = delta.ID
			}
			if delta.Function.Name != "" {
				call.ToolName = delta.Function.Name
			}
			rawArgs[index] += delta.Function.Arguments
		}
	}
	if err := stream.Err(); err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	for _, index := range order {
		call := calls[index]
		call.Args = decodeArguments(rawArgs[index])
		reply.ToolCalls = append(reply.ToolCalls, *call)
	}
	return lengthStop(reply, reply.StopReason)
}

// completionUsage maps the SDK's chat usage to the recorded usage; an empty
// usage object means no report, not a zero cost.
func completionUsage(u openai.CompletionUsage) *events.TokenUsage {
	if u.PromptTokens == 0 && u.CompletionTokens == 0 {
		return nil
	}
	return &events.TokenUsage{
		Input:       int(u.PromptTokens),
		CachedInput: int(u.PromptTokensDetails.CachedTokens),
		Output:      int(u.CompletionTokens),
	}
}

// chatResponse turns an SDK chat completion into the reply the agent records.
func chatResponse(completion *openai.ChatCompletion, fallbackModel string) *LLMResponse {
	response := &LLMResponse{ModelID: string(completion.Model), Usage: completionUsage(completion.Usage)}
	if response.ModelID == "" {
		response.ModelID = fallbackModel
	}
	if completion.ID != "" {
		response.VendorID = &completion.ID
	}
	if len(completion.Choices) > 0 {
		choice := completion.Choices[0]
		response.Content = choice.Message.Content
		response.StopReason = string(choice.FinishReason)
		for _, call := range choice.Message.ToolCalls {
			response.ToolCalls = append(response.ToolCalls, LLMToolCall{
				VendorID: call.ID,
				ToolName: call.Function.Name,
				Args:     decodeArguments(call.Function.Arguments),
			})
		}
	}
	return response
}

// CompactTranscript asks the Chat Completions compaction endpoint to compact
// the transcript itself: the transcript is sent as messages and the
// endpoint's text answer is the summary.
func (o *OpenAIChat) CompactTranscript(ctx context.Context, t history.ModelTranscript) (*LLMResponse, error) {
	messages, err := chatEncoder{vendorIDs: vendorToolCallIDs(&t), media: o.media, caps: o.capabilities, noteRole: openAIRoleDeveloper, taskRole: o.taskRole}.encodeTranscript(ctx, &t, "")
	if err != nil {
		return nil, err
	}
	payload, err := o.conn.postRaw(ctx, "/compactions", map[string]any{
		"model":    o.Model,
		"messages": messages,
	})
	if err != nil {
		return nil, err
	}
	var completion openai.ChatCompletion
	if err := json.Unmarshal(payload, &completion); err != nil {
		return nil, fmt.Errorf("decode compactions reply: %w", err)
	}
	finishReason := ""
	if len(completion.Choices) > 0 {
		finishReason = string(completion.Choices[0].FinishReason)
	}
	return lengthStop(chatResponse(&completion, o.Model), finishReason)
}

// encoder returns the per-request encoder for this client.
func (o *OpenAIChat) encoder() chatEncoder {
	return chatEncoder{vendorIDs: nil, media: o.media, caps: o.capabilities, noteRole: openAIRoleDeveloper, taskRole: o.taskRole}
}

// chatEncoder renders a ModelTranscript directly as Chat Completions message
// params. It decides how the transcript is carried, never what the model is
// told.
type chatEncoder struct {
	// vendorIDs maps a tool call's log ID to the identifier the provider
	// issued for it.
	vendorIDs map[string]string

	// media resolves media references in content parts to bytes, as data
	// URLs. Nil means media parts are rendered as text placeholders, which is
	// what a summarizer wants; the run path always supplies a store.
	media common.MediaStore

	// caps is the effective capabilities of the model being encoded. A model
	// without media support gets every media part as a text placeholder.
	caps Capabilities

	// noteRole is where a note is carried. Every note in one request uses the
	// same role, so the role is a stable signal of provenance.
	noteRole string

	// taskRole is where the opening message of a task-opened arc is carried.
	// Empty means user, which every provider accepts.
	taskRole string
}

// encodeTranscript renders a transcript as the messages of one request. The
// system prompt is prepended. Notes are not, since a note belongs at the
// position it was raised.
func (e chatEncoder) encodeTranscript(ctx context.Context, transcript *history.ModelTranscript, systemPrompt string) ([]openai.ChatCompletionMessageParamUnion, error) {
	e.vendorIDs = vendorToolCallIDs(transcript)
	messages := make([]openai.ChatCompletionMessageParamUnion, 0, len(transcript.Messages)+1)
	if systemPrompt != "" {
		messages = append(messages, openai.ChatCompletionMessageParamUnion{
			OfSystem: &openai.ChatCompletionSystemMessageParam{
				Content: openai.ChatCompletionSystemMessageParamContentUnion{OfString: openai.String(systemPrompt)},
			},
		})
	}
	for _, message := range transcript.Messages {
		encoded, err := e.encodeMessage(ctx, message)
		if err != nil {
			return nil, err
		}
		messages = append(messages, encoded...)
	}
	return messages, nil
}

// encodeMessage renders one transcript message.
func (e chatEncoder) encodeMessage(ctx context.Context, message history.ModelMessage) ([]openai.ChatCompletionMessageParamUnion, error) {
	switch m := message.(type) {
	case history.ModelTextMessage:
		role := openAIRoleUser
		switch m.Role() {
		case history.ModelRoleInstruction:
			role = openAIRoleSystem
		case history.ModelRoleTask:
			if e.taskRole != "" {
				role = e.taskRole
			}
		}
		encoded, err := e.encodeTextMessage(ctx, role, m.Parts)
		if err != nil {
			return nil, err
		}
		return []openai.ChatCompletionMessageParamUnion{encoded}, nil

	case history.ModelNoteMessage:
		encoded, err := e.encodeTextMessage(ctx, e.noteRole, events.TextContent(m.Content))
		if err != nil {
			return nil, err
		}
		return []openai.ChatCompletionMessageParamUnion{encoded}, nil

	case history.ModelAssistantMessage:
		return e.encodeAssistant(m)

	case history.ModelToolMessage:
		// A tool result carries text only: the wire has no media part for the
		// tool role, so media degrades to a placeholder via PartsText.
		text := events.PartsText(m.Parts)
		return []openai.ChatCompletionMessageParamUnion{{
			OfTool: &openai.ChatCompletionToolMessageParam{
				Content:    openai.ChatCompletionToolMessageParamContentUnion{OfString: openai.String(text)},
				ToolCallID: openAIToolCallID(e.vendorIDs, m.ToolCallID),
			},
		}}, nil
	}
	return nil, fmt.Errorf("cannot encode model message of type %T", message)
}

// encodeTextMessage renders a text message under the given role: a plain string
// where no part carries media the model supports, a content array where the
// message does. System and developer messages carry text only.
func (e chatEncoder) encodeTextMessage(ctx context.Context, role string, parts []events.ContentPart) (openai.ChatCompletionMessageParamUnion, error) {
	stringContent := openai.ChatCompletionSystemMessageParamContentUnion{OfString: openai.String(events.PartsText(parts))}
	switch role {
	case openAIRoleSystem:
		return openai.ChatCompletionMessageParamUnion{OfSystem: &openai.ChatCompletionSystemMessageParam{Content: stringContent}}, nil
	case openAIRoleDeveloper:
		return openai.ChatCompletionMessageParamUnion{OfDeveloper: &openai.ChatCompletionDeveloperMessageParam{
			Content: openai.ChatCompletionDeveloperMessageParamContentUnion{OfString: openai.String(events.PartsText(parts))},
		}}, nil
	}
	if !openAIHasSupportedMedia(parts, e.caps) {
		return openai.ChatCompletionMessageParamUnion{OfUser: &openai.ChatCompletionUserMessageParam{
			Content: openai.ChatCompletionUserMessageParamContentUnion{OfString: openai.String(events.PartsText(parts))},
		}}, nil
	}
	encoded := make([]openai.ChatCompletionContentPartUnionParam, 0, len(parts))
	for _, part := range parts {
		cpart, err := e.encodeContentPart(ctx, part)
		if err != nil {
			return openai.ChatCompletionMessageParamUnion{}, err
		}
		encoded = append(encoded, cpart)
	}
	return openai.ChatCompletionMessageParamUnion{OfUser: &openai.ChatCompletionUserMessageParam{
		Content: openai.ChatCompletionUserMessageParamContentUnion{OfArrayOfContentParts: encoded},
	}}, nil
}

// encodeContentPart renders one content part: text, an image as an image_url
// data URL, audio as input_audio; with no store, or where the mime has no
// part, a text placeholder.
func (e chatEncoder) encodeContentPart(ctx context.Context, part events.ContentPart) (openai.ChatCompletionContentPartUnionParam, error) {
	if part.Media == nil {
		return openai.ChatCompletionContentPartUnionParam{OfText: &openai.ChatCompletionContentPartTextParam{Type: "text", Text: part.Text}}, nil
	}
	if e.media == nil {
		return openai.ChatCompletionContentPartUnionParam{OfText: &openai.ChatCompletionContentPartTextParam{Type: "text", Text: openAIMediaPlaceholder(part.Media.Mime, part.Media.Key)}}, nil
	}
	data, mime, err := openAIResolveMedia(ctx, e.media, part)
	if err != nil {
		return openai.ChatCompletionContentPartUnionParam{}, err
	}
	switch {
	case strings.HasPrefix(mime, "image/"):
		return openai.ChatCompletionContentPartUnionParam{OfImageURL: &openai.ChatCompletionContentPartImageParam{
			Type:     "image_url",
			ImageURL: openai.ChatCompletionContentPartImageImageURLParam{URL: "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(data)},
		}}, nil
	case strings.HasPrefix(mime, "audio/"):
		return openai.ChatCompletionContentPartUnionParam{OfInputAudio: &openai.ChatCompletionContentPartInputAudioParam{
			Type:       "input_audio",
			InputAudio: openai.ChatCompletionContentPartInputAudioInputAudioParam{Data: base64.StdEncoding.EncodeToString(data), Format: strings.TrimPrefix(mime, "audio/")},
		}}, nil
	default:
		return openai.ChatCompletionContentPartUnionParam{OfText: &openai.ChatCompletionContentPartTextParam{Type: "text", Text: openAIMediaPlaceholder(mime, part.Media.Key)}}, nil
	}
}

func (e chatEncoder) encodeAssistant(message history.ModelAssistantMessage) ([]openai.ChatCompletionMessageParamUnion, error) {
	assistant := &openai.ChatCompletionAssistantMessageParam{}
	if message.Content != "" {
		assistant.Content = openai.ChatCompletionAssistantMessageParamContentUnion{OfString: openai.String(message.Content)}
	}
	for _, call := range message.ToolCalls {
		args, err := json.Marshal(call.Args)
		if err != nil {
			return nil, fmt.Errorf("encode arguments of tool call %s: %w", call.ID, err)
		}
		assistant.ToolCalls = append(assistant.ToolCalls, openai.ChatCompletionMessageToolCallUnionParam{
			OfFunction: &openai.ChatCompletionMessageFunctionToolCallParam{
				ID: openAIToolCallID(e.vendorIDs, call.ID),
				Function: openai.ChatCompletionMessageFunctionToolCallFunctionParam{
					Name:      call.Name,
					Arguments: string(args),
				},
			},
		})
	}
	return []openai.ChatCompletionMessageParamUnion{{OfAssistant: assistant}}, nil
}

// encodeChatTools renders the registry as the request's tools array, in the
// order splitRequestTools produces for prefix-cache stability.
func encodeChatTools(set ToolSet, caps Capabilities) []openai.ChatCompletionToolUnionParam {
	topLevel, deferred := splitRequestTools(set, caps)
	tools := append(topLevel, deferred...)
	out := make([]openai.ChatCompletionToolUnionParam, 0, len(tools))
	for _, tool := range tools {
		out = append(out, openai.ChatCompletionToolUnionParam{OfFunction: &openai.ChatCompletionFunctionToolParam{
			Type: "function",
			Function: shared.FunctionDefinitionParam{
				Name:        tool.Name,
				Description: openai.String(tool.Description),
				Parameters:  shared.FunctionParameters(openAISchemaMap(tool.InputSchema)),
			},
		}})
	}
	return out
}
