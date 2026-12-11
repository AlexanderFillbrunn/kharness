package agent

import (
	"context"
	"encoding/base64"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

func TestEncoderResolvesMediaPartsThroughTheSessionStore(t *testing.T) {
	ctx := context.Background()
	sessionMedia := inmeminfra.NewMemMediaStore()
	key, err := sessionMedia.Put(ctx, []byte("png-bytes"), "image/png")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	transcript := &history.ModelTranscript{Messages: []history.ModelMessage{
		history.ModelTextMessage{
			MessageRole: history.ModelRoleUser,
			Parts: []events.ContentPart{
				{Text: "what is this?"},
				{Media: &events.MediaRef{Key: key, Mime: "image/png"}},
			},
		},
	}}
	enc := encoder{vendorIDs: map[string]string{}, noteRole: openAIRoleDeveloper, taskRole: openAIRoleUser, media: sessionMedia, caps: Capabilities{Media: new(true)}}
	messages, err := enc.encodeTranscript(ctx, transcript, "system")
	if err != nil {
		t.Fatalf("encodeTranscript: %v", err)
	}
	if len(messages) != 2 {
		t.Fatalf("got %d messages, want system plus user", len(messages))
	}
	parts, ok := messages[1].Content.([]openAIContentPart)
	if !ok {
		t.Fatalf("user content is %T, want a part array", messages[1].Content)
	}
	if len(parts) != 2 || parts[0].Type != "text" || parts[0].Text != "what is this?" {
		t.Errorf("parts = %+v, want a text part first", parts)
	}
	want := "data:image/png;base64," + base64.StdEncoding.EncodeToString([]byte("png-bytes"))
	if parts[1].Type != "image_url" || parts[1].ImageURL == nil || parts[1].ImageURL.URL != want {
		t.Errorf("media part = %+v, want image_url %s", parts[1], want)
	}
}

func TestEncoderWithoutStoreRendersMediaAsPlaceholder(t *testing.T) {
	transcript := &history.ModelTranscript{Messages: []history.ModelMessage{
		history.ModelTextMessage{
			MessageRole: history.ModelRoleUser,
			Parts: []events.ContentPart{
				{Text: "hi"},
				{Media: &events.MediaRef{Key: "k1", Mime: "image/png"}},
			},
		},
	}}
	enc := encoder{vendorIDs: map[string]string{}, caps: Capabilities{Media: new(true)}}
	messages, err := enc.encodeTranscript(context.Background(), transcript, "")
	if err != nil {
		t.Fatalf("encodeTranscript: %v", err)
	}
	parts, ok := messages[0].Content.([]openAIContentPart)
	if !ok {
		t.Fatalf("content is %T, want a part array", messages[0].Content)
	}
	if parts[1].Type != "text" || !strings.Contains(parts[1].Text, "image/png") {
		t.Errorf("media part = %+v, want a text placeholder naming the mime", parts[1])
	}
}

func TestOffloadToolMediaStoresImagesAndKeepsRefs(t *testing.T) {
	ctx := context.Background()
	sessionMedia := inmeminfra.NewMemMediaStore()
	outcome := ToolOutcome{Result: []mcp.Content{
		&mcp.TextContent{Text: "screenshot taken"},
		&mcp.ImageContent{Data: []byte("png-bytes"), MIMEType: "image/png"},
	}}
	outcome, err := offloadToolMedia(ctx, sessionMedia, outcome)
	if err != nil {
		t.Fatalf("offloadToolMedia: %v", err)
	}
	result, ok := outcome.Result.(events.ToolResult)
	if !ok {
		t.Fatalf("result is %T, want events.ToolResult", outcome.Result)
	}
	if result.Text != "screenshot taken" {
		t.Errorf("text = %q, want the tool's text", result.Text)
	}
	if len(result.Parts) != 1 || result.Parts[0].Media == nil {
		t.Fatalf("parts = %+v, want one media part", result.Parts)
	}
	ref := result.Parts[0].Media
	if ref.Mime != "image/png" || ref.Size != int64(len("png-bytes")) || ref.SHA256 == "" {
		t.Errorf("ref = %+v, want mime, size and digest set", ref)
	}
	data, mime, err := sessionMedia.Get(ctx, ref.Key)
	if err != nil || string(data) != "png-bytes" || mime != "image/png" {
		t.Errorf("store holds %q %q %v, want the image bytes", data, mime, err)
	}
}

func TestOffloadToolMediaPassesTextThrough(t *testing.T) {
	outcome := ToolOutcome{Result: "all good"}
	got, err := offloadToolMedia(context.Background(), inmeminfra.NewMemMediaStore(), outcome)
	if err != nil {
		t.Fatalf("offloadToolMedia: %v", err)
	}
	if got.Result != "all good" {
		t.Errorf("result = %v, want it unchanged", got.Result)
	}
}

// mediaCapturingLLM records the transcript and the options of each call, so a
// test can see what the run projected and which media store it carried.
type mediaCapturingLLM struct {
	replies     []*LLMResponse
	transcripts []*history.ModelTranscript
}

func (l *mediaCapturingLLM) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, _ common.Sink[Token]) (*LLMResponse, error) {
	l.transcripts = append(l.transcripts, t)
	reply := l.replies[0]
	l.replies = l.replies[1:]
	return reply, nil
}

// mediaCapturingModels resolves every model ref with the session media store
// recorded, so a test can see which store the run's model was built with.
type mediaCapturingModels struct {
	llm      LLM
	gotMedia common.MediaStore
}

func (r *mediaCapturingModels) ResolveModel(_ context.Context, _ string, _ string, sessionMedia common.MediaStore, _ Capabilities) (LLM, error) {
	r.gotMedia = sessionMedia
	return r.llm, nil
}

func (l *mediaCapturingLLM) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return l.StreamResponse(ctx, t, opts, nil)
}

func TestRunCarriesSessionMediaToTheModel(t *testing.T) {
	mediaProvider := inmeminfra.NewMemMediaStoreProvider()
	sessionMedia, err := mediaProvider.Store(testSessionID)
	if err != nil {
		t.Fatalf("Store: %v", err)
	}
	key, err := sessionMedia.Put(context.Background(), []byte("png-bytes"), "image/png")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	store := &logStore{}
	arc := testArcID
	if _, err := store.Persist(context.Background(), &events.Event{
		SessionID: testSessionID, Typ: events.UserMessageEventType, CorrelationID: &arc,
		Payload: events.UserMessagePayload{Content: []events.ContentPart{
			{Text: "what is this?"},
			{Media: &events.MediaRef{Key: key, Mime: "image/png"}},
		}},
	}); err != nil {
		t.Fatalf("persist: %v", err)
	}

	llm := &mediaCapturingLLM{replies: []*LLMResponse{{ModelID: "gpt-5", Content: "a chart"}}}
	ag, err := NewAgentLoop(&AgentConfig{}, NewToolRegistry())
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	models := &mediaCapturingModels{llm: llm}
	worker, err := NewArcWorker(store, store, NewFixedResolver(ag), inmeminfra.NoopLease{}, mediaProvider, models, nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}
	if _, err := worker.Work(context.Background(), testRef(), testAgentID, 0); err != nil {
		t.Fatalf("Work: %v", err)
	}

	if len(llm.transcripts) == 0 {
		t.Fatal("the model was never called")
	}
	opening, ok := llm.transcripts[0].Messages[0].(history.ModelTextMessage)
	if !ok {
		t.Fatalf("first message is %T, want ModelTextMessage", llm.transcripts[0].Messages[0])
	}
	if len(opening.Parts) != 2 || opening.Parts[1].Media == nil || opening.Parts[1].Media.Key != key {
		t.Fatalf("opening parts = %+v, want the media ref", opening.Parts)
	}
	if models.gotMedia == nil {
		t.Fatal("the run's model was built with no media store")
	}
	data, _, err := models.gotMedia.Get(context.Background(), key)
	if err != nil || string(data) != "png-bytes" {
		t.Errorf("the run's session store holds %q %v, want the image bytes", data, err)
	}
}

func TestEncoderEncodesAudioAsInputAudio(t *testing.T) {
	ctx := context.Background()
	sessionMedia := inmeminfra.NewMemMediaStore()
	key, err := sessionMedia.Put(ctx, []byte("wav-bytes"), "audio/wav")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	transcript := &history.ModelTranscript{Messages: []history.ModelMessage{
		history.ModelToolMessage{
			ToolCallID: "c1",
			Outcome:    history.ModelToolOutcomeSuccess,
			Parts: []events.ContentPart{
				{Text: "recording:"},
				{Media: &events.MediaRef{Key: key, Mime: "audio/wav"}},
			},
		},
	}}
	enc := encoder{vendorIDs: map[string]string{}, media: sessionMedia, caps: Capabilities{Media: new(true)}}
	messages, err := enc.encodeTranscript(ctx, transcript, "")
	if err != nil {
		t.Fatalf("encodeTranscript: %v", err)
	}
	parts, ok := messages[0].Content.([]openAIContentPart)
	if !ok {
		t.Fatalf("content is %T, want a part array", messages[0].Content)
	}
	if len(parts) != 2 || parts[1].Type != "input_audio" || parts[1].InputAudio == nil {
		t.Fatalf("parts = %+v, want text then input_audio", parts)
	}
	if parts[1].InputAudio.Format != "wav" || parts[1].InputAudio.Data != base64.StdEncoding.EncodeToString([]byte("wav-bytes")) {
		t.Errorf("input_audio = %+v, want base64 wav bytes with format wav", parts[1].InputAudio)
	}
}

// DefaultCapabilities returns no defaults: the fake declares no wire-level
// capabilities of its own.
func (fake *mediaCapturingLLM) DefaultCapabilities() Capabilities { return Capabilities{} }

// A model whose capabilities exclude media gets every media part as a text
// placeholder, even with a store that could resolve it.
func TestEncoderWithoutMediaCapabilityRendersPlaceholder(t *testing.T) {
	sessionMedia := inmeminfra.NewMemMediaStore()
	key, err := sessionMedia.Put(context.Background(), []byte("png-bytes"), "image/png")
	if err != nil {
		t.Fatalf("put media: %v", err)
	}
	transcript := &history.ModelTranscript{Messages: []history.ModelMessage{
		history.ModelTextMessage{
			MessageRole: history.ModelRoleUser,
			Parts: []events.ContentPart{
				{Text: "what is this?"},
				{Media: &events.MediaRef{Key: key, Mime: "image/png"}},
			},
		},
	}}
	enc := encoder{vendorIDs: map[string]string{}, media: sessionMedia, caps: Capabilities{Tools: new(true)}}
	messages, err := enc.encodeTranscript(context.Background(), transcript, "")
	if err != nil {
		t.Fatalf("encodeTranscript: %v", err)
	}
	content, ok := messages[0].Content.(string)
	if !ok {
		t.Fatalf("content is %T, want a plain string with the media as a placeholder", messages[0].Content)
	}
	if want := "what is this?\n[image/png " + key + "]"; content != want {
		t.Errorf("content = %q, want %q", content, want)
	}
}
