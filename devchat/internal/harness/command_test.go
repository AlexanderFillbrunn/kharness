package harness

import (
	"context"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func modelOver(t *testing.T, store *common.FileStore) model {
	t.Helper()
	s := &session{id: "session", store: store, actor: users.Actor{UserID: "dev"}}
	settings := catalog.AgentDefinition{Model: "openai/gpt-5"}
	return newModel(s, &sender{}, settings, filepath.Join(t.TempDir(), "agents.json"), newTranscript()).resize(80, 24)
}

// /attach stores the file in the session's media store and holds the ref as a
// pending attachment; the next turn's opening event carries the ref, never
// the bytes.
func TestAttachStoresTheFileAndTheNextTurnCarriesTheRef(t *testing.T) {
	png := append([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}, []byte("fake-image-body")...)
	path := filepath.Join(t.TempDir(), "shot.png")
	if err := os.WriteFile(path, png, 0o644); err != nil {
		t.Fatal(err)
	}

	logPath := filepath.Join(t.TempDir(), "log.jsonl")
	store, err := common.OpenFile(logPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	provider := inmeminfra.NewMemMediaStoreProvider()
	persistor := common.MintIdentity(store)
	m := modelOver(t, store)
	m.session.media = provider
	m.session.persistor = persistor

	// A worker, so the turn after the attach can run to its end.
	srv := stubModel(t, sse(`data: {"id":"c1","choices":[{"delta":{"content":"nice picture"},"finish_reason":"stop"}]}`))
	// The model resolves media refs through the session-scoped store the
	// worker mints per run, so the fixed LLM is given that same store.
	sessionMedia, err := provider.Store("session")
	if err != nil {
		t.Fatalf("Store: %v", err)
	}
	llm := agent.NewOpenAIChat("test-key", "gpt-5", sessionMedia, agent.WithBaseURL(srv.URL))
	chat, err := agent.NewAgentLoop(&agent.AgentConfig{SystemPrompt: "be terse"})
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	worker, err := agent.NewArcWorker(persistor, store, agent.NewFixedResolverFromLoop(chat), inmeminfra.NoopLease{}, provider, agent.FixedLLMResolver(llm), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}
	m.session.worker = worker

	m, _ = attachFile(m, path)
	if len(m.pending) != 1 || m.pending[0].Media == nil {
		t.Fatalf("pending = %+v, want one media part", m.pending)
	}
	ref := m.pending[0].Media
	if ref.Mime != "image/png" || ref.Size != int64(len(png)) || ref.SHA256 == "" {
		t.Errorf("ref = %+v, want mime, size and digest", ref)
	}
	data, mime, err := sessionMedia.Get(context.Background(), ref.Key)
	if err != nil || string(data) != string(png) || mime != "image/png" {
		t.Errorf("session store holds %q %q %v, want the file bytes", data, mime, err)
	}

	// The next turn goes out with the text and the pending ref, the same way
	// start builds it.
	parts := append(events.TextContent("what is on it?"), m.pending...)
	if err := m.session.turnParts(context.Background(), m.session.newArcID(), parts); err != nil {
		t.Fatalf("turnParts: %v", err)
	}
	stored, err := store.Events(context.Background())
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	pl, ok := stored[0].Payload.(events.UserMessagePayload)
	if !ok || len(pl.Content) != 2 || pl.Content[0].Text != "what is on it?" || pl.Content[1].Media == nil {
		t.Fatalf("opening payload = %#v, want text then the media ref", stored[0].Payload)
	}
	if pl.Content[1].Media.Key != ref.Key {
		t.Errorf("opening media key = %q, want the attached %q", pl.Content[1].Media.Key, ref.Key)
	}
}

// A file the ingest rules refuse (here: a PDF, which the model cannot be
// shown) is not stored and not pended.
func TestAttachRejectsANonMediaFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "notes.pdf")
	if err := os.WriteFile(path, []byte("%PDF-1.4 fake"), 0o644); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(t.TempDir(), "log.jsonl")
	store, err := common.OpenFile(logPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	m := modelOver(t, store)
	m.session.media = inmeminfra.NewMemMediaStoreProvider()
	m, _ = attachFile(m, path)
	if len(m.pending) != 0 {
		t.Errorf("pending = %+v, want none for a refused file", m.pending)
	}
}

// Clearing has to reach the log, or the next turn replays a conversation the
// screen no longer shows and the model answers questions nobody can see.
func TestClearStartsANewLogAndKeepsTheOld(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.jsonl")
	store, err := common.OpenFile(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	arc := "arc-1"
	actor := users.Actor{UserID: "dev", TenantID: "dev"}
	if _, err := store.Persist(context.Background(), &events.Event{
		SessionID: "session", ID: common.NewEventID(), Timestamp: time.Now().UTC(),
		Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
		Payload: events.UserMessagePayload{Content: events.TextContent("what is pending?"), Actor: actor},
	}); err != nil {
		t.Fatalf("Persist: %v", err)
	}

	cleared, _ := clearSession(modelOver(t, store), "")

	stored, err := store.Events(context.Background())
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(stored) != 0 {
		t.Errorf("the new log holds %d events, want none", len(stored))
	}

	// The next event starts the numbering over, which is what the fold of a
	// fresh history expects.
	written, err := store.Persist(context.Background(), &events.Event{
		SessionID: "session", ID: common.NewEventID(), Timestamp: time.Now().UTC(),
		Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
		Payload: events.UserMessagePayload{Content: events.TextContent("again"), Actor: actor},
	})
	if err != nil {
		t.Fatalf("Persist: %v", err)
	}
	next := written[0]
	if next.Seq != 0 {
		t.Errorf("the new log starts at seq %d, want 0", next.Seq)
	}

	archived, err := filepath.Glob(path + ".*")
	if err != nil || len(archived) != 1 {
		t.Fatalf("archived logs = %v (%v), want exactly one", archived, err)
	}
	kept, err := os.ReadFile(archived[0])
	if err != nil || !strings.Contains(string(kept), "what is pending?") {
		t.Errorf("the archived log does not hold the conversation: %v", err)
	}

	if len(cleared.transcript.blocks) != 1 || cleared.transcript.blocks[0].kind != blockNote {
		t.Errorf("after clearing the screen shows %+v, want one note", cleared.transcript.blocks)
	}
}

// Clearing an untouched session leaves no empty file behind for every attempt.
func TestClearingAnEmptySessionArchivesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.jsonl")
	store, err := common.OpenFile(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	clearSession(modelOver(t, store), "")

	archived, err := filepath.Glob(path + ".*")
	if err != nil || len(archived) != 0 {
		t.Errorf("archived %v, want nothing", archived)
	}
}

func TestQuitAsksTheProgramToStop(t *testing.T) {
	store, err := common.OpenFile(filepath.Join(t.TempDir(), "log.jsonl"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	_, command := runCommand(modelOver(t, store), "/quit")
	if command == nil {
		t.Fatal("/quit returned no command")
	}
}

// A mistyped command is answered rather than sent to the model.
func TestAnUnknownCommandIsAnswered(t *testing.T) {
	store, err := common.OpenFile(filepath.Join(t.TempDir(), "log.jsonl"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	answered, command := runCommand(modelOver(t, store), "/histroy")
	if command != nil {
		t.Error("an unknown command did something")
	}
	if len(answered.transcript.blocks) != 1 || answered.transcript.blocks[0].kind != blockNote {
		t.Fatalf("screen shows %+v, want one note", answered.transcript.blocks)
	}
	if !strings.Contains(answered.transcript.blocks[0].text, "/clear") {
		t.Errorf("the note does not say what is available: %q", answered.transcript.blocks[0].text)
	}
}

func TestOnlySlashLinesAreCommands(t *testing.T) {
	if !isCommand("/clear") {
		t.Error("/clear is not recognised")
	}
	if isCommand("what is pending?") {
		t.Error("a question was taken for a command")
	}
}

// Switching points the rest of the session at another model. The header reads
// the client, so what is shown cannot drift from what is asked.
func TestModelSwitches(t *testing.T) {
	store, err := common.OpenFile(filepath.Join(t.TempDir(), "log.jsonl"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	switched, command := runCommand(modelOver(t, store), "/model gpt-4.1")
	if command != nil {
		t.Error("switching a model did something else as well")
	}
	if switched.settings.Model != "openai/gpt-4.1" {
		t.Errorf("client asks for %q, want openai/gpt-4.1", switched.settings.Model)
	}
	if note := switched.transcript.blocks[0]; note.kind != blockNote || !strings.Contains(note.text, "gpt-5") {
		t.Errorf("note = %+v, want it to say what was switched from", note)
	}
	if !strings.Contains(switched.View().Content, "gpt-4.1") {
		t.Error("the header still shows the old model")
	}
}

// With no name it reports rather than changing anything, since there is no
// sane model to fall back to.
func TestModelWithNoNameReports(t *testing.T) {
	store, err := common.OpenFile(filepath.Join(t.TempDir(), "log.jsonl"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	reported, _ := runCommand(modelOver(t, store), "/model")
	if reported.settings.Model != "openai/gpt-5" {
		t.Errorf("client asks for %q, want it unchanged", reported.settings.Model)
	}
	if note := reported.transcript.blocks[0]; !strings.Contains(note.text, "gpt-5") {
		t.Errorf("note = %q, want the model it is using", note.text)
	}
}

// The conversation carries over a switch, because the log is what the next
// turn is built from and nothing about it belongs to a model.
func TestSwitchingKeepsTheConversation(t *testing.T) {
	store, err := common.OpenFile(filepath.Join(t.TempDir(), "log.jsonl"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	before := modelOver(t, store)
	before.transcript.blocks = append(before.transcript.blocks,
		&block{kind: blockUser, author: "dev", text: "what is pending?"})

	after, _ := runCommand(before, "/model gpt-4.1")
	if len(after.transcript.blocks) != 2 || after.transcript.blocks[0].text != "what is pending?" {
		t.Errorf("transcript = %+v, want the question kept and a note added", after.transcript.blocks)
	}
}

// The help line is built from the table, so a command cannot go unlisted.
func TestHelpListsEveryCommand(t *testing.T) {
	help := commandHelp()
	for _, name := range commandNames() {
		if !strings.Contains(help, name) {
			t.Errorf("help %q does not mention %s", help, name)
		}
	}
	if !strings.Contains(help, "/model <name>") {
		t.Errorf("help %q does not say that /model takes a name", help)
	}
}

// regTools returns a registry's tools as the slice NewAgentLoop takes.
func regTools(t *testing.T, r *agent.ToolRegistry) agent.ToolSet {
	t.Helper()
	tools, err := r.All(context.Background())
	if err != nil {
		t.Fatalf("registry.All: %v", err)
	}
	return agent.NewToolSet(tools)
}
