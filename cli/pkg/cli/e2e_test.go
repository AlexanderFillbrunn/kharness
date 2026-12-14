package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// mockResponses serves the OpenAI Responses API over SSE: a fixed text
// reply, completed with usage. Enough for the CLI's one-shot and session
// paths to run the real agent loop end to end.
func mockResponses(t *testing.T, reply string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Errorf("path = %s, want /responses", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\n", reply)
		io.WriteString(w, `data: {"type":"response.completed","response":{"id":"resp_1","model":"mock","status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":2}}}

`)
		io.WriteString(w, "data: [DONE]\n\n")
	}))
}

// e2eEnv points the CLI at the mock: a custom api + model in the CLI config,
// credential in the environment (W3's <API>_API_KEY rule).
func e2eEnv(t *testing.T, server *httptest.Server) (agentPath, cliPath string) {
	t.Helper()
	dir := t.TempDir()
	agentPath = filepath.Join(dir, "agent.yaml")
	cliPath = filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(agentPath, []byte("name: e2e\nsystem_prompt: be terse\nmodel: e2e/mock\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cliCfg := fmt.Sprintf("model_sources:\n  apis:\n    e2e:\n      api: openai-responses\n      base_url: %s\n  models:\n    e2e/mock:\n      api: e2e\n", server.URL)
	if err := os.WriteFile(cliPath, []byte(cliCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("E2E_API_KEY", "e2e-key")
	return agentPath, cliPath
}

func TestE2EOneShotFinalMode(t *testing.T) {
	server := mockResponses(t, "two pods pending")
	defer server.Close()
	agentPath, cliPath := e2eEnv(t, server)

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "how many pods?"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != "two pods pending" {
		t.Errorf("stdout = %q", stdout.String())
	}
	if strings.Contains(stdout.String(), "user:") {
		t.Errorf("final mode leaked the prompt: %q", stdout.String())
	}
}

func TestE2EModesTextAndFull(t *testing.T) {
	server := mockResponses(t, "answer")
	defer server.Close()
	agentPath, cliPath := e2eEnv(t, server)

	for _, mode := range []string{"text", "full"} {
		var stdout, stderr bytes.Buffer
		code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "--mode", mode, "q"}, &stdout, &stderr)
		if code != ExitOK {
			t.Fatalf("mode %s: exit = %d, stderr = %s", mode, code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "answer") {
			t.Errorf("mode %s: stdout = %q", mode, stdout.String())
		}
	}
	var stdout, stderr bytes.Buffer
	Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "--mode", "full", "q"}, &stdout, &stderr)
	if !strings.Contains(stdout.String(), "user: q") || !strings.Contains(stdout.String(), "assistant: answer") {
		t.Errorf("full = %q", stdout.String())
	}
}

func TestE2ESessionResumeAndInOutFiles(t *testing.T) {
	server := mockResponses(t, "reply one")
	defer server.Close()
	agentPath, cliPath := e2eEnv(t, server)
	session := filepath.Join(t.TempDir(), "s.jsonl")

	// first turn via -s
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-s", session, "first question"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	// second turn resumes the same session file
	server2 := mockResponses(t, "reply two")
	defer server2.Close()
	cliPath2 := filepath.Join(filepath.Dir(cliPath), "config2.yaml")
	if err := os.WriteFile(cliPath2, []byte(strings.ReplaceAll(string(mustRead(t, cliPath)), server.URL, server2.URL)), 0o644); err != nil {
		t.Fatal(err)
	}
	code = Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath2, "-s", session, "second question"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("resume exit = %d, stderr = %s", code, stderr.String())
	}
	data := mustRead(t, session)
	if !strings.Contains(string(data), "first question") || !strings.Contains(string(data), "second question") {
		t.Errorf("session file missing turns: %s", data)
	}
	if !strings.Contains(string(data), "reply two") {
		t.Errorf("session file missing the reply")
	}

	// -i/-o in place: continue the same file
	in := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(in, []byte("third question\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	code = Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-i", in, "-o", session}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("-i/-o exit = %d, stderr = %s", code, stderr.String())
	}
	if data := mustRead(t, session); !strings.Contains(string(data), "third question") {
		t.Errorf("session file missing the -i turn")
	}
}

func TestE2EUsageErrors(t *testing.T) {
	server := mockResponses(t, "x")
	defer server.Close()
	agentPath, cliPath := e2eEnv(t, server)

	// unknown api is a hard error, exit 1
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-m", "nosuchapi/mini", "q"}, &stdout, &stderr)
	if code != ExitUsage || !strings.Contains(stderr.String(), "unknown api") {
		t.Errorf("unknown api: exit = %d, stderr = %q", code, stderr.String())
	}

	// missing credential: exit 1
	t.Setenv("E2E_API_KEY", "")
	os.Unsetenv("E2E_API_KEY")
	code = Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "q"}, &stdout, &stderr)
	if code != ExitUsage || !strings.Contains(stderr.String(), "credential") {
		t.Errorf("no credential: exit = %d, stderr = %q", code, stderr.String())
	}
	t.Setenv("E2E_API_KEY", "e2e-key")

	// flag-level usage errors, each with fresh buffers: exit 1 with a message
	usageCases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"-s with -o", []string{"-c", agentPath, "--cli-config", cliPath, "-s", "a.jsonl", "-o", "b.jsonl", "q"}, "mutually exclusive"},
		{"bad mode", []string{"-c", agentPath, "--cli-config", cliPath, "--mode", "bogus", "q"}, "mode"},
		{"no prompt", []string{"-c", agentPath, "--cli-config", cliPath}, "no prompt"},
		{"bad model ref", []string{"-c", agentPath, "--cli-config", cliPath, "-m", "no-slash", "q"}, "not <api>/<model>"},
	}
	for _, tc := range usageCases {
		var out, errBuf bytes.Buffer
		code := Run(context.Background(), tc.args, &out, &errBuf)
		if code != ExitUsage || !strings.Contains(errBuf.String(), tc.wantErr) {
			t.Errorf("%s: exit = %d, stderr = %q, want exit %d with %q", tc.name, code, errBuf.String(), ExitUsage, tc.wantErr)
		}
	}
}

// mockResponsesRecording serves like mockResponses and records each request
// body, so a test can assert what the model was actually sent.
func mockResponsesRecording(t *testing.T, reply string) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var bodies []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Errorf("path = %s, want /responses", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(body))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\n", reply)
		io.WriteString(w, `data: {"type":"response.completed","response":{"id":"resp_1","model":"mock","status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":2}}}`+"\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	return server, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), bodies...)
	}
}

// TestE2EModelFlagOverridesAgentFile: -m wins over the agent file's model,
// visible in the model the request names.
func TestE2EModelFlagOverridesAgentFile(t *testing.T) {
	server, bodies := mockResponsesRecording(t, "hi")
	defer server.Close()
	dir := t.TempDir()
	agentPath := filepath.Join(dir, "agent.yaml")
	cliPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(agentPath, []byte("name: e2e\nmodel: e2e/mock\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cliCfg := fmt.Sprintf("model_sources:\n  apis:\n    e2e:\n      api: openai-responses\n      base_url: %s\n  models:\n    e2e/mock:\n      api: e2e\n    e2e/other:\n      api: e2e\n", server.URL)
	if err := os.WriteFile(cliPath, []byte(cliCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("E2E_API_KEY", "e2e-key")

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-m", "e2e/other", "q"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	reqs := bodies()
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
	var req struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal([]byte(reqs[0]), &req); err != nil {
		t.Fatal(err)
	}
	if req.Model != "other" {
		t.Errorf("request model = %q, want %q", req.Model, "other")
	}
}

// TestE2ESessionResumeSendsHistoryToModel: the second turn's request carries
// the first turn's message, i.e. the session really resumed.
func TestE2ESessionResumeSendsHistoryToModel(t *testing.T) {
	server, bodies := mockResponsesRecording(t, "ok")
	defer server.Close()
	agentPath, cliPath := e2eEnv(t, server)
	session := filepath.Join(t.TempDir(), "s.jsonl")

	var stdout, stderr bytes.Buffer
	if code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-s", session, "first question"}, &stdout, &stderr); code != ExitOK {
		t.Fatalf("turn 1: exit = %d, stderr = %s", code, stderr.String())
	}
	if code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-s", session, "second question"}, &stdout, &stderr); code != ExitOK {
		t.Fatalf("turn 2: exit = %d, stderr = %s", code, stderr.String())
	}
	reqs := bodies()
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2", len(reqs))
	}
	if !strings.Contains(reqs[1], "first question") {
		t.Errorf("second request does not carry the first turn's message: %s", reqs[1])
	}
	if !strings.Contains(reqs[1], "second question") {
		t.Errorf("second request does not carry its own message: %s", reqs[1])
	}
}

// TestE2EInputFileTakesEventLinesAndLiteralText: -i lines that parse as
// session-log events are taken as events, the rest as literal text.
func TestE2EInputFileTakesEventLinesAndLiteralText(t *testing.T) {
	server := mockResponses(t, "done")
	defer server.Close()
	agentPath, cliPath := e2eEnv(t, server)
	in := filepath.Join(t.TempDir(), "in.jsonl")
	content := "{\"type\":\"USER_MESSAGE\",\"payload\":{\"content\":[{\"text\":\"from jsonl\"}],\"actor\":{}}}\n" +
		"a literal line\n"
	if err := os.WriteFile(in, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-i", in, "--mode", "full"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "user: from jsonl") || !strings.Contains(stdout.String(), "user: a literal line") {
		t.Errorf("full = %q", stdout.String())
	}
}

// TestE2EOutputFileIsValidSessionLog: -o writes a JSONL log where every line
// is an event with a strictly rising sequence number.
func TestE2EOutputFileIsValidSessionLog(t *testing.T) {
	server := mockResponses(t, "logged reply")
	defer server.Close()
	agentPath, cliPath := e2eEnv(t, server)
	out := filepath.Join(t.TempDir(), "out.jsonl")

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-o", out, "log me"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	data := mustRead(t, out)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) < 2 {
		t.Fatalf("log has %d lines, want at least user + assistant: %s", len(lines), data)
	}
	lastSeq := -1
	sawUser, sawAssistant := false, false
	for _, line := range lines {
		var ev events.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("log line is not an event: %v: %s", err, line)
		}
		if ev.Typ == "" {
			t.Errorf("log line has no type: %s", line)
		}
		if ev.Seq <= lastSeq {
			t.Errorf("seq %d not above %d: %s", ev.Seq, lastSeq, line)
		}
		lastSeq = ev.Seq
		if ev.Typ == events.UserMessageEventType {
			sawUser = true
		}
		if ev.Typ == events.AssistantMessageEventType {
			sawAssistant = true
		}
	}
	if !sawUser || !sawAssistant {
		t.Errorf("log missing user or assistant event: %s", data)
	}
}

// TestE2ERunFailureIsExit2: a model error fails the run with exit 2, not a
// usage error.
func TestE2ERunFailureIsExit2(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, `{"error":{"message":"boom","type":"server_error","code":"server_error"}}`)
	}))
	defer server.Close()
	agentPath, cliPath := e2eEnv(t, server)

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "q"}, &stdout, &stderr)
	if code != ExitRun {
		t.Errorf("exit = %d, want %d; stderr = %s", code, ExitRun, stderr.String())
	}
	if !strings.Contains(stderr.String(), "run failed") {
		t.Errorf("stderr = %q", stderr.String())
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
