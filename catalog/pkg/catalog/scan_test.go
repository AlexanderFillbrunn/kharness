package catalog_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	catalog "fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// col builds a declared column.
func col(name, dbType string) catalog.Column { return catalog.Column{Name: name, Type: dbType} }

// fakeScan returns a scan func that assigns vals (in cols order), the way
// rows.Scan does.
func fakeScan(vals ...any) func(...any) error {
	return func(dest ...any) error {
		for i := range dest {
			*(dest[i].(*any)) = vals[i]
		}
		return nil
	}
}

func TestScanSessionByColumnName(t *testing.T) {
	// SELECT * order is irrelevant: dispatch is by name.
	cols := []catalog.Column{
		col("plan", "TEXT"), col("id", "TEXT"), col("user_id", "TEXT"), col("tenant_id", "TEXT"),
		col("agent", "TEXT"), col("modes", "JSONB"), col("opened_at", "TIMESTAMPTZ"), col("region", "TEXT"),
	}
	opened := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	s, err := catalog.ScanSession(cols, fakeScan(
		"pro", "s1", "alice", "acme", "helper", []byte(`{"elide_open_arcs":true}`), opened, "eu",
	))
	if err != nil {
		t.Fatalf("ScanSession: %v", err)
	}
	if s.ID != "s1" || s.Agent != "helper" {
		t.Errorf("record = %+v", s)
	}
	if s.Actor.UserID != "alice" || s.Actor.TenantID != "acme" {
		t.Errorf("actor = %+v, want user_id/tenant_id aliases", s.Actor)
	}
	if !s.OpenedAt.Equal(opened) {
		t.Errorf("OpenedAt = %v", s.OpenedAt)
	}
	if s.Data["plan"] != "pro" || s.Data["region"] != "eu" {
		t.Errorf("Data = %v, want plan and region as overflow", s.Data)
	}
	if _, ok := s.Data["id"]; ok {
		t.Error("known column id leaked into Data")
	}
}

func TestScanSessionNormalizesByDeclaredType(t *testing.T) {
	cols := []catalog.Column{
		col("id", "TEXT"), col("agent", "TEXT"), col("user_id", "TEXT"),
		col("count", "TEXT"), // text that looks like JSON: must stay a string
		col("blob", "BYTEA"), // binary: must stay []byte
		col("tags", "JSONB"), // real jsonb array
		col("meta", "JSONB"), // real jsonb object
	}
	s, err := catalog.ScanSession(cols, fakeScan(
		"s1", "a", "alice",
		[]byte("123"), []byte{0x00, 0xff}, []byte(`["x","y"]`), []byte(`{"tier":"gold"}`),
	))
	if err != nil {
		t.Fatalf("ScanSession: %v", err)
	}
	if s.Data["count"] != "123" {
		t.Errorf("TEXT column decoded as JSON: count = %#v", s.Data["count"])
	}
	if b, ok := s.Data["blob"].([]byte); !ok || !bytes.Equal(b, []byte{0x00, 0xff}) {
		t.Errorf("BYTEA column = %#v, want raw bytes", s.Data["blob"])
	}
	if tags, ok := s.Data["tags"].([]any); !ok || len(tags) != 2 {
		t.Errorf("JSONB array = %#v", s.Data["tags"])
	}
	if m, ok := s.Data["meta"].(map[string]any); !ok || m["tier"] != "gold" {
		t.Errorf("JSONB object = %#v", s.Data["meta"])
	}
}

func TestScanSessionCorruptJSONBIsAnError(t *testing.T) {
	cols := []catalog.Column{col("id", "TEXT"), col("agent", "TEXT"), col("user_id", "TEXT"), col("meta", "JSONB")}
	_, err := catalog.ScanSession(cols, fakeScan("s1", "a", "alice", []byte(`{not json`)))
	if err == nil || !strings.Contains(err.Error(), "meta") {
		t.Errorf("err = %v, want a corrupt-jsonb error naming the column", err)
	}
}

func TestScanSessionUserIDWithoutTenantID(t *testing.T) {
	// No tenants in this app: the tenant_id column is simply absent.
	cols := []catalog.Column{col("id", "TEXT"), col("agent", "TEXT"), col("user_id", "TEXT")}
	s, err := catalog.ScanSession(cols, fakeScan("s1", "a", "alice"))
	if err != nil {
		t.Fatalf("ScanSession: %v", err)
	}
	if s.Actor != (users.Actor{UserID: "alice"}) {
		t.Errorf("actor = %+v, want alice with empty tenant", s.Actor)
	}
}

func TestScanSessionActorJSONB(t *testing.T) {
	cols := []catalog.Column{col("actor", "JSONB"), col("id", "TEXT"), col("agent", "TEXT")}
	s, err := catalog.ScanSession(cols, fakeScan([]byte(`{"user_id":"bob","tenant_id":"t"}`), "s9", "a"))
	if err != nil {
		t.Fatalf("ScanSession: %v", err)
	}
	if s.Actor.UserID != "bob" {
		t.Errorf("actor = %+v", s.Actor)
	}
}

func TestScanSessionActorColumnWinsUserIDGoesToData(t *testing.T) {
	cols := []catalog.Column{col("id", "TEXT"), col("agent", "TEXT"), col("actor", "JSONB"), col("user_id", "TEXT")}
	s, err := catalog.ScanSession(cols, fakeScan("s1", "a", []byte(`{"user_id":"bob","tenant_id":"t"}`), "alice"))
	if err != nil {
		t.Fatalf("ScanSession: %v", err)
	}
	if s.Actor.UserID != "bob" {
		t.Errorf("actor = %+v, want the actor column to win", s.Actor)
	}
	if s.Data["user_id"] != "alice" {
		t.Errorf("user_id = %v, want it in Data as metadata", s.Data["user_id"])
	}
}

func TestScanSessionMissingRequiredColumn(t *testing.T) {
	_, err := catalog.ScanSession([]catalog.Column{col("id", "TEXT"), col("agent", "TEXT")}, fakeScan("s1", "a"))
	if err == nil || !strings.Contains(err.Error(), "actor") {
		t.Errorf("err = %v, want a missing-actor error", err)
	}
	_, err = catalog.ScanSession([]catalog.Column{col("agent", "TEXT"), col("actor", "JSONB")}, fakeScan("a", []byte(`{"user_id":"x"}`)))
	if err == nil || !strings.Contains(err.Error(), `"id"`) {
		t.Errorf("err = %v, want a missing-id error", err)
	}
}

func TestScanSessionOverflowColumn(t *testing.T) {
	cols := []catalog.Column{
		col("id", "TEXT"), col("agent", "TEXT"), col("user_id", "TEXT"),
		col("metadata", "JSONB"), col("plan", "TEXT"),
	}
	s, err := catalog.ScanSession(cols, fakeScan(
		"s1", "a", "alice",
		[]byte(`{"tier":"gold","plan":"from-blob"}`),
		"from-column",
	), catalog.WithOverflowColumn("metadata"))
	if err != nil {
		t.Fatalf("ScanSession: %v", err)
	}
	// The real column wins over the blob key.
	if s.Data["plan"] != "from-column" {
		t.Errorf("plan = %v, want the real column to win", s.Data["plan"])
	}
	if s.Data["tier"] != "gold" {
		t.Errorf("tier = %v, want the blob merged into Data", s.Data["tier"])
	}
	if _, ok := s.Data["metadata"]; ok {
		t.Error("the overflow column itself leaked into Data")
	}
}

func TestScanAgent(t *testing.T) {
	cols := []catalog.Column{
		col("name", "TEXT"), col("model", "TEXT"), col("tools", "JSONB"), col("tier", "TEXT"),
		col("created_at", "TIMESTAMPTZ"), col("updated_at", "TIMESTAMPTZ"),
		col("system_prompt", "TEXT"), col("description", "TEXT"),
	}
	now := time.Now()
	a, err := catalog.ScanAgent(cols, fakeScan(
		"helper", "openai/gpt-5", []byte(`[{"source":"local","name":"list_pods"}]`), "gold", now, now, "be helpful", "d",
	))
	if err != nil {
		t.Fatalf("ScanAgent: %v", err)
	}
	if a.Name != "helper" || a.SystemPrompt != "be helpful" || a.Description != "d" {
		t.Errorf("agent = %+v", a)
	}
	if a.Model != "openai/gpt-5" {
		t.Errorf("Model = %q", a.Model)
	}
	if len(a.Tools) != 1 || a.Tools[0].Name != "list_pods" || a.Tools[0].Source != "local" {
		t.Errorf("Tools = %+v", a.Tools)
	}
	if a.Data["tier"] != "gold" {
		t.Errorf("Data = %v", a.Data)
	}
	if _, err := catalog.ScanAgent([]catalog.Column{col("description", "TEXT")}, fakeScan("d")); err == nil {
		t.Error("missing name was not an error")
	}
}

func TestColumnsFromTypes(t *testing.T) {
	cols := catalog.ColumnsFromTypes([]string{"id", "meta"}, []string{"text", "jsonb"})
	if cols[0] != (catalog.Column{Name: "id", Type: "TEXT"}) || cols[1] != (catalog.Column{Name: "meta", Type: "JSONB"}) {
		t.Errorf("cols = %+v", cols)
	}
}

func TestSplitData(t *testing.T) {
	has := func(c string) bool {
		return map[string]bool{"id": true, "agent": true, "plan": true, "metadata": true}[c]
	}
	cols, vals, err := catalog.SplitData(map[string]any{"plan": "pro", "tier": "gold"}, has, "metadata")
	if err != nil {
		t.Fatalf("SplitData: %v", err)
	}
	if len(cols) != 2 || cols[0] != "plan" || cols[1] != "metadata" {
		t.Errorf("cols = %v", cols)
	}
	if vals[0] != "pro" {
		t.Errorf("vals[0] = %v", vals[0])
	}
	var blob map[string]any
	if err := json.Unmarshal(vals[1].([]byte), &blob); err != nil || blob["tier"] != "gold" {
		t.Errorf("overflow blob = %v, err %v", blob, err)
	}

	// No matching column and no overflow: hard error, nothing dropped silently.
	_, _, err = catalog.SplitData(map[string]any{"ghost": 1}, has, "")
	if err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Errorf("err = %v, want an unmatched-key error", err)
	}
}

func TestAccessors(t *testing.T) {
	data := map[string]any{"tier": "gold", "seats": float64(5), "active": true}
	if v, ok := catalog.String(data, "tier"); !ok || v != "gold" {
		t.Errorf("String = %v %v", v, ok)
	}
	if v, ok := catalog.Int(data, "seats"); !ok || v != 5 {
		t.Errorf("Int = %v %v", v, ok)
	}
	if v, ok := catalog.Bool(data, "active"); !ok || !v {
		t.Errorf("Bool = %v %v", v, ok)
	}
	if _, ok := catalog.String(data, "seats"); ok {
		t.Error("String accepted a float")
	}
}

func TestSessionColumnsValuesRoundTrip(t *testing.T) {
	cols := catalog.SessionColumns()
	vals := catalog.SessionValues(catalog.Session{ID: "s1", Agent: "a"})
	if len(cols) != len(vals) {
		t.Fatalf("cols %v vs vals %v", cols, len(vals))
	}
	for i, c := range cols {
		if c == "data" && vals[i] != nil {
			t.Errorf("nil Data marshaled to %v, want NULL", vals[i])
		}
	}
}
