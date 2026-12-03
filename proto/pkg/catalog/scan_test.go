package catalog_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
)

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
	cols := []string{"plan", "id", "user_id", "tenant_id", "agent", "modes", "opened_at", "region"}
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

func TestScanSessionActorJSONB(t *testing.T) {
	cols := []string{"actor", "id", "agent"}
	s, err := catalog.ScanSession(cols, fakeScan([]byte(`{"user_id":"bob","tenant_id":"t"}`), "s9", "a"))
	if err != nil {
		t.Fatalf("ScanSession: %v", err)
	}
	if s.Actor.UserID != "bob" {
		t.Errorf("actor = %+v", s.Actor)
	}
}

func TestScanSessionMissingRequiredColumn(t *testing.T) {
	_, err := catalog.ScanSession([]string{"id", "agent"}, fakeScan("s1", "a"))
	if err == nil || !strings.Contains(err.Error(), "actor") {
		t.Errorf("err = %v, want a missing-actor error", err)
	}
	_, err = catalog.ScanSession([]string{"agent", "actor"}, fakeScan("a", []byte(`{"user_id":"x"}`)))
	if err == nil || !strings.Contains(err.Error(), `"id"`) {
		t.Errorf("err = %v, want a missing-id error", err)
	}
}

func TestScanSessionOverflowColumn(t *testing.T) {
	cols := []string{"id", "agent", "user_id", "metadata", "plan"}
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
	cols := []string{"name", "config", "tier", "created_at", "updated_at", "system_prompt", "description"}
	now := time.Now()
	a, err := catalog.ScanAgent(cols, fakeScan(
		"helper", []byte(`{"model":"gpt-5"}`), "gold", now, now, "be helpful", "d",
	))
	if err != nil {
		t.Fatalf("ScanAgent: %v", err)
	}
	if a.Name != "helper" || a.SystemPrompt != "be helpful" || a.Description != "d" {
		t.Errorf("agent = %+v", a)
	}
	if !json.Valid(a.Config) || !strings.Contains(string(a.Config), "gpt-5") {
		t.Errorf("Config = %s", a.Config)
	}
	if a.Data["tier"] != "gold" {
		t.Errorf("Data = %v", a.Data)
	}
	if _, err := catalog.ScanAgent([]string{"description"}, fakeScan("d")); err == nil {
		t.Error("missing name was not an error")
	}
}

func TestSplitData(t *testing.T) {
	has := func(col string) bool {
		return map[string]bool{"id": true, "agent": true, "plan": true, "metadata": true}[col]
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
