package catalog

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// Column is one result column with its declared database type, the way
// rows.ColumnTypes reports it: Name is the column name, Type the upper-cased
// DatabaseTypeName ("JSONB", "TEXT", "TIMESTAMPTZ", "BYTEA", ...).
type Column struct {
	Name string
	Type string
}

// ColumnsFromTypes pairs column names with the type names rows.ColumnTypes
// reports.
func ColumnsFromTypes(names []string, dbTypes []string) []Column {
	out := make([]Column, len(names))
	for i, n := range names {
		t := ""
		if i < len(dbTypes) {
			t = strings.ToUpper(dbTypes[i])
		}
		out[i] = Column{Name: n, Type: t}
	}
	return out
}

// ScanOption customizes how a row maps onto a record.
type ScanOption func(*scanConfig)

type scanConfig struct {
	overflowColumn string
}

// WithOverflowColumn names the table's jsonb overflow column (e.g. "metadata"
// on a custom table, "data" on the built-in ones). On read the column is
// decoded and merged into Data — a real same-named column wins over a blob
// key. On write, SplitData sends Data keys without a same-named column into
// this column instead of failing. Empty means no overflow column.
func WithOverflowColumn(name string) ScanOption {
	return func(c *scanConfig) { c.overflowColumn = name }
}

// normalize turns a scanned driver value into a plain Go value, by the
// column's DECLARED type — never by guessing from the Go type: a jsonb column
// is decoded (corrupt jsonb is a hard error, it is jsonb after all), a bytea
// blob passes through as []byte, text becomes a string, NULL becomes nil,
// everything else keeps its driver type.
func normalize(v any, dbType string) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch dbType {
	case "JSONB", "JSON":
		var raw []byte
		switch t := v.(type) {
		case []byte:
			raw = t
		case string:
			raw = []byte(t)
		default:
			return nil, fmt.Errorf("catalog: jsonb column scanned as %T, want bytes", v)
		}
		var decoded any
		if err := json.Unmarshal(raw, &decoded); err != nil {
			return nil, fmt.Errorf("catalog: jsonb column does not decode: %w", err)
		}
		return decoded, nil
	case "BYTEA":
		if b, ok := v.([]byte); ok {
			return b, nil
		}
		return v, nil
	default:
		if b, ok := v.([]byte); ok {
			return string(b), nil
		}
		return v, nil
	}
}

// rowScanner holds one row's columns and their scanned values.
type rowScanner struct {
	cols   []Column
	target map[string]*any
}

func newRowScanner(cols []Column) *rowScanner {
	r := &rowScanner{cols: cols, target: map[string]*any{}}
	for _, c := range cols {
		var v any
		r.target[c.Name] = &v
	}
	return r
}

// dest returns the scan destinations in cols order; after scan(dest...) the
// values are readable through val.
func (r *rowScanner) dest() []any {
	out := make([]any, len(r.cols))
	for i, c := range r.cols {
		out[i] = r.target[c.Name]
	}
	return out
}

func (r *rowScanner) column(name string) (Column, bool) {
	for _, c := range r.cols {
		if c.Name == name {
			return c, true
		}
	}
	return Column{}, false
}

func (r *rowScanner) has(name string) bool {
	_, ok := r.column(name)
	return ok
}

// val returns the normalized value of a column, or nil when absent.
func (r *rowScanner) val(name string) (any, error) {
	c, ok := r.column(name)
	if !ok {
		return nil, nil
	}
	return normalize(*r.target[name], c.Type)
}

// text returns a column as a string.
func (r *rowScanner) text(name string) string {
	v, err := r.val(name)
	if err != nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

// ScanSession maps one row onto a Session. cols carries each column's name and
// declared database type (see ColumnsFromTypes); scan is rows.Scan. Dispatch is
// by column NAME, so SELECT * order is irrelevant. Known columns fill the
// fields. The actor comes from an actor jsonb column, or from the user_id
// alias (required then) plus tenant_id (optional — an app without tenants
// omits the column and the tenant is empty); when an actor column is present
// too, user_id/tenant_id are not aliases and land in Data like any other
// column. The configured overflow
// column and every other unknown column land in Data. A missing required
// column (id, agent, and the actor as actor or user_id) is a hard error.
func ScanSession(cols []Column, scan func(...any) error, opts ...ScanOption) (Session, error) {
	var cfg scanConfig
	for _, o := range opts {
		o(&cfg)
	}
	row := newRowScanner(cols)
	if err := scan(row.dest()...); err != nil {
		return Session{}, err
	}
	var s Session
	var err error
	if s.ID, err = requiredText(row, "id"); err != nil {
		return Session{}, err
	}
	if s.Agent, err = requiredText(row, "agent"); err != nil {
		return Session{}, err
	}
	known := map[string]bool{
		"id": true, "agent": true, "actor": true, "modes": true, "opened_at": true,
	}
	switch {
	case row.has("actor"):
		raw, err := row.val("actor")
		if err != nil {
			return Session{}, err
		}
		blob, _ := json.Marshal(raw)
		if err := json.Unmarshal(blob, &s.Actor); err != nil {
			return Session{}, fmt.Errorf("catalog: actor column: %w", err)
		}
	case row.has("user_id"):
		s.Actor = users.Actor{UserID: row.text("user_id"), TenantID: row.text("tenant_id")}
		// Consumed as the alias; with an actor column present they fall
		// through to Data like any other column instead.
		known["user_id"] = true
		known["tenant_id"] = true
	default:
		return Session{}, fmt.Errorf("catalog: session row has neither %q nor %q column", "actor", "user_id")
	}
	if row.has("modes") {
		raw, err := row.val("modes")
		if err != nil {
			return Session{}, err
		}
		if raw != nil {
			blob, _ := json.Marshal(raw)
			if err := json.Unmarshal(blob, &s.Modes); err != nil {
				return Session{}, fmt.Errorf("catalog: modes column: %w", err)
			}
		}
	}
	if row.has("opened_at") {
		if v, err := row.val("opened_at"); err == nil {
			if t, ok := v.(time.Time); ok {
				s.OpenedAt = t
			}
		}
	}
	s.Data = map[string]any{}
	for _, c := range cols {
		if known[c.Name] {
			continue
		}
		v, err := row.val(c.Name)
		if err != nil {
			return Session{}, fmt.Errorf("catalog: column %q: %w", c.Name, err)
		}
		if c.Name == cfg.overflowColumn {
			if m, ok := v.(map[string]any); ok {
				for k, val := range m {
					if !known[k] {
						s.Data[k] = val
					}
				}
			}
			continue
		}
		s.Data[c.Name] = v
	}
	if len(s.Data) == 0 {
		s.Data = nil
	}
	return s, nil
}

// ScanAgent maps one row onto an common.AgentDefinition, the same way ScanSession
// does. name is required; description, system_prompt and model are text
// columns, tools, skills, tasks, interrupts and compaction are jsonb columns
// decoded into their fields, created_at and updated_at fill their fields, and
// the overflow column and every other unknown column land in Data.
func ScanAgent(cols []Column, scan func(...any) error, opts ...ScanOption) (common.AgentDefinition, error) {
	var cfg scanConfig
	for _, o := range opts {
		o(&cfg)
	}
	row := newRowScanner(cols)
	if err := scan(row.dest()...); err != nil {
		return common.AgentDefinition{}, err
	}
	var a common.AgentDefinition
	var err error
	if a.Name, err = requiredText(row, "name"); err != nil {
		return common.AgentDefinition{}, err
	}
	a.Description = row.text("description")
	a.SystemPrompt = row.text("system_prompt")
	a.Model = row.text("model")
	for _, f := range []struct {
		col  string
		into any
	}{
		{"tools", &a.Tools},
		{"skills", &a.Skills},
		{"tasks", &a.Tasks},
		{"interrupts", &a.Interrupts},
		{"compaction", &a.Compaction},
	} {
		if err := decodeJSONB(row, f.col, f.into); err != nil {
			return common.AgentDefinition{}, fmt.Errorf("catalog: column %q: %w", f.col, err)
		}
	}
	if v, err := row.val("created_at"); err == nil {
		if t, ok := v.(time.Time); ok {
			a.CreatedAt = t
		}
	}
	if v, err := row.val("updated_at"); err == nil {
		if t, ok := v.(time.Time); ok {
			a.UpdatedAt = t
		}
	}
	a.Data = map[string]any{}
	known := map[string]bool{
		"name": true, "description": true, "system_prompt": true, "model": true,
		"tools": true, "skills": true, "tasks": true, "interrupts": true,
		"compaction": true, "created_at": true, "updated_at": true,
	}
	for _, c := range cols {
		if known[c.Name] {
			continue
		}
		v, err := row.val(c.Name)
		if err != nil {
			return common.AgentDefinition{}, fmt.Errorf("catalog: column %q: %w", c.Name, err)
		}
		if c.Name == cfg.overflowColumn {
			if m, ok := v.(map[string]any); ok {
				for k, val := range m {
					a.Data[k] = val
				}
			}
			continue
		}
		a.Data[c.Name] = v
	}
	if len(a.Data) == 0 {
		a.Data = nil
	}
	return a, nil
}

// decodeJSONB decodes a jsonb column into into; an absent or NULL column
// leaves into untouched.
func decodeJSONB(row *rowScanner, col string, into any) error {
	if !row.has(col) {
		return nil
	}
	v, err := row.val(col)
	if err != nil || v == nil {
		return err
	}
	blob, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(blob, into)
}

func requiredText(row *rowScanner, col string) (string, error) {
	if !row.has(col) {
		return "", fmt.Errorf("catalog: row has no %q column", col)
	}
	v, err := row.val(col)
	if err != nil {
		return "", fmt.Errorf("catalog: %q column: %w", col, err)
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("catalog: %q column is not text: %v", col, v)
	}
	return s, nil
}

// SessionColumns are the built-in sessions columns, in insert order; pair with
// SessionValues.
func SessionColumns() []string {
	return []string{"id", "agent", "actor", "modes", "data", "opened_at"}
}

// SessionValues returns the values of SessionColumns for s: the actor and
// modes as jsonb, Data marshaled into the data column.
func SessionValues(s Session) []any {
	actorJSON, _ := json.Marshal(s.Actor)
	modesJSON, _ := json.Marshal(s.Modes)
	return []any{s.ID, s.Agent, actorJSON, modesJSON, dataJSON(s.Data), s.OpenedAt}
}

// AgentColumns are the built-in agents columns, in insert order; pair with
// AgentValues.
func AgentColumns() []string {
	return []string{"name", "description", "system_prompt", "model", "tools", "skills", "tasks", "interrupts", "compaction", "data", "created_at", "updated_at"}
}

// AgentValues returns the values of AgentColumns for a: the JSON-structured
// fields marshaled into their jsonb columns, Data marshaled into the data
// column.
func AgentValues(a common.AgentDefinition) []any {
	return []any{
		a.Name, a.Description, a.SystemPrompt, a.Model,
		jsonbOr(a.Tools, "[]"), jsonbOr(a.Skills, "[]"), jsonbOr(a.Tasks, "[]"),
		jsonbOr(a.Interrupts, "[]"), jsonbOr(a.Compaction, "{}"),
		dataJSON(a.Data), a.CreatedAt, a.UpdatedAt,
	}
}

// jsonbOr marshals v for a NOT NULL jsonb column, substituting the given empty
// document when v is nil.
func jsonbOr(v any, empty string) any {
	if v == nil {
		return []byte(empty)
	}
	if raw, err := json.Marshal(v); err == nil {
		return raw
	}
	return []byte(empty)
}

// dataJSON marshals a Data map for a jsonb column; a nil map returns an
// untyped nil, which database/sql writes as NULL.
func dataJSON(data map[string]any) any {
	if data == nil {
		return nil
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return nil
	}
	return raw
}

// SplitData maps a Data map onto a custom table's columns: a key with a
// same-named column (hasColumn) goes to that column; every remaining key is
// marshaled into the overflow column when one is configured, and is a hard
// error otherwise — keys are never silently dropped.
func SplitData(data map[string]any, hasColumn func(string) bool, overflowColumn string) (cols []string, vals []any, err error) {
	leftover := map[string]any{}
	for k, v := range data {
		if hasColumn(k) {
			cols = append(cols, k)
			vals = append(vals, v)
		} else {
			leftover[k] = v
		}
	}
	if len(leftover) == 0 {
		return cols, vals, nil
	}
	if overflowColumn == "" || !hasColumn(overflowColumn) {
		return nil, nil, fmt.Errorf("catalog: Data keys %v have no matching column and no overflow column is configured", keysOf(leftover))
	}
	cols = append(cols, overflowColumn)
	vals = append(vals, dataJSON(leftover))
	return cols, vals, nil
}

func keysOf(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// String reads a string value from a Data map.
func String(data map[string]any, key string) (string, bool) {
	s, ok := data[key].(string)
	return s, ok
}

// Int reads an integer value from a Data map; JSON numbers arrive as float64.
func Int(data map[string]any, key string) (int, bool) {
	switch v := data[key].(type) {
	case float64:
		return int(v), true
	case int:
		return v, true
	case int64:
		return int(v), true
	}
	return 0, false
}

// Bool reads a bool value from a Data map.
func Bool(data map[string]any, key string) (bool, bool) {
	b, ok := data[key].(bool)
	return b, ok
}
