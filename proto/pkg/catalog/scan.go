package catalog

import (
	"encoding/json"
	"fmt"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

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

// normalize turns a scanned driver value into a plain Go value: jsonb arrives
// as []byte and is decoded, scalars pass through, NULL becomes nil.
func normalize(v any) any {
	switch t := v.(type) {
	case nil:
		return nil
	case []byte:
		var decoded any
		if err := json.Unmarshal(t, &decoded); err == nil {
			return decoded
		}
		return string(t)
	default:
		return t
	}
}

// scanTargets maps column names to scan destinations for one row.
type rowScanner struct {
	cols   []string
	target map[string]*any
}

// newRowScanner builds the destination slice in cols order; unknown columns
// get a catch-all *any.
func newRowScanner(cols []string) *rowScanner {
	r := &rowScanner{cols: cols, target: map[string]*any{}}
	for _, c := range cols {
		var v any
		r.target[c] = &v
	}
	return r
}

// dest returns the scan destinations in cols order; after scan(dest...) the
// values are readable through val.
func (r *rowScanner) dest() []any {
	out := make([]any, len(r.cols))
	for i, c := range r.cols {
		out[i] = r.target[c]
	}
	return out
}

// has reports whether the row has the named column.
func (r *rowScanner) has(col string) bool {
	_, ok := r.target[col]
	return ok
}

// val returns the raw scanned value of a column, or nil when absent.
func (r *rowScanner) val(col string) any {
	if p, ok := r.target[col]; ok && p != nil {
		return normalize(*p)
	}
	return nil
}

// text returns a column as a string.
func (r *rowScanner) text(col string) string {
	if s, ok := r.val(col).(string); ok {
		return s
	}
	return ""
}

// ScanSession maps one row — given its column names in cols and a scan
// function as database/sql's rows.Scan provides — onto a Session. Dispatch is
// by column NAME, so SELECT * order is irrelevant. Known columns fill the
// fields (user_id/tenant_id are aliases for Actor), the configured overflow
// column and every other unknown column land in Data. A missing required
// column (id, agent, and the actor as actor or user_id) is a hard error.
func ScanSession(cols []string, scan func(...any) error, opts ...ScanOption) (Session, error) {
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
	switch {
	case row.has("actor"):
		if raw, ok := row.val("actor").(map[string]any); ok {
			blob, _ := json.Marshal(raw)
			if err := json.Unmarshal(blob, &s.Actor); err != nil {
				return Session{}, fmt.Errorf("catalog: actor column: %w", err)
			}
		}
	case row.has("user_id"):
		s.Actor = users.Actor{UserID: row.text("user_id"), TenantID: row.text("tenant_id")}
	default:
		return Session{}, fmt.Errorf("catalog: session row has neither %q nor %q column", "actor", "user_id")
	}
	if row.has("modes") {
		if raw := row.val("modes"); raw != nil {
			blob, _ := json.Marshal(raw)
			if err := json.Unmarshal(blob, &s.Modes); err != nil {
				return Session{}, fmt.Errorf("catalog: modes column: %w", err)
			}
		}
	}
	if row.has("opened_at") {
		switch t := row.val("opened_at").(type) {
		case time.Time:
			s.OpenedAt = t
		}
	}
	s.Data = map[string]any{}
	known := map[string]bool{
		"id": true, "agent": true, "actor": true, "user_id": true, "tenant_id": true,
		"modes": true, "opened_at": true,
	}
	for _, c := range cols {
		if known[c] {
			continue
		}
		if c == cfg.overflowColumn {
			if m, ok := row.val(c).(map[string]any); ok {
				for k, v := range m {
					if _, isColumn := known[k]; !isColumn {
						s.Data[k] = v
					}
				}
			}
			continue
		}
		s.Data[c] = row.val(c)
	}
	if len(s.Data) == 0 {
		s.Data = nil
	}
	return s, nil
}

// ScanAgent maps one row onto an AgentDef, the same way ScanSession does.
// name is required; description, system_prompt, config, created_at and
// updated_at fill their fields, the overflow column and every other unknown
// column land in Data.
func ScanAgent(cols []string, scan func(...any) error, opts ...ScanOption) (AgentDef, error) {
	var cfg scanConfig
	for _, o := range opts {
		o(&cfg)
	}
	row := newRowScanner(cols)
	if err := scan(row.dest()...); err != nil {
		return AgentDef{}, err
	}
	var a AgentDef
	var err error
	if a.Name, err = requiredText(row, "name"); err != nil {
		return AgentDef{}, err
	}
	a.Description = row.text("description")
	a.SystemPrompt = row.text("system_prompt")
	if row.has("config") {
		if raw := row.val("config"); raw != nil {
			blob, _ := json.Marshal(raw)
			a.Config = json.RawMessage(blob)
		}
	}
	switch t := row.val("created_at").(type) {
	case time.Time:
		a.CreatedAt = t
	}
	switch t := row.val("updated_at").(type) {
	case time.Time:
		a.UpdatedAt = t
	}
	a.Data = map[string]any{}
	known := map[string]bool{
		"name": true, "description": true, "system_prompt": true,
		"config": true, "created_at": true, "updated_at": true,
	}
	for _, c := range cols {
		if known[c] {
			continue
		}
		if c == cfg.overflowColumn {
			if m, ok := row.val(c).(map[string]any); ok {
				for k, v := range m {
					a.Data[k] = v
				}
			}
			continue
		}
		a.Data[c] = row.val(c)
	}
	if len(a.Data) == 0 {
		a.Data = nil
	}
	return a, nil
}

func requiredText(row *rowScanner, col string) (string, error) {
	if !row.has(col) {
		return "", fmt.Errorf("catalog: row has no %q column", col)
	}
	v := row.val(col)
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
	return []string{"name", "description", "system_prompt", "config", "data", "created_at", "updated_at"}
}

// AgentValues returns the values of AgentColumns for a, Data marshaled into
// the data column.
func AgentValues(a AgentDef) []any {
	return []any{a.Name, a.Description, a.SystemPrompt, a.Config, dataJSON(a.Data), a.CreatedAt, a.UpdatedAt}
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
