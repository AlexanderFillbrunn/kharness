// Package pginfra is the Postgres-backed event log: the durable,
// queryable source of truth. Redis keeps the ephemeral coordination (work
// queue, leases, cancellation hub) in redisinfra; this module owns the log.
package pginfra

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

//go:embed schema.sql
var schemaSQL embed.FS

// Store is a Postgres implementation of common.EventPersistor and
// common.EventSource.
type Store struct {
	db *sql.DB
}

// Open opens the database at dsn with the pool settings the log wants. The
// caller owns the *sql.DB: it passes it to NewFromDB, to the catalog, and
// closes it.
func Open(dsn string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	return db, nil
}

// New opens the database at dsn and applies the schema. Sugar for Open +
// NewFromDB.
func New(ctx context.Context, dsn string) (*Store, error) {
	db, err := Open(dsn)
	if err != nil {
		return nil, err
	}
	store, err := NewFromDB(ctx, db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

// NewFromDB applies the schema on an open database and returns the store. The
// caller keeps ownership of db (and closes it).
func NewFromDB(ctx context.Context, db *sql.DB) (*Store, error) {
	schema, err := schemaSQL.ReadFile("schema.sql")
	if err != nil {
		return nil, err
	}
	if _, err := db.ExecContext(ctx, string(schema)); err != nil {
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return &Store{db: db}, nil
}

// Close releases the database of a store built with New. A store built with
// NewFromDB does not own its database; the caller closes it.
func (s *Store) Close() error { return s.db.Close() }

// Persist appends the events in one transaction: the session row is locked,
// its seq counter advanced by len(evs), and every event inserted with its
// assigned seq. All or none.
func (s *Store) Persist(ctx context.Context, evs ...*events.Event) ([]*events.Event, error) {
	if len(evs) == 0 {
		return nil, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	sessionID := evs[0].SessionID
	first := evs[0]
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO kharness_sessions (session_id, agent_id, actor) VALUES ($1, $2, $3)
		 ON CONFLICT (session_id) DO NOTHING`,
		sessionID, first.AgentID, mustJSON(first.Actor)); err != nil {
		return nil, err
	}
	var lastSeq int64
	if err := tx.QueryRowContext(ctx,
		`UPDATE kharness_sessions SET last_seq = last_seq + $2 WHERE session_id = $1 RETURNING last_seq`,
		sessionID, len(evs)).Scan(&lastSeq); err != nil {
		return nil, fmt.Errorf("advance seq for session %s: %w", sessionID, err)
	}

	out := make([]*events.Event, 0, len(evs))
	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO kharness_events (session_id, seq, raw, type, correlation_id, causation_id, external_ref)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stmt.Close() }()
	for i, ev := range evs {
		cp := *ev
		cp.Seq = int(lastSeq) - len(evs) + 1 + i
		if cp.ID == "" {
			cp.ID = common.NewEventID()
		}
		if cp.Timestamp.IsZero() {
			cp.Timestamp = time.Now()
		}
		raw, err := json.Marshal(&cp)
		if err != nil {
			return nil, err
		}
		causation, _ := events.TaskCausation(cp.Payload)
		var externalRef *string
		if pl, ok := cp.Payload.(events.AsyncTaskLaunchResultPayload); ok && pl.ExternalRef != "" {
			externalRef = &pl.ExternalRef
		}
		if _, err := stmt.ExecContext(ctx, cp.SessionID, cp.Seq, raw, string(cp.Typ), cp.CorrelationID, causation, externalRef); err != nil {
			return nil, err
		}
		out = append(out, &cp)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

// SaveSnapshot stores the fold, keeping the one with the highest LastSeq and
// never one beyond the log.
func (s *Store) SaveSnapshot(ctx context.Context, sessionID string, fold *history.History) error {
	encoded, err := history.EncodeFold(fold)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO kharness_snapshots (session_id, last_seq, fold) VALUES ($1, $2, $3)
		 ON CONFLICT (session_id) DO UPDATE SET last_seq = EXCLUDED.last_seq, saved_at = now(), fold = EXCLUDED.fold
		 WHERE kharness_snapshots.last_seq <= EXCLUDED.last_seq`,
		sessionID, fold.LastSeq, encoded)
	return err
}

// GetEventsForSession returns the session's log, or the stored snapshot plus
// the tail above it when snapshots are asked for. ReadOptions.After and
// .Limit page the returned events: After is the last seq seen and Limit the
// page size, so a tail reads above its high-water mark in cheap indexed
// range scans on the (session_id, seq) primary key.
func (s *Store) GetEventsForSession(ctx context.Context, sessionID string, opts common.ReadOptions) (*common.Snapshot, []*events.Event, error) {
	after := opts.After
	if opts.UseSnapshots {
		snap, err := s.snapshot(ctx, sessionID)
		if err != nil {
			return nil, nil, err
		}
		if snap != nil {
			if snap.Seq() > after {
				after = snap.Seq()
			}
			tail, err := s.readFrom(ctx, sessionID, after, opts.Limit)
			if err != nil {
				return nil, nil, err
			}
			return snap, tail, nil
		}
	}
	all, err := s.readFrom(ctx, sessionID, after, opts.Limit)
	if err != nil {
		return nil, nil, err
	}
	return nil, all, nil
}

// GetEventsForArc selects the events one arc is run from, exactly as every
// store does, via common.SelectArcEvents.
func (s *Store) GetEventsForArc(ctx context.Context, ref common.ArcRef, opts common.ReadOptions) (*common.Snapshot, []*events.Event, error) {
	snap, all, err := s.GetEventsForSession(ctx, ref.SessionID, opts)
	if err != nil {
		return nil, nil, err
	}
	selected, err := common.SelectArcEvents(all, ref, snap)
	if err != nil {
		return nil, nil, err
	}
	return snap, selected, nil
}

// TaskState reads one task's state with a targeted scan of the session log.
func (s *Store) TaskState(ctx context.Context, sessionID, taskID string) (*common.TaskState, error) {
	all, err := s.readFrom(ctx, sessionID, 0, 0)
	if err != nil {
		return nil, err
	}
	return common.TaskStateOf(sessionID, taskID, all), nil
}

func (s *Store) snapshot(ctx context.Context, sessionID string) (*common.Snapshot, error) {
	var lastSeq int
	var foldJSON []byte
	err := s.db.QueryRowContext(ctx,
		`SELECT last_seq, fold FROM kharness_snapshots WHERE session_id = $1`, sessionID).
		Scan(&lastSeq, &foldJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	fold, err := history.DecodeFold(foldJSON)
	if err != nil {
		return nil, err
	}
	return &common.Snapshot{SessionID: sessionID, SavedAt: time.Now(), Fold: fold}, nil
}

// readFrom reads the events with seq > afterSeq in seq order, capped at
// limit rows when limit > 0. The (session_id, seq) primary key makes this an
// index range scan, so tailing a busy session costs a page, not a scan.
func (s *Store) readFrom(ctx context.Context, sessionID string, afterSeq, limit int) ([]*events.Event, error) {
	query := `SELECT raw FROM kharness_events WHERE session_id = $1 AND seq > $2 ORDER BY seq`
	args := []any{sessionID, afterSeq}
	if limit > 0 {
		query += ` LIMIT $3`
		args = append(args, limit)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []*events.Event
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var ev events.Event
		if err := json.Unmarshal(raw, &ev); err != nil {
			return nil, fmt.Errorf("decode event: %w", err)
		}
		out = append(out, &ev)
	}
	return out, rows.Err()
}

func mustJSON(v any) []byte {
	raw, err := json.Marshal(v)
	if err != nil {
		return []byte("null")
	}
	return raw
}
