package buffer

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/nth-i/eway69-net/internal/envelope"
	_ "modernc.org/sqlite"
)

// SQLiteBuffer provides zero-CGO persistent Store-and-Forward storage at the edge.
type SQLiteBuffer struct {
	db *sql.DB
	mu sync.Mutex
}

func NewSQLiteBuffer(dbPath string) (*SQLiteBuffer, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite buffer: %w", err)
	}

	schema := `
	CREATE TABLE IF NOT EXISTS store_forward_queue (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		envelope_id TEXT NOT NULL,
		priority TEXT NOT NULL,
		payload_json TEXT NOT NULL,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);`
	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("init sqlite schema: %w", err)
	}

	return &SQLiteBuffer{db: db}, nil
}

// Enqueue persists an envelope when northbound delivery is temporarily unavailable.
func (b *SQLiteBuffer) Enqueue(env envelope.Envelope) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	_, err = b.db.Exec(
		`INSERT INTO store_forward_queue (envelope_id, priority, payload_json) VALUES (?, ?, ?)`,
		env.EnvelopeID, string(env.Priority), string(raw),
	)
	return err
}

// DrainBatch pops up to limit envelopes ordered by safety priority first, then FIFO.
func (b *SQLiteBuffer) DrainBatch(limit int) ([]envelope.Envelope, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	rows, err := b.db.Query(`
		SELECT id, payload_json FROM store_forward_queue
		ORDER BY
			CASE priority
				WHEN 'SAFETY_CRITICAL_ATS' THEN 1
				WHEN 'HIGH' THEN 2
				WHEN 'STANDARD' THEN 3
				ELSE 4
			END ASC,
			id ASC
		LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []int64
	var out []envelope.Envelope
	for rows.Next() {
		var id int64
		var raw string
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, err
		}
		var env envelope.Envelope
		if err := json.Unmarshal([]byte(raw), &env); err == nil {
			out = append(out, env)
			ids = append(ids, id)
		}
	}

	for _, id := range ids {
		_, _ = b.db.Exec(`DELETE FROM store_forward_queue WHERE id = ?`, id)
	}
	return out, nil
}

// Count returns the current number of buffered envelopes waiting for replay.
func (b *SQLiteBuffer) Count() int {
	b.mu.Lock()
	defer b.mu.Unlock()

	var count int
	_ = b.db.QueryRow(`SELECT COUNT(*) FROM store_forward_queue`).Scan(&count)
	return count
}

func (b *SQLiteBuffer) Close() error {
	return b.db.Close()
}
