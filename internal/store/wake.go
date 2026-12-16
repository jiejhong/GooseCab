package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

const wakeTime = "2006-01-02T15:04:05.000000000Z"

type Wake struct {
	WakeID      string     `json:"wake_id"`
	RoomID      string     `json:"room_id"`
	EventID     string     `json:"event_id"`
	TargetAgent string     `json:"target_agent"`
	Payload     any        `json:"payload"`
	Status      string     `json:"status"`
	LeaseUntil  *time.Time `json:"lease_until,omitempty"`
	Attempts    int        `json:"attempts"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// EnqueueWake is idempotent by wake_id. Repeating a delivery cannot create a duplicate job.
func (s *Store) EnqueueWake(ctx context.Context, w Wake) error {
	if w.WakeID == "" || w.RoomID == "" || w.TargetAgent == "" {
		return fmt.Errorf("wake_id, room_id and target_agent are required")
	}
	if w.Status == "" {
		w.Status = "pending"
	}
	if w.CreatedAt.IsZero() {
		w.CreatedAt = time.Now().UTC()
	}
	w.UpdatedAt = time.Now().UTC()
	payload, err := json.Marshal(w.Payload)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO pending_wakes(wake_id,room_id,event_id,target_agent,payload,status,attempts,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(wake_id) DO NOTHING`, w.WakeID, w.RoomID, w.EventID, w.TargetAgent, string(payload), w.Status, w.Attempts, w.CreatedAt.UTC().Format(wakeTime), w.UpdatedAt.UTC().Format(wakeTime))
	return err
}

// LeaseWakes atomically claims pending or expired leases for an agent.
func (s *Store) LeaseWakes(ctx context.Context, agent string, limit int, lease time.Duration) ([]Wake, error) {
	if limit <= 0 {
		limit = 1
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	now := time.Now().UTC()
	until := now.Add(lease)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT wake_id,room_id,event_id,target_agent,payload,status,lease_until,attempts,created_at,updated_at FROM pending_wakes WHERE target_agent=? AND (status='pending' OR (status='leased' AND lease_until IS NOT NULL AND julianday(lease_until)<julianday(?))) ORDER BY julianday(created_at), created_at LIMIT ?`, agent, now.UTC().Format(wakeTime), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Wake
	for rows.Next() {
		var w Wake
		var p, ca, ua string
		var lu sql.NullString
		if err = rows.Scan(&w.WakeID, &w.RoomID, &w.EventID, &w.TargetAgent, &p, &w.Status, &lu, &w.Attempts, &ca, &ua); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(p), &w.Payload)
		w.CreatedAt, _ = time.Parse(time.RFC3339Nano, ca)
		w.UpdatedAt, _ = time.Parse(time.RFC3339Nano, ua)
		if lu.Valid {
			t, _ := time.Parse(time.RFC3339Nano, lu.String)
			w.LeaseUntil = &t
		}
		out = append(out, w)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	for _, w := range out {
		if _, err = tx.ExecContext(ctx, `UPDATE pending_wakes SET status='leased',lease_until=?,attempts=attempts+1,updated_at=? WHERE wake_id=?`, until.UTC().Format(wakeTime), now.UTC().Format(wakeTime), w.WakeID); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	for i := range out {
		out[i].Status = "leased"
		out[i].LeaseUntil = &until
		out[i].Attempts++
	}
	return out, nil
}

func (s *Store) UpdateWakeStatus(ctx context.Context, wakeID, status string) error {
	if wakeID == "" || status == "" {
		return fmt.Errorf("wake id and status are required")
	}
	_, err := s.db.ExecContext(ctx, `UPDATE pending_wakes SET status=?,lease_until=NULL,updated_at=? WHERE wake_id=? AND status IN ('pending','leased')`, status, time.Now().UTC().UTC().Format(wakeTime), wakeID)
	return err
}

func (s *Store) PendingWakes(ctx context.Context, agent string) ([]Wake, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT wake_id,room_id,event_id,target_agent,payload,status,lease_until,attempts,created_at,updated_at FROM pending_wakes WHERE target_agent=? AND (status='pending' OR (status='leased' AND lease_until IS NOT NULL AND julianday(lease_until)<julianday(?))) ORDER BY julianday(created_at), created_at`, agent, time.Now().UTC().UTC().Format(wakeTime))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Wake
	for rows.Next() {
		var w Wake
		var p, ca, ua string
		var lu sql.NullString
		if err = rows.Scan(&w.WakeID, &w.RoomID, &w.EventID, &w.TargetAgent, &p, &w.Status, &lu, &w.Attempts, &ca, &ua); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(p), &w.Payload)
		w.CreatedAt, _ = time.Parse(time.RFC3339Nano, ca)
		w.UpdatedAt, _ = time.Parse(time.RFC3339Nano, ua)
		if lu.Valid {
			t, _ := time.Parse(time.RFC3339Nano, lu.String)
			w.LeaseUntil = &t
		}
		out = append(out, w)
	}
	return out, rows.Err()
}
