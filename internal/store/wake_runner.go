package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jiejhong/GooseCab/internal/protocol"
)

const RunnerLease = 30 * time.Second

var ErrRunnerFence = errors.New("wake or runner lease is no longer current")

type RunnerScope struct {
	Room, Agent string
	protocol.RunnerBinding
}

func (s *Store) EnableWakeRunners(ctx context.Context) error {
	for _, query := range []string{
		`CREATE TABLE IF NOT EXISTS wake_targets (
			room TEXT NOT NULL, agent TEXT NOT NULL, worker TEXT NOT NULL, target TEXT NOT NULL,
			owner TEXT NOT NULL, expires INTEGER NOT NULL, PRIMARY KEY(room,agent,worker,target))`,
		`CREATE TABLE IF NOT EXISTS wake_deliveries (
			id TEXT PRIMARY KEY, room TEXT NOT NULL, event TEXT NOT NULL, agent TEXT NOT NULL,
			worker TEXT NOT NULL, target TEXT NOT NULL, owner TEXT NOT NULL DEFAULT '',
			expires INTEGER NOT NULL DEFAULT 0, turn_id TEXT NOT NULL DEFAULT '',
			reply_id TEXT NOT NULL DEFAULT '', UNIQUE(room,event,agent))`,
		`CREATE INDEX IF NOT EXISTS wake_deliveries_target ON wake_deliveries(room,agent,worker,target,expires)`,
	} {
		if _, err := s.db.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

func enqueueRunnerWake(ctx context.Context, db *sql.Conn, event protocol.Event, agent string, binding protocol.RunnerBinding) error {
	key, err := json.Marshal([]string{event.RoomID, event.EventID, agent})
	if err != nil {
		return err
	}
	id := fmt.Sprintf("%x", sha256.Sum256(key))
	at := event.TS.UTC().Format(wakeTime)
	if _, err := db.ExecContext(ctx, `INSERT INTO pending_wakes
		(wake_id,room_id,event_id,target_agent,payload,status,created_at,updated_at)
		VALUES(?,?,?,?,?,'queued',?,?) ON CONFLICT(wake_id) DO NOTHING`,
		id, event.RoomID, event.EventID, agent, "null", at, at); err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `INSERT INTO wake_deliveries(id,room,event,agent,worker,target)
		VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING`, id, event.RoomID, event.EventID, agent, binding.Worker, binding.Target)
	return err
}

func (s *Store) TouchRunner(ctx context.Context, scope RunnerScope, owner string, now time.Time) error {
	result, err := s.db.ExecContext(ctx, `INSERT INTO wake_targets(room,agent,worker,target,owner,expires)
		VALUES(?,?,?,?,?,?) ON CONFLICT(room,agent,worker,target) DO UPDATE SET owner=excluded.owner,expires=excluded.expires
		WHERE wake_targets.owner=excluded.owner OR wake_targets.expires<=?`,
		scope.Room, scope.Agent, scope.Worker, scope.Target, owner, now.Add(RunnerLease).UnixNano(), now.UnixNano())
	return runnerRow(result, err)
}

func (s *Store) RunnerDelivery(ctx context.Context, scope RunnerScope, now time.Time) (string, error) {
	var expires int64
	err := s.db.QueryRowContext(ctx, `SELECT expires FROM wake_targets WHERE room=? AND agent=? AND worker=? AND target=?`,
		scope.Room, scope.Agent, scope.Worker, scope.Target).Scan(&expires)
	switch {
	case errors.Is(err, sql.ErrNoRows) || (err == nil && expires <= now.UnixNano()):
		return "offline", nil
	case err != nil:
		return "", err
	default:
		return "ready", nil
	}
}

func (s *Store) ClaimRunnerWake(ctx context.Context, scope RunnerScope, owner string, now time.Time) (*protocol.RunnerJob, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var job protocol.RunnerJob
	var eventID string
	// Return the currently owned job on a lost claim response. A new owner
	// cannot bypass an unfinished earlier job or act before its lease expires.
	err = tx.QueryRowContext(ctx, `UPDATE wake_deliveries SET owner=?, expires=?
		WHERE id=(SELECT d.id FROM wake_deliveries d JOIN pending_wakes w ON w.wake_id=d.id
			JOIN events e ON e.room_id=d.room AND e.event_id=d.event
			WHERE d.room=? AND d.agent=? AND d.worker=? AND d.target=?
			AND w.status IN ('queued','received','started') ORDER BY e.seq,e.rowid LIMIT 1)
		AND (owner=? OR expires<=?)
		AND EXISTS (SELECT 1 FROM wake_targets WHERE room=? AND agent=? AND worker=? AND target=? AND owner=? AND expires>?)
		RETURNING id,event,turn_id`,
		owner, now.Add(RunnerLease).UnixNano(), scope.Room, scope.Agent, scope.Worker, scope.Target,
		owner, now.UnixNano(), scope.Room, scope.Agent, scope.Worker, scope.Target, owner, now.UnixNano()).
		Scan(&job.ID, &eventID, &job.TurnID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// A claim is only made while the runner has no job. A retry still gets
	// a new fence, so an older reply cannot race with a recovered attempt.
	err = tx.QueryRowContext(ctx, `UPDATE pending_wakes SET attempts=attempts+1,updated_at=? WHERE wake_id=?
		RETURNING attempts,status`, now.UTC().Format(wakeTime), job.ID).Scan(&job.Attempt, &job.State)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	event, err := s.EventByID(ctx, scope.Room, eventID)
	if err != nil {
		return nil, err
	}
	if event == nil {
		return nil, errors.New("wake source event missing")
	}
	job.Event = *event
	return &job, nil
}

func runnerRow(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count != 1 {
		return ErrRunnerFence
	}
	return err
}

const runnerFence = `id=? AND room=? AND agent=? AND worker=? AND target=? AND owner=? AND expires>?
	AND EXISTS (SELECT 1 FROM pending_wakes WHERE wake_id=id AND attempts=? AND status IN ('queued','received','started'))`

func fenceArgs(scope RunnerScope, input protocol.RunnerRequest, now time.Time) []any {
	return []any{input.WakeID, scope.Room, scope.Agent, scope.Worker, scope.Target, input.Owner, now.UnixNano(), input.Attempt}
}

func (s *Store) AdvanceRunnerWake(ctx context.Context, scope RunnerScope, input protocol.RunnerRequest, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE wake_deliveries SET expires=? WHERE `+runnerFence,
		append([]any{now.Add(RunnerLease).UnixNano()}, fenceArgs(scope, input, now)...)...)
	if err := runnerRow(result, err); err != nil {
		return err
	}
	switch input.Action {
	case "renew":
	case "received":
		if _, err := tx.ExecContext(ctx, `UPDATE pending_wakes SET status='received',updated_at=? WHERE wake_id=? AND status='queued'`,
			now.UTC().Format(wakeTime), input.WakeID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE room_chat_mentions SET received=1 WHERE room_id=? AND kind='agent' AND recipient=?
			AND event_id=(SELECT event FROM wake_deliveries WHERE id=?)`, scope.Room, scope.Agent, input.WakeID); err != nil {
			return err
		}
	case "started":
		result, err := tx.ExecContext(ctx, `UPDATE wake_deliveries SET turn_id=? WHERE id=? AND (turn_id='' OR turn_id=?)
			AND EXISTS (SELECT 1 FROM pending_wakes WHERE wake_id=id AND status IN ('received','started'))`,
			input.TurnID, input.WakeID, input.TurnID)
		if err := runnerRow(result, err); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE pending_wakes SET status='started',updated_at=? WHERE wake_id=?`,
			now.UTC().Format(wakeTime), input.WakeID); err != nil {
			return err
		}
	case "failed":
		if _, err := tx.ExecContext(ctx, `UPDATE pending_wakes SET status='failed',updated_at=? WHERE wake_id=?`,
			now.UTC().Format(wakeTime), input.WakeID); err != nil {
			return err
		}
	default:
		return ErrRunnerFence
	}
	return tx.Commit()
}

func (s *Store) CompleteRunnerWake(ctx context.Context, scope RunnerScope, input protocol.RunnerRequest, now time.Time) (protocol.Event, bool, error) {
	var original, committed string
	err := s.db.QueryRowContext(ctx, `SELECT event,reply_id FROM wake_deliveries
		WHERE id=? AND room=? AND agent=? AND worker=? AND target=? AND turn_id=?`,
		input.WakeID, scope.Room, scope.Agent, scope.Worker, scope.Target, input.TurnID).Scan(&original, &committed)
	if errors.Is(err, sql.ErrNoRows) {
		return protocol.Event{}, false, ErrRunnerFence
	}
	if err != nil {
		return protocol.Event{}, false, err
	}
	if committed != "" {
		event, err := s.EventByID(ctx, scope.Room, committed)
		if err != nil {
			return protocol.Event{}, false, err
		}
		if event == nil {
			return protocol.Event{}, false, errors.New("wake reply missing")
		}
		return *event, false, nil
	}
	// The wake ID fixes the reply ID across uncertain HTTP responses.
	id := uuid.NewSHA1(uuid.NameSpaceOID, []byte("goosecab-wake-reply:"+input.WakeID))
	event := protocol.Event{RoomID: scope.Room, EventID: id.String(), Actor: protocol.Actor{Kind: "agent", ID: scope.Agent},
		Type: "chat.message", CausationID: original, Payload: map[string]string{"text": input.Text}}
	err = s.appendNext(ctx, &event, nil, func(conn *sql.Conn, saved protocol.Event) error {
		result, err := conn.ExecContext(ctx, `UPDATE wake_deliveries SET reply_id=? WHERE `+runnerFence+
			` AND reply_id='' AND turn_id=? AND EXISTS (SELECT 1 FROM pending_wakes WHERE wake_id=id AND status='started')`,
			append(append([]any{saved.EventID}, fenceArgs(scope, input, now)...), input.TurnID)...)
		if err := runnerRow(result, err); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `UPDATE pending_wakes SET status='completed',updated_at=? WHERE wake_id=?`,
			now.UTC().Format(wakeTime), input.WakeID); err != nil {
			return err
		}
		_, err = conn.ExecContext(ctx, `UPDATE room_chat_mentions SET received=1,reply_event_id=?
			WHERE room_id=? AND event_id=? AND kind='agent' AND recipient=?`, saved.EventID, scope.Room, original, scope.Agent)
		return err
	})
	return event, err == nil, err
}

func (s *Store) WakeReceipt(ctx context.Context, scope RunnerScope, event string, now time.Time) (protocol.RunnerStatus, error) {
	var status protocol.RunnerStatus
	var owner, worker, target string
	var expires int64
	err := s.db.QueryRowContext(ctx, `SELECT w.status,d.id,w.attempts,d.turn_id,d.reply_id,d.worker,d.target,COALESCE(t.owner,''),COALESCE(t.expires,0)
		FROM wake_deliveries d JOIN pending_wakes w ON w.wake_id=d.id LEFT JOIN wake_targets t
		ON t.room=d.room AND t.agent=d.agent AND t.worker=d.worker AND t.target=d.target
		WHERE d.room=? AND d.agent=? AND d.event=?`, scope.Room, scope.Agent, event).
		Scan(&status.State, &status.WakeID, &status.Attempt, &status.TurnID, &status.ReplyID, &worker, &target, &owner, &expires)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return status, err
	}
	switch {
	case scope.Worker == "":
		status.Delivery = "no_adapter"
	case owner != "" && worker == scope.Worker && target == scope.Target && expires > now.UnixNano():
		status.Delivery = "ready"
	case status.WakeID == "":
		status.Delivery, err = s.RunnerDelivery(ctx, scope, now)
		return status, err
	default:
		status.Delivery = "offline"
	}
	return status, nil
}
