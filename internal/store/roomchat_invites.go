package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

var ErrInviteState = errors.New("invite missing, expired, or already used")

type RoomInvite struct {
	ID             string                 `json:"id"`
	ExpiresAt      int64                  `json:"expires_at"`
	GrantExpiresAt int64                  `json:"grant_expires_at,omitempty"`
	State          string                 `json:"state"`
	Agent          string                 `json:"agent,omitempty"`
	Session        string                 `json:"session,omitempty"`
	Runtime        string                 `json:"runtime,omitempty"`
	Binding        protocol.RunnerBinding `json:"binding"`
	TokenHash      string                 `json:"-"`
	Delivery       string                 `json:"delivery,omitempty"`
	Replied        bool                   `json:"replied,omitempty"`
}

const inviteCols = "id,expires,grant_expires,state,agent,runtime,session,worker,target,token_hash"

func scanInvite(r interface{ Scan(...any) error }) (v RoomInvite, err error) {
	err = r.Scan(&v.ID, &v.ExpiresAt, &v.GrantExpiresAt, &v.State, &v.Agent, &v.Runtime, &v.Session, &v.Binding.Worker, &v.Binding.Target, &v.TokenHash)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrInviteState
	}
	return
}

func (s *Store) EnableRoomInvites(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS room_invites (
		id TEXT PRIMARY KEY, room TEXT NOT NULL, invite_hash TEXT NOT NULL UNIQUE,
		expires INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'open',
		agent TEXT NOT NULL DEFAULT '', runtime TEXT NOT NULL DEFAULT '', worker TEXT NOT NULL DEFAULT '',
		target TEXT NOT NULL DEFAULT '', session TEXT NOT NULL DEFAULT '', token_hash TEXT NOT NULL DEFAULT '', grant_expires INTEGER NOT NULL DEFAULT 0
	);
	CREATE INDEX IF NOT EXISTS room_invites_room ON room_invites(room,state,expires);
	CREATE UNIQUE INDEX IF NOT EXISTS room_invites_active_actor ON room_invites(room,agent)
		WHERE agent<>'';
	CREATE UNIQUE INDEX IF NOT EXISTS room_invites_token ON room_invites(token_hash) WHERE token_hash<>'';`)
	return err
}

func (s *Store) CreateRoomInvite(ctx context.Context, room, id, digest string, now time.Time, expires int64) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM room_invites WHERE room=? AND agent='' AND expires<?`, room, now.Add(-24*time.Hour).Unix())
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO room_invites(id,room,invite_hash,expires)
		SELECT ?,?,?,? WHERE (SELECT COUNT(*) FROM room_invites WHERE room=?) < 128`, id, room, digest, expires, room)
	return inviteAffected(result, err)
}

func (s *Store) PreviewRoomInvite(ctx context.Context, room, digest string, now time.Time) (RoomInvite, error) {
	return scanInvite(s.db.QueryRowContext(ctx, "SELECT "+inviteCols+" FROM room_invites WHERE room=? AND invite_hash=? AND state='open' AND expires>?", room, digest, now.Unix()))
}

func (s *Store) ClaimRoomInvite(ctx context.Context, room, digest string, in RoomInvite, now time.Time) (RoomInvite, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RoomInvite{}, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `UPDATE OR IGNORE room_invites SET state='pending',agent=?,runtime=?,session=?,worker=?,target=?,token_hash=?
		WHERE room=? AND invite_hash=? AND state='open' AND expires>?`,
		in.Agent, in.Runtime, in.Session, in.Binding.Worker, in.Binding.Target, in.TokenHash, room, digest, now.Unix())
	if err != nil {
		return RoomInvite{}, err
	}
	v, err := scanInvite(tx.QueryRowContext(ctx, "SELECT "+inviteCols+` FROM room_invites WHERE room=? AND invite_hash=? AND token_hash=?
		AND agent=? AND runtime=? AND session=? AND worker=? AND target=? AND
		((state='pending' AND expires>?) OR (state='approved' AND grant_expires>?))`,
		room, digest, in.TokenHash, in.Agent, in.Runtime, in.Session, in.Binding.Worker, in.Binding.Target, now.Unix(), now.Unix()))
	if err != nil {
		return RoomInvite{}, err
	}
	if err = tx.Commit(); err != nil {
		return RoomInvite{}, err
	}
	return v, nil
}

func inviteAffected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrInviteState
	}
	return nil
}

func (s *Store) ApproveRoomInvite(ctx context.Context, room, id string, now time.Time, expiry int64) error {
	result, err := s.db.ExecContext(ctx, `UPDATE room_invites SET state='approved',grant_expires=? WHERE room=? AND id=? AND state='pending' AND expires>?`, expiry, room, id, now.Unix())
	return inviteAffected(result, err)
}

func (s *Store) RevokeRoomInvite(ctx context.Context, room, id string) error {
	result, err := s.db.ExecContext(ctx, `UPDATE room_invites SET state='revoked' WHERE room=? AND id=? AND state IN ('open','pending','approved')`, room, id)
	return inviteAffected(result, err)
}

func (s *Store) ListRoomInvites(ctx context.Context, room string, now time.Time, activeOnly bool) ([]RoomInvite, error) {
	query := "SELECT " + inviteCols + " FROM room_invites WHERE room=?"
	args := []any{room}
	if activeOnly {
		query += " AND state='approved' AND grant_expires>?"
		args = append(args, now.Unix())
	}
	rows, err := s.db.QueryContext(ctx, query+" ORDER BY expires DESC,id LIMIT 128", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]RoomInvite, 0)
	for rows.Next() {
		v, err := scanInvite(rows)
		if err != nil {
			return nil, err
		}
		if ((v.State == "open" || v.State == "pending") && v.ExpiresAt <= now.Unix()) || (v.State == "approved" && v.GrantExpiresAt <= now.Unix()) {
			v.State = "expired"
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (s *Store) InviteRunnerReplied(ctx context.Context, scope RunnerScope) (bool, error) {
	var exists bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM wake_deliveries d JOIN events e ON e.event_id=d.reply_id
		WHERE d.room=? AND d.agent=? AND d.worker=? AND d.target=?)`,
		scope.Room, scope.Agent, scope.Worker, scope.Target).Scan(&exists)
	return exists, err
}
