package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"time"

	"github.com/hpcsc/push"
	"github.com/hpcsc/push/ticket"
)

// PostgresSchema creates the table of the Postgres ticket store. Run it with the migrations of your project.
const PostgresSchema = `
CREATE TABLE IF NOT EXISTS push_tickets (
    id              text        PRIMARY KEY,
    user_name       text        NOT NULL,
    auth_expires_at timestamptz,
    expires_at      timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS push_tickets_expires_at ON push_tickets (expires_at);
`

// Postgres keeps the tickets in the table of PostgresSchema, so that every instance can redeem a ticket from any
// instance. The clock of the database decides when a ticket expires.
type Postgres struct {
	db  *sql.DB
	ttl time.Duration
}

var _ ticket.Store = (*Postgres)(nil)

// NewPostgres takes a database/sql handle of any Postgres driver. With pgx, use stdlib.OpenDBFromPool.
func NewPostgres(db *sql.DB, ttl time.Duration) *Postgres {
	return &Postgres{db: db, ttl: ttl}
}

func (p *Postgres) Issue(ctx context.Context, auth push.Auth) (string, error) {
	id := rand.Text()

	authExpiresAt := sql.NullTime{Time: auth.ExpiresAt, Valid: !auth.ExpiresAt.IsZero()}
	_, err := p.db.ExecContext(ctx, `
		INSERT INTO push_tickets (id, user_name, auth_expires_at, expires_at)
		VALUES ($1, $2, $3, now() + make_interval(secs => $4))`,
		id, auth.User, authExpiresAt, p.ttl.Seconds())

	return id, err
}

// Redeem deletes the ticket and reads it in one statement, so that two instances cannot both redeem it.
func (p *Postgres) Redeem(ctx context.Context, id string) (push.Auth, error) {
	var user string
	var authExpiresAt sql.NullTime
	var valid bool

	err := p.db.QueryRowContext(ctx, `
		DELETE FROM push_tickets WHERE id = $1
		RETURNING user_name, auth_expires_at, expires_at > now()`, id).
		Scan(&user, &authExpiresAt, &valid)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !valid) {
		return push.Auth{}, ticket.ErrInvalid
	}
	if err != nil {
		return push.Auth{}, err
	}

	return push.Auth{User: user, ExpiresAt: authExpiresAt.Time}, nil
}

// DeleteExpired deletes the tickets that expired and that no client redeemed. Call it on a schedule, for example
// each minute: Redeem refuses an expired ticket also without it.
func (p *Postgres) DeleteExpired(ctx context.Context) (int64, error) {
	result, err := p.db.ExecContext(ctx, `DELETE FROM push_tickets WHERE expires_at <= now()`)
	if err != nil {
		return 0, err
	}

	return result.RowsAffected()
}
