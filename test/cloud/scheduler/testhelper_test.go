package scheduler_test

import (
	"context"
	"crypto/sha256"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/machine-mesh/mesh/cloud/scheduler"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

// pgTestDir mirrors DirectoryAdmin writes into Postgres users/machines tables
// so task foreign keys are satisfied without altering production migrations.
type pgTestDir struct {
	*fakes.Directory
	pool *pgxpool.Pool
}

func (d *pgTestDir) CreateUser(ctx context.Context, name string, role c.Role) (c.User, error) {
	u, err := d.Directory.CreateUser(ctx, name, role)
	if err != nil {
		return u, err
	}
	_, err = d.pool.Exec(ctx, `
		INSERT INTO users (id, name, role, disabled)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, role = EXCLUDED.role, disabled = EXCLUDED.disabled`,
		string(u.ID), u.Name, string(u.Role), u.Disabled,
	)
	return u, err
}

func (d *pgTestDir) RegisterMachine(ctx context.Context, name string, owner c.UserID) (c.Machine, string, error) {
	m, tok, err := d.Directory.RegisterMachine(ctx, name, owner)
	if err != nil {
		return m, tok, err
	}
	sum := sha256.Sum256([]byte(tok))
	_, err = d.pool.Exec(ctx, `
		INSERT INTO machines (id, name, owner_id, token_hash, shared, dispatchers, capabilities, tools, revoked)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name, owner_id = EXCLUDED.owner_id,
			shared = EXCLUDED.shared, dispatchers = EXCLUDED.dispatchers,
			capabilities = EXCLUDED.capabilities, tools = EXCLUDED.tools,
			revoked = EXCLUDED.revoked`,
		string(m.ID), m.Name, string(m.Owner), sum[:],
		m.Shared, nonNil(convertUsers(m.Dispatchers)), nonNil(m.Capabilities), nonNil(m.Tools), m.Revoked,
	)
	return m, tok, err
}

func (d *pgTestDir) UpdateMachine(ctx context.Context, m c.Machine) error {
	if err := d.Directory.UpdateMachine(ctx, m); err != nil {
		return err
	}
	_, err := d.pool.Exec(ctx, `
		UPDATE machines
		SET name = $2, owner_id = $3, shared = $4, dispatchers = $5, capabilities = $6, tools = $7, revoked = $8
		WHERE id = $1`,
		string(m.ID), m.Name, string(m.Owner), m.Shared,
		nonNil(convertUsers(m.Dispatchers)), nonNil(m.Capabilities), nonNil(m.Tools), m.Revoked,
	)
	return err
}

func (d *pgTestDir) RevokeMachine(ctx context.Context, id c.MachineID) error {
	if err := d.Directory.RevokeMachine(ctx, id); err != nil {
		return err
	}
	_, err := d.pool.Exec(ctx, `UPDATE machines SET revoked = TRUE WHERE id = $1`, string(id))
	return err
}

func convertUsers(ids []c.UserID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}

func nonNil(ss []string) []string {
	if ss == nil {
		return []string{}
	}
	return ss
}

func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping Postgres scheduler tests")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE task_events, tasks CASCADE`); err != nil {
		t.Fatalf("truncate tasks, task_events: %v", err)
	}
	return pool
}

func newTestEnv(t *testing.T, quota int) (c.TaskService, *pgTestDir, *fakes.Clock) {
	t.Helper()
	pool := openTestPool(t)
	clk := fakes.NewClock()
	dir := &pgTestDir{Directory: fakes.NewDirectory(), pool: pool}
	tasks := scheduler.NewPostgres(pool, clk, dir, scheduler.Config{UserQuota: quota})
	return tasks, dir, clk
}
