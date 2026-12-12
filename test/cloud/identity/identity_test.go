package identity_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/machine-mesh/mesh/cloud/identity"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/contracttest"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestInMemoryDirectory(t *testing.T) {
	contracttest.RunDirectory(t, identity.NewInMemory())
}

func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := pool.Exec(ctx,
		`TRUNCATE TABLE peer_rules, im_bindings, bind_codes, machines, users CASCADE`,
	); err != nil {
		t.Fatalf("truncate identity tables: %v", err)
	}
	return pool
}

func TestPostgresDirectoryConformance(t *testing.T) {
	pool := openTestPool(t)
	dir := identity.NewPostgres(pool, fakes.NewClock(), nil)
	contracttest.RunDirectory(t, dir)
}

func TestPostgresDirectoryEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("expired and single-use bind code with sha256 storage", func(t *testing.T) {
		pool := openTestPool(t)
		clk := fakes.NewClock()
		dir := identity.NewPostgres(pool, clk, nil)

		u, err := dir.CreateUser(ctx, "alice", c.RoleMember)
		if err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		code, err := dir.CreateBindCode(ctx, u.ID)
		if err != nil {
			t.Fatalf("CreateBindCode: %v", err)
		}

		// Verify DB stores SHA-256 hash rather than plaintext code.
		var storedHash []byte
		if err := pool.QueryRow(ctx, `SELECT code_hash FROM bind_codes WHERE user_id = $1`, string(u.ID)).Scan(&storedHash); err != nil {
			t.Fatalf("query bind_codes: %v", err)
		}
		wantHash := sha256.Sum256([]byte(code))
		if !bytes.Equal(storedHash, wantHash[:]) {
			t.Fatalf("bind code hash mismatch: got %x want %x", storedHash, wantHash)
		}

		// Advance past TTL; BindIM must fail with CodeNotFound.
		clk.Advance(identity.BindCodeTTL + time.Second)
		if _, err := dir.BindIM(ctx, code, c.IMIdentity{Platform: "telegram", UserID: "tg_exp"}); !c.IsCode(err, c.CodeNotFound) {
			t.Fatalf("expected CodeNotFound for expired bind code, got %v", err)
		}

		// Issue fresh code, bind, and verify rebinding updates user_id.
		code2, err := dir.CreateBindCode(ctx, u.ID)
		if err != nil {
			t.Fatalf("CreateBindCode 2: %v", err)
		}
		tg := c.IMIdentity{Platform: "telegram", UserID: "tg_1"}
		if _, err := dir.BindIM(ctx, code2, tg); err != nil {
			t.Fatalf("BindIM: %v", err)
		}
		if _, err := dir.BindIM(ctx, code2, tg); !c.IsCode(err, c.CodeNotFound) {
			t.Fatalf("reused bind code must fail with CodeNotFound, got %v", err)
		}
	})

	t.Run("machine token sha256, update, peer rules, and revoke callback", func(t *testing.T) {
		pool := openTestPool(t)
		clk := fakes.NewClock()
		var revokedIDs []c.MachineID
		dir := identity.NewPostgres(pool, clk, func(id c.MachineID) {
			revokedIDs = append(revokedIDs, id)
		})

		u, err := dir.CreateUser(ctx, "bob", c.RoleAdmin)
		if err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		m1, tok1, err := dir.RegisterMachine(ctx, "box-a", u.ID)
		if err != nil {
			t.Fatalf("RegisterMachine 1: %v", err)
		}
		m2, _, err := dir.RegisterMachine(ctx, "box-b", u.ID)
		if err != nil {
			t.Fatalf("RegisterMachine 2: %v", err)
		}

		// Verify token_hash is SHA-256(tok1).
		var tokHash []byte
		if err := pool.QueryRow(ctx, `SELECT token_hash FROM machines WHERE id = $1`, string(m1.ID)).Scan(&tokHash); err != nil {
			t.Fatalf("query token_hash: %v", err)
		}
		wantTokHash := sha256.Sum256([]byte(tok1))
		if !bytes.Equal(tokHash, wantTokHash[:]) {
			t.Fatalf("token_hash mismatch")
		}

		// UpdateMachine updates capabilities, tools, shared, dispatchers.
		u2, err := dir.CreateUser(ctx, "carol", c.RoleMember)
		if err != nil {
			t.Fatalf("CreateUser carol: %v", err)
		}
		m1.Shared = true
		m1.Dispatchers = []c.UserID{u2.ID}
		m1.Capabilities = []string{"os:linux", "gpu"}
		m1.Tools = []string{c.ToolConsoleExec, c.ToolWorkspaceDiff}
		if err := dir.UpdateMachine(ctx, m1); err != nil {
			t.Fatalf("UpdateMachine: %v", err)
		}
		gotM1, err := dir.Machine(ctx, m1.ID)
		if err != nil {
			t.Fatalf("Machine: %v", err)
		}
		if !gotM1.Shared || !slices.Equal(gotM1.Dispatchers, []c.UserID{u2.ID}) || !slices.Equal(gotM1.Capabilities, m1.Capabilities) {
			t.Fatalf("updated machine mismatch: %+v", gotM1)
		}

		// SetPeerRule insert + upsert.
		if err := dir.SetPeerRule(ctx, c.PeerRule{From: m1.ID, To: m2.ID, Tools: []string{c.ToolWorkspaceDiff}}); err != nil {
			t.Fatalf("SetPeerRule insert: %v", err)
		}
		if err := dir.SetPeerRule(ctx, c.PeerRule{From: m1.ID, To: m2.ID, Tools: []string{"*"}}); err != nil {
			t.Fatalf("SetPeerRule upsert: %v", err)
		}
		rules, err := dir.PeerRules(ctx)
		if err != nil || len(rules) != 1 || !slices.Equal(rules[0].Tools, []string{"*"}) {
			t.Fatalf("PeerRules: %+v err=%v", rules, err)
		}

		// Revoke missing machine must return CodeNotFound without invoking callback.
		if err := dir.RevokeMachine(ctx, c.NewMachineID()); !c.IsCode(err, c.CodeNotFound) {
			t.Fatalf("expected CodeNotFound on unknown machine revoke, got %v", err)
		}
		if len(revokedIDs) != 0 {
			t.Fatalf("unexpected onRevoke callback for missing machine: %v", revokedIDs)
		}

		// Revoke m1 invokes onRevoke and invalidates token.
		if err := dir.RevokeMachine(ctx, m1.ID); err != nil {
			t.Fatalf("RevokeMachine: %v", err)
		}
		if !slices.Equal(revokedIDs, []c.MachineID{m1.ID}) {
			t.Fatalf("onRevoke callback mismatch: got %v want [%s]", revokedIDs, m1.ID)
		}
		if _, err := dir.AuthenticateMachine(ctx, tok1); !c.IsCode(err, c.CodeUnauthenticated) {
			t.Fatalf("expected CodeUnauthenticated after revoke, got %v", err)
		}
	})

	t.Run("validation and not found errors", func(t *testing.T) {
		pool := openTestPool(t)
		dir := identity.NewPostgres(pool, nil, nil)

		if _, err := dir.CreateUser(ctx, "", c.RoleMember); !c.IsCode(err, c.CodeInvalidArgument) {
			t.Fatalf("empty name: %v", err)
		}
		if _, err := dir.CreateUser(ctx, "x", c.Role("superuser")); !c.IsCode(err, c.CodeInvalidArgument) {
			t.Fatalf("bad role: %v", err)
		}
		if _, err := dir.User(ctx, c.NewUserID()); !c.IsCode(err, c.CodeNotFound) {
			t.Fatalf("missing user: %v", err)
		}
		if _, err := dir.Machine(ctx, c.NewMachineID()); !c.IsCode(err, c.CodeNotFound) {
			t.Fatalf("missing machine: %v", err)
		}
		if _, err := dir.ResolveIM(ctx, c.IMIdentity{Platform: "telegram", UserID: "missing"}); !c.IsCode(err, c.CodeUnauthenticated) {
			t.Fatalf("unbound IM: %v", err)
		}
		if _, err := dir.AuthenticateMachine(ctx, "mt_unknown"); !c.IsCode(err, c.CodeUnauthenticated) {
			t.Fatalf("unknown token: %v", err)
		}
	})
}
