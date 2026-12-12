package wsclient_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/machine-mesh/mesh/cloud/vcs"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/contracttest"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func newGitTestEnv(t *testing.T) (c.Workspace, *vcs.Server, *fakes.GrantStore, string, string) {
	t.Helper()
	clock := fakes.NewClock()
	dir := fakes.NewDirectory()
	grants := fakes.NewGrantStore(clock)

	u, err := dir.CreateUser(context.Background(), "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	_, tok, err := dir.RegisterMachine(context.Background(), "win-box", u.ID)
	if err != nil {
		t.Fatal(err)
	}

	reposRoot := t.TempDir()
	vcsSrv := vcs.NewServer(vcs.Config{
		ReposRoot:          reposRoot,
		MaxConcurrentPacks: 3,
		Dir:                dir,
		Grants:             grants,
		Clock:              clock,
	})
	mux := http.NewServeMux()
	vcsSrv.RegisterRoutes(mux)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	ws, err := wsclient.NewGit(wsclient.Config{
		RemoteBaseURL: ts.URL + "/git",
		Token:         tok,
		CacheDir:      filepath.Join(t.TempDir(), "cache"),
		WorktreesDir:  filepath.Join(t.TempDir(), "worktrees"),
	}, clock)
	if err != nil {
		t.Fatal(err)
	}
	return ws, vcsSrv, grants, reposRoot, tok
}

func TestGitWorkspaceConformance(t *testing.T) {
	contracttest.RunWorkspace(t, func(t *testing.T) contracttest.WorkspaceMutator {
		ws, _, _, _, _ := newGitTestEnv(t)
		var mu sync.Mutex
		roots := map[c.WorkspaceID]string{}

		return contracttest.WorkspaceMutator{
			WS: &rootTrackingWS{Workspace: ws, mu: &mu, roots: roots},
			Write: func(id c.WorkspaceID, relPath, content string) error {
				mu.Lock()
				root := roots[id]
				mu.Unlock()
				p := filepath.Join(root, filepath.FromSlash(relPath))
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					return err
				}
				return os.WriteFile(p, []byte(content), 0o644)
			},
			Read: func(id c.WorkspaceID, relPath string) (string, error) {
				mu.Lock()
				root := roots[id]
				mu.Unlock()
				b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(relPath)))
				if err != nil {
					return "", err
				}
				return string(b), nil
			},
		}
	})
}

type rootTrackingWS struct {
	c.Workspace
	mu    *sync.Mutex
	roots map[c.WorkspaceID]string
}

func (r *rootTrackingWS) Open(ctx context.Context, req c.OpenRequest) (c.WorkspaceHandle, error) {
	h, err := r.Workspace.Open(ctx, req)
	if err == nil {
		r.mu.Lock()
		r.roots[h.ID] = h.Root
		r.mu.Unlock()
	}
	return h, err
}

func TestGitTrailersDiffTruncationCloseAndPromote(t *testing.T) {
	ws, vcsSrv, grants, _, _ := newGitTestEnv(t)
	ctx := context.Background()
	proj := c.NewProjectID()
	task := c.NewTaskID()
	mach := c.NewMachineID()
	user := c.NewUserID()
	agent := c.NewAgentID()
	toolCall := c.NewToolCallID()

	h, err := ws.Open(ctx, c.OpenRequest{Project: proj, Task: task, Machine: mach, User: user})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.Root, "big.txt"), []byte("line1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	s1, err := ws.Snapshot(ctx, h.ID, c.SnapshotMeta{
		Agent:    agent,
		ToolCall: toolCall,
		Reason:   "initial seed",
	})
	if err != nil || !s1.Created {
		t.Fatalf("s1: %+v %v", s1, err)
	}

	gotCS, err := ws.Get(ctx, proj, s1.Changeset)
	if err != nil {
		t.Fatal(err)
	}
	if gotCS.Meta.Task != task || gotCS.Meta.Machine != mach || gotCS.Meta.User != user ||
		gotCS.Meta.Agent != agent || gotCS.Meta.ToolCall != toolCall || gotCS.Meta.Reason != "initial seed" {
		t.Fatalf("unexpected Get meta: %+v", gotCS.Meta)
	}

	// Write > MaxToolOutput bytes and verify Diff truncates Patch cleanly.
	big := strings.Repeat("x", c.MaxToolOutput+4096)
	if err := os.WriteFile(filepath.Join(h.Root, "big.txt"), []byte(big), 0o644); err != nil {
		t.Fatal(err)
	}
	// Close(discard=false) must auto-snapshot and remove worktree dir.
	if err := ws.Close(ctx, h.ID, false); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(h.Root); !os.IsNotExist(err) {
		t.Fatalf("worktree %s still exists after Close", h.Root)
	}

	// Promote s1 to main and verify fresh Open(Base="") starts at s1.
	grant, _, err := grants.Issue(ctx, c.GrantScope{Project: proj, Changeset: s1.Changeset, Target: "main"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := vcsSrv.Promote(ctx, proj, s1.Changeset, "main", grant); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	hMain, err := ws.Open(ctx, c.OpenRequest{Project: proj, Task: task, Machine: mach, User: user})
	if err != nil {
		t.Fatal(err)
	}
	if hMain.Base != s1.Changeset {
		t.Fatalf("expected Base=%s on promoted main, got %s", s1.Changeset, hMain.Base)
	}
	s2, err := ws.Snapshot(ctx, hMain.ID, c.SnapshotMeta{Reason: "noop"})
	if err != nil || s2.Created {
		t.Fatalf("expected noop snapshot at promoted main, got %+v %v", s2, err)
	}

	// Verify Diff truncation between s1 and auto-closed snapshot (find child via second edit).
	if err := os.WriteFile(filepath.Join(hMain.Root, "big.txt"), []byte(big), 0o644); err != nil {
		t.Fatal(err)
	}
	sBig, err := ws.Snapshot(ctx, hMain.ID, c.SnapshotMeta{Reason: "huge edit"})
	if err != nil {
		t.Fatal(err)
	}
	diff, err := ws.Diff(ctx, proj, s1.Changeset, sBig.Changeset)
	if err != nil {
		t.Fatal(err)
	}
	if !diff.Truncated || len(diff.Patch) != c.MaxToolOutput {
		t.Fatalf("expected truncated diff of %d bytes, got truncated=%v len=%d", c.MaxToolOutput, diff.Truncated, len(diff.Patch))
	}
	_ = ws.Close(ctx, hMain.ID, true)
}

func TestGitOfflineQueueAndFlush(t *testing.T) {
	ctx := context.Background()
	clock := fakes.NewClock()
	reposRoot := t.TempDir()
	proj := c.NewProjectID()

	// Start server, open workspace, seed initial commit, then shut down server.
	srv1 := vcs.NewServer(vcs.Config{ReposRoot: reposRoot, Clock: clock})
	mux1 := http.NewServeMux()
	srv1.RegisterRoutes(mux1)
	ts1 := httptest.NewServer(mux1)
	addr := ts1.Listener.Addr().String()

	cacheDir := filepath.Join(t.TempDir(), "cache")
	worktreesDir := filepath.Join(t.TempDir(), "worktrees")
	ws, err := wsclient.NewGit(wsclient.Config{
		RemoteBaseURL: "http://" + addr + "/git",
		CacheDir:      cacheDir,
		WorktreesDir:  worktreesDir,
	}, clock)
	if err != nil {
		t.Fatal(err)
	}

	h, err := ws.Open(ctx, c.OpenRequest{Project: proj, Task: c.NewTaskID(), Machine: c.NewMachineID(), User: c.NewUserID()})
	if err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(h.Root, "file.txt"), []byte("online\n"), 0o644)
	sOnline, err := ws.Snapshot(ctx, h.ID, c.SnapshotMeta{Reason: "online"})
	if err != nil || sOnline.Pending {
		t.Fatalf("online snapshot: %+v %v", sOnline, err)
	}

	// Simulate disconnect by closing server.
	ts1.Close()

	_ = os.WriteFile(filepath.Join(h.Root, "file.txt"), []byte("offline\n"), 0o644)
	sOffline, err := ws.Snapshot(ctx, h.ID, c.SnapshotMeta{Reason: "offline"})
	if err != nil {
		t.Fatalf("offline snapshot failed: %v", err)
	}
	if !sOffline.Created || !sOffline.Pending {
		t.Fatalf("expected Created=true Pending=true, got %+v", sOffline)
	}
	if err := ws.Close(ctx, h.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cacheDir, "pending.jsonl")); err != nil {
		t.Fatalf("expected pending.jsonl to exist while offline: %v", err)
	}

	// Reconnect on a new server pointing to same ReposRoot; a fresh client on the
	// new URL should see sOffline once ws flushes its pending queue.
	srv2 := vcs.NewServer(vcs.Config{ReposRoot: reposRoot, Clock: clock})
	mux2 := http.NewServeMux()
	srv2.RegisterRoutes(mux2)
	ts2 := httptest.NewServer(mux2)
	defer ts2.Close()

	// Re-create ws pointing to ts2 with the SAME cacheDir so pending.jsonl is flushed.
	wsReconnected, err := wsclient.NewGit(wsclient.Config{
		RemoteBaseURL: ts2.URL + "/git",
		CacheDir:      cacheDir,
		WorktreesDir:  worktreesDir,
	}, clock)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := wsReconnected.Open(ctx, c.OpenRequest{Project: proj, Base: sOnline.Changeset, Task: c.NewTaskID(), Machine: c.NewMachineID(), User: c.NewUserID()})
	if err != nil {
		t.Fatal(err)
	}
	_ = wsReconnected.Close(ctx, h2.ID, true)

	if _, err := os.Stat(filepath.Join(cacheDir, "pending.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("expected pending.jsonl to be removed after flush, stat err=%v", err)
	}

	// Verify from a brand-new wsclient with clean CacheDir that sOffline reached the remote.
	freshWS, err := wsclient.NewGit(wsclient.Config{
		RemoteBaseURL: ts2.URL + "/git",
		CacheDir:      filepath.Join(t.TempDir(), "fresh-cache"),
		WorktreesDir:  filepath.Join(t.TempDir(), "fresh-wt"),
	}, clock)
	if err != nil {
		t.Fatal(err)
	}
	cs, err := freshWS.Get(ctx, proj, sOffline.Changeset)
	if err != nil {
		t.Fatalf("freshWS.Get offline changeset after flush: %v", err)
	}
	if cs.Meta.Reason != "offline" {
		t.Fatalf("expected reason 'offline', got %q", cs.Meta.Reason)
	}
}
