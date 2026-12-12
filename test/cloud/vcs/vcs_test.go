package vcs_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/vcs"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func newTestVCS(t *testing.T, auth bool) (*vcs.Server, *httptest.Server, *fakes.GrantStore, *fakes.Clock, string) {
	t.Helper()
	clock := fakes.NewClock()
	grants := fakes.NewGrantStore(clock)
	reposRoot := t.TempDir()

	cfg := vcs.Config{
		ReposRoot:          reposRoot,
		MaxConcurrentPacks: 3,
		Grants:             grants,
		Clock:              clock,
	}
	var token string
	if auth {
		dir := fakes.NewDirectory()
		u, err := dir.CreateUser(context.Background(), "alice", c.RoleMember)
		if err != nil {
			t.Fatal(err)
		}
		_, tok, err := dir.RegisterMachine(context.Background(), "m1", u.ID)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Dir = dir
		token = tok
	}

	srv := vcs.NewServer(cfg)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return srv, ts, grants, clock, token
}

func runGitCmd(t *testing.T, dir, token string, args ...string) (string, error) {
	t.Helper()
	base := []string{
		"-c", "core.autocrlf=false",
		"-c", "core.safecrlf=false",
		"-c", "user.name=tester",
		"-c", "user.email=tester@local",
	}
	if token != "" {
		base = append(base, "-c", "http.extraHeader=Authorization: Bearer "+token)
	}
	if dir != "" {
		base = append(base, "-C", dir)
	}
	cmd := exec.Command("git", append(base, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func seedCommit(t *testing.T, dir, file, content, msg string) string {
	t.Helper()
	p := filepath.Join(dir, file)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := runGitCmd(t, dir, "", "add", "-A"); err != nil {
		t.Fatalf("git add: %v\n%s", err, out)
	}
	if out, err := runGitCmd(t, dir, "", "commit", "-m", msg); err != nil {
		t.Fatalf("git commit: %v\n%s", err, out)
	}
	out, err := runGitCmd(t, dir, "", "rev-parse", "HEAD")
	if err != nil {
		t.Fatalf("rev-parse: %v\n%s", err, out)
	}
	return strings.TrimSpace(out)
}

func pktLine(s string) []byte {
	return []byte(fmt.Sprintf("%04x%s", len(s)+4, s))
}

func TestVCSBearerAuthAndPackSemaphore(t *testing.T) {
	_, ts, _, _, tok := newTestVCS(t, true)
	proj := c.NewProjectID()

	// Unauthenticated request rejected with 401.
	resp, err := http.Get(ts.URL + "/git/" + string(proj) + ".git/info/refs?service=git-upload-pack")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	// Authenticated request succeeds and lazily initializes bare repo.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/git/"+string(proj)+".git/info/refs?service=git-upload-pack", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with valid token, got %d", resp.StatusCode)
	}

	// Verify MaxConcurrentPacks=1 returns 503 when request context cancels while waiting.
	reposRoot := t.TempDir()
	srv := vcs.NewServer(vcs.Config{ReposRoot: reposRoot, MaxConcurrentPacks: 1})
	started := make(chan struct{})
	release := make(chan struct{})
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	// Wrap handler to hold slot cleanly.
	var once sync.Once
	blockingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("hold") == "1" {
			// Occupy the single pack slot via a custom slow request body to git-receive-pack or slow upload-pack.
			pr, pw := io.Pipe()
			r2 := r.Clone(r.Context())
			r2.Method = http.MethodPost
			r2.URL.Path = "/git/" + string(proj) + ".git/git-receive-pack"
			r2.Body = pr
			once.Do(func() { close(started) })
			go func() {
				<-release
				_ = pw.Close()
			}()
			mux.ServeHTTP(w, r2)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer blockingSrv.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = http.Get(blockingSrv.URL + "/git/" + string(proj) + ".git/info/refs?hold=1")
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, blockingSrv.URL+"/git/"+string(proj)+".git/info/refs?service=git-upload-pack", nil)
	resp2, err2 := http.DefaultClient.Do(req2)
	close(release)
	wg.Wait()
	if err2 == nil {
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 when pack slot saturated, got %d", resp2.StatusCode)
		}
	}
}

func TestVCSAppendOnlyGuards(t *testing.T) {
	_, ts, _, _, tok := newTestVCS(t, true)
	proj := c.NewProjectID()
	remoteURL := ts.URL + "/git/" + string(proj) + ".git"

	work := t.TempDir()
	if out, err := runGitCmd(t, "", "", "init", work); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	c1 := seedCommit(t, work, "a.txt", "v1", "commit 1")
	c2 := seedCommit(t, work, "a.txt", "v2", "commit 2")

	// Normal push to refs/heads/dev succeeds.
	if out, err := runGitCmd(t, work, tok, "push", remoteURL, c2+":refs/heads/dev"); err != nil {
		t.Fatalf("push dev failed: %v\n%s", err, out)
	}

	// 1. Direct push to refs/heads/main must be rejected.
	if out, err := runGitCmd(t, work, tok, "push", remoteURL, c2+":refs/heads/main"); err == nil {
		t.Fatalf("expected direct push to main to fail, succeeded:\n%s", out)
	}

	// 2. Ref deletion must be rejected.
	if out, err := runGitCmd(t, work, tok, "push", remoteURL, ":refs/heads/dev"); err == nil {
		t.Fatalf("expected ref deletion to fail, succeeded:\n%s", out)
	}

	// 3. Force-push (non-fast-forward back to c1) must be rejected.
	if out, err := runGitCmd(t, work, tok, "push", "--force", remoteURL, c1+":refs/heads/dev"); err == nil {
		t.Fatalf("expected force-push to older commit to fail, succeeded:\n%s", out)
	}

	// 4. Force-push (diverged new commit) must also be rejected.
	if out, err := runGitCmd(t, work, tok, "checkout", "--detach", c1); err != nil {
		t.Fatalf("checkout c1: %v\n%s", err, out)
	}
	c3 := seedCommit(t, work, "b.txt", "diverge", "commit 3")
	if out, err := runGitCmd(t, work, tok, "push", "--force", remoteURL, c3+":refs/heads/dev"); err == nil {
		t.Fatalf("expected force-push of diverged commit to fail, succeeded:\n%s", out)
	}

	// 5. Overwriting milestone tag must be rejected (first push succeeds, second rejected with 409).
	if out, err := runGitCmd(t, work, tok, "push", remoteURL, c2+":refs/tags/milestones/m1"); err != nil {
		t.Fatalf("first milestone tag push failed: %v\n%s", err, out)
	}
	if out, err := runGitCmd(t, work, tok, "push", "--force", remoteURL, c1+":refs/tags/milestones/m1"); err == nil {
		t.Fatalf("expected milestone tag overwrite to fail, succeeded:\n%s", out)
	}

	// 6. Direct HTTP pkt-line probe verifies exact 403/409 status codes from pre-CGI guard.
	cases := []struct {
		name string
		line string
		want int
	}{
		{"delete", c2 + " " + strings.Repeat("0", 40) + " refs/heads/dev\x00report-status\n", http.StatusForbidden},
		{"main", strings.Repeat("0", 40) + " " + c2 + " refs/heads/main\x00report-status\n", http.StatusForbidden},
		{"milestone_overwrite", c2 + " " + c1 + " refs/tags/milestones/m1\x00report-status\n", http.StatusConflict},
		{"non_ff_known", c2 + " " + c1 + " refs/heads/dev\x00report-status\n", http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var body bytes.Buffer
			body.Write(pktLine(tc.line))
			body.WriteString("0000")
			req, _ := http.NewRequest(http.MethodPost, remoteURL+"/git-receive-pack", &body)
			req.Header.Set("Authorization", "Bearer "+tok)
			req.Header.Set("Content-Type", "application/x-git-receive-pack-request")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("got HTTP %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}

func TestVCSPromoteAndTags(t *testing.T) {
	srv, ts, grants, clock, tok := newTestVCS(t, true)
	ctx := context.Background()
	proj := c.NewProjectID()
	remoteURL := ts.URL + "/git/" + string(proj) + ".git"

	work := t.TempDir()
	if out, err := runGitCmd(t, "", "", "init", work); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	c1 := seedCommit(t, work, "a.txt", "v1", "commit 1")
	cs1 := c.ChangesetFromHash(c1)
	if out, err := runGitCmd(t, work, tok, "push", remoteURL, c1+":refs/changesets/"+c1); err != nil {
		t.Fatalf("push changeset: %v\n%s", err, out)
	}

	// Promote without grant -> CodeDenied.
	if err := srv.Promote(ctx, proj, cs1, "main", ""); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied without grant, got %v", err)
	}

	// Expired grant -> CodeDenied.
	expGrant, _, err := grants.Issue(ctx, c.GrantScope{Project: proj, Changeset: cs1, Target: "main"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Minute)
	if err := srv.Promote(ctx, proj, cs1, "main", expGrant); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for expired grant, got %v", err)
	}

	// Valid grant -> succeeds.
	grant, _, err := grants.Issue(ctx, c.GrantScope{Project: proj, Changeset: cs1, Target: "main"}, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Promote(ctx, proj, cs1, "main", grant); err != nil {
		t.Fatalf("Promote failed: %v", err)
	}

	// Replay same grant -> CodeDenied.
	if err := srv.Promote(ctx, proj, cs1, "main", grant); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied on grant replay, got %v", err)
	}

	// Verify refs/heads/main moved to c1.
	out, err := runGitCmd(t, "", tok, "ls-remote", remoteURL, "refs/heads/main")
	if err != nil {
		t.Fatalf("ls-remote main: %v\n%s", err, out)
	}
	if !strings.HasPrefix(strings.TrimSpace(out), c1) {
		t.Fatalf("expected main at %s, got %q", c1, out)
	}

	// Tag and ResolveTag + conflict check.
	if err := srv.Tag(ctx, proj, cs1, "v1.0.0"); err != nil {
		t.Fatalf("Tag: %v", err)
	}
	if err := srv.Tag(ctx, proj, cs1, "v1.0.0"); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("expected CodeConflict on duplicate tag, got %v", err)
	}
	gotID, err := srv.ResolveTag(ctx, proj, "v1.0.0")
	if err != nil || gotID != cs1 {
		t.Fatalf("ResolveTag got %s (%v), want %s", gotID, err, cs1)
	}
}
