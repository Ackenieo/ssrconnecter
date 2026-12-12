package imgw_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/imgw"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

type testIM struct {
	*fakes.IM
	asked chan c.ConfirmPrompt
	sent  chan fakes.SentMessage
}

func newTestIM() *testIM {
	return &testIM{
		IM:    fakes.NewIM(),
		asked: make(chan c.ConfirmPrompt, 8),
		sent:  make(chan fakes.SentMessage, 16),
	}
}

func (t *testIM) Send(ctx context.Context, chat c.IMChat, text string) (c.IMMessageRef, error) {
	ref, err := t.IM.Send(ctx, chat, text)
	if err == nil {
		t.sent <- fakes.SentMessage{Ref: ref, Text: text}
	}
	return ref, err
}

func (t *testIM) AskConfirm(ctx context.Context, p c.ConfirmPrompt) (c.IMMessageRef, error) {
	ref, err := t.IM.AskConfirm(ctx, p)
	if err == nil {
		t.asked <- p
	}
	return ref, err
}

type testAudit struct {
	*fakes.Audit
	events chan c.AuditEvent
}

func newTestAudit(clk c.Clock) *testAudit {
	return &testAudit{
		Audit:  fakes.NewAudit(clk),
		events: make(chan c.AuditEvent, 16),
	}
}

func (a *testAudit) Append(ctx context.Context, e c.AuditEvent) error {
	if err := a.Audit.Append(ctx, e); err != nil {
		return err
	}
	a.events <- e
	return nil
}

type testEnv struct {
	clk    *fakes.Clock
	dir    *fakes.Directory
	tasks  *fakes.Tasks
	audit  *testAudit
	grants *fakes.GrantStore
	im     *testIM
	gw     *imgw.Gateway
}

func newTestEnv(proj c.ProjectID) *testEnv {
	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	audit := newTestAudit(clk)
	grants := fakes.NewGrantStore(clk)
	im := newTestIM()
	gw := imgw.NewGateway(imgw.Config{DefaultProject: proj}, imgw.Deps{
		IM:     im,
		Dir:    dir,
		Tasks:  tasks,
		Audit:  audit,
		Clock:  clk,
		Grants: grants,
	})
	return &testEnv{
		clk: clk, dir: dir, tasks: tasks,
		audit: audit, grants: grants, im: im, gw: gw,
	}
}

func startGateway(t *testing.T, gw *imgw.Gateway) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- gw.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-errCh; err != nil {
			t.Errorf("gateway.Run returned unexpected error: %v", err)
		}
	})
	return ctx
}

func awaitSent(t *testing.T, ch <-chan fakes.SentMessage) fakes.SentMessage {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for outbound IM message")
		return fakes.SentMessage{}
	}
}

func bindThroughGateway(t *testing.T, ctx context.Context, env *testEnv, user c.User, who c.IMIdentity, chat c.IMChat) {
	t.Helper()
	code, err := env.dir.CreateBindCode(ctx, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		env.im.SimulateInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: "bind", Args: code})
		select {
		case m := <-env.im.sent:
			if !strings.Contains(m.Text, "bound "+user.Name) {
				t.Fatalf("unexpected bind reply: %q", m.Text)
			}
			select {
			case ev := <-env.audit.events:
				if ev.Kind != c.AuditUserBind || ev.Actor != string(user.ID) || !ev.Allowed {
					t.Fatalf("unexpected bind audit: %+v", ev)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("expected AuditUserBind")
			}
			return
		case <-time.After(2 * time.Millisecond):
		}
	}
	t.Fatal("gateway did not attach inbound handler in time")
}

func TestGatewayCommandsBindTaskStatusCancel(t *testing.T) {
	proj := c.NewProjectID()
	env := newTestEnv(proj)
	ctx := startGateway(t, env.gw)

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := env.dir.CreateUser(ctx, "bob", c.RoleMember)

	aliceID := c.IMIdentity{Platform: "telegram", UserID: "1001"}
	aliceChat := c.IMChat{Platform: "telegram", ChatID: "1001"}
	bobID := c.IMIdentity{Platform: "telegram", UserID: "2002"}
	bobChat := c.IMChat{Platform: "telegram", ChatID: "2002"}

	bindThroughGateway(t, ctx, env, alice, aliceID, aliceChat)

	// Unbound user cannot submit /task.
	env.im.SimulateInbound(ctx, c.IMInbound{From: bobID, Chat: bobChat, Command: "task", Args: "hello"})
	if m := awaitSent(t, env.im.sent); !strings.Contains(m.Text, "auth required") {
		t.Fatalf("expected auth required for unbound user, got %q", m.Text)
	}

	// Bound user submits /task.
	env.im.SimulateInbound(ctx, c.IMInbound{From: aliceID, Chat: aliceChat, Command: "task", Args: "build server"})
	taskMsg := awaitSent(t, env.im.sent)
	if !strings.Contains(taskMsg.Text, "[queued]") {
		t.Fatalf("expected queued status message, got %q", taskMsg.Text)
	}

	userTasks, err := env.tasks.ListByUser(ctx, alice.ID, true)
	if err != nil || len(userTasks) != 1 {
		t.Fatalf("expected 1 submitted task, got %d, err=%v", len(userTasks), err)
	}
	task := userTasks[0]
	if task.Project != proj || task.Prompt != "build server" {
		t.Fatalf("unexpected task fields: %+v", task)
	}

	mA, _, _ := env.dir.RegisterMachine(ctx, "laptop", alice.ID)
	claimed, _ := env.tasks.Claim(ctx, mA.ID, task.ID)
	_ = env.tasks.Start(ctx, mA.ID, task.ID, claimed.Lease.Epoch)
	snapChg := c.ChangesetFromHash("deadbeef1234")
	snapData, _ := json.Marshal(c.SnapshotEvent{Changeset: snapChg, Reason: "wip"})
	_ = env.tasks.RecordEvent(ctx, mA.ID, c.TaskEvent{
		Task: task.ID, Epoch: claimed.Lease.Epoch, Seq: 1, Kind: c.EventSnapshot, At: env.clk.Now(), Data: snapData,
	})

	// /status reports state and HeadChangeset.
	env.im.SimulateInbound(ctx, c.IMInbound{From: aliceID, Chat: aliceChat, Command: "status", Args: string(task.ID)})
	statusMsg := awaitSent(t, env.im.sent)
	if !strings.Contains(statusMsg.Text, "[running]") || !strings.Contains(statusMsg.Text, string(snapChg)) {
		t.Fatalf("expected running + head changeset in status, got %q", statusMsg.Text)
	}

	// Bind bob and verify bob cannot cancel alice's task.
	bindThroughGateway(t, ctx, env, bob, bobID, bobChat)
	env.im.SimulateInbound(ctx, c.IMInbound{From: bobID, Chat: bobChat, Command: "cancel", Args: string(task.ID)})
	if m := awaitSent(t, env.im.sent); !strings.Contains(m.Text, "cancel failed") {
		t.Fatalf("expected cancel denied for bob, got %q", m.Text)
	}

	// Alice cancels her task.
	env.im.SimulateInbound(ctx, c.IMInbound{From: aliceID, Chat: aliceChat, Command: "cancel", Args: string(task.ID)})
	if m := awaitSent(t, env.im.sent); !strings.Contains(m.Text, "cancelled task "+string(task.ID)) {
		t.Fatalf("expected cancel confirmation, got %q", m.Text)
	}
	gotTask, _ := env.tasks.Get(ctx, task.ID)
	if gotTask.State != c.TaskCancelled {
		t.Fatalf("expected task cancelled, got %s", gotTask.State)
	}
}

func TestGatewayProgressDebounceCoalescing(t *testing.T) {
	env := newTestEnv(c.NewProjectID())
	ctx := startGateway(t, env.gw)

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	aliceID := c.IMIdentity{Platform: "telegram", UserID: "101"}
	aliceChat := c.IMChat{Platform: "telegram", ChatID: "101"}
	bindThroughGateway(t, ctx, env, alice, aliceID, aliceChat)

	env.im.SimulateInbound(ctx, c.IMInbound{From: aliceID, Chat: aliceChat, Command: "task", Args: "run tests"})
	initial := awaitSent(t, env.im.sent)

	tasks, _ := env.tasks.ListByUser(ctx, alice.ID, true)
	taskID := tasks[0].ID

	// Burst updates within 5s window: all must coalesce without calling Edit.
	for i, msg := range []string{"step 1", "step 2", "step 3"} {
		if i > 0 {
			env.clk.Advance(1 * time.Second)
		}
		if err := env.gw.NotifyTaskProgress(ctx, taskID, msg); err != nil {
			t.Fatalf("NotifyTaskProgress(%s): %v", msg, err)
		}
	}

	msgs := env.im.Messages()
	last := msgs[len(msgs)-1]
	if last.Ref.MessageID != initial.Ref.MessageID || last.Edits != 0 {
		t.Fatalf("expected 0 edits before 5s debounce elapses, got %+v", last)
	}

	// Advance to 5s and flush -> single edit with latest buffered text.
	env.clk.Advance(3 * time.Second)
	if err := env.gw.FlushProgress(ctx); err != nil {
		t.Fatalf("FlushProgress: %v", err)
	}

	msgs = env.im.Messages()
	last = msgs[len(msgs)-1]
	if last.Edits != 1 || last.Text != "step 3" {
		t.Fatalf("expected 1 edit with 'step 3', got edits=%d text=%q", last.Edits, last.Text)
	}

	// Next update within 5s is buffered; update at >=5s edits immediately.
	env.clk.Advance(2 * time.Second)
	if err := env.gw.NotifyTaskProgress(ctx, taskID, "step 4"); err != nil {
		t.Fatal(err)
	}
	if msgs := env.im.Messages(); msgs[len(msgs)-1].Edits != 1 {
		t.Fatalf("expected still 1 edit at +2s, got %d", msgs[len(msgs)-1].Edits)
	}

	env.clk.Advance(3 * time.Second)
	if err := env.gw.NotifyTaskProgress(ctx, taskID, "step 5"); err != nil {
		t.Fatal(err)
	}
	msgs = env.im.Messages()
	last = msgs[len(msgs)-1]
	if last.Edits != 2 || last.Text != "step 5" {
		t.Fatalf("expected 2 edits with 'step 5', got edits=%d text=%q", last.Edits, last.Text)
	}
}

func TestGatewayConfirmAuthorizationAndGrant(t *testing.T) {
	proj := c.NewProjectID()
	env := newTestEnv(proj)
	ctx := startGateway(t, env.gw)

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	admin, _ := env.dir.CreateUser(ctx, "boss", c.RoleAdmin)
	strangerIM := c.IMIdentity{Platform: "telegram", UserID: "999"}
	aliceIM := c.IMIdentity{Platform: "telegram", UserID: "111"}
	aliceChat := c.IMChat{Platform: "telegram", ChatID: "111"}
	adminIM := c.IMIdentity{Platform: "telegram", UserID: "222"}

	bindThroughGateway(t, ctx, env, alice, aliceIM, aliceChat)
	bindThroughGateway(t, ctx, env, admin, adminIM, c.IMChat{Platform: "telegram", ChatID: "222"})

	mA, _, _ := env.dir.RegisterMachine(ctx, "alice-box", alice.ID)
	chg := c.ChangesetFromHash("cafe1234")
	task := c.Task{ID: c.NewTaskID(), CreatedBy: alice.ID, Project: proj, HeadChangeset: chg}
	cfmID := c.NewConfirmID()
	req := c.ConfirmRequest{
		Confirm: cfmID, Task: task.ID, Epoch: 1,
		Tool: c.ToolPromote, Summary: "Approve promote " + string(chg) + " -> main?",
	}

	type confirmOut struct {
		res c.ConfirmResult
		err error
	}
	outCh := make(chan confirmOut, 1)
	go func() {
		res, err := env.gw.RequestConfirm(ctx, req, task, mA)
		outCh <- confirmOut{res: res, err: err}
	}()

	select {
	case p := <-env.im.asked:
		if p.Confirm != cfmID || p.Chat != aliceChat {
			t.Fatalf("unexpected confirm prompt: %+v", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for AskConfirm")
	}

	// Unbound stranger and non-owner admin must both be blocked with AuditAuthDenied.
	for _, attempt := range []c.IMIdentity{strangerIM, adminIM} {
		env.im.SimulateInbound(ctx, c.IMInbound{From: attempt, Chat: aliceChat, Confirm: cfmID, Approved: true})
		select {
		case ev := <-env.audit.events:
			if ev.Kind != c.AuditAuthDenied || ev.Allowed {
				t.Fatalf("expected AuditAuthDenied for %+v, got %+v", attempt, ev)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("expected AuditAuthDenied for %+v", attempt)
		}
	}

	select {
	case out := <-outCh:
		t.Fatalf("RequestConfirm returned prematurely: %+v", out)
	default:
	}

	// Task creator Alice approves -> returns single-use Grant.
	env.im.SimulateInbound(ctx, c.IMInbound{From: aliceIM, Chat: aliceChat, Confirm: cfmID, Approved: true})

	var res c.ConfirmResult
	select {
	case out := <-outCh:
		if out.err != nil {
			t.Fatalf("RequestConfirm failed: %v", out.err)
		}
		res = out.res
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RequestConfirm result")
	}

	if !res.Approved || res.By != alice.ID || res.Grant == "" {
		t.Fatalf("expected approved result with grant, got %+v", res)
	}
	if gotTTL := res.ExpiresAt.Sub(env.clk.Now()); gotTTL != 10*time.Minute {
		t.Fatalf("expected 10m grant TTL, got %v", gotTTL)
	}

	scope := c.GrantScope{Project: proj, Changeset: chg, Target: "main"}
	if err := env.grants.Consume(ctx, scope, res.Grant); err != nil {
		t.Fatalf("Consume grant failed: %v", err)
	}
	if err := env.grants.Consume(ctx, scope, res.Grant); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected reused grant denied, got %v", err)
	}

	ev := <-env.audit.events
	if ev.Kind != c.AuditConfirm || !ev.Allowed || ev.Actor != string(alice.ID) {
		t.Fatalf("expected AuditConfirm(allowed=true), got %+v", ev)
	}
}

func TestGatewayConfirmDenyTimeoutAndNoBoundChat(t *testing.T) {
	proj := c.NewProjectID()
	env := newTestEnv(proj)
	ctx := startGateway(t, env.gw)

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := env.dir.CreateUser(ctx, "bob", c.RoleMember)
	mB, _, _ := env.dir.RegisterMachine(ctx, "bob-box", bob.ID)

	// 1. Creator has no bound chat -> Approved=false + AuditConfirm(false).
	noChatTask := c.Task{ID: c.NewTaskID(), CreatedBy: bob.ID, Project: proj}
	res, err := env.gw.RequestConfirm(ctx, c.ConfirmRequest{
		Confirm: c.NewConfirmID(), Task: noChatTask.ID, Epoch: 1, Tool: c.ToolPromote, Summary: "promote",
	}, noChatTask, mB)
	if err != nil || res.Approved {
		t.Fatalf("expected clean deny when no bound chat, got res=%+v err=%v", res, err)
	}
	if ev := <-env.audit.events; ev.Kind != c.AuditConfirm || ev.Allowed {
		t.Fatalf("expected AuditConfirm(allowed=false), got %+v", ev)
	}

	// Bind Alice and Bob.
	aliceIM := c.IMIdentity{Platform: "telegram", UserID: "333"}
	aliceChat := c.IMChat{Platform: "telegram", ChatID: "333"}
	bobIM := c.IMIdentity{Platform: "telegram", UserID: "444"}
	bindThroughGateway(t, ctx, env, alice, aliceIM, aliceChat)
	bindThroughGateway(t, ctx, env, bob, bobIM, c.IMChat{Platform: "telegram", ChatID: "444"})

	// 2. Machine owner Bob explicitly denies Alice's task -> Approved=false, By=bob.ID.
	task := c.Task{ID: c.NewTaskID(), CreatedBy: alice.ID, Project: proj}
	denyID := c.NewConfirmID()
	denyCh := make(chan c.ConfirmResult, 1)
	go func() {
		r, err := env.gw.RequestConfirm(ctx, c.ConfirmRequest{
			Confirm: denyID, Task: task.ID, Epoch: 1, Tool: c.ToolPromote, Summary: "promote",
		}, task, mB)
		if err != nil {
			t.Errorf("RequestConfirm unexpected error: %v", err)
		}
		denyCh <- r
	}()
	<-env.im.asked
	env.im.SimulateInbound(ctx, c.IMInbound{From: bobIM, Chat: aliceChat, Confirm: denyID, Approved: false})
	if r := <-denyCh; r.Approved || r.By != bob.ID {
		t.Fatalf("expected explicit deny by machine owner bob, got %+v", r)
	}
	if ev := <-env.audit.events; ev.Kind != c.AuditConfirm || ev.Allowed || ev.Actor != string(bob.ID) {
		t.Fatalf("expected AuditConfirm(allowed=false, actor=bob), got %+v", ev)
	}

	// 3. ConfirmTimeout (5m) elapses via fake clock -> defaults to deny.
	timeoutID := c.NewConfirmID()
	resCh := make(chan c.ConfirmResult, 1)
	go func() {
		r, err := env.gw.RequestConfirm(ctx, c.ConfirmRequest{
			Confirm: timeoutID, Task: task.ID, Epoch: 1, Tool: c.ToolPromote, Summary: "promote",
		}, task, mB)
		if err != nil {
			t.Errorf("RequestConfirm unexpected error: %v", err)
		}
		resCh <- r
	}()

	<-env.im.asked
	env.clk.Advance(imgw.ConfirmTimeout)

	select {
	case r := <-resCh:
		if r.Approved || r.Confirm != timeoutID {
			t.Fatalf("expected timeout deny, got %+v", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ConfirmTimeout result")
	}
	if ev := <-env.audit.events; ev.Kind != c.AuditConfirm || ev.Allowed {
		t.Fatalf("expected AuditConfirm(allowed=false) on timeout, got %+v", ev)
	}
}
