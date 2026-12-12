package broker_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/machine-mesh/mesh/cloud/broker"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

type testEnv struct {
	clk     *fakes.Clock
	dir     *fakes.Directory
	tasks   *fakes.Tasks
	mem     *fakes.Memory
	audit   *fakes.Audit
	grants  *fakes.GrantStore
	ws      *fakes.Workspace
	confirm *stubConfirmGate
	router  *broker.Router
	srv     *broker.Server
	httpSrv *httptest.Server
}

type stubConfirmGate struct {
	fn func(ctx context.Context, req c.ConfirmRequest, task c.Task, m c.Machine) (c.ConfirmResult, error)
}

func (g *stubConfirmGate) RequestConfirm(ctx context.Context, req c.ConfirmRequest, task c.Task, m c.Machine) (c.ConfirmResult, error) {
	return g.fn(ctx, req, task, m)
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	mem := fakes.NewMemory(clk)
	audit := fakes.NewAudit(clk)
	grants := fakes.NewGrantStore(clk)
	ws := fakes.NewWorkspace(clk)
	confirm := &stubConfirmGate{
		fn: func(_ context.Context, req c.ConfirmRequest, task c.Task, _ c.Machine) (c.ConfirmResult, error) {
			return c.ConfirmResult{Confirm: req.Confirm, Approved: true, By: task.CreatedBy}, nil
		},
	}
	deps := broker.Deps{
		Dir:     dir,
		Tasks:   tasks,
		Mem:     mem,
		Audit:   audit,
		Clock:   clk,
		Grants:  grants,
		Confirm: confirm,
		VCS:     ws,
	}
	router := broker.NewRouter(deps)
	srv := broker.NewServer(deps, router)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	httpSrv := httptest.NewServer(mux)
	t.Cleanup(func() {
		srv.Close()
		httpSrv.Close()
	})
	return &testEnv{
		clk: clk, dir: dir, tasks: tasks, mem: mem, audit: audit,
		grants: grants, ws: ws, confirm: confirm,
		router: router, srv: srv, httpSrv: httpSrv,
	}
}

func wsURL(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http") + "/v1/machine/connect"
}

func dialMachine(t *testing.T, httpURL, token string, hello c.Hello) (*websocket.Conn, c.Welcome) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, _, err := websocket.Dial(ctx, wsURL(httpURL), &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}},
	})
	if err != nil {
		t.Fatalf("websocket.Dial: %v", err)
	}
	conn.SetReadLimit(256 << 10)
	t.Cleanup(func() { _ = conn.Close(websocket.StatusNormalClosure, "test done") })

	hEnv, _ := c.NewEnvelope(c.MsgHello, hello)
	if err := wsjson.Write(ctx, conn, hEnv); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	var wEnv c.Envelope
	if err := wsjson.Read(ctx, conn, &wEnv); err != nil {
		t.Fatalf("read welcome: %v", err)
	}
	if wEnv.Type != c.MsgWelcome {
		t.Fatalf("expected welcome, got %s", wEnv.Type)
	}
	var w c.Welcome
	if err := wEnv.Decode(&w); err != nil {
		t.Fatalf("decode welcome: %v", err)
	}
	return conn, w
}

func readEnv(t *testing.T, conn *websocket.Conn) c.Envelope {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var env c.Envelope
	if err := wsjson.Read(ctx, conn, &env); err != nil {
		t.Fatalf("wsjson.Read: %v", err)
	}
	return env
}

func writeEnv(t *testing.T, conn *websocket.Conn, typ c.MsgType, payload any) c.MessageID {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	env, err := c.NewEnvelope(typ, payload)
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	if err := wsjson.Write(ctx, conn, env); err != nil {
		t.Fatalf("wsjson.Write: %v", err)
	}
	return env.ID
}

func TestHandshakeAbandonAndPendingOffers(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	// Unauthenticated request rejected with 401.
	resp, err := http.Get(env.httpSrv.URL + "/v1/machine/connect")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	u, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	m, tok, _ := env.dir.RegisterMachine(ctx, "box-1", u.ID)

	// Task 1: queued offer waiting for box-1.
	queuedTask, err := env.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: u.ID, Project: c.NewProjectID(), Prompt: "queued work", TargetMachine: m.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Task 2: claimed previously, then expired -> stale epoch in Hello.Running.
	staleTask, _ := env.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: u.ID, Project: c.NewProjectID(), Prompt: "stale work", TargetMachine: m.ID,
	})
	claimed, _ := env.tasks.Claim(ctx, m.ID, staleTask.ID)
	_ = env.tasks.Start(ctx, m.ID, staleTask.ID, claimed.Lease.Epoch)
	env.clk.Advance(c.LeaseDuration + time.Second)
	_, _ = env.tasks.ExpireLeases(ctx)

	conn, welcome := dialMachine(t, env.httpSrv.URL, tok, c.Hello{
		Machine:      m.ID,
		Capabilities: []string{"os:windows", "gpu"},
		Tools:        []string{c.ToolConsoleExec, c.ToolWorkspaceDiff},
		Running:      []c.RunningTask{{Task: staleTask.ID, Epoch: claimed.Lease.Epoch}},
	})
	_ = conn

	if !env.router.Online(m.ID) {
		t.Fatal("expected machine online after handshake")
	}
	if !slices.Contains(welcome.Abandon, staleTask.ID) {
		t.Fatalf("expected stale task %s in Welcome.Abandon, got %v", staleTask.ID, welcome.Abandon)
	}
	if len(welcome.PendingOffers) != 1 || welcome.PendingOffers[0].Task != queuedTask.ID {
		t.Fatalf("expected pending offer %s, got %+v", queuedTask.ID, welcome.PendingOffers)
	}
	updatedM, _ := env.dir.Machine(ctx, m.ID)
	if !slices.Equal(updatedM.Capabilities, []string{"os:windows", "gpu"}) {
		t.Fatalf("capabilities not synced: %v", updatedM.Capabilities)
	}
	if !hasAuditKind(env.audit.Events(), c.AuditMachineConnect) {
		t.Fatal("missing AuditMachineConnect event")
	}
}

func TestOfferClaimBriefLifecycleAndCancel(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	u, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	m1, tok1, _ := env.dir.RegisterMachine(ctx, "m1", u.ID)
	m2, tok2, _ := env.dir.RegisterMachine(ctx, "m2", u.ID)
	proj := c.NewProjectID()
	_, _ = env.mem.Write(ctx, c.MemoryEntry{
		Scope: c.MemoryScope{Kind: c.ScopeProject, Ref: string(proj)},
		Text:  "use table driven tests", CreatedBy: u.ID,
	})

	c1, _ := dialMachine(t, env.httpSrv.URL, tok1, c.Hello{Machine: m1.ID})
	c2, _ := dialMachine(t, env.httpSrv.URL, tok2, c.Hello{Machine: m2.ID})

	task, err := env.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: u.ID, Project: proj, Prompt: "run tests",
	})
	if err != nil {
		t.Fatal(err)
	}
	env.srv.NotifyOffer(ctx, task)

	// Both machines receive MsgTaskOffer.
	o1 := readEnv(t, c1)
	o2 := readEnv(t, c2)
	if o1.Type != c.MsgTaskOffer || o2.Type != c.MsgTaskOffer {
		t.Fatalf("expected task.offer, got %s and %s", o1.Type, o2.Type)
	}

	// m1 claims first -> Granted=true with compiled Brief; m2 claims -> Granted=false.
	id1 := writeEnv(t, c1, c.MsgTaskClaim, c.TaskClaim{Task: task.ID})
	r1 := readEnv(t, c1)
	if r1.Type != c.MsgTaskClaimed || r1.ReplyTo != id1 {
		t.Fatalf("unexpected reply: %+v", r1)
	}
	var claimed1 c.TaskClaimed
	_ = r1.Decode(&claimed1)
	if !claimed1.Granted || claimed1.Lease == nil || claimed1.Brief == nil || !strings.Contains(claimed1.Brief.Text, "table driven") {
		t.Fatalf("expected granted claim with brief, got %+v", claimed1)
	}

	writeEnv(t, c2, c.MsgTaskClaim, c.TaskClaim{Task: task.ID})
	r2 := readEnv(t, c2)
	var claimed2 c.TaskClaimed
	_ = r2.Decode(&claimed2)
	if claimed2.Granted {
		t.Fatal("second claim must have Granted=false")
	}

	// Start, event, heartbeat, result.
	epoch := claimed1.Lease.Epoch
	writeEnv(t, c1, c.MsgTaskStart, c.TaskStart{Task: task.ID, Epoch: epoch})
	writeEnv(t, c1, c.MsgTaskEvent, c.TaskEvent{
		Task: task.ID, Epoch: epoch, Seq: 1, Kind: c.EventProgress, At: env.clk.Now(), Text: "running",
	})
	hbID := writeEnv(t, c1, c.MsgHeartbeat, c.Heartbeat{Running: []c.RunningTask{{Task: task.ID, Epoch: epoch}}})
	hbAckEnv := readEnv(t, c1)
	if hbAckEnv.Type != c.MsgHeartbeatAck || hbAckEnv.ReplyTo != hbID {
		t.Fatalf("expected heartbeat.ack, got %+v", hbAckEnv)
	}
	var hbAck c.HeartbeatAck
	_ = hbAckEnv.Decode(&hbAck)
	if _, ok := hbAck.Leases[task.ID]; !ok {
		t.Fatalf("expected renewed lease in ack: %+v", hbAck)
	}

	writeEnv(t, c1, c.MsgTaskResult, c.TaskResultMsg{
		Task: task.ID, Epoch: epoch, State: c.TaskSucceeded, Result: c.TaskResult{Summary: "done"},
	})
	// Wait via CancelTask delivery check on another frame to confirm CancelTask works too.
	if err := env.srv.CancelTask(ctx, m1.ID, task.ID, "user cancelled"); err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	cancelEnv := readEnv(t, c1)
	if cancelEnv.Type != c.MsgTaskCancel {
		t.Fatalf("expected task.cancel, got %s", cancelEnv.Type)
	}
	gotTask := waitForTaskState(t, ctx, env.tasks, task.ID, c.TaskSucceeded, 2*time.Second)
	if gotTask.State != c.TaskSucceeded {
		t.Fatalf("expected succeeded task, got %s", gotTask.State)
	}
}

func waitForTaskState(t *testing.T, ctx context.Context, tasks c.TaskService, id c.TaskID, want c.TaskState, timeout time.Duration) c.Task {
	t.Helper()
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		got, err := tasks.Get(ctx, id)
		if err == nil && got.State == want {
			return got
		}
		if time.Now().After(deadline) {
			return got
		}
		<-ticker.C
	}
}

func TestBrokerCallSuccessAuthAndOutcomeUnknown(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	u, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	mA, tokA, _ := env.dir.RegisterMachine(ctx, "mA", u.ID)
	mB, tokB, _ := env.dir.RegisterMachine(ctx, "mB", u.ID)
	_ = env.dir.SetPeerRule(ctx, c.PeerRule{From: mA.ID, To: mB.ID, Tools: []string{c.ToolWorkspaceDiff}})

	cA, _ := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID})
	cB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{Machine: mB.ID})

	task, _ := env.tasks.Submit(ctx, c.SubmitRequest{CreatedBy: u.ID, Project: c.NewProjectID(), Prompt: "call peer"})
	claimed, _ := env.tasks.Claim(ctx, mA.ID, task.ID)
	_ = env.tasks.Start(ctx, mA.ID, task.ID, claimed.Lease.Epoch)

	// 1. Disallowed tool -> CodeDenied + AuditAuthDenied.
	_, err := env.router.Call(ctx, mA.ID, c.CallRequest{
		Call: c.NewToolCallID(), Task: task.ID, Epoch: claimed.Lease.Epoch,
		Target: mB.ID, Tool: c.ToolConsoleExec,
	})
	if !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for disallowed tool, got %v", err)
	}
	if !hasAuditKind(env.audit.Events(), c.AuditAuthDenied) {
		t.Fatal("expected AuditAuthDenied")
	}

	// 2. Hop=1 transitive call rejection.
	_, err = env.router.CallWithHop(ctx, mA.ID, c.CallRequest{
		Call: c.NewToolCallID(), Task: task.ID, Epoch: claimed.Lease.Epoch,
		Target: mB.ID, Tool: c.ToolWorkspaceDiff,
	}, 1)
	if !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for Hop=1, got %v", err)
	}

	// 3. Stale epoch -> CodeLeaseLost.
	_, err = env.router.Call(ctx, mA.ID, c.CallRequest{
		Call: c.NewToolCallID(), Task: task.ID, Epoch: claimed.Lease.Epoch - 1,
		Target: mB.ID, Tool: c.ToolWorkspaceDiff,
	})
	if !c.IsCode(err, c.CodeLeaseLost) {
		t.Fatalf("expected CodeLeaseLost, got %v", err)
	}

	// 4. Successful Call via WebSocket MsgCallRequest -> MsgCallInvoke -> MsgCallReply -> MsgCallResponse.
	doneB := make(chan struct{})
	go func() {
		defer close(doneB)
		invEnv := readEnv(t, cB)
		if invEnv.Type != c.MsgCallInvoke {
			t.Errorf("expected call.invoke on B, got %s", invEnv.Type)
			return
		}
		var inv c.CallInvoke
		_ = invEnv.Decode(&inv)
		if inv.Hop != 1 || inv.OnBehalfOf != u.ID {
			t.Errorf("bad CallInvoke metadata: %+v", inv)
		}
		writeEnv(t, cB, c.MsgCallReply, c.CallReply{
			Call:   inv.Call,
			Result: &c.ToolResult{Content: []c.ToolContent{{Type: "text", Text: "diff-ok"}}},
		})
	}()

	reqID := writeEnv(t, cA, c.MsgCallRequest, c.CallRequest{
		Call: c.NewToolCallID(), Task: task.ID, Epoch: claimed.Lease.Epoch,
		Target: mB.ID, Tool: c.ToolWorkspaceDiff, Deadline: env.clk.Now().Add(5 * time.Second),
	})
	respEnv := readEnv(t, cA)
	<-doneB
	if respEnv.Type != c.MsgCallResponse || respEnv.ReplyTo != reqID {
		t.Fatalf("expected call.response, got %+v", respEnv)
	}
	var callResp c.CallResponse
	_ = respEnv.Decode(&callResp)
	if callResp.Error != nil || callResp.Result == nil || callResp.Result.Content[0].Text != "diff-ok" {
		t.Fatalf("unexpected call response: %+v", callResp)
	}

	// 5. Post-delivery disconnect -> CodeOutcomeUnknown (never retryable).
	var callWG sync.WaitGroup
	callWG.Add(1)
	go func() {
		defer callWG.Done()
		invEnv := readEnv(t, cB)
		if invEnv.Type != c.MsgCallInvoke {
			t.Errorf("expected second call.invoke on B, got %s", invEnv.Type)
			return
		}
		// Drop B's WebSocket AFTER delivery without sending MsgCallReply.
		_ = cB.Close(websocket.StatusNormalClosure, "simulated crash")
	}()

	_, err = env.router.Call(ctx, mA.ID, c.CallRequest{
		Call: c.NewToolCallID(), Task: task.ID, Epoch: claimed.Lease.Epoch,
		Target: mB.ID, Tool: c.ToolWorkspaceDiff, Deadline: env.clk.Now().Add(5 * time.Second),
	})
	callWG.Wait()
	if !c.IsCode(err, c.CodeOutcomeUnknown) {
		t.Fatalf("expected CodeOutcomeUnknown on post-delivery disconnect, got %v", err)
	}
	if c.CodeOf(err).Retryable() {
		t.Fatal("CodeOutcomeUnknown must NOT be retryable")
	}
}

func TestRevokeSendsKillAndDisconnects(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	u, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	m, tok, _ := env.dir.RegisterMachine(ctx, "m1", u.ID)
	conn, _ := dialMachine(t, env.httpSrv.URL, tok, c.Hello{Machine: m.ID})

	env.srv.Revoke(m.ID, "compromised key")

	killEnv := readEnv(t, conn)
	if killEnv.Type != c.MsgKill {
		t.Fatalf("expected MsgKill, got %s", killEnv.Type)
	}
	var k c.Kill
	_ = killEnv.Decode(&k)
	if k.Reason != "compromised key" {
		t.Fatalf("unexpected kill reason %q", k.Reason)
	}
	if env.router.Online(m.ID) {
		t.Fatal("expected machine offline after Revoke")
	}
	if !hasAuditKind(env.audit.Events(), c.AuditMachineRevoked) {
		t.Fatal("missing AuditMachineRevoked")
	}
}

func TestMeshToolsAndConfirmRequest(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	u, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	m1, tok1, _ := env.dir.RegisterMachine(ctx, "m1", u.ID)
	m2, tok2, _ := env.dir.RegisterMachine(ctx, "m2", u.ID)
	_ = env.dir.SetPeerRule(ctx, c.PeerRule{From: m1.ID, To: m2.ID, Tools: []string{c.ToolWorkspaceDiff}})

	c1, _ := dialMachine(t, env.httpSrv.URL, tok1, c.Hello{Machine: m1.ID, Capabilities: []string{"cpu"}})
	c2, _ := dialMachine(t, env.httpSrv.URL, tok2, c.Hello{Machine: m2.ID, Capabilities: []string{"gpu"}})

	proj := c.NewProjectID()
	wHandle, _ := env.ws.Open(ctx, c.OpenRequest{Project: proj, Task: c.NewTaskID(), Machine: m1.ID, User: u.ID})
	_ = env.ws.WriteFile(wHandle.ID, "README.md", "hi")
	snap, _ := env.ws.Snapshot(ctx, wHandle.ID, c.SnapshotMeta{Reason: "init"})

	parent, _ := env.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: u.ID, Project: proj, Prompt: "parent", TargetMachine: m1.ID, BaseChangeset: snap.Changeset,
	})
	claimed, _ := env.tasks.Claim(ctx, m1.ID, parent.ID)
	_ = env.tasks.Start(ctx, m1.ID, parent.ID, claimed.Lease.Epoch)
	epoch := claimed.Lease.Epoch

	// 1. mesh_machine_list
	listResp := callMesh(t, c1, parent.ID, epoch, c.ToolMachineList, c.MachineListArgs{Capability: "gpu", OnlineOnly: true})
	var infos []c.MachineInfo
	_ = json.Unmarshal([]byte(listResp.Result.Content[0].Text), &infos)
	if len(infos) != 1 || infos[0].ID != m2.ID || !slices.Equal(infos[0].Tools, []string{c.ToolWorkspaceDiff}) {
		t.Fatalf("unexpected machine list: %+v", infos)
	}

	// 2. mesh_delegate -> offers child to c2 -> c2 claims/completes -> mesh_task_status(wait_s) wakes immediately.
	delResp := callMesh(t, c1, parent.ID, epoch, c.ToolDelegate, c.DelegateArgs{Prompt: "subtask", Machine: m2.ID, BaseChangeset: snap.Changeset})
	var delOut struct {
		Task c.TaskID `json:"task"`
	}
	_ = json.Unmarshal([]byte(delResp.Result.Content[0].Text), &delOut)

	offer2 := readEnv(t, c2)
	if offer2.Type != c.MsgTaskOffer {
		t.Fatalf("expected task.offer on m2, got %s", offer2.Type)
	}
	go func() {
		writeEnv(t, c2, c.MsgTaskClaim, c.TaskClaim{Task: delOut.Task})
		claimEnv := readEnv(t, c2)
		var tc c.TaskClaimed
		_ = claimEnv.Decode(&tc)
		writeEnv(t, c2, c.MsgTaskStart, c.TaskStart{Task: delOut.Task, Epoch: tc.Lease.Epoch})
		writeEnv(t, c2, c.MsgTaskResult, c.TaskResultMsg{
			Task: delOut.Task, Epoch: tc.Lease.Epoch, State: c.TaskSucceeded,
			Result: c.TaskResult{Summary: "subtask ok"},
		})
	}()

	waitResp := callMesh(t, c1, parent.ID, epoch, c.ToolTaskStatus, c.TaskStatusArgs{Task: delOut.Task, WaitS: 5})
	var childTask c.Task
	_ = json.Unmarshal([]byte(waitResp.Result.Content[0].Text), &childTask)
	if childTask.State != c.TaskSucceeded {
		t.Fatalf("expected child succeeded, got %s", childTask.State)
	}

	// 3. mesh_milestone_tag
	if tagResp := callMesh(t, c1, parent.ID, epoch, c.ToolMilestone, c.MilestoneArgs{Changeset: snap.Changeset, Name: "v1.0.0"}); tagResp.Error != nil {
		t.Fatalf("milestone failed: %+v", tagResp.Error)
	}
	if resolved, err := env.ws.ResolveTag(ctx, proj, "v1.0.0"); err != nil || resolved != snap.Changeset {
		t.Fatalf("ResolveTag: %v %v", resolved, err)
	}

	// 4. mesh_memory_write
	if memResp := callMesh(t, c1, parent.ID, epoch, c.ToolMemoryWrite, c.MemoryWriteArgs{Scope: c.ScopeProject, Text: "build passes on linux"}); memResp.Error != nil {
		t.Fatalf("memory_write failed: %+v", memResp.Error)
	}
	foundMem, _ := env.mem.Search(ctx, c.MemoryQuery{
		Scopes: []c.MemoryScope{{Kind: c.ScopeProject, Ref: string(proj)}},
		Text:   "linux",
	})
	if len(foundMem) != 1 {
		t.Fatalf("expected memory written, got %+v", foundMem)
	}

	// 5. mesh_promote (ConfirmGate issues Workspace promote grant -> VCS.Promote succeeds)
	env.confirm.fn = func(_ context.Context, req c.ConfirmRequest, task c.Task, _ c.Machine) (c.ConfirmResult, error) {
		var pArgs c.PromoteArgs
		if err := json.Unmarshal([]byte(req.Details), &pArgs); err != nil || pArgs.Changeset != snap.Changeset || pArgs.Target != "release" {
			return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, c.Errorf(c.CodeInvalidArgument, "unexpected confirm details %q", req.Details)
		}
		g := env.ws.IssuePromoteGrant(task.Project, pArgs.Changeset, pArgs.Target, time.Minute)
		return c.ConfirmResult{Confirm: req.Confirm, Approved: true, By: task.CreatedBy, Grant: g}, nil
	}
	if promResp := callMesh(t, c1, parent.ID, epoch, c.ToolPromote, c.PromoteArgs{Changeset: snap.Changeset, Target: "release"}); promResp.Error != nil {
		t.Fatalf("promote failed: %+v", promResp.Error)
	}

	// 6. MsgConfirmRequest -> TaskAwaitingConfirm -> ConfirmGate -> TaskRunning -> MsgConfirmResult
	env.confirm.fn = func(_ context.Context, req c.ConfirmRequest, task c.Task, _ c.Machine) (c.ConfirmResult, error) {
		return c.ConfirmResult{Confirm: req.Confirm, Approved: true, By: task.CreatedBy}, nil
	}
	cfmReqID := writeEnv(t, c1, c.MsgConfirmRequest, c.ConfirmRequest{
		Confirm: c.NewConfirmID(), Task: parent.ID, Epoch: epoch, Tool: c.ToolPromote, Summary: "deploy prod",
	})
	cfmEnv := readEnv(t, c1)
	if cfmEnv.Type != c.MsgConfirmResult || cfmEnv.ReplyTo != cfmReqID {
		t.Fatalf("expected confirm.result, got %+v", cfmEnv)
	}
	afterParent, _ := env.tasks.Get(ctx, parent.ID)
	if afterParent.State != c.TaskRunning {
		t.Fatalf("expected task returned to running, got %s", afterParent.State)
	}

	// 7. mesh_promote rejected -> CodeDenied and task returns to running
	env.confirm.fn = func(_ context.Context, req c.ConfirmRequest, task c.Task, _ c.Machine) (c.ConfirmResult, error) {
		return c.ConfirmResult{Confirm: req.Confirm, Approved: false, By: task.CreatedBy}, nil
	}
	rejResp := callMesh(t, c1, parent.ID, epoch, c.ToolPromote, c.PromoteArgs{Changeset: snap.Changeset, Target: "main"})
	if rejResp.Error == nil || rejResp.Error.Code != c.CodeDenied {
		t.Fatalf("expected CodeDenied on rejected promote, got %+v", rejResp)
	}
}

func callMesh(t *testing.T, conn *websocket.Conn, task c.TaskID, epoch int64, tool string, args any) c.MeshResponse {
	t.Helper()
	reqID := writeEnv(t, conn, c.MsgMeshRequest, c.MeshRequest{
		Task: task, Epoch: epoch, Tool: tool, Arguments: mustJSON(args),
	})
	env := readEnv(t, conn)
	if env.Type != c.MsgMeshResponse || env.ReplyTo != reqID {
		t.Fatalf("bad mesh response for %s: %+v", tool, env)
	}
	var resp c.MeshResponse
	if err := env.Decode(&resp); err != nil {
		t.Fatalf("decode mesh response: %v", err)
	}
	return resp
}

func TestHundredConcurrentSessionsMemoryBudget(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	u, _ := env.dir.CreateUser(ctx, "scale", c.RoleMember)

	const total = 100
	tokens := make([]string, total)
	ids := make([]c.MachineID, total)
	for i := range total {
		m, tok, err := env.dir.RegisterMachine(ctx, "scale-node", u.ID)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = m.ID
		tokens[i] = tok
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	conns := make([]*websocket.Conn, total)
	for i := range total {
		conn, _ := dialMachine(t, env.httpSrv.URL, tokens[i], c.Hello{Machine: ids[i]})
		conns[i] = conn
	}
	// Verify all 100 sessions are online and responsive.
	var wg sync.WaitGroup
	for i := range total {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			hbID := writeEnv(t, conns[idx], c.MsgHeartbeat, c.Heartbeat{})
			ack := readEnv(t, conns[idx])
			if ack.Type != c.MsgHeartbeatAck || ack.ReplyTo != hbID {
				t.Errorf("session %d bad heartbeat ack: %+v", idx, ack)
			}
		}(i)
	}
	wg.Wait()

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var growth uint64
	if after.HeapAlloc > before.HeapAlloc {
		growth = after.HeapAlloc - before.HeapAlloc
	}
	const limit = 50 << 20
	t.Logf("100 concurrent WS sessions heap growth: %.2f MiB (before=%d after=%d)", float64(growth)/(1024*1024), before.HeapAlloc, after.HeapAlloc)
	if growth >= limit {
		t.Fatalf("heap growth %d bytes exceeded 50 MiB budget", growth)
	}
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func hasAuditKind(events []c.AuditEvent, kind c.AuditKind) bool {
	for _, ev := range events {
		if ev.Kind == kind {
			return true
		}
	}
	return false
}
