package scheduler_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/contracttest"
)

func TestPostgresContract(t *testing.T) {
	contracttest.RunTaskService(t, func(t *testing.T) contracttest.TaskEnv {
		tasks, dir, clk := newTestEnv(t, c.DefaultUserQuota)
		return contracttest.TaskEnv{
			Tasks:   tasks,
			Dir:     dir,
			Advance: clk.Advance,
		}
	})
}

func TestPostgresSubmitQuotaAndDelegation(t *testing.T) {
	ctx := context.Background()
	tasks, dir, _ := newTestEnv(t, 2)

	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := dir.CreateUser(ctx, "bob", c.RoleMember)
	viewer, _ := dir.CreateUser(ctx, "viewer", c.RoleViewer)
	mBob, _, _ := dir.RegisterMachine(ctx, "bob-box", bob.ID)
	mAlice, _, _ := dir.RegisterMachine(ctx, "alice-box", alice.ID)
	proj := c.NewProjectID()

	tests := []struct {
		name     string
		req      c.SubmitRequest
		wantCode c.Code
	}{
		{
			name:     "empty prompt rejected",
			req:      c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: ""},
			wantCode: c.CodeInvalidArgument,
		},
		{
			name:     "oversized prompt rejected",
			req:      c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: strings.Repeat("a", c.MaxPromptBytes+1)},
			wantCode: c.CodeInvalidArgument,
		},
		{
			name:     "missing project rejected",
			req:      c.SubmitRequest{CreatedBy: alice.ID, Prompt: "do work"},
			wantCode: c.CodeInvalidArgument,
		},
		{
			name:     "viewer cannot submit",
			req:      c.SubmitRequest{CreatedBy: viewer.ID, Project: proj, Prompt: "read only"},
			wantCode: c.CodeDenied,
		},
		{
			name:     "unauthorized target machine denied",
			req:      c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "run on bob", TargetMachine: mBob.ID},
			wantCode: c.CodeDenied,
		},
		{
			name:     "missing parent returns not_found",
			req:      c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "child", ParentID: c.NewTaskID()},
			wantCode: c.CodeNotFound,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tasks.Submit(ctx, tc.req)
			if !c.IsCode(err, tc.wantCode) {
				t.Fatalf("got err=%v, want code=%s", err, tc.wantCode)
			}
		})
	}

	// Quota = 2 for Alice; fill both slots.
	t1, err := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "t1"})
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "t2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "t3"}); !c.IsCode(err, c.CodeQuotaExceeded) {
		t.Fatalf("expected quota_exceeded, got %v", err)
	}

	// Delegation from queued t1 must fail with conflict.
	if _, err := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: proj, Prompt: "early child", ParentID: t1.ID,
	}); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("expected conflict delegating from queued parent, got %v", err)
	}

	claimed, _ := tasks.Claim(ctx, mAlice.ID, t1.ID)
	if err := tasks.Start(ctx, mAlice.ID, t1.ID, claimed.Lease.Epoch); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: bob.ID, Project: proj, Prompt: "hijack", ParentID: t1.ID,
	}); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected denied for mismatched child creator, got %v", err)
	}

	// Depth=1 child succeeds even though Alice is at quota=2.
	child, err := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: proj, Prompt: "depth-1 child", ParentID: t1.ID,
	})
	if err != nil || child.Depth != 1 {
		t.Fatalf("delegate depth=1: %v depth=%d", err, child.Depth)
	}

	// Depth=1 task cannot delegate further even when running.
	claimedChild, _ := tasks.Claim(ctx, mAlice.ID, child.ID)
	_ = tasks.Start(ctx, mAlice.ID, child.ID, claimedChild.Lease.Epoch)
	if _, err := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: proj, Prompt: "depth-2 grandchild", ParentID: child.ID,
	}); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected denied for depth-2 delegation, got %v", err)
	}

	// Cancelling t2 frees one quota slot.
	if err := tasks.Cancel(ctx, t2.ID, alice); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "t4"}); err != nil {
		t.Fatalf("submit after cancel freed quota failed: %v", err)
	}
}

func TestPostgresOffersAffinityAndCaps(t *testing.T) {
	ctx := context.Background()
	tasks, dir, clk := newTestEnv(t, 10)

	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := dir.CreateUser(ctx, "bob", c.RoleMember)
	proj := c.NewProjectID()

	m1, _, _ := dir.RegisterMachine(ctx, "m1", alice.ID)
	m1.Capabilities = []string{"os:linux", "gpu"}
	_ = dir.UpdateMachine(ctx, m1)

	m2, _, _ := dir.RegisterMachine(ctx, "m2", bob.ID)
	m2.Shared = true
	m2.Capabilities = []string{"os:linux"}
	_ = dir.UpdateMachine(ctx, m2)

	mRevoked, _, _ := dir.RegisterMachine(ctx, "m-rev", alice.ID)
	_ = dir.RevokeMachine(ctx, mRevoked.ID)

	if _, err := tasks.Offers(ctx, c.NewMachineID()); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("unknown machine expected not_found, got %v", err)
	}
	if _, err := tasks.Offers(ctx, mRevoked.ID); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("revoked machine expected denied, got %v", err)
	}

	open1, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "open-1"})
	clk.Advance(time.Second)
	gpuTask, _ := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: proj, Prompt: "gpu-work", RequiredCaps: []string{"os:linux", "gpu"},
	})
	clk.Advance(time.Second)
	pinnedM1, _ := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: proj, Prompt: "pinned-m1", TargetMachine: m1.ID,
	})
	clk.Advance(time.Second)
	open2, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "open-2"})

	offers1, err := tasks.Offers(ctx, m1.ID)
	if err != nil {
		t.Fatal(err)
	}
	want1 := []c.TaskID{pinnedM1.ID, open1.ID, gpuTask.ID, open2.ID}
	if len(offers1) != len(want1) {
		t.Fatalf("m1 offers len=%d, want %d", len(offers1), len(want1))
	}
	for i, w := range want1 {
		if offers1[i].ID != w {
			t.Fatalf("m1 offers[%d]=%s, want %s", i, offers1[i].ID, w)
		}
	}

	offers2, err := tasks.Offers(ctx, m2.ID)
	if err != nil {
		t.Fatal(err)
	}
	want2 := []c.TaskID{open1.ID, open2.ID}
	if len(offers2) != len(want2) {
		t.Fatalf("m2 offers len=%d, want %d", len(offers2), len(want2))
	}
	for i, w := range want2 {
		if offers2[i].ID != w {
			t.Fatalf("m2 offers[%d]=%s, want %s", i, offers2[i].ID, w)
		}
	}
}

func TestPostgresCancelAuthAndRenewAbandon(t *testing.T) {
	ctx := context.Background()
	tasks, dir, _ := newTestEnv(t, 10)

	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := dir.CreateUser(ctx, "bob", c.RoleMember)
	charlie, _ := dir.CreateUser(ctx, "charlie", c.RoleMember)
	admin, _ := dir.CreateUser(ctx, "admin", c.RoleAdmin)
	mBob, _, _ := dir.RegisterMachine(ctx, "bob-shared", bob.ID)
	mBob.Shared = true
	_ = dir.UpdateMachine(ctx, mBob)

	proj := c.NewProjectID()
	t1, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "p1"})
	c1, _ := tasks.Claim(ctx, mBob.ID, t1.ID)

	if err := tasks.Cancel(ctx, t1.ID, charlie); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("unrelated user cancel got %v, want denied", err)
	}
	if err := tasks.Cancel(ctx, t1.ID, bob); err != nil {
		t.Fatalf("machine owner cancel: %v", err)
	}
	if err := tasks.Cancel(ctx, t1.ID, alice); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("double cancel got %v, want conflict", err)
	}
	ack, err := tasks.Renew(ctx, mBob.ID, []c.RunningTask{{Task: t1.ID, Epoch: c1.Lease.Epoch}})
	if err != nil {
		t.Fatal(err)
	}
	if len(ack.Abandon) != 1 || ack.Abandon[0] != t1.ID {
		t.Fatalf("expected %s in Abandon, got %+v", t1.ID, ack.Abandon)
	}

	t2, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "p2"})
	if err := tasks.Cancel(ctx, t2.ID, admin); err != nil {
		t.Fatalf("admin cancel: %v", err)
	}
}

func TestPostgresTransitionsAndTruncation(t *testing.T) {
	ctx := context.Background()
	tasks, dir, clk := newTestEnv(t, 10)

	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	m, _, _ := dir.RegisterMachine(ctx, "m1", alice.ID)
	proj := c.NewProjectID()

	task, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "run"})
	claimed, _ := tasks.Claim(ctx, m.ID, task.ID)
	ep := claimed.Lease.Epoch

	if err := tasks.Transition(ctx, m.ID, task.ID, ep, c.TaskSucceeded, nil); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("leased->succeeded expected conflict, got %v", err)
	}
	if err := tasks.Start(ctx, m.ID, task.ID, ep); err != nil {
		t.Fatal(err)
	}

	clk.Advance(30 * time.Second)
	ack, err := tasks.Renew(ctx, m.ID, []c.RunningTask{{Task: task.ID, Epoch: ep}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ack.Leases[task.ID]; !ok || len(ack.Abandon) != 0 {
		t.Fatalf("unexpected Renew ack: %+v", ack)
	}

	longText := strings.Repeat("x", c.MaxEventTextBytes+500)
	if err := tasks.RecordEvent(ctx, m.ID, c.TaskEvent{
		Task: task.ID, Epoch: ep, Seq: 1, Kind: c.EventLog, Text: longText,
	}); err != nil {
		t.Fatal(err)
	}
	if err := tasks.RecordEvent(ctx, m.ID, c.TaskEvent{
		Task: task.ID, Epoch: ep, Seq: 2, Kind: c.EventSnapshot, Data: json.RawMessage(`{"changeset":"bad"}`),
	}); !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected invalid_argument for bad snapshot, got %v", err)
	}
	evs, next, err := tasks.Events(ctx, task.ID, 0)
	if err != nil || len(evs) != 1 || next != 1 || len(evs[0].Text) != c.MaxEventTextBytes {
		t.Fatalf("Events: %v len=%d next=%d", err, len(evs), next)
	}

	if err := tasks.Transition(ctx, m.ID, task.ID, ep, c.TaskAwaitingConfirm, nil); err != nil {
		t.Fatal(err)
	}
	if err := tasks.Transition(ctx, m.ID, task.ID, ep, c.TaskRunning, nil); err != nil {
		t.Fatal(err)
	}
	finalCS := c.ChangesetFromHash("abcdef123456")
	longSummary := strings.Repeat("s", c.MaxSummaryBytes+100)
	if err := tasks.Transition(ctx, m.ID, task.ID, ep, c.TaskSucceeded, &c.TaskResult{
		Summary: longSummary, Changeset: finalCS,
	}); err != nil {
		t.Fatal(err)
	}

	got, err := tasks.Get(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != c.TaskSucceeded || got.Lease != nil || got.HeadChangeset != finalCS {
		t.Fatalf("unexpected final task: %+v", got)
	}
	if got.Result == nil || len(got.Result.Summary) != c.MaxSummaryBytes {
		t.Fatalf("expected truncated summary of %d bytes, got %+v", c.MaxSummaryBytes, got.Result)
	}

	activeList, err := tasks.ListByUser(ctx, alice.ID, false)
	if err != nil || len(activeList) != 0 {
		t.Fatalf("expected 0 active tasks, got %d (%v)", len(activeList), err)
	}
	allList, err := tasks.ListByUser(ctx, alice.ID, true)
	if err != nil || len(allList) != 1 {
		t.Fatalf("expected 1 total task, got %d (%v)", len(allList), err)
	}
}

func TestPostgresConcurrentClaimRace(t *testing.T) {
	ctx := context.Background()
	tasks, dir, _ := newTestEnv(t, 10)

	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	proj := c.NewProjectID()
	task, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "race"})

	const workers = 8
	machines := make([]c.MachineID, workers)
	for i := range workers {
		m, _, _ := dir.RegisterMachine(ctx, "m", alice.ID)
		machines[i] = m.ID
	}

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	winners := make(chan c.Task, workers)
	for _, mid := range machines {
		wg.Add(1)
		go func(id c.MachineID) {
			defer wg.Done()
			claimed, err := tasks.Claim(ctx, id, task.ID)
			if err == nil {
				winners <- claimed
			} else {
				errs <- err
			}
		}(mid)
	}
	wg.Wait()
	close(winners)
	close(errs)

	if len(winners) != 1 {
		t.Fatalf("expected 1 winner, got %d", len(winners))
	}
	for err := range errs {
		if !c.IsCode(err, c.CodeConflict) {
			t.Fatalf("expected conflict for loser, got %v", err)
		}
	}
}

func TestPostgresExpiryStatesAndUTF8Truncation(t *testing.T) {
	ctx := context.Background()
	tasks, dir, clk := newTestEnv(t, 10)

	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	m, _, _ := dir.RegisterMachine(ctx, "m1", alice.ID)
	proj := c.NewProjectID()

	// Create delegated and awaiting_confirm tasks, plus one active non-expired task.
	tDeleg, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "delegated"})
	cDeleg, _ := tasks.Claim(ctx, m.ID, tDeleg.ID)
	_ = tasks.Start(ctx, m.ID, tDeleg.ID, cDeleg.Lease.Epoch)
	_ = tasks.Transition(ctx, m.ID, tDeleg.ID, cDeleg.Lease.Epoch, c.TaskDelegated, nil)

	tWait, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "awaiting"})
	cWait, _ := tasks.Claim(ctx, m.ID, tWait.ID)
	_ = tasks.Start(ctx, m.ID, tWait.ID, cWait.Lease.Epoch)
	_ = tasks.Transition(ctx, m.ID, tWait.ID, cWait.Lease.Epoch, c.TaskAwaitingConfirm, nil)

	clk.Advance(c.LeaseDuration + time.Second)
	tFresh, _ := tasks.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "fresh"})
	cFresh, _ := tasks.Claim(ctx, m.ID, tFresh.ID)
	_ = tasks.Start(ctx, m.ID, tFresh.ID, cFresh.Lease.Epoch)

	expired, err := tasks.ExpireLeases(ctx)
	if err != nil || len(expired) != 2 {
		t.Fatalf("ExpireLeases got %v (%v), want 2 expired", expired, err)
	}
	for _, id := range []c.TaskID{tDeleg.ID, tWait.ID} {
		got, _ := tasks.Get(ctx, id)
		if got.State != c.TaskOutcomeUnknown || got.Lease != nil {
			t.Fatalf("task %s got state=%s lease=%v, want outcome_unknown/nil", id, got.State, got.Lease)
		}
	}
	// Fresh task must still be running and record UTF-8 truncated event without splitting runes.
	utf8Text := strings.Repeat("中", c.MaxEventTextBytes/3+10)
	if err := tasks.RecordEvent(ctx, m.ID, c.TaskEvent{
		Task: tFresh.ID, Epoch: cFresh.Lease.Epoch, Seq: 1, Kind: c.EventProgress, Text: utf8Text,
	}); err != nil {
		t.Fatal(err)
	}
	evs, next, err := tasks.Events(ctx, tFresh.ID, 0)
	if err != nil || len(evs) != 1 || next != 1 || len(evs[0].Text) > c.MaxEventTextBytes || !utf8.ValidString(evs[0].Text) {
		t.Fatalf("Events: err=%v len=%d next=%d bytes=%d", err, len(evs), next, len(evs[0].Text))
	}
	// Verify cursor offset works.
	evs2, next2, err := tasks.Events(ctx, tFresh.ID, next)
	if err != nil || len(evs2) != 0 || next2 != 1 {
		t.Fatalf("Events cursor=1: err=%v len=%d next=%d", err, len(evs2), next2)
	}
}
