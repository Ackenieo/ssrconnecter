package fakes_test

import (
	"context"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/contracttest"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestFakesPassConformance(t *testing.T) {
	t.Run("Directory", func(t *testing.T) {
		contracttest.RunDirectory(t, fakes.NewDirectory())
	})

	t.Run("TaskService", func(t *testing.T) {
		contracttest.RunTaskService(t, func(t *testing.T) contracttest.TaskEnv {
			clk := fakes.NewClock()
			dir := fakes.NewDirectory()
			return contracttest.TaskEnv{
				Tasks:   fakes.NewTasks(clk, dir),
				Dir:     dir,
				Advance: clk.Advance,
			}
		})
	})

	t.Run("Workspace", func(t *testing.T) {
		contracttest.RunWorkspace(t, func(t *testing.T) contracttest.WorkspaceMutator {
			ws := fakes.NewWorkspace(fakes.NewClock())
			return contracttest.WorkspaceMutator{
				WS:    ws,
				Write: ws.WriteFile,
				Read:  ws.ReadFile,
			}
		})
	})

	t.Run("Memory", func(t *testing.T) {
		contracttest.RunMemory(t, fakes.NewMemory(fakes.NewClock()))
	})

	t.Run("GrantStore", func(t *testing.T) {
		clk := fakes.NewClock()
		gs := fakes.NewGrantStore(clk)
		scope := c.GrantScope{
			Project:   c.NewProjectID(),
			Changeset: c.ChangesetFromHash("deadbeef"),
			Target:    "main",
		}
		tok, _, err := gs.Issue(context.Background(), scope, time.Minute)
		if err != nil || tok == "" {
			t.Fatalf("Issue: %v", err)
		}
		if err := gs.Consume(context.Background(), scope, tok); err != nil {
			t.Fatalf("Consume: %v", err)
		}
		if err := gs.Consume(context.Background(), scope, tok); !c.IsCode(err, c.CodeDenied) {
			t.Fatalf("replay must fail with denied, got %v", err)
		}
	})
}
