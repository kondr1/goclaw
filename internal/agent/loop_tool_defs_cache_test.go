package agent

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/nextlevelbuilder/goclaw/internal/config"
	"github.com/nextlevelbuilder/goclaw/internal/pipeline"
	"github.com/nextlevelbuilder/goclaw/internal/providers"
	"github.com/nextlevelbuilder/goclaw/internal/tools"
)

// countingTool counts Description calls; FilterTools calls it once per build,
// so the counter shows whether the callback rebuilt or served its cache.
type countingTool struct {
	mockExecTool
	builds *atomic.Int32
}

func (c *countingTool) Description() string {
	c.builds.Add(1)
	return "counting tool"
}

func newToolDefsCacheLoop(reg *tools.Registry) *Loop {
	return &Loop{
		provider:      &stubProvider{},
		tools:         reg,
		toolPolicy:    tools.NewPolicyEngine(&config.ToolsConfig{}),
		maxIterations: 10,
	}
}

func newToolDefsCacheState(iteration int) *pipeline.RunState {
	return &pipeline.RunState{
		Ctx:       context.Background(),
		Input:     &pipeline.RunInput{},
		Messages:  pipeline.NewMessageBuffer(providers.Message{Role: "system"}),
		Iteration: iteration,
	}
}

func hasToolDef(defs []providers.ToolDefinition, name string) bool {
	for _, d := range defs {
		if d.Function != nil && d.Function.Name == name {
			return true
		}
	}
	return false
}

// A tool registered mid-run (what mcp_tool_search does via ActivateTools)
// must be in the tool definitions of the next iteration of the same run.
func TestBuildFilteredTools_ToolActivatedMidRunVisibleNextIteration(t *testing.T) {
	reg := tools.NewRegistry()
	reg.Register(&mockExecTool{name: "mcp_tool_search"})
	cb := newToolDefsCacheLoop(reg).makeBuildFilteredTools(&RunRequest{})

	defs, err := cb(newToolDefsCacheState(0))
	if err != nil {
		t.Fatal(err)
	}
	if hasToolDef(defs, "mcp_svc__list_sessions") {
		t.Fatal("tool visible before activation")
	}

	reg.Register(&mockExecTool{name: "mcp_svc__list_sessions"})
	reg.RegisterToolGroup("mcp", []string{"mcp_svc__list_sessions"})

	defs, err = cb(newToolDefsCacheState(1))
	if err != nil {
		t.Fatal(err)
	}
	if !hasToolDef(defs, "mcp_svc__list_sessions") {
		t.Fatal("tool activated mid-run missing from next iteration's tool definitions")
	}
}

// A tool disabled mid-run must disappear from the next iteration.
func TestBuildFilteredTools_ToolDisabledMidRunHiddenNextIteration(t *testing.T) {
	reg := tools.NewRegistry()
	reg.Register(&mockExecTool{name: "web_fetch"})
	cb := newToolDefsCacheLoop(reg).makeBuildFilteredTools(&RunRequest{})

	if defs, _ := cb(newToolDefsCacheState(0)); !hasToolDef(defs, "web_fetch") {
		t.Fatal("precondition: web_fetch should be visible")
	}
	reg.Disable("web_fetch")
	if defs, _ := cb(newToolDefsCacheState(1)); hasToolDef(defs, "web_fetch") {
		t.Fatal("tool disabled mid-run still in next iteration's tool definitions")
	}
}

// Without registry changes the cached definitions are reused (#1282).
func TestBuildFilteredTools_CacheReusedWhenRegistryUnchanged(t *testing.T) {
	var builds atomic.Int32
	reg := tools.NewRegistry()
	reg.Register(&countingTool{mockExecTool: mockExecTool{name: "counted"}, builds: &builds})
	cb := newToolDefsCacheLoop(reg).makeBuildFilteredTools(&RunRequest{})

	for i := range 3 {
		if _, err := cb(newToolDefsCacheState(i)); err != nil {
			t.Fatal(err)
		}
	}
	if got := builds.Load(); got != 1 {
		t.Fatalf("tool definitions built %d times over 3 unchanged iterations, want 1", got)
	}

	reg.Register(&mockExecTool{name: "other"})
	if _, err := cb(newToolDefsCacheState(3)); err != nil {
		t.Fatal(err)
	}
	if got := builds.Load(); got != 2 {
		t.Fatalf("tool definitions built %d times after a registry change, want 2", got)
	}
}

// The final iteration strips all tools even when a cached list exists.
func TestBuildFilteredTools_FinalIterationBypassesCache(t *testing.T) {
	reg := tools.NewRegistry()
	reg.Register(&mockExecTool{name: "web_fetch"})
	l := newToolDefsCacheLoop(reg)
	cb := l.makeBuildFilteredTools(&RunRequest{})

	if defs, _ := cb(newToolDefsCacheState(0)); len(defs) == 0 {
		t.Fatal("precondition: expected tools on a normal iteration")
	}
	if defs, _ := cb(newToolDefsCacheState(l.maxIterations)); len(defs) != 0 {
		t.Fatalf("final iteration returned %d tool definitions, want 0", len(defs))
	}
}
