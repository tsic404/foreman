// TC-UI-01 首页计数和进行中列表可复算；归属 V2-AC12。
package acceptance

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/catalog/catalogtest"
)

// overviewClock is the fixed instant the overview fixtures stamp with.
func overviewClock() time.Time { return time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC) }

// runningAttempts is the coordinator seam: only the attempts it answers are
// executing, so a queued or finished attempt never reaches the list.
type runningAttempts struct {
	rows []catalog.RunAttempt
}

func (r *runningAttempts) RunningAttempts() []catalog.RunAttempt { return r.rows }

// overviewManagedRuntimes names the Foreman runtime this deployment registered per
// workspace; it is the management-classification seam, not a local intention.
func overviewManagedRuntimes(_ catalog.Source, workspaceID string) []string {
	switch workspaceID {
	case "ws-core":
		return []string{"rt-foreman"}
	case "ws-dev":
		return []string{"rt-foreman-dev"}
	}
	return nil
}

// overviewService builds the production overview over two synced sources. The
// two sources share a workspace id and an agent display name, so a count that
// merged them by name would show one agent instead of two.
func overviewService(t *testing.T, runs catalog.RunIndex) *catalog.Service {
	t.Helper()
	upstream := catalogtest.NewUpstream()
	upstream.Workspaces = []catalog.Workspace{{ID: "ws-core", Name: "core"}}
	upstream.Catalogs["ws-core"] = catalogtest.Catalog{
		Runtimes: []catalog.Runtime{{WorkspaceID: "ws-core", ID: "rt-foreman", Name: "foreman", Provider: "multica"}},
		Agents: []catalogtest.Agent{
			{WorkspaceID: "ws-core", ID: "agent-managed", Name: "dev", RuntimeID: "rt-foreman", Bound: true},
			{WorkspaceID: "ws-core", ID: "agent-unbound", Name: "dev"},
		},
	}
	for _, agent := range upstream.Catalogs["ws-core"].Agents {
		upstream.Agents[agent.ID] = agent
	}
	service, err := catalog.New(catalog.Config{
		Upstream:          upstream,
		Credentials:       catalogtest.Credentials{},
		Clock:             overviewClock,
		ManagedRuntimeIDs: overviewManagedRuntimes,
		RunIndex:          runs,
	})
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	registerSyncedSource(t, service, "atlas", "https://atlas.example.test", false)
	registerSyncedSource(t, service, "harbor", "https://harbor.example.test", false)
	for _, id := range []string{"atlas", "harbor"} {
		if _, err := service.Sync(context.Background(), catalog.ServerID(id)); err != nil {
			t.Fatalf("Sync %s: %v", id, err)
		}
	}
	return service
}

// TestOverviewRunRows__CarryTheDetailFactsTheConsoleRenders is the run detail's
// read model: each row names its Server, Workspace, Issue identity and title,
// the execution environment and the remote identity the binding froze.
// The two final facts are separate: the environment is chosen at dispatch and
// the remote identity is a binding-time snapshot.
func TestOverviewRunRows__CarryTheDetailFactsTheConsoleRenders(t *testing.T) {
	started := overviewClock().Add(-5 * time.Minute)
	runs := &runningAttempts{rows: []catalog.RunAttempt{
		{
			ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-managed", AgentName: "dev",
			IssueID: "issue-21", IssueIdentifier: "M-21", IssueTitle: "补齐运行详情",
			Environment: "env-1", Node: "node-a", Status: "running", StartedAt: started,
			PostureKnown: true, PosturePrivileged: true, PostureRunAsUser: 0, PostureRunAsUserSet: true,
		},
		{
			// Same workspace and display name on another source: a different
			// agent, and no verified remote identity recorded yet.
			ServerID: "harbor", WorkspaceID: "ws-core", AgentID: "agent-managed", AgentName: "dev",
			IssueID: "issue-31", IssueIdentifier: "H-7",
			Environment: "harbor-a", Status: "running", StartedAt: started.Add(time.Minute),
		},
	}}
	service := overviewService(t, runs)

	view, err := service.Overview(context.Background(), catalog.Grant{})
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if !view.InProgress.Available || view.InProgress.Attempts != 2 || view.InProgress.Agents != 2 {
		t.Fatalf("in progress = %+v, want two attempts by two distinct agents", view.InProgress)
	}
	rows := map[string]catalog.AttemptView{}
	for _, row := range view.InProgress.Rows {
		rows[row.ServerID] = row
	}
	atlas := rows["atlas"]
	for field, want := range map[string]string{
		"server":      atlas.ServerID,
		"workspace":   atlas.WorkspaceID,
		"issue id":    atlas.IssueID,
		"identifier":  atlas.IssueIdentifier,
		"title":       atlas.IssueTitle,
		"environment": atlas.Environment,
		"node":        atlas.Node,
	} {
		if want == "" {
			t.Fatalf("%s is empty on the atlas row: %+v", field, atlas)
		}
	}
	if atlas.IssueTitle != "补齐运行详情" || atlas.Node != "node-a" || atlas.Environment != "env-1" {
		t.Fatalf("atlas row = %+v, want the frozen title, environment and node", atlas)
	}
	raw, err := json.Marshal(atlas)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	for _, key := range []string{`"issue_title":"补齐运行详情"`, `"environment":"env-1"`, `"node":"node-a"`} {
		if !strings.Contains(string(raw), key) {
			t.Errorf("row JSON omits %s: %s", key, raw)
		}
	}
	// An unread node and an unread title stay absent, never a guessed value.
	harbor := rows["harbor"]
	if harbor.Node != "" || harbor.IssueTitle != "" {
		t.Fatalf("harbor row = %+v, want the unrecorded facts left empty", harbor)
	}
}

// TestOverviewRunRows__CropToTheGrant keeps a workspace-bound caller from
// reading another workspace's attempt: the row is filtered before the count, so
// the agent number is recomputable from the rows actually served.
func TestOverviewRunRows__CropToTheGrant(t *testing.T) {
	started := overviewClock().Add(-5 * time.Minute)
	runs := &runningAttempts{rows: []catalog.RunAttempt{
		{ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-managed", AgentName: "dev", Status: "running", StartedAt: started},
		{ServerID: "harbor", WorkspaceID: "ws-core", AgentID: "agent-managed", AgentName: "dev", Status: "running", StartedAt: started},
	}}
	service := overviewService(t, runs)
	narrowed, err := service.Overview(context.Background(), catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "ws-core"}}})
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if narrowed.InProgress.Attempts != 1 || narrowed.InProgress.Agents != 1 {
		t.Fatalf("narrowed in progress = %+v, want only the atlas row", narrowed.InProgress)
	}
	if len(narrowed.InProgress.Rows) != 1 || narrowed.InProgress.Rows[0].ServerID != "atlas" {
		t.Fatalf("narrowed rows = %+v, want the atlas attempt", narrowed.InProgress.Rows)
	}
}

// TestOverviewWithoutRunFacts__ReadsAsUnavailable keeps an unwired coordinator
// seam out of the numbers: an empty list would claim nothing is running.
func TestOverviewWithoutRunFacts__ReadsAsUnavailable(t *testing.T) {
	service := overviewService(t, nil)
	view, err := service.Overview(context.Background(), catalog.Grant{})
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if view.InProgress.Available || view.InProgress.Attempts != 0 || len(view.InProgress.Rows) != 0 {
		t.Fatalf("in progress = %+v, want unavailable with no rows", view.InProgress)
	}
	// The source counts are a different fact and stay computed.
	if view.Counts.Servers != 2 || view.Counts.Agents != 2 {
		t.Fatalf("counts = %+v, want the two connected sources and their managed agents", view.Counts)
	}
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"available":false`) {
		t.Fatalf("overview JSON hides the unavailable run facts: %s", raw)
	}
}
