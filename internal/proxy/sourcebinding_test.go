package proxy

import "testing"

// TestForSource__answers_a_source_less_client_by_its_bound_source: a
// source-less identity is the legacy single-source form, and the source the
// claim path resolved is the one source it answers. Another source, another
// workspace, or an unbound source never reaches it.
func TestForSource__answers_a_source_less_client_by_its_bound_source(t *testing.T) {
	legacy := NewClient(Config{WorkspaceID: "ws-1", DaemonID: "foreman-1"}, "token-1")
	// The same workspace on a configured source: the fixture keeps both so the
	// bound lookup cannot silently answer with the wrong client.
	configured := NewClient(Config{SourceID: "src-b", WorkspaceID: "ws-1", DaemonID: "foreman-b"}, "token-b")
	clients, err := NewClientSet(legacy, configured)
	if err != nil {
		t.Fatalf("client set: %v", err)
	}
	bindings := NewSourceBindings()
	clients.SetSourceBindings(bindings)

	if _, ok := clients.ForSource("src-a", "ws-1"); ok {
		t.Fatalf("an unbound source reached a client")
	}
	bindings.Bind("ws-1", "src-a")
	if got, ok := clients.ForSource("src-a", "ws-1"); !ok || got != legacy {
		t.Fatalf("bound source client = %v, ok=%v, want the source-less client", got, ok)
	}
	if got, ok := clients.ForSource("src-b", "ws-1"); !ok || got != configured {
		t.Fatalf("configured source client = %v, ok=%v, want its own client", got, ok)
	}
	if _, ok := clients.ForSource("src-z", "ws-1"); ok {
		t.Fatalf("a different source reached the source-less client")
	}
	if _, ok := clients.ForSource("src-a", "ws-2"); ok {
		t.Fatalf("the binding of another workspace reached a client")
	}
	if got, ok := clients.ForSource("", "ws-1"); !ok || got != legacy {
		t.Fatalf("legacy key client = %v, ok=%v, want the source-less client", got, ok)
	}
}

// TestSourceBindings__keep_the_first_source_of_one_workspace: an attempt
// frozen under one source must not move when a later registration would
// resolve the URL differently.
func TestSourceBindings__keep_the_first_source_of_one_workspace(t *testing.T) {
	bindings := NewSourceBindings()
	bindings.Bind("ws-1", "src-a")
	bindings.Bind("ws-1", "src-b")
	if got := bindings.Source("ws-1"); got != "src-a" {
		t.Fatalf("bound source = %q, want the first source src-a", got)
	}
	if got := bindings.Source("ws-2"); got != "" {
		t.Fatalf("unbound workspace source = %q, want empty", got)
	}
	bindings.Bind("ws-1", "")
	if got := bindings.Source("ws-1"); got != "src-a" {
		t.Fatalf("an empty source overwrote the binding: %q", got)
	}
}
