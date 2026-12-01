package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/daemonauth"
	"github.com/tsic404/foreman/internal/gateway"
	"github.com/tsic404/foreman/internal/workspace"
)

func TestBindDaemonWorkspacesExpandsStarToEveryServedWorkspace(t *testing.T) {
	getenv := func(key string) string {
		switch key {
		case daemonauth.EnvDaemonTokens:
			return "company-02=tok-02,company-05=tok-05"
		case daemonauth.EnvDaemonTokenWorkspaces:
			return "company-02=*,company-05=ws-2"
		default:
			return ""
		}
	}
	store, err := daemonauth.LoadUnbound(getenv)
	if err != nil {
		t.Fatalf("LoadUnbound: %v", err)
	}
	if err := bindDaemonWorkspaces(store, []string{"ws-1", "ws-2"}); err != nil {
		t.Fatalf("bindDaemonWorkspaces: %v", err)
	}
	star, _ := store.Verify("tok-02")
	if !star.Allows("ws-1") || !star.Allows("ws-2") {
		t.Fatalf("star credential = %+v, want every served workspace", star)
	}
	narrow, _ := store.Verify("tok-05")
	if narrow.Allows("ws-1") || !narrow.Allows("ws-2") {
		t.Fatalf("explicit credential = %+v, want ws-2 only", narrow)
	}
}

func TestBindDaemonWorkspacesRejectsAnUnservedWorkspace(t *testing.T) {
	getenv := func(key string) string {
		switch key {
		case daemonauth.EnvDaemonTokens:
			return "company-02=tok-02"
		case daemonauth.EnvDaemonTokenWorkspaces:
			return "company-02=ws-9"
		default:
			return ""
		}
	}
	store, err := daemonauth.LoadUnbound(getenv)
	if err != nil {
		t.Fatalf("LoadUnbound: %v", err)
	}
	if err := bindDaemonWorkspaces(store, []string{"ws-1"}); err == nil {
		t.Fatal("a binding to an unserved workspace must be refused")
	}
}

func TestResolveIdentitiesReplacesAPhantomWorkspace(t *testing.T) {
	const phantom = "aaaaaaaa-1111-4111-8111-111111111111"
	const alias = "bbbbbbbb-2222-4222-8222-222222222222"
	const real = "cccccccc-3333-4333-8333-333333333333"
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/daemon/workspaces":
			_, _ = w.Write([]byte(`[{"id":"` + phantom + `","name":"coding"},{"id":"` + real + `","name":"patchwork"}]`))
		case "/api/workspaces/" + phantom:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"workspace not found"}`))
		case "/api/workspaces/" + alias:
			_, _ = w.Write([]byte(`{"id":"` + alias + `","name":"coding"}`))
		case "/api/workspaces/" + real:
			_, _ = w.Write([]byte(`{"id":"` + real + `","name":"patchwork"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fake.Close()

	upstream := gateway.NewUpstream(fake.URL, "test")
	deployment := workspace.Deployment{
		Scope:        workspace.ScopeUser,
		UserToken:    "mul_user",
		BaseDaemonID: "foreman",
		Aliases:      []string{alias},
	}
	_, ids, names, err := resolveIdentities(context.Background(), deployment, upstream,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("resolveIdentities: %v", err)
	}
	got := strings.Join(ids, ",")
	if strings.Contains(got, phantom) {
		t.Fatalf("ids = %s, the phantom id must not be served", got)
	}
	if !strings.Contains(got, alias) || !strings.Contains(got, real) {
		t.Fatalf("ids = %s, want the alias and the real workspace", got)
	}
	if names[alias] != "coding" {
		t.Fatalf("names[alias] = %q, want coding", names[alias])
	}
}
