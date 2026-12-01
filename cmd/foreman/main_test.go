package main

import (
	"testing"

	"github.com/tsic404/foreman/internal/daemonauth"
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
