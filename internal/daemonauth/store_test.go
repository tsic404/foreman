package daemonauth_test

import (
	"errors"
	"testing"

	"github.com/tsic404/foreman/internal/daemonauth"
)

func env(pairs map[string]string) func(string) string {
	return func(k string) string { return pairs[k] }
}

func TestLoadRequiresBindingAndRejectsDuplicates(t *testing.T) {
	// A token shared by two identities must refuse startup: otherwise one
	// daemon could impersonate another.
	_, err := daemonauth.Load(env(map[string]string{
		daemonauth.EnvDaemonTokens:          "a=same,b=same",
		daemonauth.EnvDaemonTokenWorkspaces: "a=ws,b=ws",
	}))
	if err == nil {
		t.Fatal("a shared token must be refused")
	}

	// A missing workspace binding must refuse startup in the strict form.
	_, err = daemonauth.Load(env(map[string]string{
		daemonauth.EnvDaemonTokens: "a=tok-a",
	}))
	if !errors.Is(err, daemonauth.ErrWorkspaceUnbound) {
		t.Fatalf("err = %v, want ErrWorkspaceUnbound", err)
	}

	// The discovery form allows it, and Bind fills it in later.
	store, err := daemonauth.LoadUnbound(env(map[string]string{
		daemonauth.EnvDaemonTokens: "a=tok-a",
	}))
	if err != nil {
		t.Fatalf("unbound load: %v", err)
	}
	cred, err := store.Verify("tok-a")
	if err != nil || cred.DaemonID != "a" || len(cred.Workspaces) != 0 {
		t.Fatalf("verify = %+v err=%v", cred, err)
	}
	store.Bind("a", "ws-1")
	if cred, _ := store.Verify("tok-a"); !cred.Allows("ws-1") {
		t.Fatalf("bind did not stick: %+v", cred)
	}
}

func TestMultiWorkspaceBindings(t *testing.T) {
	store, err := daemonauth.LoadUnbound(env(map[string]string{
		daemonauth.EnvDaemonTokens:          "demo-a" + "=" + "tok-a" + ",company-05" + "=" + "tok-b" + ",local" + "=" + "tok-c",
		daemonauth.EnvDaemonTokenWorkspaces: "demo-a" + "=" + "ws-1" + "|" + "ws-2" + ",company-05" + "=" + "*" + ",local" + "=" + "ws-2",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	cred, _ := store.Verify("tok-a")
	if !cred.Allows("ws-1") || !cred.Allows("ws-2") || cred.Allows("ws-3") {
		t.Fatalf("company-02 = %+v", cred)
	}
	if !store.SetWorkspaces("company-05", []string{"ws-1", "ws-2", "ws-3"}) {
		t.Fatal("set allowed workspaces failed")
	}
	cred, _ = store.Verify("tok-b")
	if !cred.Allows("ws-3") || len(cred.Workspaces) != 3 {
		t.Fatalf("company-05 = %+v", cred)
	}
	cred, _ = store.Verify("tok-c")
	if !cred.Allows("ws-2") || cred.Allows("ws-1") {
		t.Fatalf("local = %+v", cred)
	}
	if _, err := daemonauth.Load(env(map[string]string{
		daemonauth.EnvDaemonTokens: "bare=tok",
	})); !errors.Is(err, daemonauth.ErrWorkspaceUnbound) {
		t.Fatalf("strict load err = %v, want ErrWorkspaceUnbound", err)
	}
}

func TestVerifyFailsClosed(t *testing.T) {
	store, err := daemonauth.Load(env(map[string]string{
		daemonauth.EnvDaemonTokens:          "a=tok-a",
		daemonauth.EnvDaemonTokenWorkspaces: "a=ws",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if _, err := store.Verify(""); !errors.Is(err, daemonauth.ErrMissingCredential) {
		t.Fatalf("empty token err = %v", err)
	}
	if _, err := store.Verify("tok-b"); !errors.Is(err, daemonauth.ErrUnknownCredential) {
		t.Fatalf("unknown token err = %v", err)
	}
	if _, err := store.Verify("tok-a"); err != nil {
		t.Fatalf("valid token rejected: %v", err)
	}
}
