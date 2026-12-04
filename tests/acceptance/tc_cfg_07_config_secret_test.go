// TC-CFG-07 配置轮换不跨域泄漏；归属 V2-AC18。
package acceptance

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/auth"
)

// tccfg07MemoryService builds the production configuration service over its
// in-memory store. The store is the persistence seam, not a stand-in for the
// thing under test: the service's own validation, revision counter and
// projection remain the code exercised.
func tccfg07MemoryService(t *testing.T) (*agentconfig.Service, *agentconfig.MemoryStore) {
	t.Helper()
	store := agentconfig.NewMemoryStore()
	service, err := agentconfig.New(agentconfig.Config{
		Store: store,
		Clock: func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
	})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	return service, store
}

func tccfg07Scope(serverID, workspaceID, backend, profile string) agentconfig.Scope {
	return agentconfig.Scope{
		ServerID: serverID, WorkspaceID: workspaceID, Backend: backend, Profile: profile,
	}
}

// tccfg07JSONObject is a valid document carrying a marker the leak assertions
// search for. It is intentionally valid JSON so the marker cannot be mistaken
// for a parsing failure.
func tccfg07JSONObject(marker string) json.RawMessage {
	return json.RawMessage(`{"model":"` + marker + `"}`)
}

// tccfg07Digest independently reproduces the reference digest of one
// canonicalized object: sha256 over the key-sorted JSON encoding.
func tccfg07Digest(t *testing.T, document []byte) string {
	t.Helper()
	var object map[string]json.RawMessage
	if err := json.Unmarshal(document, &object); err != nil {
		t.Fatalf("unmarshal reference document: %v", err)
	}
	canonical, err := json.Marshal(object)
	if err != nil {
		t.Fatalf("canonicalize reference document: %v", err)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])
}

// TestValidatedConfigContent__IsNeverStoredOrEchoed is the storage boundary of
// V2-C22: the accepted document is proven by reference, revision and digest,
// and no management or audit answer returns the submitted bytes.
func TestValidatedConfigContent__IsNeverStoredOrEchoed(t *testing.T) {
	service, store := tccfg07MemoryService(t)
	ctx := context.Background()
	marker := "TC-CFG07-CONTENT-MUST-NOT-LEAK-7af3"
	scope := tccfg07Scope("atlas", "ws-core", "omp", "")
	document := tccfg07JSONObject(marker)

	view, err := service.Write(ctx, scope, agentconfig.WriteRequest{
		FileName:  "config.json",
		SecretRef: "s-omp",
		Config:    document,
	}, "operator")
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if view.Revision != 1 {
		t.Fatalf("revision = %d, want 1", view.Revision)
	}
	if view.SecretRef != "s-omp" || view.FileName != "config.json" {
		t.Fatalf("view reference = %q/%q, want s-omp/config.json", view.SecretRef, view.FileName)
	}
	if want := tccfg07Digest(t, document); view.Digest != want {
		t.Fatalf("digest = %q, want sha256 %q", view.Digest, want)
	}
	if view.Size != int64(len(document)) {
		t.Fatalf("size = %d, want %d", view.Size, len(document))
	}

	revision, found, err := service.Resolve(ctx, scope)
	if err != nil || !found {
		t.Fatalf("Resolve = %v/%v, want found", found, err)
	}
	audit, err := service.Audit(ctx)
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if len(audit) != 1 {
		t.Fatalf("audit rows = %d, want 1", len(audit))
	}

	// Every externally observable answer is searched for the submitted bytes.
	// A service that retained the document and echoed it through a view, a
	// resolution or the audit face fails here.
	for name, value := range map[string]any{
		"view": view, "revision": revision, "audit": audit,
		"list": tccfg07List(t, service),
	} {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		if bytes.Contains(encoded, []byte(marker)) {
			t.Fatalf("%s echoed the validated content: %s", name, encoded)
		}
	}

	// The backing store is the last place the content could be retained. Its
	// only write face stores Revision values, which carry no content field;
	// this asserts the realized state, not the type declaration.
	stored, found, err := store.GetRevision(ctx, scope)
	if err != nil || !found {
		t.Fatalf("store revision = %v/%v, want found", found, err)
	}
	encoded, err := json.Marshal(stored)
	if err != nil {
		t.Fatalf("marshal stored revision: %v", err)
	}
	if bytes.Contains(encoded, []byte(marker)) {
		t.Fatalf("the store retained the content: %s", encoded)
	}
}

func tccfg07List(t *testing.T, service *agentconfig.Service) []agentconfig.View {
	t.Helper()
	views, err := service.List(context.Background(), "", "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	return views
}

// TestInvalidConfigDocuments__AreRefusedBeforeStorage pins the input gate: a
// path-shaped file name, a non-object body, an empty Secret reference and an
// oversized document are all refused, and a refusal writes neither a revision
// nor an audit row.
func TestInvalidConfigDocuments__AreRefusedBeforeStorage(t *testing.T) {
	service, _ := tccfg07MemoryService(t)
	ctx := context.Background()
	scope := tccfg07Scope("atlas", "ws-core", "omp", "")
	oversized := json.RawMessage(`{"x":"` + strings.Repeat("a", agentconfig.MaxConfigBytes) + `"}`)

	cases := []struct {
		name    string
		request agentconfig.WriteRequest
	}{
		{
			name:    "path traversal file name",
			request: agentconfig.WriteRequest{FileName: "../config.json", SecretRef: "s-omp", Config: tccfg07JSONObject("x")},
		},
		{
			name:    "wrong extension",
			request: agentconfig.WriteRequest{FileName: "config.yaml", SecretRef: "s-omp", Config: tccfg07JSONObject("x")},
		},
		{
			name:    "file name with slash",
			request: agentconfig.WriteRequest{FileName: "dir/config.json", SecretRef: "s-omp", Config: tccfg07JSONObject("x")},
		},
		{
			name:    "empty secret reference",
			request: agentconfig.WriteRequest{FileName: "config.json", SecretRef: "", Config: tccfg07JSONObject("x")},
		},
		{
			name:    "secret value instead of reference",
			request: agentconfig.WriteRequest{FileName: "config.json", SecretRef: "sk-live-value/with spaces", Config: tccfg07JSONObject("x")},
		},
		{
			name:    "missing body",
			request: agentconfig.WriteRequest{FileName: "config.json", SecretRef: "s-omp"},
		},
		{
			name:    "array body",
			request: agentconfig.WriteRequest{FileName: "config.json", SecretRef: "s-omp", Config: json.RawMessage(`[1,2,3]`)},
		},
		{
			name:    "scalar body",
			request: agentconfig.WriteRequest{FileName: "config.json", SecretRef: "s-omp", Config: json.RawMessage(`"plain"`)},
		},
		{
			name:    "null body",
			request: agentconfig.WriteRequest{FileName: "config.json", SecretRef: "s-omp", Config: json.RawMessage(`null`)},
		},
		{
			name:    "malformed json",
			request: agentconfig.WriteRequest{FileName: "config.json", SecretRef: "s-omp", Config: json.RawMessage(`{"model":`)},
		},
		{
			name:    "oversized body",
			request: agentconfig.WriteRequest{FileName: "config.json", SecretRef: "s-omp", Config: oversized},
		},
	}
	for _, tc := range cases {
		if _, err := service.Write(ctx, scope, tc.request, "operator"); err == nil {
			t.Errorf("%s: Write accepted the document", tc.name)
		}
	}
	if _, found, err := service.Get(ctx, scope); err != nil || found {
		t.Fatalf("Get after refusals = found=%v err=%v, want no revision", found, err)
	}
	audit, err := service.Audit(ctx)
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if len(audit) != 0 {
		t.Fatalf("audit rows after refusals = %d, want 0", len(audit))
	}
}

// TestConfigScopes__AreIsolated pins the four-part identity: a document written
// for one Server/Workspace/backend/profile is invisible to every other
// combination, and a cross-scope lookup is a known absence.
func TestConfigScopes__AreIsolated(t *testing.T) {
	service, _ := tccfg07MemoryService(t)
	ctx := context.Background()

	writes := []struct {
		scope     agentconfig.Scope
		secretRef string
	}{
		{tccfg07Scope("atlas", "ws-core", "omp", ""), "s-atlas-core-omp"},
		{tccfg07Scope("atlas", "ws-core", "omp", "work"), "s-atlas-core-omp-work"},
		{tccfg07Scope("atlas", "ws-core", "codex", ""), "s-atlas-core-codex"},
		{tccfg07Scope("atlas", "ws-dev", "omp", ""), "s-atlas-dev-omp"},
		{tccfg07Scope("harbor", "ws-core", "omp", ""), "s-harbor-core-omp"},
	}
	for _, write := range writes {
		view, err := service.Write(ctx, write.scope, agentconfig.WriteRequest{
			SecretRef: write.secretRef,
			Config:    tccfg07JSONObject("tc-cfg07-" + write.secretRef),
		}, "operator")
		if err != nil {
			t.Fatalf("Write(%s): %v", write.scope.Key(), err)
		}
		if view.Revision != 1 {
			t.Fatalf("Write(%s) revision = %d, want 1", write.scope.Key(), view.Revision)
		}
	}
	for _, write := range writes {
		view, found, err := service.Get(ctx, write.scope)
		if err != nil || !found {
			t.Fatalf("Get(%s) = found=%v err=%v, want its own revision", write.scope.Key(), found, err)
		}
		if view.SecretRef != write.secretRef {
			t.Fatalf("Get(%s) secret = %q, want %q (cross-scope read)", write.scope.Key(), view.SecretRef, write.secretRef)
		}
	}

	// Every one-field mutation of a written scope is a different scope with no
	// configuration. A resolver that dropped one identity field would answer
	// with a neighbour's revision.
	base := tccfg07Scope("atlas", "ws-core", "omp", "")
	neighbours := []agentconfig.Scope{
		tccfg07Scope("atlas", "ws-core", "omp", "other"),
		tccfg07Scope("atlas", "ws-core", "other", ""),
		tccfg07Scope("atlas", "other", "omp", ""),
		tccfg07Scope("other", "ws-core", "omp", ""),
	}
	for _, neighbour := range neighbours {
		if _, found, err := service.Get(ctx, neighbour); err != nil || found {
			t.Fatalf("Get(%s) = found=%v err=%v, want a known absence", neighbour.Key(), found, err)
		}
	}
	if _, found, err := service.Get(ctx, base); err != nil || !found {
		t.Fatalf("Get(%s) = found=%v err=%v, want the written revision", base.Key(), found, err)
	}

	// The list face is filtered by the same identity partition, never merged.
	listed, err := service.List(ctx, "atlas", "ws-core")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	seen := map[string]bool{}
	for _, view := range listed {
		seen[view.SecretRef] = true
	}
	for _, want := range []string{"s-atlas-core-omp", "s-atlas-core-omp-work", "s-atlas-core-codex"} {
		if !seen[want] {
			t.Fatalf("List(atlas, ws-core) missing %q", want)
		}
	}
	for _, unwanted := range []string{"s-atlas-dev-omp", "s-harbor-core-omp"} {
		if seen[unwanted] {
			t.Fatalf("List(atlas, ws-core) leaked %q", unwanted)
		}
	}
}

// TestConfigRotation__FreezesInFlightAttempt pins the snapshot rule: rotation
// moves the scope forward, an already-bound attempt keeps projecting the
// revision it was bound to, only a new attempt sees the new revision, and a
// stale binding cannot be manufactured after the rotation.
func TestConfigRotation__FreezesInFlightAttempt(t *testing.T) {
	service, _ := tccfg07MemoryService(t)
	ctx := context.Background()
	scope := tccfg07Scope("atlas", "ws-core", "omp", "")
	first := tccfg07JSONObject("tc-cfg07-revision-one")
	second := tccfg07JSONObject("tc-cfg07-revision-two")

	view1, err := service.Write(ctx, scope, agentconfig.WriteRequest{SecretRef: "s-omp-one", Config: first}, "operator")
	if err != nil {
		t.Fatalf("Write revision 1: %v", err)
	}
	binding1, err := service.Bind(ctx, scope, "tc07-attempt-one", view1.Revision)
	if err != nil {
		t.Fatalf("Bind attempt one: %v", err)
	}
	if binding1.Revision.Revision != 1 || binding1.Revision.Digest != view1.Digest {
		t.Fatalf("binding one = %+v, want revision 1", binding1.Revision)
	}

	view2, err := service.Write(ctx, scope, agentconfig.WriteRequest{SecretRef: "s-omp-two", Config: second}, "operator")
	if err != nil {
		t.Fatalf("Write revision 2: %v", err)
	}
	if view2.Revision != 2 {
		t.Fatalf("rotated revision = %d, want 2", view2.Revision)
	}

	// The in-flight attempt still sees the revision it was bound to.
	projection1, err := service.Project(ctx, scope, "tc07-attempt-one")
	if err != nil {
		t.Fatalf("Project attempt one after rotation: %v", err)
	}
	if projection1.Revision != 1 || projection1.Digest != view1.Digest || projection1.SecretRef != "s-omp-one" {
		t.Fatalf("frozen projection = %+v, want revision 1 material", projection1)
	}
	if !projection1.ReadOnly {
		t.Fatal("the per-attempt projection is writable")
	}

	// A new attempt sees the rotated revision.
	binding2, err := service.Bind(ctx, scope, "tc07-attempt-two", view2.Revision)
	if err != nil {
		t.Fatalf("Bind attempt two: %v", err)
	}
	if binding2.Revision.Revision != 2 {
		t.Fatalf("new binding revision = %d, want 2", binding2.Revision.Revision)
	}
	projection2, err := service.Project(ctx, scope, "tc07-attempt-two")
	if err != nil {
		t.Fatalf("Project attempt two: %v", err)
	}
	if projection2.Revision != 2 || projection2.Digest != view2.Digest || projection2.SecretRef != "s-omp-two" {
		t.Fatalf("new projection = %+v, want revision 2 material", projection2)
	}

	// A stale revision cannot be bound after the rotation, and an existing
	// attempt cannot be re-bound to the new revision.
	if _, err := service.Bind(ctx, scope, "tc07-attempt-three", view1.Revision); err == nil {
		t.Fatal("Bind accepted the superseded revision after rotation")
	}
	if _, err := service.Bind(ctx, scope, "tc07-attempt-one", view2.Revision); err == nil {
		t.Fatal("Bind re-bound an existing attempt to the rotated revision")
	}
}

// TestConfigProjection__CarriesOnlyTheSelectedBackend is the cross-domain leak
// check at the mount face: the projection names only the selected backend's
// reference, file and digest, and an attempt bound to one backend cannot be
// projected through another backend's scope.
func TestConfigProjection__CarriesOnlyTheSelectedBackend(t *testing.T) {
	service, _ := tccfg07MemoryService(t)
	ctx := context.Background()
	ompScope := tccfg07Scope("atlas", "ws-core", "omp", "")
	codexScope := tccfg07Scope("atlas", "ws-core", "codex", "")
	ompMarker := "TC-CFG07-OMP-ONLY-91be"
	codexMarker := "TC-CFG07-CODEX-ONLY-52cd"

	ompView, err := service.Write(ctx, ompScope, agentconfig.WriteRequest{
		FileName: "omp.json", SecretRef: "s-omp-only", Config: tccfg07JSONObject(ompMarker),
	}, "operator")
	if err != nil {
		t.Fatalf("Write omp: %v", err)
	}
	if _, err := service.Write(ctx, codexScope, agentconfig.WriteRequest{
		FileName: "codex.json", SecretRef: "s-codex-only", Config: tccfg07JSONObject(codexMarker),
	}, "operator"); err != nil {
		t.Fatalf("Write codex: %v", err)
	}
	if _, err := service.Bind(ctx, ompScope, "tc07-attempt-omp", ompView.Revision); err != nil {
		t.Fatalf("Bind omp attempt: %v", err)
	}

	projection, err := service.Project(ctx, ompScope, "tc07-attempt-omp")
	if err != nil {
		t.Fatalf("Project omp attempt: %v", err)
	}
	if projection.SecretRef != "s-omp-only" || projection.FileName != "omp.json" || projection.Revision != ompView.Revision {
		t.Fatalf("projection = %+v, want only the omp scope's material", projection)
	}
	encoded, err := json.Marshal(projection)
	if err != nil {
		t.Fatalf("marshal projection: %v", err)
	}
	for _, forbidden := range []string{codexMarker, "s-codex-only", "codex.json"} {
		if bytes.Contains(encoded, []byte(forbidden)) {
			t.Fatalf("projection leaked another backend's material %q: %s", forbidden, encoded)
		}
	}

	// An attempt already bound to omp cannot be projected through codex.
	if _, err := service.Project(ctx, codexScope, "tc07-attempt-omp"); err == nil {
		t.Fatal("Project served a codex projection for an omp-bound attempt")
	}
}

// tccfg07JobRegistry and tccfg07DoneIndex are the auth module's read seams,
// not the module under test: the issuer's own verification is what the
// revocation assertion drives.
type tccfg07JobRegistry map[string]auth.JobEntry

func (r tccfg07JobRegistry) ByDaemonInWorkspace(workspaceID, daemonID string) (auth.JobEntry, bool) {
	entry, ok := r[daemonID]
	return entry, ok
}

type tccfg07DoneIndex map[string]bool

func (d tccfg07DoneIndex) IsDone(workspaceID, taskID string) bool { return d[taskID] }

// TestConfigRevocation__IsNotDelayedByAFrozenSnapshot checks the failure
// boundary: a frozen per-attempt configuration keeps projecting its own
// revision, but revoking the attempt's credential rejects the token
// immediately — the snapshot never delays or masks the revocation.
func TestConfigRevocation__IsNotDelayedByAFrozenSnapshot(t *testing.T) {
	service, _ := tccfg07MemoryService(t)
	ctx := context.Background()
	scope := tccfg07Scope("atlas", "ws-core", "omp", "")

	view1, err := service.Write(ctx, scope, agentconfig.WriteRequest{
		SecretRef: "s-omp-one", Config: tccfg07JSONObject("tc-cfg07-revoked-revision-one"),
	}, "operator")
	if err != nil {
		t.Fatalf("Write revision 1: %v", err)
	}
	if _, err := service.Bind(ctx, scope, "tc07-attempt-revoked", view1.Revision); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	// The attempt's projection freezes while the scope rotates underneath it.
	if _, err := service.Write(ctx, scope, agentconfig.WriteRequest{
		SecretRef: "s-omp-two", Config: tccfg07JSONObject("tc-cfg07-revoked-revision-two"),
	}, "operator"); err != nil {
		t.Fatalf("Write revision 2: %v", err)
	}
	frozen, err := service.Project(ctx, scope, "tc07-attempt-revoked")
	if err != nil {
		t.Fatalf("Project frozen attempt: %v", err)
	}
	if frozen.Revision != view1.Revision {
		t.Fatalf("frozen revision = %d, want %d", frozen.Revision, view1.Revision)
	}

	now := time.Unix(1_700_000_000, 0)
	issuer, err := auth.NewIssuer(
		bytes.Repeat([]byte{0x42}, auth.MinKeyBytes),
		tccfg07JobRegistry{"fm-tc07-task": {JobRuntimeID: "tc07-runtime", WorkspaceID: "ws-core"}},
		tccfg07DoneIndex{},
		time.Hour,
		auth.WithClock(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	token, err := issuer.Issue("fm-tc07-task", "tc07-task", "ws-core", time.Hour)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := issuer.Verify(token, auth.RequestScope{TaskID: "tc07-task", RuntimeID: "tc07-runtime"}); err != nil {
		t.Fatalf("Verify before revocation: %v", err)
	}

	issuer.Revoke(issuer.Hash(token), "ws-core")

	// No clock advance, no cache window: the revocation is immediate even
	// though the attempt is still holding its frozen projection.
	if _, err := issuer.Verify(token, auth.RequestScope{TaskID: "tc07-task", RuntimeID: "tc07-runtime"}); !errors.Is(err, auth.ErrRevoked) {
		t.Fatalf("Verify immediately after revocation = %v, want ErrRevoked", err)
	}
	// The revocation did not rewrite the frozen snapshot, and the snapshot
	// does not resurrect the credential.
	stillFrozen, err := service.Project(ctx, scope, "tc07-attempt-revoked")
	if err != nil {
		t.Fatalf("Project after revocation: %v", err)
	}
	if stillFrozen.Revision != view1.Revision || stillFrozen.Digest != view1.Digest {
		t.Fatalf("revocation rewrote the frozen snapshot: %+v", stillFrozen)
	}
}
