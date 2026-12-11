package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type boundProbeFake struct {
	name    string
	version string
	err     error
	gotPath string
}

func (a *boundProbeFake) Name() string                { return a.name }
func (a *boundProbeFake) Kinds() []Kind               { return []Kind{KindModels} }
func (a *boundProbeFake) Probe(context.Context) error { return nil }
func (a *boundProbeFake) RequiresBoundInputs() bool   { return true }
func (a *boundProbeFake) Enumerate(context.Context, Call) (Outcome, error) {
	return Outcome{Class: ClassEmpty, Models: []Model{}}, nil
}
func (a *boundProbeFake) ProbeBound(_ context.Context, path string) (string, error) {
	a.gotPath = path
	return a.version, a.err
}

// TestVerifyAll__ReportsEveryAdapterInNameOrder pins the fleet probe: one pass
// covers every registered adapter, records each verdict and answers sorted.
func TestVerifyAll__ReportsEveryAdapterInNameOrder(t *testing.T) {
	healthy := &fakeAdapter{name: "zulu", kinds: []Kind{KindModels}}
	broken := &fakeAdapter{name: "alpha", kinds: []Kind{KindModels}, probeErr: errors.New("surface missing")}
	service := newService(t,
		AdapterRegistration{Adapter: healthy},
		AdapterRegistration{Adapter: broken},
	)
	statuses := service.VerifyAll(context.Background())
	if len(statuses) != 2 || statuses[0].Name != "alpha" || statuses[1].Name != "zulu" {
		t.Fatalf("statuses = %+v, want both adapters in name order", statuses)
	}
	if statuses[0].Trusted || statuses[0].Reason != "surface missing" {
		t.Fatalf("alpha = %+v, want the probe refusal", statuses[0])
	}
	if !statuses[1].Trusted || statuses[1].VerifiedAt == "" {
		t.Fatalf("zulu = %+v, want a trusted verdict with its timestamp", statuses[1])
	}
}

// TestTrustPublished__RecordsADeploymentTrustVerdict: a verified published
// payload trusts the adapter without a global binary probe, and an unknown
// name is not invented into the table.
func TestTrustPublished__RecordsADeploymentTrustVerdict(t *testing.T) {
	adapter := &fakeAdapter{name: "omp", kinds: []Kind{KindModels}}
	service := newService(t, AdapterRegistration{Adapter: adapter})

	status := service.TrustPublished("omp", "1.4.2")
	if !status.Trusted || status.Reason != "" || status.VerifiedAt == "" {
		t.Fatalf("status = %+v, want a trusted verdict", status)
	}
	again := service.TrustPublished("omp", "1.4.2")
	if !again.Trusted || again.VerifiedAt != status.VerifiedAt {
		t.Fatalf("second trust = %+v, want the unchanged verdict", again)
	}
	unknown := service.TrustPublished("codex", "1.0.0")
	if unknown.Name != "codex" || unknown.Trusted {
		t.Fatalf("unknown trust = %+v, want only the name", unknown)
	}
	table := service.Adapters()
	if len(table) != 1 || table[0].Name != "omp" || !table[0].Trusted {
		t.Fatalf("table = %+v, want the trusted omp adapter", table)
	}
}

// TestVerifyBoundAdapter__ComparesThePayloadsExactVersion: registration checks
// the bytes the Job will run and refuses a different or missing version.
func TestVerifyBoundAdapter__ComparesThePayloadsExactVersion(t *testing.T) {
	adapter := &boundProbeFake{name: "omp", version: "1.4.2"}
	plain := &fakeAdapter{name: "codex", kinds: []Kind{KindModels}}
	service := newService(t,
		AdapterRegistration{Adapter: adapter},
		AdapterRegistration{Adapter: plain},
	)
	if err := service.VerifyBoundAdapter(context.Background(), "omp", "/artifacts/omp", " 1.4.2 "); err != nil {
		t.Fatalf("VerifyBoundAdapter: %v", err)
	}
	if adapter.gotPath != "/artifacts/omp" {
		t.Fatalf("probed path = %q, want the verified payload", adapter.gotPath)
	}
	if err := service.VerifyBoundAdapter(context.Background(), "omp", "/artifacts/omp", "1.4.3"); err == nil ||
		!strings.Contains(err.Error(), "candidate declares") {
		t.Fatalf("version mismatch = %v, want the exact-version refusal", err)
	}
	adapter.version = " "
	if err := service.VerifyBoundAdapter(context.Background(), "omp", "/artifacts/omp", "1.4.2"); err == nil ||
		!strings.Contains(err.Error(), "did not report a version") {
		t.Fatalf("empty version = %v, want the missing-version refusal", err)
	}
	adapter.err = errors.New("payload is not executable")
	if err := service.VerifyBoundAdapter(context.Background(), "omp", "/artifacts/omp", "1.4.2"); err == nil ||
		!strings.Contains(err.Error(), "not executable") {
		t.Fatalf("probe error = %v, want the payload error", err)
	}
	if err := service.VerifyBoundAdapter(context.Background(), "codex", "/artifacts/codex", "1.0.0"); err == nil ||
		!strings.Contains(err.Error(), "does not support a bound probe") {
		t.Fatalf("unbound adapter = %v, want the unsupported refusal", err)
	}
	if err := service.VerifyBoundAdapter(context.Background(), "missing", "/x", "1"); !errors.Is(err, ErrAdapterNotFound) {
		t.Fatalf("unknown adapter = %v, want ErrAdapterNotFound", err)
	}
}

// failingListStore refuses the recovery read so New reports it instead of
// treating the registry as empty.
type failingListStore struct {
	*MemoryStore
	err error
}

func (s *failingListStore) ListRequests(context.Context) ([]Request, error) {
	return nil, s.err
}

// TestNew__FailsInterruptedRequestsAndSurvivesARecoveryRead: a restart cannot
// prove an in-flight command had no side effect, so the request becomes a
// failed history entry; an unreadable registry leaves the service usable.
func TestNew__FailsInterruptedRequestsAndSurvivesARecoveryRead(t *testing.T) {
	store := NewMemoryStore()
	now := testNow.Add(-time.Minute)
	for _, state := range []string{"queued", "running", "completed"} {
		if err := store.PutRequest(context.Background(), Request{
			ID: "dsc-" + state, ServerID: "atlas", WorkspaceID: "core", RuntimeID: "rt",
			Kind: KindModels, Adapter: "omp", State: state, CreatedAt: now,
		}); err != nil {
			t.Fatalf("seed %s: %v", state, err)
		}
	}
	service, err := New(Config{Store: store, Clock: func() time.Time { return testNow }})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for _, state := range []string{"queued", "running"} {
		request, err := service.Get(context.Background(), "dsc-"+state)
		if err != nil {
			t.Fatalf("Get %s: %v", state, err)
		}
		if request.State != "completed" || request.Result == nil || request.Result.Class != ClassFailed {
			t.Fatalf("%s request = %+v, want the failed restart verdict", state, request)
		}
		if request.CompletedAt == nil || !strings.Contains(request.Result.Detail, "restarted") {
			t.Fatalf("%s detail = %+v", state, request.Result)
		}
	}
	completed, err := service.Get(context.Background(), "dsc-completed")
	if err != nil || completed.State != "completed" || completed.Result != nil {
		t.Fatalf("completed request = %+v, %v; want it left alone", completed, err)
	}

	survived, err := New(Config{Store: &failingListStore{MemoryStore: NewMemoryStore(), err: errors.New("registry unreadable")}})
	if err != nil {
		t.Fatalf("New with an unreadable registry: %v", err)
	}
	if _, err := survived.Get(context.Background(), "dsc-x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get on the surviving service = %v, want ErrNotFound", err)
	}
}

// TestFileStore__PersistsTheCurrentResultAcrossReload keeps the on-disk shape
// round-tripping: requests and each environment's latest result survive a
// restart, and history stays bounded.
func TestFileStore__PersistsTheCurrentResultAcrossReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "discovery.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	completed := testNow
	request := Request{
		ID: "dsc-1", ServerID: "atlas", WorkspaceID: "core", RuntimeID: "rt",
		Kind: KindModels, Adapter: "omp", State: "completed", Generation: 1,
		CreatedAt: testNow.Add(-time.Second), CompletedAt: &completed,
		Result: &Result{
			Class: ClassNonEmpty, Provider: "omp",
			Models: []Model{{ID: "m1", Provider: "omp"}}, Capabilities: []Capability{},
			CompletedAt: completed,
		},
	}
	if err := store.PutRequest(context.Background(), request); err != nil {
		t.Fatalf("PutRequest: %v", err)
	}
	latest := Latest{
		RequestID: "dsc-1", Generation: 1, Fingerprint: "fp", Adapter: "omp",
		Result: *request.Result, CompletedAt: completed,
	}
	if err := store.PutLatest(context.Background(), "env-key", latest); err != nil {
		t.Fatalf("PutLatest: %v", err)
	}

	reloaded, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	gotRequest, ok, err := reloaded.GetRequest(context.Background(), "dsc-1")
	if err != nil || !ok {
		t.Fatalf("GetRequest = %v, %v", ok, err)
	}
	if gotRequest.Result == nil || len(gotRequest.Result.Models) != 1 ||
		gotRequest.Result.Models[0].ID != "m1" || gotRequest.CompletedAt == nil {
		t.Fatalf("request = %+v, want the persisted result", gotRequest)
	}
	gotLatest, ok, err := reloaded.GetLatest(context.Background(), "env-key")
	if err != nil || !ok || gotLatest.RequestID != "dsc-1" || gotLatest.Result.Class != ClassNonEmpty {
		t.Fatalf("latest = %+v, %v, %v", gotLatest, ok, err)
	}
}

// TestFileStore__RefusesAnUnreadableOrMalformedRegistry: startup must not
// silently lose the history, and an unreadable path is an error rather than an
// empty registry.
func TestFileStore__RefusesAnUnreadableOrMalformedRegistry(t *testing.T) {
	malformed := filepath.Join(t.TempDir(), "discovery.json")
	if err := os.WriteFile(malformed, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write malformed registry: %v", err)
	}
	if _, err := NewFileStore(malformed); err == nil || !strings.Contains(err.Error(), "parse the discovery registry") {
		t.Fatalf("malformed NewFileStore = %v, want a parse refusal", err)
	}
	directory := t.TempDir()
	if _, err := NewFileStore(directory); err == nil || !strings.Contains(err.Error(), "read the discovery registry") {
		t.Fatalf("directory NewFileStore = %v, want a read refusal", err)
	}
}

// TestFileStore__KeepsTheRequestHistoryBounded: the document never grows past
// MaxRequests, and the newest requests are the ones kept.
func TestFileStore__KeepsTheRequestHistoryBounded(t *testing.T) {
	store, err := NewFileStore(filepath.Join(t.TempDir(), "discovery.json"))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	for i := range MaxRequests + 3 {
		request := Request{
			ID:       fmt.Sprintf("dsc-%04d", i),
			ServerID: "atlas", WorkspaceID: "core", RuntimeID: "rt", Kind: KindModels,
			Adapter: "omp", State: "completed", CreatedAt: testNow.Add(time.Duration(i) * time.Second),
		}
		if err := store.PutRequest(context.Background(), request); err != nil {
			t.Fatalf("PutRequest %d: %v", i, err)
		}
	}
	requests, err := store.ListRequests(context.Background())
	if err != nil {
		t.Fatalf("ListRequests: %v", err)
	}
	if len(requests) != MaxRequests {
		t.Fatalf("history = %d, want the %d-request bound", len(requests), MaxRequests)
	}
	if requests[len(requests)-1].CreatedAt.Sub(testNow) != time.Duration(MaxRequests+2)*time.Second {
		t.Fatalf("newest request = %+v, want the last write kept", requests[len(requests)-1])
	}
}

// TestAdminGetAdaptersAndVerifyAll__AnswerTheManagementRoutes covers the read
// and fleet-probe routes an operator uses.
func TestAdminGetAdaptersAndVerifyAll__AnswerTheManagementRoutes(t *testing.T) {
	adapter := &fakeAdapter{name: "omp", kinds: []Kind{KindModels}, enumerate: func(context.Context, Call) (Outcome, error) {
		return Outcome{Class: ClassEmpty, Models: []Model{}}, nil
	}}
	service := newService(t, AdapterRegistration{Adapter: adapter})
	handler := testDiscoveryAdmin(t, service, true, true)

	recorder := serveDiscoveryAdmin(handler, http.MethodPost, "/admin/discovery/requests",
		`{"server_id":"atlas","workspace_id":"core","runtime_id":"rt","kind":"models","adapter":"omp","platform":"linux/amd64","config_revision":1}`)
	if recorder.Code != http.StatusOK {
		t.Fatalf("submit status = %d body %s", recorder.Code, recorder.Body.String())
	}
	var request Request
	if err := json.Unmarshal(recorder.Body.Bytes(), &request); err != nil {
		t.Fatalf("decode submit: %v", err)
	}
	recorder = serveDiscoveryAdmin(handler, http.MethodGet, "/admin/discovery/requests/"+request.ID, "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("get status = %d body %s", recorder.Code, recorder.Body.String())
	}
	var got Request
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil || got.ID != request.ID {
		t.Fatalf("get = %+v, %v; want %s", got, err, request.ID)
	}
	recorder = serveDiscoveryAdmin(handler, http.MethodGet, "/admin/discovery/requests/dsc-missing", "")
	if recorder.Code != http.StatusNotFound || !strings.Contains(recorder.Body.String(), "not registered") {
		t.Fatalf("missing get = %d body %s", recorder.Code, recorder.Body.String())
	}

	recorder = serveDiscoveryAdmin(handler, http.MethodGet, "/admin/discovery/adapters", "")
	var table []AdapterStatus
	if err := json.Unmarshal(recorder.Body.Bytes(), &table); err != nil || recorder.Code != http.StatusOK {
		t.Fatalf("adapters = %d %s (%v)", recorder.Code, recorder.Body.String(), err)
	}
	if len(table) != 1 || table[0].Name != "omp" {
		t.Fatalf("table = %+v, want the registered adapter", table)
	}
	recorder = serveDiscoveryAdmin(handler, http.MethodPost, "/admin/discovery/adapters/verify", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("verify all status = %d body %s", recorder.Code, recorder.Body.String())
	}
	var statuses []AdapterStatus
	if err := json.Unmarshal(recorder.Body.Bytes(), &statuses); err != nil {
		t.Fatalf("decode verify all: %v", err)
	}
	if len(statuses) != 1 || !statuses[0].Trusted {
		t.Fatalf("statuses = %+v, want the probed adapter trusted", statuses)
	}
	recorder = serveDiscoveryAdmin(handler, http.MethodPost, "/admin/discovery/adapters/missing/verify", "")
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("unknown verify status = %d body %s", recorder.Code, recorder.Body.String())
	}
}
