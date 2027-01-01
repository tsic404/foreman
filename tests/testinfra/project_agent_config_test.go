package testinfra

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/registry"
)

const (
	projectProfile   = "44444444-4444-4444-8444-444444444444"
	projectSecretRef = "foreman-test-agent-config"
)

type projectRun struct {
	err            error
	stderr         string
	calls          string
	argv           string
	curlArgs       string
	secretName     string
	secretNS       string
	secretKey      string
	secretDocument string
	manifest       string
}

type projectFrozenConfig struct {
	Revision   uint64
	SecretRef  string
	SecretName string
	FileName   string
	MountPath  string
	Digest     string
}

func TestProjectAgentConfigProjectsTheRegisteredRevision(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	fileName := "models.json"
	dir := t.TempDir()
	canonical := writeProjectProjection(t, dir, taskID, 1, fileName, scriptedConfig())

	first := runProjectAgentConfig(t, dir, taskID, 1, nil)
	if first.err != nil {
		t.Fatalf("project-agent-config.sh failed: %v\n--- stderr ---\n%s", first.err, first.stderr)
	}
	wantName := agentconfig.SecretNameForAttempt(registry.AttemptID(taskID, 1))
	assertProjectSecretManifest(t, first, wantName, fileName, canonical)
	if got := strings.Count(first.calls, "--dry-run=client"); got != 1 {
		t.Errorf("dry-run calls = %d, want 1; the Secret must be rendered before apply:\n%s", got, first.calls)
	}
	if got := strings.Count(first.calls, " create secret generic "); got != 1 {
		t.Errorf("create Secret calls = %d, want 1\n%s", got, first.calls)
	}
	assertProjectDidNotRestart(t, first.calls)
	if strings.Contains(first.calls, "b3BzLXRva2Vu") || strings.Contains(first.calls, "fixture-key") {
		t.Errorf("a credential reached a kubectl argument:\n%s", first.calls)
	}
	if strings.Contains(first.argv, "fixture-key") {
		t.Errorf("the model credential reached an external command argv")
	}

	second := runProjectAgentConfig(t, dir, taskID, 1, nil)
	if second.err != nil {
		t.Fatalf("rerun project-agent-config.sh failed: %v\n--- stderr ---\n%s", second.err, second.stderr)
	}
	if second.secretName != first.secretName || second.secretKey != first.secretKey ||
		second.secretDocument != first.secretDocument || second.secretNS != first.secretNS {
		t.Errorf("rerun changed the projected Secret: first %+v, second %+v", first, second)
	}
	assertProjectSecretManifest(t, second, wantName, fileName, canonical)
	if got := strings.Count(second.calls, "--dry-run=client"); got != 2 {
		t.Errorf("dry-run calls after rerun = %d, want 2 (one per run)\n%s", got, second.calls)
	}
	if got := strings.Count(second.calls, " create secret generic "); got != 2 {
		t.Errorf("create Secret calls = %d, want 2 (one per run)\n%s", got, second.calls)
	}
	if got := strings.Count(second.calls, "apply -f "); got != 2 {
		t.Errorf("apply calls = %d, want 2 (one per run)\n%s", got, second.calls)
	}
	assertProjectDidNotRestart(t, second.calls)
}

func TestProjectAgentConfigMatchesTheProductSlugRule(t *testing.T) {
	taskID := "task-" + strings.Repeat("a", 40)
	fileName := "config.json"
	dir := t.TempDir()
	canonical := writeProjectProjection(t, dir, taskID, 2, fileName, scriptedConfig())

	run := runProjectAgentConfig(t, dir, taskID, 2, nil)
	if run.err != nil {
		t.Fatalf("project-agent-config.sh failed: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if len(registry.AttemptID(taskID, 2)) <= 40 {
		t.Fatalf("fixture task id is too short to exercise the hashed slug: %q", registry.AttemptID(taskID, 2))
	}
	wantName := agentconfig.SecretNameForAttempt(registry.AttemptID(taskID, 2))
	assertProjectSecretManifest(t, run, wantName, fileName, canonical)
}

func TestProjectAgentConfigMatchesTheAdminCanonicalForm(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	baseURL := "http://gateway.test:8000/v1?a=1&b=2<tag>"
	apiKey := "sk-test<key>&value"
	modelID := "model\u2028id\u2029/part"
	raw := endpointConfig(baseURL, apiKey, modelID)
	dir := t.TempDir()
	canonical := writeProjectProjection(t, dir, taskID, 1, "config.json", raw)

	run := runProjectAgentConfig(t, dir, taskID, 1, projectEndpointEnv(baseURL, modelID, apiKey))
	if run.err != nil {
		t.Fatalf("project-agent-config.sh rejected an endpoint revision: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if run.secretDocument != string(canonical) {
		t.Errorf("projected document digest %s does not match ValidateWrite canonical digest %s",
			digestOf([]byte(run.secretDocument)), digestOf(canonical))
	}
	if !bytes.Contains([]byte(run.secretDocument), []byte("\\u2028")) ||
		!bytes.Contains([]byte(run.secretDocument), []byte("\\u2029")) {
		t.Errorf("projected canonical bytes did not escape U+2028/U+2029: %s", run.secretDocument)
	}
}

func TestProjectAgentConfigKeepsFileCredentialOutOfArgv(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	sentinel := "sk-file-sentinel-9f2c4a7b"
	baseURL := "http://gateway.test:8000/v1"
	modelID := "model-credential"
	raw := endpointConfig(baseURL, sentinel, modelID)
	dir := t.TempDir()
	writeProjectProjection(t, dir, taskID, 1, "config.json", raw)
	keyPath := filepath.Join(dir, "model-api-key")
	if err := os.WriteFile(keyPath, []byte(sentinel), 0o600); err != nil {
		t.Fatal(err)
	}
	env := projectEndpointEnv(baseURL, modelID, "")
	env["TEST_MULTICA_MODEL_API_KEY_FILE"] = keyPath

	run := runProjectAgentConfig(t, dir, taskID, 1, env)
	if run.err != nil {
		t.Fatalf("project-agent-config.sh failed: %v\n--- stderr ---\n%s", run.err, redact(run.stderr, sentinel))
	}
	if !strings.Contains(run.secretDocument, sentinel) {
		t.Fatal("projected document does not carry the file credential")
	}
	var doc modelsDocument
	if err := json.Unmarshal([]byte(run.secretDocument), &doc); err != nil {
		t.Fatal("projected document is not valid JSON")
	}
	provider := doc.Providers["foreman-test"]
	if provider.APIKey != sentinel {
		t.Fatal("projected provider does not carry the file credential verbatim")
	}
	if strings.Contains(run.argv, sentinel) {
		t.Fatal("an external command argv contained the file credential")
	}
	if strings.Contains(run.calls, sentinel) || strings.Contains(run.curlArgs, sentinel) {
		t.Fatal("a kubectl or curl argv contained the file credential")
	}
}

func TestProjectAgentConfigUsesBoundRevisionAfterScopeRotation(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	firstURL, firstModel := "http://gateway.test/v1?r=1", "model-r1"
	secondURL, secondModel := "http://gateway.test/v1?r=2", "model-r2"
	firstConfig := endpointConfig(firstURL, "sk-r1", firstModel)
	secondConfig := endpointConfig(secondURL, "sk-r2", secondModel)
	dir := t.TempDir()
	firstCanonical, secondCanonical := writeProjectProjectionAfterRotation(t, dir, taskID, 1,
		"models.json", firstConfig, "config.json", secondConfig, false)

	run := runProjectAgentConfig(t, dir, taskID, 1, projectEndpointEnv(firstURL, firstModel, "sk-r1"))
	if run.err != nil {
		t.Fatalf("project-agent-config.sh failed: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	wantName := agentconfig.SecretNameForAttempt(registry.AttemptID(taskID, 1))
	if run.secretName != wantName || run.secretKey != "models.json" {
		t.Errorf("projected %s key %s, want %s key models.json (the bound R1 revision)", run.secretName, run.secretKey, wantName)
	}
	if run.secretDocument != string(firstCanonical) || run.secretDocument == string(secondCanonical) {
		t.Errorf("projected content is not the bound R1 canonical document")
	}
	assertProjectSecretManifest(t, run, wantName, "models.json", firstCanonical)
}

func TestProjectAgentConfigRefusesCurrentRevisionForBoundAttempt(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	firstURL, firstModel := "http://gateway.test/v1?r=1", "model-r1"
	secondURL, secondModel := "http://gateway.test/v1?r=2", "model-r2"
	firstConfig := endpointConfig(firstURL, "sk-r1", firstModel)
	secondConfig := endpointConfig(secondURL, "sk-r2", secondModel)
	dir := t.TempDir()
	writeProjectProjectionAfterRotation(t, dir, taskID, 1,
		"models.json", firstConfig, "config.json", secondConfig, false)

	// The local environment is the scope's current R2; the attempt is bound to
	// R1. A projection that trusted the scope would overwrite the attempt here.
	run := runProjectAgentConfig(t, dir, taskID, 1, projectEndpointEnv(secondURL, secondModel, "sk-r2"))
	if run.err == nil {
		t.Fatal("project-agent-config.sh projected the scope's current R2 over the bound R1 attempt")
	}
	if !strings.Contains(run.stderr, "does not match the bound revision digest") {
		t.Errorf("stderr does not report the bound-revision mismatch:\n%s", run.stderr)
	}
	if run.secretName != "" || run.manifest != "" || strings.Contains(run.calls, " create secret generic ") ||
		strings.Contains(run.calls, "apply -f ") {
		t.Errorf("a mismatched current revision still touched the attempt Secret:\n%s", run.calls)
	}
	assertProjectDidNotRestart(t, run.calls)
}

func TestProjectAgentConfigRefusesWhenJobFreezesAnotherRevision(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	firstURL, firstModel := "http://gateway.test/v1?r=1", "model-r1"
	secondURL, secondModel := "http://gateway.test/v1?r=2", "model-r2"
	firstConfig := endpointConfig(firstURL, "sk-r1", firstModel)
	secondConfig := endpointConfig(secondURL, "sk-r2", secondModel)
	dir := t.TempDir()
	// The claim bound the attempt to R1, then the rules resolver froze R2 into
	// the Job. The interface still serves R1; the fixture must reject because
	// the Job would mount the R2 projection.
	writeProjectProjectionAfterRotation(t, dir, taskID, 1,
		"models.json", firstConfig, "config.json", secondConfig, true)

	run := runProjectAgentConfig(t, dir, taskID, 1, projectEndpointEnv(firstURL, firstModel, "sk-r1"))
	if run.err == nil {
		t.Fatal("project-agent-config.sh wrote a Secret while the Job froze a different revision")
	}
	if !strings.Contains(run.stderr, "does not match the Job's frozen") {
		t.Errorf("stderr does not report the frozen-revision mismatch:\n%s", run.stderr)
	}
	if run.secretName != "" || run.manifest != "" || strings.Contains(run.calls, " create secret generic ") ||
		strings.Contains(run.calls, "apply -f ") {
		t.Errorf("a stale interface projection still wrote a Secret:\n%s", run.calls)
	}
}

func TestProjectAgentConfigRefusesUnboundAttemptWithJob(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	dir := t.TempDir()
	writeProjectUnboundState(t, dir, taskID, 1, "config.json", scriptedConfig())

	run := runProjectAgentConfig(t, dir, taskID, 1, nil)
	if run.err == nil {
		t.Fatal("project-agent-config.sh treated an unbound attempt as provable")
	}
	if !strings.Contains(run.stderr, "is not bound to an agent-config revision") {
		t.Errorf("stderr does not report the unbound attempt:\n%s", run.stderr)
	}
	if strings.Contains(run.calls, "port-forward") || strings.Contains(run.calls, " create secret generic ") ||
		strings.Contains(run.calls, "apply -f ") {
		t.Errorf("the entry opened the projection or wrote a Secret for an unbound attempt:\n%s", run.calls)
	}
}

func TestProjectAgentConfigRefusesJobWithoutProjectionVolume(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	dir := t.TempDir()
	writeProjectProjectionWithoutJobProjection(t, dir, taskID, 1, "config.json", scriptedConfig())

	run := runProjectAgentConfig(t, dir, taskID, 1, nil)
	if run.err == nil {
		t.Fatal("project-agent-config.sh accepted a Job without a projection volume")
	}
	if !strings.Contains(run.stderr, "has no frozen agent-config projection volume") {
		t.Errorf("stderr does not report the missing projection volume:\n%s", run.stderr)
	}
	if strings.Contains(run.calls, "port-forward") || strings.Contains(run.calls, " create secret generic ") ||
		strings.Contains(run.calls, "apply -f ") {
		t.Errorf("the entry opened the projection or wrote a Secret for a Job without projection:\n%s", run.calls)
	}
}

func TestProjectAgentConfigRefusesARevisionWithDifferentContent(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	dir := t.TempDir()
	writeProjectProjection(t, dir, taskID, 1, "config.json", scriptedConfig())
	projectionPath := filepath.Join(dir, "state", "agent-config-projection.json")
	var projection map[string]any
	body, err := os.ReadFile(projectionPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &projection); err != nil {
		t.Fatal(err)
	}
	projection["sha256"] = strings.Repeat("0", sha256.Size*2)
	changed, err := json.Marshal(projection)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(projectionPath, changed, 0o600); err != nil {
		t.Fatal(err)
	}

	run := runProjectAgentConfig(t, dir, taskID, 1, nil)
	if run.err == nil {
		t.Fatal("project-agent-config.sh accepted a projection with a different digest")
	}
	if !strings.Contains(run.stderr, "does not match the Job's frozen") {
		t.Errorf("stderr does not report the digest mismatch:\n%s", run.stderr)
	}
	if run.secretName != "" || run.manifest != "" {
		t.Errorf("a mismatched revision still created a Secret: name %q manifest %q", run.secretName, run.manifest)
	}
	if strings.Contains(run.calls, " create secret generic ") || strings.Contains(run.calls, "apply -f ") {
		t.Errorf("a mismatched revision still touched a Secret:\n%s", run.calls)
	}
}

func TestProjectAgentConfigRefusesBeforeTheClaimJobExists(t *testing.T) {
	taskID := "01a2cee9-fbe8-7392-94e0-b113547e8a5f"
	dir := t.TempDir()
	writeProjectProjection(t, dir, taskID, 1, "config.json", scriptedConfig())
	if err := os.WriteFile(filepath.Join(dir, "state", "jobs.json"), []byte(`{"items":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	run := runProjectAgentConfig(t, dir, taskID, 1, nil)
	if run.err == nil {
		t.Fatal("project-agent-config.sh wrote a projection before the claim Job existed")
	}
	if !strings.Contains(run.stderr, "no Job for task") {
		t.Errorf("stderr does not report the missing claim Job:\n%s", run.stderr)
	}
	if strings.Contains(run.calls, "port-forward") || strings.Contains(run.calls, " create secret generic ") ||
		strings.Contains(run.calls, "apply -f ") {
		t.Errorf("the entry opened the projection or wrote a Secret before the claim Job existed:\n%s", run.calls)
	}
}

// assertWireRegistrationSupportsProjection takes the exact PUT body wire.sh
// sent, validates and projects it through the product's agentconfig service,
// then runs the projection entry and checks the applied Secret carries the
// same canonical bytes.
func assertWireRegistrationSupportsProjection(t *testing.T, wireDir string, rawPut []byte) {
	t.Helper()
	var request agentconfig.WriteRequest
	if err := json.Unmarshal(rawPut, &request); err != nil {
		t.Fatalf("decode the wire agent-config PUT: %v", err)
	}
	var putRequest struct {
		Method string `json:"method"`
		Target string `json:"target"`
		Body   string `json:"body"`
	}
	putRequestBody, err := os.ReadFile(filepath.Join(wireDir, "state", "put-agent-config-request.json"))
	if err != nil {
		t.Fatalf("read the actual wire PUT request: %v", err)
	}
	if err := json.Unmarshal(putRequestBody, &putRequest); err != nil {
		t.Fatalf("decode the actual wire PUT request: %v", err)
	}
	if putRequest.Method != "PUT" || putRequest.Target != "/admin/agent-configs/test-multica/workspace-1/omp" {
		t.Errorf("actual wire PUT = %s %q, want PUT /admin/agent-configs/test-multica/workspace-1/omp", putRequest.Method, putRequest.Target)
	}
	if putRequest.Body != string(rawPut) {
		t.Error("actual wire PUT body does not match the captured agent-config body")
	}
	if request.Profile != projectProfile {
		t.Errorf("wire PUT profile = %q, want %q", request.Profile, projectProfile)
	}
	if request.FileName != "config.json" {
		t.Errorf("wire PUT file_name = %q, want config.json", request.FileName)
	}
	if request.SecretRef != projectSecretRef {
		t.Errorf("wire PUT secret_ref = %q, want %q", request.SecretRef, projectSecretRef)
	}
	_, canonical, err := agentconfig.ValidateWrite(request)
	if err != nil {
		t.Fatalf("wire PUT is not a valid agent-config revision: %v", err)
	}
	_, wantCanonical, err := agentconfig.ValidateWrite(agentconfig.WriteRequest{
		Profile: projectProfile, FileName: "config.json", SecretRef: projectSecretRef, Config: json.RawMessage(scriptedConfig()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(canonical, wantCanonical) {
		t.Errorf("wire PUT canonical document digest %s does not match the expected scripted registration digest %s",
			digestOf(canonical), digestOf(wantCanonical))
	}
	doc := decodeModelsDocument(t, canonical)
	provider, ok := doc.Providers["scripted"]
	if !ok {
		t.Error("wire PUT does not register the scripted provider")
	} else {
		if provider.BaseURL != "http://test-multica-scripted.multica-test.svc:8080/v1" {
			t.Errorf("wire PUT scripted baseUrl = %q", provider.BaseURL)
		}
		if provider.APIKey != "fixture-key" {
			t.Error("wire PUT scripted apiKey does not match the round credential")
		}
		if provider.API != "openai-completions" {
			t.Errorf("wire PUT scripted api = %q", provider.API)
		}
		if len(provider.Models) != 1 || provider.Models[0].ID != "fixture:deterministic" ||
			provider.Models[0].Name != "scripted/fixture:deterministic" {
			t.Errorf("wire PUT scripted model = %+v", provider.Models)
		}
	}

	taskID := "wire-projection-task"
	attemptID := registry.AttemptID(taskID, 1)
	wantName := agentconfig.SecretNameForAttempt(attemptID)
	dir := t.TempDir()
	writeProjectProjection(t, dir, taskID, 1, "config.json", canonical)
	run := runProjectAgentConfig(t, dir, taskID, 1, nil)
	if run.err != nil {
		t.Fatalf("project-agent-config.sh rejected the wire PUT projection: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if run.secretDocument != string(canonical) || run.secretName != wantName || run.secretKey != "config.json" {
		t.Errorf("projected Secret does not match the canonical wire PUT: name %s key %s", run.secretName, run.secretKey)
	}
	assertProjectSecretManifest(t, run, wantName, "config.json", canonical)
	var projectionRequest struct {
		Method string `json:"method"`
		Target string `json:"target"`
	}
	projectionRequestBody, err := os.ReadFile(filepath.Join(dir, "state", "projection-request.json"))
	if err != nil {
		t.Fatalf("read the actual projection GET request: %v", err)
	}
	if err := json.Unmarshal(projectionRequestBody, &projectionRequest); err != nil {
		t.Fatalf("decode the actual projection GET request: %v", err)
	}
	wantProjectionTarget := "/admin/agent-configs/test-multica/workspace-1/omp/projection?profile=" + projectProfile + "&attempt_id=" + attemptID
	if projectionRequest.Method != "GET" || projectionRequest.Target != wantProjectionTarget {
		t.Errorf("actual projection GET = %s %q, want GET %q", projectionRequest.Method, projectionRequest.Target, wantProjectionTarget)
	}
	assertProjectDidNotRestart(t, run.calls)
}

func scriptedConfig() []byte {
	raw, err := json.Marshal(map[string]any{
		"providers": map[string]any{
			"scripted": map[string]any{
				"baseUrl": "http://test-multica-scripted.multica-test.svc:8080/v1",
				"apiKey":  "fixture-key",
				"api":     "openai-completions",
				"models": []map[string]any{{
					"id": "fixture:deterministic", "name": "scripted/fixture:deterministic",
				}},
			},
		},
	})
	if err != nil {
		panic(err)
	}
	return raw
}

func endpointConfig(baseURL, apiKey, modelID string) []byte {
	raw, err := json.Marshal(map[string]any{
		"providers": map[string]any{
			"foreman-test": map[string]any{
				"baseUrl": baseURL,
				"apiKey":  apiKey,
				"api":     "openai-completions",
				"models": []map[string]any{{
					"id": modelID, "name": "foreman-test/" + modelID,
				}},
			},
		},
	})
	if err != nil {
		panic(err)
	}
	return raw
}

func projectEndpointEnv(baseURL, modelID, apiKey string) map[string]string {
	return map[string]string{
		"TEST_MULTICA_MODEL_BASE_URL":     baseURL,
		"TEST_MULTICA_MODEL_ID":           modelID,
		"TEST_MULTICA_MODEL_API_KEY":      apiKey,
		"TEST_MULTICA_MODEL_API_KEY_FILE": "",
	}
}

func newProjectFileService(t *testing.T, dir string) *agentconfig.Service {
	t.Helper()
	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	store, err := agentconfig.NewFileStore(filepath.Join(stateDir, "agent-config-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	service, err := agentconfig.New(agentconfig.Config{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func frozenConfigFromView(view agentconfig.View, attemptID string) projectFrozenConfig {
	return projectFrozenConfig{
		Revision:   view.Revision,
		SecretRef:  view.SecretRef,
		SecretName: agentconfig.SecretNameForAttempt(attemptID),
		FileName:   view.FileName,
		MountPath:  agentconfig.MountDir + "/" + view.FileName,
		Digest:     view.Digest,
	}
}

func writeProjectProjection(t *testing.T, dir, taskID string, attempt int, fileName string, config []byte) []byte {
	return writeProjectProjectionWithJobState(t, dir, taskID, attempt, fileName, config, true)
}

func writeProjectProjectionWithoutJobProjection(t *testing.T, dir, taskID string, attempt int, fileName string, config []byte) []byte {
	return writeProjectProjectionWithJobState(t, dir, taskID, attempt, fileName, config, false)
}

func writeProjectProjectionWithJobState(t *testing.T, dir, taskID string, attempt int, fileName string, config []byte, includeJobProjection bool) []byte {
	t.Helper()
	service := newProjectFileService(t, dir)
	request := agentconfig.WriteRequest{
		Profile: projectProfile, FileName: fileName, SecretRef: projectSecretRef, Config: json.RawMessage(config),
	}
	_, canonical, err := agentconfig.ValidateWrite(request)
	if err != nil {
		t.Fatalf("canonical agent-config document: %v", err)
	}
	scope := agentconfig.Scope{ServerID: "test-multica", WorkspaceID: "workspace-1", Backend: "omp", Profile: projectProfile}
	view, err := service.Write(context.Background(), scope, request, "test")
	if err != nil {
		t.Fatalf("write the agent-config revision: %v", err)
	}
	attemptID := registry.AttemptID(taskID, attempt)
	if _, err := service.Bind(context.Background(), scope, attemptID, view.Revision); err != nil {
		t.Fatalf("bind attempt %s: %v", attemptID, err)
	}
	projection, err := service.Project(context.Background(), scope, attemptID)
	if err != nil {
		t.Fatalf("project attempt %s: %v", attemptID, err)
	}
	var frozen *projectFrozenConfig
	if includeJobProjection {
		frozenConfig := frozenConfigFromView(view, attemptID)
		frozen = &frozenConfig
	}
	writeProjectionState(t, dir, taskID, attempt, projection, nil, frozen)
	return canonical
}

func writeProjectProjectionAfterRotation(t *testing.T, dir, taskID string, attempt int,
	firstFile string, firstConfig []byte, secondFile string, secondConfig []byte, jobUsesSecond bool) ([]byte, []byte) {
	t.Helper()
	service := newProjectFileService(t, dir)
	scope := agentconfig.Scope{ServerID: "test-multica", WorkspaceID: "workspace-1", Backend: "omp", Profile: projectProfile}
	firstRequest := agentconfig.WriteRequest{
		Profile: projectProfile, FileName: firstFile, SecretRef: projectSecretRef, Config: json.RawMessage(firstConfig),
	}
	_, firstCanonical, err := agentconfig.ValidateWrite(firstRequest)
	if err != nil {
		t.Fatal(err)
	}
	firstView, err := service.Write(context.Background(), scope, firstRequest, "test")
	if err != nil {
		t.Fatal(err)
	}
	attemptID := registry.AttemptID(taskID, attempt)
	if _, err := service.Bind(context.Background(), scope, attemptID, firstView.Revision); err != nil {
		t.Fatalf("bind attempt %s to R1: %v", attemptID, err)
	}
	secondRequest := agentconfig.WriteRequest{
		Profile: projectProfile, FileName: secondFile, SecretRef: projectSecretRef, Config: json.RawMessage(secondConfig),
	}
	_, secondCanonical, err := agentconfig.ValidateWrite(secondRequest)
	if err != nil {
		t.Fatal(err)
	}
	secondView, err := service.Write(context.Background(), scope, secondRequest, "test")
	if err != nil {
		t.Fatal(err)
	}
	projection, err := service.Project(context.Background(), scope, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if projection.Revision != firstView.Revision || projection.FileName != firstFile {
		t.Fatalf("product projection is not the bound R1: %+v", projection)
	}
	viewBody, err := json.Marshal(secondView)
	if err != nil {
		t.Fatal(err)
	}
	frozenView := firstView
	if jobUsesSecond {
		frozenView = secondView
	}
	frozenConfig := frozenConfigFromView(frozenView, attemptID)
	writeProjectionState(t, dir, taskID, attempt, projection, viewBody, &frozenConfig)
	return firstCanonical, secondCanonical
}

func writeProjectUnboundState(t *testing.T, dir, taskID string, attempt int, fileName string, config []byte) []byte {
	t.Helper()
	service := newProjectFileService(t, dir)
	request := agentconfig.WriteRequest{
		Profile: projectProfile, FileName: fileName, SecretRef: projectSecretRef, Config: json.RawMessage(config),
	}
	_, canonical, err := agentconfig.ValidateWrite(request)
	if err != nil {
		t.Fatal(err)
	}
	scope := agentconfig.Scope{ServerID: "test-multica", WorkspaceID: "workspace-1", Backend: "omp", Profile: projectProfile}
	view, err := service.Write(context.Background(), scope, request, "test")
	if err != nil {
		t.Fatal(err)
	}
	attemptID := registry.AttemptID(taskID, attempt)
	projection := agentconfig.Projection{
		AttemptID: attemptID, SecretRef: view.SecretRef,
		SecretName: agentconfig.SecretNameForAttempt(attemptID),
		FileName:   view.FileName, Revision: view.Revision, Digest: view.Digest,
		MountPath:  agentconfig.MountDir + "/" + view.FileName,
		VolumeName: "agent-config-" + attemptID, ReadOnly: true,
	}
	frozenConfig := frozenConfigFromView(view, attemptID)
	writeProjectionState(t, dir, taskID, attempt, projection, nil, &frozenConfig)
	return canonical
}

func writeProjectionState(t *testing.T, dir, taskID string, attempt int, projection agentconfig.Projection, currentView []byte, frozen *projectFrozenConfig) {
	t.Helper()
	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	projectionBody, err := json.Marshal(projection)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "agent-config-projection.json"), projectionBody, 0o600); err != nil {
		t.Fatal(err)
	}
	if currentView != nil {
		if err := os.WriteFile(filepath.Join(stateDir, "agent-config-view.json"), currentView, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeProjectJob(t, dir, taskID, attempt, frozen)
}

func writeProjectJob(t *testing.T, dir, taskID string, attempt int, frozen *projectFrozenConfig) {
	t.Helper()
	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	attemptID := registry.AttemptID(taskID, attempt)
	credSecret := "fm-" + taskID + "-cred"
	volumes := []any{map[string]any{
		"name": "cred", "secret": map[string]any{"secretName": credSecret},
	}}
	container := map[string]any{"name": "agent"}
	attemptSpec := map[string]any{
		"attempt_id": attemptID, "task_id": taskID, "workspace_id": "workspace-1",
	}
	if frozen != nil {
		volumes = append(volumes, map[string]any{
			"name": "agent-config",
			"secret": map[string]any{
				"secretName": frozen.SecretName,
				"items":      []any{map[string]any{"key": frozen.FileName, "path": frozen.FileName}},
			},
		})
		container["env"] = []any{map[string]any{
			"name": "FOREMAN_JOB_AGENT_CONFIG", "value": frozen.MountPath,
		}}
		attemptSpec["config"] = map[string]any{
			"revision": frozen.Revision, "secret_ref": frozen.SecretRef,
			"secret_name": frozen.SecretName, "file_name": frozen.FileName,
			"mount_path": frozen.MountPath, "sha256": frozen.Digest,
		}
	}
	job := map[string]any{
		"metadata": map[string]any{
			"name": "fm-" + taskID,
			"labels": map[string]any{
				"foreman.tsic.top/task-id": taskID,
			},
			"annotations": map[string]any{
				"foreman.tsic.top/attempt": strconv.Itoa(attempt),
			},
		},
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
			"volumes": volumes, "containers": []any{container},
		}}},
	}
	items := []any{job}
	body, err := json.Marshal(map[string]any{"items": items})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "jobs.json"), body, 0o600); err != nil {
		t.Fatal(err)
	}
	attemptBody, err := json.Marshal(attemptSpec)
	if err != nil {
		t.Fatal(err)
	}
	credential := map[string]any{
		"apiVersion": "v1", "kind": "Secret",
		"data": map[string]any{"attempt.json": base64.StdEncoding.EncodeToString(attemptBody)},
	}
	credentialBody, err := json.Marshal(credential)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "job-credential-secret.json"), credentialBody, 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertProjectSecretManifest(t *testing.T, run projectRun, wantName, wantKey string, wantDocument []byte) {
	t.Helper()
	if run.secretName != wantName {
		t.Errorf("Secret name = %q, want %q (the product's per-attempt name)", run.secretName, wantName)
	}
	if run.secretNS != "multica-agents" {
		t.Errorf("Secret namespace = %q, want the Job namespace multica-agents", run.secretNS)
	}
	if run.secretKey != wantKey {
		t.Errorf("Secret key = %q, want the bound revision's file_name %q", run.secretKey, wantKey)
	}
	if run.secretDocument != string(wantDocument) {
		t.Errorf("projected document digest %s does not match the bound canonical digest %s",
			digestOf([]byte(run.secretDocument)), digestOf(wantDocument))
	}
	var secret corev1.Secret
	if err := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(run.manifest), 4096).Decode(&secret); err != nil {
		t.Fatalf("decode the Secret manifest handed to apply: %v\n%s", err, run.manifest)
	}
	if secret.Namespace != "multica-agents" || secret.Name != wantName {
		t.Errorf("applied manifest names %s/%s, want multica-agents/%s", secret.Namespace, secret.Name, wantName)
	}
	if secret.Type != corev1.SecretTypeOpaque {
		t.Errorf("applied Secret type = %q, want Opaque", secret.Type)
	}
	if got := secret.Data[wantKey]; !bytes.Equal(got, wantDocument) {
		t.Errorf("applied Secret data[%q] digest %s does not match the bound canonical digest %s",
			wantKey, digestOf(got), digestOf(wantDocument))
	}
	if len(secret.Data) != 1 {
		t.Errorf("applied Secret carries %d keys, want only %q", len(secret.Data), wantKey)
	}
}

func assertProjectDidNotRestart(t *testing.T, calls string) {
	t.Helper()
	for _, line := range strings.Split(calls, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		lower := strings.ToLower(line)
		for _, forbidden := range []string{"rollout", "restart", "patch deploy", "scale deploy", "delete deploy", "exec deploy", "kill "} {
			if strings.Contains(lower, forbidden) {
				t.Errorf("projection restarted or rolled the Foreman Deployment (%q): %s", forbidden, line)
			}
		}
	}
}

func digestOf(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func redact(text, secret string) string {
	return strings.ReplaceAll(text, secret, "[credential]")
}

func runProjectAgentConfig(t *testing.T, dir, taskID string, attempt int, extra map[string]string) projectRun {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("host has no sh: %v", err)
	}
	realJQ, err := exec.LookPath("jq")
	if err != nil {
		t.Skipf("host has no jq: %v", err)
	}
	binDir := filepath.Join(dir, "bin")
	entryDir := filepath.Join(dir, "test-multica")
	homeDir := filepath.Join(dir, "home")
	stateDir := filepath.Join(dir, "state")
	profileDir := filepath.Join(homeDir, ".multica", "profiles", "test-multica")
	for _, d := range []string{binDir, entryDir, stateDir, profileDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("create %s: %v", d, err)
		}
	}
	writeExecutable(t, filepath.Join(binDir, "kubectl"), wireKubectlStub)
	writeExecutable(t, filepath.Join(binDir, "curl"), wireCurlStub)
	writeExecutable(t, filepath.Join(binDir, "ss"), wireSSStub)
	argvLog := filepath.Join(dir, "external-argv.log")
	writeExecutable(t, filepath.Join(binDir, "jq"), fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$*" >>"$STUB_ARGV_LOG"
exec %s "$@"
`, shellQuote(realJQ)))
	for _, name := range []string{"project-agent-config.sh", "lib.sh"} {
		body, err := os.ReadFile(filepath.Join(libDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		writeExecutable(t, filepath.Join(entryDir, name), string(body))
	}
	profile := `{"server_url":"http://server.test.local:8080","token":"test-token","workspace_id":"workspace-1"}`
	if err := os.WriteFile(filepath.Join(profileDir, "config.json"), []byte(profile+"\n"), 0o600); err != nil {
		t.Fatalf("write the CLI profile: %v", err)
	}
	fixturePath := filepath.Join(dir, "agent-config-fixture.json")
	fixture := `{"server_url":"http://test-multica-server.multica-test.svc:8080/","workspace_id":"workspace-1","profile":"` + projectProfile + `"}`
	if err := os.WriteFile(fixturePath, []byte(fixture), 0o600); err != nil {
		t.Fatalf("write the agent-config fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "started"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "stub-server.py"), []byte(stubServerScript), 0o600); err != nil {
		t.Fatal(err)
	}
	port, err := freeLoopbackPort()
	if err != nil {
		t.Fatalf("reserve a loopback port: %v", err)
	}
	stubEnv := map[string]string{
		"STUB_STATE":                           stateDir,
		"STUB_KUBECTL_CALLS":                   filepath.Join(dir, "kubectl.calls"),
		"STUB_CURL_CALLS":                      filepath.Join(dir, "curl.calls"),
		"STUB_ARGV_LOG":                        argvLog,
		"TEST_MULTICA_TUNNEL_LOG":              filepath.Join(stateDir, "tunnel.log"),
		"STUB_TUNNEL_LOG":                      filepath.Join(stateDir, "tunnel.log"),
		"TEST_MULTICA_PROFILE":                 "test-multica",
		"TEST_MULTICA_SERVER_URL":              "http://server.test.local:8080",
		"TEST_MULTICA_ACCESS_URL":              "http://test-multica-server.multica-test.svc:8080/",
		"TEST_MULTICA_INSTANCE_NS":             "foreman",
		"TEST_MULTICA_INSTANCE":                "foreman",
		"TEST_MULTICA_INSTANCE_SECRET":         "foreman-secret",
		"TEST_MULTICA_FOREMAN_DAEMON_ID":       "foreman-test-multica",
		"TEST_MULTICA_AGENT_CONFIG_FIXTURE":    fixturePath,
		"TEST_MULTICA_KUBECTL_RETRIES":         "1",
		"TEST_MULTICA_FOREMAN_OPS_PORT":        strconv.Itoa(port),
		"TEST_MULTICA_MODEL_LOCAL_SOURCE":      "scripted",
		"TEST_MULTICA_MODEL_BASE_URL":          "",
		"TEST_MULTICA_MODEL_ID":                "",
		"TEST_MULTICA_MODEL_API_KEY":           "",
		"TEST_MULTICA_MODEL_API_KEY_FILE":      "",
		"TEST_MULTICA_SCRIPTED_MODEL_ID":       "fixture:deterministic",
		"TEST_MULTICA_SCRIPTED_MODEL_PROVIDER": "scripted",
	}
	for k, v := range extra {
		stubEnv[k] = v
	}
	cmd := exec.Command("sh", filepath.Join(entryDir, "project-agent-config.sh"), taskID, strconv.Itoa(attempt))
	cmd.Dir = dir
	cmd.Env = envWith(
		map[string]string{
			"PATH":   binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
			"HOME":   homeDir,
			"TMPDIR": dir,
		},
		stubEnv,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	defer func() {
		if body, err := os.ReadFile(filepath.Join(stateDir, "tunnel-pids")); err == nil {
			for _, pid := range strings.Fields(string(body)) {
				_ = os.WriteFile(filepath.Join(stateDir, "stop-tunnel."+pid), nil, 0o600)
			}
		}
	}()
	run := projectRun{err: runErr, stderr: stderr.String()}
	read := func(name string) string {
		body, err := os.ReadFile(filepath.Join(stateDir, name))
		if err != nil {
			return ""
		}
		return string(body)
	}
	run.secretName = read("projected-secret-name")
	run.secretNS = read("projected-secret-namespace")
	run.secretKey = read("projected-secret-key")
	run.secretDocument = read("projected-secret-document")
	run.manifest = read("projected-secret-manifest")
	if body, err := os.ReadFile(filepath.Join(dir, "kubectl.calls")); err == nil {
		run.calls = string(body)
	}
	if body, err := os.ReadFile(argvLog); err == nil {
		run.argv = string(body)
	}
	if body, err := os.ReadFile(filepath.Join(dir, "curl.calls")); err == nil {
		run.curlArgs = string(body)
	}
	return run
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}
