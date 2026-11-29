// The reset entry writes two values onto the test agent that only a Job pod
// could otherwise notice were wrong: the model selector and the model
// backend's in-cluster address. Neither is observable without a cluster, so
// reset.sh runs here against stubs that answer every call up to the writes and
// keep the request bodies for judgement: the selector must name the served
// tag in full — the form omp's catalog carries — and custom_env must carry the
// backend address and nothing else.
package testinfra

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const (
	resetWorkspaceID = "11111111-1111-4111-8111-111111111111"
	resetAgentID     = "22222222-2222-4222-8222-222222222222"
	resetAgentName   = "foreman-test-agent"
	resetChatTitle   = "foreman-test-chat"
	resetRepoURL     = "https://github.com/tsic404/foreman"
	resetServerURL   = "http://server.test.local:8080"
	resetProfileID   = "33333333-3333-4333-8333-333333333333"
	resetNamespace   = "multica-test"
	resetInstanceNS  = "foreman"
	resetModelDeploy = "test-multica-ollama"
	resetBackendURL  = "http://test-multica-ollama.multica-test.svc:11434"
)

// resetKubectlStub answers the cluster reads reset.sh makes before the model
// writes. The instance under test is reported absent, which is the branch a
// sandbox without a deployment takes; the model backend answers with what
// deploy.sh rendered into its pull step.
const resetKubectlStub = `#!/bin/sh
set -eu
printf '%s\n' "$*" >>"$STUB_KUBECTL_CALLS"
case " $* " in
*" -n $TEST_MULTICA_INSTANCE_NS get deploy $TEST_MULTICA_INSTANCE -o name "*)
	printf 'Error from server (NotFound): deployments.apps "%s" not found\n' "$TEST_MULTICA_INSTANCE" >&2
	exit 1
	;;
*" -n $TEST_MULTICA_NS get deploy $TEST_MULTICA_SCRIPTED_DEPLOY "*)
	if [ -n "${STUB_SCRIPTED_READ_ERROR:-}" ]; then
		printf '%s\n' "$STUB_SCRIPTED_READ_ERROR" >&2
		exit 1
	fi
	printf '%s' "${STUB_SCRIPTED_ID:-}"
	;;
*" -n $TEST_MULTICA_NS get deploy $TEST_MULTICA_MODEL_DEPLOY "*)
	if [ -n "${STUB_MODEL_READ_ERROR:-}" ]; then
		printf '%s\n' "$STUB_MODEL_READ_ERROR" >&2
		exit 1
	fi
	printf '%s' "$STUB_MODEL"
	;;
*" get namespace $TEST_MULTICA_INSTANCE_NS "*)
	if [ -n "${STUB_INSTANCE_NS_READ_ERROR:-}" ]; then
		printf '%s\n' "$STUB_INSTANCE_NS_READ_ERROR" >&2
		exit 1
	fi
	if [ -n "${STUB_INSTANCE_NS_ABSENT:-}" ]; then
		printf 'Error from server (NotFound): namespaces "%s" not found\n' "$TEST_MULTICA_INSTANCE_NS" >&2
		exit 1
	fi
	printf 'namespace/%s\n' "$TEST_MULTICA_INSTANCE_NS"
	;;
*" -n $TEST_MULTICA_INSTANCE_NS delete configmap foreman-job-policy "*)
	# The reset clears the pin the previous round left behind.
	if [ -n "${STUB_DELETE_CONFIGMAP_ERROR:-}" ]; then
		printf '%s\n' "$STUB_DELETE_CONFIGMAP_ERROR" >&2
		exit 1
	fi
	;;
*" exec deploy/postgres "*)
	# psql_exec: the wipe prints nothing the entry reads.
	;;
*" get nodes "*" -o json "*)
	# One ready schedulable node: the endpoint-less branch rolls back through a
	# one-shot carrier per node.
	printf '{"items":[{"metadata":{"name":"node-a"},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}'
	;;
*" create secret generic "*)
	printf 'apiVersion: v1\nkind: Secret\nmetadata:\n  name: test-multica-model-provider\n'
	;;
*" apply -f "*)
	# The removal carrier's manifest is applied; no pod ever runs here.
	;;
*" get pod "*" -o jsonpath="*)
	printf 'Succeeded'
	;;
*" delete pod "*|*" delete secret "*|*" describe pod "*)
	;;
*)
	printf 'stub kubectl: unexpected call: %s\n' "$*" >&2
	exit 1
	;;
esac
`

// resetCurlStub is the test server: it records every request (method, URL,
// body) and answers the endpoints reset.sh reads on its way to the model
// writes. The two writes are stored as sent, so the readback checks that
// follow them in reset.sh read back what the script wrote.
const resetCurlStub = `#!/bin/sh
set -eu
method=GET
url=
body=
out=
while [ $# -gt 0 ]; do
	case $1 in
	-X) method=$2; shift 2 ;;
	-d) body=$2; shift 2 ;;
	-o) out=$2; shift 2 ;;
	-w|-H|-m) shift 2 ;;
	*://*) url=$1; shift ;;
	*) shift ;;
	esac
done
printf '%s\t%s\t%s\n' "$method" "$url" "$body" >>"$STUB_CALLS"
# The status-only read (curl -o /dev/null -w '%{http_code}') answers with the
# code alone, which is how reset.sh reads a live profile.
if [ "$out" = /dev/null ]; then
	printf '%s' 200
	exit 0
fi
path=${url#*://}
path=${path#*/}
case "$method $path" in
"GET api/config") printf '{}' ;;
"GET api/workspaces/$STUB_WORKSPACE_ID")
	printf '{"id":"%s","repos":[{"url":"%s"}]}' "$STUB_WORKSPACE_ID" "$STUB_REPO_URL"
	;;
"GET api/agents") cat "$STUB_AGENTS" ;;
"GET api/chat/sessions")
	printf '[{"id":"chat-1","title":"%s"}]' "$STUB_CHAT_TITLE"
	;;
"GET api/workspaces/$STUB_WORKSPACE_ID/runtime-profiles")
	if [ -n "${STUB_PROFILES_READ_ERROR:-}" ]; then
		printf '%s\n' "$STUB_PROFILES_READ_ERROR" >&2
		exit 1
	fi
	cat "$STUB_PROFILES"
	;;
"POST api/workspaces/$STUB_WORKSPACE_ID/runtime-profiles")
	printf '{"id":"%s"}' "$STUB_PROFILE_ID"
	;;
"POST api/agents")
	# One more agent row, keyed by the name the entry asked for.
	printf '{"id":"agent-%s"}' "$(printf '%s' "$body" | jq -r .name)"
	;;
"POST api/daemon/register")
	printf '{"runtimes":[{"id":"seed-runtime"}]}'
	;;
"PUT api/agents/"*)
	# The agent id follows the path; the body is what the entry wrote.
	printf '%s' "$body" >"$STUB_STATE/put.$(printf '%s' "$path" | sed 's|api/agents/||; s|/env$||; s|/|_|g')"
	printf '{}'
	;;
*)
	printf 'stub curl: unexpected call: %s %s\n' "$method" "$url" >&2
	exit 1
	;;
esac
`

type agentConfigFixture struct {
	ServerURL   string `json:"server_url"`
	WorkspaceID string `json:"workspace_id"`
	Profile     string `json:"profile"`
}

func readAgentConfigFixture(t *testing.T, path string) agentConfigFixture {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read agent-config fixture %s: %v", path, err)
	}
	var fixture agentConfigFixture
	if err := json.Unmarshal(body, &fixture); err != nil {
		t.Fatalf("agent-config fixture is not JSON: %v\n%s", err, body)
	}
	return fixture
}

// TestResetCreatesAndRegistersTheRuntimeProfile judges the fixture's answer to
// the upstream profile gate: reset.sh must create the omp profile bound to the
// control plane's daemon and register the server-generated id as the
// agent-config profile. A fabricated `qa` value would make the declaration
// registration fail with `400 invalid profile_id`.
func TestResetCreatesAndRegistersTheRuntimeProfile(t *testing.T) {
	run := runReset(t, resetOptions{})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish: %v\n--- stderr ---\n%s\n--- calls ---\n%v", run.err, run.stderr, run.calls)
	}
	creates := run.requests("POST", "/api/workspaces/"+resetWorkspaceID+"/runtime-profiles")
	if len(creates) != 1 {
		t.Fatalf("reset.sh sent %d profile creates, want 1", len(creates))
	}
	var profile struct {
		DaemonID    string `json:"daemon_id"`
		DisplayName string `json:"display_name"`
		RuntimeType string `json:"runtime_type"`
		CommandName string `json:"command_name"`
	}
	decodeResetBody(t, creates[0], &profile)
	if profile.DaemonID != "foreman-test-multica" || profile.RuntimeType != "omp" || profile.CommandName != "omp" {
		t.Errorf("profile create = %+v, want the control plane's omp profile", profile)
	}
	if profile.DisplayName == "" {
		t.Error("profile create carries no display_name")
	}
	fixture := readAgentConfigFixture(t, run.fixture)
	if fixture.Profile != resetProfileID {
		t.Errorf("agent-config profile = %q, want the created profile id %q", fixture.Profile, resetProfileID)
	}
	if fixture.ServerURL != "http://test-multica-server."+resetNamespace+".svc:8080" {
		t.Errorf("agent-config server_url = %q, want the access point", fixture.ServerURL)
	}
	if fixture.WorkspaceID != resetWorkspaceID {
		t.Errorf("agent-config workspace_id = %q, want %q", fixture.WorkspaceID, resetWorkspaceID)
	}
	if want := "agent-config fixture"; !strings.Contains(run.stderr, want) {
		t.Errorf("reset.sh does not report the agent-config fixture\n--- stderr ---\n%s", run.stderr)
	}
	if want := "runtime delete seed-runtime --cascade"; !strings.Contains(run.mcli, want) {
		t.Errorf("reset.sh did not remove the profile machine seed (%q)\n--- mcli calls ---\n%s", want, run.mcli)
	}
}

// TestResetReusesAnExistingRuntimeProfile is the idempotence case: a second
// round must not create another server-side profile, and the registration must
// still carry the id the server already owns.
func TestResetReusesAnExistingRuntimeProfile(t *testing.T) {
	run := runReset(t, resetOptions{existingProfiles: `{"runtime_profiles":[{"id":"` + resetProfileID + `","display_name":"Foreman test omp","daemon_id":"foreman-test-multica","runtime_type":"omp","command_name":"omp","enabled":true}]}`})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if creates := run.requests("POST", "/api/workspaces/"+resetWorkspaceID+"/runtime-profiles"); len(creates) != 0 {
		t.Fatalf("reset.sh created %d duplicate profiles on an existing fixture", len(creates))
	}
	fixture := readAgentConfigFixture(t, run.fixture)
	if fixture.Profile != resetProfileID {
		t.Errorf("agent-config profile = %q, want the existing profile id %q", fixture.Profile, resetProfileID)
	}
}

// TestResetRejectsAProfileBoundToAnotherDaemon guards the reuse path: a profile
// carrying the fixture's display name but bound to a different machine is not
// usable by the control plane, so the round must stop with that binding named
// rather than register an id the daemon cannot reach.
func TestResetRejectsAProfileBoundToAnotherDaemon(t *testing.T) {
	run := runReset(t, resetOptions{existingProfiles: `{"runtime_profiles":[{"id":"` + resetProfileID + `","display_name":"Foreman test omp","daemon_id":"some-other-machine","runtime_type":"omp","command_name":"omp","enabled":true}]}`})
	if run.err == nil {
		t.Fatalf("reset.sh accepted a profile bound to another machine\n--- stderr ---\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "some-other-machine") {
		t.Errorf("reset.sh does not name the conflicting binding\n--- stderr ---\n%s", run.stderr)
	}
}

// TestResetRefusesAProfileItCannotSafelyReuse covers the three conditions the
// old lookup collapsed into "absent": a disabled object, a same-name profile
// of another runtime type, and a failed list request. Each must stop before a
// seed row or a profile create is written; a new create on a same-name object
// would be a 409, and the wrong id would poison the agent-config fixture.
func TestResetRefusesAProfileItCannotSafelyReuse(t *testing.T) {
	for _, tc := range []struct {
		name, profiles, readError, want string
	}{
		{
			name:     "disabled",
			profiles: `{"runtime_profiles":[{"id":"` + resetProfileID + `","display_name":"Foreman test omp","daemon_id":"foreman-test-multica","runtime_type":"omp","command_name":"omp","enabled":false}]}`,
			want:     "is disabled",
		},
		{
			name:     "wrong runtime type",
			profiles: `{"runtime_profiles":[{"id":"` + resetProfileID + `","display_name":"Foreman test omp","daemon_id":"foreman-test-multica","runtime_type":"codex","command_name":"omp","enabled":true}]}`,
			want:     "runtime_type 'codex', not omp",
		},
		{
			name:     "wrong command",
			profiles: `{"runtime_profiles":[{"id":"` + resetProfileID + `","display_name":"Foreman test omp","daemon_id":"foreman-test-multica","runtime_type":"omp","command_name":"codex","enabled":true}]}`,
			want:     "command_name 'codex', not omp",
		},
		{
			name:      "lookup failed",
			readError: "Unable to connect to the server: net/http: TLS handshake timeout",
			want:      "cannot list runtime profiles",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := runReset(t, resetOptions{
				existingProfiles: tc.profiles,
				profileReadError: tc.readError,
			})
			if run.err == nil {
				t.Fatalf("reset.sh accepted the profile state\n--- stderr ---\n%s", run.stderr)
			}
			if !strings.Contains(run.stderr, tc.want) {
				t.Errorf("reset.sh does not report %q\n--- stderr ---\n%s", tc.want, run.stderr)
			}
			if creates := run.requests("POST", "/api/workspaces/"+resetWorkspaceID+"/runtime-profiles"); len(creates) != 0 {
				t.Errorf("reset.sh created %d profiles after the conflict (%v)", len(creates), creates)
			}
			for _, seed := range run.requests("POST", "/api/daemon/register") {
				if strings.Contains(seed.body, "profile-seed") {
					t.Errorf("reset.sh registered a profile seed after the conflict (%v)", seed.body)
				}
			}
			if _, err := os.Stat(run.fixture); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("reset.sh wrote an agent-config fixture after the conflict (stat err = %v)", err)
			}
		})
	}
}

// TestResetPinsTheServedModelTagAndTheBackendAddress judges the agent writes
// reset.sh sends when no endpoint is configured. A selector that drops the
// served tag is the regression the live path shows as a dead task: omp
// resolves a provided selector against the catalog it discovers, and the
// family form without `:tag` matches no row there. The last case is the
// chain's floor: neither the endpoint triple nor a deployed local backend, so
// both fields are cleared.
func TestResetPinsTheServedModelTagAndTheBackendAddress(t *testing.T) {
	for _, tc := range []struct {
		name, served, wantModel, wantInfo string
		wantEnv                           map[string]string
	}{
		{
			name:      "tagged model",
			served:    "qwen2.5:0.5b",
			wantModel: "ollama/qwen2.5:0.5b",
			wantInfo:  "test-multica: agent foreman-test-agent → ollama/qwen2.5:0.5b (" + resetBackendURL + ")",
			wantEnv:   map[string]string{"OLLAMA_BASE_URL": resetBackendURL},
		},
		{
			name:      "latest tag",
			served:    "some-model:latest",
			wantModel: "ollama/some-model:latest",
			wantInfo:  "test-multica: agent foreman-test-agent → ollama/some-model:latest (" + resetBackendURL + ")",
			wantEnv:   map[string]string{"OLLAMA_BASE_URL": resetBackendURL},
		},
		{
			name:      "no local backend",
			served:    "",
			wantModel: "",
			wantInfo:  "test-multica: 未配置模型端点",
			wantEnv:   map[string]string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := runReset(t, resetOptions{source: "ollama", served: tc.served})
			if run.err != nil {
				t.Fatalf("reset.sh did not finish: %v\n--- stderr ---\n%s", run.err, run.stderr)
			}
			if !strings.Contains(run.stderr, tc.wantInfo) {
				t.Errorf("reset.sh does not report %q\n--- stderr ---\n%s", tc.wantInfo, run.stderr)
			}

			modelWrites := run.requests("PUT", "/api/agents/"+resetAgentID)
			if len(modelWrites) != 1 {
				t.Fatalf("reset.sh sent %d model writes to /api/agents/%s, want 1", len(modelWrites), resetAgentID)
			}
			var model struct {
				Model string `json:"model"`
			}
			decodeResetBody(t, modelWrites[0], &model)
			if model.Model != tc.wantModel {
				t.Errorf("the model write carries %q, want %q", model.Model, tc.wantModel)
			}

			envWrites := run.requests("PUT", "/api/agents/"+resetAgentID+"/env")
			if len(envWrites) != 1 {
				t.Fatalf("reset.sh sent %d env writes to /api/agents/%s/env, want 1", len(envWrites), resetAgentID)
			}
			var env struct {
				CustomEnv map[string]string `json:"custom_env"`
			}
			decodeResetBody(t, envWrites[0], &env)
			if !maps.Equal(env.CustomEnv, tc.wantEnv) {
				t.Errorf("custom_env = %v, want exactly %v — the env endpoint replaces the map, so every branch states the whole map", env.CustomEnv, tc.wantEnv)
			}
		})
	}
}

// TestResetFailsWhenTheModelBackendReadFails judges the branch the read's own
// answer cannot cover: an error that is not NotFound is not evidence that no
// local backend is deployed. Falling to the chain's floor there would clear a
// working agent's model behind a green self-check, so reset.sh must exit
// non-zero and write nothing at all.
func TestResetFailsWhenTheModelBackendReadFails(t *testing.T) {
	run := runReset(t, resetOptions{
		source:         "ollama",
		served:         "qwen2.5:0.5b",
		modelReadError: `Error from server (Forbidden): deployments.apps "` + resetModelDeploy + `" is forbidden`,
	})
	if run.err == nil {
		t.Fatalf("reset.sh finished with status 0 after the model backend read failed\n--- stderr ---\n%s", run.stderr)
	}
	want := "cannot read Deployment " + resetNamespace + "/" + resetModelDeploy
	if !strings.Contains(run.stderr, want) {
		t.Errorf("reset.sh does not report the failed read (%q)\n--- stderr ---\n%s", want, run.stderr)
	}
	for _, path := range []string{"/api/agents/" + resetAgentID, "/api/agents/" + resetAgentID + "/env"} {
		if writes := run.requests("PUT", path); len(writes) != 0 {
			t.Errorf("reset.sh sent %d PUT %s after the read failed (%v) — a failed read must not be written as an empty model", len(writes), path, writes)
		}
	}
}

// TestResetFallsToTheFloorWhenTheModelBackendIsNotDeployed judges the other
// side of the same classification: NotFound is an answer — the backend was
// never deployed — so the chain's floor applies and reset.sh still succeeds.
func TestResetFallsToTheFloorWhenTheModelBackendIsNotDeployed(t *testing.T) {
	run := runReset(t, resetOptions{
		modelReadError: `Error from server (NotFound): deployments.apps "` + resetModelDeploy + `" not found`,
		source:         "ollama",
	})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	modelWrites := run.requests("PUT", "/api/agents/"+resetAgentID)
	if len(modelWrites) != 1 {
		t.Fatalf("reset.sh sent %d model writes to /api/agents/%s, want 1", len(modelWrites), resetAgentID)
	}
	var model struct {
		Model string `json:"model"`
	}
	decodeResetBody(t, modelWrites[0], &model)
	if model.Model != "" {
		t.Errorf("the model write carries %q, want the cleared value", model.Model)
	}
	envWrites := run.requests("PUT", "/api/agents/"+resetAgentID+"/env")
	if len(envWrites) != 1 {
		t.Fatalf("reset.sh sent %d env writes to /api/agents/%s/env, want 1", len(envWrites), resetAgentID)
	}
	var env struct {
		CustomEnv map[string]string `json:"custom_env"`
	}
	decodeResetBody(t, envWrites[0], &env)
	if !maps.Equal(env.CustomEnv, map[string]string{}) {
		t.Errorf("custom_env = %v, want the cleared map", env.CustomEnv)
	}
}

// TestResetRegistersTheScriptedBackend judges the default local round: the
// scripted backend is the source, so the agent's model names its served id in
// full and the registration the Job pods read is written through the same
// installer a deployment-supplied endpoint uses — Secret plus one carrier per
// node. It is neither the ollama path (no OLLAMA_BASE_URL) nor the floor
// (which clears the model).
func TestResetRegistersTheScriptedBackend(t *testing.T) {
	run := runReset(t, resetOptions{scriptedID: "fixture:deterministic"})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	wantInfo := "test-multica: agent foreman-test-agent → scripted/fixture:deterministic (http://test-multica-scripted.multica-test.svc:8080/v1)"
	if !strings.Contains(run.stderr, wantInfo) {
		t.Errorf("reset.sh does not report %q\n--- stderr ---\n%s", wantInfo, run.stderr)
	}

	modelWrites := run.requests("PUT", "/api/agents/"+resetAgentID)
	if len(modelWrites) != 1 {
		t.Fatalf("reset.sh sent %d model writes, want 1", len(modelWrites))
	}
	var model struct {
		Model string `json:"model"`
	}
	decodeResetBody(t, modelWrites[0], &model)
	if model.Model != "scripted/fixture:deterministic" {
		t.Errorf("the model write carries %q, want the scripted selector", model.Model)
	}

	envWrites := run.requests("PUT", "/api/agents/"+resetAgentID+"/env")
	if len(envWrites) != 1 {
		t.Fatalf("reset.sh sent %d env writes, want 1", len(envWrites))
	}
	var env struct {
		CustomEnv map[string]string `json:"custom_env"`
	}
	decodeResetBody(t, envWrites[0], &env)
	if !maps.Equal(env.CustomEnv, map[string]string{}) {
		t.Errorf("custom_env = %v, want empty — the scripted endpoint carries its own base URL in the registration", env.CustomEnv)
	}

	for _, want := range []string{
		"create secret generic " + "test-multica-model-provider",
		"apply -f",
	} {
		if !strings.Contains(run.kubectl, want) {
			t.Errorf("the scripted round never ran %q — the Job pods would carry no provider registration:\n%s", want, run.kubectl)
		}
	}
}

// TestResetFailsWhenTheScriptedBackendReadFails is the same fail-closed rule on
// the default source: a read failure that is not NotFound must not fall to the
// floor, which would clear a working agent's model behind a green gate.
func TestResetFailsWhenTheScriptedBackendReadFails(t *testing.T) {
	run := runReset(t, resetOptions{
		scriptedReadError: `Error from server (Forbidden): deployments.apps "test-multica-scripted" is forbidden`,
	})
	if run.err == nil {
		t.Fatalf("reset.sh finished with status 0 after the scripted backend read failed\n--- stderr ---\n%s", run.stderr)
	}
	if want := "cannot read Deployment multica-test/test-multica-scripted"; !strings.Contains(run.stderr, want) {
		t.Errorf("reset.sh does not report the failed read (%q)\n--- stderr ---\n%s", want, run.stderr)
	}
	for _, path := range []string{"/api/agents/" + resetAgentID, "/api/agents/" + resetAgentID + "/env"} {
		if writes := run.requests("PUT", path); len(writes) != 0 {
			t.Errorf("reset.sh sent %d PUT %s after the read failed — a failed read must not be written as an empty model", len(writes), path)
		}
	}
}

// resetOptions are the cluster answers the stubs give reset.sh.
type resetOptions struct {
	// source is the round's local model source: empty means the lib default
	// (scripted), `ollama` selects the keyless engine.
	source string
	// served is the model the stubbed ollama backend reports.
	served string
	// modelReadError, when set, makes every read of the ollama backend fail
	// with this message instead of answering.
	modelReadError string
	// scriptedID is the model id the stubbed scripted Deployment reports.
	scriptedID string
	// scriptedReadError, when set, makes every read of the scripted
	// Deployment fail with this message instead of answering.
	scriptedReadError string
	// agents, when set, is the agent list GET /api/agents answers; empty means
	// the test agent alone, which is the state a first round sees.
	agents string
	// existingProfiles, when set, is the runtime-profile list the server
	// answers; empty means the rebuilt server starts with no profile.
	existingProfiles string
	// profileReadError, when set, makes the runtime-profile list request fail.
	profileReadError string
	// extraEnv, when set, overrides one more variable for the run — the way a
	// test states a configuration the round itself does not own.
	extraEnv map[string]string
}

// resetCall is one request the stubbed test server received.
type resetCall struct {
	method, path, body string
}

// resetRun is one reset.sh invocation against the stubs.
type resetRun struct {
	calls   []resetCall
	kubectl string
	mcli    string
	stderr  string
	fixture string
	err     error
}

// requests is every recorded call with the given method and path.
func (r resetRun) requests(method, path string) []resetCall {
	return r.requestsMatching(method, func(callPath string) bool { return callPath == path })
}

func (r resetRun) requestsMatching(method string, match func(string) bool) []resetCall {
	matched := []resetCall{}
	for _, call := range r.calls {
		if call.method == method && match(call.path) {
			matched = append(matched, call)
		}
	}
	return matched
}

// decodeResetBody reads one recorded request body.
func decodeResetBody(t *testing.T, call resetCall, into any) {
	t.Helper()
	if err := json.Unmarshal([]byte(call.body), into); err != nil {
		t.Fatalf("%s %s carried a body that is not JSON: %v\nbody: %s", call.method, call.path, err, call.body)
	}
}

// runReset runs the real reset.sh in a sandbox whose stubs answer every call
// before the model writes; `opts` is what the stubbed cluster reports.
func runReset(t *testing.T, opts resetOptions) resetRun {
	t.Helper()
	return runResetAt(t, t.TempDir(), opts)
}

// runResetAt is runReset on a caller-owned sandbox so a test can plant state in
// the home reset.sh reads and observe what one round leaves there.
func runResetAt(t *testing.T, dir string, opts resetOptions) resetRun {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("host has no sh: %v", err)
	}
	binDir := filepath.Join(dir, "bin")
	entryDir := filepath.Join(dir, "test-multica")
	homeDir := filepath.Join(dir, "home")
	stateDir := filepath.Join(dir, "state")
	profileConfig := filepath.Join(homeDir, ".multica", "profiles", "test-multica", "config.json")
	agentConfigFixture := filepath.Join(homeDir, ".foreman-test-agent-config.json")
	for _, d := range []string{binDir, entryDir, stateDir, filepath.Dir(profileConfig)} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("create %s: %v", d, err)
		}
	}
	writeExecutable(t, filepath.Join(binDir, "kubectl"), resetKubectlStub)
	writeExecutable(t, filepath.Join(binDir, "curl"), resetCurlStub)
	// The entries resolve their own directory, so the sandbox carries the
	// script text: only the gate beside it is a stub.
	for _, name := range []string{"reset.sh", "lib.sh"} {
		body, err := os.ReadFile(filepath.Join(libDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		writeExecutable(t, filepath.Join(entryDir, name), string(body))
	}
	writeExecutable(t, filepath.Join(entryDir, "selfcheck.sh"), "#!/bin/sh\nexit 0\n")
	// The CLI is outside what the entry writes under test, but creating an
	// agent runs its seed-runtime cleanup through it.
	writeExecutable(t, filepath.Join(entryDir, "multica-test"),
		"#!/bin/sh\nprintf '%s\\n' \"$*\" >>\"$STUB_STATE/mcli.calls\"\nexit 0\n")
	profile := `{"server_url":"` + resetServerURL + `","app_url":"` + resetServerURL +
		`","token":"test-token","workspace_id":"` + resetWorkspaceID + `"}`
	if err := os.WriteFile(profileConfig, []byte(profile+"\n"), 0o600); err != nil {
		t.Fatalf("write the CLI profile: %v", err)
	}

	agents := opts.agents
	if agents == "" {
		agents = `[{"id":"` + resetAgentID + `","name":"` + resetAgentName + `","archived_at":null}]`
	}
	source := opts.source
	if source == "" {
		source = "scripted"
	}
	agentsPath := filepath.Join(dir, "agents.json")
	if err := os.WriteFile(agentsPath, []byte(agents), 0o644); err != nil {
		t.Fatalf("seed the agent list: %v", err)
	}
	profiles := opts.existingProfiles
	if profiles == "" {
		profiles = `{"runtime_profiles":[]}`
	}
	profilesPath := filepath.Join(dir, "profiles.json")
	if err := os.WriteFile(profilesPath, []byte(profiles), 0o644); err != nil {
		t.Fatalf("seed the runtime profile list: %v", err)
	}
	callsPath := filepath.Join(dir, "curl.calls")
	cmd := exec.Command("sh", filepath.Join(entryDir, "reset.sh"))
	cmd.Dir = dir
	cmd.Env = envWith(
		map[string]string{
			"PATH":   binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
			"HOME":   homeDir,
			"TMPDIR": dir,
		},
		map[string]string{
			"STUB_CALLS":               callsPath,
			"STUB_KUBECTL_CALLS":       filepath.Join(dir, "kubectl.calls"),
			"STUB_STATE":               stateDir,
			"STUB_MODEL":               opts.served,
			"STUB_MODEL_READ_ERROR":    opts.modelReadError,
			"STUB_SCRIPTED_ID":         opts.scriptedID,
			"STUB_SCRIPTED_READ_ERROR": opts.scriptedReadError,
			"STUB_AGENT_ID":            resetAgentID,
			"STUB_AGENT_NAME":          resetAgentName,
			"STUB_AGENTS":              agentsPath,
			"STUB_WORKSPACE_ID":        resetWorkspaceID,
			"STUB_REPO_URL":            resetRepoURL,
			"STUB_CHAT_TITLE":          resetChatTitle,
			"STUB_PROFILES":            profilesPath,
			"STUB_PROFILES_READ_ERROR": opts.profileReadError,
			"STUB_PROFILE_ID":          resetProfileID,
			// The scripts' own defaults are restated so an exported
			// TEST_MULTICA_* on the host cannot decide what this test reads.
			"TEST_MULTICA_PROFILE":                      "test-multica",
			"TEST_MULTICA_SERVER_URL":                   resetServerURL,
			"TEST_MULTICA_NS":                           resetNamespace,
			"TEST_MULTICA_MODEL_DEPLOY":                 resetModelDeploy,
			"TEST_MULTICA_INSTANCE_NS":                  resetInstanceNS,
			"TEST_MULTICA_INSTANCE":                     "foreman",
			"TEST_MULTICA_INSTANCE_SECRET":              "foreman-secret",
			"TEST_MULTICA_AGENT":                        resetAgentName,
			"TEST_MULTICA_CHAT":                         resetChatTitle,
			"TEST_MULTICA_REPO":                         resetRepoURL,
			"TEST_MULTICA_ENTRY_URL":                    "http://entry.test.local:30300",
			"TEST_MULTICA_AGENT_CONFIG_FIXTURE":         agentConfigFixture,
			"TEST_MULTICA_FOREMAN_DAEMON_ID":            "foreman-test-multica",
			"TEST_MULTICA_RUNTIME_PROFILE_DISPLAY_NAME": "Foreman test omp",
			"TEST_MULTICA_SCRIPTED_DEPLOY":              "test-multica-scripted",
			// The local source is a setting too; empty means the default. An
			// exported override on the host must not decide which source the
			// test judges.
			"TEST_MULTICA_MODEL_LOCAL_SOURCE": source,
			// No endpoint triple: the local source is what this test judges.
			// Blanks, not absences, so an exported TEST_MULTICA_* on the host
			// cannot switch reset.sh to the endpoint branch.
			"TEST_MULTICA_MODEL_BASE_URL":     "",
			"TEST_MULTICA_MODEL_ID":           "",
			"TEST_MULTICA_MODEL_API_KEY":      "",
			"TEST_MULTICA_MODEL_API_KEY_FILE": "",
			// One attempt: an unexpected call is a broken stub, not a flaky
			// API server.
			"TEST_MULTICA_KUBECTL_RETRIES": "1",
			// The witness has its own export ahead of lib.sh's HOME default,
			// so restating TEST_MULTICA_* is not enough: an exported value on
			// the host would point reset.sh's rm at a file outside the
			// sandbox. Present but empty keeps the key in the child
			// environment while letting the default fall through to the
			// sandboxed HOME, which is what the entry lands on. Tests that
			// state their own path layer it on top.
			"PIN_NODE_WITNESS": "",
		},
		opts.extraEnv,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	run := resetRun{err: cmd.Run(), fixture: agentConfigFixture}
	run.stderr = stderr.String()
	run.calls = parseResetCalls(t, callsPath)
	if body, err := os.ReadFile(filepath.Join(dir, "kubectl.calls")); err == nil {
		run.kubectl = string(body)
	}
	if body, err := os.ReadFile(filepath.Join(stateDir, "mcli.calls")); err == nil {
		run.mcli = string(body)
	}
	return run
}

// parseResetCalls reads the request log: one method<TAB>url<TAB>body line per
// call, with the test server's address trimmed off the URL.
func parseResetCalls(t *testing.T, path string) []resetCall {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("read the request log: %v", err)
	}
	calls := []resetCall{}
	for _, line := range strings.Split(strings.TrimSuffix(string(body), "\n"), "\n") {
		if line == "" {
			continue
		}
		method, rest, ok := strings.Cut(line, "\t")
		if !ok {
			t.Fatalf("request log line %q is not method<TAB>url<TAB>body", line)
		}
		url, callBody, _ := strings.Cut(rest, "\t")
		calls = append(calls, resetCall{
			method: method,
			path:   strings.TrimPrefix(url, resetServerURL),
			body:   callBody,
		})
	}
	return calls
}

// writeResetWitness plants the operator-side witness a stopped-instance pin
// leaves for wire.sh: the startup line the instance must print.
func writeResetWitness(t *testing.T) string {
	t.Helper()
	witness := filepath.Join(t.TempDir(), "witness")
	if err := os.WriteFile(witness, []byte("expect=sha256="+strings.Repeat("a", 64)+"\n"), 0o600); err != nil {
		t.Fatalf("write the pending witness: %v", err)
	}
	return witness
}

// TestResetReclaimsALockLeftByADeadRun: a reset that was killed leaves its
// lock directory behind. The next round must recognise the recorded pid is
// gone and take the lock instead of waiting out the timeout forever.
func TestResetReclaimsALockLeftByADeadRun(t *testing.T) {
	dir := t.TempDir()
	lock := filepath.Join(dir, "foreman-test-reset-"+resetWorkspaceID+".lock")
	if err := os.MkdirAll(lock, 0o700); err != nil {
		t.Fatalf("plant the stale lock: %v", err)
	}
	if err := os.WriteFile(filepath.Join(lock, "pid"), []byte("4194304\n"), 0o600); err != nil {
		t.Fatalf("write the stale holder pid: %v", err)
	}

	run := runResetAt(t, dir, resetOptions{})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish past a stale lock: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if _, err := os.Stat(lock); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("reset.sh left the stale lock behind (stat err = %v)", err)
	}
}

// TestResetDropsAStalePinWitness: a witness left by an earlier round makes the
// next wire.sh fail against a pin the rebuilt environment no longer carries.
// reset rebuilds the test objects, so it must drop that operator-side state.
func TestResetDropsAStalePinWitness(t *testing.T) {
	witness := writeResetWitness(t)

	run := runReset(t, resetOptions{extraEnv: map[string]string{"PIN_NODE_WITNESS": witness}})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if _, err := os.Stat(witness); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("reset.sh left the stale witness behind (stat err = %v)", err)
	}
	if !strings.Contains(run.stderr, "dropped the stale job-policy witness") {
		t.Errorf("reset.sh does not report dropping the witness:\n%s", run.stderr)
	}
	if !strings.Contains(run.kubectl, "-n foreman delete configmap foreman-job-policy") {
		t.Errorf("reset.sh did not delete the pin object the witness describes:\n%s", run.kubectl)
	}
	if !strings.Contains(run.stderr, "cleared the job policy") {
		t.Errorf("reset.sh does not report clearing the job policy:\n%s", run.stderr)
	}
}

// TestResetToleratesAMissingInstanceNamespace: a fresh cluster may have no
// instance namespace at all. That is itself the answer the pin question needs —
// the object lives in the namespace, so an absent namespace means the pin is
// confirmed gone — and the reset must finish without the delete it cannot
// address. The witness still goes with it: left behind, the next wire.sh would
// demand a startup line from wiped state, which is the stale expectation this
// entry exists to drop.
func TestResetToleratesAMissingInstanceNamespace(t *testing.T) {
	witness := writeResetWitness(t)

	run := runReset(t, resetOptions{extraEnv: map[string]string{
		"PIN_NODE_WITNESS":        witness,
		"STUB_INSTANCE_NS_ABSENT": "1",
	}})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish without the instance namespace: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if strings.Contains(run.kubectl, "delete configmap foreman-job-policy") {
		t.Errorf("reset.sh tried to delete the job policy without the instance namespace:\n%s", run.kubectl)
	}
	if _, err := os.Stat(witness); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("reset.sh left the stale witness behind when the instance namespace was absent (stat err = %v)", err)
	}
}

// TestResetFailsWhenTheInstanceNamespaceReadFails: an unreadable namespace is
// not an absent one. Read as absence it would skip the pin cleanup and then
// drop the witness, leaving the pin in force with nothing left to verify it —
// so the read failure must fail the reset and leave both alone.
func TestResetFailsWhenTheInstanceNamespaceReadFails(t *testing.T) {
	witness := writeResetWitness(t)

	run := runReset(t, resetOptions{extraEnv: map[string]string{
		"PIN_NODE_WITNESS":            witness,
		"STUB_INSTANCE_NS_READ_ERROR": "Unable to connect to the server: net/http: TLS handshake timeout",
	}})
	if run.err == nil {
		t.Fatalf("reset.sh finished with status 0 after the namespace read failed\n--- stderr ---\n%s", run.stderr)
	}
	want := "cannot read namespace " + resetInstanceNS
	if !strings.Contains(run.stderr, want) {
		t.Errorf("reset.sh does not report the failed namespace read (%q)\n--- stderr ---\n%s", want, run.stderr)
	}
	if _, err := os.Stat(witness); err != nil {
		t.Errorf("reset.sh dropped the witness after the namespace read failed (stat err = %v) — the pin was never confirmed gone", err)
	}
}

// TestResetFailsWhenTheJobPolicyCannotBeCleared: a delete the API refuses
// leaves the pin in force, and while it is in force the instance prints the
// very startup line the witness demands — --verify would pass on the leftover
// selector instead of catching it. So the round must fail, and the witness
// must stay where the next wire.sh can still use it.
func TestResetFailsWhenTheJobPolicyCannotBeCleared(t *testing.T) {
	witness := writeResetWitness(t)

	run := runReset(t, resetOptions{extraEnv: map[string]string{
		"PIN_NODE_WITNESS":            witness,
		"STUB_DELETE_CONFIGMAP_ERROR": `Error from server (Forbidden): configmaps "foreman-job-policy" is forbidden`,
	}})
	if run.err == nil {
		t.Fatalf("reset.sh finished with status 0 although the job-policy delete was refused\n--- stderr ---\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "cannot clear the job policy") {
		t.Errorf("reset.sh does not report the refused delete:\n%s", run.stderr)
	}
	if _, err := os.Stat(witness); err != nil {
		t.Errorf("reset.sh dropped the witness although the pin may still be in force (stat err = %v)", err)
	}
}

// TestResetIgnoresAnExportedWitnessPath: lib.sh reads PIN_NODE_WITNESS ahead of
// its HOME default, so an operator's exported value reaches the entry through
// the inherited environment. These runs are sandboxed — a run that honoured the
// export would delete the operator's pending witness outside t.TempDir() and
// still report success, which is the silent loss the sandbox exists to keep out
// of the suite.
func TestResetIgnoresAnExportedWitnessPath(t *testing.T) {
	exported := filepath.Join(t.TempDir(), "operator-witness")
	if err := os.WriteFile(exported, []byte("expect=sha256="+strings.Repeat("b", 64)+"\n"), 0o600); err != nil {
		t.Fatalf("plant the exported witness: %v", err)
	}
	t.Setenv("PIN_NODE_WITNESS", exported)

	run := runReset(t, resetOptions{})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if body, err := os.ReadFile(exported); err != nil || !strings.Contains(string(body), "expect=sha256=") {
		t.Errorf("reset.sh acted on the exported witness outside the sandbox (err = %v):\n%s", err, run.stderr)
	}
	if strings.Contains(run.stderr, exported) {
		t.Errorf("reset.sh reports %q as its witness — the sandbox did not own the variable:\n%s", exported, run.stderr)
	}
}

// TestResetDropsTheWitnessAtTheHomeDefaultPath: with the export empty, the
// path can only come from lib.sh's own default — the round must find and drop
// a witness a stopped-instance pin left in $HOME. The planted path restates
// that default, so a literal that drifts away from it leaves the file behind
// and turns this red instead of passing quietly.
func TestResetDropsTheWitnessAtTheHomeDefaultPath(t *testing.T) {
	dir := t.TempDir()
	home := filepath.Join(dir, "home")
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatalf("create the sandbox home: %v", err)
	}
	witness := filepath.Join(home, ".foreman-job-policy-witness")
	if err := os.WriteFile(witness, []byte("expect=sha256="+strings.Repeat("a", 64)+"\n"), 0o600); err != nil {
		t.Fatalf("plant the witness at the home default: %v", err)
	}

	run := runResetAt(t, dir, resetOptions{})
	if run.err != nil {
		t.Fatalf("reset.sh did not finish: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	if _, err := os.Stat(witness); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("reset.sh left the witness at lib.sh's home default behind (stat err = %v) — no export named this path", err)
	}
	if !strings.Contains(run.stderr, "dropped the stale job-policy witness") {
		t.Errorf("reset.sh does not report dropping the witness:\n%s", run.stderr)
	}
}
