package testinfra

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const publishCLIKubectlStub = `#!/usr/bin/env python3
import base64
import json
import os
import pathlib
import select
import socket
import sys
import time

STATE = pathlib.Path(os.environ["PUBLISH_CLI_STATE"])
SOURCE = pathlib.Path(os.environ["PUBLISH_CLI_SOURCE"])
args = sys.argv[1:]
with (STATE / "kubectl.calls").open("a") as handle:
    handle.write(" ".join(args) + "\n")


def flag_value(name):
    for index, arg in enumerate(args):
        if arg == name and index + 1 < len(args):
            return args[index + 1]
    for arg in args:
        if arg.startswith(name + "="):
            return arg.split("=", 1)[1]
    return None


def load_json(name, default):
    path = STATE / name
    if path.exists():
        return json.loads(path.read_text())
    return default


def save_json(name, value):
    (STATE / name).write_text(json.dumps(value))


def canonical(url):
    return (url or "").rstrip("/")


def pod_identity():
    return load_json("foreman-pod.json", {"name": "foreman-pod", "uid": "uid-foreman-pod"})


def bump_pod():
    generations = load_json("pod-generation.json", {"generation": 1})
    number = int(generations["generation"]) + 1
    save_json("pod-generation.json", {"generation": number})
    save_json("foreman-pod.json", {
        "name": "foreman-pod-%d" % number,
        "uid": "uid-foreman-pod-%d" % number,
    })


def record_foreman_mutation(reason):
    with (STATE / "foreman-mutations.log").open("a") as handle:
        handle.write(reason + "\n")
    bump_pod()


def artifact_identity(artifacts):
    return sorted(
        (
            (artifact.get("platform") or {}).get("os", ""),
            (artifact.get("platform") or {}).get("arch", ""),
            str(artifact.get("sha256", "")).lower(),
            artifact.get("size"),
        )
        for artifact in artifacts
    )


def platform_ok(value):
    return (
        isinstance(value, dict)
        and set(value.keys()) == {"os", "arch"}
        and value.get("os") == "linux"
        and value.get("arch") in ("amd64", "arm64")
    )


def view(item):
    return {
        "cli_id": item["cli_id"],
        "kind": item["kind"],
        "adapter": item.get("adapter", ""),
        "server_id": item["server_id"],
        "required_platforms": item["required_platforms"],
        "minimum_version": item.get("minimum_version", ""),
        "current_version": item.get("current_version", ""),
        "current_generation": item.get("current_generation", 0),
        "check_generation": item.get("check_generation", 0),
        "candidates": item.get("candidates", []),
        "releases": item.get("releases", []),
    }


def handle_api(method, path, payload):
    servers = load_json("servers.json", [])
    cli = load_json("cli.json", {})
    if path == "/admin/servers" and method == "GET":
        return 200, servers
    if path == "/admin/servers" and method == "POST":
        url = payload.get("url", "")
        for item in servers:
            if canonical(item.get("url")) == canonical(url):
                return 409, {"error": "a source with this url already exists"}
        if not (STATE / "credential-present").exists():
            return 400, {"error": "credential_ref does not resolve to a readable credential"}
        servers.append({
            "server_id": payload.get("server_id", ""),
            "url": url,
            "credential_ref": payload.get("credential_ref", ""),
        })
        save_json("servers.json", servers)
        return 201, servers[-1]
    if path == "/admin/cli" and method == "GET":
        return 200, [view(item) for _, item in sorted(cli.items())]
    if path == "/admin/cli" and method == "POST":
        cid = payload.get("cli_id", "")
        if cid in cli:
            return 400, {"error": "cli_id is already registered"}
        platforms = payload.get("required_platforms") or []
        if not platforms or any(not platform_ok(item) for item in platforms):
            return 422, {"error": "required_platforms must name os/arch only"}
        if payload.get("server_id") not in [item.get("server_id") for item in servers]:
            return 400, {"error": "release domain is not a registered source"}
        cli[cid] = {
            "cli_id": cid,
            "kind": payload.get("kind", ""),
            "adapter": payload.get("adapter", ""),
            "server_id": payload.get("server_id", ""),
            "required_platforms": [item["os"] + "/" + item["arch"] for item in platforms],
            "current_version": "",
            "current_generation": 0,
            "check_generation": 0,
            "candidates": [],
            "releases": [],
        }
        save_json("cli.json", cli)
        return 201, view(cli[cid])
    parts = path.strip("/").split("/")
    if len(parts) == 3 and parts[0] == "admin" and parts[1] == "cli" and method == "GET":
        cid = parts[2]
        if cid not in cli:
            return 404, {"error": "CLI not found"}
        return 200, view(cli[cid])
    if len(parts) == 4 and parts[0] == "admin" and parts[1] == "cli":
        cid = parts[2]
        action = parts[3]
        if cid not in cli:
            return 404, {"error": "CLI not found"}
        item = cli[cid]
        if action == "versions" and method == "POST":
            version = payload.get("version", "")
            artifacts = payload.get("artifacts") or []
            if not version or not artifacts:
                return 400, {"error": "version and artifacts are required"}
            for artifact in artifacts:
                if not platform_ok(artifact.get("platform")):
                    return 422, {"error": "artifact platform must name os/arch only"}
                for field in ("url", "sha256", "size"):
                    if not artifact.get(field):
                        return 400, {"error": "artifact " + field + " is required"}
            item["candidates"] = sorted(set(item.get("candidates", [])) | {version})
            item["check_generation"] = item.get("check_generation", 0) + 1
            save_json("candidate-" + cid + ".json", {"version": version, "artifacts": artifacts})
            save_json("cli.json", cli)
            return 201, view(item)
        if action == "release" and method == "POST":
            version = payload.get("version", "")
            if (
                payload.get("expected_generation") != item.get("check_generation", 0)
                or payload.get("expected_release_generation") != item.get("current_generation", 0)
            ):
                return 409, {
                    "cli_id": cid,
                    "result": "conflict",
                    "version": version,
                    "reasons": ["generation is stale"],
                }
            candidate = load_json("candidate-" + cid + ".json", None)
            if candidate is None or candidate.get("version") != version:
                return 404, {"error": "version is not a candidate"}
            artifacts = candidate.get("artifacts", [])
            releases = item.setdefault("releases", [])
            current_release = None
            for release in releases:
                if release.get("version") == item.get("current_version"):
                    current_release = release
            if (
                item.get("current_version") == version
                and current_release is not None
                and artifact_identity(current_release.get("artifacts", [])) == artifact_identity(artifacts)
            ):
                production = current_release
            else:
                for release in releases:
                    if (
                        release.get("version") == version
                        and artifact_identity(release.get("artifacts", [])) != artifact_identity(artifacts)
                    ):
                        return 422, {
                            "cli_id": cid,
                            "result": "failed",
                            "version": version,
                            "reasons": ["version artifacts are immutable"],
                        }
                item["current_version"] = version
                item["current_generation"] = item.get("current_generation", 0) + 1
                production = {
                    "version": version,
                    "generation": item["current_generation"],
                    "artifacts": artifacts,
                }
                releases.append(production)
            item["current_version"] = version
            if os.environ.get("PUBLISH_CLI_REPLACE_POD") == "1" and not (STATE / "pod-replaced").exists():
                (STATE / "pod-replaced").write_text("1")
                bump_pod()
            save_json("cli.json", cli)
            return 200, {
                "cli_id": cid,
                "result": "published",
                "version": version,
                "generation": production["generation"],
                "published": production,
            }
    return 404, {"error": "unknown management route"}


if "port-forward" in args:
    from http.server import BaseHTTPRequestHandler, HTTPServer

    port = int(os.environ.get("TEST_MULTICA_FOREMAN_OPS_PORT", "18081"))
    (STATE / "tunnel-pid").write_text(str(os.getpid()))

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *unused):
            return

        def reply(self, status, payload):
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)

        def local_side_closed(self):
            ready, _, _ = select.select([self.connection], [], [], 0)
            if not ready:
                return False
            try:
                return self.connection.recv(1, socket.MSG_PEEK) == b""
            except OSError:
                return True

        def wait_for_release(self, delay):
            deadline = time.time() + delay
            while True:
                if self.local_side_closed():
                    return False
                remaining = deadline - time.time()
                if remaining <= 0:
                    return True
                time.sleep(min(0.05, remaining))

        def dispatch(self, method):
            if self.headers.get("Authorization") != "Bearer ops-token":
                self.reply(403, {"error": "deployment credential required"})
                return
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            payload = json.loads(raw) if raw else {}
            path = self.path.split("?", 1)[0]
            if method == "POST" and path.endswith("/release"):
                delay = float(os.environ.get("PUBLISH_CLI_RELEASE_DELAY", "0") or 0)
                times = int(os.environ.get("PUBLISH_CLI_RELEASE_DELAY_TIMES", "1") or 1)
                if delay > 0:
                    counter = STATE / "release-delay-count"
                    seen = int(counter.read_text()) if counter.exists() else 0
                    if seen < times:
                        counter.write_text(str(seen + 1))
                        if not self.wait_for_release(delay):
                            self.close_connection = True
                            return
            status, response = handle_api(method, path, payload)
            self.reply(status, response)

        def do_GET(self):
            self.dispatch("GET")

        def do_POST(self):
            self.dispatch("POST")

    print("Forwarding from 127.0.0.1:%d -> 8081" % port, flush=True)
    HTTPServer(("127.0.0.1", port), Handler).serve_forever()
    sys.exit(0)

joined = " ".join(args)

if "exec" in args:
    if "deploy/backend" in args:
        if "version --output json" in joined and "cat " not in joined:
            sys.stdout.write(json.dumps({"version": "9.9.9"}))
        else:
            sys.stdout.write("#!/bin/sh\nprintf 'multica 9.9.9\\n'\n")
        sys.exit(0)
    if "-i" in args:
        target = args[-1]
        SOURCE.mkdir(parents=True, exist_ok=True)
        (SOURCE / target).write_bytes(sys.stdin.buffer.read())
        sys.exit(0)
    sys.stderr.write("unexpected exec: " + joined + "\n")
    sys.exit(1)

if "get" in args:
    index = args.index("get")
    kind = args[index + 1] if index + 1 < len(args) else ""
    rest = args[index + 2:]
    name = None
    skip = False
    for token in rest:
        if skip:
            skip = False
            continue
        if token in ("-l", "-o", "-n"):
            skip = True
            continue
        if token.startswith("-"):
            continue
        name = token
        break
    output = flag_value("-o") or ""
    if kind == "secret":
        if name == "foreman-secret":
            if "FOREMAN_OPS_TOKEN" in output:
                sys.stdout.write(base64.b64encode(b"ops-token").decode())
            elif output == "name":
                sys.stdout.write("secret/foreman-secret\n")
            else:
                sys.stdout.write(json.dumps({"metadata": {"name": name}}))
            sys.exit(0)
        if name == "foreman-catalog-credentials":
            if not (STATE / "credential-present").exists():
                sys.stderr.write('Error from server (NotFound): secrets "foreman-catalog-credentials" not found\n')
                sys.exit(1)
            if output == "name":
                sys.stdout.write("secret/foreman-catalog-credentials\n")
            elif "jsonpath" in output:
                sys.stdout.write(base64.b64encode((STATE / "credential-content").read_bytes()).decode())
            else:
                sys.stdout.write(json.dumps({"metadata": {"name": name}}))
            sys.exit(0)
        sys.stderr.write("unexpected secret: " + joined + "\n")
        sys.exit(1)
    if kind == "deploy" and name == "foreman":
        if output == "name":
            sys.stdout.write("deployment.apps/foreman\n")
        elif output == "json":
            sys.stdout.write(json.dumps({"spec": {"selector": {"matchLabels": {"app.kubernetes.io/name": "foreman"}}}}))
        elif "FOREMAN_STATE_ROOT" in output:
            sys.stdout.write("/var/lib/foreman")
        elif "containers[0].name" in output:
            sys.stdout.write("foreman")
        elif "spec.replicas" in output:
            sys.stdout.write("1")
        else:
            sys.stdout.write("")
        sys.exit(0)
    if kind == "node":
        if "architecture" in output:
            sys.stdout.write("amd64")
            sys.exit(0)
        sys.stderr.write("unexpected node output: " + output + "\n")
        sys.exit(1)
    if kind == "nodes":
        sys.stdout.write(json.dumps({
            "items": [{
                "metadata": {"name": "node-1"},
                "spec": {},
                "status": {"conditions": [{"type": "Ready", "status": "True"}]},
            }]
        }))
        sys.exit(0)
    if kind == "pod":
        identity = pod_identity()
        if name is None:
            if output == "name":
                sys.stdout.write("pod/" + identity["name"] + "\n")
                sys.exit(0)
        if name == identity["name"]:
            if "metadata.uid" in output:
                sys.stdout.write(identity["uid"])
                sys.exit(0)
            if "restartCount" in output:
                counter = STATE / "restart-counter"
                value = int(counter.read_text()) if counter.exists() else 0
                if os.environ.get("PUBLISH_CLI_BUMP_RESTARTS") == "1":
                    counter.write_text(str(value + 1))
                sys.stdout.write("foreman=%d " % value)
                sys.exit(0)
            if output == "name":
                sys.stdout.write("pod/" + name + "\n")
                sys.exit(0)
        if name is not None and name.startswith("foreman-pod"):
            sys.stderr.write('Error from server (NotFound): pods "%s" not found\n' % name)
            sys.exit(1)
        sys.stderr.write("unexpected pod query: " + joined + "\n")
        sys.exit(1)
    sys.stderr.write("unexpected get: " + joined + "\n")
    sys.exit(1)

if "create" in args:
    source = None
    for arg in args:
        if arg.startswith("--from-file="):
            source = arg.split("=", 1)[1]
    if source and "=" in source:
        source = source.split("=", 1)[1]
    if source is None:
        sys.stderr.write("unexpected create: " + joined + "\n")
        sys.exit(1)
    (STATE / "credential-content").write_bytes(pathlib.Path(source).read_bytes())
    (STATE / "credential-present").write_text("1")
    sys.stdout.write("secret/foreman-catalog-credentials created\n")
    sys.exit(0)

if "patch" in args:
    patch_file = flag_value("--patch-file")
    if not patch_file:
        sys.stderr.write("unexpected patch: " + joined + "\n")
        sys.exit(1)
    patch = json.loads(pathlib.Path(patch_file).read_text())
    data = patch.get("data", {})
    if len(data) != 1:
        sys.stderr.write("unexpected secret patch: " + json.dumps(patch) + "\n")
        sys.exit(1)
    value = list(data.values())[0]
    (STATE / "credential-content").write_bytes(base64.b64decode(value))
    (STATE / "credential-present").write_text("1")
    sys.stdout.write("secret/foreman-catalog-credentials patched\n")
    sys.exit(0)

if "apply" in args:
    manifest = flag_value("-f")
    if not manifest:
        sys.stderr.write("unexpected apply: " + joined + "\n")
        sys.exit(1)
    document = json.loads(pathlib.Path(manifest).read_text())
    kind = document.get("kind", "unknown").lower()
    save_json("applied-" + kind + ".json", document)
    sys.stdout.write(kind + " applied\n")
    sys.exit(0)

if "rollout" in args:
    index = args.index("rollout")
    subcommand = args[index + 1] if index + 1 < len(args) else ""
    if subcommand == "status":
        sys.exit(0)
    if "foreman" in args:
        record_foreman_mutation(joined)
        sys.exit(0)
    sys.stderr.write("unexpected kubectl rollout: " + joined + "\n")
    sys.exit(1)

if ("scale" in args or "edit" in args) and "foreman" in args:
    record_foreman_mutation(joined)
    sys.exit(0)

if "patch" in args and "deploy" in args and "foreman" in args:
    record_foreman_mutation(joined)
    sys.exit(0)

if "delete" in args and any(arg.startswith("foreman") for arg in args):
    record_foreman_mutation(joined)
    sys.exit(0)

if "delete" in args or "wait" in args:
    sys.exit(0)

sys.stderr.write("unexpected kubectl invocation: " + joined + "\n")
sys.exit(1)
`

const publishCLISSLookupStub = `#!/bin/sh
set -eu
owner=$(cat "$PUBLISH_CLI_STATE/tunnel-pid" 2>/dev/null || printf '0')
port="${TEST_MULTICA_FOREMAN_OPS_PORT:-18081}"
case " $* " in
*" -lt "*)
	printf 'LISTEN 0 4096 127.0.0.1:%s 0.0.0.0:* users:(("python3",pid=%s,fd=3))\n' "$port" "$owner"
	;;
*)
	peer=40000
	for arg in "$@"; do
		case $arg in
		*"dport = :"*) peer=${arg#*dport = :}; peer=${peer%% *} ;;
		esac
	done
	printf 'ESTAB 0 0 127.0.0.1:%s 127.0.0.1:%s users:(("python3",pid=%s,fd=4))\n' "$port" "$peer" "$owner"
	;;
esac
`

const publishCLIOMPStub = `#!/bin/sh
if [ -n "${PUBLISH_CLI_EXEC_LOG:-}" ]; then
	printf '%s\n' "$*" >> "$PUBLISH_CLI_EXEC_LOG"
fi
if [ "${1:-}" = "--version" ]; then
	printf 'omp/1.2.3\n'
	exit 0
fi
if [ "${1:-}" = "models" ] && [ "${2:-}" = "ls" ] && [ "${3:-}" = "--help" ]; then
	printf 'models ls [--json] [--no-extensions]\n'
	exit 0
fi
exit 1
`

const publishCLICurlStub = `#!/bin/sh
set -eu
out=
url=
while [ $# -gt 0 ]; do
	case $1 in
	-o) out=$2; shift 2 ;;
	-m|--max-time) shift 2 ;;
	-*) shift ;;
	*) url=$1; shift ;;
	esac
done
[ -n "$out" ] || { echo "curl stub: missing -o" >&2; exit 22; }
case $url in
http://example.invalid/*) cp "$PUBLISH_CLI_OMP_FIXTURE" "$out" ;;
*) echo "curl stub: unexpected URL $url" >&2; exit 22 ;;
esac
`

type publishCLISandbox struct {
	dir     string
	entry   string
	binDir  string
	state   string
	source  string
	home    string
	ompPath string
	port    string
}

type publishCLIRun struct {
	stdout string
	stderr string
	err    error
}

func newPublishCLISandbox(t *testing.T) *publishCLISandbox {
	t.Helper()
	sandbox := &publishCLISandbox{
		dir:    t.TempDir(),
		binDir: filepath.Join(t.TempDir(), "bin"),
	}
	sandbox.entry = filepath.Join(sandbox.dir, "test-multica")
	sandbox.state = filepath.Join(sandbox.dir, "state")
	sandbox.source = filepath.Join(sandbox.dir, "source")
	sandbox.home = filepath.Join(sandbox.dir, "home")
	for _, dir := range []string{sandbox.entry, sandbox.binDir, sandbox.state, sandbox.source, sandbox.home} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	scripts := filepath.Join("..", "..", "testinfra", "test-multica")
	for _, name := range []string{"publish-cli.sh", "lib.sh"} {
		body, err := os.ReadFile(filepath.Join(scripts, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(sandbox.entry, name), body, 0o755); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	writeExecutable(t, filepath.Join(sandbox.binDir, "kubectl"), publishCLIKubectlStub)
	writeExecutable(t, filepath.Join(sandbox.binDir, "ss"), publishCLISSLookupStub)
	writeExecutable(t, filepath.Join(sandbox.binDir, "curl"), publishCLICurlStub)
	sandbox.ompPath = filepath.Join(sandbox.dir, "omp")
	writeExecutable(t, sandbox.ompPath, publishCLIOMPStub)

	profileDir := filepath.Join(sandbox.home, ".multica", "profiles", "test-multica")
	if err := os.MkdirAll(profileDir, 0o755); err != nil {
		t.Fatalf("mkdir profile: %v", err)
	}
	profile := map[string]string{
		"server_url":   "http://127.0.0.1:30080",
		"app_url":      "http://127.0.0.1:30300",
		"token":        "test-token",
		"workspace_id": "workspace-1",
	}
	body, _ := json.Marshal(profile)
	if err := os.WriteFile(filepath.Join(profileDir, "config.json"), body, 0o600); err != nil {
		t.Fatalf("write profile: %v", err)
	}
	port, err := freeLoopbackPort()
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	sandbox.port = strconv.Itoa(port)
	return sandbox
}

func (sandbox *publishCLISandbox) run(t *testing.T, extra map[string]string) publishCLIRun {
	t.Helper()
	cmd := exec.Command("sh", filepath.Join(sandbox.entry, "publish-cli.sh"))
	cmd.Dir = sandbox.entry
	settings := map[string]string{
		"PATH":                              sandbox.binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME":                              sandbox.home,
		"TMPDIR":                            sandbox.dir,
		"PUBLISH_CLI_STATE":                 sandbox.state,
		"PUBLISH_CLI_SOURCE":                sandbox.source,
		"TEST_MULTICA_ACCESS_URL":           "http://test-multica-server.multica-test.svc:8080",
		"TEST_MULTICA_KUBECTL_RETRIES":      "1",
		"TEST_MULTICA_OPS_PROBE_RETRIES":    "3",
		"TEST_MULTICA_CATALOG_SYNC_RETRIES": "3",
		"TEST_MULTICA_FOREMAN_OPS_PORT":     sandbox.port,
		"TEST_MULTICA_TUNNEL_LOG":           filepath.Join(sandbox.state, "tunnel.log"),
		"TEST_MULTICA_OMP_BINARY":           sandbox.ompPath,
		"PUBLISH_CLI_EXEC_LOG":              filepath.Join(sandbox.state, "omp-exec.log"),
		"PUBLISH_CLI_OMP_FIXTURE":           sandbox.ompPath,
	}
	for key, value := range extra {
		settings[key] = value
	}
	cmd.Env = envWith(settings)
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return publishCLIRun{stdout: stdout.String(), stderr: stderr.String(), err: err}
}

func publishCLIReadJSON(t *testing.T, path string) any {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var value any
	if err := json.Unmarshal(body, &value); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return value
}

func TestPublishCLIRegistersBothLinesAndLeavesThePodUntouched(t *testing.T) {
	sandbox := newPublishCLISandbox(t)

	first := sandbox.run(t, nil)
	if first.err != nil {
		t.Fatalf("first publish-cli.sh run failed: %v\n--- stdout ---\n%s\n--- stderr ---\n%s", first.err, first.stdout, first.stderr)
	}
	output := first.stdout + first.stderr
	for _, want := range []string{
		"registered catalog source test-multica at http://test-multica-server.multica-test.svc:8080",
		"registered CLI line multica",
		"registered CLI line omp",
		"CLI multica current: 9.9.9 (generation 1",
		"CLI omp current: 1.2.3 (generation 1",
		"publication did not restart foreman/foreman",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("first run output is missing %q:\n%s", want, output)
		}
	}

	servers, ok := publishCLIReadJSON(t, filepath.Join(sandbox.state, "servers.json")).([]any)
	if !ok || len(servers) != 1 {
		t.Fatalf("servers.json = %v, want exactly one registered source", servers)
	}
	credential, err := os.ReadFile(filepath.Join(sandbox.state, "credential-content"))
	if err != nil || string(credential) != "test-token" {
		t.Fatalf("credential content = %q (err %v), want the profile PAT", string(credential), err)
	}
	artifactURLs := map[string]string{
		"multica": "http://test-multica-cli-source.multica-test.svc/multica-9.9.9",
		"omp":     "http://test-multica-cli-source.multica-test.svc/omp-1.2.3",
	}
	for _, cliID := range []string{"multica", "omp"} {
		candidate := publishCLIReadJSON(t, filepath.Join(sandbox.state, "candidate-"+cliID+".json")).(map[string]any)
		artifacts := candidate["artifacts"].([]any)
		artifact := artifacts[0].(map[string]any)
		platform := artifact["platform"].(map[string]any)
		if len(platform) != 2 || platform["os"] != "linux" || platform["arch"] != "amd64" {
			t.Fatalf("candidate %s platform = %v, want os/arch only", cliID, platform)
		}
		if artifact["url"] != artifactURLs[cliID] {
			t.Fatalf("candidate %s artifact url = %v, want %s", cliID, artifact["url"], artifactURLs[cliID])
		}
	}

	deployment := publishCLIReadJSON(t, filepath.Join(sandbox.state, "applied-deployment.json")).(map[string]any)
	if deployment["kind"] != "Deployment" {
		t.Fatalf("applied deployment kind = %v", deployment["kind"])
	}
	spec := deployment["spec"].(map[string]any)
	template := spec["template"].(map[string]any)
	podSpec := template["spec"].(map[string]any)
	containers := podSpec["containers"].([]any)
	container := containers[0].(map[string]any)
	if container["image"] != "nginx:1.27-alpine" {
		t.Fatalf("artifact source image = %v, want nginx:1.27-alpine", container["image"])
	}
	mounts := container["volumeMounts"].([]any)
	readOnlySource := false
	for _, mount := range mounts {
		entry := mount.(map[string]any)
		if entry["name"] == "source" && entry["readOnly"] == true && entry["mountPath"] == "/usr/share/nginx/html" {
			readOnlySource = true
		}
	}
	if !readOnlySource {
		t.Fatalf("artifact source Deployment does not mount the source read-only: %v", mounts)
	}
	for _, name := range []string{"multica-9.9.9", "omp-1.2.3"} {
		info, err := os.Stat(filepath.Join(sandbox.source, name))
		if err != nil || info.Size() == 0 {
			t.Fatalf("seeded artifact %s missing or empty: %v", name, err)
		}
	}

	second := sandbox.run(t, nil)
	if second.err != nil {
		t.Fatalf("second publish-cli.sh run failed: %v\n--- stdout ---\n%s\n--- stderr ---\n%s", second.err, second.stdout, second.stderr)
	}
	output = second.stdout + second.stderr
	for _, want := range []string{
		"catalog source test-multica already registered",
		"CLI multica current: 9.9.9 (generation 1",
		"CLI omp current: 1.2.3 (generation 1",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("second run output is missing %q:\n%s", want, output)
		}
	}
	servers, ok = publishCLIReadJSON(t, filepath.Join(sandbox.state, "servers.json")).([]any)
	if !ok || len(servers) != 1 {
		t.Fatalf("servers.json after rerun = %v, want one source", servers)
	}
	cli := publishCLIReadJSON(t, filepath.Join(sandbox.state, "cli.json")).(map[string]any)
	multica := cli["multica"].(map[string]any)
	omp := cli["omp"].(map[string]any)
	if multica["current_version"] != "9.9.9" || multica["current_generation"].(float64) != 1 {
		t.Fatalf("multica line after rerun = %v", multica)
	}
	if multica["check_generation"].(float64) != 2 || len(multica["releases"].([]any)) != 1 {
		t.Fatalf("multica line after identical republish did not converge: %v", multica)
	}
	if omp["current_version"] != "1.2.3" || omp["current_generation"].(float64) != 1 ||
		omp["kind"] != "agent" || omp["adapter"] != "omp" {
		t.Fatalf("omp line after rerun = %v", omp)
	}
	if omp["check_generation"].(float64) != 2 || len(omp["releases"].([]any)) != 1 {
		t.Fatalf("omp line after identical republish did not converge: %v", omp)
	}
	if len(multica["required_platforms"].([]any)) != 1 || multica["required_platforms"].([]any)[0] != "linux/amd64" {
		t.Fatalf("multica required_platforms = %v", multica["required_platforms"])
	}

	calls, err := os.ReadFile(filepath.Join(sandbox.state, "kubectl.calls"))
	if err != nil {
		t.Fatalf("read kubectl calls: %v", err)
	}
	for _, line := range strings.Split(string(calls), "\n") {
		for _, forbidden := range []string{
			"rollout restart", "rollout undo", "delete pod foreman", "delete deploy foreman",
			"scale deploy foreman", "patch deploy foreman", "edit deploy foreman", "kill 1",
		} {
			if strings.Contains(line, forbidden) {
				t.Fatalf("publish-cli.sh restarted or scaled the instance: %q", line)
			}
		}
	}
	publishCLIAssertNoForemanMutation(t, sandbox)
}

func publishCLIAssertNoForemanMutation(t *testing.T, sandbox *publishCLISandbox) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(sandbox.state, "foreman-mutations.log"))
	if err == nil && strings.TrimSpace(string(body)) != "" {
		t.Fatalf("publish-cli.sh mutated the instance deployment: %s", body)
	}
}

func publishCLISHA256(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func TestPublishCLIRefusesWhenTheInstancePodRestarts(t *testing.T) {
	sandbox := newPublishCLISandbox(t)
	run := sandbox.run(t, map[string]string{"PUBLISH_CLI_BUMP_RESTARTS": "1"})
	if run.err == nil {
		t.Fatalf("publish-cli.sh passed although the instance pod restarted:\n%s", run.stdout+run.stderr)
	}
	if !strings.Contains(run.stderr, "publishing changed the instance pod") {
		t.Fatalf("failure did not name the pod change:\n%s", run.stderr)
	}
}

func TestPublishCLIRefusesWhenTheInstancePodIsReplaced(t *testing.T) {
	sandbox := newPublishCLISandbox(t)
	run := sandbox.run(t, map[string]string{"PUBLISH_CLI_REPLACE_POD": "1"})
	if run.err == nil {
		t.Fatalf("publish-cli.sh passed although the instance pod was replaced:\n%s", run.stdout+run.stderr)
	}
	if !strings.Contains(run.stderr, "publishing changed the instance pod") {
		t.Fatalf("failure did not name the pod change:\n%s", run.stderr)
	}
	for _, want := range []string{"foreman-pod-2", "uid-foreman-pod-2"} {
		if !strings.Contains(run.stderr, want) {
			t.Fatalf("failure did not mention %q:\n%s", want, run.stderr)
		}
	}
}

func TestPublishCLIWaitsForSlowReleaseResponse(t *testing.T) {
	sandbox := newPublishCLISandbox(t)
	run := sandbox.run(t, map[string]string{
		"PUBLISH_CLI_RELEASE_DELAY":       "6",
		"PUBLISH_CLI_RELEASE_DELAY_TIMES": "1",
	})
	if run.err != nil {
		t.Fatalf("publish-cli.sh did not wait for the release response: %v\n--- stdout ---\n%s\n--- stderr ---\n%s", run.err, run.stdout, run.stderr)
	}
	output := run.stdout + run.stderr
	for _, want := range []string{
		"CLI multica current: 9.9.9 (generation 1",
		"CLI omp current: 1.2.3 (generation 1",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("slow release output is missing %q:\n%s", want, output)
		}
	}
}

func TestPublishCLIReportsReleaseResponseTimeoutSeparately(t *testing.T) {
	sandbox := newPublishCLISandbox(t)
	run := sandbox.run(t, map[string]string{
		"PUBLISH_CLI_RELEASE_DELAY":        "3",
		"PUBLISH_CLI_RELEASE_DELAY_TIMES":  "1",
		"TEST_MULTICA_CLI_RELEASE_TIMEOUT": "1",
	})
	if run.err == nil {
		t.Fatalf("publish-cli.sh passed although the release response timed out:\n%s", run.stdout+run.stderr)
	}
	if !strings.Contains(run.stderr, "timed out") {
		t.Fatalf("failure did not report a timeout:\n%s", run.stderr)
	}
	if strings.Contains(run.stderr, "channel was lost") {
		t.Fatalf("failure misreported the response timeout as a lost channel:\n%s", run.stderr)
	}
}

func TestPublishCLIRefusesOMPArtifactWithoutVerifiedInput(t *testing.T) {
	sandbox := newPublishCLISandbox(t)
	run := sandbox.run(t, map[string]string{"TEST_MULTICA_OMP_BINARY": ""})
	if run.err == nil {
		t.Fatalf("publish-cli.sh passed without an omp artifact:\n%s", run.stdout+run.stderr)
	}
	for _, want := range []string{"no omp artifact selected", "TEST_MULTICA_OMP_BINARY", "TEST_MULTICA_OMP_SHA256"} {
		if !strings.Contains(run.stderr, want) {
			t.Fatalf("failure did not mention %q:\n%s", want, run.stderr)
		}
	}
	if _, err := os.Stat(filepath.Join(sandbox.state, "cli.json")); !os.IsNotExist(err) {
		t.Fatalf("publish-cli.sh published despite missing omp input (stat err %v)", err)
	}
}

func TestPublishCLIRefusesOMPArtifactWithMismatchedDigestBeforeExecution(t *testing.T) {
	sandbox := newPublishCLISandbox(t)
	run := sandbox.run(t, map[string]string{
		"TEST_MULTICA_OMP_BINARY": "",
		"TEST_MULTICA_OMP_URL":    "http://example.invalid/omp-linux-musl-x64",
		"TEST_MULTICA_OMP_SHA256": strings.Repeat("0", 64),
	})
	if run.err == nil {
		t.Fatalf("publish-cli.sh passed with a mismatched omp digest:\n%s", run.stdout+run.stderr)
	}
	if !strings.Contains(run.stderr, "does not match TEST_MULTICA_OMP_SHA256") {
		t.Fatalf("failure did not report the digest mismatch:\n%s", run.stderr)
	}
	if _, err := os.Stat(filepath.Join(sandbox.state, "omp-exec.log")); !os.IsNotExist(err) {
		t.Fatalf("omp binary executed despite a mismatched digest (stat err %v)", err)
	}
	if _, err := os.Stat(filepath.Join(sandbox.state, "cli.json")); !os.IsNotExist(err) {
		t.Fatalf("publish-cli.sh published despite a mismatched digest (stat err %v)", err)
	}
}

func TestPublishCLIRefusesLatestOMPArtifactURL(t *testing.T) {
	sandbox := newPublishCLISandbox(t)
	run := sandbox.run(t, map[string]string{
		"TEST_MULTICA_OMP_BINARY": "",
		"TEST_MULTICA_OMP_URL":    "http://example.invalid/releases/latest/download/omp-linux-musl-x64",
		"TEST_MULTICA_OMP_SHA256": publishCLISHA256(t, sandbox.ompPath),
	})
	if run.err == nil {
		t.Fatalf("publish-cli.sh accepted a latest omp URL:\n%s", run.stdout+run.stderr)
	}
	if !strings.Contains(run.stderr, "must pin a release version, not latest") {
		t.Fatalf("failure did not reject latest:\n%s", run.stderr)
	}
}

func TestPublishCLIPublishesOMPArtifactAfterVerifyingItsPinnedDigest(t *testing.T) {
	sandbox := newPublishCLISandbox(t)
	digest := publishCLISHA256(t, sandbox.ompPath)
	run := sandbox.run(t, map[string]string{
		"TEST_MULTICA_OMP_BINARY":  "",
		"TEST_MULTICA_OMP_URL":     "http://example.invalid/releases/v1.2.3/omp-linux-musl-x64",
		"TEST_MULTICA_OMP_SHA256":  strings.ToUpper(digest),
		"TEST_MULTICA_OMP_VERSION": "1.2.3",
	})
	if run.err != nil {
		t.Fatalf("publish-cli.sh failed with a verified pinned omp artifact: %v\n--- stdout ---\n%s\n--- stderr ---\n%s", run.err, run.stdout, run.stderr)
	}
	if !strings.Contains(run.stdout+run.stderr, "CLI omp current: 1.2.3 (generation 1") {
		t.Fatalf("omp line did not publish:\n%s", run.stdout+run.stderr)
	}
	if _, err := os.Stat(filepath.Join(sandbox.state, "omp-exec.log")); err != nil {
		t.Fatalf("omp binary was not verified on the host before publishing: %v", err)
	}
	candidate := publishCLIReadJSON(t, filepath.Join(sandbox.state, "candidate-omp.json")).(map[string]any)
	artifact := candidate["artifacts"].([]any)[0].(map[string]any)
	if artifact["url"] != "http://test-multica-cli-source.multica-test.svc/omp-1.2.3" {
		t.Fatalf("published omp artifact url = %v, want the CLI source URL", artifact["url"])
	}
	if artifact["sha256"] != digest {
		t.Fatalf("published omp artifact sha256 = %v, want %s", artifact["sha256"], digest)
	}
}
