package jobbuilder

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/attempt"
	"github.com/tsic404/foreman/internal/nodecache"
	"github.com/tsic404/foreman/internal/rsbxendpoint"
)

// The fixed foreman-job's paths. The render is one platform-published
// document: these names are not deployer placeholders (V2-C08).
const (
	fixedWorkDir          = "/run/foreman"
	fixedWorkspacesDir    = fixedWorkDir + "/workspaces"
	fixedWorkspacesVolume = "workspaces"
	fixedCredDir          = fixedWorkDir + "/cred"
	fixedCLIDir           = fixedWorkDir + "/clis"
	fixedHomeDir          = fixedWorkDir + "/home"
	fixedSpecFile         = fixedCredDir + "/" + attemptSpecKey
	fixedConfigDir        = fixedWorkDir + "/agent-config"
	// fixedOMPModelsFile is where the omp Agent resolves its model
	// registration from its own HOME. The daemon starts omp with HOME on this
	// Job's emptyDir, so the frozen projection has to be mounted at exactly
	// this path; omp exits before any model call when the file is absent.
	fixedOMPModelsFile  = fixedHomeDir + "/.omp/agent/models.yml"
	fixedStateDir       = fixedWorkDir + "/state"
	fixedStateFile      = fixedStateDir + "/attempt-state.json"
	fixedServiceAccount = "multica-omp"
	fixedRuntimeDir     = fixedWorkDir + "/runtime"
	fixedRuntimeBin     = fixedRuntimeDir + "/foreman-job"
	// fixedGitTreeDir is the Job's own git tree inside the runtime volume:
	// bin/git (the wrapper), bin/git.real, libexec/git-core and lib. The
	// pinned carrier image carries no git, so the render provides it and the
	// daemon's PATH resolves git here (V2-C31).
	fixedGitTreeDir = fixedRuntimeDir + "/git"
	// fixedRuntimeGitTree is where the runtime image installs that tree for
	// the init container to copy.
	fixedRuntimeGitTree = "/usr/local/lib/foreman-git"
	// fixedGitPathEnv is the daemon's PATH while a node cache is projected:
	// the wrapper's directory first, then the carrier image's own. The
	// carrier resolves a program by its absolute path, so these two entries
	// are what separates the daemon's fetch (local, node cache) from a
	// business command's git (carrier image, routed to the remote tree).
	fixedGitPathEnv   = fixedGitTreeDir + "/bin:/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin"
	fixedTLSDir       = fixedWorkDir + "/tls"
	fixedTLSServerDir = fixedTLSDir + "/ref"

	// fixedAttemptStateFloor is the attempt-state volume's budget. It is not a
	// record-only bound: the carrier keeps its sandbox and its verified
	// executable cache under the same root, and that cache snapshots every
	// program the session runs locally — the attempt's two artifacts. A limit
	// below the attempt's own download budget therefore evicts the Pod in the
	// middle of a live session, which is what a 64Mi limit did once sessions
	// started to open.
	fixedAttemptStateFloor = "2Gi"

	// fixedAttemptStateHeadroom is the part of the attempt-state budget that is
	// not the artifact snapshot: the sandbox mount, the session log and the
	// local records. It is an allowance, not a measurement.
	fixedAttemptStateHeadroom int64 = 512 << 20

	// fixedAttemptStateMaxCLIBudget is the largest download budget the
	// attempt-state volume can represent. The volume is the budget plus the
	// headroom, and a sum past the int64 range is not a size: it wraps to a
	// negative quantity that then falls back to the floor, so the largest
	// budgets would shrink the volume instead of raising it. A budget past
	// this point is refused rather than wrapped.
	fixedAttemptStateMaxCLIBudget int64 = math.MaxInt64 - fixedAttemptStateHeadroom
)

// fixedRuntimeScript copies the Foreman-owned Job supervisor (and any
// deployment adapters shipped beside it) into the shared emptyDir. The rsbx
// carrier itself carries neither the supervisor nor a CLI (V2-C08): the
// supervisor is Foreman's own code, not an artifact the carrier must embed.
// Its destination is fixedRuntimeDir, the path both containers mount the same
// "runtime" volume at; the agent entrypoint below is fixedRuntimeBin there.
//
// When the attempt projects a node cache domain, the same script installs the
// Job's own git tree and the attempt's domain record. The pinned carrier
// image carries no git, so without this step the daemon could not write the
// node cache at all (V2-C31); the record is the identity the node collector
// rechecks before it reclaims anything (V2-C07). It runs before either
// container starts, so a Pod that ever runs a session always left a record.
const fixedRuntimeScript = `set -eu
RUNTIME="${FOREMAN_RUNTIME_DIR:-` + fixedRuntimeDir + `}"
BIN="${FOREMAN_RUNTIME_IMAGE_BIN:-/usr/local/bin}"
GIT_TREE="${FOREMAN_RUNTIME_IMAGE_GIT:-` + fixedRuntimeGitTree + `}"
mkdir -p "$RUNTIME"
for name in foreman-job foreman-job-cli rsbx-remote foreman-job-register foreman-job-runner foreman-job-slots foreman-job-git; do
  if [ -x "$BIN/$name" ]; then cp "$BIN/$name" "$RUNTIME/$name"; fi
done
test -x "$RUNTIME/foreman-job"
if [ -n "${FOREMAN_DOMAIN_ROOT:-}" ]; then
  test -x "$RUNTIME/foreman-job-git"
  rm -rf "$RUNTIME/git"
  mkdir -p "$RUNTIME/git"
  cp -a "$GIT_TREE/." "$RUNTIME/git/"
  # The tree's programs name a sibling bin/git, and in this Pod that name is
  # the wrapper. A program that still names it would run the wrapper instead of
  # git.real, and the carrier carries no git to fall back to, so the tree's own
  # subcommands and transport helpers resolve inside the tree or not at all.
  for program in "$RUNTIME/git/libexec/git-core"/*; do
    if [ -L "$program" ] && [ "$(readlink "$program")" = "../../bin/git" ]; then
      ln -sfn ../../bin/git.real "$program"
    fi
  done
  test -x "$RUNTIME/git/libexec/git-core/git-index-pack"
  test -x "$RUNTIME/git/libexec/git-core/git-upload-pack"
  cp "$RUNTIME/foreman-job-git" "$RUNTIME/git/bin/git"
  chmod 0755 "$RUNTIME/git/bin/git" "$RUNTIME/git/bin/git.real"
  "$RUNTIME/foreman-job-git" record
fi
`

// renderFixed builds the fixed foreman-job. It is reached only when the claim
// froze an attempt binding, so every value here is the attempt's own: two CLI
// artifacts, one environment, one configuration projection. There is no
// deployer template, no second backend and no local execution fallback.
func (b *Builder) renderFixed(name, daemonID string, e TaskEntry) (*batchv1.Job, error) {
	var binding attempt.Binding
	decoder := json.NewDecoder(bytes.NewReader(e.FixedAttempt))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&binding); err != nil {
		return nil, fmt.Errorf("decode the fixed attempt binding: %w", err)
	}
	if err := binding.Validate(); err != nil {
		return nil, fmt.Errorf("fixed attempt binding: %w", err)
	}
	if err := bindingMatchesEntry(binding, e, daemonID); err != nil {
		return nil, err
	}
	arch, ok := platformArch(binding.Platform)
	if !ok {
		return nil, fmt.Errorf("the frozen client platform %q is not os/arch", binding.Platform)
	}
	if binding.Config.Revision > 0 {
		switch {
		case binding.Config.SecretName == "":
			return nil, errors.New("the selected Agent configuration names no projection Secret")
		case binding.Config.FileName == "":
			return nil, errors.New("the selected Agent configuration names no file")
		case binding.Config.SecretName != agentconfig.SecretNameForAttempt(binding.AttemptID):
			return nil, errors.New("the selected Agent configuration is not this attempt's projection Secret")
		}
	}
	// The Job must open the frozen endpoint, so an endpoint the carrier
	// cannot serve is refused here instead of producing a Pod that can only
	// fail at the session step.
	spec, err := b.fixedPodSpec(binding, arch)
	if err != nil {
		return nil, err
	}

	job := &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   b.cfg.JobNamespace,
			Labels:      b.identityLabels(e),
			Annotations: b.fixedAnnotations(daemonID, binding, e),
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            ptrInt32(0),
			Completions:             ptrInt32(1),
			Parallelism:             ptrInt32(1),
			TTLSecondsAfterFinished: ptrInt32(600),
			ActiveDeadlineSeconds:   ptrInt64(86400),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      b.fixedPodLabels(daemonID, e),
					Annotations: b.fixedAnnotations(daemonID, binding, e),
				},
				Spec: spec,
			},
		},
	}
	return job, nil
}

func bindingMatchesEntry(binding attempt.Binding, e TaskEntry, daemonID string) error {
	for field, pair := range map[string][2]string{
		"task id":          {binding.TaskID, e.TaskID},
		"workspace id":     {binding.WorkspaceID, e.WorkspaceID},
		"agent id":         {binding.AgentID, e.AgentID},
		"daemon id":        {binding.DaemonID, daemonID},
		"job runtime id":   {binding.JobRuntimeID, e.JobRuntimeID},
		"environment id":   {binding.EnvironmentID, e.EnvironmentID},
		"environment slot": {binding.SlotID, e.EnvironmentSlotID},
	} {
		if pair[0] != pair[1] {
			return fmt.Errorf("fixed attempt %s %q does not match the claim's %q", field, pair[0], pair[1])
		}
	}
	return nil
}

func (b *Builder) fixedAnnotations(daemonID string, binding attempt.Binding, e TaskEntry) map[string]string {
	annotations := b.identityAnnotations(daemonID, e)
	annotations[annoEnvironmentID] = binding.EnvironmentID
	annotations[annoSlotID] = binding.SlotID
	if binding.EnvironmentGen != "" {
		annotations[annoEnvironmentGen] = binding.EnvironmentGen
	}
	if binding.SessionID != "" {
		annotations[annoSessionID] = binding.SessionID
	}
	return annotations
}

func (b *Builder) fixedPodLabels(daemonID string, e TaskEntry) map[string]string {
	labels := map[string]string{
		labelAppName:     jobAppName,
		labelTaskID:      e.TaskID,
		labelDaemonID:    daemonID,
		labelWorkspaceID: e.WorkspaceID,
	}
	if e.SourceID != "" {
		labels[labelSourceID] = e.SourceID
	}
	return labels
}

func (b *Builder) fixedPodSpec(binding attempt.Binding, arch string) (corev1.PodSpec, error) {
	endpoint, err := rsbxendpoint.Parse(binding.Endpoint)
	if err != nil {
		return corev1.PodSpec{}, fmt.Errorf("the frozen endpoint is not a carrier transport: %w", err)
	}
	nodeCacheDir, err := fixedNodeCacheDir(binding)
	if err != nil {
		return corev1.PodSpec{}, err
	}
	if nodeCacheDir != "" && endpoint.Transport == rsbxendpoint.TransportUnix && pathsOverlap(nodeCacheDir, endpoint.Socket) {
		return corev1.PodSpec{}, fmt.Errorf("the projected node cache root %q overlaps the frozen socket %q: the attempt could replace the socket it connects to",
			nodeCacheDir, endpoint.Socket)
	}
	attemptState, err := fixedAttemptStateBudget(binding)
	if err != nil {
		return corev1.PodSpec{}, err
	}
	volumes := []corev1.Volume{
		{
			Name: "cred",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  CredentialSecretName(binding.DaemonID),
					DefaultMode: ptrInt32(0o400),
				},
			},
		},
		{Name: "clis", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: ptrQuantity("1Gi")}}},
		{Name: "home", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: ptrQuantity("512Mi")}}},
		{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: ptrQuantity("2Gi")}}},
		{Name: "attempt-state", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: attemptState}}},
		{Name: "runtime", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: ptrQuantity("256Mi")}}},
		// The carrier client mounts its sandbox with FUSE; without the device
		// the session cannot start at all.
		{Name: "fuse", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/dev/fuse", Type: hostPathType(corev1.HostPathCharDev)}}},
	}
	mounts := []corev1.VolumeMount{
		{Name: "cred", MountPath: fixedCredDir, ReadOnly: true},
		{Name: "clis", MountPath: fixedCLIDir},
		{Name: "home", MountPath: fixedHomeDir},
		{Name: "tmp", MountPath: "/tmp"},
		{Name: "attempt-state", MountPath: fixedStateDir},
		{Name: "runtime", MountPath: fixedRuntimeDir},
		{Name: "fuse", MountPath: "/dev/fuse"},
	}
	// The node's own authorized state root, projected for one cache partition
	// (ADR-065 option A, V2-C31): the mount is the domain's own subtree under
	// <node root>/workspaces, keyed by the stable environment, server and
	// workspace identities, so two domains never share a writable neighbour.
	// The repo cache and this attempt's worktree both sit inside the tree the
	// node collector reclaims by TTL and size cap, so a cross-attempt cache is
	// neither an orphan nor Job-local. This is a separate authorization from
	// the binding's registered remote environment state root; the remote root
	// is never projected here. A binding frozen before this projection existed
	// names no root and keeps the pre-upgrade layout.
	if nodeCacheDir != "" {
		volumes = append(volumes, corev1.Volume{
			Name: fixedWorkspacesVolume,
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
				Path: nodeCacheDir,
				Type: hostPathType(corev1.HostPathDirectoryOrCreate),
			}},
		})
		mounts = append(mounts, corev1.VolumeMount{Name: fixedWorkspacesVolume, MountPath: fixedWorkspacesDir})
	}

	// The init step installs the runtime image's contents into the volume the
	// session runs from. A projected domain is also written by it: the git
	// tree and the domain record both live on the node hostPath, and the
	// record must exist before any session can be judged reclaimable
	// (V2-C07).
	initMounts := []corev1.VolumeMount{{Name: "runtime", MountPath: fixedRuntimeDir}}
	var initEnv []corev1.EnvVar
	if nodeCacheDir != "" {
		initMounts = append(initMounts, corev1.VolumeMount{Name: fixedWorkspacesVolume, MountPath: fixedWorkspacesDir})
		initEnv = []corev1.EnvVar{
			{Name: "FOREMAN_DOMAIN_ROOT", Value: fixedWorkspacesDir},
			// The mount path is not the partition name, so the name travels
			// beside it; the record writer validates the record against it.
			{Name: "FOREMAN_DOMAIN_NAME", Value: nodecache.DomainKey(binding.EnvironmentID, binding.SourceID, binding.WorkspaceID)},
			{Name: "FOREMAN_DOMAIN_ENVIRONMENT_ID", Value: binding.EnvironmentID},
			{Name: "FOREMAN_DOMAIN_SERVER_ID", Value: binding.SourceID},
			{Name: "FOREMAN_DOMAIN_WORKSPACE_ID", Value: binding.WorkspaceID},
			{Name: "FOREMAN_DOMAIN_GENERATION", Value: binding.EnvironmentGen},
			{Name: "FOREMAN_DOMAIN_OWNER_ATTEMPT", Value: binding.AttemptID},
			// The identity the deployment gave this Job. The node's effective
			// record lists which identities may use the root; the collector
			// keeps every object whose record names another one (V2-C31).
			{Name: "FOREMAN_JOB_IDENTITY", Value: fixedServiceAccount},
		}
	}
	env := []corev1.EnvVar{
		{Name: "MULTICA_SERVER_URL", Value: b.cfg.JobServerURL()},
		{Name: "MULTICA_DAEMON_ID", ValueFrom: envFieldRef("metadata.labels['" + labelDaemonID + "']")},
		{Name: "MULTICA_DAEMON_MAX_CONCURRENT_TASKS", Value: "1"},
		{Name: "FOREMAN_JOB_SPEC_FILE", Value: fixedSpecFile},
		{Name: "FOREMAN_JOB_STORE_FILE", Value: fixedStateFile},
		{Name: "FOREMAN_JOB_CLI_DIR", Value: fixedCLIDir},
		{Name: "FOREMAN_JOB_PROXY_URL", Value: binding.ProxyURL},
		{Name: "FOREMAN_JOB_TOKEN_FILE", Value: path.Join(fixedCredDir, configFileKey)},
		{Name: "FOREMAN_JOB_CLI_BUDGET_BYTES", Value: strconv.FormatInt(fixedCLIBudget(binding), 10)},
		{Name: "FOREMAN_JOB_CLI_HELPER", Value: fixedRuntimeDir + "/foreman-job-cli"},
		{Name: "FOREMAN_JOB_RSBX_HELPER", Value: fixedRuntimeDir + "/rsbx-remote"},
		{Name: "FOREMAN_JOB_REGISTER_HELPER", Value: fixedRuntimeDir + "/foreman-job-register"},
		{Name: "FOREMAN_JOB_RUNNER_HELPER", Value: fixedRuntimeDir + "/foreman-job-runner"},
		{Name: "FOREMAN_JOB_SLOT_HELPER", Value: fixedRuntimeDir + "/foreman-job-slots"},
		// The daemon names its own device: without it a registration carries
		// no node identity, which the upstream records as an unnamed device.
		{Name: "MULTICA_DAEMON_DEVICE_NAME", ValueFrom: envFieldRef("spec.nodeName")},
		{Name: "MULTICA_DAEMON_AUTO_UPDATE", Value: "false"},
		{Name: "MULTICA_DAEMON_AUTO_RELOAD", Value: "false"},
		{Name: "HOME", Value: fixedHomeDir},
		{Name: "TMPDIR", Value: "/tmp"},
		{Name: "TMP", Value: "/tmp"},
		{Name: "TEMP", Value: "/tmp"},
	}
	if nodeCacheDir != "" {
		// The daemon's repository cache root: its workspaces tree, projected
		// from the node's own authorized root, so the shared bare-repo cache a
		// second attempt reuses falls inside the collector's reclamation
		// boundary (ADR-065 option A, V2-C31) and is addressable across
		// attempts on one node.
		//
		// PATH names the Job's git wrapper first. The daemon resolves "git"
		// from PATH for its fetch and worktree calls, and the wrapper runs the
		// node-side git under the domain's writer mutex; a business command's
		// git resolves to the carrier image's own path through the rest of
		// PATH, which the wrapper sends back to the remote tree (V2-C10).
		//
		// The upstream daemon's own repo eviction and maintenance run on its
		// schedule under no node cache lock, so they are turned off here: a
		// shared bare repo is reclaimed only by the node collector, in the
		// lock, under the domain record (V2-C07).
		env = append(env,
			corev1.EnvVar{Name: "MULTICA_WORKSPACES_ROOT", Value: fixedWorkspacesDir},
			corev1.EnvVar{Name: "PATH", Value: fixedGitPathEnv},
			corev1.EnvVar{Name: "FOREMAN_JOB_GIT_PATH", Value: fixedGitTreeDir + "/bin/git"},
			corev1.EnvVar{Name: "FOREMAN_JOB_GIT_TREE", Value: fixedGitTreeDir},
			corev1.EnvVar{Name: "FOREMAN_JOB_GIT_REAL", Value: fixedGitTreeDir + "/bin/git.real"},
			corev1.EnvVar{Name: "FOREMAN_JOB_GIT_REMOTE", Value: "/usr/bin/git"},
			corev1.EnvVar{Name: "FOREMAN_JOB_GIT_EXEC_PATH", Value: fixedGitTreeDir + "/libexec/git-core"},
			corev1.EnvVar{Name: "FOREMAN_JOB_GIT_LIBDIR", Value: fixedGitTreeDir + "/lib"},
			corev1.EnvVar{Name: "FOREMAN_JOB_GIT_DAEMON_COMM", Value: "foreman-job"},
			corev1.EnvVar{Name: "MULTICA_GC_REPO_TTL", Value: "0"},
			corev1.EnvVar{Name: "MULTICA_GC_REPO_MAINTENANCE_ENABLED", Value: "false"},
		)
	}
	if binding.Config.Revision > 0 {
		volumes = append(volumes, corev1.Volume{
			Name: "agent-config",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: binding.Config.SecretName,
					Items: []corev1.KeyToPath{{
						Key:  binding.Config.FileName,
						Path: binding.Config.FileName,
					}},
					DefaultMode: ptrInt32(0o400),
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{Name: "agent-config", MountPath: fixedConfigDir, ReadOnly: true})
		// The projection is the selected Agent's own configuration, and for
		// omp that configuration is its model registration. omp reads it from
		// $HOME/.omp/agent/models.yml and exits before any model call when the
		// file is absent, so the frozen Secret key is mounted at that exact
		// path: the file is the attempt's revision, read-only, and needs no
		// startup copy that a second writer could race. The directory mount
		// above stays for every other consumer of the same projection.
		if agent, ok := binding.Agent(); ok && agent.Backend == "omp" {
			mounts = append(mounts, corev1.VolumeMount{
				Name: "agent-config", MountPath: fixedOMPModelsFile,
				SubPath: binding.Config.FileName, ReadOnly: true,
			})
		}
		env = append(env, corev1.EnvVar{
			Name:  "FOREMAN_JOB_AGENT_CONFIG",
			Value: path.Join(fixedConfigDir, binding.Config.FileName),
		})
	}
	switch endpoint.Transport {
	case rsbxendpoint.TransportUnix:
		// A unix socket is node-local: project exactly that socket, mounted at
		// its own path so the frozen endpoint names the same socket inside the
		// Pod. Projecting the parent directory would carry every neighbour in
		// with it — a read-only mount still permits connect(), so a runtime
		// socket that shares the directory would reach the privileged
		// container (V2-C30).
		socket := endpoint.Socket
		if socket == "" || socket == "/" {
			return corev1.PodSpec{}, fmt.Errorf("the frozen socket %q names no socket file", endpoint.Socket)
		}
		if containerRuntimeSockets[filepath.Base(socket)] {
			return corev1.PodSpec{}, fmt.Errorf("the frozen socket %q is a container runtime socket, which no attempt may project", socket)
		}
		volumes = append(volumes, corev1.Volume{
			Name: "rsbxd-socket",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: socket,
					Type: hostPathType(corev1.HostPathSocket),
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: "rsbxd-socket", MountPath: socket, ReadOnly: true,
		})
	case rsbxendpoint.TransportTLS:
		// The authenticated network channel needs this environment's projected
		// material: trust anchor, client certificate and private key. Only the
		// selected environment's material is mounted, read-only, under the
		// reference the adapter already resolves.
		ref := path.Join(fixedTLSDir, binding.TLSRef)
		if !strings.HasPrefix(ref, fixedTLSServerDir+"/") {
			return corev1.PodSpec{}, fmt.Errorf("the frozen TLS reference %q does not name a projected material directory", binding.TLSRef)
		}
		volumes = append(volumes, corev1.Volume{
			Name: "env-tls",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  EnvironmentTLSSecretName(binding.EnvironmentID),
					DefaultMode: ptrInt32(0o400),
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: "env-tls", MountPath: ref, ReadOnly: true,
		})
		env = append(env, corev1.EnvVar{Name: "FOREMAN_JOB_TLS_DIR", Value: fixedTLSDir})
	}

	// The supervisor image is a frozen input when the binding projects the
	// node cache (V2-C08): a rollback that repoints the deployment cannot hand
	// this attempt to an older supervisor. A pre-upgrade binding names none
	// and keeps the deployment's image.
	runtimeImage := strings.TrimSpace(binding.RuntimeImage)
	if runtimeImage == "" {
		runtimeImage = b.cfg.JobRuntimeImage
	}
	if strings.TrimSpace(runtimeImage) == "" {
		runtimeImage = DefaultJobRuntimeImage
	}

	return corev1.PodSpec{
		RestartPolicy:                 corev1.RestartPolicyNever,
		TerminationGracePeriodSeconds: ptrInt64(30),
		ServiceAccountName:            fixedServiceAccount,
		AutomountServiceAccountToken:  ptrBool(false),
		SecurityContext: &corev1.PodSecurityContext{
			FSGroup:        ptrInt64(1000),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "registry-tsic"}},
		NodeSelector:     map[string]string{"kubernetes.io/os": "linux", "kubernetes.io/arch": arch},
		Tolerations: []corev1.Toleration{
			{Key: "unreachable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
			{Key: "maybe_unreachable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
		},
		InitContainers: []corev1.Container{{
			Name:            "job-runtime",
			Image:           runtimeImage,
			ImagePullPolicy: fixedRuntimePullPolicy(runtimeImage),
			Command:         []string{"/bin/sh", "-ec"},
			Args:            []string{fixedRuntimeScript},
			VolumeMounts:    initMounts,
			Env:             initEnv,
			SecurityContext: &corev1.SecurityContext{
				// The init step publishes content into a hostPath the kubelet
				// creates as root: the runtime volume it fills, and, when a
				// node cache is projected, the attempt's domain (the git tree
				// and the domain record). The session container runs as UID 0
				// for the same reason, so a non-root init container would make
				// the projection unusable instead of safer.
				RunAsUser:                ptrInt64(0),
				RunAsNonRoot:             ptrBool(false),
				AllowPrivilegeEscalation: ptrBool(false),
				ReadOnlyRootFilesystem:   ptrBool(true),
				Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("20m"),
					corev1.ResourceMemory: resource.MustParse("32Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("500m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
			},
		}},
		Containers: []corev1.Container{{
			Name:            "agent",
			Image:           binding.Image + "@" + binding.ImageDigest,
			ImagePullPolicy: corev1.PullIfNotPresent,
			WorkingDir:      "/",
			Command:         []string{fixedRuntimeBin},
			Env:             env,
			VolumeMounts:    mounts,
			SecurityContext: &corev1.SecurityContext{
				// The carrier client owns the sandbox boundary: it mounts the
				// FUSE view and enables the device the kernel requires. The
				// privilege therefore stays with the sandbox client, while the
				// business commands it starts execute on the remote host.
				RunAsUser:                ptrInt64(0),
				RunAsNonRoot:             ptrBool(false),
				AllowPrivilegeEscalation: ptrBool(true),
				Privileged:               ptrBool(true),
				ReadOnlyRootFilesystem:   ptrBool(false),
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("2Gi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
			},
		}},
		Volumes: volumes,
	}, nil
}

// containerRuntimeSockets are the socket names a container runtime listens
// on. A privileged sandbox client sharing one of them would reach the node's
// runtime through a socket connect, so an endpoint naming one is refused
// before a Pod exists rather than projected.
var containerRuntimeSockets = map[string]bool{
	"containerd.sock": true,
	"crio.sock":       true,
	"docker.sock":     true,
	"podman.sock":     true,
}

// EnvironmentTLSSecretName is the Secret one environment's projected TLS
// material lives in. The deployer creates it beside the registration; the
// reference render mounts only the selected environment's Secret.
func EnvironmentTLSSecretName(environmentID string) string {
	return "foreman-env-tls-" + environmentID
}

func hostPathType(value corev1.HostPathType) *corev1.HostPathType { return &value }

// fixedCLIBudget is the frozen attempt budget, with the contract default for a
// hand-built binding that left it unset.
func fixedCLIBudget(binding attempt.Binding) int64 {
	if binding.CLIBudgetBytes > 0 {
		return binding.CLIBudgetBytes
	}
	return attempt.DefaultCLIBudgetBytes
}

// fixedAttemptStateBudget sizes the attempt-state volume for the live session
// that writes into it. The carrier snapshots every locally allowed program into
// its cache, so the volume must hold a second copy of the attempt's two
// artifacts — bounded by the attempt's own download budget — plus the sandbox,
// the session log and the local records. A deployment that raises the download
// budget raises this volume with it instead of evicting its own Job.
func fixedAttemptStateBudget(binding attempt.Binding) (*resource.Quantity, error) {
	budget := fixedCLIBudget(binding)
	if budget > fixedAttemptStateMaxCLIBudget {
		return nil, fmt.Errorf("the attempt download budget %d leaves no representable attempt-state volume: the largest budget is %d bytes",
			budget, fixedAttemptStateMaxCLIBudget)
	}
	need := resource.NewQuantity(budget+fixedAttemptStateHeadroom, resource.BinarySI)
	floor := resource.MustParse(fixedAttemptStateFloor)
	if need.Cmp(floor) < 0 {
		return &floor, nil
	}
	return need, nil
}

// fixedNodeCacheDir is the node directory one fixed attempt projects: the
// node state root frozen with the binding (V2-C08) plus this attempt's domain
// partition (V2-C31). The root is read from the binding, never from the
// rendering instance's current configuration, so a persisted attempt keeps
// its projection when another instance or a relocated deployment re-renders
// it; only a new attempt takes a new root.
//
// An empty root is a binding frozen before the projection existed (V2-C08: a
// frozen input is never backfilled from the rendering instance). It renders the
// pre-upgrade layout, which keeps the cache in the Pod's own volumes.
func fixedNodeCacheDir(binding attempt.Binding) (string, error) {
	root := strings.TrimSpace(binding.NodeStateRoot)
	if root == "" {
		return "", nil
	}
	if !path.IsAbs(root) || root != path.Clean(root) || root == "/" {
		return "", fmt.Errorf("the frozen node state root %q must be a clean absolute path without a trailing slash or dot segments", root)
	}
	return path.Join(root, nodecache.WorkspacesSegment,
		nodecache.DomainKey(binding.EnvironmentID, binding.SourceID, binding.WorkspaceID)), nil
}

// pathsOverlap reports whether one projected path is the other or lives under
// it. A string comparison is not enough on either side: the same name on two
// hosts is two filesystems, but a socket inside the writable cache tree is one
// actual overlap and must be refused.
func pathsOverlap(a, b string) bool {
	for _, pair := range [][2]string{{a, b}, {b, a}} {
		rel, err := filepath.Rel(pair[0], pair[1])
		if err != nil {
			continue
		}
		if rel == "." {
			return true
		}
		if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

// fixedRuntimePullPolicy keeps the Job supervisor and the frozen spec in one
// release. A movable tag may already be cached on the node from an earlier
// release, and an older supervisor rejects a spec it does not know; a tag is
// therefore pulled on every start. A digest-pinned reference is immutable and
// stays IfNotPresent.
func fixedRuntimePullPolicy(image string) corev1.PullPolicy {
	if strings.Contains(image, "@") {
		return corev1.PullIfNotPresent
	}
	return corev1.PullAlways
}

// platformArch extracts the arch from an os/arch platform.
func platformArch(platform string) (string, bool) {
	parts := strings.Split(platform, "/")
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return "", false
	}
	return parts[1], true
}

func ptrInt32(value int32) *int32 { return &value }
func ptrInt64(value int64) *int64 { return &value }
func ptrBool(value bool) *bool    { return &value }
func ptrQuantity(value string) *resource.Quantity {
	quantity := resource.MustParse(value)
	return &quantity
}
