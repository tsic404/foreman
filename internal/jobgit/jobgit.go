// Package jobgit is the git entry point a fixed-render Job puts on the
// daemon's PATH. It answers the two questions V2-C31 leaves to the Job: where
// the daemon's fetch and worktree writes land, and who may write at the same
// time.
//
// The decision is made from the call, not from the caller. The upstream daemon
// runs as `multica daemon start --foreground` and execs git itself, and an
// Agent's business command runs under a shell; both can be the parent of the
// same executable. What separates them is the object they address: a call that
// names a path inside the projected node cache is the daemon maintaining the
// shared bare repo or a worktree, and every other call is a business command
// that belongs to the selected remote tree (V2-C10).
package jobgit

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/tsic404/foreman/internal/nodecache"
)

const (
	// EnvDomainRoot is the projected node cache domain in the Pod. It is the
	// daemon's own workspaces root and the boundary every call is judged
	// against.
	EnvDomainRoot = "MULTICA_WORKSPACES_ROOT"
	// EnvDomainName is the domain's partition key (V2-C31). The record writer
	// needs it because the Pod mounts the domain at a fixed path, so the
	// directory's base name is not the partition.
	EnvDomainName = "FOREMAN_DOMAIN_NAME"
	// EnvRealGit is the node-side git this wrapper runs for the daemon.
	EnvRealGit = "FOREMAN_JOB_GIT_REAL"
	// EnvRemoteGit is the carrier image's git. It is deliberately not on the
	// local program list, so the carrier routes it to the selected remote
	// tree.
	EnvRemoteGit = "FOREMAN_JOB_GIT_REMOTE"
	// EnvExecPath is git's exec-path inside the shipped tree. Subcommands
	// (git-remote-https and friends) are separate executables and must resolve
	// inside the same local tree.
	EnvExecPath = "FOREMAN_JOB_GIT_EXEC_PATH"
	// EnvLibDir is the shipped tree's library directory, for the carrier's
	// musl runtime.
	EnvLibDir = "FOREMAN_JOB_GIT_LIBDIR"

	DefaultRealGit   = "/usr/bin/git"
	DefaultRemoteGit = "/usr/bin/git"
)

// Router runs one git call. Exec replaces the process (a non-clone call);
// RunChild starts git and waits (a clone, which must be published atomically).
// Both are seams for tests.
type Router struct {
	DomainRoot string
	RealGit    string
	RemoteGit  string
	ExecPath   string
	LibDir     string

	// Cwd is the working directory the call addresses. Empty means the
	// process's own.
	Cwd func() (string, error)
	// Exec replaces this process with argv. A nil value uses syscall.Exec.
	Exec func(path string, argv, env []string) error
	// RunChild runs argv to completion. A nil value uses exec.Command.
	RunChild func(path string, argv, env []string) error
	// OpenLock opens the domain writer lock without O_CLOEXEC so the exec'd
	// git keeps it.
	OpenLock func(path string) (int, error)
}

// FromEnv builds the production router from the rendered Pod environment.
func FromEnv(getenv func(string) string) Router {
	if getenv == nil {
		getenv = os.Getenv
	}
	real := strings.TrimSpace(getenv(EnvRealGit))
	if real == "" {
		real = DefaultRealGit
	}
	remote := strings.TrimSpace(getenv(EnvRemoteGit))
	if remote == "" {
		remote = DefaultRemoteGit
	}
	return Router{
		DomainRoot: strings.TrimSpace(getenv(EnvDomainRoot)),
		RealGit:    real,
		RemoteGit:  remote,
		ExecPath:   strings.TrimSpace(getenv(EnvExecPath)),
		LibDir:     strings.TrimSpace(getenv(EnvLibDir)),
	}
}

// Run executes one git call.
func (r Router) Run(args []string) error {
	if r.DomainRoot == "" {
		// Pre-upgrade layout: no node cache, no routing decision.
		return r.exec(r.real(), args, r.baseEnv())
	}
	target, targeted := r.repositoryTarget(args)
	if !targeted || !r.under(target) {
		return r.exec(r.remote(), args, withoutNodeGitEnv(os.Environ()))
	}
	if isClone(args) {
		return r.cloneUnderLock(args, target)
	}
	fd, err := r.openLock(filepath.Join(r.DomainRoot, nodecache.WriteLockFile))
	if err != nil {
		return fmt.Errorf("open the node cache writer lock: %w", err)
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		return fmt.Errorf("lock the node cache writer mutex: %w", err)
	}
	// The snapshot is refreshed after every successful write, so a fetch, a new
	// ref or a worktree registration reaches the recovery copy. A snapshot
	// taken once at publication would restore a stale repository.
	// A node-side call runs as a child, never as an exec: replacing this
	// process would lose the refresh below, and the recovery copy must follow
	// every write.
	err = r.runChild(r.real(), args, r.nodeEnv())
	if err == nil && validBareRepo(target) {
		r.syncSnapshotBestEffort(target)
		r.retargetCreatedWorktree(args)
	}
	return err
}

// gitArgs is one parsed git command line. Only the fields the routing rule
// needs are kept: the subcommand, its positional arguments, the explicit
// repository and the directory after every -C.
type gitArgs struct {
	Command    string
	Positional []string
	GitDir     string
	Base       string
}

// valueOptions are the options that consume the following argument. `-c` is the
// one that matters most: the daemon adds `-c <key>=<value>` for an extra CA, and
// treating the value as the subcommand would make a real clone look like an
// unrelated command.
var valueOptions = map[string]bool{
	"-c": true, "--config": true, "-C": true, "--git-dir": true, "--work-tree": true,
	"--namespace": true, "--super-prefix": true, "--exec-path": true, "--separate-git-dir": true,
	"--upload-pack": true, "--receive-pack": true, "-b": true, "--branch": true, "-o": true,
	"--origin": true, "--depth": true, "--reference": true, "--filter": true, "--jobs": true,
	"--shallow-since": true, "--shallow-exclude": true, "--template": true, "--server-option": true,
}

// parseGitArgs walks a command line once. Options that take a value consume it,
// so an option value can never be mistaken for the subcommand, and a positional
// named "clone" is an operand of whatever subcommand precedes it.
func parseGitArgs(args []string, base string) gitArgs {
	parsed := gitArgs{Base: base}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--":
			parsed.Positional = append(parsed.Positional, args[i+1:]...)
			i = len(args)
		case valueOptions[arg]:
			if i+1 >= len(args) {
				break
			}
			value := args[i+1]
			switch arg {
			case "-C":
				parsed.Base = resolvePath(parsed.Base, value)
			case "--git-dir":
				parsed.GitDir = value
			}
			i++
		case strings.HasPrefix(arg, "--git-dir="):
			parsed.GitDir = strings.TrimPrefix(arg, "--git-dir=")
		case strings.HasPrefix(arg, "-C") && len(arg) > 2:
			parsed.Base = resolvePath(parsed.Base, arg[2:])
		case strings.HasPrefix(arg, "-"):
			// A flag that neither takes a value nor names the repository.
		default:
			if parsed.Command == "" {
				parsed.Command = arg
				continue
			}
			parsed.Positional = append(parsed.Positional, arg)
		}
	}
	if parsed.GitDir != "" {
		parsed.GitDir = resolvePath(parsed.Base, parsed.GitDir)
	}
	return parsed
}

// repositoryTarget returns the repository one call addresses, resolved to an
// absolute path. Git decides the repository from `--git-dir` (which wins), then
// from the directory after all `-C` options, and for `clone`/`init` from the
// destination. Ordinary operands — file paths, revision ranges, remote URLs —
// never name the repository, and a path that only happens to be under the node
// cache must not make a business call local.
func (r Router) repositoryTarget(args []string) (string, bool) {
	parsed := parseGitArgs(args, r.cwdOrDot())
	if parsed.GitDir != "" {
		return parsed.GitDir, true
	}
	if parsed.Base == "" {
		return "", false
	}
	switch parsed.Command {
	case "clone", "init":
		if len(parsed.Positional) == 0 {
			return parsed.Base, true
		}
		return resolvePath(parsed.Base, parsed.Positional[len(parsed.Positional)-1]), true
	}
	return parsed.Base, true
}

func resolvePath(base, p string) string {
	if p == "" {
		return ""
	}
	if filepath.IsAbs(p) {
		return filepath.Clean(p)
	}
	if base == "" {
		return filepath.Clean(p)
	}
	return filepath.Clean(filepath.Join(base, p))
}

// isClone reports whether the call creates a repository. Only the subcommand
// counts: an operand with the same name is not a clone.
func isClone(args []string) bool {
	return parseGitArgs(args, "").Command == "clone"
}

// cloneUnderLock serializes the cold-cache decision, the clone and its
// publication across Pods. The upstream daemon decides clone-versus-fetch
// outside this process, so a second Pod can find the repo missing at the same
// moment and clone over it. Holding the domain writer mutex from the existence
// check to the atomic rename makes the first published bare repo win and turns
// the second attempt into a fetch of it; a failed clone only ever removes its
// own temporary tree.
func (r Router) cloneUnderLock(args []string, dest string) error {
	fd, err := r.openLock(filepath.Join(r.DomainRoot, nodecache.WriteLockFile))
	if err != nil {
		return fmt.Errorf("open the node cache writer lock: %w", err)
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		return fmt.Errorf("lock the node cache writer mutex: %w", err)
	}
	if validBareRepo(dest) {
		// Another Pod published the bare repo while this one was deciding to
		// clone. Sync it instead of replacing the object a sibling owns, and
		// never report a compensation failure as the clone's: the daemon
		// deletes the destination when its clone fails, which would destroy
		// the repository the sibling just published.
		if err := r.runChild(r.real(), []string{"--git-dir=" + dest, "fetch", "--prune"}, r.nodeEnv()); err == nil {
			// The fetch moved refs in the published repo; the copy must follow,
			// or a restore would return the state before the compensation.
			r.syncSnapshotBestEffort(dest)
		}
		return nil
	}
	if r.restorePublished(dest) {
		return nil
	}
	tmp := dest + ".tmp-" + uniqueSuffix()
	rewritten := rewriteCloneDestination(args, dest, tmp)
	if err := r.runChild(r.real(), rewritten, r.nodeEnv()); err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		if validBareRepo(dest) {
			// Lost a publication race that started before this lock existed.
			_ = os.RemoveAll(tmp)
			return nil
		}
		_ = os.RemoveAll(tmp)
		return fmt.Errorf("publish the bare repo %q: %w", dest, err)
	}
	if err := r.snapshotPublished(dest); err != nil {
		// The repository is published; the snapshot is the recovery copy. A
		// failure is reported, never silent, but it does not fail the caller's
		// clone.
		fmt.Fprintf(os.Stderr, "foreman-job-git: %v\n", err)
	}
	return nil
}

// publishedObject is the hardlink snapshot a published repo keeps inside the
// domain. The upstream daemon removes the clone destination on its own error
// paths, outside any lock this process can take; a snapshot keeps the object
// (hard links, so pack files are shared) even when that path is removed, and
// the next cold-cache call restores it instead of cloning again. The collector
// removes the entry with the repository, so an evicted object is not restored.
func (r Router) snapshotPublished(dest string) error {
	store, ok := nodecache.StorePath(r.DomainRoot, dest)
	if !ok {
		return fmt.Errorf("the published repo %q is not under the domain", dest)
	}
	if err := r.authorizeStore(store); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(store), 0o755); err != nil {
		return fmt.Errorf("create the snapshot directory: %w", err)
	}
	if err := syncTree(dest, store); err != nil {
		return fmt.Errorf("snapshot the published repo: %w", err)
	}
	return nil
}

// retargetCreatedWorktree points a worktree this wrapper just created at the
// domain's durable copy instead of the clone destination. The upstream daemon
// removes the destination on its own error paths, outside any lock this process
// can take; a worktree linked to the copy keeps working through that removal,
// and the copy is the same object by hard links.
func (r Router) retargetCreatedWorktree(args []string) {
	parsed := parseGitArgs(args, r.cwdOrDot())
	if parsed.Command != "worktree" || len(parsed.Positional) < 2 || parsed.Positional[0] != "add" {
		return
	}
	worktree := resolvePath(parsed.Base, parsed.Positional[len(parsed.Positional)-1])
	gitFile := filepath.Join(worktree, ".git")
	raw, err := os.ReadFile(gitFile)
	if err != nil {
		return
	}
	line := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(line, "gitdir: ") {
		return
	}
	entry := strings.TrimSpace(strings.TrimPrefix(line, "gitdir: "))
	marker := string(filepath.Separator) + "worktrees" + string(filepath.Separator)
	idx := strings.LastIndex(entry, marker)
	if idx < 0 {
		return
	}
	repo := entry[:idx]
	if !r.under(repo) {
		return
	}
	store, ok := nodecache.StorePath(r.DomainRoot, repo)
	if !ok || !validBareRepo(store) {
		return
	}
	name := entry[idx+len(marker):]
	if name == "" {
		return
	}
	storeEntry := filepath.Join(store, "worktrees", name)
	if _, err := os.Stat(storeEntry); err != nil {
		return
	}
	if err := os.WriteFile(gitFile, []byte("gitdir: "+storeEntry+"\n"), 0o644); err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(storeEntry, "gitdir"), []byte(gitFile+"\n"), 0o644)
}

// syncSnapshotBestEffort refreshes the recovery copy after a successful write.
// It runs inside the writer lock the call already holds; a failure is reported
// and never fails the caller's git.
func (r Router) syncSnapshotBestEffort(repo string) {
	if err := r.snapshotPublished(repo); err != nil {
		fmt.Fprintf(os.Stderr, "foreman-job-git: %v\n", err)
	}
	r.publishOwnership(repo)
}

// publishOwnership records the object's instance identity, relative path, the
// domain record's generation and owner, the projection witness and a new use
// revision. A rebuilt object at the same path has a different instance, so the
// collector will not accept the old record for it. It runs under the writer
// mutex the call holds, before another attempt can reach the object.
func (r Router) publishOwnership(repo string) {
	domain := r.DomainRoot
	record, err := readDomainRecordFile(filepath.Join(domain, nodecache.RecordFile))
	if err != nil {
		return
	}
	rel, err := filepath.Rel(domain, repo)
	if err != nil {
		return
	}
	info, err := os.Lstat(repo)
	if err != nil {
		return
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return
	}
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		owners = nodecache.Owners{Schema: nodecache.OwnerSchema}
	}
	next := nodecache.Owner{
		Instance:   fmt.Sprintf("%d:%d", stat.Dev, stat.Ino),
		Type:       "bare",
		Path:       filepath.ToSlash(rel),
		Generation: record.EnvironmentGeneration,
		Owner:      record.OwnerAttempt,
		Witness:    ownershipWitness(),
		LastUsed:   time.Now().Unix(),
	}
	replaced := false
	for i, object := range owners.Objects {
		if object.Type == "bare" && object.Path == next.Path {
			next.UseRevision = object.UseRevision + 1
			owners.Objects[i] = next
			replaced = true
			break
		}
	}
	if !replaced {
		next.UseRevision = 1
		owners.Objects = append(owners.Objects, next)
	}
	_ = nodecache.WriteOwners(domain, owners)
}

// readDomainRecordFile decodes the domain record the init container wrote.
func readDomainRecordFile(path string) (nodecache.Record, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nodecache.Record{}, err
	}
	var record nodecache.Record
	if err := json.Unmarshal(raw, &record); err != nil {
		return nodecache.Record{}, err
	}
	if !record.Valid() {
		return nodecache.Record{}, fmt.Errorf("the domain record is incomplete")
	}
	return record, nil
}

// ownershipWitness is the projection witness this Pod can read: its own name and
// UID. A Pod without them writes an empty witness, which does not confirm
// ownership on its own.
func ownershipWitness() string {
	pod := strings.TrimSpace(os.Getenv("HOSTNAME"))
	uid := strings.TrimSpace(os.Getenv("FOREMAN_POD_UID"))
	if pod == "" && uid == "" {
		return ""
	}
	return pod + "/" + uid
}

func (r Router) restorePublished(dest string) bool {
	store, ok := nodecache.StorePath(r.DomainRoot, dest)
	if !ok || !validBareRepo(store) {
		return false
	}
	if err := r.authorizeStore(store); err != nil {
		return false
	}
	tmp := dest + ".restore-" + uniqueSuffix()
	if err := hardlinkTree(store, tmp); err != nil {
		_ = os.RemoveAll(tmp)
		return false
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.RemoveAll(tmp)
		return false
	}
	return true
}

// authorizeStore proves every existing component between the domain and the
// snapshot entry is a real directory: a symbolic link anywhere on that path
// would put the snapshot outside the partition a relative path only appears to
// stay inside.
func (r Router) authorizeStore(store string) error {
	rel, err := filepath.Rel(r.DomainRoot, store)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("snapshot %q is not under the domain", store)
	}
	current := r.DomainRoot
	for _, segment := range strings.Split(rel, string(filepath.Separator)) {
		current = filepath.Join(current, segment)
		info, err := os.Lstat(current)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil // the remaining components are created by this process
			}
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("snapshot component %q is not a real directory", current)
		}
	}
	return nil
}

// syncTree makes dst an exact copy of src: entries the source no longer has are
// removed first, then new and changed entries are linked or written. Removing
// first also handles a path that changed type - a loose ref replaced by a ref
// directory, or the reverse - which a copy-first pass would fail on and leave a
// stale copy that a restore would accept.
func syncTree(src, dst string) error {
	keep := make(map[string]bool)
	if err := filepath.WalkDir(src, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(src, path)
		if relErr != nil {
			return relErr
		}
		keep[rel] = true
		return nil
	}); err != nil {
		return err
	}
	var extra []string
	if _, statErr := os.Lstat(dst); statErr != nil {
		return hardlinkTree(src, dst)
	}
	if err := filepath.WalkDir(dst, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == dst {
			return nil
		}
		rel, relErr := filepath.Rel(dst, path)
		if relErr != nil {
			return relErr
		}
		if !keep[rel] {
			extra = append(extra, path)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, path := range extra {
		if err := os.RemoveAll(path); err != nil {
			return err
		}
	}
	return hardlinkTree(src, dst)
}

// hardlinkTree reproduces src at dst with hard links for regular files. The
// snapshot shares its packs with the published repository; only directory
// entries are added.
func hardlinkTree(src, dst string) error {
	return filepath.WalkDir(src, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if existing, err := os.Lstat(target); err == nil {
			if entry.IsDir() && !existing.IsDir() {
				if err := os.Remove(target); err != nil {
					return err
				}
			}
			if !entry.IsDir() && existing.IsDir() {
				if err := os.RemoveAll(target); err != nil {
					return err
				}
			}
		}
		switch {
		case entry.IsDir():
			return os.MkdirAll(target, info.Mode().Perm())
		case info.Mode().IsRegular():
			if existing, err := os.Stat(target); err == nil && os.SameFile(existing, info) {
				return nil // already the same object: nothing to link
			}
		}
		switch {
		case entry.IsDir():
			return os.MkdirAll(target, info.Mode().Perm())
		case info.Mode()&os.ModeSymlink != 0:
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		case info.Mode().IsRegular():
			if err := os.Link(path, target); err == nil {
				return nil
			}
			// A filesystem without hard links still needs the snapshot: copy.
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(target, body, info.Mode().Perm())
		default:
			return nil
		}
	})
}

func rewriteCloneDestination(args []string, dest, tmp string) []string {
	out := make([]string, 0, len(args)+1)
	replaced := false
	for i := len(args) - 1; i >= 0; i-- {
		if !replaced && args[i] == dest {
			out = append(out, tmp)
			replaced = true
			continue
		}
		out = append(out, args[i])
	}
	if !replaced {
		out = append(out, tmp)
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// validBareRepo reports whether path is a published bare repository: the
// daemon's own marker (HEAD) together with an object directory.
func validBareRepo(path string) bool {
	for _, name := range []string{"HEAD", "objects"} {
		if _, err := os.Stat(filepath.Join(path, name)); err != nil {
			return false
		}
	}
	return true
}

func (r Router) cwdOrDot() string {
	if r.Cwd != nil {
		if cwd, err := r.Cwd(); err == nil && cwd != "" {
			return cwd
		}
	}
	if cwd, err := os.Getwd(); err == nil {
		return cwd
	}
	return "/"
}

func (r Router) under(p string) bool {
	if p == "" || !filepath.IsAbs(p) {
		return false
	}
	rel, err := filepath.Rel(r.DomainRoot, filepath.Clean(p))
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func looksLikeAddress(arg string) bool {
	return strings.Contains(arg, "://") || strings.HasPrefix(arg, "git@")
}

func (r Router) real() string {
	if r.RealGit == "" {
		return DefaultRealGit
	}
	return r.RealGit
}

func (r Router) remote() string {
	if r.RemoteGit == "" {
		return DefaultRemoteGit
	}
	return r.RemoteGit
}

func (r Router) argv(path string, args []string) []string {
	return append([]string{path}, args...)
}

// baseEnv is the environment for a call with no node cache: the process's own,
// without the node tree's git overrides.
func (r Router) baseEnv() []string { return withoutNodeGitEnv(os.Environ()) }

// nodeEnv is the node tree's git environment: the shipped exec-path and the
// carrier's musl library directory.
func (r Router) nodeEnv() []string {
	env := withoutNodeGitEnv(os.Environ())
	if r.ExecPath != "" {
		env = append(env, "GIT_EXEC_PATH="+r.ExecPath)
	}
	if r.LibDir != "" {
		env = append(env, "LD_LIBRARY_PATH="+r.LibDir)
	}
	return env
}

func withoutNodeGitEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, entry := range env {
		if strings.HasPrefix(entry, "GIT_EXEC_PATH=") || strings.HasPrefix(entry, "LD_LIBRARY_PATH=") {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func (r Router) exec(path string, args, env []string) error {
	if r.Exec != nil {
		return r.Exec(path, r.argv(path, args), env)
	}
	return syscall.Exec(path, r.argv(path, args), env)
}

func (r Router) runChild(path string, args, env []string) error {
	if r.RunChild != nil {
		return r.RunChild(path, r.argv(path, args), env)
	}
	cmd := exec.Command(path, args...)
	cmd.Env = env
	cmd.Stdout, cmd.Stderr, cmd.Stdin = os.Stdout, os.Stderr, os.Stdin
	return cmd.Run()
}

func (r Router) openLock(path string) (int, error) {
	if r.OpenLock != nil {
		return r.OpenLock(path)
	}
	return syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR, 0o600)
}

func uniqueSuffix() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("%d", os.Getpid())
	}
	return fmt.Sprintf("%d-%s", os.Getpid(), hex.EncodeToString(raw[:]))
}
