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
	"io"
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
	// Rename moves a published tree into the store. A nil value uses
	// os.Rename. It exists as a seam so a test can reproduce a filesystem that
	// refuses the move (overlayfs answers EXDEV for a directory it cannot
	// redirect) on a machine whose own filesystem accepts it.
	Rename func(oldpath, newpath string) error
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
	// One object, one common directory: the published path inside the domain is
	// a symbolic link to the object in the store, so a write through either
	// name reaches the same refs, objects and worktree registrations. The
	// wrapper retargets a worktree it created at the stored object, so the
	// upstream daemon's unlocked removal of the published name cannot strand a
	// sibling Pod's checkout.
	// A node-side call runs as a child, never as an exec: replacing this
	// process would lose the record and the retarget after the call.
	//
	// The use is recorded twice under this mutex: the start advances the
	// revision and marks the record open before the child can touch the object,
	// and the confirmed end advances it again and closes it. A call whose start
	// cannot be recorded does not run, because running it would use the object
	// with no evidence at all. A start whose end is never confirmed — this
	// process died, or the end could not be persisted — leaves the record open,
	// which is what the collector reads as "no confirmed end" and keeps.
	if err := r.beginUse(target); err != nil {
		return err
	}
	err = r.runChild(r.real(), args, r.nodeEnv())
	if err != nil {
		// The call failed, but it still used the object: git opened it, may
		// have fetched into it and reported the failure afterwards. Recording
		// the end keeps the collector from reading the previous use as the
		// object's last one and reclaiming an object that was just in use.
		r.recordUseEnd(target)
		return err
	}
	r.retargetWorktrees(args)
	if validBareRepo(target) {
		r.publishOwnership(target)
	}
	// A worktree git removed or pruned is no longer a reference; its record
	// goes, so a later eviction decision sees only live ones.
	r.reconcileWorktrees()
	return nil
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
		// Another Pod published the object while this one was deciding to
		// clone, or the daemon removed only the published name and the object
		// is still in the store. Sync the one object and recreate the name
		// instead of replacing what a sibling owns; a compensating failure is
		// never reported as the clone's, because the daemon deletes the
		// destination when its clone fails. The start is not compensating: a
		// sync whose use cannot be recorded does not run.
		if err := r.beginUse(dest); err != nil {
			return err
		}
		if err := r.runChild(r.real(), []string{"--git-dir=" + dest, "fetch", "--prune"}, r.nodeEnv()); err != nil {
			r.recordUseEnd(dest)
		} else {
			r.publishOwnership(dest)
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
	if err := r.publish(dest, tmp); err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	r.publishOwnership(dest)
	r.reconcileWorktrees()
	return nil
}

// publish makes the cloned tree the domain's one object for this repository and
// gives it the name the daemon addresses. The store entry is authoritative: the
// upstream daemon removes the clone destination on its own error paths, outside
// any lock this process can take, and removing a symbolic link cannot destroy
// the object or a worktree registered in it.
func (r Router) publish(dest, tmp string) error {
	store, ok := nodecache.StorePath(r.DomainRoot, dest)
	if !ok {
		return fmt.Errorf("the published repo %q is not under the domain", dest)
	}
	if err := r.authorizeStore(store); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(store), 0o755); err != nil {
		return fmt.Errorf("create the object store: %w", err)
	}
	if err := r.rename(tmp, store); err != nil {
		if validBareRepo(store) {
			// A publication that started before this lock existed won.
			return r.linkPublished(dest, store)
		}
		if !errors.Is(err, syscall.EXDEV) {
			return fmt.Errorf("publish the bare repo %q: %w", dest, err)
		}
		// The filesystem refuses to relocate the tree with a rename although
		// the store is inside the same domain: overlayfs answers EXDEV for a
		// directory it cannot redirect, so a device comparison alone cannot
		// rule this out. The bytes are published anyway — copied into a
		// staging path inside the store's own directory and renamed there, so
		// the entry still appears by one atomic rename in that directory — and
		// the clone's own tree goes once the entry exists.
		if err := r.publishByCopy(store, tmp); err != nil {
			return fmt.Errorf("publish the bare repo %q: %w", dest, err)
		}
	}
	return r.linkPublished(dest, store)
}

// rename moves a published tree into the store, through the seam when a test
// provides one.
func (r Router) rename(oldpath, newpath string) error {
	if r.Rename != nil {
		return r.Rename(oldpath, newpath)
	}
	return os.Rename(oldpath, newpath)
}

// publishByCopy publishes a clone the filesystem will not relocate with a
// rename. The copy is staged beside the store entry, checked to be a bare
// repository and renamed into place, so a half-copied tree never becomes the
// entry; the clone's tree is removed only after the entry exists.
func (r Router) publishByCopy(store, tmp string) error {
	staged := store + ".staging-" + uniqueSuffix()
	if err := copyTree(tmp, staged); err != nil {
		_ = os.RemoveAll(staged)
		return err
	}
	if !validBareRepo(staged) {
		_ = os.RemoveAll(staged)
		return errors.New("the copied tree is not a bare repository")
	}
	if err := os.Rename(staged, store); err != nil {
		_ = os.RemoveAll(staged)
		return err
	}
	_ = os.RemoveAll(tmp)
	return nil
}

// copyTree copies one directory tree to a path that does not exist yet, keeping
// modes and symbolic links: a bare repository holds refs, packed objects and the
// linked-worktree registrations the collector reads.
func copyTree(src, dst string) error {
	return filepath.WalkDir(src, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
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
		switch {
		case entry.IsDir():
			return os.MkdirAll(target, info.Mode().Perm())
		case entry.Type()&os.ModeSymlink != 0:
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		case info.Mode().IsRegular():
			return copyFile(path, target, info.Mode().Perm())
		default:
			return fmt.Errorf("%q is not a directory, a file or a symbolic link", path)
		}
	})
}

// copyFile writes one file's bytes and mode to a path that does not exist yet.
func copyFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// linkPublished gives the stored object the name the daemon addresses. Only a
// symbolic link is created: the name carries no bytes, so the object and its
// worktrees survive the upstream daemon removing that path, and the next call
// recreates the name instead of cloning again.
func (r Router) linkPublished(dest, store string) error {
	if err := r.authorizeStore(dest); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return fmt.Errorf("create the published path's directory: %w", err)
	}
	link := dest + ".link-" + uniqueSuffix()
	if err := os.Symlink(store, link); err != nil {
		return fmt.Errorf("publish the cache name %q: %w", dest, err)
	}
	if err := os.Rename(link, dest); err != nil {
		_ = os.Remove(link)
		// Another writer may have created the same name; it must already point
		// at this object for the publication to be complete.
		if object, ok := r.objectFor(dest); ok && object == store {
			return nil
		}
		return fmt.Errorf("publish the cache name %q: %w", dest, err)
	}
	return nil
}

// objectFor resolves a repository path to the directory that holds its bytes.
// The published name is a symbolic link into the domain store; a real directory
// is an object a previous revision published, and stays authoritative so an
// upgraded node does not fork the object.
func (r Router) objectFor(path string) (string, bool) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", false
	}
	if info.Mode()&os.ModeSymlink == 0 {
		if !info.IsDir() {
			return "", false
		}
		return path, true
	}
	target, err := os.Readlink(path)
	if err != nil {
		return "", false
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(filepath.Dir(path), target)
	}
	want, ok := nodecache.StorePath(r.DomainRoot, path)
	if !ok || filepath.Clean(target) != want {
		return "", false
	}
	return want, true
}

// storeFor reports the object a published path links to, and whether it is a
// usable bare repository. The link itself is the evidence of the object's
// scope: a link that names another path is not this domain's object.
func (r Router) storeFor(dest string) (string, bool) {
	if object, ok := r.objectFor(dest); ok {
		if object != dest && validBareRepo(object) {
			return object, true
		}
		return "", false
	}
	if _, err := os.Lstat(dest); err == nil {
		return "", false // a name this wrapper did not create
	}
	store, ok := nodecache.StorePath(r.DomainRoot, dest)
	if !ok || !validBareRepo(store) {
		return "", false
	}
	return store, true
}

// worktreeAddPath returns the worktree path of a `git worktree add` call. The
// upstream daemon passes `<worktreePath> <baseRef>`; the path is the first
// positional after the subcommand, never the last argument.
func worktreeAddPath(args []string, base string) string {
	parsed := parseGitArgs(args, base)
	if parsed.Command != "worktree" || len(parsed.Positional) < 2 || parsed.Positional[0] != "add" {
		return ""
	}
	return resolvePath(parsed.Base, parsed.Positional[1])
}

// retargetWorktrees points a worktree this wrapper just created at the stored
// object. The registration git wrote lives in that object, and the store is the
// one common directory a later fetch, a sibling Pod and the collector all act
// on; naming it directly keeps the checkout usable after the upstream daemon
// removes the published path.
func (r Router) retargetWorktrees(args []string) {
	worktree := worktreeAddPath(args, r.cwdOrDot())
	if worktree == "" {
		return
	}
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
	object, ok := r.objectFor(repo)
	if !ok {
		return
	}
	name := entry[idx+len(marker):]
	if name == "" || strings.ContainsRune(name, filepath.Separator) {
		return
	}
	storeEntry := filepath.Join(object, "worktrees", name)
	if info, err := os.Stat(storeEntry); err != nil || !info.IsDir() {
		return
	}
	if err := os.WriteFile(gitFile, []byte("gitdir: "+storeEntry+"\n"), 0o644); err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(storeEntry, "gitdir"), []byte(gitFile+"\n"), 0o644)
	r.publishWorktree(worktree)
}

// publishWorktree records the worktree as its own object, owned by the attempt
// that created it. The registration inside the bare repo is the reference the
// collector checks, and this record is the attempt-level ownership the design
// asks for: one record per worktree, the same attempt may hold several.
func (r Router) publishWorktree(worktree string) {
	record, err := readDomainRecordFile(filepath.Join(r.DomainRoot, nodecache.RecordFile))
	if err != nil {
		return
	}
	rel, err := filepath.Rel(r.DomainRoot, worktree)
	if err != nil {
		return
	}
	info, err := os.Stat(worktree)
	if err != nil || !info.IsDir() {
		return
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return
	}
	owners, err := nodecache.ReadOwners(r.DomainRoot)
	if err != nil {
		owners = nodecache.Owners{Schema: nodecache.OwnerSchema}
	}
	next := nodecache.Owner{
		Instance:   fmt.Sprintf("%d:%d", stat.Dev, stat.Ino),
		Type:       "worktree",
		Path:       filepath.ToSlash(rel),
		Generation: record.EnvironmentGeneration,
		Owner:      record.OwnerAttempt,
		Identity:   record.JobIdentity,
		Witness:    ownershipWitness(),
		LastUsed:   time.Now().Unix(),
	}
	for i, object := range owners.Objects {
		if object.Type == "worktree" && object.Path == next.Path {
			next.UseRevision = object.UseRevision + 1
			owners.Objects[i] = next
			_ = nodecache.WriteOwners(r.DomainRoot, owners)
			return
		}
	}
	next.UseRevision = 1
	owners.Objects = append(owners.Objects, next)
	_ = nodecache.WriteOwners(r.DomainRoot, owners)
}

// reconcileWorktrees withdraws the records of worktrees that no longer exist.
// A removed or pruned checkout is not a reference, and keeping its record would
// make the collector believe a dependent tree still uses the repository.
func (r Router) reconcileWorktrees() {
	owners, err := nodecache.ReadOwners(r.DomainRoot)
	if err != nil {
		return
	}
	kept := make([]nodecache.Owner, 0, len(owners.Objects))
	changed := false
	for _, object := range owners.Objects {
		if object.Type == "worktree" {
			path := filepath.Join(r.DomainRoot, filepath.FromSlash(object.Path))
			if info, err := os.Stat(path); err != nil || !info.IsDir() {
				changed = true
				continue
			}
		}
		kept = append(kept, object)
	}
	if !changed {
		return
	}
	owners.Objects = kept
	_ = nodecache.WriteOwners(r.DomainRoot, owners)
}

// publishOwnership records the object's instance identity, relative path, the
// domain record's generation and owner, the projection witness and a new use
// revision. The instance is the stored object's, not the published name's: the
// name is a link, and a rebuilt object at the same path has a different
// instance, so the collector will not accept the old record for it. It runs
// under the writer mutex the call holds, before another attempt can reach the
// object.
func (r Router) publishOwnership(published string) {
	domain := r.DomainRoot
	record, err := readDomainRecordFile(filepath.Join(domain, nodecache.RecordFile))
	if err != nil {
		return
	}
	rel, instance, ok := r.objectInstance(published)
	if !ok {
		return
	}
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		owners = nodecache.Owners{Schema: nodecache.OwnerSchema}
	}
	next := nodecache.Owner{
		Instance:   instance,
		Type:       "bare",
		Path:       rel,
		Generation: record.EnvironmentGeneration,
		Owner:      record.OwnerAttempt,
		Identity:   record.JobIdentity,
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

// beginUse records the start of a node-side call before the child runs: the
// revision advances and the record is marked open, so a use whose end is never
// confirmed cannot be read as the previous confirmed end. V2-C31 requires the
// start and the end to advance the revision under the writer mutex.
//
// A start that cannot be persisted is not allowed to run the child: the object
// would be used with no evidence, and the record on disk would keep describing
// the previous end. An object with no record for this instance has nothing to
// advance; the collector keeps an object it cannot confirm either way.
func (r Router) beginUse(published string) error {
	owners, err := nodecache.ReadOwners(r.DomainRoot)
	if err != nil || owners.Schema != nodecache.OwnerSchema {
		return nil
	}
	rel, instance, ok := r.objectInstance(published)
	if !ok {
		return nil
	}
	for i := range owners.Objects {
		object := &owners.Objects[i]
		if object.Type != "bare" || object.Path != rel || object.Instance != instance {
			continue
		}
		object.UseRevision++
		object.Open = true
		if err := nodecache.WriteOwners(r.DomainRoot, owners); err != nil {
			return fmt.Errorf("record the start of the use of %q: %w", published, err)
		}
		return nil
	}
	return nil
}

// recordUseEnd records the end of a node-side call that failed. A failed call
// still used the object it names: git opened it, and a fetch can land objects
// before the call reports its failure. Without this record the collector would
// read the previous use end as the object's last one and could reclaim an
// object that was just in use, so the end is written under the same writer
// mutex the call held.
//
// Only the use fields of the already published record for this exact object
// instance advance. The instance, generation, owner and Job identity stay the
// publisher's: a failed call is not a publication and cannot confirm an
// identity the collector has to check. When no such record exists nothing is
// written, and the collector keeps the object for want of confirmation.
//
// An end that cannot be written is not reported to the caller — the call's own
// result is what it is — but it also is not lost: the record keeps the open
// mark the start wrote, which the collector reads as "no confirmed end" and
// keeps the object.
func (r Router) recordUseEnd(published string) {
	owners, err := nodecache.ReadOwners(r.DomainRoot)
	if err != nil || owners.Schema != nodecache.OwnerSchema {
		return
	}
	rel, instance, ok := r.objectInstance(published)
	if !ok {
		return
	}
	for i := range owners.Objects {
		object := &owners.Objects[i]
		if object.Type != "bare" || object.Path != rel || object.Instance != instance {
			continue
		}
		object.LastUsed = time.Now().Unix()
		object.UseRevision++
		object.Open = false
		_ = nodecache.WriteOwners(r.DomainRoot, owners)
		return
	}
}

// objectInstance resolves a published name to the object it addresses and that
// object's instance identity (device:inode). The name has to be inside the
// domain and, when it is a link, has to point at this path's store entry;
// anything else is not the object an ownership record describes.
func (r Router) objectInstance(published string) (rel, instance string, ok bool) {
	rel, err := filepath.Rel(r.DomainRoot, published)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", "", false
	}
	object, ok := r.objectFor(published)
	if !ok {
		return "", "", false
	}
	info, err := os.Stat(object)
	if err != nil || !info.IsDir() {
		return "", "", false
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", "", false
	}
	return filepath.ToSlash(rel), fmt.Sprintf("%d:%d", stat.Dev, stat.Ino), true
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

// restorePublished recreates the published name for an object that is still in
// the store. The upstream daemon removes the clone destination on its own error
// paths; the object itself survives that removal, so a later cold-cache call
// links the same bytes back instead of cloning them again.
func (r Router) restorePublished(dest string) bool {
	store, ok := r.storeFor(dest)
	if !ok {
		return false
	}
	return r.linkPublished(dest, store) == nil
}

// authorizeStore proves every existing component between the domain and path is
// a real directory: a symbolic link anywhere on that path would put the object
// outside the partition a relative path only appears to stay inside. The final
// component is not inspected, so the same check admits the store entry and the
// published name that links to it.
func (r Router) authorizeStore(path string) error {
	rel, err := filepath.Rel(r.DomainRoot, path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%q is not under the domain", path)
	}
	current := r.DomainRoot
	segments := strings.Split(rel, string(filepath.Separator))
	for _, segment := range segments[:len(segments)-1] {
		current = filepath.Join(current, segment)
		info, err := os.Lstat(current)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil // the remaining components are created by this process
			}
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%q is not a real directory", current)
		}
	}
	return nil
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
