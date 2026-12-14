package gc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/tsic404/foreman/internal/nodecache"
)

// State-root layout (ADR-005 / §8.8).
const (
	workspacesDir = "workspaces"
	reposDir      = ".repos"
	snapshotStore = nodecache.StoreDir
	taskRootsDir  = ".task_roots"
	skillCacheDir = ".skill-cache"
)

// nodecache.Layout is the fixed-render counterpart of the legacy template
// layout above: <root>/workspaces/<domain>/ holds the same .repos,
// .task_roots, .skill-cache and <workspace>/<task> trees for one
// (environment, server, workspace) partition. A domain's .cache.lock is held
// by a live Job session for its whole lifetime, so the collector's lock
// acquisition is its active-reference recheck.

// Skill-bundle cache layout the upstream daemon writes (anchored in
// docs/upstream-anchors.md): <workspaces>/.skill-cache/<version>/<workspace>/
// <source>/<id>/<hash>/bundle.json. A directory holding the bundle file is one
// entry; the depth bound keeps a foreign tree from turning a round into an
// unbounded crawl.
const (
	skillBundleFile    = "bundle.json"
	skillEntryMaxDepth = 4
)

// Node-local agent state layout (§8.8).
// It lives on the `home` hostPath beside the workspaces tree, so every rule
// below is covered by the same quiesce probe and the same state-root guard.
const (
	homeDir     = "home"
	multicaDir  = ".multica"
	codexDir    = ".codex"
	profilesDir = "profiles"

	piSessionsDir    = "pi-sessions"
	codexSessionsDir = "multica-sessions"

	hermesSessionsDir = "hermes-sessions"
	dshSessionsDir    = "dsh-sessions"
	reasonixStateDir  = "reasonix-state"
	hermesStateDir    = "hermes-state"
)

// Stats is one round's outcome; byte counts are FreedBytes (reclaimed) and
// CacheBytes (the .repos total left behind). Skipped reports that at least one
// unit was left untouched because its tree was written inside the quiesce
// window; the rest of the round still runs (§8.8 judges the window per
// workspace). CacheMeasured tells whether the total came from a scan of the
// whole cache tree: a skipped or interrupted scan leaves it false, so its zero
// value is never read as an empty cache.
type Stats struct {
	Skipped       bool  `json:"skipped"`
	TaskDirs      int   `json:"task_dirs"`
	TaskRoots     int   `json:"task_roots"`
	BareRepos     int   `json:"bare_repos"`
	SkillCache    int   `json:"skill_cache"`
	AgentState    int   `json:"agent_state"`
	AgentMemory   int   `json:"agent_memory"`
	FreedBytes    int64 `json:"freed_bytes"`
	CacheBytes    int64 `json:"cache_bytes"`
	CacheMeasured bool  `json:"cache_measured"`
}

// Collector runs the cleanup rules over one state root. It is safe for a
// single goroutine (the DaemonSet runs one per node).
type Collector struct {
	cfg Config
	log *slog.Logger
	now func() time.Time
	// remeasure re-reads a bare cache right before the LRU pass deletes it.
	// It is a field so a test can simulate a fetch landing after the scan.
	remeasure func(context.Context, string) (time.Time, int64, error)
	// skippedUnits counts this round's units left untouched by the quiesce
	// window; RunOnce folds it into Stats.Skipped.
	skippedUnits int
	// busyByWorkspace is this round's quiesce verdict per workspace id. §8.8
	// skips a workspace's whole set of rules, so a task writing its
	// directories also keeps the bare caches it reads — reads do not refresh
	// mtime — from being reclaimed underneath it.
	busyByWorkspace map[string]bool
	// afterGate is a test seam: it runs after the change gate is held and
	// before the effective record is read, which is exactly the instant a
	// deployer's update must be visible.
	afterGate func()
}

// New builds a Collector; a nil logger falls back to slog.Default.
func New(cfg Config, log *slog.Logger) *Collector {
	if log == nil {
		log = slog.Default()
	}
	return &Collector{
		cfg:       cfg,
		log:       log,
		now:       time.Now,
		remeasure: measure,
	}
}

// Run runs one round immediately, then one per FOREMAN_GC_INTERVAL until
// ctx is done. Round failures are logged, never fatal: a bad round must not
// stop the node's collector.
func (c *Collector) Run(ctx context.Context) error {
	for {
		if _, err := c.RunOnce(ctx); err != nil && ctx.Err() == nil {
			c.log.Error("cache.gc.failed", "node", c.cfg.Node, "err", err.Error())
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(c.cfg.Interval):
		}
	}
}

// RunOnce applies the rules in order: TTL reclamation of task directories /
// bare caches / orphan task roots, the .repos size cap by LRU, the per-
// workspace skill bundle cache rules (TTL and size cap), then the node-local
// agent state and memory rules. The quiesce window is probed once per
// workspace and shared by all of its rules, so one busy workspace never
// stalls another. Every deletion is best-effort: one failing path must not
// abort the round.
func (c *Collector) RunOnce(ctx context.Context) (Stats, error) {
	var st Stats
	c.skippedUnits = 0
	c.busyByWorkspace = nil
	root, err := filepath.Abs(c.cfg.StateRoot)
	if err != nil {
		return st, fmt.Errorf("resolve state root %q: %w", c.cfg.StateRoot, err)
	}
	if _, err := os.Stat(root); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			c.log.Debug("cache.gc.skipped", "node", c.cfg.Node, "reason", "state root missing", "path", root)
			return st, nil
		}
		return st, fmt.Errorf("stat state root %q: %w", root, err)
	}

	// V2-C31 node protection order, first step: the change gate is taken
	// *before* the effective record is read, and held for the whole round. A
	// deployer that replaces the root or withdraws an authorization holds the
	// gate exclusively, so a read that happened before the gate could hand this
	// round an authorization the deployment had already replaced. Reading after
	// the gate removes that window: either the deployer is still changing and
	// the round skips, or the change is complete and the round reads its
	// result.
	gate, gateBusy, gateErr := c.lockChangeGate(root)
	if gateErr != nil || gateBusy {
		c.skippedUnits++
		st.Skipped = true
		st.CacheMeasured = false
		return st, gateErr
	}
	defer func() { _ = gate.Close() }()
	if c.afterGate != nil {
		c.afterGate()
	}
	deployment, authorized, authErr := c.authorizeRoot(root)
	if authErr != nil || !authorized {
		c.log.Warn("cache.gc.root_unauthorized", "node", c.cfg.Node, "path", root, "err", fmt.Sprint(authErr))
		st.Skipped = true
		st.CacheMeasured = false
		return st, authErr
	}

	var errs []error
	workspaces := filepath.Join(root, workspacesDir)
	home := filepath.Join(root, homeDir)

	// The legacy template layout first: <workspaces>/<ws>/<task-dir>,
	// <workspaces>/.repos/<ws>/<repo>, <workspaces>/.task_roots and
	// <workspaces>/.skill-cache. A fixed-render domain is a sibling under the
	// same tree and is skipped here; its own pass holds its lock. Every unit
	// is judged from the authorized state root, not from the container: a
	// symbolic link at <root>/workspaces or at a domain would otherwise hand
	// the walk (and the later delete) another tree (V2-C07).
	legacy, err := c.collectContainer(ctx, root, workspaces, home, func(name string) bool { return nodecache.IsDomain(name) }, deployment)
	if err != nil {
		errs = append(errs, err)
	}
	st.TaskDirs, st.BareRepos, st.TaskRoots, st.SkillCache =
		legacy.taskDirs, legacy.bareRepos, legacy.taskRoots, legacy.skillCache
	st.FreedBytes += legacy.freed
	entries := legacy.entries
	scanComplete := !legacy.scanFailed && legacy.unscanned == 0 && ctx.Err() == nil

	// Fixed-render domains: <workspaces>/<domain>/{.repos,.task_roots,
	// .skill-cache,<ws>/<task>}. The domain's flock is taken before any
	// measurement and held for the whole pass; a live Job session holds the
	// same flock, so a domain that cannot be locked is skipped rather than
	// reclaimed (V2-C07's in-lock reference recheck).
	domains, err := fixedDomains(workspaces)
	if err != nil {
		errs = append(errs, err)
		scanComplete = false
	}
	for _, domain := range domains {
		if ctx.Err() != nil {
			scanComplete = false
			break
		}
		// A domain must be a literal directory of the authorized root before
		// anything (a lock especially) is created inside it: a link at the
		// domain or at one of its segments would put the lock file — and a
		// later delete — outside the tree this collector may touch (V2-C07).
		literal, err := c.literalPath(root, domain)
		if err != nil {
			errs = append(errs, err)
			scanComplete = false
			continue
		}
		if !literal {
			c.skippedUnits++
			scanComplete = false
			continue
		}
		record, err := readDomainRecord(domain)
		if err != nil {
			// An unreadable or inconsistent record is undecidable: the
			// collector keeps the domain rather than reconstructing an owner
			// it never observed (V2-C07).
			c.log.Warn("cache.gc.domain_unverified", "node", c.cfg.Node, "domain", domain, "err", err.Error())
			c.skippedUnits++
			scanComplete = false
			continue
		}
		// The domain's Job identity must be one the deployment authorizes. A
		// record written by another Job still owns its objects, so nothing in
		// the domain may be judged or deleted (V2-C31 node ownership).
		if !deployment.AuthorizesJob(record.JobIdentity) {
			c.log.Warn("cache.gc.domain_unauthorized", "node", c.cfg.Node, "domain", domain, "identity", record.JobIdentity)
			c.skippedUnits++
			scanComplete = false
			continue
		}
		lock, busy, err := c.lockDomain(domain)
		if err != nil {
			errs = append(errs, err)
			scanComplete = false
			continue
		}
		if busy {
			c.skippedUnits++
			scanComplete = false
			continue
		}
		writer, writing, err := c.lockWriter(domain)
		if err != nil || writing {
			if err != nil {
				errs = append(errs, err)
			}
			_ = lock.Close()
			c.skippedUnits++
			scanComplete = false
			continue
		}
		// Re-read the record in the lock: another Pod may have rewritten the
		// domain between the scan and this point.
		locked, err := readDomainRecord(domain)
		if err != nil || locked != record {
			c.log.Warn("cache.gc.domain_changed", "node", c.cfg.Node, "domain", domain)
			_ = writer.Close()
			_ = lock.Close()
			c.skippedUnits++
			scanComplete = false
			continue
		}
		c.pruneWorktreeRecords(domain)
		scan, err := c.collectContainer(ctx, root, domain, "", nil, deployment)
		_ = writer.Close()
		_ = lock.Close()
		if err != nil {
			errs = append(errs, err)
		}
		st.TaskDirs += scan.taskDirs
		st.BareRepos += scan.bareRepos
		st.TaskRoots += scan.taskRoots
		st.SkillCache += scan.skillCache
		st.FreedBytes += scan.freed
		entries = append(entries, scan.entries...)
		if scan.scanFailed || scan.unscanned > 0 {
			scanComplete = false
		}
	}

	// .repos size cap: reclaim oldest-first until the total fits. A domain
	// victim is re-locked and re-measured after the lock is taken.
	reclaimed, freed, remaining, err := c.enforceCacheLimit(ctx, root, entries, deployment)
	st.BareRepos += reclaimed
	st.FreedBytes += freed
	st.CacheBytes = remaining
	st.CacheMeasured = scanComplete
	if err != nil {
		errs = append(errs, err)
	}

	// Node-local agent state: profile-relative stores, pi-sessions and the
	// codex session stores (<root>/home), then hermes memory. Both rules
	// judge the same home roots, so the round picks them once.
	homes, err := c.homeRootsForRound(ctx, root)
	if err != nil {
		errs = append(errs, err)
	}
	states, stateFreed, err := c.expireAgentState(ctx, homes)
	st.AgentState, st.FreedBytes = states, st.FreedBytes+stateFreed
	if err != nil {
		errs = append(errs, err)
	}
	c.log.Info("gc.agent_state", "node", c.cfg.Node, "removed_count", states, "freed_bytes", stateFreed)

	memories, memoryFreed, err := c.expireAgentMemory(ctx, homes)
	st.AgentMemory, st.FreedBytes = memories, st.FreedBytes+memoryFreed
	if err != nil {
		errs = append(errs, err)
	}
	c.log.Info("gc.agent_memory", "node", c.cfg.Node, "removed_count", memories, "freed_bytes", memoryFreed)

	st.Skipped = c.skippedUnits > 0
	c.report(st)
	return st, errors.Join(errs...)
}

// containerScan is one container's rule outcome: a legacy workspaces tree or
// one fixed-render domain.
type containerScan struct {
	taskDirs   int
	taskRoots  int
	bareRepos  int
	skillCache int
	freed      int64
	entries    []cacheEntry
	// unscanned counts units left out of the measurement (quiesce or a
	// skipped domain), so the caller can mark the byte total unmeasured.
	unscanned int
	// scanFailed records a failed read of a unit, which likewise leaves the
	// total incomplete.
	scanFailed bool
}

// collectContainer applies the workspace rules inside one container: either
// the legacy <workspaces> tree or one <workspaces>/<domain>. The caller owns
// the domain lock for a domain container; the legacy container has no lock.
// root is the authorized node state root every unit and deletion is judged
// from, so a link anywhere between it and the unit stops the walk.
// skipName filters first-level workspace entries the caller must not treat as
// this container's own (a legacy pass skips fixed-render domains).
func (c *Collector) collectContainer(ctx context.Context, root, container, home string, skipName func(string) bool, deployment nodecache.Deployment) (containerScan, error) {
	var out containerScan
	var errs []error
	busy, err := c.probeWorkspaces(ctx, container, home)
	if err != nil {
		errs = append(errs, err)
	}
	c.busyByWorkspace = busy

	if n, freed, err := c.expireChildren(ctx, root, container, c.cfg.TaskDirTTL, skipName); err != nil {
		errs = append(errs, err)
		out.scanFailed = true
	} else {
		out.taskDirs, out.freed = n, out.freed+freed
	}

	// Bare caches: <container>/.repos/<workspace>/<repo>.git. A domain
	// container names its own partition, so a capacity victim can re-lock it.
	domain := ""
	if nodecache.IsDomain(filepath.Base(container)) {
		domain = container
	}
	caches, freed, unscanned, scanErr := c.expireRepos(ctx, root, container, filepath.Join(container, reposDir), domain, deployment)
	out.bareRepos, out.freed = caches.expired, out.freed+freed
	out.entries, out.unscanned = caches.entries, unscanned
	if scanErr != nil {
		errs = append(errs, scanErr)
		out.scanFailed = true
	}

	// Orphan task roots: <container>/.task_roots/<hash>. The unit is not
	// partitioned by workspace, so it passes the literal-path gate on its
	// own; a link here belongs to no workspace and is never walked.
	taskRoots := filepath.Join(container, taskRootsDir)
	if literal, err := c.literalPath(root, taskRoots); err != nil {
		errs = append(errs, err)
		out.scanFailed = true
	} else if literal {
		if n, freed, err := c.expireDirs(ctx, taskRoots, c.cfg.TaskDirTTL); err != nil {
			errs = append(errs, err)
			out.scanFailed = true
		} else {
			out.taskRoots, out.freed = n, out.freed+freed
		}
	}

	// Node-side skill bundle cache: <container>/.skill-cache/<version>/...
	bundles, bundleFreed, err := c.expireSkillCache(ctx, root, container)
	out.skillCache, out.freed = bundles, out.freed+bundleFreed
	if err != nil {
		errs = append(errs, err)
		out.scanFailed = true
	}
	return out, errors.Join(errs...)
}

// fixedDomains lists the fixed-render domain directories under the workspaces
// tree. Only names the layout package recognises are walked, so a foreign
// directory is left to the legacy pass.
func fixedDomains(workspaces string) ([]string, error) {
	entries, err := os.ReadDir(workspaces)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("scan %q: %w", workspaces, err)
	}
	var domains []string
	for _, entry := range entries {
		if entry.IsDir() && nodecache.IsDomain(entry.Name()) {
			domains = append(domains, filepath.Join(workspaces, entry.Name()))
		}
	}
	return domains, nil
}

// lockDomain takes one domain's advisory lock without blocking. busy reports
// that a session holds it, which is the active-reference fact the collector
// must recheck in-lock before any measurement or deletion (V2-C07). A lock
// that cannot be opened is also busy: an unreadable domain is never reclaimed
// blind.
// authorizeRoot reads the deployment-effective record and checks it against the
// root the collector resolved: the same canonical path, the same persistent
// storage identity, a known schema, a verified exposure boundary and a readable
// revision. Anything else authorizes no deletion (V2-C31 node candidate rules).
func (c *Collector) authorizeRoot(root string) (nodecache.Deployment, bool, error) {
	node := strings.TrimSpace(c.cfg.Node)
	if node == "" {
		return nodecache.Deployment{}, false, fmt.Errorf("%w: the collector cannot name its node", nodecache.ErrUndecidable)
	}
	info, err := os.Stat(root)
	if err != nil {
		return nodecache.Deployment{}, false, fmt.Errorf("stat the authorized root: %w", err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nodecache.Deployment{}, false, fmt.Errorf("%w: the root has no device/inode", nodecache.ErrUndecidable)
	}
	record, err := nodecache.ReadDeployment(root)
	if err != nil {
		return nodecache.Deployment{}, false, fmt.Errorf("%w: %v", nodecache.ErrUndecidable, err)
	}
	if !record.Valid() {
		return nodecache.Deployment{}, false, fmt.Errorf("%w: the deployment record is incomplete or of another schema", nodecache.ErrUndecidable)
	}
	if !record.Describes(root, uint64(stat.Dev), stat.Ino) {
		return nodecache.Deployment{}, false, fmt.Errorf("%w: the deployment record names another root", nodecache.ErrUndecidable)
	}
	if record.Node != node {
		return nodecache.Deployment{}, false, fmt.Errorf("%w: the deployment record names node %q, not %q", nodecache.ErrUndecidable, record.Node, node)
	}
	return record, true, nil
}

// lockChangeGate takes the root's change gate shared, the first step of the node
// protection order. A deployer changing the root holds it exclusively, and the
// collector must not judge or delete while that is true.
func (c *Collector) lockChangeGate(root string) (*os.File, bool, error) {
	path := filepath.Join(root, nodecache.ChangeGateFile)
	gate, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, true, fmt.Errorf("open the change gate %q: %w", path, err)
	}
	if err := syscall.Flock(int(gate.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = gate.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, true, nil
		}
		return nil, true, fmt.Errorf("lock the change gate %q: %w", path, err)
	}
	return gate, false, nil
}

// ownedByTheDomain reports whether the ownership record set names this object
// instance at this path for the domain's recorded generation and owner. A record
// that is missing, names another instance (a rebuild at the same path) or
// another generation is not confirmation, and the object is kept.
func (c *Collector) ownedByTheDomain(domain, root, repoPath, object string, record nodecache.Record, deployment nodecache.Deployment) (bool, string) {
	_, owned, reason := c.objectOwner(domain, repoPath, object, record, deployment)
	return owned, reason
}

// objectOwner resolves the ownership record of this exact object instance and
// verifies it against the domain record and the deployment's identities. The
// record is also the only node-local evidence of the object's last confirmed
// use, so the reclamation paths read it instead of trusting a directory time: a
// read-only Git call can be a use without touching the object's tree mtime.
func (c *Collector) objectOwner(domain, repoPath, object string, record nodecache.Record, deployment nodecache.Deployment) (nodecache.Owner, bool, string) {
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		return nodecache.Owner{}, false, fmt.Sprintf("ownership record unreadable: %v", err)
	}
	if owners.Schema != nodecache.OwnerSchema {
		return nodecache.Owner{}, false, "ownership record has another schema"
	}
	rel, err := filepath.Rel(domain, repoPath)
	if err != nil {
		return nodecache.Owner{}, false, "the object is not inside the domain"
	}
	info, err := os.Stat(object)
	if err != nil {
		return nodecache.Owner{}, false, fmt.Sprintf("stat the object: %v", err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nodecache.Owner{}, false, "the object has no device/inode"
	}
	instance := fmt.Sprintf("%d:%d", stat.Dev, stat.Ino)
	owner, found := owners.Find("bare", filepath.ToSlash(rel), instance)
	if !found {
		return nodecache.Owner{}, false, "no ownership record for this object instance at this path"
	}
	if owner.Generation != record.EnvironmentGeneration || owner.Owner != record.OwnerAttempt {
		return nodecache.Owner{}, false, "the ownership record names another generation or owner"
	}
	if !deployment.AuthorizesJob(record.JobIdentity) {
		return nodecache.Owner{}, false, "the domain's Job identity is not authorized by the effective record"
	}
	if owner.Identity != record.JobIdentity || !deployment.AuthorizesJob(owner.Identity) {
		return nodecache.Owner{}, false, "the object's ownership record names a Job identity this deployment does not authorize"
	}
	return owner, true, ""
}

// useSilence reports whether the confirmed use end recorded for the object is
// outside the retention window, and the reason it is not when that holds. The
// instant is the publisher's monotonic use evidence: a record without a use
// revision or a use instant proves nothing, and a record whose use started
// without its end being confirmed proves no end at all, so in both cases the
// object is kept.
func (c *Collector) useSilence(owner nodecache.Owner) (bool, string) {
	if owner.Open {
		return false, "a use started and its end is not confirmed"
	}
	if owner.UseRevision == 0 || owner.LastUsed <= 0 {
		return false, "the ownership record carries no confirmed use end"
	}
	if !c.expired(time.Unix(owner.LastUsed, 0), c.cfg.CacheTTL) {
		return false, "the recorded use end is inside the retention window"
	}
	return true, ""
}

// worktreesReference reports whether the bare object still holds a linked
// worktree registration. V2-C31 keeps a bare repo while any worktree or other
// local Git object depends on it, even with no active Job: the registration
// lives inside the object, so deleting the object would delete the registration
// and strand the checkout that names it. An unreadable registration set is
// undecidable and keeps the object.
func (c *Collector) worktreesReference(domain, object string) (bool, error) {
	if domain == "" {
		return false, nil
	}
	dir := filepath.Join(object, "worktrees")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return true, fmt.Errorf("%w: read %q: %v", nodecache.ErrUndecidable, dir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || entry.Type()&fs.ModeSymlink != 0 {
			return true, nil
		}
	}
	return false, nil
}

// pruneWorktreeRecords withdraws the records of worktrees that no longer exist
// under the domain. It runs under the same domain writer mutex as the decisions
// it feeds, so a record is either live when judged or gone.
func (c *Collector) pruneWorktreeRecords(domain string) {
	if domain == "" {
		return
	}
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		return
	}
	kept := make([]nodecache.Owner, 0, len(owners.Objects))
	changed := false
	for _, object := range owners.Objects {
		if object.Type == "worktree" {
			path := filepath.Join(domain, filepath.FromSlash(object.Path))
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
	_ = nodecache.WriteOwners(domain, owners)
}

// forgetObject drops one object's ownership record after the collector confirmed
// its deletion, under the same domain locks.
func (c *Collector) forgetObject(domain, repoPath string) {
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		return
	}
	rel, err := filepath.Rel(domain, repoPath)
	if err != nil {
		return
	}
	for _, object := range owners.Objects {
		if object.Type == "bare" && object.Path == filepath.ToSlash(rel) {
			owners = owners.Without("bare", object.Path, object.Instance)
		}
	}
	_ = nodecache.WriteOwners(domain, owners)
}

func (c *Collector) lockWriter(domain string) (*os.File, bool, error) {
	lock, err := os.OpenFile(filepath.Join(domain, nodecache.WriteLockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, true, fmt.Errorf("open the domain writer lock %q: %w", domain, err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, true, nil
		}
		return nil, true, fmt.Errorf("lock the domain writer mutex %q: %w", domain, err)
	}
	return lock, false, nil
}

// readDomainRecord reads and validates one domain's identity record. Every
// failure is undecidable, never "no owner": a domain whose record is missing,
// a link, unparsable, of another schema, or about another partition is kept.
func readDomainRecord(domain string) (nodecache.Record, error) {
	partition, ok := nodecache.ParseDomain(filepath.Base(domain))
	if !ok {
		return nodecache.Record{}, fmt.Errorf("%q is not a node cache partition", domain)
	}
	path := filepath.Join(domain, nodecache.RecordFile)
	info, err := os.Lstat(path)
	if err != nil {
		return nodecache.Record{}, fmt.Errorf("the domain names no readable record: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nodecache.Record{}, fmt.Errorf("the domain record %q is not a regular file", path)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return nodecache.Record{}, fmt.Errorf("read the domain record: %w", err)
	}
	var record nodecache.Record
	if err := json.Unmarshal(body, &record); err != nil {
		return nodecache.Record{}, fmt.Errorf("parse the domain record: %w", err)
	}
	if !record.Valid() {
		return record, fmt.Errorf("the domain record is incomplete or of an unknown schema: %+v", record)
	}
	if !record.Matches(partition) {
		return record, fmt.Errorf("the domain record names another partition than %q", nodecache.DomainKey(partition.EnvironmentID, partition.ServerID, partition.WorkspaceID))
	}
	return record, nil
}

func (c *Collector) lockDomain(domain string) (*os.File, bool, error) {
	if domain == "" {
		return nil, false, nil // the legacy layout has no node-cache domain
	}
	lock, err := os.OpenFile(filepath.Join(domain, nodecache.LockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, true, fmt.Errorf("open the domain lock %q: %w", domain, err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, true, nil
		}
		return nil, true, fmt.Errorf("lock the domain %q: %w", domain, err)
	}
	return lock, false, nil
}

// busy reports whether the tree at path was written within the quiesce
// window.
func (c *Collector) busy(ctx context.Context, path string) (bool, error) {
	if c.cfg.Quiesce <= 0 {
		return false, nil
	}
	newest, err := newestMtime(ctx, path, c.now().Add(-c.cfg.Quiesce))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("scan %q: %w", path, err)
	}
	return !newest.IsZero() && c.now().Sub(newest) < c.cfg.Quiesce, nil
}

// probeWorkspaces reports, per workspace id, whether any of that workspace's
// state trees was written inside the quiesce window. §8.8 skips a workspace's
// whole set of rules, not one tree of it: a task writing its task directory
// also keeps its bare caches — read without refreshing mtime — from being
// reclaimed in the same round. A tree that cannot be read counts as busy, so
// an unreadable one is never cleaned.
func (c *Collector) probeWorkspaces(ctx context.Context, container, home string) (map[string]bool, error) {
	if c.cfg.Quiesce <= 0 {
		return nil, nil
	}
	trees, err := containerTrees(container, home)
	busy := make(map[string]bool, len(trees))
	var errs []error
	errs = append(errs, err)
	for id, paths := range trees {
		for _, path := range paths {
			written, probeErr := c.busy(ctx, path)
			if probeErr != nil {
				errs = append(errs, probeErr)
				written = true
			}
			if written {
				busy[id] = true
				break
			}
		}
	}
	return busy, errors.Join(errs...)
}

// containerTrees lists each workspace's state trees inside one container,
// keyed by workspace id: its task directory, bare caches, skill bundle caches
// and — for the legacy container only — the partitioned home root. A
// fixed-render domain is a container of its own and is not descended into
// from the legacy tree (a legacy pass must never read a live domain).
func containerTrees(container, home string) (map[string][]string, error) {
	trees := make(map[string][]string)
	var errs []error
	collect := func(dir string, skip func(string) bool) {
		entries, err := readDirs(dir)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				errs = append(errs, fmt.Errorf("scan %q: %w", dir, err))
			}
			return
		}
		for _, entry := range entries {
			if skip != nil && skip(entry.Name()) {
				continue
			}
			id := entry.Name()
			trees[id] = append(trees[id], filepath.Join(dir, id))
		}
	}
	collect(container, func(name string) bool { return isBookkeeping(name) || nodecache.IsDomain(name) })
	collect(filepath.Join(container, reposDir), nil)
	if home != "" {
		collect(home, hiddenEntry)
	}
	versions, err := readDirs(filepath.Join(container, skillCacheDir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		errs = append(errs, fmt.Errorf("scan %q: %w", filepath.Join(container, skillCacheDir), err))
	}
	for _, version := range versions {
		collect(filepath.Join(container, skillCacheDir, version.Name()), nil)
	}
	return trees, errors.Join(errs...)
}

// hiddenEntry reports whether name is a dot entry, which the walk of a home
// root skips.
func hiddenEntry(name string) bool { return strings.HasPrefix(name, ".") }

// workspaceBusy reports whether workspace id is inside the quiesce window.
func (c *Collector) workspaceBusy(id string) bool {
	return c.busyByWorkspace[id]
}

// skipUnit applies the gates a workspace unit must pass before a rule walks
// it. A unit reached through a symbolic link is left alone: the link
// redirects the walk into another workspace's tree (§8.8: 不跨 workspace
// 清删). A unit of a busy workspace is deferred to a later round.
func (c *Collector) skipUnit(ctx context.Context, root, unit, workspace string) (bool, error) {
	literal, err := c.literalPath(root, unit)
	if err != nil {
		return true, err
	}
	if !literal {
		return true, nil
	}
	if c.workspaceBusy(workspace) {
		c.skippedUnits++
		return true, nil
	}
	return false, nil
}

// literalPath reports whether path is reached from root without a symbolic
// link on any component, logging the skip when one is found: the link would
// redirect the walk and a later delete would act on its target, possibly
// another workspace's tree (§8.8: 不跨 workspace 清删).
func (c *Collector) literalPath(root, path string) (bool, error) {
	link, err := linkedSegment(root, path)
	if err != nil {
		return false, fmt.Errorf("inspect %q: %w", path, err)
	}
	if link == "" {
		return true, nil
	}
	c.log.Warn("cache.gc.symlink_skipped", "node", c.cfg.Node, "path", path, "segment", link)
	return false, nil
}

// linkedSegment returns the first component of path below root that is a
// symbolic link, or "" when the path is literal all the way down. A missing
// component ends the walk: there is nothing left to follow.
func linkedSegment(root, path string) (string, error) {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return "", err
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", nil // outside the root; delete reports that on its own
	}
	current := root
	for _, segment := range strings.Split(rel, string(filepath.Separator)) {
		current = filepath.Join(current, segment)
		info, err := os.Lstat(current)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return "", nil
			}
			return "", err
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			return current, nil
		}
	}
	return "", nil
}

// expireChildren deletes every <workspaces>/<workspace>/<child> older than
// ttl, skipping the hidden bookkeeping directories (.repos, .skill-cache,
// .task_roots) and any first-level name the caller says belongs to another
// container (the legacy pass skips fixed-render domains this way).
func (c *Collector) expireChildren(ctx context.Context, root, workspaces string, ttl time.Duration, skipName func(string) bool) (int, int64, error) {
	spaces, err := readDirs(workspaces)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("scan %q: %w", workspaces, err)
	}
	var (
		deleted int
		freed   int64
		errs    []error
	)
	for _, space := range spaces {
		if ctx.Err() != nil {
			break
		}
		if isBookkeeping(space.Name()) || (skipName != nil && skipName(space.Name())) {
			continue
		}
		unit := filepath.Join(workspaces, space.Name())
		skip, err := c.skipUnit(ctx, root, unit, space.Name())
		if err != nil {
			errs = append(errs, fmt.Errorf("scan %q: %w", space.Name(), err))
		}
		if skip {
			continue
		}
		children, err := readDirs(unit)
		if err != nil {
			errs = append(errs, fmt.Errorf("scan %q: %w", space.Name(), err))
			continue
		}
		for _, child := range children {
			path := filepath.Join(unit, child.Name())
			n, ok := c.expire(ctx, unit, path, child.Name(), ttl)
			if !ok {
				continue
			}
			deleted++
			freed += n
		}
	}
	return deleted, freed, errors.Join(errs...)
}

// expireDirs deletes every direct child of dir older than ttl. dir is also
// the root every deletion stays within.
func (c *Collector) expireDirs(ctx context.Context, dir string, ttl time.Duration) (int, int64, error) {
	entries, err := readDirs(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("scan %q: %w", dir, err)
	}
	var (
		deleted int
		freed   int64
	)
	for _, e := range entries {
		if ctx.Err() != nil {
			break
		}
		n, ok := c.expire(ctx, dir, filepath.Join(dir, e.Name()), e.Name(), ttl)
		if !ok {
			continue
		}
		deleted++
		freed += n
	}
	return deleted, freed, nil
}

// cacheEntry is one reclaimable cache tree (a bare repository or a skill
// bundle entry) measured during the scan and reused for the LRU pass. unit is
// the tree the entry belongs to and the root its deletion stays within.
type cacheEntry struct {
	path string
	// object is the directory that holds the entry's bytes: the path itself
	// for a legacy cache, the store entry a published name links to for a
	// fixed-render domain. Measuring and deleting act on it.
	object string
	unit   string
	usedAt time.Time
	bytes  int64
	gone   bool
	// domain is the fixed-render domain the entry belongs to, or "" for the
	// legacy layout. A non-empty value is the directory whose lock the
	// collector takes before it re-measures or deletes this entry.
	domain string
	// identity is the domain directory the entry was scanned in. It is
	// rechecked after the lock is taken: a domain rebuilt between the scan and
	// the delete is a different tree, so the victim is kept rather than
	// removing an object this round never measured (V2-C07's in-lock identity
	// recheck).
	identity domainIdentity
}

// domainIdentity names one directory instance. Two stat results with the same
// device and inode are the same directory; a rebuilt domain has a new inode.
type domainIdentity struct {
	dev uint64
	ino uint64
}

func statDomainIdentity(path string) (domainIdentity, error) {
	info, err := os.Stat(path)
	if err != nil {
		return domainIdentity{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return domainIdentity{}, fmt.Errorf("stat %q: no inode identity", path)
	}
	return domainIdentity{dev: uint64(stat.Dev), ino: stat.Ino}, nil
}

type cacheScan struct {
	entries []cacheEntry
	expired int
}

// expireRepos reclaims bare caches by TTL and returns the survivors for the
// size cap (<container>/.repos/<workspace>/<repo>.git). The skipped count
// covers the workspace units this round did not walk, so the caller can mark
// the byte total unmeasured. domain names the fixed-render partition the
// entries belong to ("" for the legacy container).
func (c *Collector) expireRepos(ctx context.Context, root, container, repos, domain string, deployment nodecache.Deployment) (cacheScan, int64, int, error) {
	var identity domainIdentity
	if domain != "" {
		found, err := statDomainIdentity(domain)
		if err != nil {
			return cacheScan{}, 0, 0, fmt.Errorf("identify the domain %q: %w", domain, err)
		}
		identity = found
	}
	var (
		scan      cacheScan
		freed     int64
		unscanned int
		errs      []error
	)
	record, recordErr := readDomainRecord(domain)
	spaces, err := readDirs(repos)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return scan, 0, 0, fmt.Errorf("scan %q: %w", repos, err)
		}
		// No repositories left: the store may still hold entries, and those are
		// exactly the leftovers a pass must not leave for a later restore.
		spaces = nil
	}
	for _, space := range spaces {
		if ctx.Err() != nil {
			break
		}
		unit := filepath.Join(repos, space.Name())
		skip, err := c.skipUnit(ctx, root, unit, space.Name())
		if err != nil {
			errs = append(errs, fmt.Errorf("scan %q: %w", space.Name(), err))
		}
		if skip {
			unscanned++
			continue
		}
		reposOfSpace, err := readRepoEntries(unit)
		if err != nil {
			errs = append(errs, fmt.Errorf("scan %q: %w", space.Name(), err))
			continue
		}
		for _, repo := range reposOfSpace {
			if ctx.Err() != nil {
				break
			}
			path := filepath.Join(unit, repo.Name())
			object, objErr := c.repoObject(domain, path)
			if objErr != nil {
				if errors.Is(objErr, fs.ErrNotExist) {
					// A published name whose object is gone holds nothing; drop
					// the name so a later clone can publish into it again.
					if err := c.removeRepoName(unit, path); err != nil {
						errs = append(errs, err)
					}
					continue
				}
				c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", path, "reason", objErr.Error())
				scan.entries = append(scan.entries, cacheEntry{path: path, object: path, unit: unit, domain: domain, identity: identity})
				continue
			}
			usedAt, bytes, err := measure(ctx, object)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					if err := c.removeRepoName(unit, path); err != nil {
						errs = append(errs, err)
					}
					continue
				}
				errs = append(errs, fmt.Errorf("measure %q: %w", object, err))
				continue
			}
			if c.expired(usedAt, c.cfg.CacheTTL) {
				if referenced, refErr := c.worktreesReference(domain, object); refErr != nil || referenced {
					reason := "a linked worktree still references the object"
					if refErr != nil {
						reason = refErr.Error()
					}
					c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", path, "reason", reason)
					scan.entries = append(scan.entries, cacheEntry{path: path, object: object, unit: unit, usedAt: usedAt, bytes: bytes, domain: domain, identity: identity})
					continue
				}
				if domain != "" && recordErr != nil {
					c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", path, "reason", "the domain record is undecidable")
					scan.entries = append(scan.entries, cacheEntry{path: path, object: object, unit: unit, usedAt: usedAt, bytes: bytes, domain: domain, identity: identity})
					continue
				}
				owner, owned, reason := c.objectOwner(domain, path, object, record, deployment)
				if domain != "" && !owned {
					c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", path, "reason", reason)
					scan.entries = append(scan.entries, cacheEntry{path: path, object: object, unit: unit, usedAt: usedAt, bytes: bytes, domain: domain, identity: identity})
					continue
				}
				// Silence is judged from the recorded use end, not from the
				// object tree's mtime: a read-only Git call can be a use
				// without touching the tree.
				if silent, silenceReason := c.useSilence(owner); domain != "" && !silent {
					c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", path, "reason", silenceReason)
					scan.entries = append(scan.entries, cacheEntry{path: path, object: object, unit: unit, usedAt: usedAt, bytes: bytes, domain: domain, identity: identity})
					continue
				}
				n, err := c.removeRepoObject(domain, unit, path, object, "bare-cache")
				if isSymlinkSkip(err) {
					scan.entries = append(scan.entries, cacheEntry{path: path, object: object, unit: unit, usedAt: usedAt, bytes: bytes, domain: domain, identity: identity})
					continue
				}
				if err != nil {
					errs = append(errs, err)
					continue
				}
				freed += n
				scan.expired++
				c.forgetObject(domain, path)
				scan.entries = append(scan.entries, cacheEntry{path: path, object: object, unit: unit, usedAt: usedAt, bytes: bytes, gone: true, domain: domain, identity: identity})
				continue
			}
			scan.entries = append(scan.entries, cacheEntry{path: path, object: object, unit: unit, usedAt: usedAt, bytes: bytes, domain: domain, identity: identity})
		}
	}
	if orphanBytes, err := c.orphanSnapshots(ctx, domain, deployment); err != nil {
		errs = append(errs, err)
	} else {
		freed += orphanBytes
	}
	return scan, freed, unscanned, errors.Join(errs...)
}

// repoObject resolves one repository entry to the directory that holds its
// bytes. A published name is a symbolic link to the domain's store entry; a
// real directory is an object a previous revision published and stays
// authoritative. A link that names anything else is undecidable: the collector
// keeps it rather than measure or delete another tree.
func (c *Collector) repoObject(domain, path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if info.Mode()&fs.ModeSymlink == 0 {
		if !info.IsDir() {
			return "", fmt.Errorf("%w: %q is not a directory", nodecache.ErrUndecidable, path)
		}
		return path, nil
	}
	if domain == "" {
		return "", fmt.Errorf("%w: a legacy cache holds no published names", nodecache.ErrUndecidable)
	}
	target, err := os.Readlink(path)
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(filepath.Dir(path), target)
	}
	want, ok := nodecache.StorePath(domain, path)
	if !ok || filepath.Clean(target) != want {
		return "", fmt.Errorf("%w: the published name %q does not point at this domain's object", nodecache.ErrUndecidable, path)
	}
	return want, nil
}

// removeRepoObject removes a repository and the name that publishes it, inside
// the domain's authorisation. The object goes first: a name whose bytes were
// already freed is a dangling link the next scan drops, while an object that
// outlived its name would be restorable after the collector reported it
// reclaimed.
func (c *Collector) removeRepoObject(domain, unit, path, object, reason string) (int64, error) {
	if object == path {
		// A repository a previous revision published is a real directory. A
		// store entry at the same path would be restored by a later call, so
		// it goes first: the repository stays when the object it would bring
		// back cannot be removed.
		if domain != "" {
			if store, ok := nodecache.StorePath(domain, path); ok {
				if _, err := os.Lstat(store); err == nil {
					if err := c.removeStore(domain, store); err != nil {
						return 0, err
					}
				}
			}
		}
		return c.delete(unit, path, filepath.Base(path), reason)
	}
	bytes := dirBytes(object)
	if err := c.removeStore(domain, object); err != nil {
		return 0, err
	}
	if err := c.removeRepoName(unit, path); err != nil {
		return 0, err
	}
	return bytes, nil
}

// removeStore removes one store entry through the domain's root check. It is the
// only place a cache object's bytes are freed.
func (c *Collector) removeStore(domain, store string) error {
	rel, err := filepath.Rel(domain, store)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("the object %q is not inside the domain %q", store, domain)
	}
	if err := removeWithin(domain, rel); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove the cache object %q: %w", store, err)
	}
	return nil
}

// removeRepoName drops the published name of a repository. The name carries no
// bytes, so removing it cannot destroy an object or a worktree: os.Root removes
// the link itself and never follows it.
func (c *Collector) removeRepoName(unit, path string) error {
	if link, err := linkedSegment(unit, filepath.Dir(path)); err != nil {
		return fmt.Errorf("inspect %q: %w", path, err)
	} else if link != "" {
		return fmt.Errorf("%w: %q", errSymlinkSegment, link)
	}
	rel, err := filepath.Rel(unit, path)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("refusing to delete %q outside %q", path, unit)
	}
	if err := removeWithin(unit, rel); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove %q: %w", path, err)
	}
	return nil
}

// orphanSnapshots lists the snapshot entries under a domain that no surviving
// repository owns, and removes them. A store entry whose repository is gone is a
// leftover of an interrupted pass; leaving it out of the water level would both
// leak bytes and let a later call restore a repo the collector never measured.
func (c *Collector) orphanSnapshots(ctx context.Context, domain string, deployment nodecache.Deployment) (int64, error) {
	if domain == "" {
		return 0, nil
	}
	storeDir := filepath.Join(domain, nodecache.StoreDir)
	entries, err := readDirs(storeDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("scan the snapshot store %q: %w", storeDir, err)
	}
	expected := make(map[string]bool)
	repos, err := readDirs(filepath.Join(domain, reposDir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, fmt.Errorf("scan the repositories of %q: %w", domain, err)
	}
	for _, space := range repos {
		bare, err := readRepoEntries(filepath.Join(domain, reposDir, space.Name()))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			// An unreadable workspace cannot prove an entry has no owner: keep
			// every entry rather than delete one a live repository still uses.
			return 0, fmt.Errorf("read the repositories of %q: %w", space.Name(), err)
		}
		for _, repo := range bare {
			if key, ok := nodecache.StorePath(domain, filepath.Join(domain, reposDir, space.Name(), repo.Name())); ok {
				expected[filepath.Base(key)] = true
			}
		}
	}
	// The sweep deletes a store object, so it needs the same authority the
	// other reclamation paths use: the domain record, the object's ownership
	// record (instance, generation, owner, Job identity) and the object's own
	// silence. The store key is derived from the published path, so the owner
	// record is found by mapping each published path to its key first.
	record, recordErr := readDomainRecord(domain)
	ownersByKey := make(map[string]nodecache.Owner)
	ownersErr := error(nil)
	if owners, err := nodecache.ReadOwners(domain); err != nil {
		ownersErr = err
	} else {
		for _, object := range owners.Objects {
			if object.Type != "bare" {
				continue
			}
			if key, ok := nodecache.StorePath(domain, filepath.Join(domain, filepath.FromSlash(object.Path))); ok {
				ownersByKey[filepath.Base(key)] = object
			}
		}
	}
	var freed int64
	var errs []error
	for _, entry := range entries {
		if expected[entry.Name()] {
			continue
		}
		object := filepath.Join(storeDir, entry.Name())
		keep := func(reason string) {
			c.log.Info("cache.gc.orphan_kept", "node", c.cfg.Node, "path", object, "reason", reason)
		}
		if recordErr != nil {
			keep("the domain record is undecidable")
			continue
		}
		if ownersErr != nil {
			keep("the ownership record set is unreadable")
			continue
		}
		owner, owned := ownersByKey[entry.Name()]
		if !owned {
			keep("no ownership record names this object")
			continue
		}
		repoPath := filepath.Join(domain, filepath.FromSlash(owner.Path))
		confirmed, owned, reason := c.objectOwner(domain, repoPath, object, record, deployment)
		if !owned {
			keep(reason)
			continue
		}
		if silent, silenceReason := c.useSilence(confirmed); !silent {
			keep(silenceReason)
			continue
		}
		usedAt, _, measureErr := measure(ctx, object)
		if measureErr != nil {
			keep(fmt.Sprintf("the object cannot be measured: %v", measureErr))
			continue
		}
		if !c.expired(usedAt, c.cfg.CacheTTL) {
			keep("the object is not silent yet")
			continue
		}
		// V2-C31: a store entry outlives the published name, and it still holds
		// the linked-worktree registrations of that repository. The upstream
		// daemon removes a name on its own error paths; sweeping the entry
		// would delete the registrations and strand every checkout naming
		// them. A registration keeps the entry, and an unreadable registration
		// set is undecidable and keeps it too.
		if referenced, refErr := c.worktreesReference(domain, object); refErr != nil || referenced {
			reason := "a linked worktree still references the snapshot"
			if refErr != nil {
				reason = refErr.Error()
			}
			c.log.Info("cache.gc.orphan_kept", "node", c.cfg.Node, "path", object, "reason", reason)
			continue
		}
		rel := filepath.Join(nodecache.StoreDir, entry.Name())
		bytes := dirBytes(object)
		if err := removeWithin(domain, rel); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			errs = append(errs, fmt.Errorf("remove the orphan snapshot %q: %w", rel, err))
			continue
		}
		freed += bytes
		c.log.Debug("cache.gc.orphan_snapshot", "node", c.cfg.Node, "path", rel, "freed_bytes", bytes)
	}
	return freed, errors.Join(errs...)
}

// enforceCacheLimit deletes the least recently used bare caches// enforceCacheLimit deletes the least recently used bare caches until the
// total size of .repos is within FOREMAN_CACHE_MAX_BYTES.
func (c *Collector) enforceCacheLimit(ctx context.Context, root string, entries []cacheEntry, deployment nodecache.Deployment) (int, int64, int64, error) {
	live := make([]cacheEntry, 0, len(entries))
	for _, e := range entries {
		if !e.gone {
			live = append(live, e)
		}
	}
	return c.reclaimToLimit(ctx, root, live, c.cfg.CacheMaxBytes, "cache-lru", deployment)
}

// reclaimToLimit deletes the least recently used entries until their total
// size fits limit. The scan's mtime is only a snapshot: an entry may be
// re-written after the scan, so each victim is re-measured right before
// deletion and an entry written since the scan is skipped for this round (it
// is no longer the least recently used).
//
// A fixed-render victim is rechecked in a fixed order once its domain's lock
// is held: the path must still be reached from the authorized state root
// without a symbolic link, the domain directory must still be the one the scan
// measured (a rebuilt domain has a new inode), and the entry's own size and
// mtime must be unchanged. A mismatch, an unreadable domain or a recreated
// entry is kept rather than removed (V2-C07's in-lock identity and reference
// recheck). Only a legacy entry keeps the residual scan-to-delete window the
// previous comment described.
func (c *Collector) reclaimToLimit(ctx context.Context, root string, live []cacheEntry, limit int64, reason string, deployment nodecache.Deployment) (int, int64, int64, error) {
	var total int64
	for _, e := range live {
		total += e.bytes
	}
	var (
		deleted int
		freed   int64
		errs    []error
	)
	for total > limit {
		oldest := -1
		for i, e := range live {
			if e.gone {
				continue
			}
			if oldest < 0 || e.usedAt.Before(live[oldest].usedAt) {
				oldest = i
			}
		}
		if oldest < 0 {
			break
		}
		if ctx.Err() != nil {
			break
		}
		e := &live[oldest]
		// C07: the same domain write mutex every writer takes. A writer holding
		// it owns the objects this pass would measure and delete, so the entry is
		// skipped rather than judged.
		writer, writing, writerErr := (*os.File)(nil), false, error(nil)
		if e.domain != "" {
			writer, writing, writerErr = c.lockWriter(e.domain)
		}
		if writerErr != nil || writing {
			if writerErr != nil {
				errs = append(errs, writerErr)
			}
			c.skippedUnits++
			e.gone = true
			continue
		}
		lock, busy, lockErr := c.lockDomain(e.domain)
		if lockErr != nil {
			if writer != nil {
				_ = writer.Close()
			}
			errs = append(errs, lockErr)
			e.gone = true
			continue
		}
		if busy {
			// A live session holds the domain: this entry is referenced by
			// definition, so neither its bytes nor its mtime may be acted on.
			if writer != nil {
				_ = writer.Close()
			}
			c.skippedUnits++
			e.gone = true
			continue
		}
		if keep, err := c.recheckVictim(root, e); err != nil {
			closeLocks(lock, writer)
			errs = append(errs, err)
			e.gone = true
			continue
		} else if keep {
			closeLocks(lock, writer)
			c.skippedUnits++
			e.gone = true
			continue
		}
		target := e.object
		if target == "" {
			target = e.path
		}
		usedAt, bytes, err := c.remeasure(ctx, target)
		if err != nil {
			closeLocks(lock, writer)
			if errors.Is(err, fs.ErrNotExist) {
				total -= e.bytes // already gone, not part of the remaining total
			} else {
				errs = append(errs, fmt.Errorf("re-measure %q: %w", e.path, err))
			}
			e.gone = true // do not retry the same path in this round
			continue
		}
		if !usedAt.Equal(e.usedAt) || bytes != e.bytes {
			closeLocks(lock, writer)
			total += bytes - e.bytes
			e.usedAt, e.bytes = usedAt, bytes
			e.gone = true // in flight: skip it, evict the next oldest instead
			c.log.Debug("cache.gc.lru_skip", "node", c.cfg.Node, "path", e.path, "reason", "cache refreshed since scan")
			continue
		}
		record, recordErr := readDomainRecord(e.domain)
		if e.domain != "" && recordErr != nil {
			closeLocks(lock, writer)
			c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", e.path, "reason", "the domain record is undecidable")
			e.gone = true
			continue
		}
		owner, owned, reason := c.objectOwner(e.domain, e.path, target, record, deployment)
		if e.domain != "" && !owned {
			closeLocks(lock, writer)
			c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", e.path, "reason", reason)
			e.gone = true
			continue
		}
		if silent, silenceReason := c.useSilence(owner); e.domain != "" && !silent {
			closeLocks(lock, writer)
			c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", e.path, "reason", silenceReason)
			e.gone = true
			continue
		}
		if e.domain != "" {
			if referenced, refErr := c.worktreesReference(e.domain, target); refErr != nil || referenced {
				closeLocks(lock, writer)
				reason := "a linked worktree still references the object"
				if refErr != nil {
					reason = refErr.Error()
				}
				c.log.Info("cache.gc.candidate_kept", "node", c.cfg.Node, "path", e.path, "reason", reason)
				e.gone = true
				continue
			}
		}
		// The object goes before the name: a name whose bytes were already
		// freed is a dangling link the next scan drops, while an object that
		// outlived its name would be restorable after this pass reported it
		// reclaimed.
		n, err := c.removeRepoObject(e.domain, e.unit, e.path, target, reason)
		closeLocks(lock, writer)
		if err != nil {
			if !isSymlinkSkip(err) {
				errs = append(errs, err)
			}
			e.gone = true // do not retry the same path in this round
			continue
		}
		e.gone = true
		deleted++
		freed += n
		total -= n
		c.forgetObject(e.domain, e.path)
	}
	return deleted, freed, total, errors.Join(errs...)
}

// closeLocks releases the domain lease and writer locks a pass may hold.
func closeLocks(lease, writer *os.File) {
	if lease != nil {
		_ = lease.Close()
	}
	if writer != nil {
		_ = writer.Close()
	}
}

// recheckVictim reports whether a locked victim must be kept: a path no longer
// literal from the authorized root, a domain directory that is not the one the
// scan measured, or a domain that cannot be identified is a different or
// unreadable tree and is never removed blind.
func (c *Collector) recheckVictim(root string, e *cacheEntry) (bool, error) {
	literal, err := c.literalPath(root, filepath.Dir(e.path))
	if err != nil {
		return true, fmt.Errorf("recheck %q: %w", e.path, err)
	}
	if !literal {
		return true, nil
	}
	if e.identity == (domainIdentity{}) {
		return false, nil
	}
	current, err := statDomainIdentity(e.domain)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return true, nil
		}
		return true, fmt.Errorf("recheck the domain %q: %w", e.domain, err)
	}
	if current != e.identity {
		c.log.Warn("cache.gc.domain_rebuilt", "node", c.cfg.Node, "domain", e.domain, "path", e.path)
		return true, nil
	}
	// The record is the only node-local evidence of the domain's stable
	// environment, generation and owner. Re-reading it under the lock keeps a
	// victim whose domain was rewritten, or whose record can no longer be
	// judged, even when the directory itself is the one that was scanned.
	if _, err := readDomainRecord(e.domain); err != nil {
		c.log.Warn("cache.gc.domain_record_change", "node", c.cfg.Node, "domain", e.domain, "path", e.path, "err", err.Error())
		return true, nil
	}
	return false, nil
}

// expireSkillCache reclaims the node-side skill bundle cache the upstream
// daemon keeps under <root>/workspaces/.skill-cache (§8.8): expired entries
// first, then each workspace's total trimmed to the size cap, least recently
// used first. Capacity is judged per workspace, so one workspace's growth
// never evicts another workspace's entries.
func (c *Collector) expireSkillCache(ctx context.Context, root, container string) (int, int64, error) {
	base := filepath.Join(container, skillCacheDir)
	versions, err := readDirs(base)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("scan %q: %w", base, err)
	}
	var (
		removed int
		freed   int64
		errs    []error
		live    = make(map[string][]cacheEntry)
	)
	for _, version := range versions {
		spaces, err := readDirs(filepath.Join(base, version.Name()))
		if err != nil {
			errs = append(errs, fmt.Errorf("scan %q: %w", version.Name(), err))
			continue
		}
		for _, space := range spaces {
			if ctx.Err() != nil {
				return removed, freed, errors.Join(errs...)
			}
			unit := filepath.Join(base, version.Name(), space.Name())
			skip, err := c.skipUnit(ctx, root, unit, space.Name())
			if err != nil {
				errs = append(errs, fmt.Errorf("scan %q: %w", space.Name(), err))
			}
			if skip {
				continue
			}
			entries, err := c.scanSkillEntries(ctx, unit)
			if err != nil {
				errs = append(errs, fmt.Errorf("scan %q: %w", space.Name(), err))
				continue
			}
			for _, e := range entries {
				if c.expired(e.usedAt, c.cfg.SkillCacheTTL) {
					n, err := c.delete(unit, e.path, filepath.Base(e.path), "skill-cache")
					if err != nil {
						if !isSymlinkSkip(err) {
							errs = append(errs, err)
						}
						continue
					}
					removed++
					freed += n
					continue
				}
				// Aggregate across cache versions: the cap is one
				// workspace's total, not one version's.
				live[space.Name()] = append(live[space.Name()], e)
			}
		}
	}
	for _, entries := range live {
		n, f, _, err := c.reclaimToLimit(ctx, root, entries, c.cfg.SkillCacheMaxBytes, "skill-cache-lru", nodecache.Deployment{})
		removed, freed = removed+n, freed+f
		if err != nil {
			errs = append(errs, err)
		}
	}
	return removed, freed, errors.Join(errs...)
}

// scanSkillEntries lists one workspace's skill bundle entries: a directory
// holding bundle.json is one entry and is not descended into, any other
// directory is a container on the way to one.
func (c *Collector) scanSkillEntries(ctx context.Context, spaceRoot string) ([]cacheEntry, error) {
	var entries []cacheEntry
	err := filepath.WalkDir(spaceRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(spaceRoot, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if depth := len(strings.Split(rel, string(filepath.Separator))); depth > skillEntryMaxDepth {
			return fs.SkipDir
		}
		bundle, err := os.Stat(filepath.Join(path, skillBundleFile))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !bundle.Mode().IsRegular() {
			return nil
		}
		usedAt, bytes, err := measure(ctx, path)
		if err != nil {
			return err
		}
		entries = append(entries, cacheEntry{path: path, unit: spaceRoot, usedAt: usedAt, bytes: bytes})
		return fs.SkipDir
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// expireAgentState reclaims node-local agent sessions and transcripts: the
// profile-relative store roots under
// <root>/home/.multica/profiles/*/{hermes-sessions,dsh-sessions,reasonix-state},
// the <root>/home/.multica/pi-sessions/*.jsonl files and the files under
// <root>/home/.codex/multica-sessions. A zero TTL turns the rule off.
func (c *Collector) expireAgentState(ctx context.Context, homes []agentTrees) (int, int64, error) {
	if c.cfg.AgentStateTTL <= 0 {
		return 0, 0, nil
	}
	ttl := c.cfg.AgentStateTTL
	var (
		removed int
		freed   int64
		errs    []error
	)
	for _, home := range homes {
		if home.multica != "" {
			profiles, err := readDirs(filepath.Join(home.multica, profilesDir))
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				errs = append(errs, fmt.Errorf("scan profiles under %q: %w", home.multica, err))
			}
			for _, profile := range profiles {
				for _, store := range []string{hermesSessionsDir, dshSessionsDir, reasonixStateDir} {
					dir := filepath.Join(home.multica, profilesDir, profile.Name(), store)
					n, f, err := c.expireStores(ctx, home.multica, dir, ttl)
					removed, freed = removed+n, freed+f
					if err != nil {
						errs = append(errs, err)
					}
				}
			}
			// pi-sessions is a flat *.jsonl directory.
			n, f, err := c.expireFiles(ctx, home.multica, filepath.Join(home.multica, piSessionsDir), ".jsonl", ttl, false)
			removed, freed = removed+n, freed+f
			if err != nil {
				errs = append(errs, err)
			}
		}
		if home.codex != "" {
			// The codex session stores hold their files at any depth beneath
			// the store namespace.
			codex := filepath.Join(home.codex, codexSessionsDir)
			n, f, err := c.expireFiles(ctx, home.codex, codex, "", ttl, true)
			removed, freed = removed+n, freed+f
			if err != nil {
				errs = append(errs, err)
			}
		}
	}
	return removed, freed, errors.Join(errs...)
}

// homeRoot is one home root to walk: the legacy shared root (ws == "") and
// every workspace-partitioned root the template wrote (<root>/home/<ws>,
// expressed through the workspace placeholder, §8.8).
type homeRoot struct {
	path string
	ws   string
}

// homeRoots lists the home roots a round may walk. Each root is judged
// independently, so a round never reaches across workspaces.
func homeRoots(root string) []homeRoot {
	home := filepath.Join(root, homeDir)
	roots := []homeRoot{{path: home}}
	entries, err := readDirs(home)
	if err != nil {
		return roots
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		roots = append(roots, homeRoot{path: filepath.Join(home, name), ws: name})
	}
	return roots
}

// agentTrees is one home root this round may reclaim. multica and codex are
// the two state trees the rules below it walk, and the roots their deletions
// stay within; "" means the tree is absent or reached through a symbolic link,
// which the rules never follow.
type agentTrees struct {
	multica string
	codex   string
}

// homeRootsForRound drops the home roots this round must not touch — reached
// through a symbolic link, or inside the quiesce window — and settles the two
// state trees of the surviving roots. A partitioned root follows its
// workspace's verdict; the legacy shared root has no workspace and is probed
// on its own.
func (c *Collector) homeRootsForRound(ctx context.Context, root string) ([]agentTrees, error) {
	var (
		trees []agentTrees
		errs  []error
	)
	for _, home := range homeRoots(root) {
		if literal, err := c.literalPath(root, home.path); err != nil {
			errs = append(errs, err)
			continue
		} else if !literal {
			continue
		}
		busy := c.workspaceBusy(home.ws)
		if home.ws == "" {
			written, err := c.busy(ctx, home.path)
			if err != nil {
				errs = append(errs, err)
			}
			busy = written
		}
		if busy {
			c.skippedUnits++
			continue
		}
		var t agentTrees
		if literal, err := c.literalPath(root, filepath.Join(home.path, multicaDir)); err != nil {
			errs = append(errs, err)
		} else if literal {
			t.multica = filepath.Join(home.path, multicaDir)
		}
		if literal, err := c.literalPath(root, filepath.Join(home.path, codexDir)); err != nil {
			errs = append(errs, err)
		} else if literal {
			t.codex = filepath.Join(home.path, codexDir)
		}
		trees = append(trees, t)
	}
	return trees, errors.Join(errs...)
}

// expireAgentMemory reclaims node-local agent memory (hermes-state) with
// FOREMAN_AGENT_MEMORY_TTL; a zero TTL turns the rule off.
func (c *Collector) expireAgentMemory(ctx context.Context, homes []agentTrees) (int, int64, error) {
	if c.cfg.AgentMemoryTTL <= 0 {
		return 0, 0, nil
	}
	var (
		removed int
		freed   int64
		errs    []error
	)
	for _, home := range homes {
		if home.multica == "" {
			continue
		}
		profiles, err := readDirs(filepath.Join(home.multica, profilesDir))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, fmt.Errorf("scan profiles under %q: %w", home.multica, err))
		}
		for _, profile := range profiles {
			dir := filepath.Join(home.multica, profilesDir, profile.Name(), hermesStateDir)
			n, f, err := c.expireStores(ctx, home.multica, dir, c.cfg.AgentMemoryTTL)
			removed, freed = removed+n, freed+f
			if err != nil {
				errs = append(errs, err)
			}
		}
	}
	return removed, freed, errors.Join(errs...)
}

// expireStores reclaims stale store directories under dir. Stores nest under
// container directories upstream (<agent>/<profile>/<store>), so a directory
// holding regular files is one store entry — removed whole, never split —
// while a directory holding only subdirectories is a container and is
// descended into. The store roots and the profile roots themselves are never
// entries, so a profile emptied by the rule keeps its root.
func (c *Collector) expireStores(ctx context.Context, unit, dir string, ttl time.Duration) (int, int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("scan %q: %w", dir, err)
	}
	return c.expireStoreChildren(ctx, unit, dir, entries, ttl)
}

// expireStoreChildren applies the store-entry rule to one already-read
// directory level.
func (c *Collector) expireStoreChildren(ctx context.Context, unit, dir string, entries []fs.DirEntry, ttl time.Duration) (int, int64, error) {
	var (
		removed int
		freed   int64
		errs    []error
	)
	for _, e := range entries {
		if ctx.Err() != nil {
			break
		}
		if !e.IsDir() {
			continue // stores are directories; stray files at a container level stay
		}
		store := filepath.Join(dir, e.Name())
		children, err := os.ReadDir(store)
		if err != nil {
			errs = append(errs, fmt.Errorf("scan %q: %w", store, err))
			continue
		}
		if isContainer(children) {
			n, f, err := c.expireStoreChildren(ctx, unit, store, children, ttl)
			removed, freed = removed+n, freed+f
			if err != nil {
				errs = append(errs, err)
			}
			continue
		}
		n, ok := c.expire(ctx, unit, store, e.Name(), ttl)
		if !ok {
			continue
		}
		removed++
		freed += n
	}
	return removed, freed, errors.Join(errs...)
}

// isContainer reports whether entries are only subdirectories, i.e. the
// directory nests stores further down instead of being one. An empty
// directory is not a container: a store shell left behind is still judged by
// its own mtime.
func isContainer(entries []fs.DirEntry) bool {
	if len(entries) == 0 {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() {
			return false
		}
	}
	return true
}

// expireFiles deletes regular files under dir whose own mtime is older than
// ttl. ext narrows the rule to one suffix ("" = every file) and deep also
// walks subdirectories.
func (c *Collector) expireFiles(ctx context.Context, unit, dir, ext string, ttl time.Duration, deep bool) (int, int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("scan %q: %w", dir, err)
	}
	var (
		removed int
		freed   int64
		errs    []error
	)
	for _, e := range entries {
		if ctx.Err() != nil {
			break
		}
		path := filepath.Join(dir, e.Name())
		if e.IsDir() {
			if !deep {
				continue
			}
			n, f, err := c.expireFiles(ctx, unit, path, ext, ttl, deep)
			removed, freed = removed+n, freed+f
			if err != nil {
				errs = append(errs, err)
			}
			c.reapEmptyDir(ctx, unit, path, ttl)
			continue
		}
		if !e.Type().IsRegular() || (ext != "" && filepath.Ext(e.Name()) != ext) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			errs = append(errs, fmt.Errorf("stat %q: %w", path, err))
			continue
		}
		if !c.expired(info.ModTime(), ttl) {
			continue
		}
		n, err := c.delete(unit, path, e.Name(), "agent-state")
		if err != nil {
			if !isSymlinkSkip(err) {
				errs = append(errs, err)
			}
			continue
		}
		removed++
		freed += n
	}
	return removed, freed, errors.Join(errs...)
}

// reapEmptyDir removes dir when this round left it empty and its own mtime is
// past ttl. The mtime gate keeps a directory another process just created or
// wrote: only shells the rule can prove stale are removed.
func (c *Collector) reapEmptyDir(ctx context.Context, unit, dir string, ttl time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		return false
	}
	info, err := os.Stat(dir)
	if err != nil || !c.expired(info.ModTime(), ttl) {
		return false
	}
	if _, err := c.delete(unit, dir, filepath.Base(dir), "agent-state"); err != nil {
		if !isSymlinkSkip(err) {
			c.log.Warn("cache.gc.delete_failed", "node", c.cfg.Node, "path", dir, "err", err.Error())
		}
		return false
	}
	return true
}

// expire deletes path when its newest write is older than ttl, reporting
// whether it was removed. unit is the tree the path belongs to and the root
// the removal stays within.
func (c *Collector) expire(ctx context.Context, unit, path, name string, ttl time.Duration) (int64, bool) {
	usedAt, _, err := measure(ctx, path)
	if err != nil {
		c.log.Warn("cache.gc.measure_failed", "node", c.cfg.Node, "path", path, "err", err.Error())
		return 0, false
	}
	if !c.expired(usedAt, ttl) {
		return 0, false
	}
	n, err := c.delete(unit, path, name, "ttl")
	if err != nil {
		if !isSymlinkSkip(err) {
			c.log.Warn("cache.gc.delete_failed", "node", c.cfg.Node, "path", path, "err", err.Error())
		}
		return 0, false
	}
	return n, true
}

func (c *Collector) expired(usedAt time.Time, ttl time.Duration) bool {
	if usedAt.IsZero() {
		return false
	}
	return c.now().Sub(usedAt) > ttl
}

// errSymlinkSegment marks a path whose deletion was refused because a
// component of the path is a symbolic link.
var errSymlinkSegment = errors.New("symbolic link on the path")

// isSymlinkSkip reports whether err is a refusal to follow a symbolic link,
// which is a designed skip rather than a failed deletion.
func isSymlinkSkip(err error) bool {
	return errors.Is(err, errSymlinkSegment)
}

// delete removes path, which must stay inside unit — the state tree of the
// workspace that owns it. The removal goes through os.Root, whose fd is
// checked against unit's own lstat first, so a unit that is a link or was
// replaced after the scan is refused rather than handed another workspace's
// tree (§8.8: 不跨 workspace 清删). The literal-path pre-check only names the
// skip for the log; the confinement is the root's.
func (c *Collector) delete(unit, path, name, reason string) (int64, error) {
	rel, err := filepath.Rel(unit, path)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return 0, fmt.Errorf("refusing to delete %q outside %q", path, unit)
	}
	if link, err := linkedSegment(unit, path); err != nil {
		return 0, fmt.Errorf("inspect %q: %w", path, err)
	} else if link != "" {
		c.log.Warn("cache.gc.symlink_skipped", "node", c.cfg.Node, "path", path, "segment", link, "reason", reason)
		return 0, fmt.Errorf("%w: %q", errSymlinkSegment, link)
	}
	bytes := dirBytes(path)
	if err := removeWithin(unit, rel); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, nil // the tree is already gone
		}
		return 0, fmt.Errorf("remove %q: %w", path, err)
	}
	c.log.Debug("cache.gc.delete", "node", c.cfg.Node, "path", path, "name", name, "reason", reason, "freed_bytes", bytes)
	return bytes, nil
}

// removeWithin removes rel below unit. Every component is resolved inside the
// opened root, and the root is only used when its fd is the directory unit
// names: os.OpenRoot follows a link on the final component, so without the
// identity check a linked unit would hand the removal another tree.
func removeWithin(unit, rel string) error {
	root, err := os.OpenRoot(unit)
	if err != nil {
		return err
	}
	defer root.Close()
	opened, err := root.Stat(".")
	if err != nil {
		return err
	}
	named, err := os.Lstat(unit)
	if err != nil {
		return err
	}
	if !os.SameFile(opened, named) {
		return fmt.Errorf("%w: %q", errSymlinkSegment, unit)
	}
	return root.RemoveAll(rel)
}

func (c *Collector) report(st Stats) {
	c.log.Info("cache.gc",
		"node", c.cfg.Node,
		"skipped", st.Skipped,
		"freed_bytes", st.FreedBytes,
		"task_dirs", st.TaskDirs,
		"bare_repos", st.BareRepos,
		"skill_cache", st.SkillCache,
		"agent_state", st.AgentState,
		"agent_memory", st.AgentMemory,
		"cache_bytes", st.CacheBytes,
		"cache_measured", st.CacheMeasured,
	)
}

// isBookkeeping reports whether name is one of the state root's hidden
// bookkeeping directories, which the task-directory scan skips.
func isBookkeeping(name string) bool {
	switch name {
	case reposDir, snapshotStore, taskRootsDir, skillCacheDir:
		return true
	default:
		return false
	}
}

// readRepoEntries lists one workspace's repository entries. A fixed-render
// domain publishes each object as a symbolic link into its store, so the scan
// admits links as well as directories; the type is resolved by repoObject.
func readRepoEntries(path string) ([]fs.DirEntry, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	out := entries[:0]
	for _, e := range entries {
		if e.IsDir() || e.Type()&fs.ModeSymlink != 0 {
			out = append(out, e)
		}
	}
	return out, nil
}

func readDirs(path string) ([]fs.DirEntry, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	dirs := entries[:0]
	for _, e := range entries {
		if e.IsDir() {
			dirs = append(dirs, e)
		}
	}
	return dirs, nil
}

// measure returns the newest mtime and the total size of the tree at path
// (symlinks are not followed).
func measure(ctx context.Context, path string) (time.Time, int64, error) {
	var (
		newest time.Time
		bytes  int64
	)
	err := filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		if info.Mode().IsRegular() {
			bytes += info.Size()
		}
		return nil
	})
	if err != nil {
		return time.Time{}, 0, err
	}
	return newest, bytes, nil
}

// newestMtime returns the newest mtime in the tree at root, stopping as
// soon as a write newer than floor is seen (the quiesce probe).
func newestMtime(ctx context.Context, root string, floor time.Time) (time.Time, error) {
	var newest time.Time
	stop := errors.New("gc: quiesce hit")
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		if !floor.IsZero() && newest.After(floor) {
			return stop
		}
		return nil
	})
	if err != nil && !errors.Is(err, stop) {
		return time.Time{}, err
	}
	return newest, nil
}

// dirBytes sums the regular-file sizes of the tree at path.
func dirBytes(path string) int64 {
	var bytes int64
	_ = filepath.WalkDir(path, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if info.Mode().IsRegular() {
			bytes += info.Size()
		}
		return nil
	})
	return bytes
}
