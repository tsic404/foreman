// The acceptance matrix joins a criterion to its case by one key: the TC
// number. This census walks it both ways and applies the design's census rules
// (docs/03-acceptance.md「技术验收清点」at the pinned revision): a technical P0
// without evidence and any reverse drift fail the run, while a P1/P2 entry
// without evidence is recorded and the run continues. The design host is
// LAN-only, so its acceptance document travels as a commit-pinned bundle under
// testdata; an input whose HEAD is not the pinned revision fails, never skips,
// because a skipped census is a green step that decides nothing.
package testinfra

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// acceptanceCases is the implementation side of the matrix, relative to this
// package's own directory (the working directory of a `go test` run).
const acceptanceCases = "../acceptance"

// acceptanceMatrixDesignAnchor is the design revision the census judges
// against. Pinning it is what makes the verdict reproducible: the same tree
// must decide the same way. Refresh it with `make acceptance-census-refresh`
// when the design moves and the cases follow.
const acceptanceMatrixDesignAnchor = "4b1de39c8de0466bc0a6c6ae33f272645eecb4a4"

// acceptanceFixtures are shared helpers and repo-side guards, not cases: the
// helpers build the scenarios the numbered files judge, and the guards pin
// this repository's own artifacts; neither claims a TC of their own. The UAT
// suite is judged by real deployment journeys, so its carriers are not part of
// the technical census either.
var acceptanceFixtures = map[string]bool{
	"deploy_manifest_client_runtime_guard_test.go":        true,
	"deploy_manifest_control_plane_scratch_guard_test.go": true,
	"deploy_manifest_node_cache_identity_guard_test.go":   true,
	"deploy_manifest_probe_window_guard_test.go":          true,
	"deploy_manifest_runtime_declaration_guard_test.go":   true,
	"gc_authority_helpers_test.go":                        true,
	"harness_test.go":                                     true,
	"images_foreman_runtime_guard_test.go":                true,
	"multi_shared_helpers_test.go":                        true,
	"multiws_harness_test.go":                             true,
	"probe_session_helpers_test.go":                       true,
	"uat-lib.sh":                                          true,
	"uat-scenarios.sh":                                    true,
	"uat_run_status_guard_test.go":                        true,
	"uat_scenarios_carrier_test.go":                       true,
	"v2_fixed_helpers_test.go":                            true,
}

// acceptanceRegression is the retired implementation-specific suite: its
// cases test a Job-template, policy and naming model that 01-scope's V2
// non-goals replace with the fixed carrier and its execution adapter. They
// stay executable as independent regression, but they are not technical
// acceptance input and claim no TC.
var acceptanceRegression = map[string]bool{
	"regression_job_01_baseline_test.go":               true,
	"regression_job_05_template_verbatim_test.go":      true,
	"regression_job_06_deploy_required_volume_test.go": true,
	"regression_job_06_startup_failures_test.go":       true,
	"regression_job_07_risk_disclosure_test.go":        true,
	"regression_job_10_policy_tiers_test.go":           true,
	"regression_job_11_resource_axis_test.go":          true,
	"regression_job_12_capability_axis_test.go":        true,
	"regression_job_13_policy_loading_test.go":         true,
	"regression_job_14_policy_scope_test.go":           true,
	"regression_multiws_08_template_render_test.go":    true,
	"regression_name_01_sources_test.go":               true,
	"regression_name_02_normalization_test.go":         true,
	"regression_node_selector_01_axis_test.go":         true,
	"regression_ownership_01_forced_keys_test.go":      true,
	"regression_pipeline_01_order_test.go":             true,
	"regression_policy_keys_01_resolution_test.go":     true,
	"regression_policy_workspace_keys_01_test.go":      true,
	"regression_project_identity_01_sources_test.go":   true,
}

var (
	// designHeading matches any Markdown heading and captures its level and
	// text. The census needs the level to end a case at the next heading of
	// the same or a higher rank.
	designHeading = regexp.MustCompile(`^(#{1,6})\s+(.+)$`)
	// designTCHeading is a case title: exactly three hashes, exactly one
	// space, then the number and nothing else (design `### TC01`).
	designTCHeading = regexp.MustCompile(`^### (\S+)$`)
	// designTechTCID is a technical number: TC + two digits, or TC- followed
	// by uppercase letter segments and a final two-digit segment.
	designTechTCID = regexp.MustCompile(`^TC(?:[0-9]{2}|-[A-Z]+(?:-[A-Z]+)*-[0-9]{2})$`)
	// designUATTCID is a UAT number: TC-uat- followed by lowercase segments.
	designUATTCID = regexp.MustCompile(`^TC-uat(?:-[a-z]+)+$`)
	// declarationPrefix matches a leading comment line's first word when it
	// begins with a design number. The number has to be the whole word: a
	// suffix such as `TC05-extra` is reported as a malformed claim instead of
	// being truncated to TC05.
	declarationPrefix = regexp.MustCompile(`^(TC(?:[0-9]{2}|-uat(?:-[a-z]+)+|-[A-Z]+(?:-[A-Z]+)*-[0-9]{2}|-tech-[a-z0-9]+(?:-[a-z0-9]+)*-[0-9]{2}))(.*)$`)
	designACID        = regexp.MustCompile(`^V2-AC[0-9]{2}$`)
	// designDeclaration is the single line that states both the affiliation
	// and the priority inside a TC section. A trailing `；说明` is allowed
	// after the priority and before the full stop.
	designDeclaration = regexp.MustCompile(`^- 归属：((?:V2-AC[0-9]{2})(?:、V2-AC[0-9]{2})*)；优先级 (P[0-2])(?:；[^；;]+)?。$`)
)

// designEntry is one checked-in TC entry: its priority and affiliations.
type designEntry struct {
	id           string
	priority     string
	affiliations []string
	uat          bool
}

// parseDesignMatrix reads the design's TC entries. Every heading that starts
// with `TC` is a case title, except the level-2 `TC-tech：` grouping titles.
// The reader fails on anything it cannot decide — a heading with the wrong
// level, a malformed number, a repeated number, a missing or repeated
// declaration — because a silently dropped entry or a softened P0 is exactly
// what the census exists to catch.
func parseDesignMatrix(path string, raw []byte) (map[string]designEntry, []string, []string, error) {
	entries := make(map[string]designEntry)
	defined := make(map[string]bool)
	var order []string
	var acs []string

	var current *designEntry
	var body []string
	level := 0

	closeEntry := func() error {
		if current == nil {
			return nil
		}
		var declarations []string
		var priorityLines int
		for _, line := range body {
			if strings.HasPrefix(line, "- 归属：") {
				declarations = append(declarations, line)
			}
			if strings.Contains(line, "优先级") {
				priorityLines++
			}
		}
		if len(declarations) != 1 {
			return fmt.Errorf("%s: entry %s has %d affiliation/priority lines: want exactly one", path, current.id, len(declarations))
		}
		if priorityLines != 1 {
			return fmt.Errorf("%s: entry %s states priority %d times: want exactly one, so a P0 cannot be softened into a recorded gap", path, current.id, priorityLines)
		}
		match := designDeclaration.FindStringSubmatch(declarations[0])
		if match == nil {
			return fmt.Errorf("%s: entry %s has a declaration the census cannot read: %q", path, current.id, declarations[0])
		}
		for _, ac := range strings.Split(match[1], "、") {
			if !designACID.MatchString(ac) {
				return fmt.Errorf("%s: entry %s names a malformed affiliation %q", path, current.id, ac)
			}
			current.affiliations = append(current.affiliations, ac)
		}
		current.priority = match[2]
		entries[current.id] = *current
		order = append(order, current.id)
		current, body = nil, nil
		return nil
	}

	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if match := designHeading.FindStringSubmatch(trimmed); match != nil {
			headingLevel := len(match[1])
			text := strings.TrimSpace(match[2])
			if strings.HasPrefix(text, "TC") {
				if headingLevel == 2 && strings.HasPrefix(text, "TC-tech：") {
					// The grouping heading is the one TC-prefixed title
					// that is not a case.
					if err := closeEntry(); err != nil {
						return nil, nil, nil, err
					}
					level = headingLevel
					continue
				}
				caseMatch := designTCHeading.FindStringSubmatch(trimmed)
				if caseMatch == nil {
					return nil, nil, nil, fmt.Errorf("%s: heading %q is TC-prefixed but not `### <number>`: the entry would leave the design side silently", path, trimmed)
				}
				id := caseMatch[1]
				if !designTechTCID.MatchString(id) && !designUATTCID.MatchString(id) {
					return nil, nil, nil, fmt.Errorf("%s: heading %q names a number the census cannot read", path, trimmed)
				}
				if err := closeEntry(); err != nil {
					return nil, nil, nil, err
				}
				if _, seen := entries[id]; seen {
					return nil, nil, nil, fmt.Errorf("%s: entry %s appears again: numbers are globally unique, so a second entry is a defect", path, id)
				}
				current = &designEntry{id: id, uat: designUATTCID.MatchString(id)}
				level = headingLevel
				continue
			}
			if acMatch := strings.TrimSpace(strings.SplitN(text, "　", 2)[0]); designACID.MatchString(acMatch) {
				if err := closeEntry(); err != nil {
					return nil, nil, nil, err
				}
				if !defined[acMatch] {
					defined[acMatch] = true
					acs = append(acs, acMatch)
				}
				level = headingLevel
				continue
			}
			if headingLevel <= 3 {
				if err := closeEntry(); err != nil {
					return nil, nil, nil, err
				}
				level = headingLevel
			}
			continue
		}
		if current != nil && level >= 3 {
			body = append(body, trimmed)
		}
	}
	if err := closeEntry(); err != nil {
		return nil, nil, nil, err
	}
	return entries, order, acs, nil
}

// caseTCID reads the TC number a case's filename claims: the design id with
// `_` in place of `-`, optionally followed by a descriptor. `tc01_...` is
// TC01, `tc_job_08_...` is TC-JOB-08.
// caseFileTC maps a case file whose name states its responsibility to the
// design number it judges. The file is still the census key: a rename is a
// mapping change, not an exemption, and an entry naming a TC the design does
// not define still fails the run. The mapping is the whole migration surface —
// a renamed file that is missing here reports `names no TC`.
var caseFileTC = map[string]string{
	"resume_claim_test.go":             "TC06",
	"payload_face_census_test.go":      "TC07",
	"cache_reuse_cluster.sh":           "TC09",
	"cache_reuse_carrier_test.go":      "TC09",
	"cache_partition_fsck_cluster.sh":  "TC11",
	"cache_partition_carrier_test.go":  "TC11",
	"session_plane_test.go":            "TC-JOB-11",
	"cache_reuse_affinity_test.go":     "TC09",
	"cache_partition_checkout_test.go": "TC11",
}

func caseTCID(name string) (string, bool) {
	if id, ok := caseFileTC[name]; ok {
		return id, true
	}
	base := name
	switch {
	case strings.HasSuffix(base, "_test.go"):
		base = strings.TrimSuffix(base, "_test.go")
	case strings.HasSuffix(base, ".sh"):
		base = strings.TrimSuffix(base, ".sh")
	default:
		return "", false
	}
	parts := strings.Split(base, "_")
	if len(parts) < 2 || parts[0] != "tc" && !strings.HasPrefix(parts[0], "tc") {
		return "", false
	}
	if rest := strings.TrimPrefix(parts[0], "tc"); rest != "" {
		if len(rest) == 2 && isDigits(rest) {
			return "TC" + rest, true
		}
		return "", false
	}
	if len(parts) < 4 {
		return "", false
	}
	for i := 2; i < len(parts); i++ {
		if len(parts[i]) == 2 && isDigits(parts[i]) {
			return "TC-" + strings.ToUpper(strings.Join(parts[1:i+1], "-")), true
		}
	}
	return "", false
}

// isDigits reports whether s is one or more ASCII digits.
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// leadingTCDeclarations reads the formal affiliations a Go case declares. Only
// the first word of a leading comment line can declare a number (`// TC05
// ...`); a number mentioned inside a sentence is prose, not a claim. A first
// word that starts with a number but carries a suffix (`TC05-extra`) is
// reported as malformed, so it can never be truncated into a valid one.
func leadingTCDeclarations(path string) (declared, malformed []string, err error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = file.Close() }()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "//") {
			break
		}
		fields := strings.Fields(strings.TrimPrefix(line, "//"))
		if len(fields) == 0 || !strings.HasPrefix(fields[0], "TC") {
			continue
		}
		match := declarationPrefix.FindStringSubmatch(fields[0])
		if match == nil || continuation(match[2]) {
			malformed = append(malformed, fields[0])
			continue
		}
		declared = append(declared, match[1])
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, err
	}
	return declared, malformed, nil
}

// continuation reports whether the text right after a matched number makes it
// part of a longer word instead of a complete design number.
func continuation(rest string) bool {
	if rest == "" {
		return false
	}
	switch c := rest[0]; {
	case c >= '0' && c <= '9', c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c == '_' || c == '-':
		return true
	}
	return false
}

// fileHasExecutableTest reports whether `go test` would discover a test in the
// file the required CI entry compiles: the file must be selected by that
// entry's build, and it must declare a top-level `func TestXxx(t *testing.T)`.
// Comments, the TestMain entry point (the *testing.M signature), files the
// race build excludes and names the go command does not discover carry no case.
func fileHasExecutableTest(path string) (bool, error) {
	dir, name := filepath.Split(path)
	dir = strings.TrimSuffix(dir, string(filepath.Separator))
	if dir == "" {
		dir = "."
	}
	ctxt := ciTestBuildContext()
	selected, err := ctxt.MatchFile(dir, name)
	if err != nil {
		return false, err
	}
	if !selected {
		return false, nil
	}
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		return false, err
	}
	scope := testingScopeOf(file)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || !isDiscoveredTest(fn, scope) {
			continue
		}
		return true, nil
	}
	return false, nil
}

// ciTestBuildContext mirrors the file selection of the required CI entry:
// .github/workflows/pr-check.yml runs `go test -race ./...`, and the go
// command adds `race` as a tool tag for that run. A file guarded by
// `//go:build !race` therefore never runs in CI and cannot carry a case here.
func ciTestBuildContext() build.Context {
	ctxt := build.Default
	ctxt.ToolTags = append(append([]string{}, ctxt.ToolTags...), "race")
	return ctxt
}

// testingScope is how one file reaches the standard library's testing package:
// the identifier bound by each plain or aliased import, and whether a dot
// import brings T into scope unqualified. The census resolves the selector
// through this scope instead of matching the literal name "testing", so
// `import tstd "testing"` still yields a valid `func TestXxx(t *tstd.T)`.
type testingScope struct {
	names map[string]bool
	dot   bool
}

// testingScopeOf reads the file's imports. A selector whose package is not the
// standard testing package cannot be the type the generated test main passes,
// so it never counts as a test.
func testingScopeOf(file *ast.File) testingScope {
	scope := testingScope{names: map[string]bool{}}
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil || path != "testing" {
			continue
		}
		switch {
		case spec.Name == nil:
			scope.names["testing"] = true
		case spec.Name.Name == ".":
			scope.dot = true
		case spec.Name.Name == "_":
			// A blank import binds no identifier, so it names no type.
		default:
			scope.names[spec.Name.Name] = true
		}
	}
	return scope
}

// isDiscoveredTest matches the go command's test discovery (isTest and
// checkTestFunc in cmd/go/internal/load): the rune after "Test" must not be a
// Unicode lowercase letter, which is why a compiling `Testé` is not a test,
// and the signature must be `func TestXxx(t *testing.T)` — no results, no type
// parameters, exactly one parameter of that pointer type, resolved through the
// file's imports. TestMain is special only through that signature: with
// *testing.M it is the package entry point and carries no case, while
// `func TestMain(t *testing.T)` is discovered and run as an ordinary test.
func isDiscoveredTest(fn *ast.FuncDecl, scope testingScope) bool {
	name := fn.Name.Name
	if !strings.HasPrefix(name, "Test") {
		return false
	}
	if rest := name[len("Test"):]; rest != "" {
		first, _ := utf8.DecodeRuneInString(rest)
		if unicode.IsLower(first) {
			return false
		}
	}
	if fn.Type.TypeParams != nil && len(fn.Type.TypeParams.List) > 0 {
		return false
	}
	if fn.Type.Results != nil && len(fn.Type.Results.List) > 0 {
		return false
	}
	params := fn.Type.Params
	if params == nil || len(params.List) != 1 || len(params.List[0].Names) > 1 {
		return false
	}
	star, ok := params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch typed := star.X.(type) {
	case *ast.SelectorExpr:
		pkg, ok := typed.X.(*ast.Ident)
		return ok && typed.Sel.Name == "T" && scope.names[pkg.Name]
	case *ast.Ident:
		return scope.dot && typed.Name == "T"
	default:
		return false
	}
}

// acceptanceScan is the implementation side of the census over one case
// directory: the design numbers with executable evidence and the reverse drift.
type acceptanceScan struct {
	covered   map[string]bool
	reverse   []string
	caseFiles int
}

// scanAcceptanceCases decides, from the files themselves, which design TCs
// have executable evidence and which files drift. A behavior-named test takes
// the one number its leading declaration names; a numbered filename stays a
// redundant claim that has to agree. Only a `_test.go` with a discoverable
// test can carry a case, so a helper file never clears a gap.
func scanAcceptanceCases(dir string, defined map[string]bool) (acceptanceScan, error) {
	scan := acceptanceScan{covered: map[string]bool{}}
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		return scan, err
	}
	for _, entry := range dirEntries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if acceptanceFixtures[name] || acceptanceRegression[name] {
			continue
		}
		// The UAT suite is a real-deployment journey, not a technical
		// case: its carriers are out of this census.
		if strings.HasPrefix(name, "uat-") || strings.HasPrefix(name, "uat_") {
			continue
		}
		testFile := strings.HasSuffix(name, "_test.go")
		script := strings.HasSuffix(name, ".sh")
		if !testFile && !script {
			if strings.HasSuffix(name, ".go") {
				scan.reverse = append(scan.reverse, name+" is not a _test.go file, so a helper cannot carry a case")
			}
			continue
		}
		fileID, numbered := caseTCID(name)
		var id string
		if testFile {
			declared, malformed, err := leadingTCDeclarations(filepath.Join(dir, name))
			if err != nil {
				return scan, fmt.Errorf("read %s: %w", name, err)
			}
			if len(malformed) > 0 {
				scan.reverse = append(scan.reverse,
					name+" declares "+strings.Join(malformed, ", ")+", which is not a complete design number")
				continue
			}
			unique := uniqueStrings(declared)
			switch {
			case len(unique) > 1:
				scan.reverse = append(scan.reverse,
					name+" declares more than one affiliation: "+strings.Join(unique, ", "))
				continue
			case len(unique) == 1 && numbered && unique[0] != fileID:
				scan.reverse = append(scan.reverse,
					name+" declares "+unique[0]+", but its filename claims "+fileID)
				continue
			case len(unique) == 1:
				id = unique[0]
			case numbered:
				// A numbered filename is not evidence on its own: the old
				// format stays valid only with a matching header declaration.
				scan.reverse = append(scan.reverse, name+" declares no TC in its leading comment")
				continue
			default:
				scan.reverse = append(scan.reverse, name+" names no TC")
				continue
			}
			hasTest, err := fileHasExecutableTest(filepath.Join(dir, name))
			if err != nil {
				return scan, fmt.Errorf("read %s: %w", name, err)
			}
			if !hasTest {
				scan.reverse = append(scan.reverse, name+" has no executable Go test")
				continue
			}
		} else {
			if !numbered {
				scan.reverse = append(scan.reverse, name+" names no TC")
				continue
			}
			id = fileID
		}
		scan.caseFiles++
		if designUATTCID.MatchString(id) {
			scan.reverse = append(scan.reverse,
				name+" is a technical case associated with the UAT number "+id)
			continue
		}
		if !defined[id] {
			scan.reverse = append(scan.reverse, name+" declares "+id+", which the design does not define")
			continue
		}
		if testFile {
			scan.covered[id] = true
		}
	}
	return scan, nil
}

// uniqueStrings returns the distinct values in order, sorted for a stable
// diagnostic.
func uniqueStrings(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if seen[value] {
			continue
		}
		seen[value] = true
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

// acceptanceMatrixBundlePath names the carried design snapshot.
func acceptanceMatrixBundlePath() string {
	return filepath.Join("testdata", "foreman-design-"+acceptanceMatrixDesignAnchor[:7]+".bundle")
}

// acceptanceMatrixDesignDir resolves the design checkout the census reads:
// FOREMAN_DESIGN_DIR when set, the carried bundle otherwise. Either way its
// HEAD must be the pinned revision, so a changed snapshot cannot change the
// verdict.
func acceptanceMatrixDesignDir(t *testing.T) (string, error) {
	t.Helper()
	if candidate := os.Getenv("FOREMAN_DESIGN_DIR"); candidate != "" {
		if info, err := os.Stat(filepath.Join(candidate, "docs", "03-acceptance.md")); err != nil || info.IsDir() {
			return "", fmt.Errorf("%s is not a tsic/foreman-design checkout", candidate)
		}
		return candidate, acceptanceMatrixCheckAnchor(candidate)
	}
	dir, err := acceptanceMatrixCloneBundle(t)
	if err != nil {
		return "", err
	}
	return dir, acceptanceMatrixCheckAnchor(dir)
}

// acceptanceMatrixCloneBundle unpacks the carried bundle into a temp dir.
func acceptanceMatrixCloneBundle(t *testing.T) (string, error) {
	t.Helper()
	dir := t.TempDir()
	bundle := acceptanceMatrixBundlePath()
	if out, err := exec.Command("git", "clone", "--quiet", bundle, dir).CombinedOutput(); err != nil {
		return "", fmt.Errorf("clone the carried design bundle %s: %v\n%s", bundle, err, out)
	}
	return dir, nil
}

// acceptanceMatrixCheckAnchor rejects any input whose HEAD is not the pin.
func acceptanceMatrixCheckAnchor(dir string) error {
	out, err := exec.Command("git", "-C", dir, "rev-parse", "HEAD").Output()
	if err != nil {
		return fmt.Errorf("read HEAD at %s (is it a git checkout?): %v", dir, err)
	}
	if got := strings.TrimSpace(string(out)); got != acceptanceMatrixDesignAnchor {
		return fmt.Errorf("%s is at %s, want the pinned revision %s (run `make acceptance-census-refresh` when the design moves)", dir, got, acceptanceMatrixDesignAnchor)
	}
	return nil
}

// acceptanceMatrixOutcome is what one census observation decides.
type acceptanceMatrixOutcome int

const (
	// outcomeClear means the observation decides nothing.
	outcomeClear acceptanceMatrixOutcome = iota
	// outcomeRecorded is a gap the gate logs while the run continues.
	outcomeRecorded
	// outcomeBlocking fails the run.
	outcomeBlocking
)

// acceptanceMatrixObservation is one census result: a TC with or without
// evidence, or a case pointing at a number the design does not define.
type acceptanceMatrixObservation struct {
	hasEvidence bool
	isReverse   bool
	priority    string
}

// acceptanceMatrixVerdict applies the design's gate to one observation:
// reverse drift always blocks, a TC without evidence blocks at P0, is
// recorded at P1/P2, and evidence clears it.
func acceptanceMatrixVerdict(o acceptanceMatrixObservation) acceptanceMatrixOutcome {
	switch {
	case o.isReverse:
		return outcomeBlocking
	case o.hasEvidence:
		return outcomeClear
	case o.priority == "P0":
		return outcomeBlocking
	default:
		return outcomeRecorded
	}
}

// TestAcceptanceMatrixIsBidirectionallyClosed is the census gate: design TC
// numbers and implementation case names must name each other.
func TestAcceptanceMatrixIsBidirectionallyClosed(t *testing.T) {
	designDir, err := acceptanceMatrixDesignDir(t)
	if err != nil {
		t.Fatal(err)
	}
	designPath := filepath.Join(designDir, "docs", "03-acceptance.md")
	raw, err := os.ReadFile(designPath)
	if err != nil {
		t.Fatalf("read the design's TC entries: %v", err)
	}

	entries, designOrder, acs, err := parseDesignMatrix(designPath, raw)
	if err != nil {
		t.Fatal(err)
	}
	var techCount, p0Count, uatCount int
	definedACs := make(map[string]bool, len(acs))
	for _, ac := range acs {
		definedACs[ac] = true
	}
	for _, id := range designOrder {
		entry := entries[id]
		if entry.uat {
			uatCount++
			continue
		}
		techCount++
		if entry.priority == "P0" {
			p0Count++
		}
		for _, ac := range entry.affiliations {
			if !definedACs[ac] {
				t.Errorf("%s: entry %s names %s, which the document does not define", designPath, id, ac)
			}
		}
	}
	if techCount == 0 {
		t.Fatalf("no technical TC entries in %s: the document changed shape", designPath)
	}
	if p0Count == 0 {
		t.Fatalf("no technical P0 entries in %s: the priority field no longer parses", designPath)
	}

	defined := make(map[string]bool, len(entries))
	for id := range entries {
		defined[id] = true
	}
	scan, err := scanAcceptanceCases(acceptanceCases, defined)
	if err != nil {
		t.Fatalf("scan %s: %v", acceptanceCases, err)
	}
	covered := scan.covered
	reverse := scan.reverse
	caseFiles := scan.caseFiles

	var blockingTCs, recordedTCs []string
	for _, id := range designOrder {
		entry := entries[id]
		if entry.uat {
			continue
		}
		switch acceptanceMatrixVerdict(acceptanceMatrixObservation{hasEvidence: covered[id], priority: entry.priority}) {
		case outcomeBlocking:
			blockingTCs = append(blockingTCs, id)
		case outcomeRecorded:
			recordedTCs = append(recordedTCs, id)
		}
	}
	if verdict := acceptanceMatrixVerdict(acceptanceMatrixObservation{isReverse: true}); verdict != outcomeBlocking {
		t.Fatalf("reverse drift must be a blocking finding, got %v", verdict)
	}

	for _, id := range blockingTCs {
		t.Errorf("%s (P0) has no case under tests/acceptance: a P0 entry without evidence fails the gate", id)
	}
	for _, drift := range reverse {
		t.Errorf("reverse drift: %s", drift)
	}
	t.Logf("censused %d technical TCs (%d P0), %d UAT TCs and %d V2-ACs against %d numbered case files at %s", techCount, p0Count, uatCount, len(acs), caseFiles, acceptanceMatrixDesignAnchor[:7])
	if len(blockingTCs) > 0 {
		t.Logf("P0 without a case (blocking): %s", strings.Join(blockingTCs, ", "))
	}
	if len(recordedTCs) > 0 {
		t.Logf("P1/P2 without a case (recorded, not blocking): %s", strings.Join(recordedTCs, ", "))
	}
	if len(reverse) > 0 {
		t.Logf("reverse drift (blocking): %s", strings.Join(reverse, "; "))
	}

	if findings := len(blockingTCs) + len(reverse); findings > 0 {
		t.Fatalf("%d blocking matrix findings: %d P0 entries without evidence, %d reverse drift", findings, len(blockingTCs), len(reverse))
	}
}
