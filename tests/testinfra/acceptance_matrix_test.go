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
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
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
	// anyTCToken finds every identity token a case header may use, current
	// or retired; the census then requires exactly one and requires it to be
	// current. The trailing guard keeps a descriptor such as `TC04-extra`
	// from reading as a second number instead of a malformed claim.
	anyTCToken = regexp.MustCompile(`\bTC(?:[0-9]{2}|-uat(?:-[a-z]+)+|-[A-Z]+(?:-[A-Z]+)*-[0-9]{2}|-tech-[a-z0-9]+(?:-[a-z0-9]+)*-[0-9]{2})\b`)
	designACID = regexp.MustCompile(`^V2-AC[0-9]{2}$`)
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

// leadingTCTokens reads the identity tokens a Go case declares in its leading
// comment block. The block is the only place the census reads prose, so a
// stale old number cannot hide in it.
func leadingTCTokens(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	var block strings.Builder
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "//") {
			break
		}
		block.WriteString(line)
		block.WriteByte('\n')
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return anyTCToken.FindAllString(block.String(), -1), nil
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

	dirEntries, err := os.ReadDir(acceptanceCases)
	if err != nil {
		t.Fatalf("read %s: %v", acceptanceCases, err)
	}

	covered := map[string]bool{}
	var reverse []string
	var caseFiles int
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
		if !strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, ".sh") {
			continue
		}
		id, numbered := caseTCID(name)
		if !numbered {
			reverse = append(reverse, name+" names no TC")
			continue
		}
		caseFiles++
		if designUATTCID.MatchString(id) {
			reverse = append(reverse, name+" is a technical case associated with the UAT number "+id)
			continue
		}
		if _, defined := entries[id]; !defined {
			reverse = append(reverse, name+" is named after "+id+", which the design does not define")
			continue
		}
		if strings.HasSuffix(name, ".go") {
			tokens, err := leadingTCTokens(filepath.Join(acceptanceCases, name))
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			declared := map[string]bool{}
			for _, token := range tokens {
				declared[token] = true
			}
			switch len(declared) {
			case 0:
				reverse = append(reverse, name+" declares no TC in its leading comment")
				continue
			case 1:
			default:
				ids := make([]string, 0, len(declared))
				for token := range declared {
					ids = append(ids, token)
				}
				reverse = append(reverse, name+" declares more than one affiliation: "+strings.Join(ids, ", "))
				continue
			}
			for token := range declared {
				if token != id {
					reverse = append(reverse, name+" declares "+token+", but its filename claims "+id)
					continue
				}
			}
			if _, defined := entries[id]; !defined {
				continue
			}
			covered[id] = true
		}
		// An observation script supplements a judgement; it does not build
		// the scenario, so it never counts as the evidence a TC needs.
	}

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
