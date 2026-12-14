// Parser cases for the census gate: the filename, header and design readers
// decide every verdict the gate issues, so their edges are pinned here rather
// than discovered by a silently degraded census.
package testinfra

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

func TestCaseTCID(t *testing.T) {
	cases := []struct {
		name   string
		wantID string
		wantOK bool
	}{
		{"tc01_readiness_test.go", "TC01", true},
		{"tc_job_08_fixed_carrier_test.go", "TC-JOB-08", true},
		{"tc_auth_11_token_lifecycle_test.go", "TC-AUTH-11", true},
		{"tc_model_09_relay_test.go", "TC-MODEL-09", true},
		{"tc12_download_isolation_test.go", "TC12", true},
		{"tc09_cache_01_cluster.sh", "TC09", true},
		{"cache_reuse_cluster.sh", "TC09", true},
		{"cache_reuse_carrier_test.go", "TC09", true},
		{"cache_partition_fsck_cluster.sh", "TC11", true},
		{"cache_partition_carrier_test.go", "TC11", true},
		{"resume_claim_test.go", "TC06", true},
		{"payload_face_census_test.go", "TC07", true},
		{"session_plane_test.go", "TC-JOB-11", true},
		{"tc_job_09_download_test.go", "TC-JOB-09", true},
		{"uat-lib.sh", "", false},
		{"uat-recovery-01-cluster.sh", "", false},
		{"deploy_shared_state_probe_test.go", "", false},
		{"tc_short_test.go", "", false},
		{"tc_job_8_short_test.go", "", false},
		{"tc_job_008_long_test.go", "", false},
		{"misc_tc01_test.go", "", false},
		{"tc01_test.go.bak", "", false},
	}
	for _, tc := range cases {
		gotID, gotOK := caseTCID(tc.name)
		if gotID != tc.wantID || gotOK != tc.wantOK {
			t.Errorf("caseTCID(%q) = (%q, %v), want (%q, %v)", tc.name, gotID, gotOK, tc.wantID, tc.wantOK)
		}
	}
}

func TestACaseHeader__DeclaresOnlyALineInitialWholeNumber(t *testing.T) {
	cases := []struct {
		name      string
		content   string
		declared  []string
		malformed []string
	}{
		{
			name:     "a line that starts with the number declares it",
			content:  "// TC01 covers the readiness face.\npackage acceptance\n",
			declared: []string{"TC01"},
		},
		{
			name:    "a mention inside a sentence is prose, not a declaration",
			content: "// See TC05 for the related behavior.\npackage acceptance\n",
		},
		{
			name:      "a suffixed number is reported instead of truncated",
			content:   "// TC05-extra covers another face.\npackage acceptance\n",
			malformed: []string{"TC05-extra"},
		},
		{
			name:      "a run-together suffix is reported too",
			content:   "// TC05extra covers another face.\npackage acceptance\n",
			malformed: []string{"TC05extra"},
		},
		{
			name:     "punctuation after the number keeps it whole",
			content:  "// TC09's carrier marks the face.\n// TC06: a colon form.\npackage acceptance\n",
			declared: []string{"TC09", "TC06"},
		},
		{
			name:    "numbers outside the leading block do not count",
			content: "package acceptance\n\n// TC01 appears too late.\n",
		},
		{
			name:    "AC references are not TC numbers",
			content: "// Assembly evidence for V2-AC01 and V2-AC12.\npackage acceptance\n",
		},
		{
			name:    "a blank first line ends the block",
			content: "\n// TC01\npackage acceptance\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "case_test.go")
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("write fixture: %v", err)
			}
			declared, malformed, err := leadingTCDeclarations(path)
			if err != nil {
				t.Fatalf("leadingTCDeclarations: %v", err)
			}
			if !slices.Equal(declared, tc.declared) {
				t.Errorf("declared = %v, want %v", declared, tc.declared)
			}
			if !slices.Equal(malformed, tc.malformed) {
				t.Errorf("malformed = %v, want %v", malformed, tc.malformed)
			}
		})
	}
}

// TestTheCensusScan__RequiresAFormalDeclarationAndADiscoverableTest pins the
// census verdicts with compilable source fixtures: a real test counts, while a
// name the go command does not discover (a Unicode lowercase suffix), a file
// the CI entry's race build excludes, the TestMain entry point, a
// commented-out function, a signature the go command rejects and a non-test
// file do not clear a gap. An import alias for the standard testing package is
// still a real test, and `func TestMain(t *testing.T)` is an ordinary test.
func TestTheCensusScan__RequiresAFormalDeclarationAndADiscoverableTest(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	// Every fixture is a compilable Go file: the header declares the number,
	// then the package and the testing import the test itself needs.
	const testingImport = "package acceptance\n\nimport \"testing\"\n\n"
	// A behavior-named case with a discoverable test declares its number.
	write("release_impact_test.go", "// TC05 the impact face.\n"+testingImport+"func TestImpact(t *testing.T) {}\n")
	// The numbered filename is a legal old claim only when the header agrees.
	write("tc07_old_format_test.go", "// TC07 the old numbered form.\n"+testingImport+"func TestOld(t *testing.T) {}\n")
	// A test only the race build selects still runs in CI: the required entry
	// is `go test -race ./...`.
	write("race_only_test.go", "// TC06 the race-only face.\n//go:build race\n\n"+testingImport+"func TestRacing(t *testing.T) {}\n")
	// The numbered filename alone is not evidence.
	write("tc08_no_header_test.go", "// The old numbered form without a declaration.\n"+testingImport+"func TestNoHeader(t *testing.T) {}\n")
	// A numbered filename whose header only mentions another number declares nothing.
	write("tc09_mention_test.go", "// Covers TC12 in prose only.\n"+testingImport+"func TestMention(t *testing.T) {}\n")
	// A mention in a behavior-named file is prose.
	write("mention_only_test.go", "// See TC12 for the related behavior.\n"+testingImport+"func TestProse(t *testing.T) {}\n")
	// A suffixed number must not be truncated into a claim.
	write("bad_suffix_test.go", "// TC05-extra is a malformed claim.\n"+testingImport+"func TestSuffix(t *testing.T) {}\n")
	// TestMain(*testing.M) is the package entry point, not a case.
	write("entry_only_test.go", "// TC09 the entry point only.\n"+testingImport+"func TestMain(m *testing.M) { m.Run() }\n")
	// Only TestMain(*testing.M) is the package entry point. With the ordinary
	// *testing.T signature the go command discovers TestMain as a test, so it
	// must carry a case. The external test package keeps both fixtures
	// buildable in one directory.
	write("testmain_as_test_test.go", "// TC20 TestMain with the ordinary test signature.\npackage acceptance_test\n\nimport \"testing\"\n\nfunc TestMain(t *testing.T) {}\n")
	// A function shape inside a comment is not a test.
	write("comment_shape_test.go", "// TC09 a comment only.\npackage acceptance\n\n/*\nfunc TestFake(t *testing.T) {}\n*/\n")
	// A file excluded by a build tag the current build sets carries no case.
	write("excluded_test.go", "// TC09 build-excluded\n//go:build ignore\n\n"+testingImport+"func TestExcluded(t *testing.T) {}\n")
	// "é" is a Unicode lowercase letter to the go command's isTest, so this
	// compiling function is not discovered as a test.
	write("unicode_lowercase_test.go", "// TC09 the Unicode lowercase suffix.\n"+testingImport+"func Testé(t *testing.T) {}\n")
	// The required CI entry runs with the race tool tag, so a `!race` file is
	// never compiled there and its test carries no case.
	write("race_excluded_test.go", "// TC09 the race-excluded face.\n//go:build !race\n\n"+testingImport+"func TestNotRacing(t *testing.T) {}\n")
	// An alias for the standard testing package is the same type: this test
	// is valid and must count.
	write("alias_import_test.go", "// TC14 the aliased testing import.\npackage acceptance\n\nimport tstd \"testing\"\n\nfunc TestAliased(t *tstd.T) {}\n")
	// A dot import brings T into scope unqualified; the signature is still
	// `func TestXxx(t *testing.T)`.
	write("dot_import_test.go", "// TC15 the dot-imported testing package.\npackage acceptance\n\nimport . \"testing\"\n\nfunc TestDotImported(t *T) {}\n")
	// A result value is not the signature the go command runs.
	write("result_signature_test.go", "// TC16 the result-bearing signature.\n"+testingImport+"func TestResult(t *testing.T) error { return nil }\n")
	// The one parameter must be the T type, not another testing type.
	write("wrong_signature_test.go", "// TC17 the wrong parameter type.\n"+testingImport+"func TestMainEntry(t *testing.M) {}\n")
	// Two parameters are rejected as well.
	write("extra_parameter_test.go", "// TC18 two parameters.\n"+testingImport+"func TestTwo(t *testing.T, u *testing.T) {}\n")
	// The go command does not run a generic test.
	write("generic_signature_test.go", "// TC19 a type parameter.\n"+testingImport+"func TestGeneric[T any](t *testing.T) {}\n")
	// A header without a discoverable test is not evidence.
	write("helper_only_test.go", "// TC09 a header without an executable test.\npackage acceptance\n\nfunc helper() {}\n")
	// A numbered filename that disagrees with its header drifts.
	write("tc10_mismatch_test.go", "// TC11 the header disagrees with the filename.\n"+testingImport+"func TestMismatch(t *testing.T) {}\n")
	// Two formal declarations in one file are ambiguous.
	write("multi_test.go", "// TC05 first claim.\n// TC12 second claim.\n"+testingImport+"func TestMulti(t *testing.T) {}\n")
	// A number the design does not define drifts.
	write("unknown_test.go", "// TC99 not defined by the design.\n"+testingImport+"func TestUnknown(t *testing.T) {}\n")
	// A UAT number cannot carry a technical case.
	write("claimed_uat_test.go", "// TC-uat-close a UAT number.\n"+testingImport+"func TestUAT(t *testing.T) {}\n")
	// A plain helper outside the fixture list cannot carry a case.
	write("helpers.go", "// TC05 a plain helper, not a test.\npackage acceptance\n")
	// An observation script still counts as a case file, never as evidence.
	write("tc13_script.sh", "#!/bin/sh\n")

	defined := map[string]bool{"TC05": true, "TC06": true, "TC07": true, "TC09": true, "TC11": true, "TC12": true, "TC14": true, "TC15": true, "TC20": true}
	scan, err := scanAcceptanceCases(dir, defined)
	if err != nil {
		t.Fatalf("scanAcceptanceCases: %v", err)
	}
	for _, id := range []string{"TC05", "TC06", "TC07", "TC14", "TC15", "TC20"} {
		if !scan.covered[id] {
			t.Errorf("covered = %v, want %s from the discoverable tests", scan.covered, id)
		}
	}
	if scan.covered["TC09"] {
		t.Error("TC09 is covered by a file with no discoverable test")
	}
	for _, want := range []string{
		"tc08_no_header_test.go declares no TC in its leading comment",
		"tc09_mention_test.go declares no TC in its leading comment",
		"mention_only_test.go names no TC",
		"bad_suffix_test.go declares TC05-extra, which is not a complete design number",
		"entry_only_test.go has no executable Go test",
		"comment_shape_test.go has no executable Go test",
		"excluded_test.go has no executable Go test",
		"unicode_lowercase_test.go has no executable Go test",
		"race_excluded_test.go has no executable Go test",
		"result_signature_test.go has no executable Go test",
		"wrong_signature_test.go has no executable Go test",
		"extra_parameter_test.go has no executable Go test",
		"generic_signature_test.go has no executable Go test",
		"helper_only_test.go has no executable Go test",
		"tc10_mismatch_test.go declares TC11, but its filename claims TC10",
		"multi_test.go declares more than one affiliation: TC05, TC12",
		"unknown_test.go declares TC99, which the design does not define",
		"claimed_uat_test.go is a technical case associated with the UAT number TC-uat-close",
		"helpers.go is not a _test.go file, so a helper cannot carry a case",
	} {
		if !slices.Contains(scan.reverse, want) {
			t.Errorf("reverse drift lacks %q; got %v", want, scan.reverse)
		}
	}
	if scan.caseFiles != 9 {
		t.Errorf("caseFiles = %d, want 9 (TC05, TC06, TC07, TC14, TC15, TC20, TC99, the UAT claim and the script)", scan.caseFiles)
	}
}

func TestAcceptanceMatrixVerdict(t *testing.T) {
	cases := []struct {
		name        string
		observation acceptanceMatrixObservation
		want        acceptanceMatrixOutcome
	}{
		{"P0 without evidence blocks", acceptanceMatrixObservation{priority: "P0"}, outcomeBlocking},
		{"P1 without evidence is recorded", acceptanceMatrixObservation{priority: "P1"}, outcomeRecorded},
		{"P2 without evidence is recorded", acceptanceMatrixObservation{priority: "P2"}, outcomeRecorded},
		{"evidence clears a P0 entry", acceptanceMatrixObservation{hasEvidence: true, priority: "P0"}, outcomeClear},
		{"evidence clears a P2 entry", acceptanceMatrixObservation{hasEvidence: true, priority: "P2"}, outcomeClear},
		{"reverse drift blocks at any priority", acceptanceMatrixObservation{isReverse: true, priority: "P2"}, outcomeBlocking},
	}
	for _, tc := range cases {
		if got := acceptanceMatrixVerdict(tc.observation); got != tc.want {
			t.Errorf("%s: verdict = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestAcceptanceMatrixRejectsOffAnchorCheckout(t *testing.T) {
	dir, err := acceptanceMatrixCloneBundle(t)
	if err != nil {
		t.Fatalf("clone the carried bundle: %v", err)
	}
	t.Setenv("FOREMAN_DESIGN_DIR", dir)
	if _, err := acceptanceMatrixDesignDir(t); err != nil {
		t.Fatalf("the pinned checkout was rejected: %v", err)
	}

	// Same tree, later revision: only the HEAD comparison tells them apart.
	commit := exec.Command("git", "-C", dir,
		"-c", "user.name=census", "-c", "user.email=census@example.invalid",
		"commit", "--quiet", "--allow-empty", "-m", "off-anchor snapshot")
	if out, err := commit.CombinedOutput(); err != nil {
		t.Fatalf("create the off-anchor revision: %v\n%s", err, out)
	}
	if _, err := acceptanceMatrixDesignDir(t); err == nil {
		t.Fatalf("a checkout whose HEAD moved past the pin was accepted: the census would judge another snapshot")
	}
}

func TestParseDesignMatrix(t *testing.T) {
	cases := []struct {
		name    string
		doc     string
		want    map[string]string
		wantErr bool
	}{
		{
			name: "entries carry affiliation and priority on one line",
			doc: "## 技术验收清点\n\n### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC-uat-deploy\n\n- 归属：V2-AC03、V2-AC13；优先级 P1。\n",
			want: map[string]string{"TC01": "P0", "TC-uat-deploy": "P1"},
		},
		{
			name:    "an entry without a declaration fails the shape",
			doc:     "### TC01\n\n- 前置：something\n",
			wantErr: true,
		},
		{
			name:    "an unknown priority fails the shape",
			doc:     "### TC01\n\n- 归属：V2-AC01；优先级 P3。\n",
			wantErr: true,
		},
		{
			name: "a repeated number fails instead of keeping the first",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC01\n\n- 归属：V2-AC01；优先级 P2。\n",
			wantErr: true,
		},
		{
			name: "an entry with more than one declaration fails",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n" +
				"- 归属：V2-AC02；优先级 P1。\n",
			wantErr: true,
		},
		{
			name: "a trailing note after the priority is allowed",
			doc:  "### TC-JOB-08\n\n- 归属：V2-AC19；优先级 P0；承接后端选择与注册/执行失败判据。\n",
			want: map[string]string{"TC-JOB-08": "P0"},
		},
		{
			name: "a heading that names a number in another shape fails",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC02 的补充说明\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name:    "a fourth-level case heading fails",
			doc:     "#### TC01\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name: "a heading with a short number is not dropped",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC-01\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name: "a heading with a three-digit number is not dropped",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC001\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name: "a lower-case area segment is not a technical number",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC-tech-auth-01\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name: "the level-2 grouping heading is not a case",
			doc:  "## TC-tech：跨组件成功与故障\n\n### TC01\n\n- 归属：V2-AC01；优先级 P0。\n",
			want: map[string]string{"TC01": "P0"},
		},
		{
			name: "a deeper heading does not end the entry",
			doc:  "### TC01\n\n#### 说明\n\n- 归属：V2-AC01；优先级 P0。\n",
			want: map[string]string{"TC01": "P0"},
		},
		{
			name: "text outside any entry is ignored",
			doc:  "> intro quoting TC01\n\n- 归属：V2-AC01；优先级 P1。\n",
			want: map[string]string{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, order, _, err := parseDesignMatrix("acceptance.md", []byte(tc.doc))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseDesignMatrix accepted a document the census cannot decide: %v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseDesignMatrix: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("parseDesignMatrix read %d entries, want %d: %v", len(got), len(tc.want), got)
			}
			for id, priority := range tc.want {
				entry, ok := got[id]
				if !ok {
					t.Errorf("parseDesignMatrix dropped %s", id)
					continue
				}
				if entry.priority != priority {
					t.Errorf("%s priority = %q, want %q", id, entry.priority, priority)
				}
			}
			if len(order) != len(got) {
				t.Errorf("order has %d entries, want one per entry: %v", len(order), order)
			}
		})
	}
}
