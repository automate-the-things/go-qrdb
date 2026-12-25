// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package buildgates

// The release's assets (owner ruling 2015, handbook gui-projects.md §4): a
// GUI repository downloads go-qrdb-server-<version>-linux-<arch>.tar.gz and
// go-qrdb-sdk-<version>.tgz by name, so those names, and the pre-release flag
// an -alpha tag publishes under, are a contract. scripts/release-assets.sh
// owns both; `make release-assets-check` runs its check over dist/ before
// release.yml attaches a file.

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// releaseAssetNames is the exact asset set of 1.2.3-alpha on both platforms.
var releaseAssetNames = []string{
	"SHA256SUMS",
	"go-qrdb-sdk-1.2.3-alpha.tgz",
	"go-qrdb-sdk-1.2.3-alpha.tgz.sha256",
	"go-qrdb-server-1.2.3-alpha-linux-amd64.tar.gz",
	"go-qrdb-server-1.2.3-alpha-linux-amd64.tar.gz.sha256",
	"go-qrdb-server-1.2.3-alpha-linux-arm64.tar.gz",
	"go-qrdb-server-1.2.3-alpha-linux-arm64.tar.gz.sha256",
	"qrdb-1.2.3-alpha-linux-amd64",
	"qrdb-1.2.3-alpha-linux-amd64-fips",
	"qrdb-1.2.3-alpha-linux-amd64-fips.sha256",
	"qrdb-1.2.3-alpha-linux-amd64.sha256",
	"qrdb-1.2.3-alpha-linux-arm64",
	"qrdb-1.2.3-alpha-linux-arm64-fips",
	"qrdb-1.2.3-alpha-linux-arm64-fips.sha256",
	"qrdb-1.2.3-alpha-linux-arm64.sha256",
	"qrdbd-1.2.3-alpha-linux-amd64",
	"qrdbd-1.2.3-alpha-linux-amd64-fips",
	"qrdbd-1.2.3-alpha-linux-amd64-fips.sha256",
	"qrdbd-1.2.3-alpha-linux-amd64.sha256",
	"qrdbd-1.2.3-alpha-linux-arm64",
	"qrdbd-1.2.3-alpha-linux-arm64-fips",
	"qrdbd-1.2.3-alpha-linux-arm64-fips.sha256",
	"qrdbd-1.2.3-alpha-linux-arm64.sha256",
}

// releaseAssets runs scripts/release-assets.sh and returns its stdout,
// stderr and whether it exited 0.
func releaseAssets(t *testing.T, args ...string) (string, string, bool) {
	t.Helper()
	script := filepath.Join(repoRoot(t), "scripts", "release-assets.sh")
	cmd := exec.Command("sh", append([]string{script}, args...)...) // #2376: fixed script, test-chosen args
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	if err != nil {
		if _, ok := err.(*exec.ExitError); !ok {
			t.Fatalf("run release-assets.sh %v: %v", args, err)
		}
	}
	return out.String(), errb.String(), err == nil
}

func TestTheReleaseAssetNamesAreTheContract(t *testing.T) {
	out, errOut, ok := releaseAssets(t, "names", "1.2.3-alpha", "linux/amd64", "linux/arm64")
	if !ok {
		t.Fatalf("names failed: %s", errOut)
	}
	if got, want := strings.Fields(out), releaseAssetNames; strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("release asset names:\n got %q\nwant %q", got, want)
	}
}

func TestTheReleaseAssetNamesRefuseAMalformedVersion(t *testing.T) {
	for _, v := range []string{"v1.2.3", "1.2", "1.2.3-beta1", "01.2.3", "1.2.3-alpha.1"} {
		if _, _, ok := releaseAssets(t, "names", v, "linux/amd64"); ok {
			t.Errorf("names accepted the malformed version %q", v)
		}
	}
}

func TestAnAlphaTagPublishesAPreRelease(t *testing.T) {
	for tag, want := range map[string]string{
		"v0.58.4-alpha": "true",
		"v1.2.3-alpha":  "true",
		"v1.2.3-beta":   "true",
		"v1.2.3-rc.2":   "true",
		"v1.2.3":        "false",
		"v0.59.0":       "false",
	} {
		out, errOut, ok := releaseAssets(t, "prerelease", tag)
		if !ok {
			t.Errorf("prerelease %s failed: %s", tag, errOut)
			continue
		}
		if got := strings.TrimSpace(out); got != want {
			t.Errorf("prerelease %s = %q, want %q", tag, got, want)
		}
	}
	for _, tag := range []string{"0.58.4-alpha", "v0.58", "vx.y.z", "v1.2.3-nightly"} {
		if _, _, ok := releaseAssets(t, "prerelease", tag); ok {
			t.Errorf("prerelease accepted the malformed tag %q", tag)
		}
	}
}

// writeReleaseFixture fills dir with the asset set of version on platforms:
// stand-in binaries and SDK tarball, real server tarballs under their top
// directory, and a correct .sha256 beside each asset that has one.
func writeReleaseFixture(t *testing.T, dir, version string, platforms ...string) {
	t.Helper()
	out, errOut, ok := releaseAssets(t, append([]string{"names", version}, platforms...)...)
	if !ok {
		t.Fatalf("names failed: %s", errOut)
	}
	names := strings.Fields(out)
	for _, n := range names {
		var body []byte
		switch {
		case strings.HasSuffix(n, ".sha256"):
			continue
		case strings.HasSuffix(n, ".tar.gz"):
			body = serverTarball(t, strings.TrimSuffix(n, ".tar.gz"))
		default:
			body = []byte("stand-in " + n + "\n")
		}
		if err := os.WriteFile(filepath.Join(dir, n), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range names {
		if strings.HasSuffix(n, ".sha256") {
			writeSHA256(t, dir, strings.TrimSuffix(n, ".sha256"))
		}
	}
}

func writeSHA256(t *testing.T, dir, name string) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	line := hex.EncodeToString(sum[:]) + "  " + name + "\n"
	if err := os.WriteFile(filepath.Join(dir, name+".sha256"), []byte(line), 0o600); err != nil {
		t.Fatal(err)
	}
}

// serverTarball is a gzipped tar of top/ holding qrdbd and qrdb.yaml.
func serverTarball(t *testing.T, top string, extra ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: top + "/", Typeflag: tar.TypeDir, Mode: 0o755}); err != nil {
		t.Fatal(err)
	}
	for _, name := range append([]string{top + "/qrdbd", top + "/qrdb.yaml"}, extra...) {
		body := []byte("stand-in\n")
		if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(body))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestTheReleaseAssetCheckPassesTheExactSet(t *testing.T) {
	dir := t.TempDir()
	writeReleaseFixture(t, dir, "1.2.3-alpha", "linux/amd64", "linux/arm64")
	if _, errOut, ok := releaseAssets(t, "check", dir, "1.2.3-alpha", "linux/amd64", "linux/arm64"); !ok {
		t.Fatalf("check refused the exact asset set: %s", errOut)
	}
}

func TestTheReleaseAssetCheckSeesEachWayDistCanDrift(t *testing.T) {
	const ver = "1.2.3-alpha"
	const top = "go-qrdb-server-" + ver + "-linux-amd64"
	for name, tc := range map[string]struct {
		mutate func(t *testing.T, dir string)
		want   string
	}{
		"an asset is missing": {
			func(t *testing.T, dir string) {
				if err := os.Remove(filepath.Join(dir, "go-qrdb-sdk-"+ver+".tgz")); err != nil {
					t.Fatal(err)
				}
			},
			"go-qrdb-sdk-" + ver + ".tgz: missing",
		},
		"a stray file is in dist": {
			func(t *testing.T, dir string) {
				if err := os.WriteFile(filepath.Join(dir, "qrdbd-"+ver+"-darwin-arm64"), []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			"not a release asset",
		},
		"a checksum does not match": {
			func(t *testing.T, dir string) {
				if err := os.WriteFile(filepath.Join(dir, "qrdbd-"+ver+"-linux-amd64"), []byte("changed\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			"checksum does not match",
		},
		"a .sha256 names another file": {
			func(t *testing.T, dir string) {
				body, err := os.ReadFile(filepath.Join(dir, "qrdb-"+ver+"-linux-amd64.sha256"))
				if err != nil {
					t.Fatal(err)
				}
				wrong := strings.Replace(string(body), "qrdb-", "qrdbd-", 1)
				if err := os.WriteFile(filepath.Join(dir, "qrdb-"+ver+"-linux-amd64.sha256"), []byte(wrong), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			"names 'qrdbd-",
		},
		"the server tarball has an entry outside its top directory": {
			func(t *testing.T, dir string) {
				if err := os.WriteFile(filepath.Join(dir, top+".tar.gz"), serverTarball(t, top, "LICENSE"), 0o600); err != nil {
					t.Fatal(err)
				}
				writeSHA256(t, dir, top+".tar.gz")
			},
			"is outside the top directory",
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeReleaseFixture(t, dir, ver, "linux/amd64")
			tc.mutate(t, dir)
			_, errOut, ok := releaseAssets(t, "check", dir, ver, "linux/amd64")
			if ok {
				t.Fatal("check passed a drifted dist")
			}
			if !strings.Contains(errOut, tc.want) {
				t.Fatalf("check's findings miss %q:\n%s", tc.want, errOut)
			}
		})
	}
}

// fakeNpm stands in for npm in release-assets.sh sdk: pack builds dist/ under
// the caller's umask, as the SDK's prepack does, and packs it keeping each
// file's mode, as npm pack does.
const fakeNpm = `#!/bin/sh
set -eu
[ "$1" = pack ] || exit 0
mkdir -p dist
echo built >dist/index.js
tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 \
	--transform='s|^|package/|' -cf - dist/index.js | gzip -n >"$3/sdk.tgz"
echo sdk.tgz
`

// TestTheSDKPackageDoesNotDependOnTheUmask packs the SDK as the two
// reproducible legs do, under umask 022 and 027 (#2783): the bytes must be the
// same.
func TestTheSDKPackageDoesNotDependOnTheUmask(t *testing.T) {
	script := filepath.Join(repoRoot(t), "scripts", "release-assets.sh")
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "npm"), []byte(fakeNpm), 0o755); err != nil {
		t.Fatal(err)
	}
	pack := func(umask string) []byte {
		t.Helper()
		dir, sdk := t.TempDir(), t.TempDir()
		if err := os.WriteFile(filepath.Join(sdk, "package.json"), []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "-c", `umask "$1"; shift; exec sh "$@"`, "sh", umask, script, "sdk", dir, "1.2.3-alpha", sdk)
		cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("sdk under umask %s: %v\n%s", umask, err, out)
		}
		raw, err := os.ReadFile(filepath.Join(dir, "go-qrdb-sdk-1.2.3-alpha.tgz"))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if !bytes.Equal(pack("022"), pack("027")) {
		t.Fatal("the SDK package differs between umask 022 and 027")
	}
}

// TestTheMakefileChecksTheReleaseAssetNames pins the make target release.yml
// relies on: release-assets ends in release-assets-check, which runs the
// script's check.
func TestTheMakefileChecksTheReleaseAssetNames(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	mk := string(raw)
	if !regexp.MustCompile(`(?m)^release-assets-check:`).MatchString(mk) {
		t.Fatal("the Makefile has no release-assets-check target")
	}
	if !strings.Contains(mk, "$(RELEASE_ASSETS_SH) check $(RELEASE_DIR) $(BUILD_VERSION) $(RELEASE_PLATFORMS)") {
		t.Fatal("release-assets-check does not run release-assets.sh check over $(RELEASE_DIR)")
	}
	m := regexp.MustCompile(`(?m)^release-assets:[^\n]*\n((?:\t[^\n]*\n)+)`).FindStringSubmatch(mk)
	if m == nil || !strings.Contains(m[1], "release-assets-check") {
		t.Fatal("make release-assets does not end in release-assets-check")
	}
}

// makeEpoch runs make at the repository root with env added to an environment
// without SOURCE_DATE_EPOCH or the outer make's flags.
func makeEpoch(t *testing.T, env []string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("make", append([]string{"--no-print-directory"}, args...)...) // #nosec G204 -- this file's own targets and values
	cmd.Dir = repoRoot(t)
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if name != "SOURCE_DATE_EPOCH" && name != "MAKEFLAGS" && name != "MAKELEVEL" && name != "MFLAGS" {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// TestABadSourceDateEpochIsRefusedUnread: any value but digits, the empty one
// included, stops every make target, and nothing in it is run on the way.
func TestABadSourceDateEpochIsRefusedUnread(t *testing.T) {
	ran := filepath.Join(t.TempDir(), "ran")
	for name, value := range map[string]string{
		"empty":            "",
		"a word":           "yesterday",
		"digits, a word":   "12a",
		"two numbers":      "1 2",
		"a space":          " ",
		"negative":         "-5",
		"a second line":    "1\n2",
		"a shell quote":    "1'; touch " + ran + "; echo '1",
		"a shell command":  "$$(touch " + ran + ")",
		"a make function":  "$(shell touch " + ran + ")",
		"a make reference": "$(MAKE_VERSION)",
	} {
		t.Run(name, func(t *testing.T) {
			set := "SOURCE_DATE_EPOCH=" + value
			for from, run := range map[string]func() (string, error){
				"environment":  func() (string, error) { return makeEpoch(t, []string{set}, "print-build-tags") },
				"command line": func() (string, error) { return makeEpoch(t, nil, set, "print-build-tags") },
			} {
				out, err := run()
				if err == nil || !strings.Contains(out, "is not a Unix time in seconds") {
					t.Errorf("%s: want a refusal, got err %v:\n%s", from, err, out)
				}
				if _, err := os.Stat(ran); !os.IsNotExist(err) {
					t.Fatalf("%s: make ran the value (stat: %v)", from, err)
				}
			}
		})
	}
}

// TestTheBuildDateIsTheCommitsOrTheGivenTime: the release build is stamped
// with HEAD's time, read here on its own, or with SOURCE_DATE_EPOCH's.
func TestTheBuildDateIsTheCommitsOrTheGivenTime(t *testing.T) {
	git := exec.Command("git", "show", "-s", "--no-show-signature", "--date=format-local:%Y-%m-%dT%H:%M:%SZ", "--format=%cd", "HEAD")
	git.Dir = repoRoot(t)
	git.Env = append(os.Environ(), "TZ=UTC")
	head, err := git.Output()
	if err != nil {
		t.Fatalf("read HEAD's time: %v", err)
	}
	for name, tc := range map[string]struct {
		env, args []string
		want      string
	}{
		"unset":            {want: strings.TrimSpace(string(head))},
		"the environment":  {env: []string{"SOURCE_DATE_EPOCH=86400"}, want: "1970-01-02T00:00:00Z"},
		"the command line": {args: []string{"SOURCE_DATE_EPOCH=0"}, want: "1970-01-01T00:00:00Z"},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := makeEpoch(t, tc.env, append(tc.args, "-n", "repro-server", "PLATFORM=linux/amd64")...)
			if err != nil {
				t.Fatalf("make -n repro-server: %v\n%s", err, out)
			}
			if !strings.Contains(out, "-X main.buildDate="+tc.want+`"`) {
				t.Errorf("the build is not stamped %s:\n%s", tc.want, out)
			}
		})
	}
}

// TestAReleaseWithoutACommitTimeIsRefused: when git cannot read HEAD, every
// target that stamps, packs or checks a release stops before it does anything.
func TestAReleaseWithoutACommitTimeIsRefused(t *testing.T) {
	noGit := "GIT_DIR=" + filepath.Join(t.TempDir(), "none")
	for _, target := range []string{
		"release-cross", "release-artifacts", "release-assets", "release-server-tarballs", "release-smoke", "repro-server",
	} {
		t.Run(target, func(t *testing.T) {
			dist := t.TempDir()
			kept := filepath.Join(dist, "kept")
			if err := os.WriteFile(kept, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			out, err := makeEpoch(t, []string{noGit}, target, "PLATFORM=linux/amd64", "GO=false", "RELEASE_DIR="+dist)
			if err == nil || !strings.Contains(out, "release-epoch: no commit time") || !strings.Contains(out, "not a git repository") {
				t.Errorf("want release-epoch's refusal with git's error, got err %v:\n%s", err, out)
			}
			if _, err := os.Stat(kept); err != nil {
				t.Errorf("the refused target touched RELEASE_DIR: %v", err)
			}
		})
	}
	if out, err := makeEpoch(t, []string{noGit, "SOURCE_DATE_EPOCH=0"}, "release-epoch"); err != nil {
		t.Errorf("a given time outside a checkout is refused: %v\n%s", err, out)
	}
	if out, err := makeEpoch(t, []string{noGit}, "print-build-tags"); err != nil {
		t.Errorf("a target that is no release needs the commit's time: %v\n%s", err, out)
	}
}

// pinnedUses is an action reference pinned to a full commit SHA.
var pinnedUses = regexp.MustCompile(`^[\w.-]+/[\w./-]+@[0-9a-f]{40}$`)

// TestTheReleaseWorkflowPublishesTheAssets covers the workflow half: both
// reproducible legs build the assets and write their facts; the publish job
// takes leg a's build, checks it and takes the pre-release flag from the
// script; only the image job may write packages; every action is pinned by
// SHA.
func TestTheReleaseWorkflowPublishesTheAssets(t *testing.T) {
	wf := parseReleaseWorkflow(t)
	for _, leg := range []string{"reproducible-a", "reproducible-b"} {
		job, ok := wf.Jobs[leg]
		if !ok {
			t.Fatalf("no %s job", leg)
		}
		legRuns := concatRuns(job.Steps)
		for _, want := range []string{"make release-assets BUILD_VERSION=", "make repro-facts"} {
			if !strings.Contains(legRuns, want) {
				t.Errorf("%s does not run %s", leg, want)
			}
		}
	}
	if !strings.Contains(concatRuns(wf.Jobs["reproducible-compare"].Steps), "make repro-compare") {
		t.Error("reproducible-compare does not run make repro-compare")
	}
	publish, ok := wf.Jobs["publish"]
	if !ok {
		t.Fatal("no publish job")
	}
	fromLegA := false
	for _, s := range publish.Steps {
		if strings.HasPrefix(s.Uses, "actions/download-artifact@") && s.With["name"] == "reproducible-a" {
			fromLegA = true
		}
	}
	if !fromLegA {
		t.Error("publish does not take leg a's assets (download-artifact reproducible-a)")
	}
	runs := concatRuns(publish.Steps)
	for _, want := range []string{
		`make release-assets-check BUILD_VERSION="${GITHUB_REF_NAME#v}"`,
		`./scripts/release-assets.sh prerelease "${GITHUB_REF_NAME}"`,
		`./scripts/release-assets.sh integrity`,
		"for f in dist/*",
	} {
		if !strings.Contains(runs, want) {
			t.Errorf("publish does not run %s", want)
		}
	}
	image, ok := wf.Jobs["image"]
	if !ok {
		t.Fatal("no image job")
	}
	if image.Permissions["packages"] != "write" {
		t.Error("the image job must set permissions: packages: write to push to ghcr.io")
	}
	if !strings.Contains(concatRuns(image.Steps), `docker push "${IMAGE}:${VER}"`) {
		t.Error("the image job does not push the tag's image")
	}
	// A registry path is lower case, and the owner namespace may not be.
	if !strings.Contains(concatRuns(image.Steps), `IMAGE="${IMAGE,,}"`) {
		t.Error("the image job does not lower-case the owner's image namespace before pushing")
	}
	for name, job := range wf.Jobs {
		if name != "image" && job.Permissions["packages"] != "" {
			t.Errorf("job %s sets packages permission; only the image job may", name)
		}
		for _, s := range job.Steps {
			if s.Uses == "" {
				continue
			}
			if !pinnedUses.MatchString(s.Uses) {
				t.Errorf("job %s uses %s, not pinned to a commit SHA", name, s.Uses)
			}
		}
	}
	if wf.Permissions["packages"] != "" {
		t.Error("the workflow-level permissions grant packages; only the image job may")
	}
}

// TestCIPutsTheClockStampBack: ci.yml's reproducible-compare installs Go and
// then runs the put-back case, and neither step may be skipped or forgiven.
func TestCIPutsTheClockStampBack(t *testing.T) {
	var wf digestWorkflow
	if err := gocodecyaml.New[digestWorkflow]().Unmarshal(readCIWorkflowBytes(t), &wf); err != nil {
		t.Fatalf("parse ci.yml: %v", err)
	}
	var hasGo, putBack bool
	for _, s := range wf.Jobs["reproducible-compare"].Steps {
		isGo := strings.HasPrefix(s.Uses, "actions/setup-go@")
		isPutBack := strings.TrimSpace(s.Run) == "make test-repro-put-back"
		if (isGo || isPutBack) && (s.If != "" || s.ContinueOnError != "") {
			t.Errorf("the step %s%s has an if or a continue-on-error", s.Uses, s.Run)
		}
		if isPutBack && !hasGo {
			t.Error("make test-repro-put-back runs before setup-go")
		}
		hasGo = hasGo || isGo
		putBack = putBack || isPutBack
	}
	if !putBack {
		t.Error("reproducible-compare does not run make test-repro-put-back")
	}
}
