// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
	"slices"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// releaseAssetNames is the asset set of 1.2.3-alpha on both platforms, less
// its SBOMs, which releaseSBOMNames lists.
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
// releaseSBOMNames is the SBOM set of 1.2.3-alpha on both platforms: one for
// each binary and tarball, each of the nine Go modules and the image.
var releaseSBOMNames = []string{
	"go-qrdb-sdk-1.2.3-alpha.tgz.cdx.json",
	"go-qrdb-server-1.2.3-alpha-linux-amd64.tar.gz.cdx.json",
	"go-qrdb-server-1.2.3-alpha-linux-arm64.tar.gz.cdx.json",
	"qrdb-1.2.3-alpha-linux-amd64.cdx.json",
	"qrdb-1.2.3-alpha-linux-amd64-fips.cdx.json",
	"qrdb-1.2.3-alpha-linux-arm64.cdx.json",
	"qrdb-1.2.3-alpha-linux-arm64-fips.cdx.json",
	"qrdbd-1.2.3-alpha-linux-amd64.cdx.json",
	"qrdbd-1.2.3-alpha-linux-amd64-fips.cdx.json",
	"qrdbd-1.2.3-alpha-linux-arm64.cdx.json",
	"qrdbd-1.2.3-alpha-linux-arm64-fips.cdx.json",
	"go-qrdb-image-1.2.3-alpha.cdx.json",
	"go-qrdb-module-1.2.3-alpha.cdx.json",
	"go-qrdb-module-sdk-go-1.2.3-alpha.cdx.json",
	"go-qrdb-module-sdk-go-gorm-conformance-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-clusterproof-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-performance-cmd-kvcompare-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-performance-etcd-benchmark-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-performance-qrdb-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-performance-tikv-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-vanguardprobe-1.2.3-alpha.cdx.json",
}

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
	want := slices.Clone(releaseAssetNames)
	for _, n := range releaseSBOMNames {
		want = append(want, n, n+".sha256")
	}
	slices.Sort(want)
	if got := strings.Fields(out); strings.Join(got, "\n") != strings.Join(want, "\n") {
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
// stand-in binaries, real server and SDK tarballs under their top directory, an SBOM for each artifact, and a correct .sha256 beside each asset
// that has one.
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
		case strings.HasSuffix(n, ".sha256"), strings.HasSuffix(n, ".cdx.json"):
			continue
		case strings.HasSuffix(n, ".tar.gz"):
			top := strings.TrimSuffix(n, ".tar.gz")
			body = serverTarball(t, top, serverTarballFiles(top))
		case strings.HasSuffix(n, ".tgz"):
			body = serverTarball(t, "package", sdkTarballFiles)
		default:
			body = []byte("stand-in " + n + "\n")
		}
		if err := os.WriteFile(filepath.Join(dir, n), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range names {
		if strings.HasSuffix(n, ".cdx.json") {
			writeSBOM(t, dir, version, strings.TrimSuffix(n, ".cdx.json"))
		}
	}
	for _, n := range names {
		if strings.HasSuffix(n, ".sha256") {
			writeSHA256(t, dir, strings.TrimSuffix(n, ".sha256"))
		}
	}
}

// sdkTarballFiles are the files the SDK's npm package of the fixture holds.
var sdkTarballFiles = []string{"package/dist/index.js", "package/LICENSE", "package/LICENSE-COMMERCIAL.md", "package/NOTICE"}

// writeSBOM writes the SBOM of the file name in dir, or of a module or the
// image when there is no such file.
func writeSBOM(t *testing.T, dir, version, name string) {
	t.Helper()
	kind, subject, hashes := "application", name, ""
	if body, err := os.ReadFile(filepath.Join(dir, name)); err == nil {
		h := sha256.Sum256(body)
		hashes = `,"hashes":[{"alg":"SHA-256","content":"` + hex.EncodeToString(h[:]) + `"}]`
	}
	switch {
	case strings.HasSuffix(name, ".tgz"):
		kind = "library"
	case name == "go-qrdb-image-"+version:
		kind, subject = "container", "go-qrdb"
	case strings.HasPrefix(name, "go-qrdb-module-"):
		kind, subject = "library", "github.com/jeremyhahn/go-qrdb"
		// No module's directory name holds a "-" but etcd-benchmark.
		at := strings.TrimSuffix(strings.TrimPrefix(name, "go-qrdb-module-"), version)
		if at = strings.TrimSuffix(at, "-"); at != "" {
			subject += "/" + strings.ReplaceAll(strings.ReplaceAll(at, "-", "/"), "etcd/benchmark", "etcd-benchmark")
		}
	}
	text := `{"bomFormat":"CycloneDX","specVersion":"1.6","version":1,"metadata":{"component":{"type":"` + kind +
		`","name":"` + subject + `","version":"` + version + `"` + hashes +
		`}},"components":[{"type":"library","name":"a","version":"v1","purl":"pkg:golang/a@v1"}]}`
	if err := os.WriteFile(filepath.Join(dir, name+".cdx.json"), []byte(text), 0o600); err != nil {
		t.Fatal(err)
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

// serverTarballFiles are the files a server tarball of the fixture holds
// under top/.
func serverTarballFiles(top string) []string {
	return []string{top + "/qrdbd", top + "/qrdb.yaml", top + "/LICENSE", top + "/LICENSE-COMMERCIAL.md", top + "/NOTICE"}
}

// serverTarball is a gzipped tar of the directory top/ and the named files.
func serverTarball(t *testing.T, top string, files []string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: top + "/", Typeflag: tar.TypeDir, Mode: 0o755}); err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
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
	packServer := func(t *testing.T, dir string, files []string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, top+".tar.gz"), serverTarball(t, top, files), 0o600); err != nil {
			t.Fatal(err)
		}
		writeSHA256(t, dir, top+".tar.gz")
	}
	// without returns a mutation that packs the server tarball without name.
	without := func(name string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			t.Helper()
			var files []string
			for _, f := range serverTarballFiles(top) {
				if f != top+"/"+name {
					files = append(files, f)
				}
			}
			packServer(t, dir, files)
		}
	}
	// sdkWithout returns a mutation that packs the SDK tarball without name.
	sdkWithout := func(name string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			t.Helper()
			files := slices.DeleteFunc(slices.Clone(sdkTarballFiles), func(f string) bool { return f == "package/"+name })
			tgz := "go-qrdb-sdk-" + ver + ".tgz"
			if err := os.WriteFile(filepath.Join(dir, tgz), serverTarball(t, "package", files), 0o600); err != nil {
				t.Fatal(err)
			}
			writeSHA256(t, dir, tgz)
			writeSBOM(t, dir, ver, tgz)
			writeSHA256(t, dir, tgz+".cdx.json")
		}
	}
	// editSBOM returns a mutation that replaces old by with in the SBOM of name.
	editSBOM := func(name, old, with string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			t.Helper()
			path := filepath.Join(dir, name+".cdx.json")
			text, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(text), old) {
				t.Fatalf("%s holds no %q to replace", path, old)
			}
			if err := os.WriteFile(path, []byte(strings.Replace(string(text), old, with, 1)), 0o600); err != nil {
				t.Fatal(err)
			}
			writeSHA256(t, dir, name+".cdx.json")
		}
	}
	const binary, module, notSBOM = "qrdb-" + ver + "-linux-amd64", "go-qrdb-module-sdk-go-" + ver, "not a CycloneDX SBOM"
	for name, tc := range map[string]struct {
		mutate func(t *testing.T, dir string)
		want   string
	}{
		"the SDK tarball has no LICENSE":               {sdkWithout("LICENSE"), ".tgz: no package/LICENSE\n"},
		"the SDK tarball has no LICENSE-COMMERCIAL.md": {sdkWithout("LICENSE-COMMERCIAL.md"), ".tgz: no package/LICENSE-COMMERCIAL.md\n"},
		"the SDK tarball has no NOTICE":                {sdkWithout("NOTICE"), ".tgz: no package/NOTICE\n"},
		"the SDK tarball is unbuilt":                   {sdkWithout("dist/index.js"), ".tgz: no package/dist/index.js\n"},
		"the SDK tarball is no tarball": {
			func(t *testing.T, dir string) {
				if err := os.WriteFile(filepath.Join(dir, "go-qrdb-sdk-"+ver+".tgz"), []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				writeSHA256(t, dir, "go-qrdb-sdk-"+ver+".tgz")
			},
			"is not a gzipped tar",
		},
		"an SBOM is cut short":                            {editSBOM(binary, `"components":[`, ""), notSBOM},
		"an SBOM is two documents":                        {editSBOM(binary, `{"bomFormat"`, `{}{"bomFormat"`), notSBOM},
		"an SBOM is another format":                       {editSBOM(binary, `"CycloneDX"`, `"SPDX","note":"CycloneDX"`), notSBOM},
		"an SBOM is another CycloneDX":                    {editSBOM(binary, `"1.6"`, `"1.0"`), notSBOM},
		"an SBOM lists no component":                      {editSBOM(binary, `{"type":"library","name":"a","version":"v1","purl":"pkg:golang/a@v1"}`, ""), notSBOM},
		"an SBOM's component has no purl":                 {editSBOM(binary, `"purl":`, `"url":`), notSBOM},
		"an SBOM describes another release":               {editSBOM(module, ver, "1.2.2"), "describes 'library github.com/jeremyhahn/go-qrdb/sdk/go 1.2.2'"},
		"a module's SBOM is another's":                    {editSBOM(module, "/sdk/go", ""), "want 'library github.com/jeremyhahn/go-qrdb/sdk/go " + ver + "'"},
		"the image's SBOM is a binary's":                  {editSBOM("go-qrdb-image-"+ver, "container", "application"), "want 'container go-qrdb " + ver + "'"},
		"an SBOM names another file":                      {editSBOM(binary, binary, "qrdbd"), "want 'application " + binary + " " + ver + "'"},
		"the checksum is not under SHA-256":               {editSBOM(binary, "SHA-256", "SHA-512"), "does not record the checksum of " + binary},
		"the server tarball has no LICENSE":               {without("LICENSE"), "no " + top + "/LICENSE\n"},
		"the server tarball has no LICENSE-COMMERCIAL.md": {without("LICENSE-COMMERCIAL.md"), "no " + top + "/LICENSE-COMMERCIAL.md\n"},
		"the server tarball has no NOTICE":                {without("NOTICE"), "no " + top + "/NOTICE\n"},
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
				packServer(t, dir, append(serverTarballFiles(top), "LICENSE"))
			},
			"is outside the top directory",
		},
		"an artifact has no SBOM": {
			func(t *testing.T, dir string) {
				for _, n := range []string{"", ".sha256"} {
					if err := os.Remove(filepath.Join(dir, "qrdbd-"+ver+"-linux-amd64.cdx.json"+n)); err != nil {
						t.Fatal(err)
					}
				}
			},
			"qrdbd-" + ver + "-linux-amd64.cdx.json: missing",
		},
		"an SBOM is not CycloneDX": {
			func(t *testing.T, dir string) {
				name := "go-qrdb-image-" + ver + ".cdx.json"
				if err := os.WriteFile(filepath.Join(dir, name), []byte("{}\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				writeSHA256(t, dir, name)
			},
			"not a CycloneDX SBOM",
		},
		"an SBOM describes another build of the file": {
			func(t *testing.T, dir string) {
				name := "qrdb-" + ver + "-linux-amd64"
				if err := os.WriteFile(filepath.Join(dir, name), []byte("rebuilt\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				writeSHA256(t, dir, name)
			},
			"does not record the checksum of qrdb-" + ver + "-linux-amd64",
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

// TestTheSDKPackRestoresTheSDKDirectory runs the sdk command with a stand-in
// npm: however the pack ends, the SDK keeps the files it had and gains none.
func TestTheSDKPackRestoresTheSDKDirectory(t *testing.T) {
	root := repoRoot(t)
	bin := filepath.Join(root, "test", "buildgates", "testdata", "npm-stand-in")
	for name, fails := range map[string]string{"the pack succeeds": "", "the pack fails": "1"} {
		t.Run(name, func(t *testing.T) {
			sdk, dist := t.TempDir(), t.TempDir()
			had := map[string]string{"package.json": "{}\n", "LICENSE": "the SDK's own\n"}
			for f, text := range had {
				if err := os.WriteFile(filepath.Join(sdk, f), []byte(text), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command("sh", "scripts/release-assets.sh", "sdk", dist, "1.2.3", sdk)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "STAGE="+t.TempDir(), "NPM_FAILS="+fails)
			if out, err := cmd.CombinedOutput(); (err != nil) != (fails != "") {
				t.Fatalf("sdk: %v: %s", err, out)
			}
			entries, err := os.ReadDir(sdk)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != len(had) {
				t.Errorf("the SDK directory holds %v, want only what it had", entries)
			}
			for f, want := range had {
				if got, err := os.ReadFile(filepath.Join(sdk, f)); err != nil || string(got) != want {
					t.Errorf("%s = %q, %v; want %q back", f, got, err, want)
				}
			}
			if fails != "" {
				return
			}
			packed, err := exec.Command("tar", "-xzOf", filepath.Join(dist, "go-qrdb-sdk-1.2.3.tgz"), "package/LICENSE").Output()
			if err != nil {
				t.Fatal(err)
			}
			if want, err := os.ReadFile(filepath.Join(root, "LICENSE")); err != nil || !bytes.Equal(packed, want) {
				t.Errorf("the package's LICENSE is not the project's: %v", err)
			}
		})
	}
}

// fakeNpm stands in for npm in release-assets.sh sdk: pack builds dist/ under
// the caller's umask, as the SDK's prepack does, and packs it with the licence
// files the script copied in, keeping each file's mode, as npm pack does.
const fakeNpm = `#!/bin/sh
set -eu
[ "$1" = pack ] || exit 0
mkdir -p dist
echo built >dist/index.js
tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 \
	--transform='s|^|package/|' -cf - \
	dist/index.js LICENSE LICENSE-COMMERCIAL.md NOTICE | gzip -n >"$3/sdk.tgz"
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
		cmd.Dir = repoRoot(t) // the script reads the licence texts from the root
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
	// The SBOMs are read from the finished files, and summed with them.
	at := -1
	for _, target := range []string{"release-artifacts", "release-server-tarballs", "release-sdk-pack", "sbom", "release-sums", "release-assets-check"} {
		i := strings.Index(m[1], "--no-print-directory "+target+"\n")
		if i <= at {
			t.Fatalf("make release-assets does not run %s, or runs it too early", target)
		}
		at = i
	}
}

// TestTheReleaseRecipesPassEveryArgument runs the recipes that take the
// commit's time, with a stand-in for release-assets.sh that prints its
// arguments. An undefined variable in a recipe expands to nothing and shifts
// the arguments after it, which failed every release run (#3179).
func TestTheReleaseRecipesPassEveryArgument(t *testing.T) {
	stub := filepath.Join(t.TempDir(), "release-assets-args")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nprintf 'arg:%s\\n' \"$@\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	const version, epoch = "1.2.3-alpha", "1700000000"
	for target, want := range map[string][]string{
		"release-server-tarballs": {"server", "out", version, epoch, "linux/amd64", "linux/arm64"},
		"sbom":                    {"sbom", "out", version, epoch, "images", "linux/amd64", "linux/arm64"},
		"sbom-image":              {"image-sbom", "images", version, epoch, "qrdbd:" + version},
	} {
		t.Run(target, func(t *testing.T) {
			cmd := exec.Command("make", "-s", "--no-print-directory", target,
				"RELEASE_ASSETS_SH="+stub, "BUILD_VERSION="+version, "RELEASE_DIR=out",
				"IMAGE_SBOM_DIR=images", "RELEASE_PLATFORMS=linux/amd64 linux/arm64")
			cmd.Dir = repoRoot(t)
			cmd.Env = append(os.Environ(), "SOURCE_DATE_EPOCH="+epoch)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("make %s: %v\n%s", target, err, out)
			}
			var got []string
			for line := range strings.Lines(string(out)) {
				if arg, ok := strings.CutPrefix(line, "arg:"); ok {
					got = append(got, strings.TrimSuffix(arg, "\n"))
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("make %s runs release-assets.sh with %q, want %q", target, got, want)
			}
		})
	}
}

// TestEveryModuleHasAReleaseSBOM holds the script's module list to the
// Makefile's, which deps_modules_test.go holds to the go.mod files.
func TestEveryModuleHasAReleaseSBOM(t *testing.T) {
	root := repoRoot(t)
	script, err := os.ReadFile(filepath.Join(root, "scripts", "release-assets.sh"))
	if err != nil {
		t.Fatal(err)
	}
	mk, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^modules="([^"]*)"$`).FindSubmatch(script)
	if m == nil {
		t.Fatal("release-assets.sh has no modules list")
	}
	want, ok := makefileDepsCheckModules(string(mk))
	if !ok {
		t.Fatal("the Makefile has no DEPS_CHECK_MODULES")
	}
	if got := strings.Fields(string(m[1])); !slices.Equal(got, want) {
		t.Fatalf("release-assets.sh writes SBOMs for the modules %v, want DEPS_CHECK_MODULES %v", got, want)
	}
}

// TestTheReleaseWorkflowWritesTheImageSBOMWhereTheImageIsBuilt: the image
// exists only in the image job, so its SBOM is written there, before the push,
// and handed to both reproducible builds before they build the assets, each
// into the bin/ of its own checkout.
func TestTheReleaseWorkflowWritesTheImageSBOMWhereTheImageIsBuilt(t *testing.T) {
	wf := parseReleaseWorkflow(t)
	inOrder := func(job string, wants ...string) {
		at := 0
		for _, s := range wf.Jobs[job].Steps {
			if at < len(wants) && strings.Contains(s.Uses+"\n"+s.Run, wants[at]) {
				at++
			}
		}
		if at < len(wants) {
			t.Errorf("job %s has no step with %q after %q", job, wants[at], wants[:at])
		}
	}
	inOrder("image", "make docker-build-release", `make sbom-image BUILD_VERSION="${GITHUB_REF_NAME#v}"`, "actions/upload-artifact@", "docker push")
	for leg, dir := range map[string]string{"reproducible-a": "bin", "reproducible-b": "repro-b/go-qrdb/bin"} {
		if !slices.Contains(wf.Jobs[leg].Needs, "image") {
			t.Errorf("%s does not need the image job, which writes the image's SBOM", leg)
		}
		inOrder(leg, "actions/download-artifact@", "make release-assets BUILD_VERSION=")
		into := ""
		for _, s := range wf.Jobs[leg].Steps {
			if s.With["name"] == "image-sbom" {
				into = s.With["path"]
			}
		}
		if into != dir {
			t.Errorf("%s downloads image-sbom into %q, want %q", leg, into, dir)
		}
	}
}

// TestTheSBOMsAreStampedWithTheCommitsTime: every SBOM recipe passes
// SOURCE_DATE_EPOCH, the build's one time source (#2783), and the Makefile
// defines it; make expands an undefined variable to nothing.
func TestTheSBOMsAreStampedWithTheCommitsTime(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	mk := string(raw)
	for _, command := range []string{"sbom $(RELEASE_DIR)", "image-sbom $(IMAGE_SBOM_DIR)", "image-sbom-standin $(IMAGE_SBOM_DIR)"} {
		if want := "$(RELEASE_ASSETS_SH) " + command + " $(BUILD_VERSION) '$(SOURCE_DATE_EPOCH)' "; !strings.Contains(mk, want) {
			t.Errorf("the Makefile has no recipe with %q", want)
		}
	}
	if !regexp.MustCompile(`(?m)^SOURCE_DATE_EPOCH\s*[?:]?=`).MatchString(mk) {
		t.Error("the Makefile does not define SOURCE_DATE_EPOCH")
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

// TestCIsReproducibleBuildsWriteTheSBOMs: ci.yml's two builds make the set the
// asset check demands, SBOMs included, before the check runs (#2783).
func TestCIsReproducibleBuildsWriteTheSBOMs(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	type workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Run string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	var wf workflow
	if err := gocodecyaml.New[workflow]().Unmarshal(raw, &wf); err != nil {
		t.Fatal(err)
	}
	for _, leg := range []string{"reproducible-a", "reproducible-b"} {
		found := false
		for _, s := range wf.Jobs[leg].Steps {
			found = found || strings.Contains(s.Run, "make release-sdk-pack sbom-image-standin sbom release-sums release-assets-check\n")
		}
		if !found {
			t.Errorf("ci.yml's %s has no step that writes the SBOMs, then the .sha256 files, then checks the set", leg)
		}
	}
}

// copyOutProblems names each step of ci.yml that runs its stage as another
// user than the toolchain image's and copies a product out of a directory the
// stage cannot write. in-toolchain-image.sh gives the checkout's files to that
// user, but /src itself stays the image user's: the product has to sit below a
// directory the runner made in the checkout before the stage (#2783).
func copyOutProblems(body []byte) ([]string, error) {
	wf, err := parseLegWorkflow(body)
	if err != nil {
		return nil, err
	}
	var problems []string
	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			out := s.Env["IN_IMAGE_COPY_OUT"]
			if s.Env["IN_IMAGE_UID"] == "" || out == "" {
				continue
			}
			parent, _, below := strings.Cut(out, "/")
			before, _, runs := strings.Cut(s.Run, "scripts/in-toolchain-image.sh")
			if !below || !runs || !slices.Contains(strings.Split(before, "\n"), "mkdir -p "+parent) {
				problems = append(problems, name+"'s step "+s.Name+" copies "+out+
					" out as uid "+s.Env["IN_IMAGE_UID"]+", which cannot create it in /src")
			}
		}
	}
	return problems, nil
}

// TestAStageOfAnotherUserCanWriteItsProduct: leg b builds as nobody, and
// failed on `mkdir /src/repro` after the whole build.
func TestAStageOfAnotherUserCanWriteItsProduct(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	problems, err := copyOutProblems(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Error(p)
	}
	body := string(raw)
	for name, edit := range map[string][2]string{
		"the product in /src itself":   {"IN_IMAGE_COPY_OUT: repro/out\n", "IN_IMAGE_COPY_OUT: repro\n"},
		"no directory made beforehand": {"          mkdir -p repro\n          scripts/in-toolchain-image.sh", "          scripts/in-toolchain-image.sh"},
	} {
		if strings.Count(body, edit[0]) != 1 {
			t.Fatalf("%s: ci.yml holds %q %d times, want once", name, edit[0], strings.Count(body, edit[0]))
		}
		problems, err := copyOutProblems([]byte(strings.Replace(body, edit[0], edit[1], 1)))
		if err != nil {
			t.Fatal(err)
		}
		if len(problems) != 1 || !strings.Contains(problems[0], "reproducible-b") {
			t.Errorf("%s: problems = %q, want one that names reproducible-b", name, problems)
		}
	}
}
