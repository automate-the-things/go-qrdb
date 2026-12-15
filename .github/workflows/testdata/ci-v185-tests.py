"""ci.yml v1.85.1 and ci-image-cache.sh v6: an image is built at most once per
run, and normally not at all. CUSTOMIZE (go-qrdb): the template's cases,
adapted to go-qrdb's shape. The toolchain and integration-image jobs build
the run's two images, one each, and hand them to every consumer as
artifacts by image ID (DS-7377, test/buildgates ci_image_digest_test.go
holds the consumer side); the publish job alone pushes to GHCR, on a push
to main (mf2192a, #2192). T2, T3, T5, T6 and T7 check those jobs. The hosted Go cache
directory is $RUNNER_TEMP/ci-cache (CI_CACHE_DIR, scripts/ci-cache-dir.sh),
in four classes; a pool runner's caches are scoped by class in
scripts/ci-cache-dir.sh and scripts/in-toolchain-image.sh.

Tenant Agent order, rulings 1894 and 1901. Pure Python and bash with stub
make, docker and curl: no daemon, no network. Steps are read out of ci.yml
and run under bash with their inputs set.

  T1  preflight resolves the toolchain image once, read-only (packages: read),
      and exports toolchain_ref and toolchain_hit.
  T2  a hit builds nothing: the toolchain job runs only on toolchain_hit
      false, and every consumer's build step runs only when its pull step
      missed; the pull with the resolved IMAGE_REF pulls by digest, with no
      lookup and no build.
  T3  a miss builds exactly once: the toolchain job builds once and hands
      the image over as an artifact with its id; every consumer (lint, image,
      lint-gates, integration-image, publish-integration-image) needs the
      toolchain job and takes IMAGE_REF, IMAGE_TAR and IMAGE_ID; a consumer
      that cannot take a handed-over image fails and never builds (its build
      step run against a stub make); a loaded image with another id fails.
  T4  the read path tries main's tag for the content hash: `<hash>-main`,
      with <hash> from `make -s toolchain-hash` when the Makefile defines it
      (trusted-firmware's `<hash>-pr` local tag reads `<hash>-main`, never
      `<hash>-pr-main`), else the local tag's tag.
  T5  no fork pull request, pull request or merge_group run pushes: publish
      refuses every event but a push or dispatch on main; packages: write is
      on publish-integration-image alone in ci.yml, and its if: admits a push
      or dispatch on main only; the toolchain job has no packages permission.
  T6  the integration family follows the same rules: resolve `ci-it:<hash>-
      main` read-only, build once in integration-image, hand it to
      integration and soak (with the package index sum the build hashed),
      which need it; the image job no longer builds or leases it.
  T7  CI Gate still requires every job: its needs are every job but itself,
      failure-issue, the two publish jobs and the advisory hosted arm64 job
      integration-standalone-arm64, each with a check line; a
      skipped toolchain job passes (`once`), a failed one fails, and a
      skipped integration-image job fails on a code run.
  C1  the hosted Go cache (ruling 1906): restored in every event class with
      actions/cache/restore, saved with actions/cache/save only on main
      (go-qrdb: its nightly schedule, CI_CACHE_SAVE, #1597), keyed on the job class, the toolchain hash, go.sum
      and the build tags, with fallbacks; a pull request run never writes
      main's key; the directory is bound into the toolchain container
      (GOCACHE, GOLANGCI_LINT_CACHE, GOMODCACHE on a bridge stage).
  C2  trust classes: CI_CACHE_CLASS is `main` (push, schedule), `mq`
      (merge_group) or `pr`; in-toolchain-image.sh v7 mounts only its own
      class writable, and seeds an empty pr or mq volume from main's
      read-only; a merge_group run never mounts a pr volume, so it never
      restores what a pull request wrote.
  C3  a held local tag: a pr job may use it; a main or mq job uses it only
      when main's published digest is that image, and otherwise untags it
      and pulls or builds.
  C4  pool runners: each docker job scopes GOCACHE, GOMODCACHE and
      CI_HOST_CACHE to $CI_HOST_CACHE/<class>/.

Run: python3 -I .github/workflows/testdata/ci-v185-tests.py
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
TOP = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))
CI_PATH = os.path.join(TOP, ".github", "workflows", "ci.yml")
CACHE = os.path.join(TOP, "scripts", "ci-image-cache.sh")
TEXT = open(CI_PATH).read()
FAILS = []
DIGEST = "sha256:" + "a" * 64


def check(cond, msg):
    print(("ok   " if cond else "FAIL ") + msg)
    if not cond:
        FAILS.append(msg)


def job_block(name):
    i = TEXT.find("\n  " + name + ":\n")
    if i < 0:
        return ""
    m = re.compile(r"\n  [a-z][\w-]*:\n").search(TEXT, i + 1)
    return TEXT[i:m.start() if m else len(TEXT)]


def job_if(name):
    m = re.search(r"\n    if: \$\{\{(.*)\}\}", job_block(name))
    return m.group(1) if m else ""


def step(block, name):
    """The step's text, from its `- name:` to the next step."""
    i = block.find("\n      - name: " + name + "\n")
    if i < 0:
        return ""
    m = re.compile(r"\n      - (?:name|uses|if): ").search(block, i + 1)
    return block[i:m.start() if m else len(block)]


def step_script(block, name):
    m = re.search(r"\n      - name: " + re.escape(name) + r"\n(?:        [^\n]*\n)*?        run: \|\n((?:          [^\n]*\n|\n)*)", block)
    if not m:
        return ""
    return "\n".join(line[10:] for line in m.group(1).splitlines()) + "\n"


def jobs():
    j = TEXT.index("\njobs:\n")
    return re.findall(r"\n  ([a-z][\w-]*):\n", TEXT[j:])


# ---- stubs ------------------------------------------------------------------
MAKE = r"""#!/bin/bash
echo "make $*" >> "$STUB_DIR/log"
case "$*" in
"-s toolchain-image") echo "$TC_LOCAL"; exit 0 ;;
"-s toolchain-hash") echo "$TC_HASH"; exit 0 ;;
"-s it-image") echo "$IT_LOCAL"; exit 0 ;;
esac
case "$1" in docker-build*) echo "BUILD $*" >> "$STUB_DIR/log" ;; esac
exit 0
"""
DOCKER = r"""#!/bin/bash
echo "docker $*" >> "$STUB_DIR/log"
st=$STUB_DIR/daemon; mkdir -p "$st"
key() { printf '%s' "$1" | tr '/:@' '___'; }
case "$1" in
image)
  if [ "$2" = inspect ]; then
    t=${@: -1}; [ -f "$st/$(key "$t")" ] || exit 1
    cat "$st/$(key "$t")"; exit 0
  fi
  exit 0 ;;
load) f=${@: -1}; read -r t id < "$f"; echo "$id" > "$st/$(key "$t")"; exit 0 ;;
save) o=$3; t=$4; printf '%s %s\n' "$t" "$(cat "$st/$(key "$t")")" > "$o"; exit 0 ;;
pull) t=${@: -1}; echo "sha256:pulled" > "$st/$(key "$t")"; exit 0 ;;
tag) cp "$st/$(key "$2")" "$st/$(key "$3")"; exit 0 ;;
login) cat >/dev/null; exit 0 ;;
manifest) exit 1 ;;
esac
exit 0
"""
CURL = r"""#!/bin/bash
cat >/dev/null
echo "curl $*" >> "$STUB_DIR/log"
case "$*" in
*ghcr.io/token*) echo '{"token":"T"}'; exit 0 ;;
*/manifests/*)
  for a in "$@"; do case $a in https://*) u=$a ;; esac; done
  if [ -n "${STUB_HAVE:-}" ] && [ "${u##*/manifests/}" = "$STUB_HAVE" ]; then
    printf 'HTTP/2 200\r\ndocker-content-digest: %s\r\n\r\n' "$STUB_DIGEST"; exit 0
  fi
  exit 22 ;;
esac
exit 0
"""


def sandbox(d, toolchain_hash_target=False):
    repo = os.path.join(d, "repo")
    os.makedirs(os.path.join(repo, "scripts"))
    os.makedirs(os.path.join(d, "bin"))
    shutil.copy(CACHE, os.path.join(repo, "scripts", "ci-image-cache.sh"))
    for name, body in (("make", MAKE), ("docker", DOCKER), ("curl", CURL)):
        p = os.path.join(d, "bin", name)
        with open(p, "w") as f:
            f.write(body)
        os.chmod(p, 0o755)
    for name in ("in-toolchain-image.sh", "ci-image-history.sh"):
        p = os.path.join(repo, "scripts", name)
        with open(p, "w") as f:
            f.write('#!/bin/sh\necho "%s $*" >> "$STUB_DIR/log"\n' % name)
        os.chmod(p, 0o755)
    with open(os.path.join(repo, "Makefile"), "w") as f:
        f.write("toolchain-image:\n\t@echo x\n" + ("toolchain-hash:\n\t@echo h\n" if toolchain_hash_target else ""))
    env = {"PATH": os.path.join(d, "bin") + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
           "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "HOME": d}
    subprocess.run(["git", "init", "-q", repo], check=True, env=env)
    subprocess.run(["git", "-C", repo, "add", "-A"], check=True, env=env)
    return repo


def run_cache(args, toolchain_hash_target=False, held=(), **kw):
    with tempfile.TemporaryDirectory() as d:
        repo = sandbox(d, toolchain_hash_target)
        os.makedirs(os.path.join(d, "daemon"))
        for tag, iid in held:
            with open(os.path.join(d, "daemon", tag.replace("/", "_").replace(":", "_").replace("@", "_")), "w") as f:
                f.write(iid + "\n")
        env = {"PATH": os.path.join(d, "bin") + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
               "STUB_DIR": d, "GITHUB_SERVER_URL": "https://github.com", "GITHUB_REPOSITORY": "Org/Repo",
               "TC_LOCAL": "repo-toolchain:abc", "TC_HASH": "abc",
               "GHCR_TOKEN": "<stub>",
               "IT_LOCAL": "repo-ci-it:def", "STUB_DIGEST": DIGEST,
               "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "HOME": d}
        tar = kw.pop("TAR_CONTENT", None)
        if tar is not None:
            with open(os.path.join(d, "img.tar"), "w") as f:
                f.write(tar)
            env["IMAGE_TAR"] = os.path.join(d, "img.tar")
        env.update(kw)
        r = subprocess.run(["bash", "scripts/ci-image-cache.sh", *args], cwd=repo, env=env, capture_output=True, text=True)
        log = open(os.path.join(d, "log")).read().splitlines() if os.path.exists(os.path.join(d, "log")) else []
        return r.returncode, r.stdout, r.stderr, log


def builds(log):
    return [l for l in log if l.startswith("BUILD ")]


# ---- T1 preflight resolves once ---------------------------------------------
pre = job_block("preflight")
res = step(pre, "Resolve the toolchain image once (v1.85.0)")
check("packages: read" in re.search(r"    permissions:\n((?:      .*\n)+)", pre).group(1),
      "T1 preflight reads packages (read-only)")
check("toolchain_ref: ${{ steps.toolchain.outputs.ref }}" in pre and "toolchain_hit: ${{ steps.toolchain.outputs.hit }}" in pre,
      "T1 preflight exports toolchain_ref and toolchain_hit")
# CUSTOMIZE (go-qrdb): a pr-proven run resolves too; its full-tier fips job
# takes the image.
check("scripts/ci-image-cache.sh resolve toolchain" in res and "steps.guard.outputs.verdict == 'run'" in res
      and "steps.guard.outputs.verdict == 'pr-proven'" in res
      and "GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}" in res, "T1 the resolve step runs once, on a run verdict, with the job token")
rc, out, err, log = run_cache(["resolve", "toolchain"], STUB_HAVE="abc-main")
check(rc == 0 and out.strip() == f"ghcr.io/org/repo/toolchain@{DIGEST}" and not [l for l in log if l.startswith("docker")],
      f"T1 resolve prints main's digest reference and needs no daemon ({rc}, {out!r}, {log})")
rc, out, err, log = run_cache(["resolve", "toolchain"])
check(rc == 1 and out == "", f"T1 resolve exits 1 on a miss ({rc}, {out!r})")

# ---- T2 a hit builds nothing ------------------------------------------------
# CUSTOMIZE (go-qrdb): the toolchain job pulls preflight's digest on every
# event (it pulled on a push to main alone before), so
# `make docker-build-toolchain` finds the toolchain tag held and builds
# nothing (mf2192a, #2192: docker-build split into toolchain and
# integration-image).
db = job_block("toolchain")
pull = step(db, "Pull the toolchain image from the registry cache")
check("if: ${{ needs.preflight.outputs.toolchain_ref != '' }}" in pull
      and "IMAGE_REF: ${{ needs.preflight.outputs.toolchain_ref }}" in pull
      and "scripts/ci-image-cache.sh pull" in pull and "CI_PUBLISH" not in pull,
      "T2 toolchain pulls the digest preflight resolved, on every event")
check(db.index("- name: Pull the toolchain image from the registry cache") < db.index("- name: Build the toolchain image"),
      "T2 toolchain pulls before it builds")
rc, out, err, log = run_cache(["pull"], IMAGE_REF=f"ghcr.io/org/repo/toolchain@{DIGEST}")
check(rc == 0 and f"docker pull -q ghcr.io/org/repo/toolchain@{DIGEST}" in log
      and not [l for l in log if l.startswith("curl")] and not builds(log),
      f"T2 pull with the resolved reference pulls by digest, looks nothing up and builds nothing ({rc}, {log})")
rc, out, err, log = run_cache(["pull"], IMAGE_REF="ghcr.io/other/repo/toolchain@" + DIGEST)
check(rc != 0 and not [l for l in log if l.startswith("docker pull")], "T2 a reference to another repository's image is refused")

# ---- T3 a miss builds exactly once ------------------------------------------
# CUSTOMIZE (go-qrdb): toolchain and integration-image are the two jobs that
# build an image, one image each; every other job loads its artifact by image
# ID and none builds or pulls.
itb = job_block("integration-image")
check(db != "" and itb != "", "T3 go-qrdb has the toolchain and integration-image jobs")
check(db.count("make docker-build-toolchain MODULE_ENV_FILE") == 1 and "make docker-build-it" not in db
      and 'scripts/ci-image.sh save "$TOOLCHAIN_IMAGE"' in db,
      "T3 toolchain builds the toolchain image at most once and saves it for its consumers")
# #2193: integration-image's one registry read is its icache step's pull of
# main's published integration image, before its one build; it pulls no other
# image and publishes nothing (the publish job publishes).
itcode = "\n".join(l for l in itb.splitlines() if not l.lstrip().startswith("#"))
icache = re.search(r"\n      - name: Pull the integration image from the registry cache\n        id: icache\n((?:        [^\n]*\n|\n)*)", itb)
check(itb.count("make docker-build-it MODULE_ENV_FILE") == 1 and "make docker-build-toolchain" not in itb
      and itcode.count("ci-image-cache.sh") == 1 and icache is not None
      and "scripts/ci-image-cache.sh pull it" in icache.group(1)
      and itb.index("- name: Pull the integration image from the registry cache") < itb.index("- name: Build the integration image")
      and 'scripts/ci-image.sh save "$IT_IMAGE"' in itb,
      "T3 integration-image builds the integration image at most once, pulls only main's integration image first, and saves it for its consumers")
for name in jobs():
    if name in ("toolchain", "integration-image"):
        continue
    b = "\n".join(l for l in job_block(name).splitlines() if not l.lstrip().startswith("#"))
    # clusterproof-soak builds the release image (`make docker-build-release`),
    # the product under test, not a CI image.
    check(not re.search(r"make (-s )?docker-build(?!-release)|docker-build-(toolchain|it)|docker (buildx )?build |ci-image-cache\.sh pull", b),
          f"T3 {name} builds and pulls no CI image")
rc, out, err, log = run_cache(["pull"], TAR_CONTENT="repo-toolchain:abc sha256:built\n", IMAGE_ID="sha256:built")
check(rc == 0 and not builds(log) and not [l for l in log if l.startswith("curl")],
      f"T3 a handed-over image loads and builds nothing ({rc}, {err})")
rc, out, err, log = run_cache(["pull"], TAR_CONTENT="repo-toolchain:abc sha256:other\n", IMAGE_ID="sha256:built")
check(rc != 0 and "not the builder's" in err, f"T3 an image with another id is refused ({rc}, {err})")
rc, out, err, log = run_cache(["pull"], IMAGE_TAR="/nonexistent/img.tar", IMAGE_ID="sha256:built")
check(rc != 0 and not builds(log), "T3 a missing handover fails and never builds")
rc, out, err, log = run_cache(["save", "toolchain", "/dev/null"], held=[("repo-toolchain:abc", "sha256:built")])
check(rc == 0 and out.strip() == "sha256:built", f"T3 save prints the image id ({rc}, {out!r}, {err})")

# ---- T4 the read path tries main's tag for the content hash -----------------
rc, out, err, log = run_cache(["resolve", "toolchain"], toolchain_hash_target=True, TC_LOCAL="repo-toolchain:abc-pr",
                              STUB_HAVE="abc-main")
urls = [l for l in log if "/manifests/" in l]
check(rc == 0 and urls and all("/manifests/abc-main" in u for u in urls) and not any("abc-pr-main" in u for u in urls),
      f"T4 with a toolchain-hash target, a class-suffixed local tag reads <hash>-main ({rc}, {urls})")
rc, out, err, log = run_cache(["pull"], toolchain_hash_target=True, TC_LOCAL="repo-toolchain:abc-pr", STUB_HAVE="abc-main")
check(rc == 0 and any(l.startswith("docker tag ghcr.io/org/repo/toolchain@") and l.endswith(" repo-toolchain:abc-pr") for l in log),
      f"T4 the pulled image takes the job's own local tag ({rc}, {log})")
rc, out, err, log = run_cache(["resolve", "toolchain"], STUB_HAVE="abc-main")
check(rc == 0 and any("/manifests/abc-main" in l for l in log), "T4 without the target, the local tag's tag plus -main")
for event in ("pull_request", "merge_group", "push", "schedule"):
    rc, out, err, log = run_cache(["resolve", "toolchain"], STUB_HAVE="abc-main", GITHUB_EVENT_NAME=event)
    check(rc == 0, f"T4 a {event} run reads main's tag")

# ---- T5 no pull request or merge_group run pushes ---------------------------
for event, ref in (("pull_request", "refs/pull/7/merge"), ("pull_request_target", "refs/heads/main"),
                   ("merge_group", "refs/heads/gh-readonly-queue/main/pr-7"), ("schedule", "refs/heads/main"),
                   ("push", "refs/heads/feature")):
    for fam in ("toolchain", "it"):
        rc, out, err, log = run_cache(["publish", fam], GITHUB_EVENT_NAME=event, GITHUB_REF=ref,
                                      held=[("repo-ci-it:def", "sha256:it")])
        check(rc != 0 and not [l for l in log if l.startswith("docker push") or l.startswith("docker login")],
              f"T5 publish {fam} refuses a {event} on {ref}")
code = "\n".join(l for l in TEXT.splitlines() if not l.lstrip().startswith("#"))
# CUSTOMIZE (go-qrdb): the publish job alone holds packages: write, for its
# GHCR push; it runs on a push to main alone and every step of it that
# pushes runs under CI_PUBLISH; no other job pushes to GHCR;
# toolchain-image.yml publishes `<hash>-main`.
pub = job_block("publish")
check(code.count("packages: write") == 1 and "packages: write" in pub,
      "T5 packages: write is on publish alone")
check("github.event_name == 'push' && github.ref == 'refs/heads/main'" in job_if("publish"),
      "T5 publish runs on a push to main alone")
pushes = 0
for m in re.finditer(r"\n      - name: ([^\n]*)\n((?:        [^\n]*\n|\n)*)", pub):
    if "scripts/ci-image.sh push" in m.group(2):
        pushes += 1
        check("if: ${{ env.CI_PUBLISH == 'true' }}" in m.group(2), f"T5 publish's {m.group(1)!r} pushes on a push to main alone")
check(pushes >= 1, "T5 publish pushes")
for name in jobs():
    if name != "publish":
        check("scripts/ci-image.sh push" not in job_block(name), f"T5 {name} pushes nothing to GHCR")
check("  CI_PUBLISH: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}" in TEXT,
      "T5 CI_PUBLISH is a push to main and nothing else")

# ---- T6 the integration family ----------------------------------------------
rc, out, err, log = run_cache(["resolve", "it"], STUB_HAVE="def-main")
check(rc == 0 and out.strip() == f"ghcr.io/org/repo/ci-it@{DIGEST}", f"T6 resolve it reads ci-it:<hash>-main ({out!r})")
# CUSTOMIZE (go-qrdb): integration-features, integration-cluster and soak
# load the integration-image job's image (IT_PREBUILT=1); the image job no
# longer loads it, as no step of it ran in it.
for name in ("integration-features", "integration-cluster", "soak"):
    b = job_block(name)
    m = re.search(r"\n    needs: \[([^\]\n]*)\]", b)
    needs = [n.strip() for n in m.group(1).split(",")] if m else []
    check("integration-image" in needs and "preflight" in needs, f"T6 {name} needs preflight and integration-image: {needs}")
    check('scripts/ci-image.sh load "$RUNNER_TEMP/it-image"' in b and "IT_PREBUILT=1" in b,
          f"T6 {name} loads the integration-image job's image and builds none")
rc, out, err, log = run_cache(["pull", "it"], TAR_CONTENT="repo-ci-it:def sha256:itb\n", IMAGE_ID="sha256:itb")
check(rc == 0 and not builds(log), "T6 a handed-over integration image loads and builds nothing")

# ---- T7 CI Gate requires every job ------------------------------------------
gate = job_block("ci-gate")
gneeds = [n.strip() for n in re.search(r"\n    needs: \[([^\]]*)\]", gate).group(1).split(",")]
# CUSTOMIZE (go-qrdb): deps-bump-dispatch is a schedule-only dispatcher.
# v1.86.0: queue-sweep (merge_group API calls) and affected-audit (the
# nightly audit judges the day, not this run) are outside CI Gate.
want = [j for j in jobs() if j not in ("ci-gate", "failure-issue", "deps-bump-dispatch", "queue-sweep", "affected-audit", "integration-standalone-arm64")]
check(sorted(gneeds) == sorted(want), f"T7 CI Gate needs every job: {sorted(set(want) ^ set(gneeds))}")
for n in gneeds:
    v = "RESULT_" + n.upper().replace("-", "_")
    check(f"{v}: ${{{{ needs.{n}.result }}}}" in gate and re.search(r'\n          check ' + re.escape(n) + r' +"\$' + v + '"', gate) is not None,
          f"T7 CI Gate checks {n}")
fneeds = re.search(r"\n  failure-issue:\n(?:    .*\n)*?    needs: \[([^\]]*)\]", TEXT)
check(fneeds is not None and sorted(n.strip() for n in fneeds.group(1).split(",")) == sorted(j for j in jobs() if j != "failure-issue"),
      "T7 failure-issue needs every job")
tt = "\n".join(l for l in job_block("test-typescript").splitlines() if not l.lstrip().startswith("#"))
check(re.search(r"\n    needs: \[preflight\]\n", tt) is not None and "docker-build" not in tt
      and "needs.toolchain." not in tt and "needs.integration-image." not in tt
      and not re.search(r"ci-image|docker |in-toolchain-image", tt),
      "T7 test-typescript needs preflight alone and reads no image")

# ---- C1 the hosted Go cache -------------------------------------------------
check("uses: actions/cache@" not in TEXT, "C1 no combined actions/cache step (it would save on every event)")
saves = [m for m in re.finditer(r"\n      - name: Save the hosted Go cache \(v1\.85\.0\)\n        if: \$\{\{ (.*?) \}\}\n        uses: actions/cache/save@", TEXT)]
# CUSTOMIZE (go-qrdb, #2182): one save step per Go cache class: lint (lint),
# build (test-tags) and cover (the coverage leg `rest`). The two other
# actions/cache/save steps are the toolchain and integration-image jobs'
# digest records (#1609), which
# save under CI_PUBLISH alone.
records = TEXT.count("name: Save the toolchain image's digest record") + TEXT.count("name: Save the integration image's digest record")
check(len(saves) == 3 and TEXT.count("actions/cache/save@") == len(saves) + records == 5,
      f"C1 three save steps (lint, build, cover) beside the two digest records: {len(saves)}")
# CUSTOMIZE (go-qrdb, #1597): the save runs on main's nightly schedule alone
# (CI_CACHE_SAVE), on a hosted runner; a push to main runs on the pool or is
# proven by the queue (test/buildgates ci_runners_test.go holds the rule).
check("  CI_CACHE_SAVE: ${{ github.event_name == 'schedule' && github.ref == 'refs/heads/main' }}" in TEXT,
      "C1 CI_CACHE_SAVE is main's nightly schedule")
for m in saves:
    c = m.group(1)
    check("env.CI_CACHE_SAVE == 'true' && runner.environment == 'github-hosted'" in c and "||" not in c
          and "pull_request" not in c and "merge_group" not in c, "C1 a save runs on main's schedule only, hosted")
# #2182: the class list is pinned. Every class is a fixed name (never a
# matrix value, so no per-leg or per-job class comes back), restored by the
# jobs below and saved by exactly one of them.
CLASSES = {"lint": "lint", "lint-gates": "lint", "image": "build", "coverage": "cover", "test-tags": "build"}
SAVERS = {"lint": "lint", "test-tags": "build", "coverage": "cover"}
found = re.findall(r"\n          GO_CACHE_JOB: (\S+)", TEXT)
check(sorted(found) == sorted(CLASSES.values()) and set(found) == {"lint", "build", "cover"},
      f"C1 the Go cache classes are lint, build and cover, one GO_CACHE_JOB per restoring job: {found}")
check(not re.search(r"GO_CACHE_JOB: \S*\$\{\{", TEXT) and not re.search(r'echo "(prefix|class)=[^"\n]*(matrix|\$\{\{)', TEXT),
      "C1 no class name is built from a matrix value or an expression")
for name, klass in CLASSES.items():
    b = job_block(name)
    path = "path: ${{ runner.temp }}/ci-cache/golangci\n" if klass == "lint" else "path: ${{ runner.temp }}/ci-cache\n"
    check(f"GO_CACHE_JOB: {klass} " in b and "actions/cache/restore@" in b
          and "key: ${{ steps.gocache.outputs.prefix }}${{ hashFiles('**/go.sum') }}-${{ steps.gocache.outputs.tags }}" in b
          and "${{ steps.gocache.outputs.class }}" in b and "runner.environment == 'github-hosted'" in b
          and b.count("path: ${{ runner.temp }}/ci-cache") == b.count(path) >= 1,
          f"C1 {name} restores class {klass} keyed on the toolchain hash, go.sum and tags, with fallbacks, hosted only")
    check(("Save the hosted Go cache" in b) == (name in SAVERS), f"C1 {name} {'saves' if name in SAVERS else 'never saves'} its class")
check(sorted(SAVERS.values()) == sorted(set(CLASSES.values())), "C1 every class has exactly one saving job")
cov = job_block("coverage")
cov_ifs = re.findall(r"        id: gobound\n        if: \$\{\{ (.*?) \}\}|Save the hosted Go cache \(v1\.85\.0\)\n        if: \$\{\{ (.*?) \}\}", cov)
check(len(cov_ifs) == 2 and all((a or b).endswith(" && matrix.leg == 'rest'") for a, b in cov_ifs)
      and re.search(r"\n          - rest\n", cov) is not None,
      "C1 one coverage leg (rest) bounds and saves the cover class; the other legs restore it")
tt = job_block("test-tags")
tt_ifs = re.findall(r"        id: gobound\n        if: \$\{\{ (.*?) \}\}|Save the hosted Go cache \(v1\.85\.0\)\n        if: \$\{\{ (.*?) \}\}", tt)
check(len(tt_ifs) == 2 and all((a or b).endswith(" && matrix.leg == '1'") for a, b in tt_ifs)
      and re.search(r'\n          - "1"\n', tt) is not None,
      "C1 one test-tags leg (1) bounds and saves the build class; the other legs restore it")
lint = job_block("lint")
check('d="$RUNNER_TEMP/ci-cache/golangci"' in lint, "C1 lint bounds and saves golangci-lint's cache alone, not the Go build cache")
total = 0
for name in SAVERS:
    b = job_block(name)
    m = re.search(r"CI_GO_CACHE_MAX_MB: (\d+)", b)
    check(m is not None and "-newermt" in b, f"C1 {name} bounds its entry before the save")
    total += int(m.group(1)) if m else 0
check(0 < total <= 6 * 1024 and total * 2 < 10 * 1024,
      f"C1 the classes' bounds stay within 6 GB per go.sum, and two toolchain generations under 10 GB: {total} MB")

# ---- C2 trust classes -------------------------------------------------------
INTC = os.path.join(TOP, "scripts", "in-toolchain-image.sh")
CLASS = "CI_CACHE_CLASS: ${{ (github.event_name == 'push' || github.event_name == 'schedule') && 'main' || github.event_name == 'merge_group' && 'mq' || 'pr' }}"
for name in jobs():
    # mf2192a (#2192): a job's own lines, not the comment block job_block
    # carries after it (publish runs no stage; the comment after it names
    # in-toolchain-image.sh for the jobs below).
    own = "\n".join(l for l in job_block(name).splitlines() if not l.lstrip().startswith("#"))
    if "scripts/in-toolchain-image.sh" in own or name in ("toolchain", "integration-image"):
        check(CLASS in job_block(name), f"C2 {name} takes the three-class CI_CACHE_CLASS")
check(code.count("CI_CACHE_CLASS: ") == code.count(CLASS), "C2 no job keeps another class expression")
check(CLASS.index("'main'") < CLASS.index("merge_group") < CLASS.index("'mq'") < CLASS.index("'pr'"),
      "C2 push and schedule are main, merge_group is mq, every other event pr")
INTC_TEXT = open(INTC).read()
check('class=${CI_CACHE_CLASS:-pr}' in INTC_TEXT and '"${prefix}cache-${class}-gobuild:/cache/gobuild"' in INTC_TEXT
      and '"${prefix}cache-${class}-gomod:/cache/gomod"' in INTC_TEXT and "pr | mq | main) ;;" in INTC_TEXT,
      "C2 in-toolchain-image.sh mounts the named volumes of its own class alone (scripts/in-toolchain-image_test.sh 23, 23a)")

# ---- C3 the local-tag shortcut ----------------------------------------------
HELD = [("repo-toolchain:abc", "sha256:pr-built")]
rc, out, err, log = run_cache(["pull"], held=HELD, CI_CACHE_CLASS="pr")
check(rc == 0 and not [l for l in log if l.startswith("docker pull") or l.startswith("curl")], "C3 a pr job uses a held tag")
for klass in ("mq", "main"):
    rc, out, err, log = run_cache(["pull"], held=HELD, CI_CACHE_CLASS=klass)
    check(rc == 1 and "docker image rm repo-toolchain:abc" in log, f"C3 a {klass} job untags a held tag main did not publish, and builds ({rc}, {log})")
    rc, out, err, log = run_cache(["pull"], held=HELD, CI_CACHE_CLASS=klass, STUB_HAVE="abc-main")
    check(rc == 0 and f"docker pull -q ghcr.io/org/repo/toolchain@{DIGEST}" in log and "not main's build" in out,
          f"C3 a {klass} job replaces a held tag with main's digest ({rc}, {out})")
rc, out, err, log = run_cache(["pull"], held=HELD, GITHUB_EVENT_NAME="merge_group")
check(rc == 1 and "docker image rm repo-toolchain:abc" in log, "C3 with no class set, a merge_group run is mq")
rc, out, err, log = run_cache(["pull", "it"], held=[("repo-ci-it:def", "sha256:pr-built")], CI_CACHE_CLASS="mq")
check(rc == 1 and "docker image rm repo-ci-it:def" in log, "C3 the integration family follows the same rule")

# ---- C4 pool runners ---------------------------------------------------------
# CUSTOMIZE (go-qrdb): a pool job's Go caches are scripts/ci-cache-dir.sh's
# generation under CI_CACHE_ROOT, one tree per class.
CCD = os.path.join(TOP, "scripts", "ci-cache-dir.sh")
for klass in ("main", "mq", "pr"):
    with tempfile.TemporaryDirectory() as d:
        os.makedirs(os.path.join(d, "root"))
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "CI_CACHE_ROOT": os.path.join(d, "root"),
               "CI_CACHE_CLASS": klass, "RUNNER_ENVIRONMENT": "self-hosted", "HOME": d}
        r = subprocess.run(["bash", CCD], env=env, capture_output=True, text=True)
        check(r.returncode == 0 and r.stdout.startswith(f"CI_CACHE_DIR={d}/root/go-qrdb-ci-cache/{klass}/gen-"),
              f"C4 a {klass} pool job's caches are under <root>/go-qrdb-ci-cache/{klass}/ ({r.stdout.strip()}, {r.stderr.strip()})")
for name in ("lint", "lint-gates", "image", "coverage", "test-tags"):
    check("run: bash scripts/ci-cache-dir.sh >> \"$GITHUB_ENV\"" in job_block(name) and CLASS in job_block(name),
          f"C4 {name} points its stages at its class's caches")

print(f"ci-v185-tests: {len(FAILS)} failure(s)")
sys.exit(1 if FAILS else 0)
