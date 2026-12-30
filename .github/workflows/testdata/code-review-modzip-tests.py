"""code-review-modzip-tests.py -- runs the public-module fetch of code-review.yml
(v5.8) as the workflow runs it and asserts what it leaves behind.

The code under test is read out of the workflow file, not copied: the modzip.py
heredoc (Go's h1: hash and the bounded unpack), the require_lines, requires and
public_requires functions, and the public-module loop from `sort -u
"$WORK/deps.pubbase"` to `done < "$WORK/deps.pub"`. Each marker must be found
exactly once, or the test stops with FATAL (exit 9) and measures nothing. The
loop runs under bash with a getpub stub that serves zips from a local directory
in place of proxy.golang.org and sum.golang.org; nothing reaches the network.

  A. modzip.py, run as the workflow runs it (python3 -I modzip.py ZIP DEST
     MODULE@VERSION H1):
     1. a real module zip, github.com/josharian/intern v1.0.0 from
        proxy.golang.org (modzip/josharian-intern-v1.0.0.zip, MIT, its
        license.md inside), against the h1: that cmd/go wrote for it and the
        public go.sum carries: accepted, unpacked byte for byte, files 0644,
        directories 0755, no links;
     2. the same zip with one file changed, against the same h1:, and the
        right zip against another h1:: refused before anything is unpacked;
     3. an entry outside module@version/ (`..`, an absolute path, another
        prefix, a backslash, an empty or `.` element), a symbolic link, a
        repeated name, a newline in a name, over 50000 files, over 512 MiB
        declared, and a file that is not a zip, each with the h1: of that zip
        so the safety check and not the hash refuses it: refused with its fixed
        reason, DEST never created, nothing written outside it.
  B. the loop, with go.mod and go.sum files under a fake checkout and each
     module's sum.golang.org line served beside its zip (v5.10.3):
     1. 22 bumped public modules: the first 20 fetched, the last 2 listed as
        over the 20 public-module limit and never requested;
     2. one of each fallback: no go.sum h1:, HTTP 404, a tampered zip, a path
        outside module@version/, a symbolic link, a zip that fails partway
        through the unpack (a file and a directory of one name), whose partial
        DEST the loop removes; a require the base go.mod
        has at the same version and a first-party require are neither fetched
        nor listed; a module two go.mod files bump is fetched once; an
        upper-case path is requested case-encoded (`!b`);
     3. the 240 s deadline past: every module listed as over the budget;
     4. the 1 GiB total reached after one zip: the rest listed as over it;
     5. sum.golang.org in the public loop (v5.10.3): a go.sum h1: that is
        not sum.golang.org's (its zip never requested), a module
        sum.golang.org does not have, a second go.sum with another hash for
        the same version (checked, not skipped), and a module only a changed
        go.sum line selects (deps.pubsum), fetched after the bumps.

  C. the forge switch (v5.9.0), each piece read out of the workflow:
     1. get() on GitHub: the Authorization header file, redirects over https
        only (-L, --proto-redir =https), the API version header and the extra
        arguments (the raw Accept) reach curl; on Gitea none of the GitHub
        arguments do;
     2. my_verdicts: GitHub's CHANGES_REQUESTED counts as REQUEST_CHANGES;
        PENDING, DISMISSED, a dismissed Gitea review, another login and
        another head do not count.

  D. the review key and the two-round stop with the coordinator step
     (v5.9.8), each piece read out of the workflow:
     1. pr_diff (v5.10.6): GitHub asks the compare of the base branch with
        EVENT_SHA (`compare/<base>...<EVENT_SHA>`) in the diff media type,
        never the PR's live diff, and writes the compare's diff when the PR's
        would differ; Gitea, a base ref with `..` or a character the URL
        cannot carry, and an EVENT_SHA that is not 40 hex return 1 with no
        request; an answer that is not 2xx, or empty, returns 1 and never
        dies;
     2. the verdict body the posting step writes carries head=, patch=, ctx=
        and round=, and the guard reads them back; a rejection at the round
        limit names the label it goes to; the moved-edit fixture (the same
        change in another function) keeps the patch-id (v5.10.2); ctx= is
        the whole `@@` line, so the same change at other lines of the same
        function, or moved in a file with no function context, changes it
        (v5.10.4);
     3. the guard, from THE REVIEW KEY to the Codex login, with the forge
        stubbed: a first review is round 1, keyed by the patch and its
        hunk lines (ctx); no diff keys by head; a head that only merged main
        in without moving the PR's lines carries the approval as a new review
        on the head, APPROVE on GitHub and APPROVED on Gitea, without codex,
        and fails on a rejection; a moved edit (the same patch-id, another
        function context) and a v5.10.1 marker without ctx= carry nothing and
        codex reviews the head (v5.10.2); a merge that moved the PR's lines,
        an edit moved within its function, one moved in a file with no
        function context and a v5.10.3 ctx= carry nothing either (v5.10.4),
        while the no-context edit at the same lines carries; a label
        just added to change the route reviews again; five rounds without a
        standing approval end skip=round-limit on an unchanged head, red,
        nothing posted, no label (v5.14.4; five since v5.14.5), also when
        the latest is dismissed and when the markers predate round=; two,
        three and four rounds run the next round; a leftover
        `needs-coordinator` changes nothing (v5.14.5); `needs-owner`
        reviews nothing and hands nothing on (v5.14.4); re-adding `code-review` starts
        over, and a standing approval lets the next round run; another
        login's marker and a review without a marker do not count;
        v5.10.6 (Codex's P1 at go-xkms #2026): with the real pr_diff, a PR
        whose live diff is an approved head's while EVENT_SHA's compare diff
        is not carries nothing (codex reviews EVENT_SHA, keyed by the compare
        diff); a head that moves, or a PR that closes, between the guard's
        head check and the carried post posts nothing, skip=stale, exit 0;
        v5.10.8 (ruling 416; Codex's P1 at go-qrdb #1436): after the last
        round, needs-owner absent with no evidence (no timeline event, a
        removal by an agent principal, a bot or the reviewer, a removal
        before the latest verdict, another label's removal, any timeline
        on Gitea) starts nothing over: skip=round-limit, no label; a person's removal
        after the latest verdict, or the owner-resume label (taken off as
        it is used), is round 1 again; v5.10.10 (ruling 422): only an
        owner-resume added after the latest verdict, whose timeline id goes
        out as owner_resume_id; a leftover one is taken off and counts as
        absent;
     4. the posting step hands nothing on and no verdict names a label
        (v5.14.4, owner decision 12-01);
     5. relabel() on GitHub (names) and Gitea (label ids): it adds the label,
        swaps needs-coordinator for needs-owner, swaps a leftover needs-owner
        for needs-coordinator (v5.11.3), skips a label already there
        or a drop already gone, dies on a label the repository lacks (Gitea)
        and when the re-read labels show the change did not stick; an empty
        label to add only takes the other off (v5.10.8);
     6. changed_sum_lines (v5.10.3) on go-trusted-platform #1580's diff
        (testdata/gtp-1580-gosum.diff, its go.mod, go.sum and sdk/go/go.sum
        sections): exactly the three replaced lines, go-luks2 v0.2.0-alpha
        and go-quicraft v0.13.1-alpha in go.sum and go-quicraft v0.13.1-alpha
        in sdk/go/go.sum, with their new h1:; on a made-up diff, no /go.mod
        line, no moved line, no line of a file that is not a go.sum;
     7. THE CHANGED go.sum LINES, read out of the workflow with pr_diff
        stubbed: #1580's three lines join deps.want, one per go.mod; a public
        line goes to deps.pubsum, a go.sum beside no go.mod of the head is
        ignored; no PR diff is one "not read" line and nothing selected;
     8. THE OWNER HOLD (v5.10.8, ruling 416), each snippet read out of the
        workflow with the live PR stubbed: the twin-wait return and the
        already-approved return stop on needs-owner (go-luks2 #436); the
        posting step posts no fresh approval when needs-owner was added
        while codex ran (xkey-android #119), and a rejection still posts;
        the confirm step re-reads the labels live and does not pass when
        needs-owner was added after its first read; there is no hand-on step and no
        step reads a stop output (v5.14.4).

  E. the first-party loop (v5.10.0), read out of the workflow from `declare
     -A firsts=()` to `done < "$WORK/deps.want"`, with a getpub stub that serves both
     proxy.golang.org and sum.golang.org from a local directory:
     1. a first-party module whose go.sum, sum.golang.org and zip agree:
        fetched under $DEPS/<module>@<version>, one lookup and one zip
        requested, no forge URL; two go.mod files that require it fetch it
        once; an upper-case path is requested case-encoded in both;
     2. one of each fallback: a go.sum h1: that is not sum.golang.org's (the
        zip never requested), a zip that differs from both (a moved tag
        published as the module), a private module (sum.golang.org 404), no
        sum.golang.org line, no go.sum h1:, the proxy's 404; a public require
        neither fetched nor listed; nothing left of a refused module;
     3. the 240 s deadline past: every module listed as over the budget;
     4. a second go.sum with another hash for the same version (v5.10.3):
        the go.sum that agrees with sum.golang.org is fetched, the other
        listed as not sum.golang.org's.

  F. the fetch step names no forge archive (v5.10.3): no code line of it
     says tarball, zipball, codeload or /archive/; every getpub URL is
     proxy.golang.org or sum.golang.org; get() reads only /contents or /raw.

The test's own h1: function is checked against cmd/go's hash of the real zip
first, so the fixtures it hashes are hashed as Go hashes them.

CODE_REVIEW_TEST_YML runs it against another copy of the workflow, such as a
project's .github/workflows/code-review.yml. Needs python3 and bash only.

  python3 -I software/templates/github-actions/testdata/code-review-modzip-tests.py
"""
import base64
import hashlib
import json
import os
import re
import stat
import struct
import subprocess
import sys
import tempfile
import textwrap
import warnings
import zipfile

# v5.21.0: cr_facts (the forge's trees and dependency blobs) and cr_gen_re (no generated file verified) are stubbed in this suite: every changed path is a
# regular file at both commits and every dependency change a version bump. code-review-v5210-tests.py runs the
# real one against a stub forge.
CR_FACTS_STUB = r"""cr_facts() { jq -c '[.[]? | objects | .filename, .previous_filename | strings] as $n
  | {modes: ($n | map({key: ., value: {base: {mode: "100644"}, head: {mode: "100644"}}}) | from_entries),
     deps: ($n | map({key: ., value: "pass"}) | from_entries)}' "$1" 2>/dev/null || echo null; }
cr_gen_re() { :; }
"""

HERE = os.path.dirname(os.path.abspath(__file__))
GTP_1580 = os.path.join(HERE, "gtp-1580-gosum.diff")
YML = os.environ.get("CODE_REVIEW_TEST_YML") or os.path.join(HERE, "..", "code-review.yml")
# designed_exit (v5.21.0): the template's own definition, read from code-review.yml.
with open(YML) as _y:
    DESIGNED_EXIT = "\n".join(l[10:] for l in re.search(r"\n          designed_exit\(\) \{\n.*?\n          \}\n",
        _y.read(), re.S).group(0).strip("\n").split("\n")) + "\n"


# v5.19.0 (Tenant review B1): the head approval's env, HEAD_APPROVAL_JQ and
# its inputs, read from the workflow; every approval_of reads it.
def head_env(src):
    out = {}
    m = re.search(r"\n  HEAD_APPROVAL_JQ: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["HEAD_APPROVAL_JQ"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    for k in ("TENANT_APPROVER_ID", "SENSITIVE_PATHS", "SENSITIVE_WORDS", "SENSITIVE_PARTS"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", src)
        out[k] = m.group(1) if m else ""
    # v5.19.0: no repository list here (code-review-v5190-tests.py tests the reader).
    out["SENSITIVE_REPO_PATHS"] = ""
    # v5.20.1: skip_cause, which both gates eval (CR_SKIP_SH in the workflow env).
    m = re.search(r"\n  CR_SKIP_SH: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["CR_SKIP_SH"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    # v5.21.0: the not-code split (NOT_CODE_SH, eval'd by the code steps and both gates); the commit status
    # `Code Review` is stubbed here (code-review-v5210-tests.py runs the real one).
    m = re.search(r"\n  NOT_CODE_SH: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["NOT_CODE_SH"] = ("".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else "") + CR_FACTS_STUB
    out["CR_STATUS_SH"] = "cr_status() { :; }; cr_gate_trap() { :; }"
    out["SENSITIVE_REPO_SH"] = "cr_repo_paths() { SENSITIVE_REPO_PATHS=; export SENSITIVE_REPO_PATHS; }"
    # v5.21.0 (second review, A): cr_held, which every approval site runs, and cr_sensitive read these.
    for k in ("NON_CODE_PATHS", "REVIEWED_PATHS", "CONFIG_ONLY_EXCLUDE"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", src)
        out[k] = m.group(1) if m else ""
    # A direct cr_head_approval reads no held dependency file; a step that runs cr_held sets its own.
    out["CR_HELD"] = "[]"
    # v5.22.0: the guard reads the round's scope with REVIEW_SCOPE_JQ (code-review-v5220-tests.py holds its cases).
    m = re.search(r"\n  REVIEW_SCOPE_JQ: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["REVIEW_SCOPE_JQ"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    return out


HEAD_ENV = head_env(open(YML).read())
# The Tenant as GitHub's review API names it: its App's bot account, by id.
TENANT_USER = {"login": "automatethethings-agent[bot]", "id": int(HEAD_ENV["TENANT_APPROVER_ID"] or 0), "type": "Bot"}
REAL_ZIP = os.path.join(HERE, "modzip", "josharian-intern-v1.0.0.zip")
REAL_MV = "github.com/josharian/intern@v1.0.0"
# cmd/go's .ziphash for that zip, and the go.sum line every consumer carries.
REAL_H1 = "h1:vlS4z54oSdjm0bgjRigI+G1HpF+tI+9rE5LLzOg8HmY="

passed = failed = 0


def check(name, ok, detail=""):
    global passed, failed
    if ok:
        passed += 1
        print("PASS", name)
    else:
        failed += 1
        print("FAIL", name, detail)


def fatal(msg):
    print("FATAL:", msg, "-- the test would measure nothing")
    sys.exit(9)


def one(pattern, lines, what):
    hits = [n for n, line in enumerate(lines) if re.search(pattern, line)]
    if len(hits) != 1:
        fatal("%s: %d matches for /%s/ in %s" % (what, len(hits), pattern, YML))
    return hits[0]


def extract():
    """Return (modzip.py, the bash functions, the bash loop) from the workflow."""
    if not os.path.isfile(YML):
        fatal("no workflow at " + YML)
    lines = open(YML).read().split("\n")
    a = one(r"""^\s*cat > "\$WORK/modzip\.py" <<'PY'$""", lines, "modzip heredoc")
    b = next((n for n in range(a + 1, len(lines)) if re.match(r"^\s*PY$", lines[n])), None)
    if b is None:
        fatal("no end of the modzip heredoc")
    py = textwrap.dedent("\n".join(lines[a + 1:b])) + "\n"
    f0 = one(r"^\s*require_lines\(\) \{$", lines, "require_lines")
    f1 = one(r"^\s*# THE HEAD'S go\.mod files", lines, "end of the functions")
    one(r"^\s*public_requires\(\) \{$", lines[f0:f1], "public_requires")
    funcs = textwrap.dedent("\n".join(lines[f0:f1])) + "\n"
    l0 = one(r'^\s*sort -u "\$WORK/deps\.pubbase" -o "\$WORK/deps\.pubbase"$', lines, "loop start")
    l1 = one(r'^\s*done < "\$WORK/deps\.pub"$', lines, "loop end")
    if not f1 < l0 < l1:
        fatal("the loop markers are out of order")
    loop = textwrap.dedent("\n".join(lines[l0:l1 + 1])) + "\n"
    return py, funcs, loop


def block(lines, start, what):
    """The lines from the one match of start to the next line that is `}`."""
    a = one(start, lines, what)
    b = next((n for n in range(a + 1, len(lines)) if re.match(r"^\s*\}$", lines[n])), None)
    if b is None:
        fatal("no end of " + what)
    return textwrap.dedent("\n".join(lines[a:b + 1])) + "\n"


def part_c(tmp):
    lines = open(YML).read().split("\n")
    # The codex job only: the opencode job (Gitea only) has its own lib.sh.
    lines = lines[:one(r"^  review-opencode:$", lines, "the opencode job")]
    a = one(r"^\s*gh=\(\)$", lines, "get's GitHub arguments")
    getf = textwrap.dedent("\n".join(lines[a:a + 3])) + "\n" + block(lines, r"^\s*get\(\) \{$", "get")
    verdicts = block(lines, r"^\s*my_verdicts\(\) \{$", "my_verdicts")
    stub = os.path.join(tmp, "bin")
    os.makedirs(stub)
    with open(os.path.join(stub, "curl"), "w") as f:
        f.write('#!/bin/bash\nprintf "%s\\n" "$@" > "$ARGS"\nprintf 200\n')
    os.chmod(os.path.join(stub, "curl"), 0o755)
    for forge in ("github", "gitea"):
        args = os.path.join(tmp, "args-" + forge)
        env = dict(os.environ, PATH=stub + os.pathsep + os.environ["PATH"], FORGE=forge, HDR="/hdr", ARGS=args)
        p = subprocess.run(["bash", "-c", "set -euo pipefail\n" + getf +
                            'get https://api/x "$1" -H "Accept: raw"', "-", os.path.join(tmp, "out")],
                           env=env, capture_output=True, text=True)
        got = open(args).read().split("\n") if os.path.exists(args) else []
        gh = ["-L", "--proto-redir", "=https", "X-GitHub-Api-Version: 2022-11-28"]
        check("C1 get runs on " + forge, p.returncode == 0 and p.stdout == "200", p.stderr[-400:])
        check("C1 the header file, the extra arguments and the URL reach curl on " + forge,
              "@/hdr" in got and "Accept: raw" in got and got[-2] == "https://api/x", got)
        if forge == "github":
            check("C1 GitHub: redirects over https only and the API version", all(g in got for g in gh), got)
        else:
            check("C1 Gitea: none of GitHub's arguments", not any(g in got for g in gh), got)
    rv = lambda i, u, c, st, **k: dict(id=i, user=dict(login=u), commit_id=c, state=st, **k)
    reviews = [rv(1, "bot", "h", "CHANGES_REQUESTED"), rv(2, "bot", "h", "APPROVED"),
               rv(3, "bot", "h", "PENDING"), rv(4, "bot", "h", "DISMISSED"),
               rv(5, "bot", "h", "APPROVED", dismissed=True), rv(6, "other", "h", "APPROVED"),
               rv(7, "bot", "old", "REQUEST_CHANGES"), rv(8, "bot", "h", "REQUEST_CHANGES")]
    env = dict(os.environ, REVIEWER="bot", EVENT_SHA="h", PR_NUM="1", R=json.dumps(reviews))
    p = subprocess.run(["bash", "-c", 'set -euo pipefail\napi_all() { printf "%s" "$R"; }\n' + verdicts + "my_verdicts"],
                       env=env, capture_output=True, text=True)
    try:
        got = [(r["id"], r["state"]) for r in json.loads(p.stdout)]
    except ValueError:
        got = p.stderr[-400:]
    check("C2 my_verdicts: CHANGES_REQUESTED read as REQUEST_CHANGES; no draft, dismissal, other login or head",
          got == [(1, "REQUEST_CHANGES"), (2, "APPROVED"), (8, "REQUEST_CHANGES")], got)


DIFF = """diff --git a/x.go b/x.go
index 1111111..2222222 100644
--- a/x.go
+++ b/x.go
@@ -%d,3 +%d,3 @@ func f() {
 	a := 1
-	b := 2
+	b := 3
 	return
"""


# The moved-edit fixture (v5.10.2, Tenant Agent m2286 (3)): DIFF's change,
# applied in another function at another offset. `git patch-id` leaves out the
# whole `@@` line, so its patch-id equals DIFF's; only the ctx key differs.
DIFF_MOVED = DIFF.replace("@@ -%d,3 +%d,3 @@ func f() {", "@@ -%d,3 +%d,3 @@ func g() {")
# v5.10.4: DIFF's change in a file with no function context in its `@@` line.
DIFF_NOCTX = DIFF.replace("@@ -%d,3 +%d,3 @@ func f() {", "@@ -%d,3 +%d,3 @@")


def patch_id(diff):
    p = subprocess.run(["git", "patch-id", "--verbatim"], input=diff, capture_output=True, text=True, check=True)
    return p.stdout.split()[0]


def ctx_key(diff):
    """The guard's hunk_ctx: sha1 of one "<path><TAB><whole @@ line>" line per hunk (v5.10.4)."""
    out, f = "", ""
    for line in diff.split("\n"):
        if line.startswith("diff --git "):
            f = line.split()[-1]
        elif line.startswith("@@ "):
            out += "%s\t%s\n" % (f, line)
    return hashlib.sha1(out.encode()).hexdigest()


def ctx_key_v5102(diff):
    """v5.10.2-v5.10.3's hunk_ctx: the function context alone, without the line numbers."""
    out, f = "", ""
    for line in diff.split("\n"):
        if line.startswith("diff --git "):
            f = line.split()[-1]
        elif line.startswith("@@ "):
            out += "%s\t%s\n" % (f, re.sub(r"^@@ [^@]* @@ ?", "", line))
    return hashlib.sha1(out.encode()).hexdigest()


def part_d(tmp):
    lines = open(YML).read().split("\n")
    lines = lines[:one(r"^  review-opencode:$", lines, "the opencode job")]
    prd = block(lines, r"^\s*pr_diff\(\) \{$", "pr_diff")
    stub = os.path.join(tmp, "bin-d")
    os.makedirs(stub)
    # The stub answers by URL: the PR's live diff ($PULLS) for /pulls/, the
    # compare's ($BODY) for /compare/ (v5.10.6).
    with open(os.path.join(stub, "curl"), "w") as f:
        f.write('#!/bin/bash\nprintf "%s\\n" "$@" > "$ARGS"\n'
                'url=${@: -1}; o=""\n'
                'while [ $# -gt 0 ]; do [ "$1" != -o ] || o=$2; shift; done\n'
                'case "$url" in */compare/*) printf "%s" "$BODY" > "$o" ;; *) printf "%s" "$PULLS" > "$o" ;; esac\n'
                'printf "$CODE"\n')
    os.chmod(os.path.join(stub, "curl"), 0o755)
    sha = "c" * 40
    bsha = "b" * 40

    def d1(forge, code, body, base="main", event=sha, base_sha=bsha):
        args = os.path.join(tmp, "dargs")
        out = os.path.join(tmp, "dout")
        for f in (args, out):
            if os.path.exists(f):
                os.remove(f)
        env = dict(os.environ, PATH=stub + os.pathsep + os.environ["PATH"], FORGE=forge, HDR="/hdr",
                   ARGS=args, REPO_API="https://api/r", PR_NUM="7", CODE=code, BODY=body,
                   PULLS="the live head's diff", BASE_REF=base, BASE_SHA=base_sha, EVENT_SHA=event)
        p = subprocess.run(["bash", "-c", "set -euo pipefail\n" + prd + 'rc=0; pr_diff "$1" || rc=$?; echo "rc=$rc"',
                            "-", out], env=env, capture_output=True, text=True)
        got = open(args).read().split("\n") if os.path.exists(args) else None
        wrote = open(out).read() if os.path.exists(out) else None
        return p, got, wrote

    url = "https://api/r/compare/%s...%s" % (bsha, sha)
    for code, body, want in (("200", "diff", 0), ("406", "too large", 1), ("200", "", 1)):
        p, got, wrote = d1("github", code, body)
        check("D1 pr_diff on github, HTTP %s, %d bytes: returns %d" % (code, len(body), want),
              p.stdout.strip() == "rc=%d" % want, (p.stdout, p.stderr[-300:]))
    check("D1 pr_diff on github asks %s in the diff media type, never /pulls/" % url,
          got is not None and url in got and "@/hdr" in got and "Accept: application/vnd.github.diff" in got
          and not any("/pulls/" in a for a in got), got)
    p, got, wrote = d1("github", "200", "the compare diff")
    check("D1 the diff written is the compare's pinned to EVENT_SHA, not the PR's live one (v5.10.6)",
          p.stdout.strip() == "rc=0" and wrote == "the compare diff", (p.stdout, wrote))
    p, got, wrote = d1("github", "200", "diff", base="release/v1.2")
    check("D1 the base is the event's base commit, never the base branch (v5.10.9)",
          p.stdout.strip() == "rc=0" and got is not None and url in got
          and not any("release/v1.2" in a for a in got), got)
    for name, kw in (("on gitea", dict(forge="gitea")), ("BASE_SHA a branch name", dict(base_sha="main")),
                     ("BASE_SHA with ..", dict(base_sha=bsha + "..x")), ("empty BASE_SHA", dict(base_sha="")),
                     ("BASE_SHA with ?", dict(base_sha=bsha + "?x=1")), ("EVENT_SHA not 40 hex", dict(event="h")),
                     ("empty EVENT_SHA", dict(event=""))):
        p, got, wrote = d1(kw.pop("forge", "github"), "200", "diff", **kw)
        check("D1 pr_diff %s: returns 1 with no request" % name,
              p.stdout.strip() == "rc=1" and got is None and p.returncode == 0, (p.stdout, got, p.stderr[-300:]))

    # D2: the body the posting step writes, read out of it.
    a = one(r'^\s*jq -r --arg e "\$event" --arg s "\$EVENT_SHA" --arg m "\$MODEL"', lines, "the verdict body")
    b = one(r'^\s*"\$WORK/findings\.json" > "\$WORK/body\.md"$', lines, "the verdict body's end")
    bodyjq = textwrap.dedent("\n".join(lines[a:b + 1])) + "\n"
    w = os.path.join(tmp, "w-body")
    os.makedirs(w)
    with open(os.path.join(w, "findings.json"), "w") as f:
        json.dump({"summary": "ok", "findings": []}, f)

    def body(event, sha, pid, rnd, stop="", ctx=""):
        env = dict(os.environ, WORK=w, event=event, EVENT_SHA=sha, MODEL="m", EFFORT="medium", RUN_URL="u",
                   PATCH_ID=pid, HUNK_CTX=ctx, ROUND=str(rnd), STOPL=stop)
        # v5.10.10: the marker's resume= is empty unless the round resumed on owner-resume.
        # v5.12.15: no file left unread.
        p = subprocess.run(["bash", "-c", "set -euo pipefail\nevent=$event\nstop=$STOPL\nresume=\nunread=\n" + bodyjq], env=env,
                           capture_output=True, text=True)
        if p.returncode != 0:
            fatal("the verdict body did not render: " + p.stderr[-300:])
        return open(os.path.join(w, "body.md")).read()

    A, B, C = "a" * 40, "b" * 40, "c" * 40
    P1 = patch_id(DIFF % (10, 10))
    P1m = patch_id(DIFF % (40, 42))
    check("D2 a head that only merged main in keeps the patch-id", P1 == P1m, (P1, P1m))
    Pw = patch_id((DIFF % (10, 10)).replace("+\tb := 3", "+\tb :=  3"))
    check("D2 a whitespace-only change gets a new patch-id, so no approval carries (v5.10.1)", P1 != Pw, (P1, Pw))
    X1 = ctx_key(DIFF % (10, 10))
    Pmv, Xmv = patch_id(DIFF_MOVED % (90, 90)), ctx_key(DIFF_MOVED % (90, 90))
    check("D2 the moved-edit fixture keeps the patch-id; its ctx differs (v5.10.2)",
          Pmv == P1 and Xmv != X1, (P1, Pmv, X1, Xmv))
    Xsh, Xin = ctx_key(DIFF % (40, 42)), ctx_key(DIFF % (90, 90))
    Xn0, Xn1 = ctx_key(DIFF_NOCTX % (10, 10)), ctx_key(DIFF_NOCTX % (90, 90))
    check("D2 the same change at other lines of its function keeps the patch-id; ctx differs (v5.10.4)",
          patch_id(DIFF % (90, 90)) == P1 and len({X1, Xsh, Xin}) == 3, (X1, Xsh, Xin))
    check("D2 moved in a file with no function context: the patch-id stays, ctx differs (v5.10.4)",
          patch_id(DIFF_NOCTX % (90, 90)) == P1 and Xn0 != Xn1 and ctx_key_v5102(DIFF_NOCTX % (10, 10))
          == ctx_key_v5102(DIFF_NOCTX % (90, 90)), (Xn0, Xn1))
    check("D2 the same change at the same lines keeps ctx", ctx_key(DIFF % (10, 10)) == X1, X1)
    b0 = body("APPROVED", A, P1, 1, ctx=X1)
    check("D2 the verdict marker carries head=, patch=, ctx= and round=",
          b0.startswith("<!-- codex-review:verdict head=%s patch=%s ctx=%s round=1 -->\n" % (A, P1, X1)), b0[:200])
    b1 = body("APPROVED", A, "", 2, ctx=X1)
    check("D2 no patch-id: the marker has head= and round= only, no ctx=",
          b1.startswith("<!-- codex-review:verdict head=%s round=2 -->\n" % A), b1[:200])
    b2 = body("REQUEST_CHANGES", A, P1, 2)
    check("D2 no verdict names a label or the round limit (v5.14.4)",
          all("round limit" not in b and "needs-coordinator" not in b for b in (b0, b1, b2)), b2[-300:])

    # D3: the guard section.
    g0 = one(r"^\s*# THE REVIEW KEY \(v5\.9\.8", lines, "the review key")
    g1 = one(r"^\s*# THE PER-JOB CODEX LOGIN", lines, "the Codex login")
    guard = textwrap.dedent("\n".join(lines[g0:g1])) + "\n"
    # v5.10.8: owner_hold() and relabel() from lib.sh, which the guard calls.
    hold = block(lines, r"^\s*owner_hold\(\) \{$", "owner_hold")
    relab = block(lines, r"^\s*relabel\(\) \{$", "relabel")
    # v5.17.0 phase 1: ci_gate_state() from lib.sh, which the guard calls.
    relab += block(lines, r"^\s*ci_gate_state\(\) \{$", "ci_gate_state")
    rv = lambda i, c, st, bd, u="bot", **k: dict(id=i, user=dict(login=u), commit_id=c, state=st, body=bd,
                                                  submitted_at="2026-11-09T10:%02d:00Z" % i, **k)
    Pb = patch_id(DIFF.replace("b := 3", "b := 4") % (10, 10))
    Pc = patch_id(DIFF.replace("b := 3", "b := 5") % (10, 10))

    def run(name, reviews, diff=DIFF % (10, 10), forge="github", again="", labels=("code-review", "task:ready"),
            action="ready_for_review", label="", rc=0, out=None, post=None, absent=(), live=None,
            live_state="open", pulls=None, live_base="main", live_labels=None, timeline=(), have=None):
        w = tempfile.mkdtemp(prefix="d3-", dir=tmp)
        json.dump(list(labels if live_labels is None else live_labels), open(os.path.join(w, "have"), "w"))
        dfile = os.path.join(w, "in.diff")
        if diff is not None:
            open(dfile, "w").write(diff)
        gho = os.path.join(w, "out")
        open(gho, "w").close()
        # v5.10.6: pulls= runs the workflow's own pr_diff over the curl stub,
        # which serves `pulls` as the PR's live diff and `diff` as the compare
        # pinned to EVENT_SHA. GET /pulls/N answers the live PR: head `live`
        # (EVENT_SHA by default), state `live_state`, base `live_base`
        # (v5.10.7; the event's BASE_REF is main), labels `live_labels`
        # (`labels` by default), which DELETE takes from; the issue
        # timeline is `timeline` (v5.10.8).
        getdiff = (prd if pulls is not None
                   else 'pr_diff() { [ -s "$DFILE" ] || return 1; cp "$DFILE" "$1"; }\n')
        pre = textwrap.dedent("""\
            set -euo pipefail
            die() { echo "DIE $*" >&2; exit 7; }
            reusable() { echo ok; }  # v5.14.2's attempt reader: code-review-v5142-tests.py
            api_all() { case "$1" in "/issues/$PR_NUM/timeline?") printf '%s' "$TL" ;; *) printf '%s' "$R" ;; esac; }
            label_id() { printf '%s\n' "$1"; }  # Gitea's id, here the name the DELETE stub takes
            gha() { printf '{"check_runs":[{"name":"CI Gate","status":"completed","conclusion":"success","app":{"slug":"github-actions"}}]}'; }  # v5.17.0: CI Gate green
            api() {
              if [ "$1" = GET ] && [ "$2" = "/pulls/$PR_NUM" ]; then
                echo GET >> "$WORK/gets"
                jq -c --arg s "$LIVE" --arg st "$LIVE_STATE" --arg b "$LIVE_BASE" \
                  '{state: $st, merged: false, head: {sha: $s}, base: {ref: $b}, labels: map({name: .})}' "$WORK/have"
                return
              fi
              if [ "$1" = DELETE ] && [ "${2%/*}" = "/issues/$PR_NUM/labels" ]; then
                echo "DELETE ${2##*/}" >> "$WORK/deleted"
                jq -c --arg n "${2##*/}" 'map(select(. != $n))' "$WORK/have" > "$WORK/have.new"
                mv "$WORK/have.new" "$WORK/have"; return
              fi
              [ "$1" = POST ] && [ "$2" = "/pulls/$PR_NUM/reviews" ] || { echo "unexpected api $*" >&2; exit 3; }
              cp "$3" "$WORK/sent.json"
              st=$(jq -r '.event' "$3"); [ "$st" != APPROVE ] || st=APPROVED
              jq -nc --arg st "$st" '{id: 99, user: {login: "bot"}, state: $st}'; }
            again=$AGAIN
            labels=$LABELS
            """) + DESIGNED_EXIT + hold + relab + getdiff
        env = dict(os.environ, **HEAD_ENV, WORK=w, GITHUB_OUTPUT=gho, DFILE=dfile, R=json.dumps(reviews), FORGE=forge,
                   REVIEWER="bot", EVENT_SHA=C, PR_NUM="7", AGAIN=again, LABELS=json.dumps(list(labels)),
                   EVENT_ACTION=action, EVENT_LABEL=label,
                   LIVE=live or C, LIVE_STATE=live_state, LIVE_BASE=live_base, BASE_REF="main",
                   TL=json.dumps(list(timeline)))
        if pulls is not None:
            env.update(PATH=stub + os.pathsep + os.environ["PATH"], HDR="/hdr", ARGS=os.path.join(w, "args"),
                       REPO_API="https://api/r", BASE_REF="main", BASE_SHA="b" * 40, CODE="200", BODY=diff or "", PULLS=pulls)
        p = subprocess.run(["bash", "-c", pre + guard], env=env, capture_output=True, text=True)
        o = dict(l.split("=", 1) for l in open(gho).read().split("\n") if "=" in l)
        sent = os.path.join(w, "sent.json")
        sj = json.load(open(sent)) if os.path.exists(sent) else None
        ok = p.returncode == rc and all(o.get(k) == v for k, v in (out or {}).items())
        ok = ok and not any(k in o for k in absent)
        # v5.14.4 (owner decision 12-01): the guard hands nothing on.
        ok = ok and "stop" not in o
        ok = ok and (sj is None) == (post is None) and (post is None or post(sj))
        if rc == 1:
            ok = ok and os.path.exists(os.path.join(w, "verdict"))
        if have is not None:
            ok = ok and json.load(open(os.path.join(w, "have"))) == list(have)
        check("D3 " + name, ok, (p.returncode, o, sj, p.stdout[-300:], p.stderr[-300:]))

    run("a first review is round 1 of 5, keyed by the patch and its ctx (v5.14.5)", [],
        out={"round": "1", "limit": "5", "patch_id": P1, "hunk_ctx": X1}, absent=("stop",))
    run("no diff from the forge keys by head, round 1", [], diff=None,
        out={"round": "1", "patch_id": "", "hunk_ctx": ""})
    carried = lambda ev: lambda sj: (sj["event"] == ev and sj["commit_id"] == C and sj["body"].startswith(
        "<!-- codex-review:verdict head=%s patch=%s ctx=%s round=1 carried=%s -->\n" % (C, P1, X1, A))
        and "No findings." in sj["body"] and sj["body"].count("codex-review:verdict") == 1)
    hist1 = [rv(5, A, "APPROVED", b0), rv(6, A, "COMMENTED", "no marker")]
    # v5.18.0: a push starts no round, but the carry runs before that check,
    # so a pushed same-patch head still gets the approval.
    run("the same patch carries the approval on GitHub (APPROVE) on a push, no codex (v5.18.0)", hist1,
        action="synchronize", rc=0, out={"skip": "same-patch", "review_id": "99"}, post=carried("APPROVE"))
    run("the same patch carries the approval on Gitea (APPROVED) on a push (v5.18.0)", hist1, forge="gitea",
        action="synchronize", rc=0, out={"skip": "same-patch", "review_id": "99"}, post=carried("APPROVED"))
    run("the same patch carries the approval on ready_for_review too", hist1,
        rc=0, out={"skip": "same-patch", "review_id": "99"}, post=carried("APPROVE"))
    rej = body("REQUEST_CHANGES", A, P1, 1, ctx=X1)
    run("the same patch keeps a rejection on a push: red, nothing posted (v5.18.0)", [rv(5, A, "CHANGES_REQUESTED", rej)],
        action="synchronize", rc=1, out={"skip": "same-patch"})
    # v5.10.6 (Codex's P1 at go-xkms #2026, the regression it asked for).
    Pn = patch_id(DIFF.replace("b := 3", "b := 9") % (10, 10))
    run("the live head moved to an approved head before the diff was read: the key is EVENT_SHA's "
        "compare diff, nothing carried, codex reviews it (v5.10.6)",
        hist1, diff=DIFF.replace("b := 3", "b := 9") % (10, 10), pulls=DIFF % (10, 10),
        out={"round": "2", "patch_id": Pn}, absent=("skip",))
    run("the real pr_diff on the compare diff of an approved patch carries it (v5.10.6)",
        hist1, pulls="the live head's diff", out={"skip": "same-patch", "review_id": "99"},
        # v5.24.0: this run has a base, so the carried marker names it.
        post=lambda sj: (" base=%s base_ref=main carried=" % ("b" * 40)) in sj["body"] and carried("APPROVE")(
            dict(sj, body=sj["body"].replace(" base=%s base_ref=main" % ("b" * 40), "", 1))))
    run("the head moved between the head check and the carried post: nothing posted, skip=stale (v5.10.6)",
        hist1, live=B, rc=0, out={"skip": "stale"}, absent=("review_id",))
    run("the PR closed before the carried post: nothing posted, skip=stale (v5.10.6)",
        hist1, live_state="closed", rc=0, out={"skip": "stale"}, absent=("review_id",))
    # v5.10.7 (Codex's P1s on v5.10.6 at the re-pin PRs).
    run("the PR was retargeted before the carried post: red, nothing posted, skip=retargeted (v5.10.7)",
        hist1, live_base="release/v2", rc=1, out={"skip": "retargeted"}, absent=("review_id",))
    run("needs-owner on a head that is an approved patch: nothing carried, skip=needs-owner (v5.10.7), no label (v5.14.4)",
        hist1, labels=("code-review", "task:ready", "needs-owner"), rc=1,
        out={"skip": "needs-owner"},
        absent=("review_id",))
    run("a rejection of the same patch needs no live read: red, nothing posted, skip=same-patch",
        [rv(5, A, "CHANGES_REQUESTED", rej)], live=B, rc=1, out={"skip": "same-patch"})
    run("a moved edit (the same patch-id in another function) carries nothing: codex reviews it (v5.10.2)",
        hist1, diff=DIFF_MOVED % (90, 90), out={"round": "2", "patch_id": P1, "hunk_ctx": Xmv},
        absent=("skip",))
    run("a moved edit does not keep a rejection either: codex reviews it",
        [rv(5, A, "CHANGES_REQUESTED", rej)], diff=DIFF_MOVED % (90, 90), out={"round": "2"}, absent=("skip",))
    run("a merge of main that moved the PR's lines carries nothing: codex reviews it (v5.10.4)",
        hist1, diff=DIFF % (40, 42), out={"round": "2", "patch_id": P1, "hunk_ctx": Xsh}, absent=("skip",))
    run("an edit moved within its function carries nothing: codex reviews it (v5.10.4)",
        hist1, diff=DIFF % (90, 90), out={"round": "2", "patch_id": P1, "hunk_ctx": Xin}, absent=("skip",))
    histn = [rv(5, A, "APPROVED", body("APPROVED", A, P1, 1, ctx=Xn0))]
    run("an edit moved in a file with no function context carries nothing (v5.10.4)",
        histn, diff=DIFF_NOCTX % (90, 90), out={"round": "2", "hunk_ctx": Xn1}, absent=("skip",))
    run("the no-context edit at the same lines carries the approval",
        histn, diff=DIFF_NOCTX % (10, 10), out={"skip": "same-patch", "review_id": "99"},
        post=lambda sj: sj["event"] == "APPROVE")
    run("a v5.10.3 marker (ctx= of the function context alone) carries nothing: reviewed once more",
        [rv(5, A, "APPROVED", body("APPROVED", A, P1, 1, ctx=ctx_key_v5102(DIFF % (10, 10))))],
        out={"round": "2"}, absent=("skip",))
    run("a v5.10.1 marker without ctx= carries nothing: reviewed once more",
        [rv(5, A, "APPROVED", body("APPROVED", A, P1, 1))], out={"round": "2"}, absent=("skip",))
    run("a dismissed approval of the same patch does not carry", [rv(5, A, "DISMISSED", b0)],
        rc=0, out={"round": "2"})
    # v5.18.0: a route label no longer starts a round; the same scenario is
    # reviewed when the PR is marked ready for review.
    run("a route label just added starts no round on the same patch (v5.18.0): skip=not-ready, nothing posted",
        hist1, again="1", action="labeled", label="agent:codex", out={"skip": "not-ready"}, absent=("round",))
    run("an approval not reused (again) reviews the same patch again on ready_for_review", hist1, again="1",
        out={"round": "2"})
    # v5.21.0: a push starts the new head's round (once per head, on a green CI Gate).
    run("a push on a new patch starts its round (v5.21.0)", hist1,
        diff=DIFF_MOVED % (90, 90), action="synchronize", out={"round": "2"}, absent=("skip",))
    two = [rv(5, A, "CHANGES_REQUESTED", body("REQUEST_CHANGES", A, Pb, 1)),
           rv(6, C, "CHANGES_REQUESTED", body("REQUEST_CHANGES", C, Pc, 2))]
    # v5.12.12 (ruling 1087 (3)): the latest verdict is at EVENT_SHA, so no
    # pushed fix is pending and the round limit applies from round 5
    # (v5.14.5).
    run("two rounds, latest a rejection on this head: round 3 of 5 runs (v5.14.5)", two,
        out={"round": "3", "limit": "5"}, absent=("stop", "skip"))
    hd = lambda k, n: C if k == n else (B if k % 2 else A)
    rounds = lambda n: [rv(4 + k, hd(k, n), "CHANGES_REQUESTED",
                           body("REQUEST_CHANGES", hd(k, n), "", k)) for k in range(1, n + 1)]
    run("three rounds rejected, the same head: round 4 of 5 runs (v5.14.5)", rounds(3),
        out={"round": "4", "limit": "5"}, absent=("skip",))
    run("four rounds rejected, the same head: round 5 of 5 runs (v5.14.5)", rounds(4),
        out={"round": "5", "limit": "5"}, absent=("skip",))
    run("five rounds rejected, the same head: skip=round-limit, red, nothing posted, no label (v5.14.5)", rounds(5),
        rc=1, out={"skip": "round-limit"}, absent=("round",))
    nc = ("code-review", "task:ready", "needs-coordinator")
    run("a leftover needs-coordinator, four rounds: round 5 of 5, the limit unchanged (v5.14.5)", rounds(4), labels=nc,
        out={"round": "5", "limit": "5"}, absent=("skip",))
    run("a leftover needs-coordinator, five rounds: skip=round-limit, the limit unchanged (v5.14.5)", rounds(5), labels=nc,
        rc=1, out={"skip": "round-limit"}, absent=("round",))
    # v5.10.8 (ruling 416; Codex's P1 on v5.10.7 at go-qrdb #1436): the
    # count starts over only on evidence of the owner, never on the label's
    # absence alone. The latest of rounds(5) is review 9, submitted 10:09Z.
    unl = lambda login, at, typ="User", lab="needs-owner": dict(
        event="unlabeled", label=dict(name=lab), actor=dict(login=login, type=typ), created_at=at)
    run("needs-owner absent after five rounds, no removal in the timeline: no reset, no label (v5.10.8, v5.14.4)",
        rounds(5), rc=1, out={"skip": "round-limit"}, absent=("round",))
    run("needs-owner taken off by an agent principal: no reset (v5.10.8)", rounds(5),
        timeline=[unl("agent-example", "2026-11-09T11:00:00Z")], rc=1,
        out={"skip": "round-limit"}, absent=("round",))
    run("needs-owner taken off by a bot or by the reviewer: no reset (v5.10.8)", rounds(5),
        timeline=[unl("relabeler[bot]", "2026-11-09T11:00:00Z", "Bot"), unl("bot", "2026-11-09T11:01:00Z")],
        rc=1, out={"skip": "round-limit"}, absent=("round",))
    run("needs-owner taken off by a person before the latest verdict: no reset (v5.10.8)", rounds(5),
        timeline=[unl("owner", "2026-11-09T10:08:00Z")], rc=1,
        out={"skip": "round-limit"}, absent=("round",))
    run("another label taken off by a person: no reset (v5.10.8)", rounds(5),
        timeline=[unl("owner", "2026-11-09T11:00:00Z", lab="ci:full")], rc=1,
        out={"skip": "round-limit"}, absent=("round",))
    run("needs-owner taken off by a person after the latest verdict: round 1 of 5 again (v5.10.8)", rounds(5),
        timeline=[unl("agent-example", "2026-11-09T10:30:00Z"), unl("owner", "2026-11-09T11:00:00Z")],
        out={"round": "1", "limit": "5"}, absent=("skip", "stop"))
    run("needs-owner taken off by a person starts no round on its own event (v5.18.0): skip=not-ready", rounds(5),
        action="unlabeled", label="needs-owner", timeline=[unl("owner", "2026-11-09T11:00:00Z")],
        out={"skip": "not-ready"}, absent=("round", "owner_resume"))
    run("a person's needs-owner removal with a leftover needs-coordinator: round 1 again (v5.14.5)", rounds(5),
        labels=nc, timeline=[unl("owner", "2026-11-09T11:00:00Z")],
        out={"round": "1", "limit": "5"}, absent=("skip", "stop"))
    run("the timeline is not evidence on Gitea: no reset (v5.10.8)", rounds(5), forge="gitea",
        timeline=[unl("owner", "2026-11-09T11:00:00Z")], rc=1,
        out={"skip": "round-limit"}, absent=("round",))
    # v5.10.10 (ruling 422): the label is evidence only when its latest
    # addition is after the latest verdict (10:09Z).
    ors = ("code-review", "task:ready", "owner-resume")
    gh_add = lambda i, at: dict(id=i, event="labeled", label=dict(name="owner-resume"), created_at=at)
    gt_add = lambda i, at: dict(id=i, type="label", body="1", label=dict(name="owner-resume"), created_at=at)
    run("the owner-resume label: round 1 of 5 again; the guard leaves the label for the post (v5.10.9)",
        rounds(5), labels=ors, timeline=[gh_add(41, "2026-11-09T11:00:00Z")],
        out={"round": "1", "limit": "5", "owner_resume": "label", "owner_resume_id": "41"},
        absent=("skip", "stop"), have=["code-review", "task:ready", "owner-resume"])
    run("owner-resume on Gitea: round 1 again, the label left for the post (v5.10.9)", rounds(5), forge="gitea",
        labels=ors, timeline=[gt_add(42, "2026-11-09T06:00:00-05:00")],
        out={"round": "1", "owner_resume": "label", "owner_resume_id": "42"}, absent=("skip", "stop"))
    run("a leftover owner-resume (added before the latest verdict): taken off, no reset (v5.10.10)", rounds(5),
        labels=ors, timeline=[gh_add(41, "2026-11-09T10:05:00Z")], rc=1,
        out={"skip": "round-limit"}, absent=("round", "owner_resume"),
        have=["code-review", "task:ready"])
    run("a leftover owner-resume on Gitea (no addition in the timeline): taken off, no reset (v5.10.10)",
        rounds(5), forge="gitea", labels=ors, rc=1,
        out={"skip": "round-limit"}, absent=("round", "owner_resume"),
        have=["code-review", "task:ready"])
    run("needs-owner taken off by a person: no owner_resume for the post (v5.10.9)", rounds(5),
        timeline=[unl("owner", "2026-11-09T11:00:00Z")], out={"round": "1"},
        absent=("skip", "stop", "owner_resume"))
    run("needs-owner: skip=needs-owner, red, nothing posted, held, no label (v5.14.4)", [],
        labels=("code-review", "task:ready", "needs-owner"), rc=1,
        out={"skip": "needs-owner"}, absent=("round",))
    run("needs-owner holds over a re-added code-review, no label (v5.14.4)", two,
        action="labeled", label="code-review", labels=("code-review", "task:ready", "needs-owner"), rc=1,
        out={"skip": "needs-owner"})
    run("re-adding code-review starts over at round 1", two, action="labeled", label="code-review",
        out={"round": "1"})
    run("two rounds, latest a standing approval: the next round runs",
        two[:1] + [rv(6, B, "APPROVED", body("APPROVED", B, Pc, 2))], out={"round": "3"})
    run("two rounds, latest dismissed: round 3 runs (v5.14.5)",
        two[:1] + [rv(6, C, "APPROVED", body("APPROVED", C, Pc, 2), dismissed=True)],
        out={"round": "3"}, absent=("skip",))
    run("five rounds, latest dismissed on this head: skip=round-limit",
        rounds(4) + [rv(9, C, "APPROVED", body("APPROVED", C, "", 5), dismissed=True)],
        rc=1, out={"skip": "round-limit"})
    legacy = lambda sha: "<!-- codex-review:verdict head=%s -->\n## Codex review: Request changes\n" % sha
    D, E = "d" * 40, "e" * 40
    run("markers before round= count one round per head: five heads, skip=round-limit",
        [rv(5, A, "CHANGES_REQUESTED", legacy(A)), rv(6, B, "CHANGES_REQUESTED", legacy(B)),
         rv(7, D, "CHANGES_REQUESTED", legacy(D)), rv(8, E, "CHANGES_REQUESTED", legacy(E)),
         rv(9, C, "REQUEST_CHANGES", legacy(C))],
        rc=1, out={"skip": "round-limit"})
    run("markers before round= count one round per head: two heads, round 3",
        [rv(5, A, "CHANGES_REQUESTED", legacy(A)), rv(6, C, "REQUEST_CHANGES", legacy(C))],
        out={"round": "3"}, absent=("skip",))
    run("another login's marker and an unmarked review do not count",
        [rv(5, A, "CHANGES_REQUESTED", legacy(A), u="other"), rv(6, B, "CHANGES_REQUESTED", "plain"),
         rv(7, B, "CHANGES_REQUESTED", legacy(B))], out={"round": "2"})

    # D4 (v5.14.4, owner decision 12-01): the posting step hands nothing on.
    check("D4 the posting step sets no stop and outputs none",
          not any(re.match(r"^\s*stop=(\"\"|needs-)", l) for l in lines)
          and not any("stop=$stop" in l or "stop=needs-" in l for l in lines if not l.lstrip().startswith("#")),
          [l for l in lines if "stop=" in l][:5])

    # D5: relabel() and label_id(), with the forge stubbed.
    rl = block(lines, r"^\s*label_id\(\) \{$", "label_id") + block(lines, r"^\s*relabel\(\) \{$", "relabel")
    fake = textwrap.dedent('''\
        set -euo pipefail
        die() { echo "DIE $*" >&2; exit 7; }
        api_all() { [ "$1" = "/labels?" ] || exit 3; printf '%s' "$REPO_LABELS"; }
        api() {
          echo "$1 $2" >> "$WORK/calls"
          case "$1 $2" in
            "GET /pulls/$PR_NUM") jq -c '{labels: [.[] | {name: .}]}' "$WORK/have" ;;
            "POST /issues/$PR_NUM/labels")
              cp "$3" "$WORK/posted.json"
              [ -n "$STICKY" ] || { echo '[]'; return; }
              jq -r '.labels[0]' "$3" | while read -r l; do
                case "$l" in
                  *[!0-9]*) n=$l ;;
                  *) n=$(jq -r --argjson i "$l" '.[] | select(.id == $i) | .name' <<<"$REPO_LABELS") ;;
                esac
                jq -c --arg n "$n" '. + [$n]' "$WORK/have" > "$WORK/have.new"; mv "$WORK/have.new" "$WORK/have"
              done
              echo '[]' ;;
            "DELETE /issues/$PR_NUM/labels/"*)
              k=${2##*/}
              case "$k" in
                *[!0-9]*) n=$k ;;
                *) n=$(jq -r --argjson i "$k" '.[] | select(.id == $i) | .name' <<<"$REPO_LABELS") ;;
              esac
              jq -c --arg n "$n" 'map(select(. != $n))' "$WORK/have" > "$WORK/have.new"; mv "$WORK/have.new" "$WORK/have"
              echo '' ;;
            *) echo "unexpected api $*" >&2; exit 3 ;;
          esac
        }
        ''')
    repo_labels = json.dumps([{"id": 11, "name": "code-review"}, {"id": 21, "name": "needs-coordinator"},
                              {"id": 22, "name": "needs-owner"}])

    def relabel(name, forge, have, args, rc, want_have=None, calls=None, sticky="1", labels=repo_labels):
        w = tempfile.mkdtemp(prefix="d5-", dir=tmp)
        json.dump(list(have), open(os.path.join(w, "have"), "w"))
        env = dict(os.environ, WORK=w, FORGE=forge, PR_NUM="7", REPO_LABELS=labels, STICKY=sticky)
        p = subprocess.run(["bash", "-c", fake + rl + 'relabel "$@"', "-"] + list(args), env=env,
                           capture_output=True, text=True)
        got = json.load(open(os.path.join(w, "have")))
        cl = open(os.path.join(w, "calls")).read().split("\n")[:-1] if os.path.exists(os.path.join(w, "calls")) else []
        ok = p.returncode == rc and (want_have is None or sorted(got) == sorted(want_have))
        ok = ok and (calls is None or calls(cl, w))
        check("D5 " + name, ok, (p.returncode, got, cl, p.stderr[-300:]))

    posted = lambda v: lambda cl, w: json.load(open(os.path.join(w, "posted.json"))) == {"labels": [v]}
    relabel("GitHub adds needs-coordinator by name", "github", ["code-review"], ["needs-coordinator"], 0,
            ["code-review", "needs-coordinator"], posted("needs-coordinator"))
    relabel("Gitea adds needs-coordinator by id", "gitea", ["code-review"], ["needs-coordinator"], 0,
            ["code-review", "needs-coordinator"], posted(21))
    relabel("GitHub swaps needs-coordinator for needs-owner", "github", ["code-review", "needs-coordinator"],
            ["needs-owner", "needs-coordinator"], 0, ["code-review", "needs-owner"],
            lambda cl, w: "DELETE /issues/7/labels/needs-coordinator" in cl)
    relabel("Gitea swaps needs-coordinator for needs-owner by id", "gitea", ["code-review", "needs-coordinator"],
            ["needs-owner", "needs-coordinator"], 0, ["code-review", "needs-owner"],
            lambda cl, w: "DELETE /issues/7/labels/21" in cl)
    relabel("GitHub swaps a leftover needs-owner for needs-coordinator (v5.11.3)", "github",
            ["code-review", "needs-owner"], ["needs-coordinator", "needs-owner"], 0,
            ["code-review", "needs-coordinator"],
            lambda cl, w: "DELETE /issues/7/labels/needs-owner" in cl and posted("needs-coordinator")(cl, w))
    relabel("Gitea swaps a leftover needs-owner for needs-coordinator by id (v5.11.3)", "gitea",
            ["code-review", "needs-owner"], ["needs-coordinator", "needs-owner"], 0,
            ["code-review", "needs-coordinator"],
            lambda cl, w: "DELETE /issues/7/labels/22" in cl and posted(21)(cl, w))
    relabel("a label already there and a drop already gone: no write", "github", ["code-review", "needs-owner"],
            ["needs-owner", "needs-coordinator"], 0, ["code-review", "needs-owner"],
            lambda cl, w: not any(c.startswith(("POST", "DELETE")) for c in cl))
    relabel("Gitea, the repository lacks the label: dies", "gitea", ["code-review"], ["needs-coordinator"], 7,
            labels=json.dumps([{"id": 11, "name": "code-review"}]))
    relabel("a 200 that did not apply the label: dies on the re-read", "gitea", ["code-review"],
            ["needs-coordinator"], 7, ["code-review"], sticky="")
    relabel("an empty label to add takes owner-resume off and adds nothing (v5.10.8)", "github",
            ["code-review", "owner-resume"], ["", "owner-resume"], 0, ["code-review"],
            lambda cl, w: not any(c.startswith("POST") for c in cl) and "DELETE /issues/7/labels/owner-resume" in cl)

    # D8 (v5.10.8, ruling 416): THE OWNER HOLD on every approval-reuse path and
    # the hand-on pinned to the run's head, each snippet read out of the
    # workflow. The live PR's labels come from LIVE_SEQ, one list per GET
    # (the last repeats).
    def span(start, end, after=None, last=True):
        """Lines from the one match of start (the first after `after`, if given) to end."""
        i0 = 0 if after is None else one(after, lines, "after " + after)
        hits = [i for i in range(i0, len(lines)) if re.search(start, lines[i])]
        if not hits or (after is None and len(hits) != 1):
            fatal("%d lines match %r" % (len(hits), start))
        j = next((k for k in range(hits[0], len(lines)) if re.search(end, lines[k])), None)
        if j is None:
            fatal("no %r after %r" % (end, start))
        return textwrap.dedent("\n".join(lines[hits[0]:j + 1 if last else j])) + "\n"

    hold = block(lines, r"^\s*owner_hold\(\) \{$", "owner_hold")
    stub8 = textwrap.dedent('''\
        set -euo pipefail
        die() { echo "DIE $*" >&2; exit 7; }
        load_token() { :; }
        my_verdicts() { printf '%s' "$MINE"; }
        relabel() { echo "relabel $*" >> "$WORK/relabels"; }
        api() {
          [ "$1 $2" = "GET /pulls/$PR_NUM" ] || { echo "unexpected api $*" >&2; exit 3; }
          n=$(cat "$WORK/gets" 2>/dev/null || echo 0); echo $((n + 1)) > "$WORK/gets"
          jq -c --argjson n "$n" --arg s "$LIVE" \\
            '(.[$n] // .[-1]) as $l | {state: "open", head: {sha: $s}, base: {ref: "main"}, labels: ($l | map({name: .}))}' \\
            <<<"$LIVE_SEQ"
        }
        mine=$MINE
        labels=$LABELS
        ''')
    C8 = "c" * 40
    app = json.dumps([dict(id=5, commit_id=C8, state="APPROVED", body="ok")])
    snips = {
        "twin": span(r'^\s*if \[ "\$twin_waited" -gt 0 \]; then$', r"^\s*die \"the twin run on \$EVENT_SHA that came first") + "fi\n",
        "approved": span(r'^\s*again=""$', r"^\s*esac$"),
        "post": span(r"^\s*# The LIVE PR again: codex took minutes\.", r"^\s*send=\$event want=\$event$", last=False)
                + 'echo POSTING\n',
        "confirm": span(r'^\s*pr=\$\(api GET "/pulls/\$PR_NUM"\)$', r'^\s*echo "\$REVIEWER approved \$EVENT_SHA\."$',
                        after=r"^\s*- name: Confirm a codex verdict stands on this head$"),
    }

    def hold8(name, snip, seq, rc, out=None, absent=(), gets=None, say=None, relabels=None, live=C8, **env8):
        w = tempfile.mkdtemp(prefix="d8-", dir=tmp)
        env = dict(os.environ, **HEAD_ENV, WORK=w, GITHUB_OUTPUT=os.path.join(w, "out"), FORGE="github", PR_NUM="7",
                   EVENT_SHA=C8, LIVE=live, BASE_REF="main", REVIEWER="bot", LIVE_SEQ=json.dumps(seq),
                   MINE=app, LABELS=json.dumps(seq[0]), twin_waited="30", agent="codex",
                   EVENT_ACTION="synchronize", EVENT_LABEL="", event="APPROVED", REVIEW_ID="", STOP="needs-coordinator")
        env.update(env8)
        # v5.14.2: the attempt reader is code-review-v5142-tests.py's.
        script = stub8 + hold + "reusable() { echo ok; }\n" + "twin_waited=$twin_waited agent=$agent event=$event\n" + snips[snip]
        p = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)
        rd = lambda f: open(os.path.join(w, f)).read() if os.path.exists(os.path.join(w, f)) else ""
        o = dict(l.split("=", 1) for l in rd("out").split("\n") if "=" in l)
        ok = p.returncode == rc and all(o.get(k) == v for k, v in (out or {}).items())
        ok = ok and not any(k in o for k in absent)
        ok = ok and "stop" not in o  # v5.14.4: no hand-on
        ok = ok and (gets is None or rd("gets").strip() == str(gets))
        ok = ok and (say is None or say in p.stdout)
        ok = ok and (relabels is None or rd("relabels").split("\n")[:-1] == list(relabels))
        if out and out.get("skip") == "needs-owner":
            ok = ok and os.path.exists(os.path.join(w, "verdict")) and "POSTING" not in p.stdout
        check("D8 " + name, ok, (p.returncode, o, rd("gets"), rd("relabels"), p.stdout[-300:], p.stderr[-300:]))

    clean, held = ["code-review"], ["code-review", "needs-owner"]
    hold8("twin-wait: the older run approved, needs-owner read live after the wait: stop", "twin", [held], 1,
          {"skip": "needs-owner"}, gets=1)
    hold8("twin-wait: the older run approved, no needs-owner: skip=reviewed", "twin", [clean], 0,
          {"skip": "reviewed"}, gets=1)
    hold8("already approved, labelled needs-owner: stop, no reuse", "approved", [held], 1,
          {"skip": "needs-owner"})
    hold8("already approved, no needs-owner: skip=reviewed", "approved", [clean], 0, {"skip": "reviewed"})
    hold8("posting step: needs-owner added while codex ran: no fresh approval", "post", [held], 1,
          {"skip": "needs-owner"}, gets=1)
    hold8("posting step: no needs-owner: the approval posts", "post", [clean], 0, absent=("skip",), say="POSTING")
    hold8("posting step: needs-owner, a rejection still posts", "post", [held], 0, absent=("skip",),
          say="POSTING", event="REQUEST_CHANGES")
    hold8("confirm: needs-owner added between the decision and the confirm: does not pass", "confirm",
          [clean, held], 1, {"skip": "needs-owner"}, gets=2)
    hold8("confirm: no needs-owner on the live re-read: passes", "confirm", [clean, clean], 0, gets=2,
          say="bot approved " + C8)
    # D8 (v5.14.4, owner decision 12-01): there is no hand-on step, and no
    # step reads a stop output.
    check("D8 no hand-on step and no stop output read",
          not any(re.match(r"^\s*- name: Hand a stopped review loop on$", l) for l in lines)
          and not any("outputs.stop" in l for l in lines))
    ci = one(r"^\s*- name: Confirm a codex verdict stands on this head$", lines, "the confirm step")
    conf_head = "\n".join(lines[ci:ci + 3])
    check("D8 confirm: the step keeps id confirm (the re-arm step reads its outcome)",
          re.search(r"^\s*id: confirm$", conf_head, re.M) is not None, conf_head)


def h1_of(zpath):
    """Go's dirhash Hash1 over a module zip's files, written independently."""
    with zipfile.ZipFile(zpath) as z:
        h = hashlib.sha256()
        for i in sorted(z.infolist(), key=lambda i: i.filename):
            h.update(("%s  %s\n" % (hashlib.sha256(z.read(i)).hexdigest(), i.filename)).encode())
    return "h1:" + base64.b64encode(h.digest()).decode()


def make_zip(path, entries, method=zipfile.ZIP_DEFLATED):
    """entries: (name, bytes) or (name, bytes, unix mode)."""
    with zipfile.ZipFile(path, "w", method) as z, warnings.catch_warnings():
        warnings.simplefilter("ignore")  # the repeated-name case
        for e in entries:
            info = zipfile.ZipInfo(e[0], (2026, 10, 29, 0, 0, 0))
            info.compress_type = method
            info.external_attr = (e[2] if len(e) > 2 else stat.S_IFREG | 0o644) << 16
            z.writestr(info, e[1])
    return path


def tree(root):
    out = []
    for d, dirs, files in os.walk(root):
        for n in dirs + files:
            out.append(os.path.relpath(os.path.join(d, n), root))
    return sorted(out)


def run_modzip(modzip, zpath, dest, mv, want):
    p = subprocess.run([sys.executable, "-I", modzip, zpath, dest, mv, want],
                       capture_output=True, text=True, timeout=120)
    return p.returncode, p.stderr.strip()


def part_a(tmp, modzip):
    check("A0 the test's h1: equals cmd/go's for the real zip", h1_of(REAL_ZIP) == REAL_H1, h1_of(REAL_ZIP))

    dest = os.path.join(tmp, "a1", REAL_MV)
    os.makedirs(os.path.dirname(dest))
    rc, err = run_modzip(modzip, REAL_ZIP, dest, REAL_MV, REAL_H1)
    check("A1 the real zip with its go.sum h1: is accepted", rc == 0 and err == "", "rc=%d %s" % (rc, err))
    with zipfile.ZipFile(REAL_ZIP) as z:
        want = {i.filename[len(REAL_MV) + 1:]: z.read(i) for i in z.infolist() if not i.is_dir()}
    got = {}
    modes_ok = True
    for rel in tree(dest) if os.path.isdir(dest) else []:
        p = os.path.join(dest, rel)
        st = os.lstat(p)
        if stat.S_ISREG(st.st_mode):
            got[rel] = open(p, "rb").read()
            modes_ok &= stat.S_IMODE(st.st_mode) == 0o644
        elif stat.S_ISDIR(st.st_mode):
            modes_ok &= stat.S_IMODE(st.st_mode) == 0o755
        else:
            modes_ok = False
    check("A1 it unpacks byte for byte under DEST", got == want and len(want) == 5, sorted(got))
    check("A1 files 0644, directories 0755, no links", modes_ok and stat.S_IMODE(os.stat(dest).st_mode) == 0o755)

    with zipfile.ZipFile(REAL_ZIP) as z:
        ents = [(i.filename, z.read(i)) for i in z.infolist()]
    tampered = [(n, d + b"\n// tampered\n" if n.endswith("/intern.go") else d) for n, d in ents]
    zt = make_zip(os.path.join(tmp, "tampered.zip"), tampered)
    other = make_zip(os.path.join(tmp, "other.zip"), [(REAL_MV + "/go.mod", b"module x\n")])
    for n, (name, zpath, h) in enumerate((("A2 a changed file against the real h1:", zt, REAL_H1),
                                          ("A2 the real zip against another h1:", REAL_ZIP, h1_of(other)))):
        dest = os.path.join(tmp, "a2-%d" % n, REAL_MV)
        os.makedirs(os.path.dirname(dest))
        rc, err = run_modzip(modzip, zpath, dest, REAL_MV, h)
        check(name + " is refused", rc == 1 and err == "its zip does not match the go.sum h1: hash", "rc=%d %s" % (rc, err))
        check(name + ": DEST never created", not os.path.lexists(dest))

    mv = "example.com/m@v1.0.0"
    outside = "its zip has a path outside module@version/"
    big = make_zip(os.path.join(tmp, "big.zip"), [(mv + "/big", b"abcd")], zipfile.ZIP_STORED)
    big_h = h1_of(big)
    raw = bytearray(open(big, "rb").read())
    cd = raw.find(b"PK\x01\x02")
    raw[cd + 24:cd + 28] = struct.pack("<I", (512 << 20) + 1)  # the central directory's uncompressed size
    open(big, "wb").write(raw)
    junk = os.path.join(tmp, "junk.zip")
    open(junk, "wb").write(b"not a zip\n")
    cases = [
        ("A3 a .. element", [(mv + "/go.mod", b"m"), (mv + "/../../evil", b"x")], outside),
        ("A3 an absolute path", [(mv + "/go.mod", b"m"), ("/tmp/evil", b"x")], outside),
        ("A3 another prefix", [(mv + "/go.mod", b"m"), ("example.com/n@v1.0.0/evil", b"x")], outside),
        ("A3 a backslash", [(mv + "/go.mod", b"m"), (mv + "/..\\..\\evil", b"x")], outside),
        ("A3 an empty element", [(mv + "/go.mod", b"m"), (mv + "//evil", b"x")], outside),
        ("A3 a . element", [(mv + "/go.mod", b"m"), (mv + "/./evil", b"x")], outside),
        ("A3 a bare prefix file", [(mv, b"x")], outside),
        ("A3 a symbolic link", [(mv + "/go.mod", b"m"), (mv + "/evil", b"../../../evil", stat.S_IFLNK | 0o777)],
         "its zip has a symbolic link"),
        ("A3 a repeated name", [(mv + "/go.mod", b"m"), (mv + "/go.mod", b"n")],
         "its zip repeats a name or has a newline in one"),
        ("A3 a newline in a name", [(mv + "/go.mod", b"m"), (mv + "/a\nb", b"x")],
         "its zip repeats a name or has a newline in one"),
        ("A3 over 50000 files", [(mv + "/f%05d" % n, b"") for n in range(50001)],
         "its zip is over 50000 files or 512 MiB"),
        ("A3 over 512 MiB declared", (big, big_h), "its zip is over 50000 files or 512 MiB"),
        ("A3 not a zip", (junk, REAL_H1), "its zip could not be read or unpacked"),
    ]
    for n, (name, ents, reason) in enumerate(cases):
        box = os.path.join(tmp, "a3-%02d" % n)
        dest = os.path.join(box, "deep", "proxy", mv)
        os.makedirs(os.path.dirname(dest))
        if isinstance(ents, tuple):
            zpath, h = ents
        else:
            zpath = make_zip(os.path.join(tmp, "a3-%02d.zip" % n), ents, zipfile.ZIP_STORED)
            h = h1_of(zpath)
        rc, err = run_modzip(modzip, zpath, dest, mv, h)
        check(name + " is refused", rc == 1 and err == reason, "rc=%d %r" % (rc, err))
        check(name + ": DEST never created, nothing outside it", not os.path.lexists(dest)
              and tree(box) == ["deep", os.path.join("deep", "proxy"), os.path.join("deep", "proxy", "example.com")],
              tree(box))


def escape(s):
    return re.sub(r"[A-Z]", lambda m: "!" + m.group(0).lower(), s)


def serve(fix, m, v, entries):
    """Put a zip of entries where the getpub stub serves m@v; return its h1:."""
    d = os.path.join(fix, escape(m), "@v")
    os.makedirs(d, exist_ok=True)
    return h1_of(make_zip(os.path.join(d, escape(v) + ".zip"), entries))


def lookup(fix, m, v):
    path = os.path.join(fix, "sum.golang.org", "lookup", escape(m) + "@" + escape(v))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    return path


def sumdb(fix, m, v, h1):
    """Serve sum.golang.org's lookup of m@v, its h1: line h1."""
    open(lookup(fix, m, v), "w").write(
        "4242\n%s %s %s\n%s %s/go.mod h1:%s\n\ngo.sum database tree\n"
        % (m, v, h1, m, v, base64.b64encode(b"\1" * 32).decode()))


def good(m, v):
    return [(m + "@" + v + "/go.mod", ("module %s\n" % m).encode()), (m + "@" + v + "/a.go", b"package a\n")]


STUB = r'''
set -eo pipefail
getpub() {
  local p=${1#https://}
  echo "$1" >> "$WORK/urls"
  if [ -f "$FIX/$p" ]; then cp "$FIX/$p" "$2"; echo 200; else echo 404; fi
}
: > "$WORK/deps.ok"
: > "$WORK/deps.missing"
: > "$WORK/urls"
prefix="github.com/owner/"
deadline=$(( $(date +%s) + DEADLINE_OFF ))
total=0
max_total=$MAX_TOTAL
'''

DRIVE = r'''
: > "$WORK/deps.pubhead"
: > "$WORK/deps.pubbase"
for f in $MODS; do public_requires "$SRC/$f" "$f" >> "$WORK/deps.pubhead"; done
[ ! -f "$WORK/base.mod" ] || public_requires "$WORK/base.mod" go.mod >> "$WORK/deps.pubbase"
'''


def run_loop(tmp, tag, modzip_src, funcs, loop, gomods, gosums, base, fix, deadline_off=240, max_total=1 << 30,
             pubsum=""):
    root = os.path.join(tmp, tag)
    work, deps, src = (os.path.join(root, d) for d in ("work", "deps", "src"))
    for d in (work, deps, src):
        os.makedirs(d)
    if pubsum:
        open(os.path.join(work, "deps.pubsum"), "w").write(pubsum)
    open(os.path.join(work, "modzip.py"), "w").write(modzip_src)
    for f, text in gomods.items():
        os.makedirs(os.path.dirname(os.path.join(src, f)), exist_ok=True)
        open(os.path.join(src, f), "w").write(text)
    for f, text in gosums.items():
        open(os.path.join(src, f), "w").write(text)
    if base is not None:
        open(os.path.join(work, "base.mod"), "w").write(base)
    script = os.path.join(root, "harness.sh")
    open(script, "w").write(STUB + funcs + DRIVE + loop)
    env = dict(os.environ, WORK=work, DEPS=deps, SRC=src, FIX=fix, MODS=" ".join(sorted(gomods)),
               DEADLINE_OFF=str(deadline_off), MAX_TOTAL=str(max_total))
    p = subprocess.run(["bash", script], env=env, capture_output=True, text=True, timeout=300)
    read = lambda n: open(os.path.join(work, n)).read().splitlines()
    return p, read("deps.ok"), read("deps.missing"), read("urls"), deps


def gomod(reqs):
    return "module github.com/owner/self\n\ngo 1.27\n\nrequire (\n" + "".join("\t%s %s\n" % r for r in reqs) + ")\n"


def part_b(tmp, modzip_src, funcs, loop):
    fix = os.path.join(tmp, "fix")
    pfix = os.path.join(fix, "proxy.golang.org")
    proxy = lambda deps, m, v: os.path.join(deps, "proxy", m.replace("/", "_") + "@" + v)
    ok_line = "- %s@%s: %s (public, from the module proxy, go.sum and sum.golang.org h1: verified)"

    def pub(m, v, entries):
        """Serve m@v's zip and its sum.golang.org line; return its h1:."""
        h = serve(pfix, m, v, entries)
        sumdb(fix, m, v, h)
        return h

    # B1: 22 bumps, the first 20 (sorted) fetched.
    mods = [("example.com/m%02d" % n, "v1.0.%d" % n) for n in range(1, 23)]
    sums = "".join("%s %s %s\n" % (m, v, pub(m, v, good(m, v))) for m, v in mods)
    p, ok, miss, urls, deps = run_loop(tmp, "b1", modzip_src, funcs, loop, {"go.mod": gomod(mods)},
                                       {"go.sum": sums}, None, fix)
    check("B1 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("B1 20 fetched", ok == [ok_line % (m, v, proxy(deps, m, v)) for m, v in mods[:20]], ok)
    check("B1 the 21st and 22nd over the limit", miss == ["- %s@%s: not fetched, over the 20 public-module limit per review"
                                                          % mv for mv in mods[20:]], miss)
    check("B1 only 20 looked up and requested", len(urls) == 40 and not any("m21" in u or "m22" in u for u in urls), urls)
    check("B1 each fetched module unpacked", all(os.path.isfile(os.path.join(proxy(deps, m, v), "a.go")) for m, v in mods[:20]))

    # B2: one of each fallback.
    toml = ("github.com/BurntSushi/toml", "v1.2.3")
    gone = ("example.com/gone", "v1.0.0")
    nosum = ("example.com/nosum", "v1.0.0")
    tamper = ("example.com/tamper", "v1.0.0")
    escape_ = ("example.com/escape", "v1.0.0")
    link = ("example.com/link", "v1.0.0")
    collide = ("example.com/collide", "v1.0.0")
    same = ("example.com/same", "v1.0.0")
    first = ("github.com/owner/first", "v1.0.0")
    h_toml = pub(*toml, good(*toml))
    h_same = pub(*same, good(*same))
    h_tamper = pub(*tamper, good(*tamper))
    serve(pfix, *tamper, good(*tamper)[:1] + [(tamper[0] + "@" + tamper[1] + "/a.go", b"package evil\n")])
    h_escape = pub(*escape_, good(*escape_) + [(escape_[0] + "@" + escape_[1] + "/../../../evil", b"x")])
    h_link = pub(*link, good(*link) + [(link[0] + "@" + link[1] + "/evil", b"../../../evil", stat.S_IFLNK | 0o777)])
    cm = collide[0] + "@" + collide[1]
    h_collide = pub(*collide, good(*collide) + [(cm + "/a.go/b.go", b"package b\n")])
    pub(*first, good(*first))
    zero = "h1:" + base64.b64encode(b"\0" * 32).decode()
    sumdb(fix, *gone, zero)
    sums = "".join("%s %s %s\n" % (m, v, h) for (m, v), h in (
        (toml, h_toml), (gone, zero), (tamper, h_tamper),
        (escape_, h_escape), (link, h_link), (collide, h_collide), (same, h_same)))
    reqs = [toml, gone, nosum, tamper, escape_, link, collide, same, first]
    p, ok, miss, urls, deps = run_loop(tmp, "b2", modzip_src, funcs, loop,
                                       {"go.mod": gomod(reqs), "sub/go.mod": gomod([toml])},
                                       {"go.sum": sums, "sub/go.sum": sums}, gomod([same]), fix)
    check("B2 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("B2 the upper-case module fetched once", ok == [ok_line % (*toml, proxy(deps, *toml))], ok)
    check("B2 it is looked up and requested case-encoded",
          "https://proxy.golang.org/github.com/!burnt!sushi/toml/@v/v1.2.3.zip" in urls
          and "https://sum.golang.org/lookup/github.com/!burnt!sushi/toml@v1.2.3" in urls and len(urls) == 12, urls)
    nf = "- %s@%s: not fetched, "
    want = sorted([
        nf % gone + "the module proxy answered HTTP 404",
        nf % nosum + "no h1: hash for it in the go.sum beside go.mod",
        nf % tamper + "its zip does not match the go.sum h1: hash",
        nf % escape_ + "its zip has a path outside module@version/",
        nf % link + "its zip has a symbolic link",
        nf % collide + "its zip could not be read or unpacked",
    ])
    check("B2 each fallback listed with its reason", sorted(miss) == want, miss)
    check("B2 the base require and the first-party require neither fetched nor listed",
          not any("same" in x or "owner/first" in x for x in ok + miss + urls))
    check("B2 nothing left of a refused module", sorted(os.listdir(os.path.join(deps, "proxy"))) ==
          [os.path.basename(proxy(deps, *toml))] and not os.path.lexists(os.path.join(os.path.dirname(deps), "evil")),
          os.listdir(os.path.join(deps, "proxy")))

    # B3: the deadline has passed.
    three = mods[:3]
    sums = "".join("%s %s %s\n" % (m, v, h1_of(os.path.join(pfix, m, "@v", v + ".zip"))) for m, v in three)
    p, ok, miss, urls, deps = run_loop(tmp, "b3", modzip_src, funcs, loop, {"go.mod": gomod(three)},
                                       {"go.sum": sums}, None, fix, deadline_off=-1)
    budget = "- %s@%s: not fetched, the fetch budget (240 s, 1 GiB) ran out"
    check("B3 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("B3 past the deadline nothing fetched", ok == [] and urls == [] and miss == [budget % mv for mv in three], miss)

    # B4: the total is reached after the first zip.
    p, ok, miss, urls, deps = run_loop(tmp, "b4", modzip_src, funcs, loop, {"go.mod": gomod(three)},
                                       {"go.sum": sums}, None, fix, max_total=1)
    check("B4 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("B4 one fetched, the rest over the budget", len(ok) == 1 and len(urls) == 2
          and miss == [budget % mv for mv in three[1:]], (ok, miss))

    # B5: sum.golang.org in the public loop (v5.10.3).
    notdb = ("example.com/notdb", "v1.0.0")
    nodb = ("example.com/nodb", "v1.0.0")
    twice = ("example.com/twice", "v1.0.0")
    sumonly = ("example.com/sumonly", "v1.0.0")
    h_notdb = pub(*notdb, good(*notdb))
    serve(pfix, *nodb, good(*nodb))
    h_twice = pub(*twice, good(*twice))
    h_sumonly = pub(*sumonly, good(*sumonly))
    other = "h1:" + base64.b64encode(b"\2" * 32).decode()
    row = lambda mv, h: "%s %s %s\n" % (*mv, h)
    p, ok, miss, urls, deps = run_loop(
        tmp, "b5", modzip_src, funcs, loop,
        {"go.mod": gomod([notdb, nodb, twice, sumonly]), "sub/go.mod": gomod([twice])},
        {"go.sum": row(notdb, other) + row(nodb, zero) + row(twice, h_twice) + row(sumonly, h_sumonly),
         "sub/go.sum": row(twice, other)},
        gomod([sumonly]), fix, pubsum="go.mod %s %s\n" % sumonly)
    check("B5 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("B5 the agreeing go.sum and the changed go.sum line fetched",
          sorted(ok) == sorted(ok_line % (*mv, proxy(deps, *mv)) for mv in (twice, sumonly)), ok)
    check("B5 each refusal listed with its reason", sorted(miss) == sorted([
        nf % notdb + "the go.sum beside go.mod has an h1: hash that is not sum.golang.org's",
        nf % nodb + "sum.golang.org answered HTTP 404 (a private module is not on it)",
        nf % twice + "the go.sum beside sub/go.mod has an h1: hash that is not sum.golang.org's"]), miss)
    check("B5 a go.sum that is not sum.golang.org's: its zip never requested",
          not any("proxy.golang.org" in u and ("notdb" in u or "nodb" in u) for u in urls), urls)
    check("B5 the changed go.sum line's module comes after the bumps",
          [u for u in urls if "proxy.golang.org" in u][-1].endswith("/sumonly/@v/v1.0.0.zip"), urls)


STUB_E = r"""
set -eo pipefail
getpub() {
  local p=${1#https://}
  echo "$1" >> "$WORK/urls"
  if [ -f "$FIX/$p" ]; then cp "$FIX/$p" "$2"; echo 200; else echo 404; fi
}
: > "$WORK/deps.ok"
: > "$WORK/deps.missing"
: > "$WORK/urls"
prefix="github.com/owner/"
deadline=$(( $(date +%s) + DEADLINE_OFF ))
total=0
max_total=$MAX_TOTAL
"""

DRIVE_E = r"""
: > "$WORK/deps.want"
for f in $MODS; do requires "$SRC/$f" | sed "s|^|$f |" >> "$WORK/deps.want"; done
sort -u -o "$WORK/deps.want" "$WORK/deps.want"
"""


def extract_e():
    """The first-party loop, from its declare line to its done line."""
    lines = open(YML).read().split("\n")
    a = one(r"^\s*declare -A firsts=\(\)$", lines, "first-party loop start")
    b = one(r'^\s*done < "\$WORK/deps\.want"$', lines, "first-party loop end")
    if not a < b:
        fatal("the first-party loop markers are out of order")
    return textwrap.dedent("\n".join(lines[a:b + 1])) + "\n"


def part_e(tmp, modzip_src, funcs):
    loop = extract_e()
    fix = os.path.join(tmp, "fixe")
    pfix = os.path.join(fix, "proxy.golang.org")
    dest = lambda deps, m, v: os.path.join(deps, m.replace("/", "_") + "@" + v)

    def run(tag, gomods, gosums, deadline_off=240):
        root = os.path.join(tmp, tag)
        work, deps, src = (os.path.join(root, d) for d in ("work", "deps", "src"))
        for d in (work, deps, src):
            os.makedirs(d)
        open(os.path.join(work, "modzip.py"), "w").write(modzip_src)
        for f, text in gomods.items():
            os.makedirs(os.path.dirname(os.path.join(src, f)), exist_ok=True)
            open(os.path.join(src, f), "w").write(text)
        for f, text in gosums.items():
            open(os.path.join(src, f), "w").write(text)
        script = os.path.join(root, "harness.sh")
        open(script, "w").write(STUB_E + funcs + DRIVE_E + loop)
        env = dict(os.environ, WORK=work, DEPS=deps, SRC=src, FIX=fix, MODS=" ".join(sorted(gomods)),
                   DEADLINE_OFF=str(deadline_off), MAX_TOTAL=str(1 << 30))
        p = subprocess.run(["bash", script], env=env, capture_output=True, text=True, timeout=300)
        read = lambda n: open(os.path.join(work, n)).read().splitlines()
        return p, read("deps.ok"), read("deps.missing"), read("urls"), deps

    ok_line = "- %s@%s: %s (first-party, from the module proxy, go.sum and sum.golang.org h1: verified)"
    nf = "- %s@%s: not fetched, "

    # E1: agreeing hashes, fetched once, case-encoded.
    first = ("github.com/owner/first", "v1.0.0")
    upper = ("github.com/owner/Upper", "v0.0.0-20260101000000-abcdefabcdef")
    h_first = serve(pfix, *first, good(*first))
    h_upper = serve(pfix, *upper, good(*upper))
    sumdb(fix, *first, h_first)
    sumdb(fix, *upper, h_upper)
    sums = "%s %s %s\n%s %s %s\n" % (*first, h_first, *upper, h_upper)
    p, ok, miss, urls, deps = run("e1", {"go.mod": gomod([first, upper]), "sub/go.mod": gomod([first])},
                                  {"go.sum": sums, "sub/go.sum": sums})
    check("E1 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("E1 both fetched, once each", sorted(ok) == sorted(ok_line % (m, v, dest(deps, m, v)) for m, v in (first, upper)), ok)
    check("E1 nothing listed", miss == [], miss)
    check("E1 one lookup and one zip each, case-encoded, no forge URL", sorted(urls) == sorted([
        "https://sum.golang.org/lookup/github.com/owner/first@v1.0.0",
        "https://proxy.golang.org/github.com/owner/first/@v/v1.0.0.zip",
        "https://sum.golang.org/lookup/github.com/owner/!upper@" + upper[1],
        "https://proxy.golang.org/github.com/owner/!upper/@v/" + upper[1] + ".zip"]), urls)
    check("E1 each unpacked", all(os.path.isfile(os.path.join(dest(deps, m, v), "a.go")) for m, v in (first, upper)))

    # E2: one of each fallback.
    notdb = ("github.com/owner/notdb", "v1.0.0")
    moved = ("github.com/owner/moved", "v1.0.0")
    private = ("github.com/owner/private", "v1.0.0")
    noline = ("github.com/owner/noline", "v1.0.0")
    nosum = ("github.com/owner/nosum", "v1.0.0")
    gone = ("github.com/owner/gone", "v1.0.0")
    public = ("example.com/pub", "v1.0.0")
    h_notdb = serve(pfix, *notdb, good(*notdb))
    sumdb(fix, *notdb, h_notdb)
    h_moved = serve(pfix, *moved, good(*moved))
    sumdb(fix, *moved, h_moved)
    serve(pfix, *moved, good(*moved)[:1] + [(moved[0] + "@" + moved[1] + "/a.go", b"package moved\n")])
    open(lookup(fix, *noline), "w").write("4243\n\ngo.sum database tree\n")
    zero = "h1:" + base64.b64encode(b"\0" * 32).decode()
    sumdb(fix, *gone, zero)
    sums = "".join("%s %s %s\n" % (m, v, h) for (m, v), h in (
        (notdb, "h1:" + base64.b64encode(b"\2" * 32).decode()), (moved, h_moved), (private, zero),
        (noline, zero), (gone, zero), (public, zero)))
    reqs = [notdb, moved, private, noline, nosum, gone, public]
    p, ok, miss, urls, deps = run("e2", {"go.mod": gomod(reqs)}, {"go.sum": sums})
    check("E2 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("E2 nothing fetched", ok == [], ok)
    want = sorted([
        nf % notdb + "the go.sum beside go.mod has an h1: hash that is not sum.golang.org's",
        nf % moved + "its zip does not match the go.sum h1: hash",
        nf % private + "sum.golang.org answered HTTP 404 (a private module is not on it)",
        nf % noline + "sum.golang.org has no h1: line for it",
        nf % nosum + "no h1: hash for it in the go.sum beside go.mod",
        nf % gone + "the module proxy answered HTTP 404",
    ])
    check("E2 each fallback listed with its reason", sorted(miss) == want, miss)
    check("E2 a go.sum that is not sum.golang.org's: its zip never requested",
          not any("proxy.golang.org" in u and "notdb" in u for u in urls), urls)
    check("E2 the public require neither fetched nor listed", not any("example.com" in x for x in ok + miss + urls))
    check("E2 nothing left of a refused module", os.listdir(deps) == [], os.listdir(deps))

    # E3: the deadline has passed.
    p, ok, miss, urls, deps = run("e3", {"go.mod": gomod([first])}, {"go.sum": "%s %s %s\n" % (*first, h_first)},
                                  deadline_off=-1)
    check("E3 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("E3 past the deadline nothing fetched", ok == [] and urls == []
          and miss == ["- %s@%s: not fetched, the fetch budget (240 s, 1 GiB) ran out" % first], miss)

    # E4: two go.sum files, two hashes for one version (v5.10.3; #1580's
    # go-quicraft line is in go.sum and sdk/go/go.sum).
    p, ok, miss, urls, deps = run("e4", {"go.mod": gomod([first]), "sdk/go/go.mod": gomod([first])},
                                  {"go.sum": "%s %s %s\n" % (*first, h_first),
                                   "sdk/go/go.sum": "%s %s %s\n" % (*first, zero)})
    check("E4 the loop runs", p.returncode == 0, p.stderr[-400:])
    check("E4 the agreeing go.sum fetched", ok == [ok_line % (*first, dest(deps, *first))], ok)
    check("E4 the other go.sum checked, not skipped",
          miss == [nf % first + "the go.sum beside sdk/go/go.mod has an h1: hash that is not sum.golang.org's"], miss)


def part_d_sums(tmp, funcs):
    """D6 and D7: the changed go.sum lines (v5.10.3) on #1580's diff."""
    if not os.path.isfile(GTP_1580):
        fatal("no fixture at " + GTP_1580)
    jh = "github.com/jeremyhahn/"
    want = [
        "go.sum %sgo-luks2 v0.2.0-alpha h1:VDK7ACWhAnPISf/IybwBSJeCZXjke4sXOBJ3LFYA9Rk=" % jh,
        "go.sum %sgo-quicraft v0.13.1-alpha h1:h99iqMoI9h394nOjzYT4662OwMS45pp0h6XrxN4Bsbg=" % jh,
        "sdk/go/go.sum %sgo-quicraft v0.13.1-alpha h1:h99iqMoI9h394nOjzYT4662OwMS45pp0h6XrxN4Bsbg=" % jh,
    ]

    def parse(diff):
        p = subprocess.run(["bash", "-c", "set -euo pipefail\n" + funcs + 'changed_sum_lines "$1"', "-", diff],
                           capture_output=True, text=True)
        return p.returncode, p.stdout.splitlines(), p.stderr[-300:]

    rc, got, err = parse(GTP_1580)
    check("D6 changed_sum_lines runs on #1580's diff", rc == 0, err)
    check("D6 #1580: exactly the three replaced lines, with their new h1:", got == want, got)
    made = os.path.join(tmp, "made.diff")
    h = lambda b: "h1:" + base64.b64encode(bytes([b]) * 32).decode()
    open(made, "w").write(
        "diff --git a/go.sum b/go.sum\nindex 1..2 100644\n--- a/go.sum\n+++ b/go.sum\n@@ -1,4 +1,4 @@\n"
        "-example.com/a v1.0.0 %s\n+example.com/a v1.0.0 %s\n-example.com/a v1.0.0/go.mod %s\n"
        "+example.com/a v1.0.0/go.mod %s\n-example.com/moved v1.0.0 %s\n example.com/c v1.0.0 %s\n"
        "+example.com/moved v1.0.0 %s\n"
        "diff --git a/notes.txt b/notes.txt\nnew file mode 100644\n--- /dev/null\n+++ b/notes.txt\n@@ -0,0 +1 @@\n"
        "+example.com/b v1.0.0 %s\n"
        "diff --git a/old/go.sum b/old/go.sum\ndeleted file mode 100644\n--- a/old/go.sum\n+++ /dev/null\n"
        "@@ -1 +0,0 @@\n-example.com/d v1.0.0 %s\n"
        % (h(1), h(2), h(3), h(4), h(5), h(6), h(5), h(7), h(8)))
    rc, got, err = parse(made)
    check("D6 no /go.mod line, no moved line, no file that is not a go.sum",
          rc == 0 and got == ["go.sum example.com/a v1.0.0 " + h(2)], (got, err))

    lines = open(YML).read().split("\n")
    a = one(r"^\s*# THE CHANGED go\.sum LINES \(v5\.10\.3", lines, "the changed go.sum lines")
    b = one(r'^\s*rm -f "\$WORK/sums\.diff"$', lines, "the changed go.sum lines' end")
    if not a < b:
        fatal("the changed go.sum lines' markers are out of order")
    sel = textwrap.dedent("\n".join(lines[a:b + 1])) + "\n"
    extra = os.path.join(tmp, "extra.diff")
    open(extra, "w").write(open(GTP_1580).read() +
        "diff --git a/go.sum b/go.sum\n--- a/go.sum\n+++ b/go.sum\n@@ -900,1 +900,1 @@\n"
        "-example.com/pub v1.0.0 %s\n+example.com/pub v1.0.0 %s\n"
        "diff --git a/testdata/go.sum b/testdata/go.sum\n--- a/testdata/go.sum\n+++ b/testdata/go.sum\n"
        "@@ -1,1 +1,1 @@\n-%sgo-x v1.0.0 %s\n+%sgo-x v1.0.0 %s\n" % (h(1), h(2), jh, h(3), jh, h(4)))
    for tag, diff in (("1580", GTP_1580), ("extra", extra), ("none", "")):
        work = os.path.join(tmp, "d7-" + tag)
        os.makedirs(work)
        open(os.path.join(work, "deps.want"), "w").write("go.mod %sgo-auth v1.0.0\n" % jh)
        open(os.path.join(work, "deps.missing"), "w").write("")
        script = ("set -euo pipefail\n" + funcs +
                  'pr_diff() { [ -n "$DIFF" ] && cp "$DIFF" "$1"; }\n'
                  'prefix="github.com/jeremyhahn/"\nmods=(go.mod sdk/go/go.mod)\n' + sel)
        p = subprocess.run(["bash", "-c", script], env=dict(os.environ, WORK=work, DIFF=diff),
                           capture_output=True, text=True)
        read = lambda n: open(os.path.join(work, n)).read().splitlines() if os.path.exists(os.path.join(work, n)) else None
        check("D7 the selection runs (%s)" % tag, p.returncode == 0, p.stderr[-300:])
        first = ["go.mod %sgo-auth v1.0.0" % jh]
        if tag == "none":
            check("D7 no PR diff: one line, nothing selected", read("deps.want") == first and read("deps.pubsum") == []
                  and read("deps.missing") == ["- the change's go.sum lines: not read, the forge gave no PR diff"],
                  (read("deps.want"), read("deps.missing")))
            continue
        three = ["go.mod %sgo-luks2 v0.2.0-alpha" % jh, "go.mod %sgo-quicraft v0.13.1-alpha" % jh,
                 "sdk/go/go.mod %sgo-quicraft v0.13.1-alpha" % jh]
        check("D7 #1580's three lines join deps.want, one per go.mod (%s)" % tag,
              read("deps.want") == first + three and read("deps.missing") == [], (read("deps.want"), read("deps.missing")))
        check("D7 public lines to deps.pubsum, a go.sum beside no head go.mod ignored (%s)" % tag,
              read("deps.pubsum") == (["go.mod example.com/pub v1.0.0"] if tag == "extra" else []), read("deps.pubsum"))
        check("D7 the diff file removed (%s)" % tag, not os.path.exists(os.path.join(work, "sums.diff")))


def part_f():
    """F: the fetch step names no forge archive (v5.10.3)."""
    lines = open(YML).read().split("\n")
    a = one(r"^\s*- name: Fetch the first-party modules the change requires$", lines, "the fetch step")
    b = one(r"^\s*- name: Review the head with codex as uid 1000$", lines, "the step after it")
    code = [l for l in lines[a:b] if l.strip() and not l.strip().startswith("#")]
    bad = [l.strip() for l in code if re.search(r"tarball|zipball|codeload|/archive/", l, re.I)]
    check("F1 no code line of the fetch step names a forge archive", bad == [], bad)
    pubs = re.findall(r'getpub "(https://[^/"]+)/', "\n".join(code))
    check("F2 every getpub URL is proxy.golang.org or sum.golang.org",
          len(pubs) == 3 and set(pubs) <= {"https://proxy.golang.org", "https://sum.golang.org"}, pubs)
    gets = re.findall(r'\bget "([^"]+)"', "\n".join(code))
    check("F3 get() reads only the base go.mod files",
          gets and all(g.startswith(("$REPO_API/contents/", "$REPO_API/raw/")) for g in gets), gets)


def main():
    py, funcs, loop = extract()
    if not os.path.isfile(REAL_ZIP):
        fatal("no fixture at " + REAL_ZIP)
    with tempfile.TemporaryDirectory(prefix="modzip-test-") as tmp:
        modzip = os.path.join(tmp, "modzip.py")
        open(modzip, "w").write(py)
        part_a(tmp, modzip)
        part_b(tmp, py, funcs, loop)
        part_c(tmp)
        part_d(tmp)
        part_d_sums(tmp, funcs)
        part_e(tmp, py, funcs)
        part_f()
    print("%d passed, %d failed" % (passed, failed))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
