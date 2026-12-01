#!/usr/bin/env python3
"""code-review-v5109-tests.py -- the regression tests for code-review.yml
v5.10.9 (Tenant Agent m2355 (1), ruling 418; Codex's three P1s on v5.10.8).

The code under test is read out of the workflow file, not copied. Each marker
must be found exactly once, or the test stops with FATAL (exit 9) and
measures nothing. Nothing reaches the network.

  A. THE TWIN ORDER (go-luks2 #436). The guard's jq predicate, run under jq
     as the guard runs it, decides whether another run comes first:
     1. the Codex case: a LOWER-id twin whose codex job started LATER does
        not come first, and the higher-id twin that started first does, so
        exactly one of the two reviews;
     2. the same start second: the lower run id comes first;
     3. a queued or completed codex job, or another job of the run (the
        opencode review), never comes first;
     4. a start the API does not give (null) comes first: wait, never
        review twice;
     5. for every pair of in-progress twins, exactly one comes first.
  B. THE BASE COMMIT (xkey-android #119): pr_diff compares $BASE_SHA, the
     event's base commit, with $EVENT_SHA; codex's merge base is taken from
     $BASE_SHA, never origin/<base>; the deps step reads the base go.mod at
     $BASE_SHA; and BASE_SHA is the event's base.sha.
  C. THE OWNER-RESUME LABEL (go-qrdb #1436): the guard never takes a fresh
     label off; the posting step takes it off only after the verdict is
     filed. (v5.10.10, ruling 422: the guard takes off a LEFTOVER label, one
     not added after the latest verdict, in its reconcile branch only;
     code-review-v51010-tests.py tests that branch.)

Run: python3 -I software/templates/github-actions/testdata/code-review-v5109-tests.py
"""
import itertools
import pathlib
import re
import shutil
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = HERE.parent / "code-review.yml"
JOB = "Codex review"  # v5.11.0: the review job; `Code Review (codex)` is the gate


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(9)


def once(pattern, text, what):
    found = re.findall(pattern, text, re.S)
    if len(found) != 1:
        fatal(f"{what}: found {len(found)} times in {WORKFLOW.name}, want 1")
    return found[0]


def step(src, name):
    """The text of the step named `name`, up to the next step."""
    return once(r"\n      - name: " + re.escape(name) + r"\n(.*?)(?=\n      - (?:name|uses): )",
                src, f"the step '{name}'")


def main():
    if shutil.which("jq") is None:
        fatal("jq is not on PATH")
    src = WORKFLOW.read_text()
    program = once(
        r'jq -e --arg t "\$my_start" --argjson id "\$id" --argjson me "\$GITHUB_RUN_ID" \'\n'
        r"(.*?)'\s*>/dev/null",
        src, "the twin-order jq predicate")

    def first(other_id, other_jobs, me_id, my_start):
        """True when run other_id comes before this run (the guard's busy=1)."""
        body = '{"jobs": [' + ",".join(other_jobs) + "]}"
        out = subprocess.run(
            ["jq", "-e", "--arg", "t", my_start, "--argjson", "id", str(other_id),
             "--argjson", "me", str(me_id), program],
            input=body, capture_output=True, text=True, check=False)
        if out.returncode not in (0, 1):
            fatal(f"jq exit {out.returncode}: {out.stderr.strip()}")
        return out.returncode == 0

    def job(start, status="in_progress", name=JOB):
        s = "null" if start is None else f'"{start}"'
        return f'{{"name": "{name}", "status": "{status}", "started_at": {s}}}'

    fails = 0
    total = 0

    def check(name, got, want):
        nonlocal fails, total
        total += 1
        if got == want:
            print(f"ok   {name}")
        else:
            fails += 1
            print(f"FAIL {name}: got {got!r}, want {want!r}")

    t0, t1 = "2026-11-10T00:10:00Z", "2026-11-10T00:10:07Z"

    # A1: run 100 (lower id) started at t1, run 200 at t0.
    check("A1 lower id, later start, does not come first (seen by 200)",
          first(100, [job(t1)], 200, t0), False)
    check("A1 higher id, earlier start, comes first (seen by 100)",
          first(200, [job(t0)], 100, t1), True)
    # A2: the same second.
    check("A2 same start: lower id comes first (seen by 200)", first(100, [job(t0)], 200, t0), True)
    check("A2 same start: higher id does not (seen by 100)", first(200, [job(t0)], 100, t0), False)
    # A3: not an in-progress codex job.
    check("A3 queued codex job never first", first(100, [job(None, "queued")], 200, t1), False)
    check("A3 completed codex job never first", first(100, [job(t0, "completed")], 200, t1), False)
    check("A3 opencode job never first",
          first(100, [job("2026-11-10T00:00:00Z", name="Code Review (opencode)")], 200, t1), False)
    # A4: in progress with no start given.
    check("A4 null start comes first", first(300, [job(None)], 200, t0), True)
    # A5: exactly one of each in-progress pair comes first.
    runs = [(101, t0), (102, t0), (99, t1), (300, "2026-11-10T00:09:59Z")]
    for (a, ta), (b, tb) in itertools.combinations(runs, 2):
        a_first = first(a, [job(ta)], b, tb)
        b_first = first(b, [job(tb)], a, ta)
        check(f"A5 exactly one of runs {a} and {b} comes first", a_first != b_first, True)

    # B: the base commit.
    check("B BASE_SHA is the event's base.sha",
          bool(re.search(r"\n  BASE_SHA: \$\{\{ github\.event\.pull_request\.base\.sha \}\}\n", src)), True)
    pr_diff = once(r"\n          pr_diff\(\) \{\n(.*?)\n          \}\n", src, "pr_diff")
    check("B pr_diff compares $BASE_SHA...$EVENT_SHA",
          "url=$REPO_API/compare/$BASE_SHA...$EVENT_SHA" in pr_diff, True)
    check("B pr_diff never compares the base branch", "$BASE_REF" in pr_diff, False)
    review = step(src, "Review the head with codex as uid 1000")
    check("B codex's merge base is from $BASE_SHA",
          'base=$(as_codex git merge-base "$BASE_SHA" HEAD)' in review, True)
    check("B codex's merge base is never origin/<base>", "refs/remotes/origin/" in review, False)
    deps = step(src, "Fetch the first-party modules the change requires")
    check("B the deps step reads the base go.mod at $BASE_SHA", "ref_q=$BASE_SHA" in deps, True)

    # C: the owner-resume label.
    guard = step(src, "Check the container, the request, the head and any standing verdict")
    # v5.10.10: the one relabel of owner-resume in the guard is the leftover
    # arm of the reconcile case; the fresh arm never takes it off.
    fresh_arm = once(r"\n\s*true\)\n(.*?)\n\s*;;", guard, "the reconcile case's fresh arm")
    leftover_arm = once(r"\n\s*false\)\n(.*?)\n\s*;;", guard, "the reconcile case's leftover arm")
    check("C the guard never takes a fresh owner-resume off",
          "relabel" not in fresh_arm
          and re.findall(r'relabel "[^"]*" owner-resume', guard) == ['relabel "" owner-resume']
          and 'relabel "" owner-resume' in leftover_arm, True)
    check("C the guard hands the resume to the posting step",
          'echo "owner_resume=label" >> "$GITHUB_OUTPUT"' in guard, True)
    post = step(src, "Post the verdict")
    filed = post.find('echo "Posted $event on $EVENT_SHA as $REVIEWER."')
    drop = post.find('relabel "" owner-resume')
    check("C the posting step takes owner-resume off", drop >= 0, True)
    check("C ... only after the verdict is filed", 0 <= filed < drop, True)
    check("C ... only when the guard resumed on the label",
          "OWNER_RESUME: ${{ steps.guard.outputs.owner_resume }}" in post
          and 'if [ "$OWNER_RESUME" = label ]; then\n            relabel "" owner-resume' in post, True)

    print(f"{total - fails} of {total} passed")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
