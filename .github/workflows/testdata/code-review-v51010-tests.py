"""code-review-v51010-tests.py -- the regression tests for code-review.yml
v5.10.10 (Tenant Agent m2369, ruling 422; Codex's two P1s on v5.10.9).

The code under test is read out of the workflow file, not copied. Each marker
must be found exactly once, or the test stops with FATAL (exit 9) and
measures nothing. Nothing reaches the network.

  A. TWINS ARE RUNS OF THE SAME PULL REQUEST (go-luks2 #436). The workflow
     has a top-level run-name with the PR number, its base ref and its head
     sha; the guard reads its own run's display_title once; and the guard's
     twin filter, run under jq as the guard runs it, keeps a run of the same
     PR and drops this run and a run of another PR on the same sha into
     another base. A body without a list of runs is unreadable.
  B. A LEFTOVER OWNER-RESUME IS NOT EVIDENCE (go-qrdb #1436). The guard's
     freshness program, on GitHub and Gitea timeline fixtures: an addition
     after the latest verdict is fresh; one before it, or in the same
     second, is a leftover; an addition whose id a marker records as
     resume= is a leftover; no datable addition is not evidence; a Gitea
     entry with body "" is a removal, not an addition.
  C. THE RESUME IS RECORDED AND RECONCILED. The posting step's marker carries
     resume=<id> when the guard resumed on the label, and the guard's hist
     parser reads it back (and the next freshness check finds it consumed);
     the guard's reconcile block, run under bash, takes a leftover label off
     and keeps a fresh one; the posting step still takes the label off only
     after the verdict is filed.

Run: python3 -I software/templates/github-actions/testdata/code-review-v51010-tests.py
"""
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = HERE.parent / "code-review.yml"
REVIEWER = "agent-codex"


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


def jq(args, data):
    out = subprocess.run(["jq"] + args, input=data, capture_output=True, text=True, check=False)
    return out.returncode, out.stdout, out.stderr


def jq_ok(args, data, what):
    rc, out, err = jq(args, data)
    if rc != 0:
        fatal(f"{what}: jq exit {rc}: {err.strip()}")
    return out


def main():
    if shutil.which("jq") is None:
        fatal("jq is not on PATH")
    if shutil.which("bash") is None:
        fatal("bash is not on PATH")
    src = WORKFLOW.read_text()
    guard = step(src, "Check the container, the request, the head and any standing verdict")
    post = step(src, "Post the verdict")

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

    # ---- A: the twin filter -------------------------------------------------
    run_name = once(r"\nrun-name: \"([^\n]*)\"\n", src, "the top-level run-name")
    check("A the run-name names the PR number",
          "${{ github.event.pull_request.number }}" in run_name, True)
    check("A the run-name names the base ref",
          "${{ github.event.pull_request.base.ref }}" in run_name, True)
    check("A the run-name names the head sha",
          "${{ github.event.pull_request.head.sha }}" in run_name, True)
    check("A the run-name is top level (before jobs:)",
          src.find("\nrun-name: ") < src.find("\njobs:"), True)
    once(r'(me_run=\$\(gha "/actions/runs/\$GITHUB_RUN_ID"\))', guard, "the guard's read of its own run")
    my_title_read = once(r"(my_title=\$\(jq -r '[^']*' <<<\"\$me_run\"\))", guard,
                         "the guard's read of its run-name")
    check("A the guard's run-name is its run's display_title", ".display_title" in my_title_read, True)
    check("A an empty run-name stops the guard",
          '[ -n "$my_title" ] || die' in guard, True)
    # The guard's expected title is the run-name with the env names the job gives.
    expect = once(r'\[ "\$my_title" = "([^"]*)" \] \|\|', guard, "the guard's run-name check")
    as_env = (run_name.replace("${{ github.event.pull_request.number }}", "$PR_NUM")
              .replace("${{ github.event.pull_request.base.ref }}", "$BASE_REF")
              .replace("${{ github.event.pull_request.head.sha }}", "$EVENT_SHA"))
    check("A the guard checks its run-name against the workflow's run-name", expect, as_env)
    twins_prog = once(
        r'twins=\$\(jq -r --argjson me "\$GITHUB_RUN_ID" --arg mine "\$my_title" \'\n(.*?)\' <<<"\$runs"\)',
        guard, "the twin filter")
    check("A the twin filter does not read pull_requests", "pull_requests" in twins_prog, False)

    sha = "a" * 40
    mine = f"Code Review: PR #12 into main at {sha}"
    runs = {"workflow_runs": [
        {"id": 500, "display_title": mine},
        {"id": 501, "display_title": mine},
        {"id": 502, "display_title": f"Code Review: PR #13 into release at {sha}"},
        {"id": 503, "display_title": f"Code Review: PR #12 into main at {'b' * 40}"},
        {"id": 504, "display_title": f"Code Review: PR #120 into main at {sha}"},
    ]}
    out = jq_ok(["-r", "--argjson", "me", "500", "--arg", "mine", mine, twins_prog],
                json.dumps(runs), "the twin filter")
    check("A only the same-PR twin is a twin (not self, not another PR on the same sha)",
          out.split(), ["501"])
    out = jq_ok(["-r", "--argjson", "me", "500", "--arg", "mine", mine, twins_prog],
                json.dumps({"workflow_runs": [{"id": 500, "display_title": mine}]}), "the twin filter")
    check("A alone: no twins", out.split(), [])
    rc, _, _ = jq(["-r", "--argjson", "me", "500", "--arg", "mine", mine, twins_prog],
                  json.dumps({"message": "Not Found"}))
    check("A a body with no workflow_runs is unreadable (jq fails)", rc != 0, True)

    # ---- B: owner-resume freshness ------------------------------------------
    hist_prog = once(r'hist=\$\(jq -c --arg u "\$REVIEWER" \'\n(.*?)\' <<<"\$all"\)', guard,
                     "the hist parser")
    vhist_prog = once(r"jq -c '(\[ \.\[\] \| \{at, round, resume\} \])' <<<\"\$hist\" > \"\$WORK/resume-hist\.json\"",
                      guard, "the resume-hist projection")
    ores_prog = once(
        r'ores=\$\(jq -c --arg f "\$FORGE" --slurpfile h "\$WORK/resume-hist\.json" \'\n(.*?)\' <<<"\$timeline"\)',
        guard, "the owner-resume freshness program")

    tmp = tempfile.TemporaryDirectory()
    work = pathlib.Path(tmp.name)

    def review(rid, at, round_=1, resume=None, state="REQUEST_CHANGES"):
        extra = f" resume={resume}" if resume is not None else ""
        body = f"<!-- codex-review:verdict head={sha} round={round_}{extra} -->\n## Codex review"
        return {"id": rid, "user": {"login": REVIEWER}, "state": state, "body": body,
                "commit_id": sha, "submitted_at": at}

    def hist_of(reviews):
        return jq_ok(["-c", "--arg", "u", REVIEWER, hist_prog], json.dumps(reviews), "the hist parser")

    def freshness(forge, reviews, timeline):
        vh = jq_ok(["-c", vhist_prog], hist_of(reviews), "the resume-hist projection")
        (work / "resume-hist.json").write_text(vh)
        out = jq_ok(["-c", "--arg", "f", forge, "--slurpfile", "h", str(work / "resume-hist.json"),
                     ores_prog], json.dumps(timeline), "the freshness program")
        return json.loads(out)

    def gh_add(tid, at, name="owner-resume", event="labeled"):
        return {"id": tid, "event": event, "label": {"name": name}, "created_at": at}

    def gt_add(tid, at, body="1", name="owner-resume"):
        return {"id": tid, "type": "label", "body": body, "label": {"name": name}, "created_at": at}

    v = [review(7, "2026-11-09T10:00:00Z", 4), review(9, "2026-11-09T10:09:00Z", 5)]

    def fresh(r):
        return (r.get("fresh"), r.get("id"), r.get("why"))

    check("B GitHub: an addition after the latest verdict is fresh",
          fresh(freshness("github", v, [gh_add(61, "2026-11-09T11:00:00Z")])), (True, 61, None))
    check("B GitHub: an addition before the latest verdict is a leftover",
          fresh(freshness("github", v, [gh_add(61, "2026-11-09T10:05:00Z")])), (False, 61, "stale"))
    check("B GitHub: an addition in the latest verdict's second is a leftover",
          fresh(freshness("github", v, [gh_add(61, "2026-11-09T10:09:00Z")])), (False, 61, "stale"))
    check("B GitHub: the LATEST addition decides (old one, then a new one)",
          fresh(freshness("github", v, [gh_add(70, "2026-11-09T11:00:00Z"),
                                        gh_add(60, "2026-11-09T09:00:00Z")])), (True, 70, None))
    check("B GitHub: the latest addition decides (new one, then the old one again)",
          fresh(freshness("github", v, [gh_add(60, "2026-11-09T11:00:00Z"),
                                        gh_add(70, "2026-11-09T09:59:00Z")])), (True, 60, None))
    check("B GitHub: an unlabeled event is not an addition",
          fresh(freshness("github", v, [gh_add(61, "2026-11-09T09:00:00Z"),
                                        gh_add(62, "2026-11-09T11:00:00Z", event="unlabeled")])),
          (False, 61, "stale"))
    check("B GitHub: another label is not an owner-resume addition",
          fresh(freshness("github", v, [gh_add(62, "2026-11-09T11:00:00Z", name="needs-owner")])),
          (False, None, "undated"))
    consumed = v + [review(11, "2026-11-09T10:20:00Z", 1, resume=80)]
    check("B an addition whose id a marker records as resume= is a leftover",
          fresh(freshness("github", consumed, [gh_add(80, "2026-11-09T10:30:00Z")])),
          (False, 80, "consumed"))
    check("B ... and the leftover names the round that consumed it",
          freshness("github", consumed, [gh_add(80, "2026-11-09T10:30:00Z")]).get("round"), 1)
    check("B no verdict yet: any datable addition is fresh",
          fresh(freshness("github", [], [gh_add(61, "2026-11-09T08:00:00Z")])), (True, 61, None))
    check("B no addition in the timeline is not evidence",
          fresh(freshness("github", v, [])), (False, None, "undated"))
    check("B an addition with no time is not evidence",
          fresh(freshness("github", v, [gh_add(61, None)])), (False, None, "undated"))
    check("B an addition with an unreadable time is not evidence",
          fresh(freshness("github", v, [gh_add(61, "yesterday")])), (False, None, "undated"))
    check("B one undatable addition beside a fresh one is not evidence",
          fresh(freshness("github", v, [gh_add(61, "2026-11-09T11:00:00Z"), gh_add(62, "")])),
          (False, None, "undated"))
    undated_verdict = [review(9, "", 5)]
    check("B a latest verdict with no time makes any addition a leftover",
          fresh(freshness("github", undated_verdict, [gh_add(61, "2026-11-09T11:00:00Z")])),
          (False, 61, "stale"))
    check("B Gitea: an addition (body 1) after the latest verdict, in an offset, is fresh",
          fresh(freshness("gitea", v, [gt_add(61, "2026-11-09T06:00:00-05:00")])), (True, 61, None))
    check("B Gitea: an addition before the latest verdict, in an offset, is a leftover",
          fresh(freshness("gitea", v, [gt_add(61, "2026-11-09T05:05:00-05:00")])), (False, 61, "stale"))
    check("B Gitea: fractional seconds and +HH:MM read",
          fresh(freshness("gitea", v, [gt_add(61, "2026-11-09T12:00:00.123+01:00")])), (True, 61, None))
    check("B Gitea: a removal (body \"\") is not an addition",
          fresh(freshness("gitea", v, [gt_add(61, "2026-11-09T10:01:00Z"),
                                       gt_add(62, "2026-11-09T11:00:00Z", body="")])),
          (False, 61, "stale"))
    check("B Gitea: only a removal is not evidence",
          fresh(freshness("gitea", v, [gt_add(62, "2026-11-09T11:00:00Z", body="")])),
          (False, None, "undated"))
    check("B Gitea: a GitHub-shaped labeled event is not a Gitea addition",
          fresh(freshness("gitea", v, [gh_add(61, "2026-11-09T11:00:00Z")])), (False, None, "undated"))
    check("B GitHub: a Gitea-shaped label entry is not a GitHub addition",
          fresh(freshness("github", v, [gt_add(61, "2026-11-09T11:00:00Z")])), (False, None, "undated"))

    # ---- C: the marker, the hist parser and the reconcile block -------------
    body_prog = once(
        r'jq -r --arg e "\$event" --arg s "\$EVENT_SHA" --arg m "\$MODEL" --arg f "\$EFFORT" --arg u "\$RUN_URL" \\\n'
        r'\s*--arg p "\$PATCH_ID" --arg x "\$HUNK_CTX" --arg r "\$ROUND"(?: --arg t "\$stop")? --arg o "\$resume"(?: --arg n "\$unread")? \'\n'
        r"(.*?)' \\\n\s*\"\$WORK/findings\.json\" > \"\$WORK/body\.md\"",
        post, "the posting step's body program")
    findings = json.dumps({"summary": "ok", "findings": []})

    def body(resume):
        return jq_ok(["-r", "--arg", "e", "REQUEST_CHANGES", "--arg", "s", sha, "--arg", "m", "m",
                      "--arg", "f", "high", "--arg", "u", "https://example.invalid/run",
                      "--arg", "p", "", "--arg", "x", "", "--arg", "r", "1", "--arg", "t", "",
                      "--arg", "o", resume, "--arg", "n", "", body_prog], findings, "the body program")

    b = body("4242")
    check("C the marker carries resume= when the round started on the label",
          f"<!-- codex-review:verdict head={sha} round=1 resume=4242 -->" in b, True)
    b0 = body("")
    check("C the marker has no resume= otherwise",
          f"<!-- codex-review:verdict head={sha} round=1 -->" in b0, True)
    posted = {"id": 20, "user": {"login": REVIEWER}, "state": "REQUEST_CHANGES", "body": b,
              "commit_id": sha, "submitted_at": "2026-11-09T12:00:00Z"}
    h = json.loads(hist_of([posted]))
    check("C the hist parser reads resume= back", (h[0].get("resume"), h[0].get("round")), ("4242", 1))
    h0 = json.loads(hist_of([dict(posted, body=b0)]))
    check("C the hist parser reads no resume= as \"\"", h0[0].get("resume"), "")
    check("C a resume= the post recorded is consumed on the next run, label still on",
          fresh(freshness("github", v + [dict(posted, id=30)], [gh_add(4242, "2026-11-09T11:00:00Z")])),
          (False, 4242, "consumed"))
    check("C the posting step reads the guard's owner_resume_id",
          "OWNER_RESUME_ID: ${{ steps.guard.outputs.owner_resume_id }}" in post, True)
    check("C the posting step's resume is OWNER_RESUME_ID only when it resumed on the label",
          'if [ "$OWNER_RESUME" = label ]; then\n' in post and "resume=$OWNER_RESUME_ID" in post, True)
    check("C the guard hands the fresh addition's id to the posting step",
          'echo "owner_resume_id=$resume_id" >> "$GITHUB_OUTPUT"' in guard, True)

    # The reconcile block, run under bash with the forge stubbed.
    block = once(r'\n(          resume_id=""\n.*?\n          fi\n)          # v5\.10\.7: THE OWNER RESUMES\.',
                 guard, "the owner-resume reconcile block")
    check("C the reconcile block is outside the round-limit branch (every run)",
          guard.find(block) < guard.find('if [ "$done_rounds" -ge "$limit" ] && [ "$latest" != APPROVED ]; then'), True)
    check("C the guard takes owner-resume off in one place only",
          len(re.findall(r'relabel "[^"]*" owner-resume', guard)), 1)
    case = once(r"(case \"\$\(jq -r '\.fresh' <<<\"\$ores\"\)\" in\n.*?\n\s*esac)", block, "the reconcile case")
    fresh_arm = once(r"\n\s*true\)\n(.*?)\n\s*;;", case, "the fresh arm")
    stale_arm = once(r"\n\s*false\)\n(.*?)\n\s*;;", case, "the leftover arm")
    check("C a fresh label is never taken off by the guard", "relabel" in fresh_arm, False)
    check("C a leftover is taken off by the guard", 'relabel "" owner-resume' in stale_arm, True)

    harness = r'''set -euo pipefail
die() { echo "DIE: $*"; exit 7; }
api_all() { [ "$1" = "/issues/$PR_NUM/timeline?" ] || die "unexpected api_all $1"; : > "$WORK/timeline.read"; cat "$WORK/timeline.json"; }
relabel() { echo "RELABEL add=[$1] drop=[$2]"; }
WORK=$1; FORGE=$2; PR_NUM=12
labels=$(cat "$WORK/labels.json")
hist=$(cat "$WORK/hist.json")
''' + block + r'''
[ ! -e "$WORK/timeline.read" ] || echo "TIMELINE-READ"
echo "RESUME_ID=[$resume_id]"
echo "LABELS=$labels"
'''

    def reconcile(forge, labels, reviews, timeline):
        (work / "labels.json").write_text(json.dumps(labels))
        (work / "hist.json").write_text(hist_of(reviews))
        (work / "timeline.json").write_text(json.dumps(timeline))
        (work / "timeline.read").unlink(missing_ok=True)
        out = subprocess.run(["bash", "-c", harness, "reconcile", str(work), forge],
                             capture_output=True, text=True, check=False)
        return out.returncode, out.stdout

    rc, out = reconcile("github", ["code-review", "owner-resume"], v, [gh_add(61, "2026-11-09T10:05:00Z")])
    check("C reconcile: a leftover runs clean", rc, 0)
    check("C reconcile: a leftover is taken off", "RELABEL add=[] drop=[owner-resume]" in out, True)
    check("C reconcile: ... the run counts it absent",
          'LABELS=["code-review"]' in out and "RESUME_ID=[]" in out, True)
    check("C reconcile: ... and says so in one line",
          len(re.findall(r"^Took a leftover owner-resume off PR 12 \(added before the latest verdict", out, re.M)), 1)
    rc, out = reconcile("gitea", ["owner-resume"], v, [gt_add(61, "2026-11-09T06:00:00-05:00")])
    check("C reconcile: a fresh label stays on and gives its id",
          (rc, "RELABEL" in out, "RESUME_ID=[61]" in out, 'LABELS=["owner-resume"]' in out),
          (0, False, True, True))
    rc, out = reconcile("github", ["owner-resume"], consumed, [gh_add(80, "2026-11-09T10:30:00Z")])
    check("C reconcile: a consumed addition is taken off, naming its round",
          (rc, "RELABEL add=[] drop=[owner-resume]" in out, "consumed by the verdict of round 1" in out),
          (0, True, True))
    rc, out = reconcile("github", ["owner-resume"], v, [])
    check("C reconcile: an undatable label is taken off",
          (rc, "RELABEL add=[] drop=[owner-resume]" in out), (0, True))
    rc, out = reconcile("github", ["code-review"], v, [gh_add(61, "2026-11-09T11:00:00Z")])
    check("C reconcile: no label, no timeline read, nothing taken off",
          (rc, "TIMELINE-READ" in out, "RELABEL" in out, "RESUME_ID=[]" in out), (0, False, False, True))

    filed = post.find('echo "Posted $event on $EVENT_SHA as $REVIEWER."')
    drop = post.find('relabel "" owner-resume')
    check("C the posting step still takes owner-resume off only after the verdict is filed",
          0 <= filed < drop, True)

    tmp.cleanup()
    print(f"{total - fails} of {total} passed")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
