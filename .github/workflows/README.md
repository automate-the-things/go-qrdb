# go-qrdb workflows

These workflows are copies of the handbook templates in software/templates/github-actions. The code-review.yml section below is the template README's code-review.yml changelog, copied as it is: the code-review harnesses in testdata/ read it from this file.

## console-pin.yml

This workflow is go-qrdb's own, not a copy. It takes the version of a qrdb-console release and opens, or updates, the one pull request that pins it in `scripts/console-pins.sh`. Start it on `main` with `gh workflow run console-pin.yml --ref main -f version=1.2.3`. It has no schedule and uses the run's own token. docs/release/engineering.md, "Console pin workflow", has the details.

## code-review.yml changelog

The code-review.yml header's older changelog entries, v1 to v5.12.18, moved here in v5.16.1 to keep the workflow under GitHub's size limit. v5.17.0 moved v5.14.0, v5.12.17 and v5.12.16 here too, and v5.19.0 moved v5.14.1 to v5.14.7 (their suites read this section as well). The entries any suite reads only in the header (v5.12.6, v5.12.7, v5.12.9 to v5.12.12, v5.12.18, v5.13.0, v5.14.8 and later) stay there. The text is as it was, newest first.

```text
# v5.14.7 (owner-approved, ruling 443): A CONFIG-ONLY CHANGE NEEDS NO
# CODEX ROUND, AND REMOVING `needs-owner` RESTARTS THE REVIEW.
# (1) THE CONFIG-ONLY CLASS. A pull request is config-only when, read
# from the live API with the job token: the forge is GitHub; its head is
# in this repository; every changed path, old and new, matches
# CONFIG_ONLY_PATHS and none matches CONFIG_ONLY_EXCLUDE (letter case
# ignored) unless it is a CONFIG_ONLY_KEEP workflow; every other changed
# workflow file is modified, not added, removed or renamed, and no added
# or removed line of its patch (comment lines aside; an edited line is
# both) matches CONFIG_ONLY_DENY (the InfoSec guard's Y-5 and Y-6: a
# trigger or an `on:` filter key, a schedule, pull_request_target,
# workflow_run, workflow_call, issue_comment, repository_dispatch, a YAML
# anchor or alias, secrets, permissions, a write scope, id-token,
# environment:), nor is a scalar list item under a block key that matches
# it or under no key line in its hunk; a workflow file without a patch is
# not config-only; it carries
# CONFIG_LABEL (`ci`); and the latest `labeled` event in its timeline that
# added that label was made by a CONFIG_APPROVERS login. Then the code step
# outputs config=true and the guard does not run, so no Codex review
# starts (the codex job still runs its API-only gate steps). Both gates
# and the merge queue job pass such a PR (config_only, verbatim in the
# three) only when, on the live head: an allow-listed approver who is not
# the PR's author has an APPROVED review whose commit is the head, no
# allow-listed approver's and no $REVIEWER's latest decisive review of the
# head requests changes, and `needs-owner` is absent (the gate's holds).
# The gate passes saying "config-only change, approved by <login>". To
# pass one: read the diff, approve the head, then add `ci` (or take it
# off and add it again), which starts a run whose gate reads the approval;
# re-running the failed `Code Review (codex)` job also reads it. Anything
# unread, a fork head, an excluded path or a missing condition is the
# normal Codex path. What it protects: who can opt a PR in and approve it,
# and the excluded paths. What it does not: anything the approver does
# not read in the diff; a script or test under an included path runs in
# CI like any other code. CUSTOMIZE: CONFIG_ONLY_PATHS (add the
# repository's workflow testdata directory and its workflow pin tests by
# path), CONFIG_ONLY_EXCLUDE, CONFIG_ONLY_KEEP, CONFIG_APPROVERS.
# (3) NO-CODE NEVER COVERS A WORKFLOW OR RELEASE FILE. A path matching
# REVIEWED_PATHS (any workflow file, composite actions, workflow scripts,
# the signer registry, CODEOWNERS, release configuration) or
# CONFIG_ONLY_EXCLUDE, letter case ignored, makes the change code in the
# code step and both gates, though NON_CODE_PATHS covers it: a trusted
# author's PR of such files is no longer approved without a review. It
# needs a Codex approval on a row PR or the config-only approval (1). A
# change InfoSec's guard clears (skip=true) still starts no Codex round;
# it passes on the config-only approval.
# (2) `needs-owner` REMOVED RESTARTS THE REVIEW. pull_request_target
# takes `unlabeled`; only the removal of `needs-owner` starts a review
# round (any other removal keeps `Code Review (codex)` as a gate, PR
# #2518, v5.15.2), and it takes the path of a fresh request on the
# live head: the guard reviews it when code-review and task:ready are on,
# or reuses a standing approval of the head (skip=reviewed), and the gate
# reads the verdict. Any other removal starts no review round (v5.14.7
# started no job; v5.15.2 runs the required gate, header above); its run,
# like a `labeled` run, is alone in its run-id group. Tests:
# testdata/code-review-v5147-tests.py.
#
# v5.14.6 (2026-12-02, owner order and decisions of 12-02): GPT-6.2 AND
# THE REVIEW TIER BY RULE (model-usage.md §4, Review tiers). (1) The
# unlabelled default is gpt-6.2-sol at medium (was gpt-6.1-sol), from
# route-labels over the catalog. (2) The guard picks a tier after the
# route, with REVIEW_TIER (jq in the workflow env) over DEEP_REVIEW_PATHS
# (security-review.md §1, one `<repository> <path>` per line), both
# written for any review engine to read: a `model:` or `effort:` label of
# codex's decides (agent:opencode's own model: label is not codex's),
# except model:CODEX_DEEP_MODEL with no effort: label, which is deep; with
# neither, the guard reads every changed file of the PR from the API, and a
# list not read in full fails closed to deep; a changed or previous path on
# the list is deep; REVIEW_LARGE_FILES (300) files or more is complex; else
# default. Deep runs CODEX_DEEP_MODEL (gpt-6.2-astra) at high, complex the
# routed model at high. The tier and its rule are guard outputs, printed in
# the job log and stated in the posted review. The review step's large-head
# rule reads REVIEW_LARGE_FILES. The codex-review image must carry the new
# catalog and a codex CLI that lists gpt-6.2-sol and gpt-6.2-astra (0.172.0
# or later; 0.160.1 does not). Tests: testdata/code-review-v5146-tests.py.
#
# v5.14.5 (2026-12-02, owner decisions of 12-01 and 12-02): FIVE ROUNDS,
# NO `needs-coordinator`, AND THE GATE NAMES THE TRUE CAUSE. (1) The round
# limit is 5 (was 2): codex reviews rounds 1 to 5 on any head, and once five
# rounds are done an unchanged head with no standing approval ends
# skip=round-limit, its verdict standing; a moved head is still a new round
# by right (v5.12.12). The owner resume (owner-resume, or a person taking
# needs-owner off after the latest verdict) is read at that limit. (2) No
# code reads, applies or takes off `needs-coordinator`: the label no longer
# raises the limit (COORDINATOR_TURNS is gone from the env and CUSTOMIZE),
# no longer blocks the owner resume, and the posting step no longer takes it
# off; `needs-owner` is the only hold. (3) A gate (both copies, verbatim)
# that finds no verdict on the head names why, in order: the PR carries
# task:in-progress (the review is skipped while claimed: take it off, then
# re-apply task:ready); code-review or task:ready is missing (it names
# which); a standing $REVIEWER rejection on another head has this head's
# review key (skip=same-patch, computed from the compare diff as the guard
# does: push a fix); this run's guard skip= reason (GUARD_SKIP, the review
# job's new `skip` output for the hosted gate); else no review of the head
# has reported (re-run it, or re-apply task:ready). A failed review job's
# message names its guard's skip= reason. A branch that is not a row, fix
# or revert branch keeps its message (not a SPEC row PR). Tests:
# testdata/code-review-v5145-tests.py (and the modzip, v5.10.10, v5.12.1,
# v5.12.2, v5.12.12 and v5.14.4 cases that pinned the old limit, the label
# and the old message).
#
# v5.14.4 (2026-12-01, owner decisions of 12-01): REVIEWS ARE NEVER PARKED,
# AND A DEPENDABOT DEPENDENCY UPDATE NEEDS NO ROUND. (1) The workflow sets
# no label: the round limit (skip=round-limit) and `needs-owner`
# (skip=needs-owner) no longer hand the PR to `needs-coordinator`, and the
# hand-on step is gone. The limit only keeps codex off an unchanged head,
# whose verdict stands; a moved head is a new round by right (v5.12.12).
# `needs-owner` is the only hold (both gates, the queue job, the re-arm
# step); `needs-coordinator` and `do-not-finish` hold nothing. (2) A PR
# whose live author is DEPENDENCY_BOT (login and id), head in this
# repository, every commit (pulls/<n>/commits, all pages, as many as the PR
# counts) authored by DEPENDENCY_BOT (login, id) and committed and signed by
# GitHub (DEPENDENCY_COMMITTER web-flow, verified, reason valid), and every
# changed file (the API's list) in DEPENDENCY_PATHS or a workflow whose
# changed lines only move `uses:` refs, a 40-hex pin staying one
# (DEPENDENCY_UPDATE), is a no-review change: the code step outputs
# deps=true, the guard (after the needs-owner hold) ends it like a trusted
# no-code PR, the post step approves saying why, and both gates pass it
# saying so. Anything else is a normal review; CI Gate stays
# required. Tests: testdata/code-review-v5144-tests.py (and the modzip,
# v5.10.10, v5.12.1, v5.12.11, v5.12.16, v5.14.0 and v5.14.1 cases that
# pinned the old holds and the hand-on).
#
# v5.14.3 (2026-12-01, Tenant Agent order 13:43Z;
# Codex round 2 on go-trusted-platform 2585): A REQUESTED REVIEW CANCELLED
# BEFORE ITS GUARD STARTED IS A FAILED ATTEMPT. CODEX_ATTEMPT_JQ read a
# completed folded job `Code Review (codex)` with no guard step as no
# attempt, so a requested re-review whose job was cancelled while still
# queued (no step ran) was invisible: the gates passed, and the guard
# reused or carried, the earlier approval for the new request. Such a job
# that ended cancelled, failure or timed_out is now failed (fail closed: a
# job cancelled before any step cannot say whether a review was asked, so
# a gate-only run cancelled while queued voids an approval as well; re-run
# it, or request a review). Its `at` is the job's started_at, else its
# created_at, else null (always after): the job is created for the request,
# so it voids an approval posted before it and never one posted after it.
# Unchanged: a skipped guard is no attempt; a job that ended skipped or
# neutral with no steps is none; the gate-step rules. Its tests:
# testdata/code-review-v5143-tests.py (and v5142's J11, which pinned the old
# reading).
#
# v5.14.2 (2026-12-01, Tenant Agent order, ruling 443;
# Codex's P1s on go-luks2 #529): THE ATTEMPT READERS KNOW THE FOLDED JOB,
# AND THE QUEUE READS THEM. (P1-a) Since v5.13.0 a same-repository review
# on GitHub runs in the folded job `Code Review (codex)` on the codex
# runner, but the gates' twin read named the folded job by hand, the
# handoff read only `Codex review`, and no reader looked at another run's
# finished review: after an approval, a requested re-review that failed or
# was cancelled without a verdict was invisible to a later gate-only run,
# which passed on the earlier approval, and to the guard, which reused it
# (skip=reviewed) or carried it to a same-patch head. CODEX_ATTEMPT_JQ (the
# workflow env) is now the one reader of a run's jobs: it knows both job
# names, and in the folded job it reads the review steps (guard to gate
# step) apart from the gate steps. Both gates read every run of the PR on
# the head through it: a review queued or running is a twin (as v5.12.6);
# one that failed or was cancelled at or after the standing verdict voids
# an approval (as v5.12.1 and v5.12.12 did for the run's own review). The
# handoff reads it for a newer run that reviews. The guard checks the
# approval it would reuse or carry (reusable) and reviews the head again,
# as a new round, when a later review voided it. An approval carried from
# another head (carried=<sha>) passes a gate only while its source's
# approval stands, with the same attempt checks (its LINEAGE). (P1-b) The
# merge queue's `queue` job read only the reviews endpoint; it now runs
# both gates' attempt and lineage readers, verbatim, on the queued PR's
# head (permission actions: read added). It stays on ubuntu-latest; the
# self-hosted guard is unchanged. Recovery from a voided approval: re-run
# the failed run (its jobs read as the latest attempt), or request a new
# review. Each run's own review is still read through REVIEW_RESULT.
# Supersede's busy check (folded job in progress) is unchanged: a gate-
# only job left running costs nothing. The template's expression
# evaluator (testdata/code-review-v51213-tests.py) evaluates failure() too.
# Its tests: testdata/code-review-v5142-tests.py.
#
# v5.14.1 (2026-12-01, owner order: "Require merge queue" on every main
# ruleset): THE RE-ARM STEP WORKS WITH AND WITHOUT A MERGE QUEUE. `Re-arm
# auto-merge on the approved head` still arms squash auto-merge first
# (under a queue GitHub then adds the PR to the queue once its required
# checks pass). On GitHub's clean-status refusal it reads whether the base
# branch has a merge queue, GraphQL repository.mergeQueue(branch:) non-null:
# with one it calls enqueuePullRequest pinned to the approved head (a
# queue refuses the direct merge); with none it squash-merges as before.
# An unreadable or failed answer at any call is the step's warning, as
# every other refusal is; it is never read as "no queue". No trigger, job,
# name or permission changes. Its tests: testdata/code-review-v5141-tests.py.
#
# v5.14.0 (2026-12-01, owner direction 12-01, with ci-template v1.64): THE
# MERGE QUEUE. The workflow takes `merge_group` (checks_requested), so the
# ruleset rule "Require merge queue" can be switched on (by the ruleset
# owner). No review runs on a queue ref: the review is of the PR head and
# is done before the PR enters the queue. The new `queue` job alone runs on
# merge_group and carries the required context `Code Review (codex)` on the
# queue ref; on every other event it skips under the name `Code Review
# (merge queue only)`. It reads the queued PR's number from the queue ref
# (gh-readonly-queue/<base>/pr-<n>-<sha>) and the LIVE PR through the API,
# and passes only when the PR is open, not a draft, on the queue's base,
# holds neither needs-owner nor needs-coordinator, and $REVIEWER's latest
# decisive, non-dismissed review of the PR's head is APPROVED with a body.
# Anything it cannot read fails closed. Every other job skips on
# merge_group: supersede, scope and review by their `if:` (the event has no
# pull_request), review-opencode by its needs, and the gate by a merge_group
# clause in its `if:` and name, so a skipped gate is `Code Review (not
# requested)` there, never the required name. The workflow concurrency group
# puts each merge_group run in its own run-id group, so no queue entry
# cancels another. Only `Code Review (codex)` is a required context of this
# workflow (v5.3, v5.11.0); `Codex review`, `Review scope (InfoSec guard)`
# and `Code Review (opencode)` post skipped on a queue ref. Tests:
# testdata/code-review-v5140-tests.py.
#
# v5.12.17 (2026-11-29, owner ruling via the Tenant Agent 14:38Z, "we should
# allow code reviews for fix branches"; xkey-android #422 sat blocked): a
# head in this repository on `fix/<slug>`, or on a main-fix branch
# (`revert/<sha12>`, sdlc.md §2 (4)), is in review scope like a row branch
# (FIX_BRANCH): the scope job's `row` output is true and the gate takes it
# past the row check to the Codex verdict. A fork head on such a branch is
# not (the head repository is read from the live PR). Nothing else in the
# scope changes; the ci.yml Row check is not touched here. Its tests:
# testdata/code-review-v51217-tests.py.
# v5.12.16 (2026-11-27, Tenant Agent order 14:05Z, trusted-firmware #1113): the
# step `Re-arm auto-merge on the approved head` never arms, and never
# squash-merges on a clean status, a PR whose live labels carry a hold the
# factory's LANE_ARM_PR=0 respects: `do-not-finish`, `needs-owner` or
# `needs-coordinator`. It prints the labels and ends green, leaving the PR
# unarmed; an arm already on the PR is left to the coordinator. Its tests:
# testdata/code-review-v51216-tests.py.
# v5.12.8 (2026-11-21, hosted load; the Tenant Agent's review):
# A NEW HEAD CANCELS THE OLDER HEADS' RUNS. Every push left the older
# heads' runs queued for hosted runners (scope and gate) though no check on
# a superseded head gates the merge: go-trusted-platform had 24 Code Review
# jobs queued on the full hosted pool. A new job, `supersede`, on GitHub
# for a `synchronize` or `reopened` event only, reads the PR's live head
# and, only when it is this event's head, cancels every queued or running
# run of this workflow for the same PR whose head is another commit: both
# the run's head_sha and the head its display_title names (the run-name)
# must differ. A run on this head, a twin from a `labeled` event included,
# is never touched, so v5.12.7's handoff and the APPROVED-at-head gate stand;
# a run whose review job is in progress is left to the review's own stale
# check. Only a run with a lower id than this one is cancelled: a head
# pushed after the live-head read starts a newer run, and an older head's
# job must never cancel it (review of #86). Not a concurrency group:
# one per PR would cancel same-head twins (v5.9.4, v5.12.3), and one per
# PR and head cannot reach another head.
# Its token is `actions: write` and `pull-requests: read`, apart from the
# guard's; no checkout. API errors are warnings, exit 0. Gitea already
# cancels an older head's runs on a push. Nothing else changes.
#
# v5.12.5 (2026-11-20, Tenant Agent ruling 1012): THE REVIEW LOCK WAITS IN
# THE JOB'S BUDGET. Three Codex reviews failed on 11-20 with "timed out after
# 600 s waiting for /root/.codex/.review.lock" because five runner pools on
# the GPU host shared one lock file (Infrastructure gave each pool its own
# lock at 08:24Z). The review lock and the login-refresh lock no longer wait
# a fixed 600 s and 300 s: each waits for what is left of the job's 75
# minutes (JOB_BUDGET, counted from the guard's start in $WORK/job-start),
# less the time the job still needs after the lock is taken. The review
# keeps codex's limit, its 30 s kill grace and 440 s for posting and cleanup;
# the refresh keeps 130 s for the refresh call, 360 s for the module fetch,
# 2730 s for the largest review and the same 440 s. A wait that has no time
# left fails at once with that reason. Nothing else changes.
#
# v5.12.4 (2026-11-20, Tenant Agent ruling 999): the two self-hosted review
# jobs name their reason's category for ci.yml v1.46's runner check: the
# opencode review runs on the GPU host (`hardware:`), and the Codex review
# on the one runner that holds the reviewer token (`credential:`, pending
# the Tenant Agent's answer on ruling 999). Every other job already runs on
# ubuntu-latest on github.com. Nothing else changes.
#
# v5.12.3 (2026-11-17, Tenant Agent; Codex's P1 on go-xkms #2251): THE SCOPE
# JOB IS NOT CANCELLED. v5.12.2 gave it a per-head group with
# cancel-in-progress, so an unrelated label (dept:*, ci:full) added while a
# review-requesting run's scope job ran cancelled it, that run's review was
# skipped, and the newer run's review failed its label allowlist: the head
# had no review left. The scope job has no group again; it is one short
# hosted job per event. The review job's group (no cancelling) and the
# gate's (cancelling, and its twin wait reads the review in flight) stay.
#
# v5.12.2 (2026-11-17, Tenant Agent; go-trusted-platform ran 4 to 7 runs per
# PR head, #2010 to #2015, and Codex's P1s on the v5.12.1 rollout PRs
# go-xkms #2251, go-quicbaas #2515 and trusted-firmware #578):
#   (1) ONE REVIEW, ONE GATE PER HEAD. Every `labeled` event starts a run,
#       and the factory adds code-review, task:ready and dept:* (twice each)
#       in the same second. The review job's GitHub group carried the run id
#       (v5.9.7), so each run queued its own review on the one codex runner,
#       and each run's gate held a hosted runner in the twin wait for up to
#       75 minutes. The required context has been the gate since v5.11.0,
#       so v5.9.7's reason is gone: the review job's group is the PR and its
#       head on both forges (one review runs, one waits, a newer waiting run
#       replaces an older one), and the scope job and the gate cancel an
#       older run of their own on the same head (cancel-in-progress). The
#       newest gate posts the head's `Code Review (codex)` check.
#   (2) A SUCCESSFUL ROUND ENDS THE COORDINATOR HOLD. v5.12.1's gate holds on
#       `needs-coordinator`, but a coordinator round that Codex approves left
#       the label on, so the approved head could never pass. The posting step
#       takes `needs-coordinator` off when it files an APPROVED verdict.
#   (3) A SCOPE JOB THAT DID NOT FINISH IS NOT A PASS. When the scope job
#       failed or was cancelled, the review job did not run, and the gate
#       reused an older approval of the head. The gate now fails then.
#
# v5.12.1 (2026-11-17, Tenant Agent rulings 799, 804 and 805; Codex's P1s
# on go-qrdb #1616, go-trusted-platform #1986 and trusted-firmware #572):
#   (1) THE INFOSEC GUARD IS THE TEMPLATE'S. Owner ruling 443's review skip
#       (InfoSec's guard, Y-1 to Y-8 and Y-10), which every repository
#       copied into its review jobs, is the `scope` job here, moved
#       byte-for-byte; only its wiring is new. It runs once per event; the
#       review job needs it and does not run when it passed (skip=true). The
#       gate exempts a change of docs only (DOCS_PATHS) as before, and a
#       change of docs and CI config (NO_REVIEW_PATHS: .github/, .gitea/)
#       only when the scope job passed, so a protected workflow, an added
#       write permission or any other change the guard refuses needs a Codex
#       approval. A repository customizes the guard's PROTECTED, CI_FILE and
#       GATE_JOB in the scope job only, and deletes its own copies of the
#       step and the `steps.scope.outputs.skip` tests.
#   (2) NO APPROVAL IS REUSED ON A FAILED REVIEW OR A HOLD. Before it reads
#       the verdict, the gate fails when this run's review job failed (a
#       requested round that ended red, an owner or round-limit stop), and
#       when the live PR carries `needs-owner` or `needs-coordinator`.
#   (3) A FRESH `owner-resume` RESTARTS THE COUNT WITH `needs-coordinator`
#       ON. The v5.11.2 stop message said the Tenant Agent restarts the count
#       with owner-resume, but the guard resumed only with
#       `needs-coordinator` off (ruling 799). A fresh label now resumes with
#       it on, and the posting step takes `needs-coordinator` off with
#       `owner-resume` when it files the resumed round's verdict, so hold (2)
#       does not keep the approved head. The resume on a person removing
#       `needs-owner` (GitHub) still needs `needs-coordinator` off.
#   Not changed: the twin lookup's head_sha filter. On GitHub a
#   pull_request_target run's head_sha is the PR head (see v5.10.10 below);
#   Codex's P1 on trusted-firmware #572 read it as the base commit.
#   A copy takes the version line, the scope job, the review job's `needs`
#   and `if:` line, the gate's needs, env and exemption and hold blocks, the
#   guard's resume block and the posting step's two relabel lines.
#
# v5.12.0 (2026-11-16, ruling 742 (3), the owner: "one approval only,
# GitHub merges, agents never merge"): RE-ARM AFTER THE APPROVAL. The
# factory arms squash auto-merge on every non-draft PR at its opening and
# when a draft is marked ready; on GitHub this workflow arms it again once
# the confirm step has found a codex APPROVED standing on the head, pinned
# to that head (expectedHeadOid), so an arm GitHub dropped or refused
# earlier is restored by the approval itself. A PR GitHub reads in clean
# status (every requirement met, so it refuses to arm) is squash-merged
# here instead, pinned to the approved head; GitHub enforces the ruleset on
# that call too. The step never fails the job: a refused or failed arm is a
# warning, and the factory's project check retries it. The reviewer App
# needs pull-requests and contents write for it. Gitea is unchanged
# (automerge.yml). A copy takes the version line and the new step.
#
# v5.11.3 (2026-11-16, owner ruling 732: "why do we have PRs coming to
# me?! get them reviewed by codex and get them merged"): THE OWNER IS OUT
# OF THE PR LOOP. A PR that exhausts its codex rounds keeps
# `needs-coordinator` and the coordinator escalates it to the Tenant Agent,
# which may restart the count with `owner-resume`; nobody sets `needs-owner`
# on a PR. A `needs-owner` label found on a PR (a copy older than v5.11.2, or
# a hand) still gets no round and no reused approval, but it is no longer a
# wait for the owner: the run ends red, skip=needs-owner, stop=
# needs-coordinator, and the hand-on step takes `needs-owner` off and puts
# `needs-coordinator` on. The reviewer taking it off is not a person, so it
# never restarts the count. The round-limit message names the escalation.
# A copy takes the version line, owner_hold, the hand-on step's
# `needs-coordinator` case and the round-limit message (marked v5.11.3).
#
# v5.11.2 (2026-11-15, Tenant Agent ruling 673; 16 PRs labelled
# `needs-owner` at round 5 never reached the owner queue): THE LAST ROUND
# STAYS WITH THE COORDINATOR. Under the owner's 11-01 ruling what is left
# after the coordinator's rounds goes to the coordinator and then the Tenant
# Agent, never straight to the owner. A rejection at round 2 +
# COORDINATOR_TURNS (round 5 by default), and a head past that limit, now
# keep `needs-coordinator` on the PR; the workflow never sets `needs-owner`.
# The coordinator takes the PR to the Tenant Agent, which adds the owner
# queue item and sets `needs-owner` when the owner is to decide. The owner
# hold (skip=needs-owner) and the owner resume are unchanged: the count
# starts over on a fresh `owner-resume` label with `needs-coordinator` off,
# on a person's removal of `needs-owner` (GitHub), or when `code-review` is
# added again. A copy takes the version line, the two stop lines (marked
# v5.11.2), the hand-on step's dropped `needs-owner)` case and the guard's
# "the count stands" message.
#
# v5.11.1 (2026-11-13, Tenant Agent m2669, ruling 589; go-qrdb #1572 and
# go-xkms #2183 merged with no review): THE NO-REVIEW LIST IS DOCS AND CI
# CONFIG ONLY. NO_REVIEW_PATHS is docs/, any *.md, .github/ (and .gitea/, the
# same CI config on Gitea) and changelog.d/; v5.11.0's .claude/, CODEOWNERS,
# .gitignore, .gitattributes, .editorconfig, LICENSE and NOTICE now need a
# Codex approval like code. testdata/code-review-v5111-tests.py tests the
# list, the verdict and that nothing but an exempt change or an APPROVED
# verdict on the head ends the gate green. Copies change the review-gate
# line to v5.11.1.
#
# v5.11.0 (2026-11-13, ruling 589; go-qrdb #1572 merged with no
# review): THE REQUIRED CHECK IS A GATE THAT CANNOT BE SKIPPED. The ruleset
# requires `Code Review (codex)`, and that was the review job, whose `if:`
# skips a PR without `code-review` and `task:ready`; a skipped job reports
# success, so auto-merge merged an unreviewed code change. The review job is
# now named `Codex review` (the twin wait reads that name), and a new `gate`
# job carries `Code Review (codex)`. It needs the review job, runs always,
# and passes only when every changed file (base commit to head) is on the
# owner's no-review list (NO_REVIEW_PATHS: docs and CI config) or
# $REVIEWER's latest standing verdict on the head is APPROVED. No label, no
# approval, a REQUEST_CHANGES, a fork head or an unreadable API fails it. A
# gate whose own run did not review waits for the same PR's in-flight
# `Codex review` jobs on the head, so the newest check reads their verdict.
# A repository whose copy is older keeps its version line and adds the
# `review-gate: v5.11.1` line under it with the same two edits.#
# v5.10.11 (2026-11-10, Software Department; go-qrdb #1368): `api_all` JOINS
# ITS PAGES THROUGH STDIN. v5.10.10 passed the pages read so far to `jq` as
# an `--argjson` argument, and one argument is at most 128 KiB on Linux: on
# a pull request with a long review history the review job died with
# "Argument list too long" before it read a verdict. Both copies of
# `api_all` now print the two arrays to `jq -cs` (printf is a shell builtin,
# so nothing passes through argv), and the first copy fails closed on a
# failed join as the second already did. No other change.
#
# v5.10.10 (2026-11-10, Tenant Agent m2369, ruling 422; Codex's two P1s on
# v5.10.9 at go-luks2 #436 and go-qrdb #1436): (a) TWINS ARE RUNS OF THE
# SAME PULL REQUEST. Two PRs from one branch into different bases share the
# head sha, and since v5.9.7 each run has a group of its own, so the twin
# wait counted the other PR's run as a twin: the later run waited for it,
# read its own PR's verdicts and died "ended with no verdict". The workflow
# now has a run-name that names the PR, its base and its head; the guard
# reads its own run's (`display_title`, which must be that run-name) and
# waits only for runs on the head with the same one. The runs' own
# `pull_requests` list is not read: it is not reliable for
# pull_request_target on a shared head. (b) A LEFTOVER OWNER-RESUME IS NOT
# EVIDENCE. A restarted round whose verdict was filed but whose label did
# not come off (a failed delete, a cancelled job) left `owner-resume` on,
# and a later cycle at the owner limit restarted the count on it without a
# new word from the owner. The label is evidence only when its latest
# addition in the issue timeline is after the latest verdict and is not the
# addition a verdict already recorded: the verdict marker of a round started
# on the label carries resume=<that addition's timeline id>. A label that is
# not fresh, or whose addition the timeline does not date, is a leftover:
# on every run that reaches the round count the guard takes it off, says
# so, and counts as if it were absent. A fresh label stays until the
# posting step files the restarted round's verdict (v5.10.9).
# testdata/code-review-v51010-tests.py tests both.
#
# v5.10.9 (2026-11-10, Tenant Agent m2355 (1), ruling 418; Codex's three P1s
# on v5.10.8 at go-luks2 #436, xkey-android #119 and go-qrdb #1436): (a) THE
# BASE IS ONE COMMIT. The review key's diff compared the base BRANCH with
# $EVENT_SHA when the guard ran, and the review diffed the checkout's
# origin/<base> fetched later, so a base that moved in between gave the
# approval key and codex two different changes. Both, and the deps step's
# base go.mod reads, now use $BASE_SHA, the event's base commit; a checkout
# without that commit ends red. (b) THE TWIN WAIT DOES NOT DEPEND ON RUN-ID
# ORDER. v5.10.7 waited only for a LOWER run id, so a lower-id twin whose job
# started after a higher-id twin's saw no older run and reviewed too. Now
# the twins are ordered by when their codex jobs started, then by run id: a
# run waits for any other run on its head whose codex job is in progress and
# comes first in that order, and reads the runs again after a settle pause
# before it reviews, so a twin the API showed late is still seen. (c) THE
# OWNER-RESUME LABEL STAYS until the restarted round's verdict is posted.
# v5.10.8 took it off in the guard, so a later failure (the checkout, the
# login, codex, the post) lost the only evidence of the resume and the next
# run went back to `needs-owner`. The guard now only reads it, and the
# posting step takes it off after the round-1 verdict is filed.
#
# v5.10.8 (2026-11-09, Tenant Agent m2349 (2), ruling 416; Codex's five P1s
# on v5.10.7 at go-luks2 #436, go-qrdb #1436, xkey-android #119 and
# go-quicraft #717): (a) THE OWNER HOLD comes before EVERY approval reuse.
# v5.10.7 read `needs-owner` before the carry only, so the already-approved
# and twin-wait early returns reused an approval past it, the confirm step
# passed it, and the posting step (xkey-android #119) approved past one added
# while codex ran. owner_hold (lib.sh) ends the run red, skip=needs-owner,
# before the carry, before the already-approved return and before the
# twin-wait return (a live read there, after the wait); the posting step
# reads it from its live PR read before a fresh approval, and the confirm
# step reads the labels live again immediately before it passes. (b) THE
# OWNER RESUMES ONLY ON EVIDENCE: a relabel can lose `needs-owner`, so its
# absence alone no longer starts the count over. The count starts over on an
# `owner-resume` label, which the guard takes off as it uses it, or, on
# GitHub, when the issue timeline records `needs-owner` taken off after the
# latest verdict by a person: not a bot, not the reviewer and not an agent
# principal. Otherwise the count stands and the PR goes back to
# `needs-owner`. (c) THE HAND-ON IS PINNED to the run's head (go-quicraft
# #717): a stale run could put its stop label on a newer head. The hand-on
# step reads the live head first and sets nothing when it is not $EVENT_SHA.
#
# v5.10.7 (2026-11-09, Tenant Agent m2340 (1), ruling 413; Codex's P1s on
# v5.10.6 at the re-pin PRs): (a) THE BASE IS PINNED to the event's
# $BASE_REF. The key reads the event's base while the live guards read only
# the state and the head, so a PR retargeted while a run waited could carry
# an approval to a diff codex never saw, and the review step diffed the live
# base. The guard's live read, the carried post, the deps and review steps,
# the post and the confirm each refuse a PR whose live base is not
# $BASE_REF; the guard and confirm end red (skip=retargeted), since a
# retarget starts no run. (b) `needs-owner` is read before the SAME PATCH
# carry, so a head equal to an approved patch is not approved past it.
# (c) THE OWNER RESUMES: a count at the last round with `needs-owner` and
# `needs-coordinator` gone (the owner took it off) starts over at round 1,
# as re-adding `code-review` does; before, the count stayed past the limit
# and the label came straight back.
#
# v5.10.6 (2026-11-09, Tenant Agent m2331 (2), ruling 410; Codex's P1 on
# v5.10.5 at go-xkms #2026): (a) THE REVIEW KEY is read from a diff pinned to
# the reviewed commit. pr_diff asked the forge for the PR's diff, which
# follows the live head, while a carried approval is posted with
# commit_id=$EVENT_SHA: a run for an unreviewed head A that passed the head
# check, then waited for its twin while the author pushed an approved head B
# (and A again), read B's key and posted the approval on A. pr_diff now asks
# GitHub's compare of the event's base branch with $EVENT_SHA (merge base to
# $EVENT_SHA, three dots), which no later push changes; on Gitea, which has no
# range diff in its API, it returns 1 and the head is the key, as with no
# diff (Gitea is read-only, Tenant Agent m2075). The guard reads the live
# pull request again immediately before it posts a carried approval and posts
# nothing (skip=stale) when the PR is no longer open or its head is not
# $EVENT_SHA. (b) The review job runs only for a head in this repository
# (`head.repo.full_name == github.repository`): a fork's head never takes a
# codex runner. Each repository's own second review workflow (qwen-review.yml)
# takes the same condition in its re-pin PR, not in this template.
# testdata/code-review-modzip-tests.py part D checks the pinned diff and the
# moved head.
#
# v5.10.5 (2026-11-09, Codex's P1 on v5.10.4 at go-xkms #2026): the TWIN
# WAIT fails closed. Each GitHub lookup it makes is assigned first and its
# failure stops the job, as does a body jq cannot read (jq -e exit other
# than 0 or 1). v5.10.4 read an older run's jobs inside an `if`
# condition, where `set -e` does not apply, so a failed lookup read as "no
# codex job in progress" and let a same-head twin review beside its older
# twin.
# v5.10.4 (2026-11-09, Codex's P1 on v5.10.3 at go-xkms #2026; Tenant Agent
# m2301 (2), ruling 402): the review key's ctx= is the sha1 of each hunk's whole `@@` line with
# its file's path, the line numbers included. v5.10.2 hashed the function
# context alone, so an edit moved within one function (between repeated
# blocks with the same diff lines), or in a file with no function context,
# kept both halves of the key and carried an approval to code Codex had not
# read. A verdict now carries only to the same patch at the same lines: a
# head that merged main in without moving the PR's lines carries, and one
# whose lines moved is reviewed again. A v5.10.3 ctx= can never match, so
# each open PR is reviewed once more. The twin wait is unchanged: a
# pull_request_target run carries the PR head as head_sha.
# testdata/code-review-modzip-tests.py part D checks the moved edits.
#
# v5.10.3 (2026-11-09, Tenant Agent m2295 (2), ruling 400): the module fetch
# on go-trusted-platform #1580, which replaced three go.sum h1: lines at the
# same version (go-luks2 v0.2.0-alpha in go.sum, go-quicraft v0.13.1-alpha in
# go.sum and sdk/go/go.sum). (a) THE CHANGED go.sum LINES: each module line a
# change adds to or replaces in a go.sum beside one of its go.mod files is
# selected from the PR diff, whether or not a require changed; a /go.mod line
# and a line the same file also removes word for word are not. A first-party
# module joins the first-party loop, a public one the public loop. (b) Both
# loops take only proxy.golang.org zips, checked against the go.sum h1: line
# and sum.golang.org's line before the zip is requested, and modzip.py checks
# the zip against them; never a forge archive or codeload. A module version
# the proxy or sum.golang.org does not have is listed as not fetched, never
# replaced by another source or version. (c) Each loop keys a module by its
# go.sum h1: as well as module@version, so a second go.sum with another hash
# for the same version is checked too, not skipped. getsum() moves into the
# functions. testdata/code-review-modzip-tests.py part D runs the parser and
# the selection on #1580's diff (testdata/gtp-1580-gosum.diff); parts B and E
# check the sum.golang.org step of each loop, and part F that the fetch step
# names no forge archive.
#
# v5.10.2 (2026-11-09, Tenant Agent m2286 (3), ruling 398): Codex's P1 on
# go-xkms #2026. The patch-id leaves out the whole `@@` line, so the same
# edit moved to another function kept the key and carried an approval to a
# change Codex had not read. The guard now keys a review by two values: the
# patch-id, and `ctx`, the sha1 of each file's `@@` function-context lines in
# order (the text after the second `@@`, with the file's path; never the
# line numbers). A verdict carries only when both match, so a head that only
# merged main in still carries and a moved edit runs Codex. A marker without
# ctx= (v5.10.1 or before) carries nothing, so each open PR is reviewed once
# more. testdata/code-review-modzip-tests.py part D checks the moved edit.
#
# v5.10.1 (2026-11-09, Infrastructure's review of go-xkms #2026 under Company
# Agent m2274, ruling 394): two v5.10.0 defects Codex found. (a) The review key
# is `git patch-id --verbatim`: `--stable` ignores whitespace, so an approval
# carried to a head whose only change was whitespace, which alters YAML, Python
# or a Makefile. A marker keyed by a `--stable` id no longer matches, so each
# open PR is reviewed once more. (b) The TWIN WAIT runs before the GitHub
# identity probe: GitHub keeps one PENDING review per author, so twins probing
# at once failed one of them as "not filed as a PENDING review" (a false red,
# never a bypass). (c) The DEPS env comment describes v5.10.0's module zips,
# not v4.2's per-repository tag archives.
#
# v5.10.0 (2026-11-09, Tenant Agent m2268 (1), ruling 392): the first-party
# modules come from proxy.golang.org as module zips, never as forge tag
# archives. The tag tarball of a tag that moved after it was published is not
# the module the build uses, so Codex read trees that disagreed with go.sum and
# filed findings against correct hashes (go-trusted-platform #1580). Each
# first-party module's go.sum h1: line must equal sum.golang.org's, and the zip
# must match it, before modzip.py unpacks it under $DEPS. A private module is
# not on the proxy and is listed as not fetched; v4.2's private-repository
# rule and its repository API read are gone. testdata/code-review-modzip-tests.py
# part E tests the loop.
#
# v5.9.8 (2026-11-08, Tenant Agent m2179 (1), m2185): the patch-id review key and the Codex two-round
# stop with the coordinator step (sdlc.md §2b). The guard keys a review by
# `git patch-id --stable` of the PR's diff from the forge (merge base to
# head; no diff, as over GitHub's size limit, keys by head as before), and
# the verdict marker records it with the round:
#   <!-- codex-review:verdict head=<sha> patch=<patch-id> round=<n> -->
# - Same patch, another head (only main merged in, ruling 107): no codex run.
#   This reviewer's latest standing approval of that patch is posted again
#   on the head, marked carried=<old sha>, and the run ends skip=same-patch
#   and confirms it; a standing rejection of it fails the run as on its own
#   head. A label just added to change the route still reviews again.
# - Two rounds, then the coordinator (owner amendment, m2185): the round
#   count is the latest marker's round= (a marker from v5.9.6 or before: one
#   round per patch, or per head). When round 2 requests changes, the run
#   labels the PR `needs-coordinator`: the lane ends and the project
#   coordinator evaluates the findings. While the label is on, codex reviews
#   COORDINATOR_TURNS more rounds (CUSTOMIZE, default 3), one per head the
#   coordinator pushes. When the last of them requests changes, the PR
#   keeps `needs-coordinator` (v5.11.2, ruling 673: the coordinator takes
#   it to the Tenant Agent, never straight to the owner). A head past the
#   limit is not reviewed: the run ends skip=round-limit, red, posts
#   nothing and sets `needs-coordinator`. A PR
#   labelled `needs-owner` is not reviewed (skip=needs-owner, red; v5.10.8:
#   no approval is reused past it); since v5.11.3 (owner ruling 732) the
#   hand-on step swaps it for `needs-coordinator`, and the Tenant Agent
#   restarts the count with `owner-resume`. Removing and re-adding `code-review`
#   starts the count over (round 1); re-running the run that added it
#   replays its event and also starts over. `review:round-3` (unreleased)
#   is gone. The labelling step re-reads the labels (Gitea can answer 200
#   without applying one); Gitea takes the repository's label ids, so both
#   labels must exist there. The opencode job is unchanged.
#   `testdata/code-review-modzip-tests.py` part D tests the key, the
#   marker, the stop and the labels.
# v5.9.7 (2026-11-08, Tenant Agent m2149 item 4): on GitHub the job's
# concurrency group carries the run id, so no same-head twin is dropped.
# (v5.10.10: a twin is a run of the same PR, by run-name, on the head; a
# run of another PR from the same branch is not one.)
# The opened and labeled events of one head can create three runs in one
# second; under one group GitHub cancelled the third before it had a job, its
# check suite was the newest and held no `Code Review (codex)` check-run, and
# a ruleset requiring that context refused the merge (go-quicraft #683). Every
# twin now runs. Before the verdict checks the guard waits while an older
# run's codex job on the same head is in progress, then re-reads the verdict
# at once, before any route or label case: it ends skip=reviewed on the
# approval or fails on the rejection, so a head is reviewed once. Only a twin
# that waited and finds no verdict fails and asks for a re-run rather than
# reviewing past the job's time budget (Tenant Agent m2152 item 3). A route
# label (agent:, model:, effort:) added while an older review of the head
# runs ends on that review; add it again after it to review under the new
# route. The guard reads the runs with the job's own token (`actions: read`).
# Gitea is unchanged.
# v5.9.6 (2026-11-08, Tenant Agent m2119 item 4): the review job's
# `runs-on: codex` line carries a `lab-string-ok:` waiver, so a copy's
# Releasability step reads 0 (go-signal #128). No behaviour change.
# v5.9.5 (2026-11-08): the two `A && B || die` lines (the identity probe
# check and the Codex refresh timeout) are if-statements, so shellcheck
# SC2015 is clean in hosted Lint (go-signal #126 Lint failed on both at
# v5.9.3). No behaviour change.
# v5.9.4 (2026-11-08, Tenant Agent m2107 item 4): the review job's `if:`
# tests the payload's state and labels (open, `code-review`, `task:ready`,
# not `task:in-progress`), so a run the guard would end skip=closed or
# skip=unrequested or skip=claimed takes no runner; the concurrency group
# moves from the workflow to the job and is one per PR on GitHub. The guard
# is unchanged.
# v5.9.3 (2026-11-08, Tenant Agent m2101 item 2): comments only; the
# internal token-variable name in WHO RUNS WHAT is gone. No behaviour change.
# v5.9.2 (2026-11-07, Tenant Agent m2066 item 3): the GitHub token check
# takes `ghs_` then letters, digits, dot, underscore and hyphen, the form
# GitHub issues installation tokens in now (Infra 19:33Z); v5.9.1 refused
# it and the first codex job on go-enclave failed at the check.
#
# v5.9.1 (2026-11-07, Tenant Agent m2047 item 6): on GitHub the reviewer is
# the repo variable CODEX_REVIEWER and nothing else. Unset or empty, the
# guard fails the job before any API call; it never defaults, because the
# v5.9.0 default `review-codex[bot]` is a foreign App. The company's is
# `automatethethings-codex-review[bot]`. The Gitea path is unchanged.
#
# v5.9.0 (2026-11-07, Tenant Agent m2044 item 5): the codex job runs on
# GitHub as well as Gitea, chosen by github.server_url (FORGE). On GitHub the
# API is api.github.com, the reviewer is the review-codex GitHub App
# (REVIEWER `review-codex[bot]`, or the repo variable CODEX_REVIEWER), and
# /run/reviewer/token holds that App's installation token (`ghs_`), sent as a
# Bearer header and read again before each posting step, since an
# installation token lives one hour and the job up to 75 minutes. An
# installation token cannot read /user, so the guard proves the identity by
# filing a PENDING review (visible to its author only), reading its login and
# deleting it, before any verdict. GitHub's review event is APPROVE and its
# recorded states are APPROVED and CHANGES_REQUESTED (DISMISSED when
# dismissed); my_verdicts reads CHANGES_REQUESTED as REQUEST_CHANGES. Lists
# page with per_page, issue comments included. Module sources come from
# /contents (raw) and /tarball. The review-gate check stays review-request.sh's
# (claude-agents #614). The opencode job stays Gitea-only for now: on GitHub
# it does not start. The Gitea path is unchanged.
#
# v5.8.3 (2026-10-30, ruling 261(d)): a
# finding that rests only on a source being unavailable here is P2, and a
# security finding never is. When a module is listed as not fetched, the
# prompt says so: a finding whose only ground is that a module's source could
# not be read or checked in this job is filed at P2 (advisory), never P0 or P1,
# so it no longer requests changes on its own. A security finding keeps the
# priority the change itself warrants and is never lowered on that ground.
# Before v5.8.3 such a finding could block the merge as a P1 that no change to
# the PR could answer. The workflow's code is unchanged from v5.8.2.
#
# v5.8.2 (2026-10-29, go-trusted-platform #1206): regression tests for the
# v5.8 public-module fetch, in the handbook beside this template
# (testdata/code-review-modzip-tests.py, run by the handbook's Docs Gate). They
# read modzip.py and the fetch loop out of this file and run them: a real
# module zip against its go.sum h1: is accepted and unpacked byte for byte; a
# tampered zip, a path outside module@version/, a symbolic link and the file
# and size limits are refused with nothing unpacked; the 20-module cap, the
# fetch budget and each "not fetched" reason are listed as written.
# CODE_REVIEW_TEST_YML runs them against a repo's copy. The workflow's code is
# unchanged from v5.8.1.
#
# v5.8.1 (2026-10-29, go-trusted-platform #1206): the two proxy case-encoding
# sed lines carry `# shellcheck disable=SC2001`, so actionlint passes on a
# straight copy; ${var//search/replace} cannot lower-case with \L.
#
# v5.8 (2026-10-29, go-trusted-platform #1205): the public
# modules whose require version the change adds or changes in a go.mod are
# fetched too, as module zips from proxy.golang.org with no token, checked
# against the h1: hash in the go.sum beside that go.mod, and unpacked
# read-only under $DEPS/proxy beside the first-party archives; the prompt
# lists them. A require the base go.mod already has at the same version is
# not fetched, at most 20 are fetched per review and the rest are listed as
# not fetched, and they share the 240 s and 1 GiB fetch budget. Before v5.8 a
# reviewer could not read a bumped public module, so a change to code that
# calls its new API drew a P1 the reviewer could not check.
#
# v5.7 (2026-10-20, Tenant Agent m867 (1), decision 96: fix the template, not
# the project): the template names no lab host and no lab address, so a repo
# copy passes a public-release check with no waiver. OLLAMA_URL has no
# built-in default; unset, the opencode job fails before the model runs. The
# codex job is unchanged.
#
# v5.6 (Tenant Agent m1064, 2026-10-23): a large head is reviewed once in
# full. Codex returned REQUEST_CHANGES on go-quicbaas#1814 (783 files) with a
# P1 that its own coverage was partial, after 280 s of a 1500 s limit at
# medium effort, and on go-quicbaas#1619 (677 files) five times in 14 hours;
# each train rebase made a new head that was again read in part. At 300
# changed files or more, low or medium effort is raised to high, codex runs
# up to 2700 s instead of 1500 s, and the prompt lists every changed file,
# marked as data, with the instruction to read each before the findings. An
# unread file still gets a P1 naming it: the gate never approves code it did
# not read. The verdict shows the effort codex ran at. The job's
# timeout-minutes is 75 (was 55) for the 1200 s more, and the login must
# outlive 75 minutes. Smaller heads are unchanged. A large review holds the
# host's review lock for up to 2730 s; a review that waits past its 600 s
# fails, and the codex sweep (ruling 129) reviews that green head.
#
# v5.5 (Tenant Agent m848, 2026-10-20; decision 69 ruled 2026-10-20: opencode
# is read-only on every repository and off every approval list, and Codex is
# the required reviewer). It lands the v5.2.2 opencode isolation on top of
# v5.4; v5.2.2 itself was never released. From v5.2.2 (Tenant Agent m777,
# decision 57; go-qrdb#891 review 6009 P1 and P2):
# the opencode job no longer gives the model a shell, the token or the
# post. opencode runs as uid 1000 (setpriv, scrubbed environment) with
# OPENCODE_DISABLE_PROJECT_CONFIG=1 and --pure, so no opencode.json,
# .opencode/ plugin, MCP command, AGENTS.md or CLAUDE.md from the PR head
# loads or runs; under a root-written config that allows only read, glob, grep
# and list (no plugin, MCP, LSP or formatter), asserted at run time from
# opencode's own resolved config; over a root-owned checkout it cannot write.
# The model returns the review between nonce marks and the workflow, as root,
# posts it as one COMMENT, so no decisive opencode review can exist. Each run
# is bounded (1500 s, one 600 s resume) and its processes are killed, where
# v5.2.1 had no per-run limit and a hang ran to the job's timeout past the
# advisory cleanup (the hang fix). The job's timeout-minutes is 55 (3300 s):
# the two runs with their kill grace (1530 + 630 s) and the two bounded
# opencode debug calls (2 x 130 s) take at most 2420 s, leaving 880 s for the
# checkout, the guard, the prepare, the post and cleanup (Tenant Agent m780). The guard fails closed when the `opencode`
# account can push to or administer the repository; a pipeline error stays in
# the job log, since the token posts reviews only. The provider address now
# follows OLLAMA_URL (v5.2.1 reached only the /api/tags check). Its review
# reads go through api_all under inherit_errexit, as the codex job's
# do, so a failed page stops the step instead of ending the list (Codex P1 on
# the go-qrdb#936 proof run). The codex job is unchanged.
#
# v5.4 (Tenant Agent m841, 2026-10-20): Codex returned REQUEST_CHANGES on
# the v5.3 rollout PRs for two template defects, both older than v5.3.
#   - The master refresh ran `codex login status`, which exits 0 and renews
#     nothing (codex-cli 0.160.1,
#     verified 2026-10-12). A minimal `codex exec` as root does renew it, so
#     the refresh is one short model call in an empty directory, read-only,
#     at low effort, under the same review lock and timeout.
#   - A failed reviews page could read as an empty list. A command
#     substitution in an argument (`[ "$(my_verdicts ...)" ]`) never stops the
#     step, and the opencode job's lib.sh had no inherit_errexit. Every page
#     read now exits on its own failure, each `$(my_verdicts ...)` is
#     assigned before it is tested, and both lib.sh files set
#     inherit_errexit, so no unread page can let a pass replace a rejection.
#
# v5.3 (Tenant Agent m826, 2026-10-20; owner: "why are we having race
# conditions and still trying to perform double work?!"): one run per head.
# Under v5.2 each push still gave three runs on the same sha (trusted-firmware
# #173 #179 #180, go-qrdb #936): synchronize, then the review-request.sh lock
# (`task:in-progress` added, then removed; Gitea 1.27.1 maps both to
# `labeled`), each taking a `codex` runner slot. Three changes:
#   - a job-level `if:`: a `labeled` event runs the job only for
#     code-review, task:ready, agent:*, model:* or effort:*; every other
#     label starts no job. Safe since automerge v10: branch protection
#     requires only `CI / CI Gate (pull_request)` and automerge gates on the
#     codex review itself, never on this job's context. Never make this
#     context a required check: `skipped` counts as success there
#     (go-trusted-platform #536).
#   - the concurrency group is the PR and its head sha, without
#     cancel-in-progress: a same-sha twin waits for the review in flight and
#     then ends skip=reviewed, never cancels it; a new head is a new group,
#     Gitea cancels the old head's runs on the push, and the old head's run
#     stops skip=stale.
#   - one review path per head: this workflow reviews a PR that carries
#     task:ready, and review-request.sh refuses one (claude-agents), so the
#     two never review the same head.
#
# v5.2.1 (Tenant Agent m766): the qwen host and the Ollama address are no
# longer fixed in the shared body: the opencode job's runs-on carries a
# CUSTOMIZE marker, and its OLLAMA_URL comes from the repo variable with
# today's address as the default, so a repo copy changes neither without
# diverging from the template. No other change.
#
# v5.2 (owner ruling 2026-10-19, Tenant Agent m750 (1), m751 (b)): one review
# run per sha. A label that does not request a review (priority:*, a
# milestone, task:in-progress, ...) runs in a concurrency group of its own, so
# it never cancels a review in progress, and the guard ends it skip=label
# after the standing-rejection check. Only code-review, task:ready, agent:*,
# model:* and effort:* request one; 10-12 to 10-19 the other labels gave 2452
# same-sha excess review runs across six repositories.
#
# v5.1 (owner ruling 2026-10-15: Codex reviews every PR): the codex job reviews
# every `code-review` PR whatever `agent:*` label it carries; v5's skip=routed
# is gone, and its only request skips are v3's (no `code-review` or no
# `task:ready` label, or `task:in-progress`). Under `agent:opencode` codex
# reviews at its catalog default model and the PR's effort (route-labels over
# the labels without agent: and model:), and the opencode job runs only once
# the codex job is green. The opencode review is ADVISORY: it posts COMMENT,
# never APPROVED or REQUEST_CHANGES, and the job turns any decisive review the
# model files into a COMMENT with the same body, so an opencode review alone
# never releases or blocks a PR. A `labeled` run re-reviews with codex only for
# a label that changes codex's route.
#
# v5: the codex job's guard routes the PR with
# `route-labels --pr` (claude-agents scripts/route-labels, in the codex-review
# image with the model catalog, model-usage.md §5) over the live labels, and
# parses no label itself. A route error (two labels on one axis, an unknown
# value, a pairing the agent cannot run, `agent:claude`) fails the job with
# the error comment. Codex reviews OpenAI models; `agent:opencode` with an
# Ollama model ended the codex job green with skip=routed (gone in v5.1), and the opencode job
# (`needs: review`, on the route's outputs) reviews on the `qwen` runner with
# `opencode run -m ollama/<model>` against the GPU host's Ollama, posting its own
# review as `opencode` (the port of qwen-review.yml). `labeled` with an
# `agent:*` label re-reviews the head.
#
# v4.2 (go-luks2 #346): the first-party modules a go.mod in the change requires
# (github.com/jeremyhahn/*) are fetched as Gitea tag archives with the reviewer
# token and unpacked read-only under $DEPS, and the prompt says where. The
# image has no Go and the job no module proxy, so v4.1's codex read imports it
# could not resolve and filed P1s for them. A private repository is fetched
# only when the base branch already requires it, so a change cannot pull a
# private module into a public review. Anything not fetched is listed in the
# prompt as missing here, not as a defect. Public modules were not fetched
# until v5.8, which fetches the ones the change adds or bumps.
#
# v4.1: api() sends /user to the instance API, not the
# repository's. v3's identity check asked /api/v1/repos/<owner>/<repo>/user,
# a 404 for every token, so every codex review died before reading the PR.
#
# v3: the label protocol of
# sdlc.md §3. The guard reviews only a PR carrying `code-review` and
# `task:ready`, and stops on one that is `task:in-progress` (a triggered review
# holds it); `labeled` starts the review when `task:ready` is added.
#
# v2, changed from v1 (the trusted-firmware pilot):
# - pull_request_target, so the workflow runs from the base branch and a PR
#   cannot rewrite the job that holds the reviewer token.
# - The job runs in the codex-review image (claude-agents/images/codex-review/),
#   which carries the review prompt and the findings schema; nothing inline.
# - codex runs as uid 1000 through setpriv with a scrubbed environment, under
#   /root/.codex/.review.lock; the token and its header file are root-only.
# - codex gets a per-job copy of the Codex login without the refresh token,
#   shredded when the job ends; the master login stays root-only (below).
# - The checkout is chowned to uid 1000; no step running as root touches it.
# - A Docker socket or DOCKER_HOST in the job fails it before the token is read.
# - The findings are {summary, findings[{priority,title,body,file,line}]}.
# - model: labels are codex models only (gpt-*, o<n>*); others are ignored, and
#   the runner's model catalog is no longer consulted.
# - The live PR is re-read again just before posting; a moved head posts nothing.
# - A pipeline error edits the one marked error comment on its head.
#
# Kept from v1 (the job-level `if:` is v5.3's): a stale head stops; a standing
# REQUEST_CHANGES on the head is not replaced; the live PR is re-read, not the
# event; everything fails closed; the token is read once into a mode-600 header
# file and never echoed; the job's status is re-derived from the reviews.
```
