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

// ci.yml builds each CI image once, in its own build job (toolchain and
// integration-image, #2192), and hands it to every job that runs a stage in
// it as a workflow artifact (scripts/ci-image.sh, DS-7377). A GitHub-hosted
// runner is an ephemeral VM exclusive to one job, so nothing one job builds
// is on another's daemon:
//
//   - each build job saves its image (`scripts/ci-image.sh save`), records
//     its image ID as an output, and uploads the tar as the artifact
//     toolchain-image or it-image;
//   - every consumer needs the build job of each image it runs, downloads
//     the artifact and loads it with `scripts/ci-image.sh load`, which
//     refuses an image whose ID is not the one the build job recorded;
//   - on a push to main alone (CI_PUBLISH), the publish job loads both
//     images the same way and pushes them to GHCR by digest with the run's
//     GITHUB_TOKEN. It is the only job that holds packages: write. Consumers
//     still take the artifact, so a fork's pull request, whose token cannot
//     write a package, runs the same path as main.
//   - in the merge group alone (#2375) the 8 GiB integration image does not
//     ride the artifact, whose upload stalled and evicted the PR:
//     integration-image's save pushes it to a run-scoped `-mq-` tag and
//     uploads only its reference and ID, and each consumer's load pulls
//     that digest and refuses any other ID. integration-image holds
//     packages: write for that push; the token reaches those two scripts
//     only under the merge-group expression (registryHandoff).
//
// Each property below is one edit from going false without anything else
// noticing:
//
//   - a step that logs in, pushes or pulls, or holds the registry token,
//     anywhere but publish's push step (or the toolchain job's read-only
//     pull of the digest preflight resolved, or the merge-group handoff): a pull request's run would
//     hold a write-scoped credential, or a consumer would run an image other
//     than the one this commit built;
//   - CI_PUBLISH widened past a push to main;
//   - a consumer that probes the daemon and rebuilds the image inline
//     (`docker image inspect || make docker-build-toolchain`): the
//     integration image upgrades its Alpine packages at build time, so a
//     rebuild of the same commit can differ from the one the other jobs ran;
//   - a consumer that runs a stage before it loads the image, loads a
//     different artifact than it downloaded, checks the image against the
//     other family's ID, reads an image output from the other family's
//     build job, reads a registry reference, or runs the integration stage
//     without IT_PREBUILT=1 (which would let make build the image);
//   - a build job losing the save, the upload, or an output a consumer
//     loads by.
//
// Every assertion is inside a loop over jobs, so a discovery floor on the
// consumers keeps a parse that finds none from passing.

import (
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

const (
	// imagePublisher is the one job that pushes the CI images to GHCR, on a
	// push to main alone (#2192); imageFamilies names the job that builds
	// each image.
	imagePublisher = "publish"

	// publishJobIf is the publish job's own event test, beside CI_PUBLISH on
	// its push step.
	publishJobIf = "github.event_name == 'push' && github.ref == 'refs/heads/main'"

	// digestConsumerFloor is a discovery floor, a count beneath the jobs
	// digestConsumersWant names: a parse that finds too little fails on it
	// before any name is compared.
	digestConsumerFloor = 6

	// ciPublishIf is the publish step's condition; a step may AND further
	// terms onto ciPublishTerm.
	ciPublishIf   = "${{ env.CI_PUBLISH == 'true' }}"
	ciPublishTerm = "env.CI_PUBLISH == 'true'"

	// registryTokenExpr is the one credential the publish step may hold: the
	// run's own token, which writes the repository owner's packages.
	registryTokenExpr = "${{ secrets.GITHUB_TOKEN }}"
)

// digestConsumersWant names every ci.yml job that runs a CI image built by
// the toolchain or integration-image job.
// Discovery must find each one, and each must load its image from the
// artifact, so a job the parse stops seeing fails the gate.
var digestConsumersWant = []string{
	"coverage", "coverage-fts", "coverage-merge", "fips", "image", "integration-cluster", "integration-features",
	"lint", "lint-gates", "publish", "soak", "test-clusterproof", "test-tags",
}

// imageFamily is one CI image: the job that builds it, the artifact it
// travels in, the outputs a consumer loads it by, the registry reference
// only the publish job sets, and the stages that run in it.
type imageFamily struct {
	// producer is the job that builds the image and hands it on.
	producer string
	// env is the variable the producer's steps name the image's tag by.
	env      string
	artifact string
	image    string
	id       string
	ref      string
	// lan is the producer output carrying the image's tag in the LAN CI
	// registry (#1593), empty when the image was not pushed there.
	lan string
	// lanOut is the output of the producer's push step (id registry) that
	// carries that tag.
	lanOut string
	stage  *regexp.Regexp
}

var imageFamilies = map[string]imageFamily{
	"toolchain": {
		producer: "toolchain", env: "TOOLCHAIN_IMAGE",
		artifact: "toolchain-image", image: "toolchain_image", id: "toolchain_id", ref: "toolchain_ref",
		lan: "registry_toolchain_tag", lanOut: "toolchain_tag",
		stage: regexp.MustCompile(`scripts/in-toolchain-image\.sh`),
	},
	"it": {
		producer: "integration-image", env: "IT_IMAGE",
		artifact: "it-image", image: "it_image", id: "it_id", ref: "it_ref",
		lan: "registry_it_tag", lanOut: "it_tag",
		stage: regexp.MustCompile(`make integration-test(-features)?\s`),
	},
}

var (
	// producerOutputRef is a read of a build job's or the publish job's
	// output: the job, then the output.
	producerOutputRef = regexp.MustCompile(`needs\.(toolchain|integration-image|publish)\.outputs\.([A-Za-z0-9_-]+)`)
	imageSave         = regexp.MustCompile(`scripts/ci-image\.sh save "\$[A-Za-z_][A-Za-z0-9_]*" "\$RUNNER_TEMP/([a-z-]+)"`)
	imageLoad         = regexp.MustCompile(`scripts/ci-image\.sh load "\$RUNNER_TEMP/([a-z-]+)" "\$([A-Za-z_][A-Za-z0-9_]*)" "\$([A-Za-z_][A-Za-z0-9_]*)"`)
	imagePush         = regexp.MustCompile(`scripts/ci-image\.sh push\s`)
	imageRebuild      = regexp.MustCompile(`docker image inspect|docker (buildx )?build|make (-s )?docker-build|docker-build-(toolchain|it)`)
	// registryAccess is every way a step reaches a registry with a
	// credential: the script's push, which logs in, and the docker CLI's own
	// login, push and pull, and ci-image-cache.sh publish, which writes
	// main's `<hash>-main` tag (#2177: the publish job publishes the integration
	// image under it on a push to main, never on another event).
	registryAccess = regexp.MustCompile(`scripts/ci-image\.sh push\s|scripts/ci-image-cache\.sh publish(\s|$)|docker (login|push|pull)\s|docker/login-action`)
)

const (
	uploadArtifactAction   = "actions/upload-artifact@"
	downloadArtifactAction = "actions/download-artifact@"
)

type digestStep struct {
	Name string            `yaml:"name"`
	ID   string            `yaml:"id"`
	If   string            `yaml:"if"`
	Uses string            `yaml:"uses"`
	Run  string            `yaml:"run"`
	With map[string]string `yaml:"with"`
	Env  map[string]string `yaml:"env"`
	// ContinueOnError is a string: the key takes a boolean or an expression.
	ContinueOnError string `yaml:"continue-on-error"`
}

type digestJob struct {
	If          string            `yaml:"if"`
	Needs       []string          `yaml:"needs"`
	Permissions map[string]string `yaml:"permissions"`
	Outputs     map[string]string `yaml:"outputs"`
	Env         map[string]string `yaml:"env"`
	Steps       []digestStep      `yaml:"steps"`
}

type digestWorkflow struct {
	Env  map[string]string    `yaml:"env"`
	Jobs map[string]digestJob `yaml:"jobs"`
}

// digestProblems returns every way body departs from the properties above,
// and the consumers it found.
func digestProblems(body []byte, floor int) (problems, consumers []string) {
	var wf digestWorkflow
	if err := gocodecyaml.New[digestWorkflow]().Unmarshal(body, &wf); err != nil {
		return []string{"ci.yml is not a workflow this gate can read: " + err.Error()}, nil
	}
	if v := strings.TrimSpace(wf.Env["CI_PUBLISH"]); v != ciPublishExpr {
		problems = append(problems, "ci.yml's CI_PUBLISH is "+strconv.Quote(v)+"; want "+strconv.Quote(ciPublishExpr)+
			": only a push to main logs in to the registry or pushes to it")
	}
	if holdsRegistryToken(wf.Env) {
		problems = append(problems, "ci.yml's workflow env holds the registry token: every step of every event would have it")
	}
	if !cacheClassOK(wf.Env) {
		problems = append(problems, "ci.yml's workflow env sets "+cacheClassVar+" to "+strconv.Quote(wf.Env[cacheClassVar])+cacheClassWhy)
	}
	for _, k := range slices.Sorted(maps.Keys(wf.Env)) {
		if v := wf.Env[k]; lanRegistryVar.MatchString(v) || strings.Contains(v, "secrets.CI_IMAGE_REGISTRY") {
			problems = append(problems, "ci.yml's workflow env "+k+" holds the LAN CI registry: want it in the env "+
				"of the jobs that reach it alone, from "+lanRegistrySecret)
		}
	}
	for _, family := range slices.Sorted(maps.Keys(imageFamilies)) {
		f := imageFamilies[family]
		producer, ok := wf.Jobs[f.producer]
		if !ok {
			problems = append(problems, "ci.yml has no "+f.producer+" job: nothing builds the "+family+" image")
			continue
		}
		problems = append(problems, producerProblems(f.producer, producer, family)...)
	}
	if publisher, ok := wf.Jobs[imagePublisher]; ok {
		problems = append(problems, publisherProblems(publisher)...)
	} else {
		problems = append(problems, "ci.yml has no "+imagePublisher+" job: main publishes no image")
	}

	for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
		job := wf.Jobs[name]
		problems = append(problems, registryProblems(name, job)...)
		if name != imagePublisher && name != handoffProducer && job.Permissions["packages"] == "write" {
			problems = append(problems, name+" sets permissions packages: write: only "+imagePublisher+
				" pushes a package, and "+handoffProducer+" only its merge-group handoff")
		}
		if name == handoffProducer && job.Permissions["packages"] != "write" && slices.ContainsFunc(job.Steps, func(s digestStep) bool {
			_, set := s.Env["CI_IMAGE_HANDOFF"]
			return set
		}) {
			problems = append(problems, name+" hands the image over through the registry without permissions packages: write: "+
				"the merge group's push would fail")
		}
		if producerFamily(name) != "" {
			continue
		}
		read := map[string]bool{}
		for _, v := range job.Env {
			markOutputs(read, v)
		}
		stage := map[string]int{}
		for i, s := range job.Steps {
			markOutputs(read, s.Run)
			for _, v := range s.Env {
				markOutputs(read, v)
			}
			for family, f := range imageFamilies {
				if _, seen := stage[family]; !seen && f.stage.MatchString(s.Run) {
					stage[family] = i
				}
			}
		}
		if len(read) == 0 && len(stage) == 0 {
			continue
		}
		consumers = append(consumers, name)
		problems = append(problems, consumerProblems(name, job, read, stage)...)
	}
	if len(consumers) < floor {
		problems = append(problems, "found "+strconv.Itoa(len(consumers))+" consumers of the CI images"+
			"; want at least "+strconv.Itoa(floor)+": the parse found too little to check")
	}
	return problems, consumers
}

func producerProblems(name string, job digestJob, family string) []string {
	f := imageFamilies[family]
	var problems []string
	saved, uploaded := false, false
	for _, s := range job.Steps {
		for _, m := range imageSave.FindAllStringSubmatch(s.Run, -1) {
			if m[1] == f.artifact {
				saved = true
			}
		}
		if strings.HasPrefix(s.Uses, uploadArtifactAction) {
			art := s.With["name"]
			if s.With["if-no-files-found"] != "error" {
				problems = append(problems, name+"'s upload "+strconv.Quote(art)+
					" does not set if-no-files-found: error: a missing tar would upload nothing and pass")
			}
			if p := s.With["path"]; !strings.HasSuffix(p, "/"+art+"/image.tar") && !(art == handoffArtifact && strings.HasSuffix(p, "/"+art+"/image.*")) {
				problems = append(problems, name+"'s upload "+strconv.Quote(art)+" uploads "+
					strconv.Quote(s.With["path"])+"; want the tar scripts/ci-image.sh save wrote, <dir>/"+art+"/image.tar")
			}
			if art == f.artifact {
				uploaded = true
			}
		}
	}
	problems = append(problems, digestRecordProblems(name, job, family)...)
	if !slices.ContainsFunc(job.Steps, func(s digestStep) bool { return s.ID == lanPushID }) {
		problems = append(problems, name+" has no step with id "+lanPushID+
			": nothing pushes to the LAN CI registry, or its tag outputs read a step that does not exist")
	}
	if want := "${{ steps." + lanPushID + ".outputs." + f.lanOut + " }}"; job.Outputs[f.lan] != want {
		problems = append(problems, name+"'s output "+f.lan+" is "+strconv.Quote(job.Outputs[f.lan])+
			"; want "+want+": its consumers would never pull the "+family+" image")
	}
	for _, out := range []string{f.image, f.id} {
		if !strings.Contains(job.Outputs[out], "steps.") {
			problems = append(problems, name+" has no "+out+" output from a step: a consumer would load by nothing")
		}
	}
	if !saved {
		problems = append(problems, name+" does not save the "+family+" image with "+
			"`scripts/ci-image.sh save \"$"+f.env+"\" \"$RUNNER_TEMP/"+f.artifact+"\"`")
	}
	if !uploaded {
		problems = append(problems, name+" does not upload the artifact "+strconv.Quote(f.artifact)+
			": no consumer could load the "+family+" image")
	}
	return problems
}

// publisherProblems checks the publish job: on a push to main alone, with
// packages: write and the run's own token, it pushes both images and
// outputs each registry reference from a step. Which images it pushes, and
// how it loads them, the consumer and ID hand-off checks decide.
func publisherProblems(job digestJob) []string {
	var problems []string
	if !strings.Contains(job.If, publishJobIf) {
		problems = append(problems, imagePublisher+"'s if: is "+strconv.Quote(job.If)+"; want it to require "+
			publishJobIf+": a pull request's run must never reach the push")
	}
	if job.Permissions["packages"] != "write" {
		problems = append(problems, imagePublisher+" does not set permissions packages: write: its push to GHCR would be refused")
	}
	var pushed bool
	pushedFamily := map[string]bool{}
	for _, s := range job.Steps {
		if imagePush.MatchString(s.Run) {
			pushed = true
			for family, f := range imageFamilies {
				if strings.Contains(s.Run, `scripts/ci-image.sh push "$`+f.env+`"`) {
					pushedFamily[family] = true
				}
			}
			if v := strings.TrimSpace(s.Env["CI_REGISTRY_TOKEN"]); v != registryTokenExpr {
				problems = append(problems, imagePublisher+"'s step "+strconv.Quote(s.Name)+" pushes with CI_REGISTRY_TOKEN "+
					strconv.Quote(v)+"; want "+registryTokenExpr+": the run's own token, never a stored credential")
			}
		}
	}
	if !pushed {
		problems = append(problems, imagePublisher+" does not push with scripts/ci-image.sh push: main publishes no image")
	}
	for _, family := range slices.Sorted(maps.Keys(imageFamilies)) {
		f := imageFamilies[family]
		if !slices.Contains(job.Needs, f.producer) {
			problems = append(problems, imagePublisher+" does not need "+f.producer+": it would push no "+family+" image")
		}
		if pushed && !pushedFamily[family] {
			problems = append(problems, imagePublisher+" never runs scripts/ci-image.sh push \"$"+f.env+"\": main publishes no "+family+" image")
		}
		if !strings.Contains(job.Outputs[f.ref], "steps.") {
			problems = append(problems, imagePublisher+" has no "+f.ref+" output from a step: main's digest goes unrecorded")
		}
	}
	return problems
}

// producerFamily returns the family whose build job name is, or "".
func producerFamily(name string) string {
	for family, f := range imageFamilies {
		if f.producer == name {
			return family
		}
	}
	return ""
}

// digestRecordProblems holds the producer to the #1609 digest records:
// scripts/image-registry.sh pulls from the LAN registry only by the repo
// digest recorded in CI_IMAGE_DIGEST_DIR, so the build step names that
// directory, each image's record, keyed by its content-hash name, is restored
// from the GitHub cache before the build, and saved after it only on a push to
// main and only when the build's own push wrote a new digest.
func digestRecordProblems(name string, job digestJob, family string) []string {
	var problems []string
	build := slices.IndexFunc(job.Steps, func(s digestStep) bool { return s.ID == "build" })
	names := slices.IndexFunc(job.Steps, func(s digestStep) bool { return s.ID == "names" })
	if build < 0 {
		return []string{name + " has no step with id build"}
	}
	if !strings.Contains(job.Steps[build].Env["CI_IMAGE_DIGEST_DIR"], "/ci-image-digests") {
		problems = append(problems, name+"'s build step sets no CI_IMAGE_DIGEST_DIR under <temp>/ci-image-digests: "+
			"no registry pull could find its record")
	}
	if names < 0 || names > build {
		problems = append(problems, name+" has no step with id names before its build step: no record has a name")
	}
	for _, f := range []string{family} {
		record := "${{ steps.names.outputs." + f + "_record }}"
		path := "${{ runner.temp }}/ci-image-digests/" + record
		key := "ci-image-digest-" + record + "-${{ github.run_id }}-${{ github.run_attempt }}"
		if names >= 0 && !strings.Contains(job.Steps[names].Run, f+"_record=") {
			problems = append(problems, name+"'s names step outputs no "+f+"_record")
		}
		if !strings.Contains(job.Steps[build].Run, f+"_recorded=true") {
			problems = append(problems, name+"'s build step outputs no "+f+"_recorded: its record is never saved")
		}
		restored := slices.ContainsFunc(job.Steps[:build], func(s digestStep) bool {
			return strings.HasPrefix(s.Uses, "actions/cache/restore@") && s.With["path"] == path &&
				s.With["key"] == key && s.With["restore-keys"] == "ci-image-digest-"+record+"-"
		})
		if !restored {
			problems = append(problems, name+" restores no "+f+" record before its build: want actions/cache/restore of "+
				path+", key "+key+", restore-keys ci-image-digest-"+record+"-")
		}
		saved := slices.ContainsFunc(job.Steps[build+1:], func(s digestStep) bool {
			return strings.HasPrefix(s.Uses, "actions/cache/save@") && s.With["path"] == path && s.With["key"] == key
		})
		if !saved {
			problems = append(problems, name+" saves no "+f+" record after its build: want actions/cache/save of "+path+", key "+key)
		}
		for _, s := range job.Steps {
			if strings.HasPrefix(s.Uses, "actions/cache/save@") && s.With["path"] == path &&
				(!strings.Contains(s.If, ciPublishTerm) || !strings.Contains(s.If, "steps.build.outputs."+f+"_recorded == 'true'")) {
				problems = append(problems, name+" saves the "+f+" record under if: "+strconv.Quote(s.If)+
					"; want "+ciPublishTerm+" and steps.build.outputs."+f+"_recorded == 'true': only main's own push writes a record")
			}
		}
	}
	return problems
}

// registryProblems names every step of job that logs in, pushes or pulls, or
// holds the registry token, anywhere but the publish job under the publish
// condition (or a build job's LAN push): no consumer reaches a registry, and
// no event but a push to main pushes at all. The one read every event makes is the toolchain lookup
// (toolchainLookup).
func registryProblems(name string, job digestJob) []string {
	var problems []string
	if holdsRegistryToken(job.Env) {
		problems = append(problems, name+"'s job env holds the registry token: every step of every event would have it")
	}
	if !cacheClassOK(job.Env) {
		problems = append(problems, name+"'s job env sets "+cacheClassVar+" to "+strconv.Quote(job.Env[cacheClassVar])+cacheClassWhy)
	}
	problems = append(problems, lanLeakProblems(name, job)...)
	for _, s := range job.Steps {
		if lan, ok := lanRegistryProblems(name, job, s); ok {
			problems = append(problems, lan...)
			continue
		}
		_, handoffSet := s.Env["CI_IMAGE_HANDOFF"]
		if !registryAccess.MatchString(s.Run) && !registryAccess.MatchString(s.Uses) && !holdsRegistryToken(s.Env) && !handoffSet {
			continue
		}
		if toolchainLookup(name, s) {
			continue
		}
		if handoff, ok := registryHandoff(name, s); ok {
			problems = append(problems, handoff...)
			continue
		}
		switch {
		case name != imagePublisher:
			problems = append(problems, name+"'s step "+strconv.Quote(s.Name)+" reaches a registry: only "+imagePublisher+
				" pushes, and a consumer takes the build job's artifact, never a registry image, so every event runs "+
				"the image this commit built")
		case !condHasTerm(s.If, ciPublishTerm):
			problems = append(problems, name+"'s step "+strconv.Quote(s.Name)+" reaches the registry under if: "+
				strconv.Quote(s.If)+"; want "+ciPublishIf+": a pull request never logs in or pushes")
		}
	}
	return problems
}

// Toolchain lookup steps (ci-template v1.85.0, rulings 1894 and 1901): main's
// toolchain image for this CONTENT hash, `<hash>-main` on ghcr.io, is read in
// every event class. preflight resolves its digest once and the toolchain
// job pulls exactly that digest, so a pull request that changes no toolchain
// input runs the image main built from the same inputs and one that changes
// one names another hash and builds. Both steps only read: a step that also
// pushes or logs in (registryAccess) is not a lookup, and every consumer
// still loads its build job's artifact.
const (
	toolchainResolveRun = "scripts/ci-image-cache.sh resolve toolchain"
	toolchainPullRun    = "scripts/ci-image-cache.sh pull"
	toolchainRefExpr    = "${{ needs.preflight.outputs.toolchain_ref }}"
	// #2177: integration-image's lookup of the integration image in the same
	// cache. Its `<hash>-main` tag is keyed by `make -s it-hash`, the
	// content hash of the integration image's inputs, and written only by
	// the publish job's publish on a push to main. The lookup takes no handover
	// (IMAGE_TAR, IMAGE_ID) and no digest (IMAGE_REF): it resolves main's tag
	// itself and pulls by that digest.
	itPullRun = "scripts/ci-image-cache.sh pull it"
	// cacheClassVar is the trust class ci-image-cache.sh pull reads: a
	// merge_group or main job untags an image the daemon holds unless it is
	// main's published build (distrust). An env may set it only to
	// cacheClassExpr, the class of the event; set to `pr` on another event,
	// that job would run, and publish, whatever a pull request's job left on
	// a shared daemon under the tag.
	cacheClassVar  = "CI_CACHE_CLASS"
	cacheClassExpr = "${{ (github.event_name == 'push' || github.event_name == 'schedule') && 'main' || github.event_name == 'merge_group' && 'mq' || 'pr' }}"
	cacheClassWhy  = "; want it unset or " + cacheClassExpr + ": ci-image-cache.sh pull takes the trust class from the event, so a merge_group or main run never uses an image a pull request's job left on the daemon"
)

// toolchainLookup reports whether step s of job name is one of the two
// toolchain lookup steps: preflight's resolve, or the toolchain job's pull of the
// digest preflight resolved.
func toolchainLookup(name string, s digestStep) bool {
	if registryAccess.MatchString(s.Run) || registryAccess.MatchString(s.Uses) || imagePush.MatchString(s.Run) {
		return false
	}
	if !cacheClassOK(s.Env) {
		return false
	}
	switch name {
	case "preflight":
		return strings.Contains(s.Run, toolchainResolveRun) && !strings.Contains(s.Run, toolchainPullRun)
	case imageFamilies["toolchain"].producer:
		if baseCacheLookup(s) {
			return true
		}
		return strings.Contains(s.Run, toolchainPullRun) && !strings.Contains(s.Run, itPullRun) &&
			strings.TrimSpace(s.Env["IMAGE_REF"]) == toolchainRefExpr
	case imageFamilies["it"].producer:
		if baseCacheLookup(s) {
			return true
		}
		return itLookup(s)
	}
	return false
}

// The toolchain and integration-image build steps (#2192: docker-build's two
// halves) read the ghcr.io BuildKit cache of the devcontainer's
// tree-independent stages (scripts/ci-base-cache.sh), which only
// toolchain-image.yml writes, on main. Each step logs in to a docker
// config of its own and unsets the token before any make target runs, so the
// build reads the cache and never holds the credential.
const (
	baseCacheLoginRun   = "scripts/ci-base-cache.sh login"
	baseCachePublishRun = "scripts/ci-base-cache.sh publish"
	baseCacheUnset      = "unset GHCR_TOKEN"
	baseCacheMake       = "make docker-build"
)

// baseCacheLookup reports whether s is a toolchain or integration-image build
// step reading the base stages' cache: GHCR_TOKEN is the run's token and its
// only credential, the step logs in through ci-base-cache.sh login, never publishes, and
// unsets the token after the login and before its first make docker-build.
func baseCacheLookup(s digestStep) bool {
	if s.Uses != "" || strings.Contains(s.Run, baseCachePublishRun) || imagePush.MatchString(s.Run) ||
		strings.TrimSpace(s.Env["GHCR_TOKEN"]) != registryTokenExpr {
		return false
	}
	for k, v := range s.Env {
		if k != "GHCR_TOKEN" && strings.Contains(v, "secrets.") {
			return false
		}
	}
	login := strings.Index(s.Run, baseCacheLoginRun)
	unset := strings.Index(s.Run, baseCacheUnset)
	build := strings.Index(s.Run, baseCacheMake)
	return login >= 0 && unset > login && build > unset
}

// itLookup reports whether s is integration-image's lookup of the integration
// image (#2177): `ci-image-cache.sh pull it` alone, with no handover or digest
// in its env, so it reads main's `<hash>-main` tag and nothing else.
func itLookup(s digestStep) bool {
	if s.Uses != "" || !strings.Contains(s.Run, itPullRun) {
		return false
	}
	for _, k := range []string{"IMAGE_REF", "IMAGE_TAR", "IMAGE_ID"} {
		if _, ok := s.Env[k]; ok {
			return false
		}
	}
	return true
}

// cacheClassOK reports whether env leaves ci-image-cache.sh's trust class to
// the event: CI_CACHE_CLASS unset, or set to the event's class alone.
func cacheClassOK(env map[string]string) bool {
	v, ok := env[cacheClassVar]
	return !ok || strings.TrimSpace(v) == cacheClassExpr
}

// The LAN CI registry hand-off (#1593, rulings 682/687). On a self-hosted
// runner with the repository secret CI_IMAGE_REGISTRY set, the producer pushes
// each image there, credential-free, and a consumer pulls it, checks it
// against the producer's image ID and falls back to the artifact when the
// pull or the check fails. Every event therefore still runs the image this
// commit built, which is what the GHCR rules above guard. The address is a
// secret, which the runner masks in every log line; a repository variable is
// not masked, and a run: script that interpolates it with ${{ }} is printed
// expanded, so the address reaches a step only through the job's env
// (CI_REGISTRY, which the steps' if: conditions read) and a script only as
// "$CI_REGISTRY". The address is never written down.
const (
	lanRegistryEnv    = "CI_REGISTRY"
	lanRegistrySecret = "${{ secrets.CI_IMAGE_REGISTRY }}"
	lanRegistryCond   = "env.CI_REGISTRY != ''"
	lanSelfHosted     = "runner.environment != 'github-hosted'"
	lanPushID         = "registry"
	lanPushTag        = "${{ github.run_id }}-${{ github.run_attempt }}"
	// lanTimeout bounds every LAN docker push and pull (#1609): a registry
	// that accepts the connection and stalls is cut off after
	// CI_IMAGE_REGISTRY_TIMEOUT seconds, the default scripts/image-registry.sh
	// uses, and the expiry is a miss like any other failure.
	// Every LAN step sources scripts/image-registry.sh: a transfer that
	// times out leaves the job's outage marker (ci_registry_outage) and every
	// later one in the job skips at once (ci_registry_skip), so a stalled
	// registry costs one bound per job, not one per image.
	lanTimeout = `timeout -k 10 "${CI_IMAGE_REGISTRY_TIMEOUT:-300}" `
	// lanPushFunc is the push function every build job's push step defines
	// (lanPushRunFor): it records the family's tag output on success alone;
	// a refused or stalled push is a warning, so its consumers take the
	// artifact.
	lanPushFunc = `. scripts/image-registry.sh
lan_push() {
  ref="$CI_REGISTRY/go-qrdb/$2:$TAG"
  if ! ci_registry_skip "$CI_REGISTRY" "${ref#"$CI_REGISTRY"/}" &&
     docker tag "$1" "$ref" >/dev/null 2>&1 && ` + lanTimeout + `docker push -q "$ref" >/dev/null 2>&1; then
    echo "$3=$TAG" >> "$GITHUB_OUTPUT"
  else
    ci_registry_outage "$CI_REGISTRY" "$?"
    echo "::warning::the push of $2 to the LAN CI registry failed; its consumers take the artifact"
  fi
  docker rmi "$ref" >/dev/null 2>&1 || true
}`
	lanPullRun = `if ! ci_registry_skip "$CI_REGISTRY" "${REF#"$CI_REGISTRY"/}" &&
   ` + lanTimeout + `docker pull -q "$REF" >/dev/null 2>&1 &&
   [ "$(docker image inspect -f '{{.Id}}' "$REF" 2>/dev/null)" = "$ID" ] &&
   docker tag "$ID" "$IMAGE" >/dev/null 2>&1; then
  echo "pulled=true" >> "$GITHUB_OUTPUT"
else
  ci_registry_outage "$CI_REGISTRY" "$?"
  echo "::warning::the pull of $IMAGE from the LAN CI registry failed; loading it from the artifact"
fi
docker rmi "$REF" >/dev/null 2>&1 || true`
	// lanLoadGuard skips the artifact load when the pull took the image.
	lanLoadGuard = `[ "$PULLED" = true ] || scripts/ci-image.sh load "$RUNNER_TEMP/`
)

// lanLogin is a step reaching for a credential: the LAN CI registry takes none.
var lanLogin = regexp.MustCompile(`docker login|scripts/ci-image\.sh push|docker/login-action`)

// lanRegistryVar is the registry read from a repository variable, which the
// runner does not mask.
var lanRegistryVar = regexp.MustCompile(`\bvars\.CI_IMAGE_REGISTRY\b`)

// lanInterpolated is the registry interpolated with ${{ }}: in a run: script
// the Run log prints it expanded.
var lanInterpolated = regexp.MustCompile(`\$\{\{[^}]*\b(secrets\.CI_IMAGE_REGISTRY|vars\.CI_IMAGE_REGISTRY|env\.CI_REGISTRY)\b`)

// lanPullRunFor is the canonical pull step script of family f.
func lanPullRunFor(f imageFamily) string {
	return ". scripts/image-registry.sh\n" + `REF="$CI_REGISTRY/go-qrdb/` + f.artifact + `:$TAG"` + "\n" + lanPullRun
}

// lanPushRunFor is the canonical LAN push step of f's build job.
func lanPushRunFor(f imageFamily) string {
	return lanPushFunc + "\nlan_push \"$" + f.env + "\" " + f.artifact + " " + f.lanOut
}

// producerOut is the expression a consumer reads f's build job's output o by.
func producerOut(f imageFamily, o string) string {
	return "${{ needs." + f.producer + ".outputs." + o + " }}"
}

// lanPullFamily returns the family whose registry tag output the step binds
// to TAG, or "".
func lanPullFamily(s digestStep) string {
	for family, f := range imageFamilies {
		if s.Env["TAG"] == producerOut(f, f.lan) {
			return family
		}
	}
	return ""
}

// lanLeakProblems names every place job lets the registry address reach a
// log: a value read from the unmasked variable, a run: script interpolating
// it, or a job output carrying it.
func lanLeakProblems(name string, job digestJob) []string {
	var problems []string
	viaVar := func(where, v string) {
		if lanRegistryVar.MatchString(v) {
			problems = append(problems, where+" reads vars.CI_IMAGE_REGISTRY: a repository variable is not masked; "+
				"want "+lanRegistrySecret+" in the job's env")
		}
	}
	for _, k := range slices.Sorted(maps.Keys(job.Env)) {
		viaVar(name+"'s job env "+k, job.Env[k])
	}
	for _, k := range slices.Sorted(maps.Keys(job.Outputs)) {
		if v := job.Outputs[k]; strings.Contains(v, "CI_IMAGE_REGISTRY") || strings.Contains(v, lanRegistryEnv) {
			problems = append(problems, name+"'s output "+k+" names the registry: a masked value crosses no job")
		}
	}
	for _, s := range job.Steps {
		where := name + "'s step " + strconv.Quote(s.Name)
		if m := lanInterpolated.FindString(s.Run); m != "" {
			problems = append(problems, where+" interpolates the registry with "+strconv.Quote(m)+
				" in its run: script, which the Run log prints expanded; want \"$"+lanRegistryEnv+"\"")
		}
		viaVar(where+"'s if:", s.If)
		viaVar(where+"'s run:", s.Run)
		for _, k := range slices.Sorted(maps.Keys(s.Env)) {
			viaVar(where+"'s env "+k, s.Env[k])
		}
		for _, k := range slices.Sorted(maps.Keys(s.With)) {
			viaVar(where+"'s with "+k, s.With[k])
		}
	}
	return problems
}

// lanRegistryProblems checks a step that reaches the LAN CI registry: the
// producer's push (id registry) or a consumer's pull (a run naming $CI_REGISTRY).
// ok is false for any other step, which the GHCR rules check instead.
func lanRegistryProblems(name string, job digestJob, s digestStep) (problems []string, ok bool) {
	built := producerFamily(name)
	isPush := built != "" && s.ID == lanPushID
	if !isPush && !strings.Contains(s.Run, "$"+lanRegistryEnv) {
		return nil, false
	}
	where := name + "'s step " + strconv.Quote(s.Name)
	if holdsRegistryToken(s.Env) || lanLogin.MatchString(s.Run) || lanLogin.MatchString(s.Uses) {
		problems = append(problems, where+" takes a credential to the LAN CI registry, which needs none")
	}
	if v := job.Env[lanRegistryEnv]; v != lanRegistrySecret {
		problems = append(problems, name+" reaches the LAN CI registry with job env "+lanRegistryEnv+" "+strconv.Quote(v)+
			"; want "+lanRegistrySecret+": a secret is masked in every log line, and the steps' if: reads the job's env")
	}
	if !condHasTerm(s.If, lanRegistryCond) {
		problems = append(problems, where+" reaches the LAN CI registry under if: "+strconv.Quote(s.If)+
			"; want "+lanRegistryCond+" among its && terms: an unset secret keeps the artifact path alone")
	}
	if isPush {
		if !condHasTerm(s.If, lanSelfHosted) {
			problems = append(problems, where+" pushes to the LAN CI registry without "+lanSelfHosted+
				": a GitHub-hosted runner cannot reach it")
		}
		problems = append(problems, lanScriptProblems(where, s.Run, false)...)
		if strings.TrimSpace(s.Run) != lanPushRunFor(imageFamilies[built]) {
			problems = append(problems, where+" runs "+strconv.Quote(firstLine(s.Run))+"; want the canonical push of the "+
				built+" image, which records its tag output on success alone and warns, never fails, on a refused push")
		}
		if s.Env["TAG"] != lanPushTag {
			problems = append(problems, where+" pushes with TAG "+strconv.Quote(s.Env["TAG"])+"; want "+lanPushTag)
		}
		return problems, true
	}
	if built != "" {
		return append(problems, where+" reaches the LAN CI registry outside the push step (id "+lanPushID+")"), true
	}
	family := lanPullFamily(s)
	if family == "" {
		return append(problems, where+" pulls with TAG "+strconv.Quote(s.Env["TAG"])+
			"; want the producer's registry_*_tag output"), true
	}
	f := imageFamilies[family]
	if s.ID != "pull_"+family {
		problems = append(problems, where+" has id "+strconv.Quote(s.ID)+"; want pull_"+family+
			", the id its download and load read")
	}
	if term := producerOutTerm(f, f.lan); !condHasTerm(s.If, term) {
		problems = append(problems, where+" pulls under if: "+strconv.Quote(s.If)+"; want "+term+
			" among its && terms: an image the producer did not push cannot be pulled")
	}
	problems = append(problems, lanScriptProblems(where, s.Run, true)...)
	if strings.TrimSpace(s.Run) != lanPullRunFor(f) {
		problems = append(problems, where+" runs "+strconv.Quote(firstLine(s.Run))+
			"; want the canonical pull, which checks the image against "+f.producer+"'s ID and falls back to the artifact")
	}
	if s.Env["IMAGE"] != producerOut(f, f.image) || s.Env["ID"] != producerOut(f, f.id) {
		problems = append(problems, where+" pulls "+f.artifact+" with IMAGE "+strconv.Quote(s.Env["IMAGE"])+
			" and ID "+strconv.Quote(s.Env["ID"])+"; want "+producerOut(f, f.image)+" and "+producerOut(f, f.id)+
			": the pull must prove it took the image "+f.producer+" built")
	}
	return problems, true
}

// lanDockerCmd is one registry docker command of a script, up to its && ,
// || or ; (#1595).
var lanDockerCmd = regexp.MustCompile(`docker (pull|push|tag|rmi)\s[^&|;]*`)

// lanTransfer is a registry docker pull or push with whatever precedes it on
// its line (#1609): each must be bounded by lanTimeout.
var lanTransfer = regexp.MustCompile(`(?m)^.*?docker (pull|push)\s`)

// lanScriptProblems names every way a registry script lets a rejected image
// move a tag or prints the registry's error output (#1595). A runner's docker
// daemon may be shared, so a pull checks the pulled "$REF" against "$ID"
// before any docker tag and then tags the verified "$ID", never "$REF": a
// rejected pull leaves "$IMAGE" where it was. docker's stderr names the
// registry address, which the runner masks only as a whole secret, so every
// registry docker pull, push, tag and rmi discards it.
func lanScriptProblems(where, run string, pull bool) (problems []string) {
	if pull {
		inspect := strings.Index(run, `docker image inspect -f '{{.Id}}' "$REF"`)
		tag := strings.Index(run, "docker tag ")
		switch {
		case inspect < 0:
			problems = append(problems, where+` never checks the pulled "$REF" against "$ID"`)
		case tag >= 0 && tag < inspect:
			problems = append(problems, where+` tags before it checks the pulled "$REF" against "$ID": a rejected pull moves the tag`)
		}
		if !strings.Contains(run, `docker tag "$ID" "$IMAGE"`) || strings.Contains(run, `docker tag "$REF"`) {
			problems = append(problems, where+` tags something other than the verified "$ID": want docker tag "$ID" "$IMAGE"`)
		}
	}
	for _, cmd := range lanDockerCmd.FindAllString(run, -1) {
		if !strings.Contains(cmd, "2>") {
			problems = append(problems, where+" runs "+strconv.Quote(strings.TrimSpace(cmd))+
				" without discarding its stderr, which names the registry address")
		}
	}
	for _, m := range lanTransfer.FindAllStringSubmatch(run, -1) {
		if !strings.HasSuffix(m[0], lanTimeout+"docker "+m[1]+" ") {
			problems = append(problems, where+" runs docker "+m[1]+" without "+strconv.Quote(strings.TrimSpace(lanTimeout))+
				": a stalled registry hangs the job instead of falling back to the artifact")
		}
	}
	return problems
}

// producerOutTerm is the condition that f's build job's output o is set.
func producerOutTerm(f imageFamily, o string) string {
	return "needs." + f.producer + ".outputs." + o + " != ''"
}

// lanDownloadProblems checks the artifact download s of a family job pulls
// with the step pull: it must run exactly when the pull did not succeed, so
// its if: requires the pull's output not true and narrows by nothing the
// pull's own if: does not also require.
func lanDownloadProblems(name string, s, pull digestStep, f imageFamily, retry string) []string {
	where := name + "'s download of " + strconv.Quote(f.artifact)
	want := "steps." + pull.ID + ".outputs.pulled != 'true'"
	terms, ok := condTerms(s.If)
	if !ok || !slices.Contains(terms, want) {
		return []string{where + " runs under if: " + strconv.Quote(s.If) + "; want " + want +
			" among its && terms: the artifact is the fallback for exactly a pull that did not succeed"}
	}
	pullTerms, _ := condTerms(pull.If)
	var problems []string
	for _, t := range terms {
		if t == want || (retry != "" && t == retry) {
			continue
		}
		if t == lanRegistryCond || t == producerOutTerm(f, f.lan) || !slices.Contains(pullTerms, t) {
			problems = append(problems, where+" also requires "+strconv.Quote(t)+
				", which a skipped or failed pull does not imply: the job would load no image")
		}
	}
	return problems
}

// retryTerm is the && term that runs the second attempt of an image
// download: exactly when its first attempt, step id, failed (#1593: one
// self-hosted leg lost its artifact download while five others took it).
func retryTerm(id string) string { return "steps." + id + ".outcome == 'failure'" }

// isDownloadRetry reports whether s is the second attempt of the artifact
// download prev: the same artifact, run on prev's failure.
func isDownloadRetry(prev, s digestStep) bool {
	if prev.ID == "" || !strings.HasPrefix(prev.Uses, downloadArtifactAction) ||
		!strings.HasPrefix(s.Uses, downloadArtifactAction) || s.With["name"] != prev.With["name"] {
		return false
	}
	terms, _ := condTerms(s.If)
	return slices.Contains(terms, retryTerm(prev.ID))
}

// downloadRetryProblems checks that the image download steps[i] is a first
// attempt that tolerates its failure (an id, continue-on-error: true) and is
// followed by exactly one retry: the same action and inputs, under the first
// attempt's condition plus its failure, failing the job if it fails too.
func downloadRetryProblems(name string, steps []digestStep, i int) []string {
	s := steps[i]
	where := name + "'s download of " + strconv.Quote(s.With["name"])
	const why = ": one failed artifact download would fail the job (#1593)"
	if s.ID == "" || strings.TrimSpace(s.ContinueOnError) != "true" {
		return []string{where + " has no id or no continue-on-error: true" + why}
	}
	if i+1 >= len(steps) || !isDownloadRetry(s, steps[i+1]) {
		return []string{where + " is not followed by a retry of it under " + strconv.Quote(retryTerm(s.ID)) + why}
	}
	r := steps[i+1]
	var problems []string
	if r.Uses != s.Uses || !maps.Equal(r.With, s.With) {
		problems = append(problems, where+"'s retry runs "+strconv.Quote(r.Uses)+" with other inputs; "+
			"want the first attempt's pinned action, name and path")
	}
	if strings.TrimSpace(r.ContinueOnError) != "" {
		problems = append(problems, where+"'s retry sets continue-on-error: a second failure must fail the job")
	}
	first, _ := condTerms(s.If)
	got, _ := condTerms(r.If)
	want := append(slices.Clone(first), retryTerm(s.ID))
	slices.Sort(want)
	got = slices.Clone(got)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		problems = append(problems, where+"'s retry runs under if: "+strconv.Quote(r.If)+"; want the && terms "+
			strconv.Quote(strings.Join(want, " && "))+": the first attempt's condition and its failure")
	}
	return problems
}

// familyOf returns the image family whose output out is, and whether out is
// the family's image, its ID or its registry reference.
func familyOf(out string) (family, kind string, ok bool) {
	for name, f := range imageFamilies {
		switch out {
		case f.image:
			return name, "image", true
		case f.id:
			return name, "id", true
		case f.ref:
			return name, "ref", true
		case f.lan:
			return name, "lan", true
		}
	}
	return "", "", false
}

// isImageArtifact reports whether name is the artifact of an image family.
func isImageArtifact(name string) bool {
	for _, f := range imageFamilies {
		if f.artifact == name {
			return true
		}
	}
	return false
}

// boundOutput returns the image output the variable v is bound to in the
// step's env, or else the job's, and "" when it is bound to anything else,
// an image output of the other family's build job included.
func boundOutput(job digestJob, s digestStep, v string) string {
	val, ok := s.Env[v]
	if !ok {
		val = job.Env[v]
	}
	m := producerOutputRef.FindStringSubmatch(val)
	if m == nil || strings.TrimSpace(val) != "${{ needs."+m[1]+".outputs."+m[2]+" }}" {
		return ""
	}
	if family, _, ok := familyOf(m[2]); !ok || imageFamilies[family].producer != m[1] {
		return ""
	}
	return m[2]
}

func consumerProblems(name string, job digestJob, read map[string]bool, stage map[string]int) []string {
	var problems []string
	families := map[string]bool{}
	for _, key := range slices.Sorted(maps.Keys(read)) {
		from, out, _ := strings.Cut(key, ".outputs.")
		family, kind, ok := familyOf(out)
		switch {
		case ok && kind == "ref":
			problems = append(problems, name+" reads "+key+
				": a registry reference exists on main alone; a consumer loads the artifact on every event")
		case !ok || from == imagePublisher:
			problems = append(problems, name+" reads "+key+
				"; want only the image tags and IDs it loads by, from the job that built the image")
		case imageFamilies[family].producer != from:
			problems = append(problems, name+" reads "+key+": the "+family+" image comes from "+
				imageFamilies[family].producer+" alone")
		default:
			families[family] = true
		}
	}
	for family := range stage {
		families[family] = true
	}
	for _, family := range slices.Sorted(maps.Keys(families)) {
		if p := imageFamilies[family].producer; !slices.Contains(job.Needs, p) {
			problems = append(problems, name+" runs or reads the "+family+" image but does not need "+p+
				": its outputs would be empty and its artifact not yet uploaded")
		}
	}
	pulls := map[string]digestStep{}
	for _, s := range job.Steps {
		if family := lanPullFamily(s); family != "" && strings.Contains(s.Run, "$"+lanRegistryEnv) {
			pulls[family] = s
		}
	}
	downloaded, loaded := map[string]int{}, map[string]int{}
	for i, s := range job.Steps {
		family := lanPullFamily(s)
		isPull := family != "" && strings.TrimSpace(s.Run) == lanPullRunFor(imageFamilies[family])
		if imageRebuild.MatchString(s.Run) && !isPull {
			problems = append(problems, name+"'s step "+strconv.Quote(s.Name)+" builds or probes for an image (\""+
				firstLine(s.Run)+"\"): a consumer loads the image its build job built, never its own")
		}
		if art := s.With["name"]; strings.HasPrefix(s.Uses, downloadArtifactAction) && isImageArtifact(art) {
			if want := "${{ runner.temp }}/" + art; strings.TrimSpace(s.With["path"]) != want {
				problems = append(problems, name+" downloads "+strconv.Quote(art)+" to "+strconv.Quote(s.With["path"])+
					"; want "+strconv.Quote(want)+", the directory its load reads")
			}
			if _, seen := downloaded[art]; !seen {
				downloaded[art] = i
			}
			retry := ""
			if i > 0 && isDownloadRetry(job.Steps[i-1], s) {
				// The second attempt: checked with its first attempt.
				retry = retryTerm(job.Steps[i-1].ID)
			} else {
				problems = append(problems, downloadRetryProblems(name, job.Steps, i)...)
			}
			for fam, f := range imageFamilies {
				if pull, ok := pulls[fam]; ok && f.artifact == art {
					problems = append(problems, lanDownloadProblems(name, s, pull, f, retry)...)
				}
			}
		}
		for _, m := range imageLoad.FindAllStringSubmatch(s.Run, -1) {
			problems = append(problems, loadProblems(name, job, s, i, m, downloaded, loaded, pulls)...)
		}
		if imageFamilies["it"].stage.MatchString(s.Run) && !strings.Contains(s.Run, "IT_PREBUILT=1") {
			problems = append(problems, name+"'s step "+strconv.Quote(s.Name)+" runs the integration stage without "+
				"IT_PREBUILT=1: make would build the image rather than run the one it loaded")
		}
	}
	for _, family := range slices.Sorted(maps.Keys(families)) {
		at, staged := stage[family]
		if !staged {
			at = len(job.Steps)
		}
		if i, ok := loaded[family]; !ok || i > at {
			problems = append(problems, name+" has no `scripts/ci-image.sh load` of the "+family+" image before its first "+
				family+" stage: it would run an image it never took from "+imageFamilies[family].producer)
		}
	}
	return problems
}

// loadProblems checks one `scripts/ci-image.sh load <dir> "$IMAGE" "$ID"`
// match m at step i: both variables bound to one family's outputs, the
// directory that family's artifact, downloaded in an earlier step.
func loadProblems(name string, job digestJob, s digestStep, i int, m []string,
	downloaded, loaded map[string]int, pulls map[string]digestStep) []string {
	where := name + "'s step " + strconv.Quote(s.Name)
	imageOut, idOut := boundOutput(job, s, m[2]), boundOutput(job, s, m[3])
	family, kind, ok := familyOf(imageOut)
	if !ok || kind != "image" {
		return []string{where + " loads $" + m[2] + ", which is not bound to an image output of the job that built it"}
	}
	f := imageFamilies[family]
	var problems []string
	if idOut != f.id {
		problems = append(problems, where+" checks the "+family+" image against $"+m[3]+" ("+strconv.Quote(idOut)+
			"); want "+f.producer+".outputs."+f.id+": the load would not prove which image it ran")
	}
	if m[1] != f.artifact {
		problems = append(problems, where+" loads the "+family+" image from $RUNNER_TEMP/"+m[1]+
			"; want $RUNNER_TEMP/"+f.artifact+", where its artifact downloads")
	}
	if d, ok := downloaded[f.artifact]; !ok || d > i {
		problems = append(problems, where+" loads the "+family+" image before any download of the artifact "+
			strconv.Quote(f.artifact))
	}
	if pull, ok := pulls[family]; ok {
		want := "${{ steps." + pull.ID + ".outputs.pulled }}"
		if v, bound := s.Env["PULLED"]; !bound || strings.TrimSpace(v) != want {
			problems = append(problems, where+" binds PULLED to "+strconv.Quote(v)+"; want "+want+
				": after a pull the artifact is not downloaded, and the load would fail")
		}
		if !strings.Contains(s.Run, lanLoadGuard+f.artifact+`"`) {
			problems = append(problems, where+" loads the "+family+" artifact without `"+lanLoadGuard+f.artifact+
				"\"`: after a pull it would load an artifact never downloaded")
		}
	}
	if _, seen := loaded[family]; !seen && len(problems) == 0 {
		loaded[family] = i
	}
	return problems
}

// condHasTerm reports whether the step condition cond requires term: term
// is the whole condition or one operand of a top-level &&, and nothing in it
// can turn the condition true without term.
func condHasTerm(cond, term string) bool {
	terms, ok := condTerms(cond)
	return ok && slices.Contains(terms, term)
}

// condTerms splits the step condition cond into its top-level && operands.
// ok is false when anything in it (|| or a negated group) could turn it true
// without one of them.
func condTerms(cond string) (terms []string, ok bool) {
	c := strings.TrimSpace(cond)
	c = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(c, "${{"), "}}"))
	if strings.Contains(c, "||") || strings.Contains(c, "!(") {
		return nil, false
	}
	if c == "" {
		return nil, true
	}
	for _, part := range strings.Split(c, "&&") {
		terms = append(terms, strings.TrimSpace(part))
	}
	return terms, true
}

// holdsRegistryToken reports whether env carries the registry credential.
func holdsRegistryToken(env map[string]string) bool {
	if _, ok := env["CI_REGISTRY_TOKEN"]; ok {
		return true
	}
	for _, v := range env {
		if strings.Contains(v, "secrets.GITHUB_TOKEN") {
			return true
		}
	}
	return false
}

// #2375: in the merge group the 8 GiB integration image stalled its
// artifact upload and evicted the PR. There, and only there, the producer's
// save pushes it to a run-scoped `<hash>-mq-<run>-<attempt>` tag and the
// consumers' load pulls that digest and checks it against it_id. The
// artifact still carries the reference and the ID; every other event
// still moves the tar. The token reaches only those two scripts, and only
// under the merge-group expression.
const (
	handoffProducer = "integration-image"
	handoffArtifact = "it-image"
	handoffTokenIf  = "${{ github.event_name == 'merge_group' && secrets.GITHUB_TOKEN || '' }}"
	handoffModeIf   = "${{ github.event_name == 'merge_group' && 'registry' || 'artifact' }}"
)

// registryHandoff reports whether s is the #2375 handoff: the producer's
// save of the integration image or a consumer's load of it. ok is false
// when s is neither, so the caller's rules apply. When ok, problems lists
// how the step strays from the merge-group-only form.
func registryHandoff(name string, s digestStep) (problems []string, ok bool) {
	save, load := false, false
	for _, m := range imageSave.FindAllStringSubmatch(s.Run, -1) {
		save = save || m[1] == handoffArtifact
	}
	for _, m := range imageLoad.FindAllStringSubmatch(s.Run, -1) {
		load = load || m[1] == handoffArtifact
	}
	switch {
	case save && name == handoffProducer:
		if s.Env["CI_IMAGE_HANDOFF"] != handoffModeIf {
			problems = append(problems, name+"'s step "+strconv.Quote(s.Name)+" sets CI_IMAGE_HANDOFF to "+
				strconv.Quote(s.Env["CI_IMAGE_HANDOFF"])+"; want "+handoffModeIf+": only the merge group pushes the image")
		}
	case load && name != handoffProducer && name != imagePublisher:
		if _, set := s.Env["CI_IMAGE_HANDOFF"]; set {
			problems = append(problems, name+"'s step "+strconv.Quote(s.Name)+
				" sets CI_IMAGE_HANDOFF: the load follows the reference the artifact carries")
		}
	default:
		return nil, false
	}
	if strings.Contains(s.Run, "docker ") || strings.Contains(s.Run, "${{") {
		problems = append(problems, name+"'s step "+strconv.Quote(s.Name)+
			" runs more than scripts/ci-image.sh: the registry is reached only through its handoff")
	}
	for k, v := range s.Env {
		if (k == "CI_REGISTRY_TOKEN" || strings.Contains(v, "secrets.")) && v != handoffTokenIf {
			problems = append(problems, name+"'s step "+strconv.Quote(s.Name)+" sets "+k+" to "+strconv.Quote(v)+
				"; want "+handoffTokenIf+": no other event holds the token")
		}
	}
	return problems, true
}

func markOutputs(read map[string]bool, s string) {
	for _, m := range producerOutputRef.FindAllStringSubmatch(s, -1) {
		read[m[1]+".outputs."+m[2]] = true
	}
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

func readCIWorkflowBytes(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatalf("read ci.yml: %v", err)
	}
	return b
}

func TestCIImageDigest_EveryConsumerLoadsTheArtifact(t *testing.T) {
	problems, consumers := digestProblems(readCIWorkflowBytes(t), digestConsumerFloor)
	for _, p := range problems {
		t.Error(p)
	}
	for _, name := range digestConsumersWant {
		if !slices.Contains(consumers, name) {
			t.Errorf("%s is not a consumer of the CI images: the parse stopped seeing it, or it no longer loads one",
				name)
		}
	}
	t.Logf("consumers: %v", consumers)
}

// TestCIImageDigest_RevertedConsumerFails reverts one consumer of the real
// ci.yml, in memory, to the probe-and-rebuild form a self-hosted runner
// allowed, and requires the gate to name it.
func TestCIImageDigest_RevertedConsumerFails(t *testing.T) {
	body := string(readCIWorkflowBytes(t))
	const load = `scripts/ci-image.sh load "$RUNNER_TEMP/toolchain-image" "$IMAGE" "$ID"`
	const revert = `docker image inspect "$IMAGE" >/dev/null 2>&1 || make docker-build-toolchain TOOLCHAIN_IMAGE="$IMAGE"`
	if !strings.Contains(body, load) {
		t.Fatalf("ci.yml has no %q to revert: the case tests nothing", load)
	}
	problems, _ := digestProblems([]byte(strings.Replace(body, load, revert, 1)), digestConsumerFloor)
	if len(problems) == 0 {
		t.Fatal("a consumer reverted to `docker image inspect || make docker-build-toolchain` passed the gate")
	}
	t.Logf("the reverted consumer: %s", strings.Join(problems, "; "))
}

var digestFixture = `env:
  CI_PUBLISH: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}
jobs:
  toolchain:
    runs-on: ubuntu-latest
    needs: [preflight]
    permissions:
      contents: read
      packages: read
    outputs:
      toolchain_image: ${{ steps.build.outputs.toolchain_image }}
      toolchain_id: ${{ steps.save.outputs.toolchain_id }}
      registry_toolchain_tag: ${{ steps.registry.outputs.toolchain_tag }}
    env:
      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}
    steps:
      - name: Name the toolchain image
        id: names
        run: |
          t=$(make -s toolchain-image)
          echo "toolchain_record=${t//:/_}" >> "$GITHUB_OUTPUT"
      - name: Restore the toolchain record
        uses: actions/cache/restore@0000000000000000000000000000000000000000 # v0
        with:
          path: ${{ runner.temp }}/ci-image-digests/${{ steps.names.outputs.toolchain_record }}
          key: ci-image-digest-${{ steps.names.outputs.toolchain_record }}-${{ github.run_id }}-${{ github.run_attempt }}
          restore-keys: ci-image-digest-${{ steps.names.outputs.toolchain_record }}-
      - name: Pull main's toolchain image
        id: tcache
        env:
          GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}
          IMAGE_REF: ${{ needs.preflight.outputs.toolchain_ref }}
        run: scripts/ci-image-cache.sh pull
      - name: Build the toolchain image
        id: build
        env:
          CI_IMAGE_DIGEST_DIR: ${{ format('{0}/ci-image-digests', runner.temp) }}
        run: |
          make docker-build-toolchain
          echo "toolchain_recorded=true" >> "$GITHUB_OUTPUT"
      - name: Save the toolchain record
        if: ${{ env.CI_PUBLISH == 'true' && steps.build.outputs.toolchain_recorded == 'true' }}
        uses: actions/cache/save@0000000000000000000000000000000000000000 # v0
        with:
          path: ${{ runner.temp }}/ci-image-digests/${{ steps.names.outputs.toolchain_record }}
          key: ci-image-digest-${{ steps.names.outputs.toolchain_record }}-${{ github.run_id }}-${{ github.run_attempt }}
      - name: Save the toolchain image
        id: save
        run: |
          id=$(scripts/ci-image.sh save "$TOOLCHAIN_IMAGE" "$RUNNER_TEMP/toolchain-image")
      - name: Upload the toolchain image
        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        with:
          name: toolchain-image
          path: ${{ runner.temp }}/toolchain-image/image.tar
          retention-days: 1
          if-no-files-found: error
      - name: Push the toolchain image to the LAN CI registry
        id: registry
        if: ${{ env.CI_REGISTRY != '' && runner.environment != 'github-hosted' }}
        env:
          TAG: ${{ github.run_id }}-${{ github.run_attempt }}
          TOOLCHAIN_IMAGE: ${{ steps.build.outputs.toolchain_image }}
        run: |
` + indentRun(lanPushRunFor(imageFamilies["toolchain"])) + `
  integration-image:
    runs-on: ubuntu-latest
    needs: [preflight]
    permissions:
      contents: read
      packages: write
    outputs:
      it_image: ${{ steps.build.outputs.it_image }}
      it_id: ${{ steps.save.outputs.it_id }}
      registry_it_tag: ${{ steps.registry.outputs.it_tag }}
    env:
      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}
    steps:
      - name: Name the integration image
        id: names
        run: |
          i=$(make -s it-image)
          echo "it_record=${i//:/_}" >> "$GITHUB_OUTPUT"
      - name: Restore the integration record
        uses: actions/cache/restore@0000000000000000000000000000000000000000 # v0
        with:
          path: ${{ runner.temp }}/ci-image-digests/${{ steps.names.outputs.it_record }}
          key: ci-image-digest-${{ steps.names.outputs.it_record }}-${{ github.run_id }}-${{ github.run_attempt }}
          restore-keys: ci-image-digest-${{ steps.names.outputs.it_record }}-
      - name: Pull the integration image from the registry cache
        id: icache
        env:
          GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: |
          if scripts/ci-image-cache.sh pull it; then echo "hit=true" >> "$GITHUB_OUTPUT"; fi
      - name: Build the integration image
        id: build
        env:
          CI_IMAGE_DIGEST_DIR: ${{ format('{0}/ci-image-digests', runner.temp) }}
        run: |
          make docker-build-it
          echo "it_recorded=true" >> "$GITHUB_OUTPUT"
      - name: Save the integration record
        if: ${{ env.CI_PUBLISH == 'true' && steps.build.outputs.it_recorded == 'true' }}
        uses: actions/cache/save@0000000000000000000000000000000000000000 # v0
        with:
          path: ${{ runner.temp }}/ci-image-digests/${{ steps.names.outputs.it_record }}
          key: ci-image-digest-${{ steps.names.outputs.it_record }}-${{ github.run_id }}-${{ github.run_attempt }}
      - name: Save the integration image
        id: save
        env:
          CI_IMAGE_HANDOFF: ${{ github.event_name == 'merge_group' && 'registry' || 'artifact' }}
          CI_REGISTRY_USER: ${{ github.actor }}
          CI_REGISTRY_TOKEN: ${{ github.event_name == 'merge_group' && secrets.GITHUB_TOKEN || '' }}
        run: |
          id=$(scripts/ci-image.sh save "$IT_IMAGE" "$RUNNER_TEMP/it-image")
      - name: Upload the integration image
        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image/image.tar
          if-no-files-found: error
      - name: Push the integration image to the LAN CI registry
        id: registry
        if: ${{ env.CI_REGISTRY != '' && runner.environment != 'github-hosted' }}
        env:
          TAG: ${{ github.run_id }}-${{ github.run_attempt }}
          IT_IMAGE: ${{ steps.build.outputs.it_image }}
        run: |
` + indentRun(lanPushRunFor(imageFamilies["it"])) + `
  lint:
    runs-on: ubuntu-latest
    needs: [preflight, toolchain]
    env:
      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}
    steps:
      - name: Pull the toolchain image from the LAN CI registry
        id: pull_toolchain
        if: ${{ needs.toolchain.outputs.registry_toolchain_tag != '' && env.CI_REGISTRY != '' }}
        env:
          TAG: ${{ needs.toolchain.outputs.registry_toolchain_tag }}
          IMAGE: ${{ needs.toolchain.outputs.toolchain_image }}
          ID: ${{ needs.toolchain.outputs.toolchain_id }}
        run: |
          . scripts/image-registry.sh
          REF="$CI_REGISTRY/go-qrdb/toolchain-image:$TAG"
          if ! ci_registry_skip "$CI_REGISTRY" "${REF#"$CI_REGISTRY"/}" &&
             timeout -k 10 "${CI_IMAGE_REGISTRY_TIMEOUT:-300}" docker pull -q "$REF" >/dev/null 2>&1 &&
             [ "$(docker image inspect -f '{{.Id}}' "$REF" 2>/dev/null)" = "$ID" ] &&
             docker tag "$ID" "$IMAGE" >/dev/null 2>&1; then
            echo "pulled=true" >> "$GITHUB_OUTPUT"
          else
            ci_registry_outage "$CI_REGISTRY" "$?"
            echo "::warning::the pull of $IMAGE from the LAN CI registry failed; loading it from the artifact"
          fi
          docker rmi "$REF" >/dev/null 2>&1 || true
      - name: Download the toolchain image
        id: download_toolchain
        if: ${{ steps.pull_toolchain.outputs.pulled != 'true' }}
        continue-on-error: true
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: toolchain-image
          path: ${{ runner.temp }}/toolchain-image
      - name: Download the toolchain image (retry)
        if: ${{ steps.pull_toolchain.outputs.pulled != 'true' && steps.download_toolchain.outcome == 'failure' }}
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: toolchain-image
          path: ${{ runner.temp }}/toolchain-image
      - name: Load the toolchain image
        env:
          IMAGE: ${{ needs.toolchain.outputs.toolchain_image }}
          ID: ${{ needs.toolchain.outputs.toolchain_id }}
          PULLED: ${{ steps.pull_toolchain.outputs.pulled }}
        run: |
          [ "$PULLED" = true ] || scripts/ci-image.sh load "$RUNNER_TEMP/toolchain-image" "$IMAGE" "$ID"
      - name: make lint
        run: scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" make lint
  legs:
    runs-on: ubuntu-latest
    needs: [integration-image]
    env:
      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}
      FULL: 'true'
    steps:
      - name: Pull the integration image from the LAN CI registry
        id: pull_it
        if: ${{ env.FULL == 'true' && needs.integration-image.outputs.registry_it_tag != '' && env.CI_REGISTRY != '' }}
        env:
          TAG: ${{ needs.integration-image.outputs.registry_it_tag }}
          IMAGE: ${{ needs.integration-image.outputs.it_image }}
          ID: ${{ needs.integration-image.outputs.it_id }}
        run: |
          . scripts/image-registry.sh
          REF="$CI_REGISTRY/go-qrdb/it-image:$TAG"
          if ! ci_registry_skip "$CI_REGISTRY" "${REF#"$CI_REGISTRY"/}" &&
             timeout -k 10 "${CI_IMAGE_REGISTRY_TIMEOUT:-300}" docker pull -q "$REF" >/dev/null 2>&1 &&
             [ "$(docker image inspect -f '{{.Id}}' "$REF" 2>/dev/null)" = "$ID" ] &&
             docker tag "$ID" "$IMAGE" >/dev/null 2>&1; then
            echo "pulled=true" >> "$GITHUB_OUTPUT"
          else
            ci_registry_outage "$CI_REGISTRY" "$?"
            echo "::warning::the pull of $IMAGE from the LAN CI registry failed; loading it from the artifact"
          fi
          docker rmi "$REF" >/dev/null 2>&1 || true
      - name: Download the integration image
        id: download_it
        if: ${{ env.FULL == 'true' && steps.pull_it.outputs.pulled != 'true' }}
        continue-on-error: true
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image
      - name: Download the integration image (retry)
        if: ${{ env.FULL == 'true' && steps.pull_it.outputs.pulled != 'true' && steps.download_it.outcome == 'failure' }}
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image
      - name: Load the integration image
        env:
          IMAGE: ${{ needs.integration-image.outputs.it_image }}
          ID: ${{ needs.integration-image.outputs.it_id }}
          PULLED: ${{ steps.pull_it.outputs.pulled }}
          CI_REGISTRY_USER: ${{ github.actor }}
          CI_REGISTRY_TOKEN: ${{ github.event_name == 'merge_group' && secrets.GITHUB_TOKEN || '' }}
        run: |
          [ "$PULLED" = true ] || scripts/ci-image.sh load "$RUNNER_TEMP/it-image" "$IMAGE" "$ID"
      - name: Integration tests
        run: make integration-test IT_FEATURE=audit IT_PREBUILT=1
  soak:
    if: ${{ github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' }}
    runs-on: ubuntu-latest
    needs: [integration-image]
    env:
      IMAGE: ${{ needs.integration-image.outputs.it_image }}
      ID: ${{ needs.integration-image.outputs.it_id }}
    steps:
      - uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        id: download_it
        continue-on-error: true
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image
      - name: Retry the download
        if: ${{ steps.download_it.outcome == 'failure' }}
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image
      - name: Load
        run: scripts/ci-image.sh load "$RUNNER_TEMP/it-image" "$IMAGE" "$ID"
      - name: Soak
        run: make integration-test IT_FEATURE=clustering IT_PREBUILT=1
  typescript:
    runs-on: ubuntu-latest
    steps:
      - run: make test-typescript
  publish:
    if: ${{ !cancelled() && github.event_name == 'push' && github.ref == 'refs/heads/main' }}
    runs-on: ubuntu-latest
    needs: [preflight, toolchain, integration-image]
    permissions:
      contents: read
      packages: write
    outputs:
      toolchain_ref: ${{ steps.push.outputs.toolchain_ref }}
      it_ref: ${{ steps.push.outputs.it_ref }}
    steps:
      - uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        id: download_toolchain
        continue-on-error: true
        with:
          name: toolchain-image
          path: ${{ runner.temp }}/toolchain-image
      - name: Retry the toolchain download
        if: ${{ steps.download_toolchain.outcome == 'failure' }}
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: toolchain-image
          path: ${{ runner.temp }}/toolchain-image
      - name: Load the toolchain image for the push
        env:
          IMAGE: ${{ needs.toolchain.outputs.toolchain_image }}
          ID: ${{ needs.toolchain.outputs.toolchain_id }}
        run: scripts/ci-image.sh load "$RUNNER_TEMP/toolchain-image" "$IMAGE" "$ID"
      - uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        id: download_it
        continue-on-error: true
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image
      - name: Retry the integration download
        if: ${{ steps.download_it.outcome == 'failure' }}
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image
      - name: Load the integration image for the push
        env:
          IMAGE: ${{ needs.integration-image.outputs.it_image }}
          ID: ${{ needs.integration-image.outputs.it_id }}
        run: scripts/ci-image.sh load "$RUNNER_TEMP/it-image" "$IMAGE" "$ID"
      - name: Push
        id: push
        if: ${{ env.CI_PUBLISH == 'true' }}
        env:
          CI_REGISTRY_USER: ${{ github.actor }}
          CI_REGISTRY_TOKEN: ${{ secrets.GITHUB_TOKEN }}
          TOOLCHAIN_ID: ${{ needs.toolchain.outputs.toolchain_id }}
          IT_ID: ${{ needs.integration-image.outputs.it_id }}
        run: |
          toolchain_ref=$(scripts/ci-image.sh push "$TOOLCHAIN_IMAGE" go-qrdb-toolchain "$TOOLCHAIN_ID")
          it_ref=$(scripts/ci-image.sh push "$IT_IMAGE" go-qrdb-ci-it "$IT_ID")
      - name: Publish the integration image to the registry cache
        if: ${{ env.CI_PUBLISH == 'true' && needs.integration-image.outputs.it_cache_hit != 'true' }}
        env:
          GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: IT_IMAGE=$own scripts/ci-image-cache.sh publish it
`

func TestCIImageDigest_FixtureIsValid(t *testing.T) {
	problems, consumers := digestProblems([]byte(digestFixture), 4)
	if len(problems) != 0 {
		t.Fatalf("the valid fixture must have no problems, got %v", problems)
	}
	if !slices.Equal(consumers, []string{"legs", "lint", "publish", "soak"}) {
		t.Fatalf("consumers = %v; want [legs lint publish soak]", consumers)
	}
	if problems, _ := digestProblems([]byte(digestFixture), 5); len(problems) == 0 {
		t.Fatal("four consumers under a floor of five passed the gate")
	}
}

func TestCIImageDigest_CanFail(t *testing.T) {
	const (
		lintLoad = `scripts/ci-image.sh load "$RUNNER_TEMP/toolchain-image" "$IMAGE" "$ID"`
		legsTest = "        run: make integration-test IT_FEATURE=audit IT_PREBUILT=1\n"
	)
	for _, tc := range []struct{ name, old, new string }{
		{name: "no digest record directory", old: "          CI_IMAGE_DIGEST_DIR: ${{ format('{0}/ci-image-digests', runner.temp) }}\n",
			new: "          DOCS_ONLY: x\n"},
		{name: "a record saved by a pull request", old: "if: ${{ env.CI_PUBLISH == 'true' && steps.build.outputs.it_recorded == 'true' }}",
			new: "if: ${{ steps.build.outputs.it_recorded == 'true' }}"},
		{name: "a record saved when no push wrote one", old: "if: ${{ env.CI_PUBLISH == 'true' && steps.build.outputs.toolchain_recorded == 'true' }}",
			new: "if: ${{ env.CI_PUBLISH == 'true' }}"},
		{name: "no restore of a record", old: "      - name: Restore the integration record\n        uses: actions/cache/restore@",
			new: "      - name: Restore the integration record\n        uses: actions/upload-artifact@"},
		{name: "a record keyed by something else", old: "restore-keys: ci-image-digest-${{ steps.names.outputs.toolchain_record }}-",
			new: "restore-keys: ci-image-digest-"},
		{name: "a record path off its name", old: "          path: ${{ runner.temp }}/ci-image-digests/${{ steps.names.outputs.it_record }}\n          key: ci-image-digest-${{ steps.names.outputs.it_record }}-${{ github.run_id }}-${{ github.run_attempt }}\n          restore",
			new: "          path: ${{ runner.temp }}/ci-image-digests\n          key: ci-image-digest-${{ steps.names.outputs.it_record }}-${{ github.run_id }}-${{ github.run_attempt }}\n          restore"},
		{name: "no record names", old: `echo "it_record=${i//:/_}" >> "$GITHUB_OUTPUT"`,
			new: `echo "it_name=$i" >> "$GITHUB_OUTPUT"`},
		{name: "no recorded output", old: `echo "toolchain_recorded=true" >> "$GITHUB_OUTPUT"`,
			new: `echo "toolchain_saved=true" >> "$GITHUB_OUTPUT"`},
		{name: "the probe-and-rebuild form", old: lintLoad,
			new: `docker image inspect "$IMAGE" || make docker-build-toolchain`},
		{name: "a rebuild beside the load", old: legsTest,
			new: "        run: make docker-build-it && make integration-test IT_FEATURE=audit IT_PREBUILT=1\n"},
		{name: "a buildx build", old: legsTest,
			new: "        run: docker buildx build . && make integration-test IT_FEATURE=audit IT_PREBUILT=1\n"},
		{name: "a consumer pulls from the registry", old: legsTest,
			new: "        if: ${{ env.CI_PUBLISH == 'true' }}\n        run: docker pull \"$IMAGE\" && make integration-test IT_FEATURE=audit IT_PREBUILT=1\n"},
		{name: "a consumer logs in", old: "      - name: make lint\n",
			new: "      - name: Login\n        uses: docker/login-action@v3\n      - name: make lint\n"},
		{name: "a consumer holds the token", old: "      - name: make lint\n",
			new: "      - name: make lint\n        env:\n          GH: ${{ secrets.GITHUB_TOKEN }}\n"},
		{name: "a consumer job env holds the token", old: "  lint:\n    runs-on: ubuntu-latest\n",
			new: "  lint:\n    runs-on: ubuntu-latest\n    env:\n      CI_REGISTRY_TOKEN: x\n"},
		{name: "a consumer reads a registry reference", old: "IMAGE: ${{ needs.integration-image.outputs.it_image }}\n          ID",
			new: "IMAGE: ${{ needs.integration-image.outputs.it_ref }}\n          ID"},
		{name: "a consumer reads an unknown output", old: "      - name: make lint\n",
			new: "      - name: make lint\n        env:\n          R: ${{ needs.toolchain.outputs.runner }}\n"},
		{name: "a load of an unbound variable", old: `"$RUNNER_TEMP/it-image" "$IMAGE" "$ID"`,
			new: `"$RUNNER_TEMP/it-image" "$OTHER" "$ID"`},
		{name: "the other family's ID", old: "          ID: ${{ needs.toolchain.outputs.toolchain_id }}",
			new: "          ID: ${{ needs.integration-image.outputs.it_id }}"},
		{name: "the other family's directory", old: lintLoad,
			new: `scripts/ci-image.sh load "$RUNNER_TEMP/it-image" "$IMAGE" "$ID"`},
		{name: "a download to another directory", old: "          path: ${{ runner.temp }}/toolchain-image\n",
			new: "          path: ${{ runner.temp }}/elsewhere\n"},
		{name: "the wrong artifact downloaded", old: "          name: toolchain-image\n          path: ${{ runner.temp }}/toolchain-image\n",
			new: "          name: it-image\n          path: ${{ runner.temp }}/it-image\n"},
		{name: "a stage with no load", old: "      - run: make test-typescript\n",
			new: "      - run: scripts/in-toolchain-image.sh qrdb-toolchain:latest make test\n"},
		{name: "a stage before the load", old: "      - name: Download the toolchain image\n",
			new: "      - name: make vet\n        run: scripts/in-toolchain-image.sh \"$TOOLCHAIN_IMAGE\" make vet\n      - name: Download the toolchain image\n"},
		{name: "a load before the download", old: "    steps:\n      - uses: actions/download-artifact",
			new: "    steps:\n      - name: Early\n        run: scripts/ci-image.sh load \"$RUNNER_TEMP/it-image\" \"$IMAGE\" \"$ID\"\n      - uses: actions/download-artifact"},
		{name: "the integration stage without IT_PREBUILT", old: legsTest,
			new: "        run: make integration-test IT_FEATURE=audit\n"},
		{name: "the toolchain job not needed", old: "needs: [preflight, toolchain]", new: "needs: [preflight]"},
		{name: "the integration-image job not needed", old: "    needs: [integration-image]\n", new: "    needs: [preflight]\n"},
		{name: "a consumer builds its own image", old: "      - name: make lint\n",
			new: "      - name: Build\n        run: make docker-build-toolchain\n      - name: make lint\n"},
		{name: "a consumer pulls main's toolchain by tag", old: "      - name: make lint\n",
			new: "      - name: Pull\n        env:\n          GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}\n        run: scripts/ci-image-cache.sh pull\n      - name: make lint\n"},
		{name: "an unpinned-tag pull", old: "IMAGE_REF: ${{ needs.preflight.outputs.toolchain_ref }}",
			new: "IMAGE_REF: ghcr.io/x/go-qrdb-toolchain:latest"},
		{name: "a push outside publish", old: `id=$(scripts/ci-image.sh save "$TOOLCHAIN_IMAGE" "$RUNNER_TEMP/toolchain-image")`,
			new: `scripts/ci-image.sh push "$TOOLCHAIN_IMAGE" go-qrdb-toolchain "$ID"; id=$(scripts/ci-image.sh save "$TOOLCHAIN_IMAGE" "$RUNNER_TEMP/toolchain-image")`},
		{name: "a build job writes packages", old: "      contents: read\n      packages: read\n", new: "      contents: read\n      packages: write\n"},
		{name: "a consumer reads publish's registry reference", old: "IMAGE: ${{ needs.integration-image.outputs.it_image }}\n          ID",
			new: "IMAGE: ${{ needs.publish.outputs.it_ref }}\n          ID"},
		{name: "the publish job without its event test", old: "if: ${{ !cancelled() && github.event_name == 'push' && github.ref == 'refs/heads/main' }}",
			new: "if: ${{ !cancelled() }}"},
		{name: "publish without a build job", old: "needs: [preflight, toolchain, integration-image]", new: "needs: [preflight, toolchain]"},
		{name: "no publish job", old: "  publish:\n", new: "  publish-old:\n"},
		{name: "no integration-image job", old: "  integration-image:\n", new: "  integration-old:\n"},
		{name: "a consumer writes packages", old: "  lint:\n    runs-on: ubuntu-latest\n",
			new: "  lint:\n    runs-on: ubuntu-latest\n    permissions:\n      packages: write\n"},
		{name: "no packages write", old: "packages: write", new: "packages: read"},
		// #2375: the merge-group registry handoff, and only it.
		{name: "a handoff on every event", old: "CI_IMAGE_HANDOFF: ${{ github.event_name == 'merge_group' && 'registry' || 'artifact' }}",
			new: "CI_IMAGE_HANDOFF: registry"},
		{name: "a handoff save holding the token on every event", old: "          CI_REGISTRY_TOKEN: ${{ github.event_name == 'merge_group' && secrets.GITHUB_TOKEN || '' }}\n        run: |\n          id=",
			new: "          CI_REGISTRY_TOKEN: ${{ secrets.GITHUB_TOKEN }}\n        run: |\n          id="},
		{name: "a handoff load holding the token on every event", old: "          CI_REGISTRY_TOKEN: ${{ github.event_name == 'merge_group' && secrets.GITHUB_TOKEN || '' }}\n        run: |\n          [",
			new: "          CI_REGISTRY_TOKEN: ${{ secrets.GITHUB_TOKEN }}\n        run: |\n          ["},
		{name: "a handoff load that pulls by hand", old: `[ "$PULLED" = true ] || scripts/ci-image.sh load "$RUNNER_TEMP/it-image"`,
			new: `docker pull "$IMAGE"; [ "$PULLED" = true ] || scripts/ci-image.sh load "$RUNNER_TEMP/it-image"`},
		{name: "a handoff mode on a consumer", old: "          PULLED: ${{ steps.pull_it.outputs.pulled }}\n          CI_REGISTRY_USER",
			new: "          PULLED: ${{ steps.pull_it.outputs.pulled }}\n          CI_IMAGE_HANDOFF: registry\n          CI_REGISTRY_USER"},
		{name: "a handoff without packages write", old: "      contents: read\n      packages: write\n    outputs:\n      it_image:",
			new: "      contents: read\n    outputs:\n      it_image:"},
		{name: "a toolchain upload of a glob", old: "path: ${{ runner.temp }}/toolchain-image/image.tar", new: "path: ${{ runner.temp }}/toolchain-image/image.*"},
		{name: "an integration upload of another glob", old: "path: ${{ runner.temp }}/it-image/image.tar", new: "path: ${{ runner.temp }}/it-image/*"},
		{name: "no save", old: `id=$(scripts/ci-image.sh save "$IT_IMAGE" "$RUNNER_TEMP/it-image")`, new: `echo saved`},
		{name: "an upload that tolerates no file", old: "          path: ${{ runner.temp }}/it-image/image.tar\n          if-no-files-found: error\n",
			new: "          path: ${{ runner.temp }}/it-image/image.tar\n"},
		{name: "an upload of the wrong path", old: "path: ${{ runner.temp }}/it-image/image.tar",
			new: "path: ${{ runner.temp }}/it-image"},
		{name: "no upload", old: "          name: it-image\n          path: ${{ runner.temp }}/it-image/image.tar\n",
			new: "          name: integration\n          path: ${{ runner.temp }}/integration/image.tar\n"},
		{name: "an unconditional push", old: "        if: ${{ env.CI_PUBLISH == 'true' }}\n        env:\n          CI_REGISTRY_USER",
			new: "        env:\n          CI_REGISTRY_USER"},
		{name: "a push under a widened condition", old: "        if: ${{ env.CI_PUBLISH == 'true' }}\n        env:\n          CI_REGISTRY_USER",
			new: "        if: ${{ env.CI_PUBLISH == 'true' || github.event_name == 'pull_request' }}\n        env:\n          CI_REGISTRY_USER"},
		{name: "a stored credential", old: "CI_REGISTRY_TOKEN: ${{ secrets.GITHUB_TOKEN }}", new: "CI_REGISTRY_TOKEN: ${{ secrets.GHCR_PAT }}"},
		// #2177: main's `<hash>-main` integration tag is written by a push
		// to main alone, and read only through ci-image-cache.sh's trust class.
		{name: "an integration-image publish on every event", old: "        if: ${{ env.CI_PUBLISH == 'true' && needs.integration-image.outputs.it_cache_hit != 'true' }}\n",
			new: "        if: ${{ needs.integration-image.outputs.it_cache_hit != 'true' }}\n"},
		{name: "an integration-image publish from the merge queue", old: "        if: ${{ env.CI_PUBLISH == 'true' && needs.integration-image.outputs.it_cache_hit != 'true' }}\n",
			new: "        if: ${{ github.event_name == 'merge_group' || env.CI_PUBLISH == 'true' }}\n"},
		{name: "an integration-image publish with no token on every event",
			old: "        if: ${{ env.CI_PUBLISH == 'true' && needs.integration-image.outputs.it_cache_hit != 'true' }}\n        env:\n          GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}\n        run: IT_IMAGE",
			new: "        run: IT_IMAGE"},
		{name: "an integration-image lookup that publishes", old: "if scripts/ci-image-cache.sh pull it; then",
			new: "scripts/ci-image-cache.sh publish it; if scripts/ci-image-cache.sh pull it; then"},
		{name: "an integration-image lookup under a pull request's trust class", old: "        id: icache\n        env:\n",
			new: "        id: icache\n        env:\n          CI_CACHE_CLASS: pr\n"},
		{name: "an integration-image lookup of a handed-over digest", old: "        id: icache\n        env:\n",
			new: "        id: icache\n        env:\n          IMAGE_REF: ghcr.io/o/r/ci-it@sha256:0000000000000000000000000000000000000000000000000000000000000000\n"},
		{name: "the trust class in the producer's env", old: "      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}\n    steps:\n      - name: Name the integration image\n",
			new: "      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}\n      CI_CACHE_CLASS: pr\n    steps:\n      - name: Name the integration image\n"},
		{name: "the trust class in the workflow env", old: "env:\n  CI_PUBLISH:", new: "env:\n  CI_CACHE_CLASS: pr\n  CI_PUBLISH:"},
		{name: "no push", old: `scripts/ci-image.sh push "$TOOLCHAIN_IMAGE"`, new: `scripts/ci-image.sh tag "$TOOLCHAIN_IMAGE"`},
		{name: "no integration push", old: `scripts/ci-image.sh push "$IT_IMAGE"`, new: `scripts/ci-image.sh tag "$IT_IMAGE"`},
		{name: "no push at all", old: "          toolchain_ref=$(scripts/ci-image.sh push \"$TOOLCHAIN_IMAGE\" go-qrdb-toolchain \"$TOOLCHAIN_ID\")\n          it_ref=$(scripts/ci-image.sh push \"$IT_IMAGE\" go-qrdb-ci-it \"$IT_ID\")\n",
			new: "          true\n"},
		{name: "an output not from a step", old: "it_id: ${{ steps.save.outputs.it_id }}", new: "it_id: latest"},
		{name: "no ref output", old: "      it_ref: ${{ steps.push.outputs.it_ref }}\n", new: ""},
		{name: "no toolchain job", old: "  toolchain:\n", new: "  toolchain-old:\n"},
		{name: "CI_PUBLISH on a pull request", old: "  CI_PUBLISH: ${{ github.event_name == 'push'", new: "  CI_PUBLISH: ${{ github.event_name == 'pull_request'"},
		{name: "a LAN pull without the ID check", old: `[ "$(docker image inspect -f '{{.Id}}' "$REF" 2>/dev/null)" = "$ID" ]`, new: `true`},
		{name: "a LAN push printing the registry's stderr", old: `docker push -q "$ref" >/dev/null 2>&1;`, new: `docker push -q "$ref" >/dev/null;`},
		{name: "a LAN push tag printing the registry's stderr", old: `docker tag "$1" "$ref" >/dev/null 2>&1 &&`, new: `docker tag "$1" "$ref" &&`},
		// #1609: a stalled registry is cut off, never waited on.
		{name: "a LAN push with no timeout", old: lanTimeout + `docker push -q "$ref"`, new: `docker push -q "$ref"`},
		{name: "a LAN pull with no timeout", old: lanTimeout + `docker pull -q "$REF"`, new: `docker pull -q "$REF"`},
		{name: "a LAN pull with a bound of its own", old: lanTimeout + `docker pull -q "$REF"`, new: `timeout 99999 docker pull -q "$REF"`},
		{name: "a LAN pull without the registry check",
			old: "if: ${{ needs.toolchain.outputs.registry_toolchain_tag != '' && env.CI_REGISTRY != '' }}",
			new: "if: ${{ needs.toolchain.outputs.registry_toolchain_tag != '' }}"},
		{name: "a LAN pull without the tag check",
			old: "if: ${{ needs.toolchain.outputs.registry_toolchain_tag != '' && env.CI_REGISTRY != '' }}",
			new: "if: ${{ env.CI_REGISTRY != '' }}"},
		{name: "a LAN pull of the other family's tag", old: "TAG: ${{ needs.toolchain.outputs.registry_toolchain_tag }}",
			new: "TAG: ${{ needs.integration-image.outputs.registry_it_tag }}"},
		{name: "a LAN pull checked against the other family's ID",
			old: "toolchain_tag }}\n          IMAGE: ${{ needs.toolchain.outputs.toolchain_image }}\n          ID: ${{ needs.toolchain.outputs.toolchain_id }}",
			new: "toolchain_tag }}\n          IMAGE: ${{ needs.toolchain.outputs.toolchain_image }}\n          ID: ${{ needs.integration-image.outputs.it_id }}"},
		{name: "a LAN pull under another id", old: "        id: pull_toolchain\n", new: "        id: pull\n"},
		{name: "a LAN push on a GitHub-hosted runner", old: "env.CI_REGISTRY != '' && runner.environment != 'github-hosted'",
			new: "env.CI_REGISTRY != ''"},
		{name: "a LAN push with the token", old: "          TAG: ${{ github.run_id }}-${{ github.run_attempt }}\n",
			new: "          TAG: ${{ github.run_id }}-${{ github.run_attempt }}\n          CI_REGISTRY_TOKEN: ${{ secrets.GITHUB_TOKEN }}\n"},
		{name: "the workflow env holds the token", old: "env:\n  CI_PUBLISH:", new: "env:\n  GH: ${{ secrets.GITHUB_TOKEN }}\n  CI_PUBLISH:"},
		// #1595 Codex round 1: the producer's tag outputs and push step.
		{name: "no toolchain tag output", old: "      registry_toolchain_tag: ${{ steps.registry.outputs.toolchain_tag }}\n", new: ""},
		{name: "no integration tag output", old: "      registry_it_tag: ${{ steps.registry.outputs.it_tag }}\n", new: ""},
		{name: "a tag output from another step", old: "registry_it_tag: ${{ steps.registry.outputs.it_tag }}",
			new: "registry_it_tag: ${{ steps.push.outputs.it_tag }}"},
		{name: "a LAN push without its id", old: "        id: registry\n", new: ""},
		{name: "a LAN push that fails the job",
			old: `echo "::warning::the push of $2 to the LAN CI registry failed; its consumers take the artifact"`,
			new: `exit 1`},
		{name: "a LAN push that records a tag it did not push", old: `    echo "$3=$TAG" >> "$GITHUB_OUTPUT"
            else`, new: `    :
            else
              echo "$3=$TAG" >> "$GITHUB_OUTPUT"`},
		// The fallback: download exactly when the pull did not succeed.
		{name: "a download only after a successful pull", old: "if: ${{ steps.pull_toolchain.outputs.pulled != 'true' }}",
			new: "if: ${{ steps.pull_toolchain.outputs.pulled == 'true' }}"},
		{name: "a download beside a pull with no condition",
			old: "        if: ${{ steps.pull_toolchain.outputs.pulled != 'true' }}\n", new: ""},
		{name: "a download gated on the registry",
			old: "if: ${{ steps.pull_toolchain.outputs.pulled != 'true' }}",
			new: "if: ${{ steps.pull_toolchain.outputs.pulled != 'true' && env.CI_REGISTRY != '' }}"},
		{name: "a download widened past the pull", old: "if: ${{ steps.pull_toolchain.outputs.pulled != 'true' }}",
			new: "if: ${{ steps.pull_toolchain.outputs.pulled != 'true' || always() }}"},
		{name: "an integration download without the fallback term",
			old: "if: ${{ env.FULL == 'true' && steps.pull_it.outputs.pulled != 'true' }}",
			new: "if: ${{ env.FULL == 'true' }}"},
		{name: "no PULLED binding", old: "          PULLED: ${{ steps.pull_toolchain.outputs.pulled }}\n", new: ""},
		{name: "no integration PULLED binding", old: "          PULLED: ${{ steps.pull_it.outputs.pulled }}\n", new: ""},
		{name: "PULLED bound to the other pull", old: "PULLED: ${{ steps.pull_toolchain.outputs.pulled }}",
			new: "PULLED: ${{ steps.pull_it.outputs.pulled }}"},
		{name: "a load without the PULLED guard", old: `[ "$PULLED" = true ] || scripts/ci-image.sh load "$RUNNER_TEMP/toolchain-image"`,
			new: `scripts/ci-image.sh load "$RUNNER_TEMP/toolchain-image"`},
		// Codex round 1 P1: the address never reaches a log.
		{name: "a pull run: interpolating the registry secret", old: `REF="$CI_REGISTRY/go-qrdb/toolchain-image:$TAG"`,
			new: `REF="${{ secrets.CI_IMAGE_REGISTRY }}/go-qrdb/toolchain-image:$TAG"`},
		{name: "a push run: interpolating the registry env", old: `ref="$CI_REGISTRY/go-qrdb/$2:$TAG"`,
			new: `ref="${{ env.CI_REGISTRY }}/go-qrdb/$2:$TAG"`},
		{name: "a run: masking the registry variable", old: "      - name: make lint\n",
			new: "      - name: Mask\n        run: echo \"::add-mask::${{ vars.CI_IMAGE_REGISTRY }}\"\n      - name: make lint\n"},
		{name: "the registry from a variable", old: "    needs: [preflight, toolchain]\n    env:\n      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}\n",
			new: "    needs: [preflight, toolchain]\n    env:\n      CI_REGISTRY: ${{ vars.CI_IMAGE_REGISTRY }}\n"},
		{name: "a pull job without the registry env", old: "    needs: [preflight, toolchain]\n    env:\n      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}\n",
			new: "    needs: [preflight, toolchain]\n"},
		{name: "a producer without the registry env", old: "    env:\n      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}\n    steps:\n      - name: Name the toolchain image\n",
			new: "    steps:\n      - name: Name the toolchain image\n"},
		{name: "an integration producer without the registry env", old: "    env:\n      CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}\n    steps:\n      - name: Name the integration image\n",
			new: "    steps:\n      - name: Name the integration image\n"},
		{name: "the registry in the workflow env", old: "env:\n  CI_PUBLISH:", new: "env:\n  CI_REGISTRY: ${{ secrets.CI_IMAGE_REGISTRY }}\n  CI_PUBLISH:"},
		{name: "an output naming the registry", old: "      registry_it_tag: ${{ steps.registry.outputs.it_tag }}\n",
			new: "      registry_it_tag: ${{ steps.registry.outputs.it_tag }}\n      registry: ${{ env.CI_REGISTRY }}\n"},
		// #1593: every image download is retried once.
		{name: "a download without its retry",
			old: "      - name: Retry the download\n        if: ${{ steps.download_it.outcome == 'failure' }}\n",
			new: "      - name: Something else\n        if: ${{ always() }}\n"},
		{name: "a first attempt that fails the job",
			old: "        id: download_toolchain\n        if: ${{ steps.pull_toolchain.outputs.pulled != 'true' }}\n        continue-on-error: true\n",
			new: "        id: download_toolchain\n        if: ${{ steps.pull_toolchain.outputs.pulled != 'true' }}\n"},
		{name: "a first attempt without an id", old: "        id: download_it\n        continue-on-error: true\n",
			new: "        continue-on-error: true\n"},
		{name: "a retry that drops the fallback term",
			old: "if: ${{ steps.pull_toolchain.outputs.pulled != 'true' && steps.download_toolchain.outcome == 'failure' }}",
			new: "if: ${{ steps.download_toolchain.outcome == 'failure' }}"},
		{name: "a retry that drops the first attempt's term",
			old: "if: ${{ env.FULL == 'true' && steps.pull_it.outputs.pulled != 'true' && steps.download_it.outcome == 'failure' }}",
			new: "if: ${{ steps.pull_it.outputs.pulled != 'true' && steps.download_it.outcome == 'failure' }}"},
		{name: "a retry that tolerates its failure",
			old: "        if: ${{ steps.download_it.outcome == 'failure' }}\n",
			new: "        if: ${{ steps.download_it.outcome == 'failure' }}\n        continue-on-error: true\n"},
		{name: "a retry with other inputs",
			old: "        if: ${{ steps.download_it.outcome == 'failure' }}\n        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0\n        with:\n          name: it-image\n          path: ${{ runner.temp }}/it-image\n",
			new: "        if: ${{ steps.download_it.outcome == 'failure' }}\n        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0\n        with:\n          name: it-image\n          path: ${{ runner.temp }}/it-image\n          github-token: x\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !strings.Contains(digestFixture, tc.old) {
				t.Fatalf("the fixture has no %q: the case tests nothing", tc.old)
			}
			problems, _ := digestProblems([]byte(strings.Replace(digestFixture, tc.old, tc.new, 1)), 4)
			if len(problems) == 0 {
				t.Fatalf("%s passed the gate", tc.name)
			}
			t.Logf("%s: %s", tc.name, strings.Join(problems, "; "))
		})
	}
}

// TestCIImageDigest_BaseCacheLookup pins the base cache read: the canonical
// build step is a lookup, and a step that keeps the token for make, unsets it
// before the login, publishes, pushes or holds another secret is not.
func TestCIImageDigest_BaseCacheLookup(t *testing.T) {
	const run = "base_cfg=$(mktemp -d)\n" +
		"if base_ref=$(scripts/ci-base-cache.sh ref) && scripts/ci-base-cache.sh login \"$base_cfg\"; then :; fi\n" +
		"unset GHCR_TOKEN\n" +
		"make docker-build MODULE_ENV_FILE=x\n"
	env := map[string]string{"GHCR_TOKEN": registryTokenExpr, "DOCS_ONLY": "${{ needs.preflight.outputs.docs_only }}"}
	if !baseCacheLookup(digestStep{Run: run, Env: env}) {
		t.Fatal("the canonical build step is not a base cache lookup")
	}
	for _, tc := range []struct {
		name string
		run  string
		env  map[string]string
	}{
		{"the token reaches make", strings.Replace(run, "unset GHCR_TOKEN\n", "", 1), env},
		{"unset before the login", "unset GHCR_TOKEN\n" + strings.Replace(run, "unset GHCR_TOKEN\n", "", 1), env},
		{"a publish", run + "scripts/ci-base-cache.sh publish\n", env},
		{"an image push", run + "scripts/ci-image.sh push x y z\n", env},
		{"another token", run, map[string]string{"GHCR_TOKEN": "${{ secrets.GHCR_PAT }}"}},
		{"a second secret", run, map[string]string{"GHCR_TOKEN": registryTokenExpr, "X": "${{ secrets.OTHER }}"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if baseCacheLookup(digestStep{Run: tc.run, Env: tc.env}) {
				t.Fatalf("%s passed as a base cache lookup", tc.name)
			}
		})
	}
}

// TestCIImageDigest_LANVerifyBeforeTag pins #1595's two Codex findings for
// both image families: the pull checks the pulled "$REF" against "$ID" before
// any docker tag and tags the verified "$ID", and no registry docker command
// prints its stderr. The canonical scripts pass, each regressed form fails
// lanScriptProblems on its own and the whole gate on the fixture.
func TestCIImageDigest_LANVerifyBeforeTag(t *testing.T) {
	for _, family := range []string{"toolchain", "it"} {
		if p := lanScriptProblems("push", lanPushRunFor(imageFamilies[family]), false); len(p) != 0 {
			t.Fatalf("the canonical %s push fails its own gate: %s", family, strings.Join(p, "; "))
		}
	}
	const (
		skip    = `if ! ci_registry_skip "$CI_REGISTRY" "${REF#"$CI_REGISTRY"/}" &&`
		pull    = `timeout -k 10 "${CI_IMAGE_REGISTRY_TIMEOUT:-300}" docker pull -q "$REF" >/dev/null 2>&1 &&`
		inspect = `[ "$(docker image inspect -f '{{.Id}}' "$REF" 2>/dev/null)" = "$ID" ] &&`
		tagID   = `docker tag "$ID" "$IMAGE" >/dev/null 2>&1; then`
	)
	regressions := []struct{ name, old, new string }{
		{name: "the pre-#1595 tag-then-check pull", old: pull + "\n             " + inspect + "\n             " + tagID,
			new: `docker pull -q "$REF" >/dev/null && docker tag "$REF" "$IMAGE" &&` + "\n             " +
				`[ "$(docker image inspect -f '{{.Id}}' "$IMAGE")" = "$ID" ]; then`},
		{name: "a tag of the registry ref", old: tagID, new: `docker tag "$REF" "$IMAGE" >/dev/null 2>&1; then`},
		{name: "a tag before the check", old: pull, new: pull + ` docker tag "$ID" "$IMAGE" >/dev/null 2>&1 &&`},
		{name: "a check of the tagged image", old: inspect, new: `[ "$(docker image inspect -f '{{.Id}}' "$IMAGE" 2>/dev/null)" = "$ID" ] &&`},
		{name: "a pull printing its stderr", old: pull, new: lanTimeout + `docker pull -q "$REF" >/dev/null &&`},
		{name: "a pull with no timeout", old: pull, new: `docker pull -q "$REF" >/dev/null 2>&1 &&`},
		{name: "a pull bounded by a timeout of its own", old: pull, new: `timeout 99999 docker pull -q "$REF" >/dev/null 2>&1 &&`},
		{name: "a tag printing its stderr", old: tagID, new: `docker tag "$ID" "$IMAGE"; then`},
		{name: "an rmi printing its stderr", old: `docker rmi "$REF" >/dev/null 2>&1`, new: `docker rmi "$REF" >/dev/null`},
	}
	for _, family := range []string{"toolchain", "it"} {
		f := imageFamilies[family]
		canon := lanPullRunFor(f)
		if p := lanScriptProblems(family, canon, true); len(p) != 0 {
			t.Fatalf("the canonical %s pull fails its own gate: %s", family, strings.Join(p, "; "))
		}
		head := `REF="$CI_REGISTRY/go-qrdb/` + f.artifact + `:$TAG"` + "\n          "
		for _, tc := range regressions {
			t.Run(family+"/"+tc.name, func(t *testing.T) {
				if !strings.Contains(digestFixture, head+skip+"\n             "+pull) {
					t.Fatalf("the fixture has no %s pull: the case tests nothing", family)
				}
				i := strings.Index(digestFixture, head)
				j := strings.Index(digestFixture[i:], tc.old)
				if j < 0 {
					t.Fatalf("the fixture's %s pull has no %q: the case tests nothing", family, tc.old)
				}
				mutated := digestFixture[:i+j] + tc.new + digestFixture[i+j+len(tc.old):]
				if problems, _ := digestProblems([]byte(mutated), 4); len(problems) == 0 {
					t.Fatalf("a %s pull with %s passed the gate", family, tc.name)
				}
				script := strings.Replace(strings.ReplaceAll(canon, "\n   ", "\n             "), tc.old, tc.new, 1)
				if script == strings.ReplaceAll(canon, "\n   ", "\n             ") {
					t.Fatalf("the canonical %s pull has no %q: the case tests nothing", family, tc.old)
				}
				if p := lanScriptProblems(family, script, true); len(p) == 0 {
					t.Fatalf("a %s pull with %s passed lanScriptProblems", family, tc.name)
				}
			})
		}
	}
}
