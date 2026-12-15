---
name: flink-connector-release
description: >-
  Release (publish) the StarRocks Flink connector (flink-connector-starrocks) to
  Maven Central. Use this whenever the user wants to cut a connector release, "发版"/"发包"
  the connector, tag a new connector version (e.g. v1.2.15), deploy connector jars to
  Maven Central / Sonatype Central, build & sign release artifacts for the supported Flink
  versions, or verify a published connector release. Trigger even if they only say "release
  the connector", "deploy the flink connector", "push 1.2.x to maven", or name deploy.sh /
  the connector pom version in a release context. This skill enforces strict per-step
  validation BEFORE the irreversible deploy, since a published jar can never be changed.
---

# Releasing flink-connector-starrocks to Maven Central

## What this skill does

Publishes `com.starrocks:flink-connector-starrocks` for every supported Flink minor
version: the `flink-connector-starrocks-1.x` module builds it for Flink 1.x and
`flink-connector-starrocks-2.x` for Flink 2.x, under the same coordinates. The driving constraint: **a jar, once deployed to Maven Central, can never be
modified or deleted.** So the whole design is *verify locally, then publish* — the deploy
step refuses to run until a local build has proven, for the exact tag commit, that every
artifact is correct. The build/deploy themselves go through the repo's own `build.sh` /
`deploy.sh`; this skill wraps them with strict verification gates and a confirmation.

The scripts live in `scripts/` next to this file. They read the version from `pom.xml` and
ask `common.sh` to print the supported Flink list (`bash common.sh supported-minor-versions`)
— nothing is hardcoded — so they keep working as those change. For the background, the manual
procedure, and troubleshooting — the *why* behind each step (version scheme, SDK shading, the
stale-snapshot trap, Central Portal) — see `references/release-guide.md`, a standalone
user-facing release guide.

## Before you start

- Run from inside the connector repo (or set `CONNECTOR_REPO=/path/to/repo`).
- The release machine needs: JDK 8 and JDK 11, Maven, a GPG signing key, and a
  `<server><id>central</id>` entry in `~/.m2/settings.xml` (Central Portal user token). Stage 00
  checks all of this.
- Each Flink version is built on **exactly the JDK it targets** (`bash common.sh required-jdk <minor>`):
  JDK 8 for Flink 1.x, JDK 11 for Flink 2.x. Set `JAVA8_HOME` and `JAVA11_HOME`; the stages set
  `JAVA_HOME` from them per version. Stages 00, 02, 03 and 04 refuse to run unless `mvn -v` reports the
  right Java under each, and `verify_jar.sh` rejects a jar whose MANIFEST does not show its JDK. An
  agent's shell may not keep env between commands, so an agent should set both on each stage's command.
- You don't need to pre-set `srfc.version` on `main`: stage 01 sets it, and the parent version in
  every pom, to the version you pass (on the release branch only), so you can cut an RC or any
  version that differs from `main` without a prior bump+merge. `main` is never modified by the release.
- Decide the version. Example throughout: **1.2.15** → tag **v1.2.15**. Replace as needed.

## The flow (run in order, do not skip a gate)

Each stage is a script under this skill's `scripts/`. From the repo root,
`cd .claude/skills/flink-connector-release/` first — the commands below are relative to it (the scripts
locate the repo automatically, so the working directory doesn't otherwise matter). Stop
immediately if any stage fails — later stages depend on earlier ones having passed.

```
cd .claude/skills/flink-connector-release          # from the repo root
scripts/00_preflight.sh               # environment readiness check (read-only, changes nothing)
scripts/01_tag.sh         1.2.15      # checks repo/tag state + docs Version-requirements row, sets the project versions to 1.2.15 in every pom, commits the de-SNAPSHOT + tags v1.2.15 (no push)
scripts/02_install_sdk.sh 1.2.15      # checkout the tag; install the stream-load SDK FROM the tag (on JDK 8)
scripts/03_build_verify.sh            # build each version via build.sh + STRICTLY verify; NO deploy
git push origin v1.2.15               # push the tag ONLY after 03 passes
scripts/04_deploy.sh                  # IRREVERSIBLE publish via deploy.sh (gated on 03 + confirmation)
scripts/05_verify_central.sh 1.2.15   # download from Maven Central, re-verify every jar
scripts/06_upload_release.sh .release/RELEASE_NOTES-1.2.15.md   # upload your notes + jars as a DRAFT; do NOT publish
```

Why this order matters:

- **01 before 02/03**: the tag must point at the de-SNAPSHOT commit so the jars' version
  numbers and embedded git fingerprints reflect the release commit. 01 also checks that `main`'s
  user docs (`docs/content/connector-sink.md` and `connector-source.md`) already list this release
  in their **Version requirements** table — a forgotten doc bump is caught here, while it is still
  cheap to fix. A missing row is not fatal, but it **always requires the user's explicit
  confirmation before you continue** — for every version, RC / pre-release included. Stop and ask
  the user; never self-confirm it. See "Notes for the agent running this" for exactly how.
- **02 before 03**: the connector shades the SDK into its jar. Installing the SDK from the tag
  (stage 02) plus re-checking the bundled SDK's commit in every built jar (stage 03) guarantees
  the *tag's* SDK is what ships, not a stale remote `1.1-SNAPSHOT` with a different commit.
- **03 before push and before 04**: 03 builds every version (via `build.sh`) and asserts on the
  real bytes — release version (no `SNAPSHOT`), connector **and** bundled-SDK git commit both
  equal the tag, SDK classes present. It verifies *all* versions before writing a marker, so you
  never publish 1.16 and then find 1.20 is broken. Pushing the tag only after 03 passes means a
  broken build never leaves a dangling tag on origin. 04 then re-builds via `deploy.sh` rather than
  reusing 03's jars — safe, because the same tag + locally-installed SDK + HEAD reproduce the bytes
  03 verified, and 05 re-checks the published jar. (GPG signing happens in 04 via `deploy.sh`;
  00_preflight confirms a key exists, and a signing failure aborts a version before it publishes.)
- **04 is the only irreversible action.** It refuses to run unless 03's marker matches the
  current commit, and it requires you to type the version (or set `CONFIRM_DEPLOY=<version>`).
- **05** confirms the published bytes — the ones the world consumes — are correct.

## Release notes (stage 06)

**Writing the notes is not scripted** — you (the agent running this) compose them from the template;
stage 06 only uploads them. Copy [`assets/release-note-template.md`](assets/release-note-template.md)
to a file under `.release/` (e.g. `.release/RELEASE_NOTES-1.2.15.md` — `.release/` is git-ignored, so the
notes never make the working tree dirty for stages 01–04) and fill it in: `## What's Changed` grouped into **Features** /
**Enhancements** / **BugFix** / **Doc** / **Tool** / **Other** — one line per PR, `- <desc> [#NNN](pr-url)`;
the repo's commit-subject prefixes map to these groups as `[Feature]`→Features, `[Enhancement]`→Enhancements,
`[BugFix]`→BugFix, `[Doc]`→Doc, `[Tool]` / `[Chore]` (build/CI/release/skill tooling)→Tool, and anything
else (or no recognizable prefix)→Other — then **## Contributors** (PR authors as `[handle](profile-url)`). Cover
**every** merged PR; only the version-bump and the `[Release]` commit itself are dropped. Omit any group
that ends up empty. List the merged PRs with `git log --first-parent --pretty='%s' <prev-tag>..v<version>`,
then **show the full PR list with its included/excluded group mapping and confirm the grouping with the
user before creating the draft.** Use the previous release as a reference, e.g.
[v1.2.15](https://github.com/StarRocks/starrocks-connector-for-apache-flink/releases/tag/v1.2.15).

Then **upload** with `scripts/06_upload_release.sh`, which only does the upload: it downloads the
published per-version jars (versions read from the repo) and creates a **draft** release with your
notes + jars attached. It never publishes — a maintainer reviews the draft and publishes it.

```bash
scripts/06_upload_release.sh .release/RELEASE_NOTES-1.2.15.md   # upload your notes + jars as a DRAFT
```

## The validation gate (`scripts/verify_jar.sh`)

This is the heart of the skill and is reused by both 03 (local jar) and 05 (downloaded jar).
Given a jar and the expected tag commit it asserts:

1. `git.build.version` is **not** a `SNAPSHOT` (you are releasing a release build).
2. `starrocks-connector-git.properties` → `git.commit.id` **==** the tag commit.
3. `stream-load-sdk-git.properties` is present (proves the SDK was shaded in) and its
   `git.commit.id` **==** the tag commit (catches a wrong/stale bundled SDK).
4. SDK classes (`com/starrocks/data/load/stream/`) are actually in the jar.
5. The MANIFEST shows the version's release JDK, 8 for Flink 1.x and 11 for Flink 2.x: `Build-Jdk`
   starts with `1.8` (or `11`), or — when the jar plugin writes only `Build-Jdk-Spec` (maven-jar-plugin
   3.2+, Maven 3.9's default) — that is `1.8` (or `11`). A jar with neither fails.
6. (optional) the version equals the expected `1.2.15_flink-<minor>`.

Any failure makes it exit non-zero with a clear `DO NOT DEPLOY` message.

## Re-running and partial failures

- All of 03 / 04 / 05 accept an optional list of Flink minor versions, e.g.
  `scripts/04_deploy.sh 1.20` to act on one version only. With no args they cover every
  supported version (from `common.sh supported-minor-versions`).
- If a deploy fails midway, already-published versions cannot be overwritten. Check the
  Deployments page at <https://central.sonatype.com>, fix the cause, and re-run **only** the
  failed version.
- 03 runs a failed `build.sh` once more before counting it as `FAIL(build)` (a flaky dependency
  download is the usual cause); a failed jar check is not retried. 03 writes the marker only when every
  version it was asked to build passes, and the marker lists just those versions — re-running 03 for
  one version replaces it. To deploy every version, run 03 for all of them in one go.
- The verification marker lives at `<repo>/.release/verified-<version>.commit` and is tied to
  a specific commit; it is local scratch state and can be deleted.

## Notes for the agent running this

- Treat every script's non-zero exit as a hard stop; surface its output to the user.
- Never edit a published artifact or suggest "re-deploying to fix" — explain that Central is
  immutable and the fix is a new version.
- **A missing docs Version-requirements row ALWAYS requires the user's explicit confirmation — no
  exceptions.** `scripts/01_tag.sh` stops when `main`'s docs (`connector-sink.md` /
  `connector-source.md`) do not list the release. When that happens you MUST stop and ask the
  *user* (use AskUserQuestion) whether to release without the docs row, then wait for their answer.
  Only set `CONFIRM_DOCS_VERSION=<version>` to relay a "yes" the user actually gave — it is a
  channel for *their* decision, not a switch you flip yourself. This holds for **every** version,
  RC / pre-release included: "RCs skip the docs row by convention", "it's obviously intentional",
  and "the user already said 发版 / release" are NOT substitutes for asking. Deciding it on your own
  judgment — or telling the user about the skip only after the fact — is a violation. (The user
  may, of course, pre-authorize skipping it in the same breath as the release request; a clear
  "release X even though the docs row is missing" counts as the confirmation.)
- **A dirty working tree is the user's call.** Stages 01–04 stop when `git status --porcelain` is not
  empty — untracked files count — and list the paths. Show the user that list and ask (use
  AskUserQuestion) how to handle it: stash (`git stash push -u -- <paths>`, then `git stash pop` after
  the release), remove, or release from a separate clean clone (`CONNECTOR_REPO=...`). Do not suggest
  committing them: from 02 on, HEAD is the release branch or the detached release tag, and 02's checkout
  of the tag drops such a commit from the tree. Never stash or delete them on your own judgment;
  announcing what you are about to do is not asking.
- `scripts/04_deploy.sh` is outward-facing and irreversible. Do not bypass its confirmation;
  if running non-interactively, the user must explicitly set `CONFIRM_DEPLOY=<version>`.
- `scripts/06_upload_release.sh` only creates a **draft** GitHub release — never publish it; a
  maintainer reviews and publishes. (Re-running requires deleting the previous draft first.)
- These scripts wrap the repo's own `build.sh`/`deploy.sh` with strict verification gates and a
  confirmation step; prefer them for releases. Running `build.sh`/`deploy.sh` directly is fine for
  ad-hoc local builds.

## After the release

The connector docs also need to be synced into the StarRocks docs (`StarRocks/starrocks`).
