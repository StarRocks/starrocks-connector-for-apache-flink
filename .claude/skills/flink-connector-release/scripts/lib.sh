#!/usr/bin/env bash
# Shared helpers for the flink-connector release scripts.
# Source from each stage script:  source "$(dirname "$0")/lib.sh"
#
# Why a shared lib: every stage needs the same notion of "where is the repo",
# "what is the connector version", and "which Flink versions are supported".
# Reading those from one place keeps every stage consistent with the others
# and with the repo's own build.sh / deploy.sh / common.sh.

set -euo pipefail

# ---- pretty output ---------------------------------------------------------
if [ -t 1 ]; then
  C_RED=$'\033[31m'; C_GRN=$'\033[32m'; C_YEL=$'\033[33m'; C_BLU=$'\033[34m'; C_RST=$'\033[0m'
else
  C_RED=; C_GRN=; C_YEL=; C_BLU=; C_RST=
fi
info()  { printf '%s==>%s %s\n' "$C_BLU" "$C_RST" "$*"; }
warn()  { printf '%sWARN%s  %s\n' "$C_YEL" "$C_RST" "$*" >&2; }
pass()  { printf '  %sPASS%s %s\n' "$C_GRN" "$C_RST" "$*"; }
fail()  { printf '  %sFAIL%s %s\n' "$C_RED" "$C_RST" "$*" >&2; }
die()   { printf '%sABORT%s %s\n' "$C_RED" "$C_RST" "$*" >&2; exit 1; }

# ---- repo location ---------------------------------------------------------
# The connector repo. Override with CONNECTOR_REPO=/path; otherwise use the git
# toplevel of the current directory. We validate it really is the connector so a
# stray CWD can never make us tag/build/deploy the wrong project.
resolve_repo() {
  local root
  if [ -n "${CONNECTOR_REPO:-}" ]; then
    root="$CONNECTOR_REPO"
  else
    root="$(git rev-parse --show-toplevel 2>/dev/null || true)"
  fi
  [ -n "$root" ] && [ -f "$root/pom.xml" ] \
    || die "Cannot find the connector repo. Run from inside it, or set CONNECTOR_REPO=/path/to/starrocks-connector-for-apache-flink"
  grep -q "<artifactId>flink-connector-starrocks-parent</artifactId>" "$root/pom.xml" \
    || die "$root/pom.xml is not flink-connector-starrocks — set CONNECTOR_REPO to the right repo"
  printf '%s' "$root"
}

# ---- version helpers (parse the repo, do not hardcode) ---------------------
# srfc.version declared in the root pom — the connector version, e.g. 1.2.15
pom_srfc_version() {
  grep -m1 -oE '<srfc.version>[^<]+' "$1/pom.xml" | sed 's/.*>//'
}

# The module poms. Each inherits the root (parent) version in its <parent>; the 1.x and 2.x modules
# publish the connector as <srfc.version>_flink-<minor>, and the tests module depends on that version.
MODULE_POMS=(
  flink-connector-starrocks-common/pom.xml
  flink-connector-starrocks-1.x/pom.xml
  flink-connector-starrocks-2.x/pom.xml
  flink-connector-starrocks-tests/pom.xml
)

# The root (parent) project version, e.g. 1.2.15-SNAPSHOT — the line right after its artifactId.
pom_parent_version() {
  awk '/<artifactId>flink-connector-starrocks-parent<\/artifactId>/ {
         getline
         if (match($0, /<version>[^<]+/)) { print substr($0, RSTART + 9, RLENGTH - 9) }
         exit
       }' "$1/pom.xml"
}

# Is any project version still a -SNAPSHOT? 0 = yes (snapshot), 1 = no (release)
pom_is_snapshot() {
  local root="$1"
  case "$(pom_parent_version "$root")" in *-SNAPSHOT) return 0;; esac
  grep -qF '_flink-${flink.minor.version}-SNAPSHOT</version>' "${MODULE_POMS[@]/#/$root/}"
}

# Rewrite files with a sed expression; portable across GNU and BSD sed.
sed_in_place() {
  local expr="$1" f; shift
  for f in "$@"; do
    sed -e "$expr" "$f" > "$f.tmp" && mv "$f.tmp" "$f"
  done
}

# Set every project version to the release <version>: srfc.version and the parent version in the root
# pom, the <parent> version in each module pom, and drop -SNAPSHOT from the connector version (the
# version modules, and the tests module that depends on it). Verifies the result.
set_release_version() {
  local root="$1" version="$2" parent parent_re f
  parent="$(pom_parent_version "$root")"
  [ -n "$parent" ] || die "could not read the parent <version> from pom.xml"
  parent_re="$(printf '%s' "$parent" | sed 's/[.[\*^$#]/\\&/g')"
  # the parent version must appear exactly once per pom, so no dependency version is rewritten by accident
  for f in pom.xml "${MODULE_POMS[@]}"; do
    [ "$(grep -cF "<version>${parent}</version>" "$root/$f")" = 1 ] \
      || die "$f: expected exactly one <version>${parent}</version> — inspect it before releasing"
  done
  sed_in_place "s#<srfc.version>[^<]*</srfc.version>#<srfc.version>${version}</srfc.version>#" "$root/pom.xml"
  sed_in_place "s#<version>${parent_re}</version>#<version>${version}</version>#" \
    "$root/pom.xml" "${MODULE_POMS[@]/#/$root/}"
  sed_in_place 's#_flink-${flink.minor.version}-SNAPSHOT</version>#_flink-${flink.minor.version}</version>#' \
    "${MODULE_POMS[@]/#/$root/}"

  [ "$(pom_srfc_version "$root")" = "$version" ] || die "failed to set srfc.version to $version"
  [ "$(pom_parent_version "$root")" = "$version" ] || die "failed to set the parent version to $version"
  for f in "${MODULE_POMS[@]}"; do
    grep -qF "<version>${version}</version>" "$root/$f" || die "$f: <parent> version was not set to $version"
  done
  pom_is_snapshot "$root" && die "a -SNAPSHOT project version is still present after the edit"
  return 0
}

# The shaded connector jar build.sh / deploy.sh produce for <minor>, under the module for its major.
connector_jar() {
  local root="$1" minor="$2" version="$3" module
  module="$(bash "$root/common.sh" module-for-version "$minor")" || die "no connector module for flink $minor"
  printf '%s' "$root/$module/target/flink-connector-starrocks-${version}_flink-${minor}.jar"
}

# Each Flink version is released on exactly the JDK it targets (common.sh required-jdk: 8 for Flink 1.x,
# 11 for Flink 2.x). The poms compile with -source/-target, not --release, so a newer javac links against
# its own class library — e.g. ByteBuffer.flip() in the bundled SDK becomes flip()Ljava/nio/ByteBuffer;,
# which throws NoSuchMethodError on a Java 8 runtime. The build still succeeds (only warnings), and a
# published jar can never be fixed. JAVA8_HOME / JAVA11_HOME point at those JDKs; the stages set
# JAVA_HOME from them per version.
release_jdk() {
  bash "$1/common.sh" required-jdk "$2"
}

# The Java major version of a JDK installation, e.g. 8 or 11.
java_major() {
  local v
  v="$("$1/bin/java" -version 2>&1 | awk -F'"' '/version/ {print $2; exit}')"
  case "$v" in
    1.*) v="${v#1.}"; printf '%s' "${v%%.*}";;
    *)   printf '%s' "${v%%.*}";;
  esac
}

# Print the JAVA_HOME to release <minor> with; dies unless JAVA<n>_HOME is set and really is JDK <n>.
release_java_home() {
  local root="$1" minor="$2" jdk var home
  jdk="$(release_jdk "$root" "$minor")" || die "no JDK requirement for flink $minor in common.sh"
  var="JAVA${jdk}_HOME"
  home="${!var:-}"
  [ -n "$home" ] && [ -x "$home/bin/java" ] \
    || die "flink $minor is released on JDK $jdk: set $var to a JDK $jdk installation"
  [ "$(java_major "$home")" = "$jdk" ] || die "$var ($home) is Java $(java_major "$home"), not $jdk"
  printf '%s' "$home"
}

# The SDK is shaded into every connector jar, so it is built on the oldest release JDK.
sdk_java_home() {
  local root="$1" m oldest
  oldest="$(for m in $(supported_minor_versions "$root"); do printf '%s %s\n' "$(release_jdk "$root" "$m")" "$m"; done \
    | sort -n | head -1 | cut -d' ' -f2)"
  [ -n "$oldest" ] || die "no Flink versions resolved from common.sh"
  release_java_home "$root" "$oldest"
}

# The user docs that carry a per-release "Version requirements" table row.
DOCS_VERSION_FILES=(docs/content/connector-sink.md docs/content/connector-source.md)

# Assert the user docs' "Version requirements" table lists <version>. Each connector release adds a
# row to these tables; forgetting it ships a release the docs never mention. 01_tag.sh runs this
# against the release branch's tree (== origin/main at that point), while everything is still
# reversible. A missing row is NOT a hard error — a maintainer may intentionally skip the doc bump —
# but it ALWAYS requires the user's explicit confirmation, for every version (RC included): interactive
# y/N, or CONFIRM_DOCS_VERSION=<version> when non-interactive. That env var is a channel for relaying a
# confirmation the *user* gave; the agent must not set it on its own judgment (see SKILL.md). Otherwise
# the script aborts. The match field-splits each table row on "|" and compares
# the trimmed first data cell to <version> exactly (so a version mentioned in prose, or a longer
# version sharing the prefix, does not count), and only inside the "## Version requirements" section.
check_docs_version() {
  local root="$1" version="$2" f path ans
  local -a missing=()
  for f in "${DOCS_VERSION_FILES[@]}"; do
    path="$root/$f"
    if [ ! -f "$path" ]; then
      warn "doc not found: $f — treating as a missing version row"; missing+=("$f"); continue
    fi
    if awk -v v="$version" -F'|' '
        /^##[[:space:]]+Version requirements/ { inblk=1; next }
        inblk && /^##[[:space:]]/            { inblk=0 }
        inblk && $1=="" && NF>=2 {
          cell=$2; gsub(/^[[:space:]]+|[[:space:]]+$/, "", cell)
          if (cell==v) found=1
        }
        END { exit found ? 0 : 1 }
      ' "$path"; then
      pass "docs: $f Version requirements lists $version"
    else
      missing+=("$f")
    fi
  done

  [ "${#missing[@]}" -eq 0 ] && return 0

  warn "Version requirements table does NOT list $version in: ${missing[*]}"
  warn "Usually you add a '$version' row to these tables on main first (e.g. a '[Doc] Add doc for $version' PR) before releasing."
  if [ -t 0 ]; then
    printf 'Release %s anyway, without the docs version row? [y/N] ' "$version"; read -r ans
    case "$ans" in
      y|Y) warn "proceeding without the docs version row for $version (confirmed)";;
      *)   die "aborted — add the $version row to the Version requirements table on main, then re-run";;
    esac
  else
    [ "${CONFIRM_DOCS_VERSION:-}" = "$version" ] \
      || die "non-interactive: docs missing the $version row — ASK THE USER whether to release without it. Only if they say yes, set CONFIRM_DOCS_VERSION=$version (it relays THEIR decision; do not set it on your own judgment). Otherwise add the row on main first."
    warn "proceeding without the docs version row for $version (CONFIRM_DOCS_VERSION set)"
  fi
}

# Assert HEAD is exactly the release tag v<version> — not merely some clean, de-SNAPSHOTed checkout.
# git-commit-id stamps HEAD into every jar, and 03's marker is written from HEAD too; so without this
# a branch that advanced past v<version> (or any other de-SNAPSHOT commit) could pass 03/04 and
# publish artifacts whose embedded commit != the tag — which 05 only catches after the bytes are
# already immutable on Central. Dies unless HEAD == the tag's commit. (^{commit} peels annotated tags;
# `|| true` keeps a missing tag from tripping set -e before we can emit a clear message.)
verify_head_is_tag() {
  local root="$1" version="$2" tag head tagc
  tag="v$version"
  head="$(git -C "$root" rev-parse HEAD)"
  tagc="$(git -C "$root" rev-parse -q --verify "refs/tags/$tag^{commit}" 2>/dev/null || true)"
  [ -n "$tagc" ] || die "release tag $tag not found — run 01_tag.sh first"
  [ "$head" = "$tagc" ] \
    || die "HEAD ($head) is not the release tag $tag ($tagc) — checkout the tag (run 02_install_sdk.sh) before continuing"
}

# Print the commit origin's release tag v<version> points at, or nothing when origin has no such tag.
# ls-remote is read-only; for an annotated tag the ^{} line is the peeled commit, so prefer it and fall
# back to the direct line for a lightweight tag. Dies when origin cannot be queried at all: "cannot
# tell" must never read as "no such tag". Used by 01 (the tag must not exist yet) and 04 (it must).
origin_tag_commit() {
  local root="$1" version="$2" tag remote rc
  tag="v$version"
  remote="$(git -C "$root" ls-remote origin "refs/tags/$tag" "refs/tags/$tag^{}" 2>/dev/null)" \
    || die "cannot query origin for tag $tag — check network/credentials"
  rc="$(awk -v t="refs/tags/$tag^{}" '$2==t{print $1}' <<<"$remote")"
  [ -n "$rc" ] || rc="$(awk -v t="refs/tags/$tag" '$2==t{print $1}' <<<"$remote")"
  printf '%s' "$rc"
}

# Assert origin already has the release tag v<version> AND it resolves to <expected> commit. Maven
# Central artifacts are immutable, so publishing before the public tag is pushed (push skipped or
# failed), or when origin's tag points at a different commit, would leave Central artifacts with no
# matching — or a mismatched — GitHub tag.
verify_tag_on_origin() {
  local root="$1" version="$2" expected="$3" tag rc
  tag="v$version"
  rc="$(origin_tag_commit "$root" "$version")"
  [ -n "$rc" ] || die "tag $tag is not on origin — push it before deploying: git push origin $tag"
  [ "$rc" = "$expected" ] \
    || die "origin's $tag ($rc) != the commit being deployed ($expected) — origin has a different tag; reconcile (re-push or fix the tag) before publishing"
}

# Supported Flink minor versions — ask common.sh to print them (the repo's source
# of truth). `bash common.sh supported-minor-versions` returns a space-separated
# list and needs no maven. Empty output => caller's count guard will abort.
supported_minor_versions() {
  bash "$1/common.sh" supported-minor-versions 2>/dev/null
}

# Resolve the version list to operate on: explicit args if given, else all supported.
# Usage: resolve_versions "$REPO_ROOT" "$@"
resolve_versions() {
  local root="$1"; shift
  if [ "$#" -gt 0 ]; then printf '%s\n' "$@"; else supported_minor_versions "$root" | tr ' ' '\n' | grep -v '^$'; fi
}

# ---- release JDK gate --------------------------------------------------------
# Each Flink version must be built on its release JDK (see release_jdk). Maven compiles on the JDK it
# runs on, and a wrapper can override JAVA_HOME, so ask `mvn -v` under the JAVA_HOME the stage uses —
# the same command build.sh and deploy.sh run: ${CUSTOM_MVN:-mvn}, which may carry args (the repo's CI
# uses `mvn -B -ntp`).

# Print the Java version Maven runs on with JAVA_HOME=<home> (e.g. 1.8.0_512), or nothing when it cannot
# be read. sed quits on the first match instead of piping into head, so no stage of the pipeline is
# killed by SIGPIPE.
mvn_java_version() {
  local home="$1"
  local -a mvn=(${CUSTOM_MVN:-mvn})
  { JAVA_HOME="$home" "${mvn[@]}" -v 2>/dev/null || true; } | sed -n '/[Jj]ava version:/{s/.*[Jj]ava version: *\([^, ]*\).*/\1/p;q;}'
}

# Die unless Maven runs on JDK <jdk> with JAVA_HOME=<home>.
require_maven_jdk() {
  local stage="$1" home="$2" jdk="$3" v got
  v="$(mvn_java_version "$home")"
  case "$v" in
    1.8.*) got=8 ;;
    "")    die "$stage: could not determine the Java version from '${CUSTOM_MVN:-mvn} -v' with JAVA_HOME=$home" ;;
    *)     got="${v%%.*}" ;;
  esac
  [ "$got" = "$jdk" ] \
    || die "$stage: Maven runs on Java $v with JAVA_HOME=$home, not $jdk — set JAVA${jdk}_HOME to a JDK $jdk on this stage's command and re-run"
  pass "Maven runs on Java $v (JAVA_HOME=$home)"
}

# Die unless Maven runs on the release JDK of every given Flink version. Stage 00 checks this once, but
# an agent's shell may not keep JAVA8_HOME / JAVA11_HOME between commands, so every stage that runs
# Maven (02, 03, 04) checks it again before it builds anything.
# Usage: require_release_jdks <stage> <root> <flink minor>...
require_release_jdks() {
  local stage="$1" root="$2" m jdk home seen=" "
  shift 2
  for m in "$@"; do
    jdk="$(release_jdk "$root" "$m")" || die "$stage: no JDK requirement for flink $m in common.sh"
    case "$seen" in *" $jdk "*) continue ;; esac
    seen="$seen$jdk "
    home="$(release_java_home "$root" "$m")" || exit 1
    require_maven_jdk "$stage" "$home" "$jdk"
  done
}

# ---- clean working tree ------------------------------------------------------
# Stages 01-04 need a clean tree, untracked files included: the build would pick them up (an untracked
# source file gets compiled into the jar) while git-commit-id still stamps the tag commit. When the tree
# is dirty, list what is in the way and stop: what to do with those files is the user's decision.
# --untracked-files=normal overrides a user's status.showUntrackedFiles=no, which would otherwise hide
# them; core.quotePath=false prints non-ASCII paths as-is instead of octal escapes. Committing them is
# deliberately not offered: from 02 on, HEAD is the release branch or the detached release tag, and
# 02's checkout of the tag drops such a commit from the tree.
# Usage: require_clean_tree "$REPO_ROOT" "<why this stage needs a clean tree>"
require_clean_tree() {
  local root="$1" reason="$2" st line
  st="$(git -C "$root" -c core.quotePath=false status --porcelain --untracked-files=normal)"
  if [ -z "$st" ]; then
    pass "working tree is clean (no modified or untracked files)"
    return 0
  fi
  fail "working tree not clean:"
  while IFS= read -r line; do
    case "$line" in
      '??'*) printf '    untracked: %s\n' "${line:3}" >&2 ;;
      *)     printf '    modified:  %s\n' "${line:3}" >&2 ;;
    esac
  done <<<"$st"
  die "$reason — ask how to handle these: stash (git stash push -u -- <paths>, git stash pop after the release), remove, or release from a clean clone"
}

# ---- retry -------------------------------------------------------------------
# Run a command; if it fails, warn and run it once more, returning the second attempt's status. 03 uses it
# for build.sh: the first build after a dependency bump downloads new jars, and a download cut short by
# Maven Central fails that build while the code is fine. A real build error fails twice. The first attempt
# sits on the left of `&&`, so a caller under `set -e` gets the final status back instead of exiting.
# Usage: retry_once "<what>" <cmd> [args...]
retry_once() {
  local what="$1"; shift
  "$@" && return 0
  warn "$what failed — retrying once (a flaky dependency download is the usual cause)"
  "$@"
}

# Read git.commit.id from a properties stream on stdin. ".abbrev" is a different
# key (text after "id" is "." not "="), so this matches exactly one line.
prop_commit_id()    { sed -n 's/^git\.commit\.id=\(.*\)$/\1/p'; }
prop_build_version(){ sed -n 's/^git\.build\.version=\(.*\)$/\1/p'; }

# Path to the locally-installed stream-load SDK jar-with-dependencies that the connector shades in.
installed_sdk_jar() {
  local root="$1" repo ver
  repo="${MAVEN_REPO:-$HOME/.m2/repository}"
  ver="$(grep -m1 -oE '<version>[^<]+' "$root/starrocks-stream-load-sdk/pom.xml" | sed 's/.*>//')"
  printf '%s' "$repo/com/starrocks/starrocks-stream-load-sdk/$ver/starrocks-stream-load-sdk-$ver-jar-with-dependencies.jar"
}

# Assert the locally-installed SDK (the exact jar the connector build will shade) was built from
# <expected> commit. Dies otherwise. Used by 02 (after install) and 04 (right before deploy).
verify_installed_sdk() {
  local root="$1" expected="$2" jar id
  jar="$(installed_sdk_jar "$root")"
  [ -f "$jar" ] || die "installed SDK not found at $jar — run 02_install_sdk.sh"
  id="$(unzip -p "$jar" stream-load-sdk-git.properties 2>/dev/null | prop_commit_id)"
  [ "$id" = "$expected" ] || die "installed SDK commit=${id:-none} != tag $expected — the local 1.1-SNAPSHOT changed; re-run 02_install_sdk.sh on the tag"
}

# Make `bash build.sh` / `bash deploy.sh` (which honor CUSTOM_MVN) suppress SNAPSHOT updates, so the
# build resolves the locally-installed SDK instead of refreshing 1.1-SNAPSHOT from a remote repo —
# otherwise a verified-then-published jar could shade a different SDK. Points CUSTOM_MVN at a tiny
# wrapper that appends -nsu. Call before invoking build.sh / deploy.sh.
pin_local_snapshots() {
  local wrap
  local -a base
  # CUSTOM_MVN may carry args (the repo's CI uses `mvn -B -ntp`); split into command+args so the
  # wrapper re-emits each token instead of treating the whole string as one executable name. Each
  # token is %q-quoted; "$@" and -nsu stay literal so they apply at call time.
  base=(${CUSTOM_MVN:-mvn})
  wrap="$(mktemp -d)/mvn"
  { printf '#!/usr/bin/env bash\n'
    printf 'exec'
    printf ' %q' "${base[@]}"
    printf ' "$@" -nsu\n'
  } > "$wrap"
  chmod +x "$wrap"
  export CUSTOM_MVN="$wrap"
  info "Pinned SNAPSHOT resolution to the local repo (-nsu) for build/deploy"
}
