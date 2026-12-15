#!/usr/bin/env bash
# 02_install_sdk.sh <version>  — checkout the tag, install the stream-load SDK from it.
#
# The connector shades starrocks-stream-load-sdk:1.1-SNAPSHOT into its jar. If
# that SDK isn't installed locally from THIS tag, Maven may pull a stale
# 1.1-SNAPSHOT from the configured snapshot repo, and the connector jar would
# ship an SDK built from a different commit. Installing it here from the tag,
# then verifying the installed artifact's commit, pins the SDK to this release.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

VERSION="${1:-}"
[ -n "$VERSION" ] || die "usage: 02_install_sdk.sh <version>   e.g. 02_install_sdk.sh 1.2.15"
REPO_ROOT="$(resolve_repo)"
TAG="v$VERSION"
# CUSTOM_MVN may carry args (the repo's CI uses `mvn -B -ntp`); split into command+args like common.sh
# does, so invoking "${MVN[@]}" doesn't try to exec a binary literally named "mvn -B -ntp".
MVN=(${CUSTOM_MVN:-mvn})
MAVEN_REPO="${MAVEN_REPO:-$HOME/.m2/repository}"
cd "$REPO_ROOT"
SDK_JAVA_HOME="$(sdk_java_home "$REPO_ROOT")"
require_maven_jdk 02 "$SDK_JAVA_HOME" "$(java_major "$SDK_JAVA_HOME")"   # the SDK installed here is shaded into the release jars (see lib.sh)

git rev-parse -q --verify "refs/tags/$TAG" >/dev/null || die "tag $TAG not found — run 01_tag.sh first"
require_clean_tree "$REPO_ROOT" "the tag must be checked out from a clean tree"

info "Checking out $TAG (detached HEAD) so all builds carry the tag's commit"
git checkout --quiet "$TAG"
EXPECTED_COMMIT="$(git rev-parse HEAD)"

info "Installing the stream-load SDK from the tag into $MAVEN_REPO (on JDK $(java_major "$SDK_JAVA_HOME"), the oldest connector runtime)"
( cd starrocks-stream-load-sdk && JAVA_HOME="$SDK_JAVA_HOME" "${MVN[@]}" clean install -DskipTests )

# Verify the artifact the connector build will actually shade in.
verify_installed_sdk "$REPO_ROOT" "$EXPECTED_COMMIT"
pass "installed SDK commit matches the tag ($EXPECTED_COMMIT)"

echo
info "${C_GRN}SDK installed and pinned to $TAG${C_RST}. Next: scripts/03_build_verify.sh"
