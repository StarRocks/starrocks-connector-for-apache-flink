#!/usr/bin/env bash
# verify_jar.sh — strict validation of ONE connector jar.
#
# This is the gate that protects the irreversible deploy. A deployed jar can
# never be changed, so before publishing (stage 03, on the locally-built jar)
# and after publishing (stage 05, on the jar downloaded from Maven Central) we
# prove the jar is exactly what the tag should produce.
#
# Usage: verify_jar.sh <jar> <expected_commit> [expected_version]
#   <jar>              path to the shaded connector jar (NOT original-/sources/javadoc)
#   <expected_commit>  full 40-char git SHA the jar must have been built from (the tag commit)
#   [expected_version] e.g. 1.2.15_flink-1.18 ; if given, git.build.version must equal it
#
# Exit 0 only if EVERY check passes.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

JAR="${1:-}"; EXPECTED_COMMIT="${2:-}"; EXPECTED_VERSION="${3:-}"
[ -n "$JAR" ] && [ -n "$EXPECTED_COMMIT" ] || die "usage: verify_jar.sh <jar> <expected_commit> [expected_version]"

CONN_PROP=starrocks-connector-git.properties   # written by the connector module
SDK_PROP=stream-load-sdk-git.properties        # written by the SDK module, only present if the SDK jar was shaded in
SDK_CLASS_PATH='com/starrocks/data/load/stream/' # SDK's own classes — sanity that the SDK really got bundled

ok=0; bad=0
yes(){ pass "$1"; ok=$((ok+1)); }
no(){  fail "$1"; bad=$((bad+1)); }

case "$(basename "$JAR")" in
  original-*|*-sources.jar|*-javadoc.jar)
    die "$(basename "$JAR") is not the primary shaded jar (looks like original-/sources/javadoc)" ;;
esac
[ -f "$JAR" ] || die "jar not found: $JAR"

info "Verifying $(basename "$JAR")  (expect commit ${EXPECTED_COMMIT:0:12}…)"
list="$(unzip -l "$JAR")" || die "cannot read jar: $JAR"

# --- connector fingerprint --------------------------------------------------
conn="$(unzip -p "$JAR" "$CONN_PROP" 2>/dev/null || true)"
if [ -z "$conn" ]; then
  no "$CONN_PROP missing from jar"
else
  yes "$CONN_PROP present"
  conn_ver="$(printf '%s\n' "$conn" | prop_build_version)"
  conn_id="$(printf '%s\n' "$conn" | prop_commit_id)"
  case "$conn_ver" in
    "")          no "connector git.build.version missing" ;;
    *SNAPSHOT*)  no "connector git.build.version is a SNAPSHOT: $conn_ver  (you are about to release a snapshot build!)" ;;
    *)           yes "connector git.build.version is a release: $conn_ver" ;;
  esac
  if [ "$conn_id" = "$EXPECTED_COMMIT" ]; then yes "connector git.commit.id matches the tag"
  else no "connector git.commit.id=$conn_id != expected $EXPECTED_COMMIT"; fi
fi

# --- bundled SDK fingerprint ------------------------------------------------
# This is the subtle one: the SDK is shaded into the connector jar. If a stale
# 1.1-SNAPSHOT was pulled from a remote repo instead of the tag's SDK, the jar
# looks fine but carries a different SDK commit. Catch that here.
sdk="$(unzip -p "$JAR" "$SDK_PROP" 2>/dev/null || true)"
if [ -z "$sdk" ]; then
  no "$SDK_PROP missing — the stream-load SDK was not bundled"
else
  yes "$SDK_PROP present (SDK bundled)"
  sdk_id="$(printf '%s\n' "$sdk" | prop_commit_id)"
  if [ "$sdk_id" = "$EXPECTED_COMMIT" ]; then yes "bundled SDK git.commit.id matches the tag"
  else no "bundled SDK git.commit.id=$sdk_id != expected $EXPECTED_COMMIT  (wrong/stale SDK shaded in — re-run 02_install_sdk.sh on the tag)"; fi
fi

# Pure-bash substring test (no pipe): grep -q would SIGPIPE the producer and,
# under `set -o pipefail`, make a found match look like a failure.
case "$list" in
  *"$SDK_CLASS_PATH"*) yes "SDK classes present ($SDK_CLASS_PATH)" ;;
  *)                   no  "SDK classes ($SDK_CLASS_PATH) not found in jar" ;;
esac

# --- build JDK ---------------------------------------------------------------
# Each Flink version must be built on its release JDK (see release_jdk in lib.sh): JDK 8 for Flink 1.x,
# JDK 11 for Flink 2.x. The MANIFEST records the JDK Maven ran on: maven-jar-plugin < 3.2 (Maven 3.8's
# default) writes `Build-Jdk: 1.8.0_x`; 3.2 and later (Maven 3.9's default) write only `Build-Jdk-Spec`,
# the java.specification.version, which is `1.8` on JDK 8 and `11` on JDK 11. Build-Jdk decides when
# present; a jar with neither entry cannot prove its JDK and fails. The Flink version comes from
# [expected_version], or else from the jar's name.
# Every stage of these pipelines reads to EOF (no early-exiting `q`/head), so a MANIFEST bigger than a
# pipe buffer cannot kill a stage with SIGPIPE under `pipefail`; a missing MANIFEST reads as empty.
flink_minor="$(basename "${EXPECTED_VERSION:-$JAR}" .jar)"
flink_minor="${flink_minor##*_flink-}"
flink_minor="${flink_minor%-SNAPSHOT}"
jdk="$(release_jdk "$(resolve_repo)" "$flink_minor" 2>/dev/null || true)"
case "$jdk" in 8) jdk_spec=1.8 ;; *) jdk_spec="$jdk" ;; esac
manifest="$(unzip -p "$JAR" META-INF/MANIFEST.MF 2>/dev/null | tr -d '\r' || true)"
mf_value() { printf '%s\n' "$manifest" | sed -n "s/^$1: *//p" | sed -n 1p; }
build_jdk="$(mf_value Build-Jdk)"
build_jdk_spec="$(mf_value Build-Jdk-Spec)"
if [ -z "$jdk" ]; then
  no "cannot tell the release JDK of flink '$flink_minor' — pass the expected version, e.g. 1.2.15_flink-1.18"
elif [ -n "$build_jdk" ]; then
  case "$build_jdk" in
    "$jdk_spec"|"$jdk_spec".*) yes "built on JDK $jdk (Build-Jdk: $build_jdk)" ;;
    *) no "built with Build-Jdk: $build_jdk, not $jdk_spec — rebuild on JDK $jdk (set JAVA${jdk}_HOME)" ;;
  esac
elif [ -n "$build_jdk_spec" ]; then
  case "$build_jdk_spec" in
    "$jdk_spec") yes "built on JDK $jdk (Build-Jdk-Spec: $build_jdk_spec)" ;;
    *) no "built with Build-Jdk-Spec: $build_jdk_spec, not $jdk_spec — rebuild on JDK $jdk (set JAVA${jdk}_HOME)" ;;
  esac
else
  no "MANIFEST has no Build-Jdk or Build-Jdk-Spec — cannot prove the jar was built on JDK $jdk"
fi

# --- optional exact version --------------------------------------------------
if [ -n "$EXPECTED_VERSION" ]; then
  if [ "${conn_ver:-}" = "$EXPECTED_VERSION" ]; then yes "version == $EXPECTED_VERSION"
  else no "git.build.version=${conn_ver:-<none>} != expected $EXPECTED_VERSION"; fi
fi

echo
if [ "$bad" -eq 0 ]; then
  info "${C_GRN}ALL $ok CHECKS PASSED${C_RST} — $(basename "$JAR")"
  exit 0
else
  die "$bad check(s) FAILED, $ok passed — DO NOT DEPLOY $(basename "$JAR")"
fi
