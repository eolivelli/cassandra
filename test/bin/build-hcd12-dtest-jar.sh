#!/usr/bin/env bash
#
# Copyright IBM Corp.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Builds the in-JVM dtest jar of HCD 1.2 (branch hcd-1.2.3, Cassandra 4.0 line) and puts it into
# build/ of this checkout, where the DSE 6 compatibility tests under
# test/distributed/org/apache/cassandra/distributed/test/dsecompat/ find it (see DseDialectTestBase).
#
#   test/bin/build-hcd12-dtest-jar.sh [<ref>]        default ref: origin/hcd-1.2.3
#
# A ref of the form origin/<branch> is fetched from origin first; if the fetch fails, the local ref is built.
#
# Environment:
#   JAVA11_HOME     the JDK 11 to build with; without it, JAVA_HOME if set, else the java on the PATH, must be a JDK 11
#   HCD12_WORKTREE  the git worktree <ref> is checked out and built in; default: build-hcd12/ next to build/, which
#                   `ant realclean` leaves alone (git ignores it)
#
# Takes about ten minutes the first time.
set -euo pipefail

REF=${1:-origin/hcd-1.2.3}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
WORK=${HCD12_WORKTREE:-$ROOT/build-hcd12}

# ant runs on JAVA_HOME when it is set, so that is the JDK to check
if [ -n "${JAVA11_HOME:-}" ]; then
  JAVA_HOME=$JAVA11_HOME
elif [ -z "${JAVA_HOME:-}" ]; then
  JAVA_BIN=$(command -v java) || { echo "No java on the PATH: set JAVA11_HOME to a JDK 11" >&2; exit 1; }
  JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$JAVA_BIN")")")
fi
export JAVA_HOME
export PATH=$JAVA_HOME/bin:$PATH
if [ ! -x "$JAVA_HOME/bin/java" ]; then
  echo "$JAVA_HOME/bin/java not found: set JAVA11_HOME to a JDK 11" >&2
  exit 1
fi
JAVA_VERSION=$("$JAVA_HOME/bin/java" -version 2>&1) || true
case "$JAVA_VERSION" in
  *'version "11'*) ;;
  *) echo "A JDK 11 is required (set JAVA11_HOME); $JAVA_HOME is: ${JAVA_VERSION%%$'\n'*}" >&2
     exit 1 ;;
esac

cd "$ROOT"
case "$REF" in
  origin/*)
    if ! git fetch -q origin "${REF#origin/}"; then
      echo "WARNING: could not fetch ${REF#origin/} from origin, building the local $REF" >&2
    fi ;;
esac
if [ -e "$WORK/.git" ]; then
  git -C "$WORK" checkout -q --detach "$REF"
else
  # -f: a worktree whose directory was deleted by hand is still registered, and add refuses its path without it
  git worktree add -f --detach "$WORK" "$REF"
fi

echo "==> building the HCD 1.2 dtest jar from $REF in $WORK"
(cd "$WORK" && ant dtest-jar)
JARS=("$WORK"/build/dtest-*.jar)
if [ ${#JARS[@]} -ne 1 ] || [ ! -f "${JARS[0]}" ]; then
  echo "Expected one dtest jar in $WORK/build, found: ${JARS[*]}; remove the stale ones and run again" >&2
  exit 1
fi
JAR=${JARS[0]}
mkdir -p "$ROOT/build"

# The HCD 1.2 dtest jar merges a signed dependency (META-INF/ECLIPSE_.SF/.RSA); the JDK then refuses every class
# in the jar ("Invalid signature file digest"). Repack it without the signature files, as this build's own
# dtest jar target already does.
REPACK=$(mktemp -d)
trap 'rm -rf "$REPACK"' EXIT
(cd "$REPACK" && jar xf "$JAR" && rm -f META-INF/*.SF META-INF/*.RSA META-INF/*.DSA META-INF/*.EC \
   && jar cfm "$ROOT/build/$(basename "$JAR")" META-INF/MANIFEST.MF .)
echo "==> $(basename "$JAR") repacked into $ROOT/build/"
