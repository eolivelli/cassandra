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
# Needs a JDK 11 (JAVA11_HOME, or a JDK 11 on the PATH) and about ten minutes the first time.
set -euo pipefail

REF=${1:-origin/hcd-1.2.3}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
WORK=${HCD12_WORKTREE:-$ROOT/build/hcd-1.2-worktree}

if [ -n "${JAVA11_HOME:-}" ]; then
  export JAVA_HOME=$JAVA11_HOME
  export PATH=$JAVA_HOME/bin:$PATH
fi
if ! java -version 2>&1 | grep -q 'version "11'; then
  echo "A JDK 11 is required (set JAVA11_HOME); found: $(java -version 2>&1 | head -1)" >&2
  exit 1
fi

cd "$ROOT"
git fetch -q origin hcd-1.2.3 2>/dev/null || true
if [ ! -d "$WORK/.git" ] && [ ! -f "$WORK/.git" ]; then
  git worktree add --detach "$WORK" "$REF"
else
  git -C "$WORK" checkout -q --detach "$REF"
fi

echo "==> building the HCD 1.2 dtest jar from $REF in $WORK"
(cd "$WORK" && ant -Dno-checkstyle=true -Drat.skip=true dtest-jar)
JAR=$(ls "$WORK"/build/dtest-*.jar | head -1)
mkdir -p "$ROOT/build"

# The HCD 1.2 dtest jar merges a signed dependency (META-INF/ECLIPSE_.SF/.RSA); the JDK then refuses every class
# in the jar ("Invalid signature file digest"). Repack it without the signature files, as this build's own
# dtest jar target already does.
REPACK=$(mktemp -d)
(cd "$REPACK" && jar xf "$JAR" && rm -f META-INF/*.SF META-INF/*.RSA META-INF/*.DSA META-INF/*.EC \
   && jar cfm "$ROOT/build/$(basename "$JAR")" META-INF/MANIFEST.MF .)
rm -rf "$REPACK"
echo "==> $(basename "$JAR") repacked into $ROOT/build/"
