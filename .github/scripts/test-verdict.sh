#!/usr/bin/env bash
#
# Copyright © 2026 DataSQRL (contact@datasqrl.com)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Passes only when every test each module registered with the coordinator reached PASSED, SKIPPED or ABORTED.
set -euo pipefail

if [ -z "${COORDINATOR_URL:-}" ]; then
  echo "No shard coordinator configured, so the integration test jobs ran unsharded and their results are the gate"
  exit 0
fi
: "${COORDINATOR_TOKEN:?CI_COORDINATOR_TOKEN is required with SHARD_COORDINATOR_URL}"
: "${SESSION_ID:?SESSION_ID is required}"

body=$(mktemp)
trap 'rm -f "$body"' EXIT

artifact_id() {
  python3 -c 'import sys, xml.etree.ElementTree as ET
ns = {"m": "http://maven.apache.org/POM/4.0.0"}
print(ET.parse(sys.argv[1]).getroot().find("m:artifactId", ns).text)' "$1/pom.xml"
}

fetch() {
  local deadline=$(( $(date +%s) + 300 )) status
  while :; do
    status=$(curl -sS -o "$body" -w '%{http_code}' --max-time 30 \
      -H "Authorization: Bearer ${COORDINATOR_TOKEN}" "${COORDINATOR_URL}/sessions/$1") || status=000
    case "$status" in
      200|404|401|403) echo "$status"; return ;;
    esac
    if [ "$(date +%s)" -ge "$deadline" ]; then
      echo "$status"
      return
    fi
    sleep 5
  done
}

failed=0
modules=$(git ls-files '*/src/test/java/*IT.java' | sed 's|/src/test/java/.*||' | sort -u)
for module in $modules; do
  session="${SESSION_ID}-$(artifact_id "$module")"
  status=$(fetch "$session")
  if [ "$status" != 200 ]; then
    echo "::error::${module}: the coordinator answered HTTP ${status} for session ${session}"
    failed=1
    continue
  fi
  registered=$(jq -r '.registeredCount' "$body")
  ok=$(jq -r '[.tests[] | select(.state | IN("PASSED","SKIPPED","ABORTED"))] | length' "$body")
  echo "${module}: ${ok}/${registered} tests passed, skipped or aborted"
  jq -r '.tests[] | select(.state == "PASSED" and ([.records[]? | select(.outcome == "FAILED")] | length > 0))
    | "::warning::\(.testId) passed only after failing"' "$body"
  if [ "$registered" -le 0 ] || [ "$ok" -ne "$registered" ]; then
    jq -r '.tests[] | select(.state | IN("PASSED","SKIPPED","ABORTED") | not)
      | "::error::\(.testId) state=\(.state) last_failure=\(.records | map(select(.outcome == "FAILED")) | last | .reason // "none recorded")"' "$body"
    failed=1
  fi
done

if [ -z "$modules" ]; then
  echo "::error::No *IT.java found to look up a coordinator session for"
  exit 1
fi
exit "$failed"
