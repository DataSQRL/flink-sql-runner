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

# Rewrites the checksums of the DuckDB extensions in the runner image, for the duckdb.version of
# the root pom.xml. Run it after a bump of duckdb.version, when the image build reports a
# checksum that differs, or to add an extension to the image.
#
# Usage: scripts/update-duckdb-extension-checksums.sh [extension...]
#   default: the extensions that the file lists now

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

checksums="flink-sql-runner/src/main/docker/duckdb-extensions.sha256"
platforms=(linux_amd64 linux_arm64)

# The JDBC driver's version is DuckDB's version plus a fourth number for the driver itself.
jdbc_version="$(sed -n 's|.*<duckdb.version>\(.*\)</duckdb.version>.*|\1|p' pom.xml)"
duckdb_version="v$(echo "$jdbc_version" | cut -d. -f1-3)"

extensions=("$@")
if [[ ${#extensions[@]} -eq 0 ]]; then
  while read -r extension; do
    extensions+=("$extension")
  done < <(sed -n 's|^[0-9a-f]\{64\}  .*/\(.*\)\.duckdb_extension\.gz$|\1|p' "$checksums" | awk '!seen[$0]++')
fi
if [[ ${#extensions[@]} -eq 0 ]]; then
  echo "No extensions given and none listed in $checksums" >&2
  exit 1
fi

new="$(mktemp)"
trap 'rm -f "$new"' EXIT

cat >"$new" <<'HEADER'
# SHA-256 of the DuckDB extensions in the runner image, as extensions.duckdb.org serves them.
# The Dockerfile installs the extensions listed here for its DuckDB version and platform. DuckDB
# can publish a new build of an extension under the same URL, so it refuses a download that does
# not match.
# scripts/update-duckdb-extension-checksums.sh rewrites this file.
HEADER

for platform in "${platforms[@]}"; do
  for extension in "${extensions[@]}"; do
    file="$duckdb_version/$platform/$extension.duckdb_extension.gz"
    sha256="$(curl -fsSL "https://extensions.duckdb.org/$file" | sha256sum | cut -d' ' -f1)"
    printf '%s  %s\n' "$sha256" "$file" >>"$new"
  done
done

cat "$new" >"$checksums"
echo "Wrote $checksums for DuckDB $duckdb_version: ${extensions[*]}"
