#!/bin/bash
# Copyright 2025 TiDB Cloud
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

set -e

CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-./target}
LAKE_USER=${LAKE_USER:-root}
LAKE_PASSWORD=${LAKE_PASSWORD:-}
LAKE_HOST=${LAKE_HOST:-localhost}
LAKE_PORT=${LAKE_PORT:-8000}
QUERY_RESULT_FORMAT=${QUERY_RESULT_FORMAT:-json}

FILTER=${1:-}

cargo build --bin lakesql

export LAKESQL_DSN="lake://${LAKE_USER}:${LAKE_PASSWORD}@${LAKE_HOST}:${LAKE_PORT}/?sslmode=disable&presign=on&presign_allow_private=true&query_result_format=${QUERY_RESULT_FORMAT}"
export LAKESQL="${CARGO_TARGET_DIR}/debug/lakesql"

echo "==> Testing REST API handler (${QUERY_RESULT_FORMAT})"
for tf in cli/tests/*.{sql,sh} cli/tests/http/*.{sql,sh}; do
	[[ -e "$tf" ]] || continue
	if [[ -n "$FILTER" && ! $tf =~ $FILTER ]]; then
		continue
	fi

	echo "    Running test -- ${tf}"
	suite="${tf%.*}"
	if [[ $tf == *.sh ]]; then
		bash "${tf}" >"${suite}.output" 2>&1 || true
	else
		"${LAKESQL}" --output tsv <"${tf}" >"${suite}.output" 2>&1 || true
	fi
	diff "${suite}.output" "${suite}.result"
	rm -f "${suite}.output"
done

echo "--> REST API tests passed"
echo
