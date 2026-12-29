#!/usr/bin/env bash

# Licensed to Elasticsearch B.V. under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Elasticsearch B.V. licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#	http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# fail this script immediately if any command fails with a non-zero exit code
set -eu

if [[ $# -ne 1 ]]; then
    echo "Usage: $0 RELEASE_VERSION, e.g. $0 2.14.0"
    exit 1
fi

RELEASE_VERSION=$1

if [[ ! ${RELEASE_VERSION} =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "ERROR: [${RELEASE_VERSION}] is not a release version of the form X.Y.Z"
    exit 1
fi

if git rev-parse --quiet --verify "refs/tags/${RELEASE_VERSION}" > /dev/null; then
    echo "ERROR: tag [${RELEASE_VERSION}] already exists"
    exit 1
fi

if [[ -n $(git status --porcelain --untracked-files=no) ]]; then
    echo "ERROR: the working tree has uncommitted changes"
    exit 1
fi

echo "============================="
echo "Preparing Rally release $RELEASE_VERSION"
echo "============================="

echo "Updating changelog"
# Links each fragment in changelog.d/ to its pull request, then runs `scriv collect`,
# which adds them to CHANGELOG.md and deletes them. It changes nothing if a fragment is invalid.
uv run python3 changelog.py collect "${RELEASE_VERSION}"

echo "Updating author information"
git log --format='%aN' | sort -fu > AUTHORS

# The version is not stored in the repository: hatch-vcs computes it from the tag
# that is pushed once this commit is merged.
git commit -a -m "Prepare release $RELEASE_VERSION"

echo ""
echo "===================="
echo "Please open a pull request for ${RELEASE_VERSION}"
echo "===================="
