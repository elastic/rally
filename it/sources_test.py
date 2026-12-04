# Licensed to Elasticsearch B.V. under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Elasticsearch B.V. licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# 	http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
import json

import it
from esrally.utils import process


@it.random_rally_config
def test_sources_default_java_build(cfg, free_benchmark_http_port: int):
    assert (
        it.race(
            cfg,
            f"--revision=latest --track=geonames --test-mode  --target-hosts=127.0.0.1:{free_benchmark_http_port} "
            f"--challenge=append-no-conflicts --car=4gheap,basic-license --elasticsearch-plugins=analysis-icu",
        )
        == 0
    )


@it.random_rally_config
def test_sources_from_sources_pipeline_java(cfg, free_benchmark_http_port: int):
    assert (
        it.race(
            cfg,
            f"--pipeline=from-sources --track=geonames --test-mode --target-hosts=127.0.0.1:{free_benchmark_http_port} "
            f'--challenge=append-no-conflicts-index-only --car="4gheap,basic-license,ea"',
        )
        == 0
    )


@it.random_rally_config
def test_sources_revision_with_docker_build_method(cfg, free_benchmark_http_port: int):
    # This fixed revision (a3b6165b) is 9.2.0-SNAPSHOT, which bundles JDK 24. Elasticsearch runs on that bundled JDK, as no
    # --runtime-jdk is given. When changing the revision, check its bundled JDK: revisions that bundle JDK 18.0.1.1
    # do not start on the CI hosts (NullPointerException in CgroupInfo).
    # The timestamp must include a time and timezone: git fills in the current time of day for a bare date, so the
    # resolved commit would depend on when the test runs, and some commits of that day cannot be built (no gradlew).
    assert (
        it.race(
            cfg,
            f"--revision=@2025-07-07T14:30:00Z --track=geonames --test-mode  --target-hosts=127.0.0.1:{free_benchmark_http_port} "
            f"--challenge=append-no-conflicts --car=4gheap,basic-license --elasticsearch-plugins=analysis-icu "
            f"--source-build-method=docker",
        )
        == 0
    )


@it.random_rally_config
def test_sources_from_sources_pipeline_docker(cfg, free_benchmark_http_port: int):
    # Builds the revision that the previous test checked out (9.2.0-SNAPSHOT), but runs Elasticsearch on a local JDK 21
    # instead of the bundled JDK 24, to cover --runtime-jdk=<major>.
    assert (
        it.race(
            cfg,
            f"--pipeline=from-sources --track=geonames --test-mode --target-hosts=127.0.0.1:{free_benchmark_http_port} "
            f"--source-build-method=docker --challenge=append-no-conflicts-index-only "
            f'--car="4gheap,basic-license,ea" --runtime-jdk=21',
        )
        == 0
    )


@it.random_rally_config
def test_build_es_and_plugin_with_docker(cfg):
    assert (
        it.esrally(
            cfg,
            "build --source-build-method=docker --revision=latest --target-arch aarch64 --target-os linux "
            "--elasticsearch-plugins=analysis-icu --quiet",
        )
        == 0
    )


@it.random_rally_config
def test_build_es(cfg):
    assert (
        it.esrally(
            cfg,
            "build --revision=latest --target-arch aarch64 --target-os linux --quiet",
        )
        == 0
    )


def test_build_es_linux_aarch64_output():
    def run_command(target_os, target_arch):
        try:
            output = process.run_subprocess_with_output(
                f"esrally build --revision=latest --target-arch {target_arch} --target-os {target_os} --quiet"
            )
            print(output)
            elasticsearch = json.loads("".join(output))["elasticsearch"]
            assert f"{target_os}-{target_arch}" in elasticsearch

        except BaseException as e:
            raise AssertionError(f"Failed to build Elasticsearch for [{target_os}, {target_arch}].", e)

    run_command("linux", "aarch64")
    run_command("linux", "x86_64")
