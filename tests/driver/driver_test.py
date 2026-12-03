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

import asyncio
import collections
import copy
import io
import logging
import threading
import time
import zlib
from datetime import datetime
from unittest import mock

import elastic_transport
import elasticsearch
import pytest

from esrally import config, exceptions, metrics, profiling, track
from esrally.driver import driver, runner, scheduler
from esrally.driver.driver import ApiKey, ClientContext
from esrally.track import params
from esrally.utils import opts
from esrally.utils.error_behavior import OnErrorBehavior


class DriverTestParamSource:
    def __init__(self, track=None, params=None, **kwargs):
        if params is None:
            params = {}
        self._indices = track.indices
        self._params = params
        self._current = 1
        self._total = params.get("size")
        self.infinite = self._total is None

    def partition(self, partition_index, total_partitions):
        return self

    @property
    def percent_completed(self):
        if self.infinite:
            return None
        return self._current / self._total

    def params(self):
        if not self.infinite and self._current > self._total:
            raise StopIteration()
        self._current += 1
        return self._params


class TestEsClients:
    def test_returns_default_client(self):
        default_client = object()
        clients = driver.EsClients({"other": object(), "default": default_client})

        assert clients.default is default_client

    def test_returns_first_client_when_default_is_missing(self):
        first_client = object()
        clients = driver.EsClients({"first": first_client, "second": object()})

        assert clients.default is first_client

    def test_returns_none_when_empty(self):
        assert driver.EsClients().default is None

    def test_shallow_copy_can_be_mutated_without_changing_original(self):
        local_client = object()
        remote_client = object()
        clients = driver.EsClients({"local": local_client, "remote": remote_client})

        remaining_clients = copy.copy(clients)

        assert remaining_clients.pop("local") is local_client
        assert remaining_clients == {"remote": remote_client}
        assert clients == {"local": local_client, "remote": remote_client}


class TestDriver:
    class Holder:
        def __init__(self, all_hosts=None, all_client_options=None):
            self.all_hosts = all_hosts
            self.all_client_options = all_client_options
            self.uses_static_responses = False

        @property
        def default_or_first(self):
            if not self.all_client_options:
                return {}
            return self.all_client_options.get("default") or next(iter(self.all_client_options.values()), {})

    class StaticClientFactory:
        PATCHER = None

        def __init__(self, *args, **kwargs):
            TestDriver.StaticClientFactory.PATCHER = mock.patch("elasticsearch.Elasticsearch")
            self.es = TestDriver.StaticClientFactory.PATCHER.start()
            self.es.indices.stats.return_value = {"mocked": True}
            self.es.cat.master.return_value = {"mocked": True}
            self.es.security.create_api_key.side_effect = [
                {"id": "abc", "api_key": "123"},
                {"id": "def", "api_key": "456"},
                {"id": "ghi", "api_key": "789"},
                {"id": "jkl", "api_key": "012"},
            ]

        def create(self):
            return self.es

        @classmethod
        def close(cls):
            TestDriver.StaticClientFactory.PATCHER.stop()

    class StaticServerlessClientFactory:
        PATCHER = None

        def __init__(self, *args, **kwargs):
            TestDriver.StaticClientFactory.PATCHER = mock.patch("elasticsearch.Elasticsearch")
            self.es = TestDriver.StaticClientFactory.PATCHER.start()
            self.es.info.return_value = {
                "name": "serverless",
                "cluster_name": "serverless",
                "cluster_uuid": "4bbPT0Z6SsuODSz_vG1umA",
                "version": {
                    "number": "8.10.0",
                    "build_flavor": "serverless",
                    "build_type": "docker",
                    "build_hash": "5f626ea4014dc029b8ae3f0bca06944975bf2d80",
                    "build_date": "2023-10-31",
                    "build_snapshot": False,
                    "lucene_version": "9.7.0",
                    "minimum_wire_compatibility_version": "8.10.0",
                    "minimum_index_compatibility_version": "8.10.0",
                },
                "tagline": "You Know, for Search",
            }

        def create(self):
            return self.es

        @classmethod
        def close(cls):
            TestDriver.StaticClientFactory.PATCHER.stop()

    def setup_method(self, method):
        self.cfg = config.Config()
        self.cfg.add(config.Scope.application, "system", "env.name", "unittest")
        self.cfg.add(config.Scope.application, "system", "time.start", datetime(year=2017, month=8, day=20, hour=1, minute=0, second=0))
        self.cfg.add(config.Scope.application, "system", "race.id", "6ebc6e53-ee20-4b0c-99b4-09697987e9f4")
        self.cfg.add(config.Scope.application, "system", "available.cores", 8)
        self.cfg.add(config.Scope.application, "node", "root.dir", "/tmp")
        self.cfg.add(config.Scope.application, "track", "challenge.name", "default")
        self.cfg.add(config.Scope.application, "track", "params", {})
        self.cfg.add(config.Scope.application, "track", "test.mode.enabled", True)
        self.cfg.add(config.Scope.application, "telemetry", "devices", [])
        self.cfg.add(config.Scope.application, "telemetry", "params", {})
        self.cfg.add(config.Scope.application, "mechanic", "car.names", ["default"])
        if method == self.test_prepare_serverless_benchmark:  # pylint: disable=comparison-with-callable
            self.cfg.add(config.Scope.application, "mechanic", "skip.rest.api.check", False)
            self.cfg.add(config.Scope.application, "driver", "serverless.mode", True)
            self.cfg.add(config.Scope.application, "driver", "serverless.operator", True)
        else:
            self.cfg.add(config.Scope.application, "mechanic", "skip.rest.api.check", True)
        self.cfg.add(config.Scope.application, "client", "hosts", self.Holder(all_hosts={"default": ["localhost:9200"]}))
        self.cfg.add(config.Scope.application, "client", "options", self.Holder(all_client_options={"default": {}}))
        self.cfg.add(config.Scope.application, "driver", "load_driver_hosts", ["localhost"])
        self.cfg.add(config.Scope.application, "reporting", "datastore.type", "in-memory")

        default_challenge = track.Challenge(
            "default",
            default=True,
            schedule=[track.Task(name="index", operation=track.Operation("index", operation_type=track.OperationType.Bulk), clients=4)],
        )
        another_challenge = track.Challenge("other", default=False)
        self.track = track.Track(name="unittest", description="unittest track", challenges=[another_challenge, default_challenge])

    def teardown_method(self):
        patcher = self.StaticClientFactory.PATCHER
        if patcher is not None:
            patcher.stop()
            self.StaticClientFactory.PATCHER = None

    def create_test_driver_actor(self):
        client = "client_marker"
        attrs = {"create_client.return_value": client}
        return mock.Mock(**attrs)

    @mock.patch("esrally.utils.net.resolve")
    def test_start_benchmark_and_prepare_track(self, resolve):
        worker_id = [0, 1, 2, 3]
        # override load driver host
        self.cfg.add(config.Scope.applicationOverride, "driver", "load_driver_hosts", ["10.5.5.1", "10.5.5.2"])
        resolve.side_effect = ["10.5.5.1", "10.5.5.2"]

        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=self.StaticClientFactory)
        d.prepare_benchmark(t=self.track)

        driver_actor.prepare_track.assert_called_once_with(["10.5.5.1", "10.5.5.2"], self.cfg, self.track)
        d.start_benchmark()

        driver_actor.create_client.assert_has_calls(
            calls=[
                mock.call("10.5.5.1", d.config, worker_id[0]),
                mock.call("10.5.5.1", d.config, worker_id[1]),
                mock.call("10.5.5.2", d.config, worker_id[2]),
                mock.call("10.5.5.2", d.config, worker_id[3]),
            ]
        )

        # Did we start all load generators? There is no specific mock assert for this...
        assert driver_actor.start_worker.call_count == 4

    # mocking DriverActor.prepare_track() only to complete Driver.prepare_benchmark()
    @mock.patch.object(driver.DriverActor, "prepare_track")
    def test_prepare_serverless_benchmark(self, mock_method):
        driver_actor = driver.DriverActor
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=self.StaticServerlessClientFactory)
        d.prepare_benchmark(t=self.track)

        # is the static serverless version number overwritten while the build hash from the info API is kept?
        assert driver_actor.cluster_details == {
            "name": "serverless",
            "cluster_name": "serverless",
            "cluster_uuid": "4bbPT0Z6SsuODSz_vG1umA",
            "version": {
                "number": "serverless",  # <--- THIS
                "build_flavor": "serverless",
                "build_type": "docker",
                "build_hash": "5f626ea4014dc029b8ae3f0bca06944975bf2d80",
                "build_date": "2023-10-31",
                "build_snapshot": False,
                "lucene_version": "9.7.0",
                "minimum_wire_compatibility_version": "8.10.0",
                "minimum_index_compatibility_version": "8.10.0",
            },
            "tagline": "You Know, for Search",
        }

    def test_telemetry_disabled_for_multi_cluster(self):
        self.cfg.add(config.Scope.applicationOverride, "driver", "multi.cluster", True)

        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=self.StaticClientFactory)
        d.prepare_benchmark(t=self.track)

        assert d.telemetry.devices == []

    class RecordingClientFactory:
        instances = []
        build_flavor = "default"
        telemetry_operator = True
        reject_telemetry_credentials = False

        def __init__(self, hosts, client_options, distribution_version=None, distribution_flavor=None):
            self.client_options = dict(client_options)
            self.client = mock.MagicMock()
            flavor = type(self).build_flavor
            self.client.info.return_value = {
                "name": flavor,
                "cluster_name": flavor,
                "version": {"number": "8.15.0", "build_flavor": flavor, "build_hash": "5f626ea4014dc029b8ae3f0bca06944975bf2d80"},
            }
            operator = type(self).telemetry_operator if client_options.get("api_key") == "telemetry-key" else False
            self.client.perform_request.return_value = mock.Mock(body={"operator": operator})
            if type(self).reject_telemetry_credentials and client_options.get("api_key") == "telemetry-key":
                meta = elastic_transport.ApiResponseMeta(
                    status=401,
                    http_version="1.1",
                    headers=elastic_transport.HttpHeaders(),
                    duration=0.0,
                    node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
                )
                self.client.perform_request.side_effect = elasticsearch.AuthenticationException("unauthorized", meta, None)
            type(self).instances.append(self)

        def create(self):
            return self.client

        @classmethod
        def reset(cls, build_flavor="default", telemetry_operator=True, reject_telemetry_credentials=False):
            cls.instances = []
            cls.build_flavor = build_flavor
            cls.telemetry_operator = telemetry_operator
            cls.reject_telemetry_credentials = reject_telemetry_credentials

    def _use_recording_factory(self, build_flavor="default", telemetry_operator=True, reject_telemetry_credentials=False):
        # Avoid StaticClientFactory teardown stopping a patcher this test never started.
        self.StaticClientFactory.PATCHER = mock.Mock()
        self.RecordingClientFactory.reset(
            build_flavor=build_flavor, telemetry_operator=telemetry_operator, reject_telemetry_credentials=reject_telemetry_credentials
        )
        return self.RecordingClientFactory

    def _device(self, telemetry_devices, name):
        return next(device for device in telemetry_devices.devices if type(device).__name__ == name)

    def _invoked_on_benchmark_start(self, telemetry_devices):
        invoked = []
        for device in telemetry_devices.devices:
            device_name = type(device).__name__

            def record(name=device_name):
                invoked.append(name)

            device.on_benchmark_start = record
        telemetry_devices.on_benchmark_start()
        return invoked

    def test_no_auth_reuses_coordinator_client_for_telemetry(self):
        factory = self._use_recording_factory()
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=factory)
        d.prepare_benchmark(t=self.track)

        assert len(factory.instances) == 1
        assert "api_key" not in factory.instances[0].client_options
        assert "basic_auth_user" not in factory.instances[0].client_options
        benchmark_client = factory.instances[0].client
        assert d.default_sync_es_client is benchmark_client
        assert self._device(d.telemetry, "IndexStats").client is benchmark_client
        assert self._device(d.telemetry, "ClusterEnvironmentInfo").client is benchmark_client
        assert benchmark_client.perform_request.call_count == 0
        assert not self.cfg.exists("driver", "serverless.operator")
        assert "IndexStats" in self._invoked_on_benchmark_start(d.telemetry)

    @mock.patch("esrally.driver.driver.client.wait_for_rest_layer", return_value=True)
    def test_stateful_without_telemetry_options_reuses_benchmark_client(self, wait_for_rest_layer):
        self.cfg.add(config.Scope.applicationOverride, "mechanic", "skip.rest.api.check", False)
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "options",
            self.Holder(
                all_client_options={
                    "default": {"use_ssl": True, "timeout": 90, "basic_auth_user": "bench", "basic_auth_password": "secret"}
                }
            ),
        )
        factory = self._use_recording_factory()
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=factory)
        d.prepare_benchmark(t=self.track)

        assert len(factory.instances) == 1
        benchmark_client = factory.instances[0].client
        assert d.default_sync_es_client is benchmark_client
        assert self._device(d.telemetry, "IndexStats").client is benchmark_client
        assert self._device(d.telemetry, "ClusterEnvironmentInfo").client_options["basic_auth_user"] == "bench"
        assert driver_actor.target_auth_type == "basic"
        assert benchmark_client.perform_request.call_count == 0
        assert benchmark_client.nodes.info.call_count == 0
        assert not self.cfg.exists("driver", "serverless.operator")
        assert "IndexStats" in self._invoked_on_benchmark_start(d.telemetry)
        wait_for_rest_layer.assert_called_once_with(benchmark_client, max_attempts=40)

    @mock.patch("esrally.driver.driver.client.wait_for_rest_layer", return_value=True)
    def test_stateful_telemetry_options_use_separate_telemetry_client(self, wait_for_rest_layer):
        self.cfg.add(config.Scope.applicationOverride, "mechanic", "skip.rest.api.check", False)
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "options",
            self.Holder(
                all_client_options={
                    "default": {
                        "use_ssl": True,
                        "timeout": 90,
                        "basic_auth_user": "bench",
                        "basic_auth_password": "secret",
                        "create_api_key_per_client": True,
                    }
                }
            ),
        )
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "telemetry.options",
            opts.ClientOptions("api_key:'telemetry-key'", apply_defaults=False),
        )
        factory = self._use_recording_factory()
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=factory)
        d.prepare_benchmark(t=self.track)

        assert len(factory.instances) == 2
        benchmark_factory = factory.instances[0]
        telemetry_factory = factory.instances[1]
        assert benchmark_factory.client_options["basic_auth_user"] == "bench"
        assert benchmark_factory.client_options["create_api_key_per_client"] is True
        assert telemetry_factory.client_options["api_key"] == "telemetry-key"
        assert telemetry_factory.client_options["use_ssl"] is True
        assert telemetry_factory.client_options["timeout"] == 90
        assert "basic_auth_user" not in telemetry_factory.client_options
        assert "basic_auth_password" not in telemetry_factory.client_options
        assert "create_api_key_per_client" not in telemetry_factory.client_options
        assert "timeout" not in opts.ClientOptions("api_key:'telemetry-key'", apply_defaults=False).default_or_first
        assert d.default_sync_es_client is benchmark_factory.client
        assert self._device(d.telemetry, "IndexStats").client is telemetry_factory.client
        assert self._device(d.telemetry, "ClusterEnvironmentInfo").client is telemetry_factory.client
        assert self._device(d.telemetry, "ClusterEnvironmentInfo").client_options["basic_auth_user"] == "bench"
        assert driver_actor.target_auth_type == "basic"
        assert telemetry_factory.client.perform_request.call_count == 0
        assert telemetry_factory.client.nodes.info.call_count == 0
        assert not self.cfg.exists("driver", "serverless.operator")
        assert d.config.opts("client", "options").default_or_first["create_api_key_per_client"] is True
        assert "IndexStats" in self._invoked_on_benchmark_start(d.telemetry)
        wait_for_rest_layer.assert_called_once_with(benchmark_factory.client, max_attempts=40)

    def test_multi_cluster_does_not_create_telemetry_client(self):
        self.cfg.add(config.Scope.applicationOverride, "driver", "multi.cluster", True)
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "telemetry.options",
            opts.ClientOptions("api_key:'telemetry-key'", apply_defaults=False),
        )
        factory = self._use_recording_factory()
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=factory)
        d.prepare_benchmark(t=self.track)

        assert len(factory.instances) == 1
        assert d.telemetry.devices == []
        assert factory.instances[0].client.perform_request.call_count == 0

    def test_serverless_telemetry_operator_enables_internal_telemetry(self):
        self.cfg.add(config.Scope.applicationOverride, "driver", "serverless.mode", True)
        self.cfg.add(config.Scope.applicationOverride, "driver", "serverless.operator", False)
        self.cfg.add(config.Scope.applicationOverride, "mechanic", "skip.rest.api.check", False)
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "options",
            self.Holder(all_client_options={"default": {"use_ssl": True, "api_key": "benchmark-key"}}),
        )
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "telemetry.options",
            opts.ClientOptions("api_key:'telemetry-key'", apply_defaults=False),
        )
        factory = self._use_recording_factory(build_flavor="serverless", telemetry_operator=True)
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=factory)
        d.prepare_benchmark(t=self.track)

        assert self.cfg.opts("driver", "serverless.operator") is False
        assert d.telemetry.serverless_operator is True
        assert d.telemetry.serverless_mode is True
        assert driver_actor.target_auth_type == "api_key"
        assert driver_actor.cluster_details["version"]["build_hash"] == "5f626ea4014dc029b8ae3f0bca06944975bf2d80"
        environment = self._device(d.telemetry, "ClusterEnvironmentInfo")
        assert environment.client is factory.instances[1].client
        assert environment.client_options["api_key"] == "benchmark-key"
        assert factory.instances[0].client.perform_request.call_count == 0
        assert factory.instances[1].client.perform_request.call_count == 1
        invoked = self._invoked_on_benchmark_start(d.telemetry)
        assert "IndexStats" in invoked
        assert "ExternalEnvironmentInfo" in invoked
        assert "ClusterEnvironmentInfo" in invoked

    def test_serverless_non_operator_telemetry_skips_internal_telemetry(self):
        self.cfg.add(config.Scope.applicationOverride, "driver", "serverless.mode", True)
        self.cfg.add(config.Scope.applicationOverride, "driver", "serverless.operator", False)
        self.cfg.add(config.Scope.applicationOverride, "mechanic", "skip.rest.api.check", False)
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "options",
            self.Holder(all_client_options={"default": {"use_ssl": True, "api_key": "benchmark-key"}}),
        )
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "telemetry.options",
            opts.ClientOptions("api_key:'telemetry-key'", apply_defaults=False),
        )
        factory = self._use_recording_factory(build_flavor="serverless", telemetry_operator=False)
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=factory)
        d.prepare_benchmark(t=self.track)

        assert self.cfg.opts("driver", "serverless.operator") is False
        assert d.telemetry.serverless_operator is False
        assert driver_actor.cluster_details["version"]["build_hash"] == "5f626ea4014dc029b8ae3f0bca06944975bf2d80"
        invoked = self._invoked_on_benchmark_start(d.telemetry)
        assert "IndexStats" not in invoked
        assert "ExternalEnvironmentInfo" not in invoked
        assert "ClusterEnvironmentInfo" in invoked

    def test_serverless_rejected_telemetry_credentials_fail_fast(self):
        self.cfg.add(config.Scope.applicationOverride, "driver", "serverless.mode", True)
        self.cfg.add(config.Scope.applicationOverride, "driver", "serverless.operator", False)
        self.cfg.add(config.Scope.applicationOverride, "mechanic", "skip.rest.api.check", False)
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "options",
            self.Holder(all_client_options={"default": {"use_ssl": True, "api_key": "benchmark-key"}}),
        )
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "telemetry.options",
            opts.ClientOptions("api_key:'telemetry-key'", apply_defaults=False),
        )
        factory = self._use_recording_factory(build_flavor="serverless", reject_telemetry_credentials=True)
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=factory)

        with pytest.raises(
            exceptions.SystemSetupError, match=r"Invalid credentials in --telemetry-client-options: .*rejected the configured credentials"
        ):
            d.prepare_benchmark(t=self.track)

    @mock.patch("esrally.driver.driver.delete_api_keys")
    @mock.patch("esrally.driver.driver.client.create_api_key")
    def test_telemetry_client_does_not_change_per_client_api_keys(self, create_api_key, delete):
        create_api_key.side_effect = [
            {"id": "abc", "api_key": "123"},
            {"id": "def", "api_key": "456"},
            {"id": "ghi", "api_key": "789"},
            {"id": "jkl", "api_key": "012"},
        ]
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "options",
            self.Holder(
                all_client_options={
                    "default": {
                        "basic_auth_user": "bench",
                        "basic_auth_password": "secret",
                        "create_api_key_per_client": True,
                    }
                }
            ),
        )
        self.cfg.add(
            config.Scope.applicationOverride,
            "client",
            "telemetry.options",
            opts.ClientOptions("api_key:'telemetry-key'", apply_defaults=False),
        )
        factory = self._use_recording_factory()
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=factory)
        d.prepare_benchmark(t=self.track)
        # API-key creation runs after telemetry attaches. This test checks credential routing, not device probes.
        d.telemetry.on_benchmark_start = mock.Mock()
        d.telemetry.on_benchmark_stop = mock.Mock()
        d.start_benchmark()

        benchmark_client = factory.instances[0].client
        assert all(call.args[0] is benchmark_client for call in create_api_key.call_args_list)
        assert d.generated_api_key_ids == ["abc", "def", "ghi", "jkl"]
        assert "create_api_key_per_client" not in factory.instances[1].client_options

        d.currently_completed = 3
        d.current_step = 0
        d.metrics_store = mock.Mock()
        d.joinpoint_reached(
            worker_id=0, worker_local_timestamp=10, task_allocations=[driver.ClientAllocation(client_id=0, task=driver.JoinPoint(id=1))]
        )
        delete.assert_called_once_with(benchmark_client, d.generated_api_key_ids)

    def test_assign_drivers_round_robin(self):
        worker_id = [0, 1, 2, 3]
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=self.StaticClientFactory)

        d.prepare_benchmark(t=self.track)

        driver_actor.prepare_track.assert_called_once_with(["localhost"], self.cfg, self.track)

        d.start_benchmark()

        driver_actor.create_client.assert_has_calls(
            calls=[
                mock.call("localhost", d.config, worker_id[0]),
                mock.call("localhost", d.config, worker_id[1]),
                mock.call("localhost", d.config, worker_id[2]),
                mock.call("localhost", d.config, worker_id[3]),
            ]
        )

        # Did we start all load generators? There is no specific mock assert for this...
        assert driver_actor.start_worker.call_count == 4

    def test_client_reaches_join_point_others_still_executing(self):
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=self.StaticClientFactory)

        d.prepare_benchmark(t=self.track)
        d.start_benchmark()

        assert len(d.workers_completed_current_step) == 0

        d.joinpoint_reached(
            worker_id=0, worker_local_timestamp=10, task_allocations=[driver.ClientAllocation(client_id=0, task=driver.JoinPoint(id=0))]
        )

        assert len(d.workers_completed_current_step) == 1

        assert driver_actor.on_task_finished.call_count == 0
        assert driver_actor.drive_at.call_count == 0

    def test_client_reaches_join_point_which_completes_parent(self):
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=self.StaticClientFactory)

        d.prepare_benchmark(t=self.track)
        d.start_benchmark()

        assert len(d.workers_completed_current_step) == 0

        d.joinpoint_reached(
            worker_id=0,
            worker_local_timestamp=10,
            task_allocations=[driver.ClientAllocation(client_id=0, task=driver.JoinPoint(id=0, clients_executing_completing_task=[0]))],
        )

        assert d.current_step == -1
        assert len(d.workers_completed_current_step) == 1
        # notified all drivers that they should complete the current task ASAP
        assert driver_actor.complete_current_task.call_count == 4

        # awaiting responses of other clients
        d.joinpoint_reached(
            worker_id=1,
            worker_local_timestamp=11,
            task_allocations=[driver.ClientAllocation(client_id=1, task=driver.JoinPoint(id=0, clients_executing_completing_task=[0]))],
        )

        assert d.current_step == -1
        assert len(d.workers_completed_current_step) == 2

        d.joinpoint_reached(
            worker_id=2,
            worker_local_timestamp=12,
            task_allocations=[driver.ClientAllocation(client_id=2, task=driver.JoinPoint(id=0, clients_executing_completing_task=[0]))],
        )
        assert d.current_step == -1
        assert len(d.workers_completed_current_step) == 3

        d.joinpoint_reached(
            worker_id=3,
            worker_local_timestamp=13,
            task_allocations=[driver.ClientAllocation(client_id=3, task=driver.JoinPoint(id=0, clients_executing_completing_task=[0]))],
        )

        # by now the previous step should be considered completed and we are at the next one
        assert d.current_step == 0
        assert len(d.workers_completed_current_step) == 0

        assert driver_actor.on_task_finished.call_count == 1
        assert driver_actor.drive_at.call_count == 4

    @mock.patch("esrally.driver.driver.delete_api_keys")
    def test_creates_api_keys_on_start_and_deletes_on_end(self, delete):
        client_opts = {
            "create_api_key_per_client": True,
        }
        self.cfg.add(config.Scope.application, "client", "options", self.Holder(all_client_options={"default": client_opts}))
        driver_actor = self.create_test_driver_actor()
        d = driver.Driver(driver_actor, self.cfg, es_client_factory_class=self.StaticClientFactory)
        d.prepare_benchmark(t=self.track)
        d.start_benchmark()

        # Did the driver generate and keep track of each worker's client API keys?
        expected_client_contexts = {
            0: {0: ClientContext(client_id=0, parent_worker_id=0, api_key=ApiKey(id="abc", secret="123"))},
            1: {1: ClientContext(client_id=1, parent_worker_id=1, api_key=ApiKey(id="def", secret="456"))},
            2: {2: ClientContext(client_id=2, parent_worker_id=2, api_key=ApiKey(id="ghi", secret="789"))},
            3: {3: ClientContext(client_id=3, parent_worker_id=3, api_key=ApiKey(id="jkl", secret="012"))},
        }
        assert d.client_contexts == expected_client_contexts
        assert d.generated_api_key_ids == ["abc", "def", "ghi", "jkl"]

        # Were workers started with the correct client API keys?
        expected_context_kwargs = [ctx for _, ctx in expected_client_contexts.items()]
        actual_context_kwargs = [kwargs["client_contexts"] for _, kwargs in driver_actor.start_worker.call_args_list]
        assert driver_actor.start_worker.call_count == 4
        assert expected_context_kwargs == actual_context_kwargs

        # Set up some state so that one call to joinpoint_reached() will consider the benchmark done
        d.currently_completed = 3
        d.current_step = 0

        # Don't attempt to mutate the metrics store on benchmark completion
        d.metrics_store = mock.Mock()

        # Complete the benchmark
        d.joinpoint_reached(
            worker_id=0, worker_local_timestamp=10, task_allocations=[driver.ClientAllocation(client_id=0, task=driver.JoinPoint(id=1))]
        )
        # Were the right API keys deleted?
        delete.assert_called_once_with(d.default_sync_es_client, d.generated_api_key_ids)


class TestTrackPreparationActor:
    @mock.patch("esrally.actor.log.post_configure_actor_logging")
    @mock.patch("esrally.driver.driver.load_track")
    @mock.patch("esrally.driver.driver.load_local_config")
    def test_bootstrap_installs_track_dependencies(self, load_local_config, load_track, post_configure_actor_logging):
        local_cfg = mock.sentinel.local_cfg
        load_local_config.return_value = local_cfg
        driver_actor = mock.sentinel.driver_actor
        coordinator_cfg = mock.sentinel.coordinator_cfg
        actor_under_test = driver.TrackPreparationActor()
        actor_under_test.send = mock.Mock()

        actor_under_test.receiveMsg_Bootstrap(driver.Bootstrap(coordinator_cfg), driver_actor)

        post_configure_actor_logging.assert_called_once_with()
        load_local_config.assert_called_once_with(coordinator_cfg)
        load_track.assert_called_once_with(local_cfg, install_dependencies=True)
        actor_under_test.send.assert_called_once()
        sent_driver_actor, ready_msg = actor_under_test.send.call_args.args
        assert sent_driver_actor is driver_actor
        assert isinstance(ready_msg, driver.ReadyForWork)
        assert actor_under_test.driver_actor is driver_actor
        assert actor_under_test.cfg is local_cfg

    @mock.patch("esrally.actor.log.post_configure_actor_logging")
    @mock.patch.object(driver.TrackPreparationActor, "_prepare_track")
    @mock.patch("esrally.driver.driver.load_track")
    @mock.patch("esrally.driver.driver.load_local_config")
    def test_prepare_track_standalone_delegates_without_reloading(
        self, load_local_config, load_track, prepare_track, post_configure_actor_logging
    ):
        local_cfg = mock.sentinel.local_cfg
        load_local_config.return_value = local_cfg
        start_sender = mock.sentinel.start_sender
        coordinator_cfg = mock.sentinel.coordinator_cfg
        t = mock.sentinel.track
        actor_under_test = driver.TrackPreparationActor()
        actor_under_test.send = mock.Mock()

        actor_under_test.receiveMsg_PrepareTrackStandalone(driver.PrepareTrackStandalone(coordinator_cfg, t), start_sender)

        load_local_config.assert_called_once_with(coordinator_cfg)
        # the handler must not reload the track; _prepare_track handles (re)loading
        load_track.assert_not_called()
        prepare_track.assert_called_once_with(t)
        assert actor_under_test.standalone is True
        assert actor_under_test.start_sender is start_sender
        assert actor_under_test.cfg is local_cfg

    @mock.patch("esrally.actor.log.post_configure_actor_logging")
    def test_resume_standalone_replies_to_start_sender(self, post_configure_actor_logging):
        start_sender = mock.sentinel.start_sender
        actor_under_test = driver.TrackPreparationActor()
        actor_under_test.send = mock.Mock()
        actor_under_test.cfg = mock.sentinel.local_cfg
        actor_under_test.standalone = True
        actor_under_test.start_sender = start_sender
        child = mock.sentinel.task_executor
        actor_under_test.children = [child]

        actor_under_test.resume()

        exit_target, exit_msg = actor_under_test.send.call_args_list[0].args
        assert exit_target is child
        assert isinstance(exit_msg, driver.thespian.actors.ActorExitRequest)
        reply_target, reply_msg = actor_under_test.send.call_args_list[1].args
        assert reply_target is start_sender
        assert isinstance(reply_msg, driver.TrackPrepared)
        assert actor_under_test.children == []


def op(name, operation_type):
    return track.Operation(name, operation_type, param_source="driver-test-param-source")


class TestSamplePostprocessor:
    def throughput(self, absolute_time, relative_time, value, meta_data=None):
        if not meta_data:
            meta_data = {}
        return mock.call(
            name="throughput",
            value=value,
            unit="docs/s",
            task="index",
            operation="index-op",
            operation_type="bulk",
            sample_type=metrics.SampleType.Normal,
            absolute_time=absolute_time,
            relative_time=relative_time,
            meta_data=meta_data,
        )

    def service_time(self, absolute_time, relative_time, value, meta_data=None):
        return self.request_metric(absolute_time, relative_time, "service_time", value, meta_data)

    def processing_time(self, absolute_time, relative_time, value, meta_data=None):
        return self.request_metric(absolute_time, relative_time, "processing_time", value, meta_data)

    def latency(self, absolute_time, relative_time, value, meta_data=None):
        return self.request_metric(absolute_time, relative_time, "latency", value, meta_data)

    def request_metric(self, absolute_time, relative_time, name, value, meta_data=None):
        if not meta_data:
            meta_data = {}
        return mock.call(
            name=name,
            value=value,
            unit="ms",
            task="index",
            operation="index-op",
            operation_type="bulk",
            sample_type=metrics.SampleType.Normal,
            absolute_time=absolute_time,
            relative_time=relative_time,
            meta_data=meta_data,
        )

    @mock.patch("esrally.metrics.MetricsStore")
    def test_all_samples(self, metrics_store):
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=1, track_meta_data={}, challenge_meta_data={})

        task = track.Task("index", track.Operation("index-op", "bulk", param_source="driver-test-param-source"))
        samples = [
            driver.Sample(0, 38598, 24, 0, task, metrics.SampleType.Normal, None, 0.01, 0.007, 0.009, None, 5000, "docs", 1, 1 / 2),
            driver.Sample(0, 38599, 25, 0, task, metrics.SampleType.Normal, None, 0.01, 0.007, 0.009, None, 5000, "docs", 2, 2 / 2),
        ]

        post_process(samples)
        meta_data = {"client_id": 0}
        calls = [
            self.latency(38598, 24, 10.0, meta_data),
            self.service_time(38598, 24, 7.0, meta_data),
            self.processing_time(38598, 24, 9.0, meta_data),
            self.latency(38599, 25, 10.0, meta_data),
            self.service_time(38599, 25, 7.0, meta_data),
            self.processing_time(38599, 25, 9.0, meta_data),
            self.throughput(38598, 24, 5000),
            self.throughput(38599, 25, 5000),
        ]
        metrics_store.put_value_cluster_level.assert_has_calls(calls)

    @mock.patch("esrally.metrics.MetricsStore")
    def test_downsamples(self, metrics_store):
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=2, track_meta_data={}, challenge_meta_data={})

        task = track.Task("index", track.Operation("index-op", "bulk", param_source="driver-test-param-source"))

        samples = [
            driver.Sample(0, 38598, 24, 0, task, metrics.SampleType.Normal, None, 0.01, 0.007, 0.009, None, 5000, "docs", 1, 1 / 2),
            driver.Sample(0, 38599, 25, 0, task, metrics.SampleType.Normal, None, 0.01, 0.007, 0.009, None, 5000, "docs", 2, 2 / 2),
        ]

        post_process(samples)
        meta_data = {"client_id": 0}
        calls = [
            # only the first out of two request samples is included, throughput metrics are still complete
            self.latency(38598, 24, 10.0, meta_data),
            self.service_time(38598, 24, 7.0, meta_data),
            self.processing_time(38598, 24, 9.0, meta_data),
            self.throughput(38598, 24, 5000),
            self.throughput(38599, 25, 5000),
        ]
        metrics_store.put_value_cluster_level.assert_has_calls(calls)

    @mock.patch("esrally.metrics.MetricsStore")
    def test_dependent_samples(self, metrics_store):
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=1, track_meta_data={}, challenge_meta_data={})

        task = track.Task("index", track.Operation("index-op", "bulk", param_source="driver-test-param-source"))
        samples = [
            driver.Sample(
                0,
                38598,
                24,
                0,
                task,
                metrics.SampleType.Normal,
                None,
                0.01,
                0.007,
                0.009,
                None,
                5000,
                "docs",
                1,
                1 / 2,
                dependent_timing=[
                    {
                        "meta_key": "meta_value",
                        "dependent_timing": {
                            "absolute_time": 38601,
                            "request_start": 25,
                            "service_time": 0.05,
                            "operation": "index-op",
                            "operation-type": "bulk",
                        },
                    },
                    {
                        "meta_key": "meta_value",
                        "dependent_timing": {
                            "absolute_time": 38602,
                            "request_start": 26,
                            "service_time": 0.08,
                            "operation": "index-op",
                            "operation-type": "bulk",
                        },
                    },
                ],
            ),
        ]

        post_process(samples)
        meta_data = {"client_id": 0}
        meta_data_with_key = {"client_id": 0, "meta_key": "meta_value"}
        calls = [
            self.latency(38598, 24, 10.0, meta_data),
            self.service_time(38598, 24, 7.0, meta_data),
            self.processing_time(38598, 24, 9.0, meta_data),
            # dependent timings
            self.service_time(38601, 25, 50.0, meta_data_with_key),
            self.service_time(38602, 26, 80.0, meta_data_with_key),
            # we don't currently calculate dependent throughput
            self.throughput(38598, 24, 5000),
        ]
        metrics_store.put_value_cluster_level.assert_has_calls(calls)

    @mock.patch("esrally.metrics.MetricsStore")
    def test_multi_layer_dependent_samples(self, metrics_store):
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=1, track_meta_data={}, challenge_meta_data={})

        task = track.Task("index", track.Operation("index-op", "bulk", param_source="driver-test-param-source"))
        samples = [
            driver.Sample(
                0,
                38598,
                24,
                0,
                task,
                metrics.SampleType.Normal,
                None,
                0.01,
                0.007,
                0.009,
                None,
                5000,
                "docs",
                1,
                1 / 2,
                dependent_timing=[
                    {
                        "meta_key_1": "meta_value_1",
                        "dependent_timing": [
                            {
                                "meta_key_2": "meta_value_2",
                                "dependent_timing": {
                                    "absolute_time": 38601,
                                    "request_start": 25,
                                    "service_time": 0.05,
                                    "operation": "index-op",
                                    "operation-type": "bulk",
                                },
                            },
                            {
                                "meta_key_2": "meta_value_2_override",
                                "dependent_timing": [
                                    {
                                        "meta_key_3": "meta_value_3",
                                        "dependent_timing": {
                                            "absolute_time": 38602,
                                            "request_start": 26,
                                            "service_time": 0.08,
                                            "operation": "index-op",
                                            "operation-type": "bulk",
                                        },
                                    }
                                ],
                            },
                        ],
                    }
                ],
            ),
        ]

        post_process(samples)
        meta_data = {"client_id": 0}
        first_meta_data = {"client_id": 0, "meta_key_1": "meta_value_1", "meta_key_2": "meta_value_2"}
        second_meta_data = {
            "client_id": 0,
            "meta_key_1": "meta_value_1",
            "meta_key_2": "meta_value_2_override",
            "meta_key_3": "meta_value_3",
        }
        calls = [
            self.latency(38598, 24, 10.0, meta_data),
            self.service_time(38598, 24, 7.0, meta_data),
            self.processing_time(38598, 24, 9.0, meta_data),
            self.service_time(38601, 25, 50.0, first_meta_data),
            self.service_time(38602, 26, 80.0, second_meta_data),
            self.throughput(38598, 24, 5000),
        ]
        metrics_store.put_value_cluster_level.assert_has_calls(calls)


class TestWorkerAssignment:
    def test_single_host_assignment_clients_matches_cores(self):
        host_configs = [
            {
                "host": "localhost",
                "cores": 4,
            }
        ]

        assignments = driver.calculate_worker_assignments(host_configs, client_count=4)

        assert assignments == [
            {
                "host": "localhost",
                "workers": [
                    [0],
                    [1],
                    [2],
                    [3],
                ],
            }
        ]

    def test_single_host_assignment_more_clients_than_cores(self):
        host_configs = [
            {
                "host": "localhost",
                "cores": 4,
            }
        ]

        assignments = driver.calculate_worker_assignments(host_configs, client_count=6)

        assert assignments == [
            {
                "host": "localhost",
                "workers": [
                    [0, 1],
                    [2, 3],
                    [4],
                    [5],
                ],
            }
        ]

    def test_single_host_assignment_less_clients_than_cores(self):
        host_configs = [
            {
                "host": "localhost",
                "cores": 4,
            }
        ]

        assignments = driver.calculate_worker_assignments(host_configs, client_count=2)

        assert assignments == [
            {
                "host": "localhost",
                "workers": [
                    [0],
                    [1],
                    [],
                    [],
                ],
            }
        ]

    def test_multiple_host_assignment_more_clients_than_cores(self):
        host_configs = [
            {
                "host": "host-a",
                "cores": 4,
            },
            {
                "host": "host-b",
                "cores": 4,
            },
        ]

        assignments = driver.calculate_worker_assignments(host_configs, client_count=16)

        assert assignments == [
            {
                "host": "host-a",
                "workers": [
                    [0, 1],
                    [2, 3],
                    [4, 5],
                    [6, 7],
                ],
            },
            {
                "host": "host-b",
                "workers": [
                    [8, 9],
                    [10, 11],
                    [12, 13],
                    [14, 15],
                ],
            },
        ]

    def test_multiple_host_assignment_less_clients_than_cores(self):
        host_configs = [
            {
                "host": "host-a",
                "cores": 4,
            },
            {
                "host": "host-b",
                "cores": 4,
            },
        ]

        assignments = driver.calculate_worker_assignments(host_configs, client_count=4)

        assert assignments == [
            {
                "host": "host-a",
                "workers": [
                    [0],
                    [1],
                    [],
                    [],
                ],
            },
            {
                "host": "host-b",
                "workers": [
                    [2],
                    [3],
                    [],
                    [],
                ],
            },
        ]

    def test_uneven_assignment_across_hosts(self):
        host_configs = [
            {
                "host": "host-a",
                "cores": 4,
            },
            {
                "host": "host-b",
                "cores": 4,
            },
            {
                "host": "host-c",
                "cores": 4,
            },
        ]

        assignments = driver.calculate_worker_assignments(host_configs, client_count=17)

        assert assignments == [
            {
                "host": "host-a",
                "workers": [
                    [0, 1],
                    [2, 3],
                    [4],
                    [5],
                ],
            },
            {
                "host": "host-b",
                "workers": [
                    [6, 7],
                    [8, 9],
                    [10],
                    [11],
                ],
            },
            {
                "host": "host-c",
                "workers": [
                    [12, 13],
                    [14],
                    [15],
                    [16],
                ],
            },
        ]


class TestAllocator:
    def setup_method(self, method):
        params.register_param_source_for_name("driver-test-param-source", DriverTestParamSource)

    def ta(self, task, client_index_in_task, global_client_index=None, total_clients=None):
        return driver.TaskAllocation(
            task,
            client_index_in_task,
            client_index_in_task if global_client_index is None else global_client_index,
            task.clients if total_clients is None else total_clients,
        )

    def test_allocates_one_task(self):
        task = track.Task("index", op("index", track.OperationType.Bulk))

        allocator = driver.Allocator([task])

        assert allocator.clients == 1
        assert len(allocator.allocations[0]) == 3
        assert len(allocator.join_points) == 2
        assert allocator.tasks_per_joinpoint == [{task}]

    def test_allocates_two_serial_tasks(self):
        task = track.Task("index", op("index", track.OperationType.Bulk))

        allocator = driver.Allocator([task, task])

        assert allocator.clients == 1
        # we have two operations and three join points
        assert len(allocator.allocations[0]) == 5
        assert len(allocator.join_points) == 3
        assert allocator.tasks_per_joinpoint == [{task}, {task}]

    def test_allocates_two_parallel_tasks(self):
        task = track.Task("index", op("index", track.OperationType.Bulk))

        allocator = driver.Allocator([track.Parallel([task, task])])

        assert allocator.clients == 2
        assert len(allocator.allocations[0]) == 3
        assert len(allocator.allocations[1]) == 3
        assert len(allocator.join_points) == 2
        assert allocator.tasks_per_joinpoint == [{task}]
        for join_point in allocator.join_points:
            assert not join_point.preceding_task_completes_parent is True
            assert join_point.num_clients_executing_completing_task == 0

    def test_a_task_completes_the_parallel_structure(self):
        taskA = track.Task("index-completing", op("index", track.OperationType.Bulk), completes_parent=True)
        taskB = track.Task("index-non-completing", op("index", track.OperationType.Bulk))

        allocator = driver.Allocator([track.Parallel([taskA, taskB])])

        assert allocator.clients == 2
        assert len(allocator.allocations[0]) == 3
        assert len(allocator.allocations[1]) == 3
        assert len(allocator.join_points) == 2
        assert allocator.tasks_per_joinpoint == [{taskA, taskB}]
        final_join_point = allocator.join_points[1]
        assert final_join_point.preceding_task_completes_parent is True
        assert final_join_point.num_clients_executing_completing_task == 1
        assert final_join_point.clients_executing_completing_task == [0]

    def test_any_task_completes_the_parallel_structure(self):
        taskA = track.Task("index-completing", op("index", track.OperationType.Bulk), any_completes_parent=True)
        taskB = track.Task("index-non-completing", op("index", track.OperationType.Bulk), any_completes_parent=True)

        # Both tasks can complete the parent
        allocator = driver.Allocator([track.Parallel([taskA, taskB])])
        assert allocator.clients == 2
        assert len(allocator.allocations[0]) == 3
        assert len(allocator.allocations[1]) == 3
        assert len(allocator.join_points) == 2
        assert allocator.tasks_per_joinpoint == [{taskA, taskB}]
        final_join_point = allocator.join_points[-1]
        assert len(final_join_point.any_task_completes_parent) == 2
        assert final_join_point.any_task_completes_parent == [0, 1]

    def test_allocates_mixed_tasks(self):
        index = track.Task("index", op("index", track.OperationType.Bulk))
        stats = track.Task("stats", op("stats", track.OperationType.IndexStats))
        search = track.Task("search", op("search", track.OperationType.Search))

        allocator = driver.Allocator([index, track.Parallel([index, stats, stats]), index, index, track.Parallel([search, search, search])])

        assert allocator.clients == 3

        # 1 join point, 1 op, 1 jp, 1 (parallel) op, 1 jp, 1 op, 1 jp, 1 op, 1 jp, 1 (parallel) op, 1 jp
        assert len(allocator.allocations[0]) == 11
        assert len(allocator.allocations[1]) == 11
        assert len(allocator.allocations[2]) == 11
        assert len(allocator.join_points) == 6
        assert allocator.tasks_per_joinpoint == [{index}, {index, stats}, {index}, {index}, {search}]
        for join_point in allocator.join_points:
            assert not join_point.preceding_task_completes_parent is True
            assert join_point.num_clients_executing_completing_task == 0

    # TODO (follow-up PR): We should probably forbid this
    def test_allocates_more_tasks_than_clients(self):
        index_a = track.Task("index-a", op("index-a", track.OperationType.Bulk))
        index_b = track.Task("index-b", op("index-b", track.OperationType.Bulk), completes_parent=True)
        index_c = track.Task("index-c", op("index-c", track.OperationType.Bulk))
        index_d = track.Task("index-d", op("index-d", track.OperationType.Bulk))
        index_e = track.Task("index-e", op("index-e", track.OperationType.Bulk))

        allocator = driver.Allocator([track.Parallel(tasks=[index_a, index_b, index_c, index_d, index_e], clients=2)])

        assert allocator.clients == 2

        allocations = allocator.allocations

        # 2 clients
        assert len(allocations) == 2
        # join_point, index_a, index_c, index_e, join_point
        assert len(allocations[0]) == 5
        # we really have no chance to extract the join point so we just take what is there...
        assert allocations[0] == [
            allocations[0][0],
            self.ta(index_a, client_index_in_task=0, global_client_index=0, total_clients=2),
            self.ta(index_c, client_index_in_task=0, global_client_index=2, total_clients=2),
            self.ta(index_e, client_index_in_task=0, global_client_index=4, total_clients=2),
            allocations[0][4],
        ]
        # join_point, index_a, index_c, None, join_point
        assert len(allocator.allocations[1]) == 5
        assert allocations[1] == [
            allocations[1][0],
            self.ta(index_b, client_index_in_task=0, global_client_index=1, total_clients=2),
            self.ta(index_d, client_index_in_task=0, global_client_index=3, total_clients=2),
            None,
            allocations[1][4],
        ]

        assert allocator.tasks_per_joinpoint == [{index_a, index_b, index_c, index_d, index_e}]
        assert len(allocator.join_points) == 2
        final_join_point = allocator.join_points[1]
        assert final_join_point.preceding_task_completes_parent is True
        assert final_join_point.num_clients_executing_completing_task == 1
        assert final_join_point.clients_executing_completing_task == [1]

    # TODO (follow-up PR): We should probably forbid this
    def test_considers_number_of_clients_per_subtask(self):
        index_a = track.Task("index-a", op("index-a", track.OperationType.Bulk))
        index_b = track.Task("index-b", op("index-b", track.OperationType.Bulk))
        index_c = track.Task("index-c", op("index-c", track.OperationType.Bulk), clients=2, completes_parent=True)

        allocator = driver.Allocator([track.Parallel(tasks=[index_a, index_b, index_c], clients=3)])

        assert allocator.clients == 3

        allocations = allocator.allocations

        # 3 clients
        assert len(allocations) == 3

        # tasks that client 0 will execute:
        # join_point, index_a, index_c, join_point
        assert len(allocations[0]) == 4
        # we really have no chance to extract the join point so we just take what is there...
        assert allocations[0] == [
            allocations[0][0],
            self.ta(index_a, client_index_in_task=0, global_client_index=0, total_clients=3),
            self.ta(index_c, client_index_in_task=1, global_client_index=3, total_clients=3),
            allocations[0][3],
        ]

        # task that client 1 will execute:
        # join_point, index_b, None, join_point
        assert len(allocator.allocations[1]) == 4
        assert allocations[1] == [
            allocations[1][0],
            self.ta(index_b, client_index_in_task=0, global_client_index=1, total_clients=3),
            None,
            allocations[1][3],
        ]

        # tasks that client 2 will execute:
        assert len(allocator.allocations[2]) == 4
        assert allocations[2] == [
            allocations[2][0],
            self.ta(index_c, client_index_in_task=0, global_client_index=2, total_clients=3),
            None,
            allocations[2][3],
        ]

        assert [{index_a, index_b, index_c}] == allocator.tasks_per_joinpoint

        assert len(allocator.join_points) == 2
        final_join_point = allocator.join_points[1]
        assert final_join_point.preceding_task_completes_parent is True
        # task index_c has two clients, hence we have to wait for two clients to finish
        assert final_join_point.num_clients_executing_completing_task == 2
        assert final_join_point.clients_executing_completing_task == [2, 0]


class TestMetricsAggregation:
    def setup_method(self, method):
        params.register_param_source_for_name("driver-test-param-source", DriverTestParamSource)

    def test_different_sample_types(self):
        op = track.Operation("index", track.OperationType.Bulk, param_source="driver-test-param-source")

        samples = [
            driver.Sample(0, 1470838595, 21, 0, op, metrics.SampleType.Warmup, None, -1, -1, -1, None, 3000, "docs", 1, 1),
            driver.Sample(0, 1470838595.5, 21.5, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 2500, "docs", 1, 1),
        ]

        aggregated = self.calculate_global_throughput(samples)

        assert (op, None) in aggregated
        assert len(aggregated) == 1

        throughput = aggregated[(op, None)]
        assert len(throughput) == 2
        assert throughput[0] == (1470838595, 21, metrics.SampleType.Warmup, 3000, "docs/s")
        assert throughput[1] == (1470838595.5, 21.5, metrics.SampleType.Normal, 3666.6666666666665, "docs/s")

    def test_single_metrics_aggregation(self):
        op = track.Operation("index", track.OperationType.Bulk, param_source="driver-test-param-source")

        samples = [
            driver.Sample(0, 38595, 21, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 1, 1 / 9),
            driver.Sample(0, 38596, 22, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 2, 2 / 9),
            driver.Sample(0, 38597, 23, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 3, 3 / 9),
            driver.Sample(0, 38598, 24, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 4, 4 / 9),
            driver.Sample(0, 38599, 25, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 5, 5 / 9),
            driver.Sample(0, 38600, 26, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 6, 6 / 9),
            driver.Sample(1, 38598.5, 24.5, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 4.5, 7 / 9),
            driver.Sample(1, 38599.5, 25.5, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 5.5, 8 / 9),
            driver.Sample(1, 38600.5, 26.5, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 5000, "docs", 6.5, 9 / 9),
        ]

        aggregated = self.calculate_global_throughput(samples)

        assert (op, None) in aggregated
        assert len(aggregated) == 1

        throughput = aggregated[(op, None)]
        assert len(throughput) == 6
        assert throughput[0] == (38595, 21, metrics.SampleType.Normal, 5000, "docs/s")
        assert throughput[1] == (38596, 22, metrics.SampleType.Normal, 5000, "docs/s")
        assert throughput[2] == (38597, 23, metrics.SampleType.Normal, 5000, "docs/s")
        assert throughput[3] == (38598, 24, metrics.SampleType.Normal, 5000, "docs/s")
        assert throughput[4] == (38599, 25, metrics.SampleType.Normal, 6000, "docs/s")
        assert throughput[5] == (38600, 26, metrics.SampleType.Normal, 6666.666666666667, "docs/s")

    def test_use_provided_throughput(self):
        op = track.Operation("index-recovery", track.OperationType.WaitForRecovery, param_source="driver-test-param-source")

        samples = [
            driver.Sample(0, 38595, 21, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, 8000, 5000, "byte", 1, 1 / 3),
            driver.Sample(0, 38596, 22, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, 8000, 5000, "byte", 2, 2 / 3),
            driver.Sample(0, 38597, 23, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, 8000, 5000, "byte", 3, 3 / 3),
        ]

        aggregated = self.calculate_global_throughput(samples)

        assert (op, None) in aggregated
        assert len(aggregated) == 1

        throughput = aggregated[(op, None)]
        assert len(throughput) == 3
        assert throughput[0] == (38595, 21, metrics.SampleType.Normal, 8000, "byte/s")
        assert throughput[1] == (38596, 22, metrics.SampleType.Normal, 8000, "byte/s")
        assert throughput[2] == (38597, 23, metrics.SampleType.Normal, 8000, "byte/s")

    def test_carried_over_samples_are_held_and_counted_once(self):
        op = track.Operation("long-running", track.OperationType.Search, param_source="driver-test-param-source")

        def sample(absolute_time, time_period):
            return driver.Sample(
                0, absolute_time, absolute_time, 0, op, metrics.SampleType.Normal, None, -1, -1, -1, None, 1, "ops", time_period, 0
            )

        calculator = driver.ThroughputCalculator()
        calculator.calculate([sample(100, 1)])
        calculator.calculate([sample(200, 101)])
        # older than the latest sample, so none of these completes a bucket
        for i in range(10):
            calculator.calculate([sample(150 + i, 51 + i)])

        assert len(calculator.task_stats[(op, None)].unprocessed) == 10

        throughput = calculator.calculate([sample(300, 201)])[(op, None)]

        # 13 operations over the 201 seconds since the start
        assert throughput == [(300, 300, metrics.SampleType.Normal, 13 / 201, "ops/s")]

    def calculate_global_throughput(self, samples):
        return driver.ThroughputCalculator().calculate(samples)


class TestScheduler:
    class RunnerWithProgress:
        def __init__(self, complete_after=3):
            self.completed = False
            self.percent_completed = 0.0
            self.calls = 0
            self.complete_after = complete_after

        async def __call__(self, *args, **kwargs):
            self.calls += 1
            if not self.completed:
                self.percent_completed = self.calls / self.complete_after
                self.completed = self.calls == self.complete_after
            else:
                self.percent_completed = 1.0

    class CustomComplexScheduler:
        def __init__(self, task):
            self.task = task
            # will be injected by Rally
            self.parameter_source = None

        def before_request(self, now):
            pass

        def after_request(self, now, weight, unit, meta_data):
            pass

        def next(self, current):
            return current

    async def assert_schedule(self, expected_schedule, schedule_handle, infinite_schedule=False):
        idx = 0
        schedule_handle.start()
        async for invocation_time, sample_type, progress_percent, runner, params in schedule_handle():
            schedule_handle.before_request(now=idx)
            exp_invocation_time, exp_sample_type, exp_progress_percent, exp_params = expected_schedule[idx]
            assert round(abs(exp_invocation_time - invocation_time), 7) == 0
            assert sample_type == exp_sample_type
            assert progress_percent == exp_progress_percent
            assert runner is not None
            assert params == exp_params
            idx += 1
            # for infinite schedules we only check the first few elements
            if infinite_schedule and idx == len(expected_schedule):
                break
            # simulate that the request is done - we only support throttling based on request count (ops).
            schedule_handle.after_request(now=idx, weight=1, unit="ops", request_meta_data=None)
        if not infinite_schedule:
            assert len(expected_schedule) == idx

    def setup_method(self, method):
        self.test_track = track.Track(name="unittest")
        self.runner_with_progress = self.RunnerWithProgress()
        params.register_param_source_for_name("driver-test-param-source", DriverTestParamSource)
        runner.register_default_runners()
        runner.register_runner("driver-test-runner-with-completion", self.runner_with_progress, async_runner=True)
        scheduler.register_scheduler("custom-complex-scheduler", self.CustomComplexScheduler)

    def teardown_method(self, method):
        runner.remove_runner("driver-test-runner-with-completion")
        scheduler.remove_scheduler("custom-complex-scheduler")

    def test_injects_parameter_source_into_scheduler(self):
        task = track.Task(
            name="search",
            schedule="custom-complex-scheduler",
            operation=track.Operation(
                name="search", operation_type=track.OperationType.Search.to_hyphenated_string(), param_source="driver-test-param-source"
            ),
            clients=4,
            params={"target-throughput": "5000 ops/s"},
        )

        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        param_source = track.operation_parameters(self.test_track, task)
        schedule = driver.schedule_for(task_allocation, param_source)

        assert schedule.sched.parameter_source is not None, "Parameter source has not been injected into scheduler"
        assert schedule.sched.parameter_source == param_source

    @pytest.mark.asyncio
    async def test_search_task_one_client(self):
        task = track.Task(
            "search",
            track.Operation("search", track.OperationType.Search.to_hyphenated_string(), param_source="driver-test-param-source"),
            warmup_iterations=3,
            iterations=5,
            clients=1,
            params={"target-throughput": 10, "clients": 1},
        )
        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        expected_schedule = [
            (0, metrics.SampleType.Warmup, 1 / 8, {"operation-type": "search"}),
            (0.1, metrics.SampleType.Warmup, 2 / 8, {"operation-type": "search"}),
            (0.2, metrics.SampleType.Warmup, 3 / 8, {"operation-type": "search"}),
            (0.3, metrics.SampleType.Normal, 4 / 8, {"operation-type": "search"}),
            (0.4, metrics.SampleType.Normal, 5 / 8, {"operation-type": "search"}),
            (0.5, metrics.SampleType.Normal, 6 / 8, {"operation-type": "search"}),
            (0.6, metrics.SampleType.Normal, 7 / 8, {"operation-type": "search"}),
            (0.7, metrics.SampleType.Normal, 8 / 8, {"operation-type": "search"}),
        ]
        await self.assert_schedule(expected_schedule, schedule)

    @pytest.mark.asyncio
    async def test_search_task_two_clients(self):
        task = track.Task(
            "search",
            track.Operation("search", track.OperationType.Search.to_hyphenated_string(), param_source="driver-test-param-source"),
            warmup_iterations=1,
            iterations=5,
            clients=2,
            params={"target-throughput": 10, "clients": 2},
        )
        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        expected_schedule = [
            (0, metrics.SampleType.Warmup, 1 / 6, {"operation-type": "search"}),
            (0.2, metrics.SampleType.Normal, 2 / 6, {"operation-type": "search"}),
            (0.4, metrics.SampleType.Normal, 3 / 6, {"operation-type": "search"}),
            (0.6, metrics.SampleType.Normal, 4 / 6, {"operation-type": "search"}),
            (0.8, metrics.SampleType.Normal, 5 / 6, {"operation-type": "search"}),
            (1.0, metrics.SampleType.Normal, 6 / 6, {"operation-type": "search"}),
        ]
        await self.assert_schedule(expected_schedule, schedule)

    @pytest.mark.asyncio
    async def test_schedule_param_source_determines_iterations_no_warmup(self):
        # we neither define any time-period nor any iteration count on the task.
        task = track.Task(
            "bulk-index",
            track.Operation(
                "bulk-index",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={"body": ["a"], "size": 3},
                param_source="driver-test-param-source",
            ),
            clients=4,
            params={"target-throughput": 4},
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        await self.assert_schedule(
            [
                (0.0, metrics.SampleType.Normal, 1 / 3, {"body": ["a"], "operation-type": "bulk", "size": 3}),
                (1.0, metrics.SampleType.Normal, 2 / 3, {"body": ["a"], "operation-type": "bulk", "size": 3}),
                (2.0, metrics.SampleType.Normal, 3 / 3, {"body": ["a"], "operation-type": "bulk", "size": 3}),
            ],
            schedule,
        )

    @pytest.mark.asyncio
    async def test_schedule_param_source_determines_iterations_including_warmup(self):
        task = track.Task(
            "bulk-index",
            track.Operation(
                "bulk-index",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={"body": ["a"], "size": 5},
                param_source="driver-test-param-source",
            ),
            warmup_iterations=2,
            clients=4,
            params={"target-throughput": 4},
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        await self.assert_schedule(
            [
                (0.0, metrics.SampleType.Warmup, 1 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
                (1.0, metrics.SampleType.Warmup, 2 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
                (2.0, metrics.SampleType.Normal, 3 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
                (3.0, metrics.SampleType.Normal, 4 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
                (4.0, metrics.SampleType.Normal, 5 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
            ],
            schedule,
        )

    @pytest.mark.asyncio
    async def test_schedule_defaults_to_iteration_based(self):
        # no time-period and no iterations specified on the task. Also, the parameter source does not define a size.
        task = track.Task(
            "bulk-index",
            track.Operation(
                "bulk-index",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={"body": ["a"]},
                param_source="driver-test-param-source",
            ),
            clients=1,
            params={"target-throughput": 4, "clients": 4},
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        await self.assert_schedule(
            [
                (0.0, metrics.SampleType.Normal, 1 / 1, {"body": ["a"], "operation-type": "bulk"}),
            ],
            schedule,
        )

    @pytest.mark.asyncio
    async def test_schedule_for_warmup_time_based(self):
        task = track.Task(
            "time-based",
            track.Operation(
                "time-based",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={"body": ["a"], "size": 11},
                param_source="driver-test-param-source",
            ),
            warmup_time_period=0,
            clients=4,
            params={"target-throughput": 4, "clients": 4},
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        await self.assert_schedule(
            [
                (0.0, metrics.SampleType.Normal, 1 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (1.0, metrics.SampleType.Normal, 2 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (2.0, metrics.SampleType.Normal, 3 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (3.0, metrics.SampleType.Normal, 4 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (4.0, metrics.SampleType.Normal, 5 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (5.0, metrics.SampleType.Normal, 6 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (6.0, metrics.SampleType.Normal, 7 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (7.0, metrics.SampleType.Normal, 8 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (8.0, metrics.SampleType.Normal, 9 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (9.0, metrics.SampleType.Normal, 10 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
                (10.0, metrics.SampleType.Normal, 11 / 11, {"body": ["a"], "operation-type": "bulk", "size": 11}),
            ],
            schedule,
        )

    @pytest.mark.asyncio
    async def test_infinite_schedule_without_progress_indication(self):
        task = track.Task(
            "time-based",
            track.Operation(
                "time-based",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={"body": ["a"]},
                param_source="driver-test-param-source",
            ),
            warmup_time_period=0,
            clients=4,
            params={"target-throughput": 4, "clients": 4},
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        await self.assert_schedule(
            [
                (0.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "bulk"}),
                (1.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "bulk"}),
                (2.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "bulk"}),
                (3.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "bulk"}),
                (4.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "bulk"}),
            ],
            schedule,
            infinite_schedule=True,
        )

    @pytest.mark.asyncio
    async def test_finite_schedule_with_progress_indication(self):
        task = track.Task(
            "time-based",
            track.Operation(
                "time-based",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={"body": ["a"], "size": 5},
                param_source="driver-test-param-source",
            ),
            warmup_time_period=0,
            clients=4,
            params={"target-throughput": 4, "clients": 4},
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        await self.assert_schedule(
            [
                (0.0, metrics.SampleType.Normal, 1 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
                (1.0, metrics.SampleType.Normal, 2 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
                (2.0, metrics.SampleType.Normal, 3 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
                (3.0, metrics.SampleType.Normal, 4 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
                (4.0, metrics.SampleType.Normal, 5 / 5, {"body": ["a"], "operation-type": "bulk", "size": 5}),
            ],
            schedule,
            infinite_schedule=False,
        )

    @pytest.mark.asyncio
    async def test_schedule_with_progress_determined_by_runner(self):
        task = track.Task(
            "time-based",
            track.Operation(
                "time-based", "driver-test-runner-with-completion", params={"body": ["a"]}, param_source="driver-test-param-source"
            ),
            clients=1,
            params={"target-throughput": 1, "clients": 1},
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        await self.assert_schedule(
            [
                (0.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "driver-test-runner-with-completion"}),
                (1.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "driver-test-runner-with-completion"}),
                (2.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "driver-test-runner-with-completion"}),
                (3.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "driver-test-runner-with-completion"}),
                (4.0, metrics.SampleType.Normal, None, {"body": ["a"], "operation-type": "driver-test-runner-with-completion"}),
            ],
            schedule,
            infinite_schedule=True,
        )

    @pytest.mark.asyncio
    async def test_schedule_for_time_based(self):
        task = track.Task(
            "time-based",
            track.Operation(
                "time-based",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={"body": ["a"], "size": 11},
                param_source="driver-test-param-source",
            ),
            ramp_up_time_period=0.1,
            warmup_time_period=0.1,
            time_period=0.1,
            clients=1,
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule_handle = driver.schedule_for(task_allocation, param_source)
        schedule_handle.start()
        # first client does not wait
        assert schedule_handle.ramp_up_wait_time == 0.0
        schedule = schedule_handle()

        last_progress = -1

        async for invocation_time, sample_type, progress_percent, runner, params in schedule:
            # we're not throughput throttled
            assert invocation_time == 0
            if progress_percent <= 0.5:
                assert metrics.SampleType.Warmup == sample_type
            else:
                assert metrics.SampleType.Normal == sample_type
            assert last_progress < progress_percent
            last_progress = progress_percent
            assert round(progress_percent, 2) >= 0.0
            assert round(progress_percent, 2) <= 1.0
            assert runner is not None
            assert params == {"body": ["a"], "operation-type": "bulk", "size": 11}

    @pytest.mark.asyncio
    async def test_schedule_for_time_based_with_multiple_clients(self):
        task = track.Task(
            "time-based",
            track.Operation(
                "time-based",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={"body": ["a"], "size": 11},
                param_source="driver-test-param-source",
            ),
            ramp_up_time_period=0.1,
            warmup_time_period=0.1,
            time_period=0.1,
            clients=4,
        )

        param_source = track.operation_parameters(self.test_track, task)
        task_allocation = driver.TaskAllocation(
            task=task,
            # assume this task is embedded in a parallel structure
            # with 8 clients in total
            client_index_in_task=0,
            global_client_index=4,
            total_clients=8,
        )
        schedule_handle = driver.schedule_for(task_allocation, param_source)
        schedule_handle.start()
        # client number 4 out of 8 -> 0.1 * (4 / 8) = 0.05
        assert schedule_handle.ramp_up_wait_time == 0.05
        schedule = schedule_handle()

        last_progress = -1

        async for invocation_time, sample_type, progress_percent, runner, params in schedule:
            # we're not throughput throttled
            assert invocation_time == 0
            if progress_percent <= 0.5:
                assert metrics.SampleType.Warmup == sample_type
            else:
                assert metrics.SampleType.Normal == sample_type
            assert last_progress < progress_percent
            last_progress = progress_percent
            assert round(progress_percent, 2) >= 0.0
            assert round(progress_percent, 2) <= 1.0
            assert runner is not None
            assert params == {"body": ["a"], "operation-type": "bulk", "size": 11}


# pylint: disable=too-many-public-methods
class TestAsyncExecutor:
    class NoopContextManager:
        def __init__(self, mock):
            self.mock = mock

        async def __aenter__(self):
            return self

        async def __call__(self, *args):
            return await self.mock(*args)

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return False

        def __str__(self):
            return str(self.mock)

    class StaticRequestTiming:
        def __init__(self, task_start):
            self.task_start = task_start
            self.current_request_start = self.task_start

        def __enter__(self):
            # pretend time advances on each request
            self.current_request_start += 5
            return self

        @property
        def request_start(self):
            return self.current_request_start

        @property
        def request_end(self):
            return self.current_request_start + 0.05

        def __exit__(self, exc_type, exc_val, exc_tb):
            return False

    class VirtualClock:
        def __init__(self):
            self.now = 0.0
            self.sleeps = []

        def perf_counter(self):
            return self.now

        def time(self):
            return self.now

        async def sleep(self, seconds):
            self.sleeps.append(seconds)
            self.now += seconds

    class VirtualRequestTiming:
        def __init__(self, clock):
            self.clock = clock
            self.request_start = None
            self.request_end = None

        def __enter__(self):
            # Requests are instantaneous in this test; only scheduler sleeps advance virtual time.
            self.request_start = self.clock.perf_counter()
            self.request_end = self.request_start
            return self

        def __exit__(self, exc_type, exc_val, exc_tb):
            return False

    class RunnerWithProgress:
        def __init__(self, iterations=5):
            self.iterations_left = iterations
            self.iterations = iterations

        @property
        def completed(self):
            return self.iterations_left <= 0

        @property
        def percent_completed(self):
            return (self.iterations - self.iterations_left) / self.iterations

        async def __call__(self, es, params):
            self.iterations_left -= 1

    class RunnerOverridingThroughput:
        async def __call__(self, es, params):
            return {"weight": 1, "unit": "ops", "throughput": 1.23}

    @staticmethod
    def context_managed(mock):
        return TestAsyncExecutor.NoopContextManager(mock)

    def setup_method(self, method):
        runner.register_default_runners()
        self.runner_with_progress = self.RunnerWithProgress()
        self.runner_overriding_throughput = self.RunnerOverridingThroughput()
        runner.register_runner("unit-test-recovery", self.runner_with_progress, async_runner=True)
        runner.register_runner("override-throughput", self.runner_overriding_throughput, async_runner=True)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_execute_schedule_in_throughput_mode(self, es):
        task_start = time.perf_counter()
        es.new_request_context.return_value = self.StaticRequestTiming(task_start=task_start)
        _headers = elastic_transport.HttpHeaders()
        _headers["content-type"] = "application/json"
        _node = elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200)
        _meta = elastic_transport.ApiResponseMeta(status=200, http_version="1.1", headers=_headers, duration=0.05, node=_node)

        es.bulk = mock.AsyncMock(return_value=elastic_transport.ApiResponse(body=io.BytesIO(b'{"errors": false, "took": 8}'), meta=_meta))

        params.register_param_source_for_name("driver-test-param-source", DriverTestParamSource)
        test_track = track.Track(name="unittest", description="unittest track", indices=None, challenges=None)

        task = track.Task(
            "time-based",
            track.Operation(
                "time-based",
                track.OperationType.Bulk.to_hyphenated_string(),
                params={
                    "body": ["action_metadata_line", "index_line"],
                    "action-metadata-present": True,
                    "bulk-size": 1,
                    "unit": "docs",
                    # we need this because DriverTestParamSource does not know
                    # that we only have one bulk and hence size() returns
                    # incorrect results
                    "size": 1,
                },
                param_source="driver-test-param-source",
            ),
            warmup_time_period=0,
            clients=4,
        )
        param_source = track.operation_parameters(test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        sampler = driver.Sampler(start_timestamp=task_start)
        cancel = threading.Event()
        complete = threading.Event()

        execute_schedule = driver.AsyncExecutor(
            client_id=2,
            task=task,
            schedule=schedule,
            es=driver.EsClients({"default": es}),
            sampler=sampler,
            cancel=cancel,
            complete=complete,
            on_error=OnErrorBehavior.CONTINUE,
        )
        await execute_schedule()

        samples = sampler.samples

        assert len(samples) > 0
        assert not complete.is_set(), "Executor should not auto-complete a normal task"
        previous_absolute_time = -1.0
        previous_relative_time = -1.0
        for sample in samples:
            assert sample.client_id == 2
            assert sample.task == task
            assert previous_absolute_time < sample.absolute_time
            previous_absolute_time = sample.absolute_time
            assert previous_relative_time < sample.relative_time
            previous_relative_time = sample.relative_time
            # we don't have any warmup time period
            assert metrics.SampleType.Normal == sample.sample_type
            # latency equals service time in throughput mode
            assert sample.latency == sample.service_time
            assert sample.total_ops == 1
            assert sample.total_ops_unit == "docs"

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_execute_schedule_with_progress_determined_by_runner(self, es):
        task_start = time.perf_counter()
        es.new_request_context.return_value = self.StaticRequestTiming(task_start=task_start)

        params.register_param_source_for_name("driver-test-param-source", DriverTestParamSource)
        test_track = track.Track(name="unittest", description="unittest track", indices=None, challenges=None)

        task = track.Task(
            "time-based",
            track.Operation(
                "time-based",
                operation_type="unit-test-recovery",
                params={
                    "indices-to-restore": "*",
                    # The runner will determine progress
                    "size": None,
                },
                param_source="driver-test-param-source",
            ),
            warmup_time_period=0,
            clients=4,
        )
        param_source = track.operation_parameters(test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        sampler = driver.Sampler(start_timestamp=task_start)
        cancel = threading.Event()
        complete = threading.Event()

        execute_schedule = driver.AsyncExecutor(
            client_id=2,
            task=task,
            schedule=schedule,
            es=driver.EsClients({"default": es}),
            sampler=sampler,
            cancel=cancel,
            complete=complete,
            on_error=OnErrorBehavior.CONTINUE,
        )
        await execute_schedule()

        samples = sampler.samples

        assert len(samples) == 5
        assert self.runner_with_progress.completed is True
        assert self.runner_with_progress.percent_completed == 1.0
        assert not complete.is_set(), "Executor should not auto-complete a normal task"
        previous_absolute_time = -1.0
        previous_relative_time = -1.0
        for sample in samples:
            assert sample.client_id == 2
            assert sample.task == task
            assert previous_absolute_time < sample.absolute_time
            previous_absolute_time = sample.absolute_time
            assert previous_relative_time < sample.relative_time
            previous_relative_time = sample.relative_time
            # we don't have any warmup time period
            assert metrics.SampleType.Normal == sample.sample_type
            # throughput is not overridden and will be calculated later
            assert sample.throughput is None
            # latency equals service time in throughput mode
            assert sample.latency == sample.service_time
            assert sample.total_ops == 1
            assert sample.total_ops_unit == "ops"

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_execute_schedule_runner_overrides_times(self, es):
        task_start = time.perf_counter()
        es.new_request_context.return_value = self.StaticRequestTiming(task_start=task_start)

        params.register_param_source_for_name("driver-test-param-source", DriverTestParamSource)
        test_track = track.Track(name="unittest", description="unittest track", indices=None, challenges=None)

        task = track.Task(
            "override-throughput",
            track.Operation(
                "override-throughput",
                operation_type="override-throughput",
                params={
                    # we need this because DriverTestParamSource does not know that we only have one iteration and hence
                    # size() returns incorrect results
                    "size": 1
                },
                param_source="driver-test-param-source",
            ),
            warmup_iterations=0,
            iterations=1,
            clients=1,
        )
        param_source = track.operation_parameters(test_track, task)
        task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
        schedule = driver.schedule_for(task_allocation, param_source)

        sampler = driver.Sampler(start_timestamp=task_start)
        cancel = threading.Event()
        complete = threading.Event()

        execute_schedule = driver.AsyncExecutor(
            client_id=0,
            task=task,
            schedule=schedule,
            es=driver.EsClients({"default": es}),
            sampler=sampler,
            cancel=cancel,
            complete=complete,
            on_error=OnErrorBehavior.CONTINUE,
        )
        await execute_schedule()

        samples = sampler.samples

        assert not complete.is_set(), "Executor should not auto-complete a normal task"
        assert len(samples) == 1
        sample = samples[0]
        assert sample.client_id == 0
        assert sample.task == task
        # we don't have any warmup samples
        assert metrics.SampleType.Normal == sample.sample_type
        assert sample.latency == sample.service_time
        assert sample.total_ops == 1
        assert sample.total_ops_unit == "ops"
        assert sample.throughput == 1.23
        assert sample.service_time is not None
        assert sample.time_period is not None

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_execute_schedule_throughput_throttled(self, es, monkeypatch):
        async def perform_request(*args, **kwargs):
            return None

        es.options.return_value = es
        # as this method is called several times we need to return a fresh instance every time as the previous
        # one has been "consumed".
        es.perform_request.side_effect = perform_request

        params.register_param_source_for_name("driver-test-param-source", DriverTestParamSource)
        test_track = track.Track(name="unittest", description="unittest track", indices=None, challenges=None)

        # in one second (0.5 warmup + 0.5 measurement) we should get 1000 [ops/s] / 4 [clients] = 250 samples
        # plus one unthrottled request because the unit-aware scheduler needs the runner's weight before it can
        # calculate the per-client target throughput.
        for target_throughput, expected_samples in {10: 4, 100: 26, 1000: 251}.items():
            clock = self.VirtualClock()
            monkeypatch.setattr(driver, "time", mock.Mock(perf_counter=clock.perf_counter, time=clock.time))
            monkeypatch.setattr(driver, "asyncio", mock.Mock(sleep=clock.sleep))
            es.new_request_context.side_effect = lambda clock=clock: self.VirtualRequestTiming(clock)
            task = track.Task(
                "time-based",
                track.Operation(
                    "time-based",
                    track.OperationType.Search.to_hyphenated_string(),
                    params={
                        "index": "_all",
                        "type": None,
                        "body": {"query": {"match_all": {}}},
                        "request-params": {},
                        "cache": False,
                        "response-compression-enabled": True,
                    },
                    param_source="driver-test-param-source",
                ),
                warmup_time_period=0.5,
                time_period=0.5,
                clients=4,
                params={"target-throughput": target_throughput, "clients": 4},
                completes_parent=True,
            )
            sampler = driver.Sampler(start_timestamp=clock.perf_counter())

            cancel = threading.Event()
            complete = threading.Event()

            param_source = track.operation_parameters(test_track, task)
            task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
            schedule = driver.schedule_for(task_allocation, param_source)
            execute_schedule = driver.AsyncExecutor(
                client_id=0,
                task=task,
                schedule=schedule,
                es=driver.EsClients({"default": es}),
                sampler=sampler,
                cancel=cancel,
                complete=complete,
                on_error=OnErrorBehavior.CONTINUE,
            )
            await execute_schedule()

            samples = sampler.samples

            assert len(samples) == expected_samples
            assert len(clock.sleeps) == expected_samples - 1
            per_client_throughput = target_throughput / task.clients
            assert sum(clock.sleeps) == pytest.approx((expected_samples - 1) / per_client_throughput)
            assert complete.is_set(), "Executor should auto-complete a task that terminates its parent"

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_cancel_execute_schedule(self, es):
        es.init_request_context.return_value = {"request_start": 0, "request_end": 10}
        es.bulk = mock.AsyncMock(return_value=io.BytesIO(b'{"errors": false, "took": 8}'))

        params.register_param_source_for_name("driver-test-param-source", DriverTestParamSource)
        test_track = track.Track(name="unittest", description="unittest track", indices=None, challenges=None)

        # in one second (0.5 warmup + 0.5 measurement) we should get 1000 [ops/s] / 4 [clients] = 250 samples
        for target_throughput in [10, 100, 1000]:
            task = track.Task(
                "time-based",
                track.Operation(
                    "time-based",
                    track.OperationType.Bulk.to_hyphenated_string(),
                    params={"body": ["action_metadata_line", "index_line"], "action-metadata-present": True, "bulk-size": 1},
                    param_source="driver-test-param-source",
                ),
                warmup_time_period=0.5,
                time_period=0.5,
                clients=4,
                params={"target-throughput": target_throughput, "clients": 4},
            )

            param_source = track.operation_parameters(test_track, task)
            task_allocation = driver.TaskAllocation(task=task, client_index_in_task=0, global_client_index=0, total_clients=task.clients)
            schedule = driver.schedule_for(task_allocation, param_source)
            sampler = driver.Sampler(start_timestamp=0)

            cancel = threading.Event()
            complete = threading.Event()
            execute_schedule = driver.AsyncExecutor(
                client_id=0,
                task=task,
                schedule=schedule,
                es=driver.EsClients({"default": es}),
                sampler=sampler,
                cancel=cancel,
                complete=complete,
                on_error=OnErrorBehavior.CONTINUE,
            )

            cancel.set()
            await execute_schedule()

            samples = sampler.samples

            sample_size = len(samples)
            assert sample_size == 0

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_execute_schedule_aborts_on_error(self, es):
        class ExpectedUnitTestException(Exception):
            def __str__(self):
                return "expected unit test exception"

        def run(*args, **kwargs):
            raise ExpectedUnitTestException()

        class ScheduleHandle:
            def __init__(self):
                self.ramp_up_wait_time = 0

            def before_request(self, now):
                pass

            def after_request(self, now, weight, unit, meta_data):
                pass

            def start(self):
                pass

            async def __call__(self):
                invocations = [(0, metrics.SampleType.Warmup, 0, TestAsyncExecutor.context_managed(run), None)]
                for invocation in invocations:
                    yield invocation

        task = track.Task(
            "no-op",
            track.Operation("no-op", track.OperationType.Bulk.to_hyphenated_string(), params={}, param_source="driver-test-param-source"),
            warmup_time_period=0.5,
            time_period=0.5,
            clients=4,
            params={"clients": 4},
        )

        sampler = driver.Sampler(start_timestamp=0)
        cancel = threading.Event()
        complete = threading.Event()
        execute_schedule = driver.AsyncExecutor(
            client_id=2,
            task=task,
            schedule=ScheduleHandle(),
            es=driver.EsClients({"default": es}),
            sampler=sampler,
            cancel=cancel,
            complete=complete,
            on_error=OnErrorBehavior.CONTINUE,
        )

        with pytest.raises(exceptions.RallyError, match=r"Cannot run task \[no-op\]: expected unit test exception"):
            await execute_schedule()

        assert es.call_count == 0

    @pytest.mark.asyncio
    async def test_execute_single_no_return_value(self):
        es = None
        params = None
        runner = mock.AsyncMock()

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 1
        assert unit == "ops"
        assert request_meta_data == {"success": True}

    @pytest.mark.asyncio
    async def test_execute_single_tuple(self):
        es = None
        params = None
        runner = mock.AsyncMock(return_value=(500, "MB"))

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 500
        assert unit == "MB"
        assert request_meta_data == {"success": True}

    @pytest.mark.asyncio
    async def test_execute_single_dict(self):
        es = None
        params = None
        runner = mock.AsyncMock(
            return_value={
                "weight": 50,
                "unit": "docs",
                "some-custom-meta-data": "valid",
                "http-status": 200,
            }
        )

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 50
        assert unit == "docs"
        assert request_meta_data == {
            "some-custom-meta-data": "valid",
            "http-status": 200,
            "success": True,
        }

    @pytest.mark.parametrize("on_error", ["abort", OnErrorBehavior.CONTINUE])
    @pytest.mark.asyncio
    async def test_execute_single_with_connection_error_always_aborts(self, on_error):
        es = None
        params = None
        runner = mock.AsyncMock(side_effect=elasticsearch.ConnectionError(message="Connection error"))

        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await driver.execute_single(self.context_managed(runner), es, params, on_error=on_error)
        assert exc.value.args[0] == "Request returned an error. Error type: transport, Description: Connection error"

    @pytest.mark.asyncio
    async def test_execute_single_with_http_400_aborts_when_specified(self):
        es = None
        params = None
        error_meta = elastic_transport.ApiResponseMeta(
            status=404,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )
        runner = mock.AsyncMock(
            side_effect=elasticsearch.NotFoundError(message="not found", meta=error_meta, body="the requested document could not be found")
        )

        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await driver.execute_single(self.context_managed(runner), es, params, on_error=OnErrorBehavior.ABORT)
        assert exc.value.args[0] == (
            "Request returned an error. Error type: api, Description: not found (the requested document could not be found),"
            " HTTP Status: 404"
        )

    @pytest.mark.asyncio
    async def test_execute_single_with_http_400_with_empty_raw_response_body(self):
        es = None
        params = None
        empty_body = io.BytesIO(b"")
        str_literal_empty_body = str(empty_body)
        error_meta = elastic_transport.ApiResponseMeta(
            status=413,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )
        runner = mock.AsyncMock(side_effect=elasticsearch.ApiError(message=str_literal_empty_body, meta=error_meta, body=empty_body))

        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await driver.execute_single(self.context_managed(runner), es, params, on_error=OnErrorBehavior.ABORT)
        assert exc.value.args[0] == ("Request returned an error. Error type: api, Description: None, HTTP Status: 413")

    @pytest.mark.asyncio
    async def test_execute_single_with_http_400_with_raw_response_body(self):
        es = None
        params = None
        body = io.BytesIO(b"Huge error")
        str_literal = str(body)
        error_meta = elastic_transport.ApiResponseMeta(
            status=499,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )
        runner = mock.AsyncMock(side_effect=elasticsearch.ApiError(message=str_literal, meta=error_meta, body=body))

        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await driver.execute_single(self.context_managed(runner), es, params, on_error=OnErrorBehavior.ABORT)
        assert exc.value.args[0] == ("Request returned an error. Error type: api, Description: Huge error, HTTP Status: 499")

    @pytest.mark.asyncio
    async def test_execute_single_with_http_400_with_non_utf8_raw_response_body(self):
        es = None
        params = None
        body = io.BytesIO(b"\xff")
        str_literal = str(body)
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )
        runner = mock.AsyncMock(side_effect=elasticsearch.ApiError(message=str_literal, meta=error_meta, body=body))

        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await driver.execute_single(self.context_managed(runner), es, params, on_error=OnErrorBehavior.ABORT)
        assert exc.value.args[0] == ("Request returned an error. Error type: api, Description: �, HTTP Status: 400")

    @pytest.mark.asyncio
    async def test_execute_single_with_http_400(self):
        es = None
        params = None
        error_meta = elastic_transport.ApiResponseMeta(
            status=404,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )
        runner = mock.AsyncMock(
            side_effect=elasticsearch.NotFoundError(message="not found", meta=error_meta, body="the requested document could not be found")
        )

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data == {
            "http-status": 404,
            "error-type": "api",
            "error-description": "not found (the requested document could not be found)",
            "success": False,
        }

    @pytest.mark.asyncio
    async def test_execute_single_with_http_413(self):
        es = None
        params = None
        error_meta = elastic_transport.ApiResponseMeta(
            status=413,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )
        runner = mock.AsyncMock(side_effect=elasticsearch.NotFoundError(message="", meta=error_meta, body=""))

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data == {
            "http-status": 413,
            "error-type": "api",
            "error-description": "",
            "success": False,
        }

    @pytest.mark.asyncio
    async def test_execute_single_with_key_error(self):
        class FailingRunner:
            async def __call__(self, *args):
                raise KeyError("bulk-size missing")

            def __str__(self):
                return "failing_mock_runner"

        es = None
        params = collections.OrderedDict()
        # simulating an error; this should be "bulk-size"
        params["bulk"] = 5000
        params["mode"] = "append"
        runner = FailingRunner()

        with pytest.raises(exceptions.SystemSetupError) as exc:
            await driver.execute_single(self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE)
        assert exc.value.args[0] == (
            "Cannot execute [failing_mock_runner]. Provided parameters are: ['bulk', 'mode']. Error: ['bulk-size missing']."
        )

    @pytest.mark.asyncio
    async def test_execute_single_transport_error_with_headers(self):
        """Test that TransportError with headers correctly extracts tracking headers."""
        es = None
        params = None

        # Create a mock error object with headers
        mock_error = mock.Mock()
        mock_error.headers = {
            "X-Cloud-Request-Id": "req-12345",
            "X-Found-Handling-Instance": "node-67890",
            "X-Found-Handling-Cluster": "cluster-abc123",
            "Other-Header": "other-value",
        }

        # Create TransportError with mock errors containing headers
        transport_error = elasticsearch.TransportError(message="Transport failed")
        transport_error.errors = [mock_error]

        runner = mock.AsyncMock(side_effect=transport_error)

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data["success"] is False
        assert request_meta_data["error-type"] == "transport"
        assert request_meta_data["request_id"] == "req-12345"
        assert request_meta_data["handling_node"] == "node-67890"
        assert request_meta_data["handling_cluster"] == "cluster-abc123"
        # Verify other headers are not included
        assert "other-header" not in request_meta_data
        assert "Other-Header" not in request_meta_data

    @pytest.mark.asyncio
    async def test_execute_single_transport_error_with_partial_headers(self):
        """Test that TransportError with only some tracking headers extracts what's available."""
        es = None
        params = None

        # Create a mock error object with only one of the tracked headers
        mock_error = mock.Mock()
        mock_error.headers = {"X-Cloud-Request-Id": "req-54321", "Some-Other-Header": "ignored"}

        transport_error = elasticsearch.TransportError(message="Transport failed")
        transport_error.errors = [mock_error]

        runner = mock.AsyncMock(side_effect=transport_error)

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data["success"] is False
        assert request_meta_data["error-type"] == "transport"
        assert request_meta_data["request_id"] == "req-54321"
        # These headers should not be present since they weren't in the error
        assert "handling_node" not in request_meta_data
        assert "handling_cluster" not in request_meta_data

    @pytest.mark.asyncio
    async def test_execute_single_transport_error_with_no_tracking_headers(self):
        """Test that TransportError with no tracking headers doesn't add any extra fields."""
        es = None
        params = None

        # Create a mock error object with headers but none of the tracked ones
        mock_error = mock.Mock()
        mock_error.headers = {"Content-Type": "application/json", "Some-Other-Header": "value"}

        transport_error = elasticsearch.TransportError(message="Transport failed")
        transport_error.errors = [mock_error]

        runner = mock.AsyncMock(side_effect=transport_error)

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data["success"] is False
        assert request_meta_data["error-type"] == "transport"
        # None of the tracked headers should be present
        assert "request_id" not in request_meta_data
        assert "handling_node" not in request_meta_data
        assert "handling_cluster" not in request_meta_data

    @pytest.mark.asyncio
    async def test_execute_single_transport_error_without_headers_attribute(self):
        """Test that TransportError without headers attribute doesn't cause errors."""
        es = None
        params = None

        # Create a mock error object without headers attribute
        mock_error = mock.Mock()
        # Explicitly delete headers attribute to mimic an error object without it
        del mock_error.headers

        transport_error = elasticsearch.TransportError(message="Transport failed")
        transport_error.errors = [mock_error]

        runner = mock.AsyncMock(side_effect=transport_error)

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data["success"] is False
        assert request_meta_data["error-type"] == "transport"
        # None of the tracked headers should be present
        assert "request_id" not in request_meta_data
        assert "handling_node" not in request_meta_data
        assert "handling_cluster" not in request_meta_data

    @pytest.mark.asyncio
    async def test_execute_single_transport_error_without_errors_attribute(self):
        """Test that TransportError without errors attribute doesn't cause errors."""
        es = None
        params = None

        transport_error = elasticsearch.TransportError(message="Transport failed")
        # Don't set the errors attribute or set it to None

        runner = mock.AsyncMock(side_effect=transport_error)

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data["success"] is False
        assert request_meta_data["error-type"] == "transport"
        # None of the tracked headers should be present
        assert "request_id" not in request_meta_data
        assert "handling_node" not in request_meta_data
        assert "handling_cluster" not in request_meta_data

    @pytest.mark.asyncio
    async def test_execute_single_api_error_with_headers(self):
        """Test that ApiError with headers correctly extracts tracking headers."""
        es = None
        params = None

        # Create a mock error object with headers
        mock_error = mock.Mock()
        mock_error.headers = {
            "X-Cloud-Request-Id": "api-req-98765",
            "X-Found-Handling-Instance": "api-node-13579",
            "X-Found-Handling-Cluster": "api-cluster-xyz789",
            "Content-Type": "application/json",
        }

        error_meta = elastic_transport.ApiResponseMeta(
            status=500,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )

        # Create ApiError with mock errors containing headers
        api_error = elasticsearch.ApiError(message="API failed", meta=error_meta, body="Internal server error")
        api_error.errors = [mock_error]

        runner = mock.AsyncMock(side_effect=api_error)

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data["success"] is False
        assert request_meta_data["error-type"] == "api"
        assert request_meta_data["http-status"] == 500
        assert request_meta_data["request_id"] == "api-req-98765"
        assert request_meta_data["handling_node"] == "api-node-13579"
        assert request_meta_data["handling_cluster"] == "api-cluster-xyz789"

    @pytest.mark.asyncio
    async def test_execute_single_api_error_with_partial_headers(self):
        """Test that ApiError with only some tracking headers extracts what's available."""
        es = None
        params = None

        # Create a mock error object with only one tracked header
        mock_error = mock.Mock()
        mock_error.headers = {"X-Found-Handling-Instance": "api-node-only", "Authorization": "Bearer token"}

        error_meta = elastic_transport.ApiResponseMeta(
            status=403,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )

        api_error = elasticsearch.ApiError(message="Forbidden", meta=error_meta, body="Access denied")
        api_error.errors = [mock_error]

        runner = mock.AsyncMock(side_effect=api_error)

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data["success"] is False
        assert request_meta_data["error-type"] == "api"
        assert request_meta_data["http-status"] == 403
        assert request_meta_data["handling_node"] == "api-node-only"
        # These headers should not be present since they weren't in the error
        assert "request_id" not in request_meta_data
        assert "handling_cluster" not in request_meta_data

    @pytest.mark.asyncio
    async def test_execute_single_api_error_without_errors_attribute(self):
        """Test that ApiError without errors attribute doesn't cause errors."""
        es = None
        params = None

        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0.0,
            node=elastic_transport.NodeConfig(scheme="http", host="localhost", port=9200),
        )

        # Create ApiError without setting errors attribute
        api_error = elasticsearch.ApiError(message="Bad request", meta=error_meta, body="Invalid input")

        runner = mock.AsyncMock(side_effect=api_error)

        ops, unit, request_meta_data = await driver.execute_single(
            self.context_managed(runner), es, params, on_error=OnErrorBehavior.CONTINUE
        )

        assert ops == 0
        assert unit == "ops"
        assert request_meta_data["success"] is False
        assert request_meta_data["error-type"] == "api"
        assert request_meta_data["http-status"] == 400
        # None of the tracked headers should be present
        assert "request_id" not in request_meta_data
        assert "handling_node" not in request_meta_data
        assert "handling_cluster" not in request_meta_data


class TestAsyncProfiler:
    @pytest.mark.asyncio
    async def test_profiler_is_a_transparent_wrapper(self):
        f_called = False

        async def f(x):
            nonlocal f_called
            f_called = True
            return x * 2

        profiler = driver.AsyncProfiler(f)
        assert await profiler(1) == 2
        assert f_called


class TestSamplePostprocessorProfiling:
    def task(self):
        return track.Task("search-task", track.Operation("search-op", "search", param_source="driver-test-param-source"))

    def sample(self, task, client_id=0, absolute_time=38598, request_start=24, sample_type=metrics.SampleType.Warmup, profile=None):
        return driver.Sample(
            client_id,
            absolute_time,
            request_start,
            0,
            task,
            sample_type,
            None,
            0.01,
            0.007,
            0.009,
            None,
            1,
            "ops",
            1,
            1 / 2,
            profile=profile,
        )

    def profile_attachment(self, mode="warmup", iteration=1, response=None, **kwargs):
        attachment = {"mode": mode, "iteration": iteration, "complete": response is not None, "response": response}
        attachment.update(kwargs)
        return attachment

    def ordinary_metric_calls(self, metrics_store):
        return [
            c
            for c in metrics_store.put_value_cluster_level.call_args_list
            if isinstance(c.kwargs["sample_type"], metrics.SampleType) and c.kwargs["name"] != "throughput"
        ]

    def throughput_calls(self, metrics_store):
        return [c for c in metrics_store.put_value_cluster_level.call_args_list if c.kwargs["name"] == "throughput"]

    @mock.patch("esrally.metrics.MetricsStore")
    def test_warmup_profiling_keeps_measured_downsampling_positions(self, profiled_store):
        # NOTE: identical sample streams, except that the second warmup invocation is profiled;
        # the ordinary documents and their downsampling slots must be identical
        task = self.task()

        def samples(profiled):
            profile = self.profile_attachment(response={"shards": []}) if profiled else None
            return [
                self.sample(task, absolute_time=38598, request_start=24),
                self.sample(task, absolute_time=38599, request_start=25, profile=profile),
                self.sample(task, absolute_time=38600, request_start=26, sample_type=metrics.SampleType.Normal),
                self.sample(task, absolute_time=38601, request_start=27, sample_type=metrics.SampleType.Normal),
                self.sample(task, absolute_time=38602, request_start=28, sample_type=metrics.SampleType.Normal),
            ]

        plain_store = mock.Mock()
        driver.SamplePostprocessor(plain_store, downsample_factor=2, track_meta_data={}, challenge_meta_data={})(samples(profiled=False))
        driver.SamplePostprocessor(profiled_store, downsample_factor=2, track_meta_data={}, challenge_meta_data={})(samples(profiled=True))

        plain_ordinary = self.ordinary_metric_calls(plain_store)
        profiled_ordinary = self.ordinary_metric_calls(profiled_store)
        # the profiled invocation occupies its positional slot but emits no ordinary documents
        plain_without_profiled_invocation = [c for c in plain_ordinary if c.kwargs["absolute_time"] != 38599]
        assert profiled_ordinary == plain_without_profiled_invocation
        # downsampling factor 2 keeps positions 0, 2, 4
        assert sorted({c.kwargs["absolute_time"] for c in profiled_ordinary}) == [38598, 38600, 38602]
        # throughput inputs are identical: the profiled warmup sample stays in the stream
        assert self.throughput_calls(profiled_store) == self.throughput_calls(plain_store)

    @mock.patch("esrally.metrics.MetricsStore")
    def test_profiled_warmup_sample_emits_profile_documents(self, metrics_store):
        task = self.task()
        profile = self.profile_attachment(
            iteration=4,
            response={"shards": [{"node_id": "n0"}]},
            fingerprint="a" * 64,
            response_bytes=123,
        )
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=1, track_meta_data={}, challenge_meta_data={})
        post_process([self.sample(task, profile=profile)])

        profile_metric_calls = [
            c for c in metrics_store.put_value_cluster_level.call_args_list if c.kwargs["sample_type"] == "profile_warmup"
        ]
        assert {c.kwargs["name"] for c in profile_metric_calls} == {"latency", "processing_time"}
        for c in profile_metric_calls:
            assert c.kwargs["meta_data"]["profile_iteration"] == 4
            assert c.kwargs["meta_data"]["profile_complete"] is True
            assert c.kwargs["meta_data"]["profile_request_fingerprint"] == "a" * 64
            assert c.kwargs["meta_data"]["profile_response_bytes"] == 123
            assert c.kwargs["meta_data"]["client_id"] == 0

        doc = metrics_store.put_doc.call_args.args[0]
        assert doc["name"] == "service_time"
        assert doc["sample-type"] == "profile_warmup"
        assert doc["task"] == "search-task"
        assert doc["profile_response"] == {"shards": [{"node_id": "n0"}]}
        assert doc["response-timestamp"] == int(38598 * 1000 + 7.0)

    @mock.patch("esrally.metrics.MetricsStore")
    def test_incomplete_capture_omits_profile_response(self, metrics_store):
        task = self.task()
        profile = self.profile_attachment(response=None, capture_error="size_exceeded", response_bytes=999)
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=1, track_meta_data={}, challenge_meta_data={})
        post_process([self.sample(task, profile=profile)])
        doc = metrics_store.put_doc.call_args.args[0]
        assert "profile_response" not in doc
        meta = metrics_store.put_doc.call_args.kwargs["meta_data"]
        assert meta["profile_complete"] is False
        assert meta["profile_capture_error"] == "size_exceeded"
        assert meta["profile_response_bytes"] == 999

    @mock.patch("esrally.metrics.MetricsStore")
    def test_post_measurement_samples_are_pure_diagnostics(self, metrics_store):
        task = self.task()
        profile = self.profile_attachment(mode="post_measurement", iteration=2, response={"drivers": []}, requested_iterations=3)
        measured = self.sample(task, absolute_time=38598, sample_type=metrics.SampleType.Normal)
        diagnostic = self.sample(task, absolute_time=38700, sample_type=metrics.SampleType.Normal, profile=profile)
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=1, track_meta_data={}, challenge_meta_data={})
        post_process([measured, diagnostic])

        # ordinary documents only for the measured sample
        assert {c.kwargs["absolute_time"] for c in self.ordinary_metric_calls(metrics_store)} == {38598}
        # throughput only from the measured sample
        assert {c.kwargs["absolute_time"] for c in self.throughput_calls(metrics_store)} == {38598}
        # all three timing documents carry the post-measurement sample type
        profile_calls = [
            c for c in metrics_store.put_value_cluster_level.call_args_list if c.kwargs["sample_type"] == "profile_post_measurement"
        ]
        assert {c.kwargs["name"] for c in profile_calls} == {"latency", "processing_time"}
        doc = metrics_store.put_doc.call_args.args[0]
        assert doc["sample-type"] == "profile_post_measurement"
        meta = metrics_store.put_doc.call_args.kwargs["meta_data"]
        assert meta["profile_iteration"] == 2
        assert meta["profile_requested_iterations"] == 3

    @mock.patch("esrally.metrics.MetricsStore")
    def test_profile_documents_bypass_downsampling(self, metrics_store):
        task = self.task()
        samples = [
            self.sample(task, absolute_time=38598 + i, profile=self.profile_attachment(iteration=i + 1, response={"x": i}))
            for i in range(3)
        ]
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=10, track_meta_data={}, challenge_meta_data={})
        post_process(samples)
        assert metrics_store.put_doc.call_count == 3


class TestAsyncExecutorWarmupProfiling:
    class FakeSchedule:
        # NOTE: yields one invocation per given sample type; mirrors the ScheduleHandle interface used by AsyncExecutor
        def __init__(self, runner, sample_types, params):
            self.runner = runner
            self.sample_types = sample_types
            self.params = params
            self.ramp_up_wait_time = 0

        def start(self):
            pass

        def before_request(self, now):
            pass

        def after_request(self, now, weight, unit, request_meta_data):
            pass

        def __call__(self):
            async def generator():
                for i, sample_type in enumerate(self.sample_types):
                    yield 0, sample_type, (i + 1) / len(self.sample_types), self.runner, self.params

            return generator()

    class CapturingRunner:
        # NOTE: returns capture results only for profiled invocations, like the search and esql runners
        def __init__(self, fail=False):
            self.calls = []
            self.fail = fail
            self.completed = None
            self.percent_completed = None

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return False

        async def __call__(self, es, params):
            self.calls.append(dict(params))
            if self.fail:
                return {"weight": 0, "unit": "ops", "success": False, "error-type": "api"}
            result = {"weight": 1, "unit": "ops", "success": True}
            if params.get("profile-capture"):
                result.update(
                    {
                        "profile_complete": True,
                        "profile_response": {"shards": [{"node_id": "n0"}]},
                        "profile_response_bytes": 42,
                        "profile_request_fingerprint": "f" * 64,
                    }
                )
            return result

    def task(self):
        return track.Task("search-task", track.Operation("search-op", "search"))

    async def run(self, sample_types, profile_config, fail=False, client_id=0):
        es = mock.Mock()
        es.new_request_context.return_value = TestAsyncExecutor.StaticRequestTiming(task_start=0)
        capturing_runner = self.CapturingRunner(fail=fail)
        source_params = {"index": "logs", "body": {"query": {"match_all": {}}}}
        sampler = driver.Sampler(start_timestamp=0)
        executor = driver.AsyncExecutor(
            client_id=client_id,
            task=self.task(),
            schedule=self.FakeSchedule(capturing_runner, sample_types, source_params),
            es=driver.EsClients({"default": es}),
            sampler=sampler,
            cancel=threading.Event(),
            complete=threading.Event(),
            on_error=OnErrorBehavior.CONTINUE,
            profile_config=profile_config,
        )
        await executor()
        return capturing_runner, sampler.samples, source_params

    def config(self, iterations="all", warmup_enabled=True, max_response_bytes=1024):
        return profiling.ProfileConfig.from_dict(
            {"enabled": True, "warmup": {"enabled": warmup_enabled, "iterations": iterations}, "max_response_bytes": max_response_bytes}
        )

    W = metrics.SampleType.Warmup
    N = metrics.SampleType.Normal

    @pytest.mark.asyncio
    async def test_profiles_exactly_the_selected_warmup_iterations(self):
        sample_types = [self.W] * 10 + [self.N] * 5
        capturing_runner, samples, _ = await self.run(sample_types, self.config(iterations=[1, 4, 9]))
        profiled = [i + 1 for i, call in enumerate(capturing_runner.calls) if call.get("profile-capture")]
        assert profiled == [1, 4, 9]
        assert [s.profile["iteration"] for s in samples if s.profile] == [1, 4, 9]

    @pytest.mark.asyncio
    async def test_does_not_add_requests_or_samples(self):
        sample_types = [self.W] * 10 + [self.N] * 5
        capturing_runner, samples, _ = await self.run(sample_types, self.config())
        assert len(capturing_runner.calls) == 15
        assert len(samples) == 15
        # profiled samples keep their internal warmup classification
        assert [s.sample_type for s in samples] == sample_types

    @pytest.mark.asyncio
    async def test_all_profiles_every_warmup_request_and_no_measured_request(self):
        sample_types = [self.W] * 4 + [self.N] * 3
        _, samples, _ = await self.run(sample_types, self.config(iterations="all"))
        assert [s.profile is not None for s in samples] == [True] * 4 + [False] * 3

    @pytest.mark.asyncio
    async def test_counts_requests_of_a_time_based_warmup_period(self):
        # a time-based warmup period yields an a priori unknown number of warmup invocations
        sample_types = [self.W] * 3 + [self.N] * 2
        _, samples, _ = await self.run(sample_types, self.config(iterations="2-5"))
        assert [s.profile["iteration"] for s in samples if s.profile] == [2, 3]

    @pytest.mark.asyncio
    async def test_unreached_selection_is_logged(self, caplog):
        sample_types = [self.W] * 3 + [self.N]
        with caplog.at_level(logging.INFO, logger="esrally.driver.driver"):
            await self.run(sample_types, self.config(iterations=[2, 7, 9]))
        assert any("[7, 9] were not reached" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_capture_results_move_into_the_attachment(self):
        _, samples, _ = await self.run([self.W], self.config())
        sample = samples[0]
        assert sample.profile == {
            "mode": "warmup",
            "iteration": 1,
            "complete": True,
            "response": {"shards": [{"node_id": "n0"}]},
            "response_bytes": 42,
            "fingerprint": "f" * 64,
        }
        assert not any(k.startswith("profile_") for k in sample.request_meta_data)

    @pytest.mark.asyncio
    async def test_passes_size_limit_and_does_not_mutate_source_params(self):
        capturing_runner, _, source_params = await self.run([self.W], self.config(max_response_bytes=777))
        assert capturing_runner.calls[0]["profile-max-response-bytes"] == 777
        assert "profile-capture" not in source_params

    @pytest.mark.asyncio
    async def test_failed_profiled_request_is_reported(self):
        _, samples, _ = await self.run([self.W], self.config(), fail=True)
        assert samples[0].profile["complete"] is False
        assert samples[0].profile["capture_error"] == "request_failed"
        assert samples[0].request_meta_data["success"] is False

    @pytest.mark.asyncio
    async def test_disabled_warmup_profiling_profiles_nothing(self):
        capturing_runner, samples, _ = await self.run([self.W] * 3, self.config(warmup_enabled=False))
        assert not any(call.get("profile-capture") for call in capturing_runner.calls)
        assert all(s.profile is None for s in samples)

    @pytest.mark.asyncio
    async def test_no_profile_config_leaves_params_untouched(self):
        capturing_runner, samples, _ = await self.run([self.W] * 3, profile_config=None)
        assert all("profile-capture" not in call for call in capturing_runner.calls)
        assert all(s.profile is None for s in samples)

    @pytest.mark.asyncio
    async def test_clients_count_independently(self):
        sample_types = [self.W] * 5
        _, samples_client_0, _ = await self.run(sample_types, self.config(iterations=[2, 5]), client_id=0)
        _, samples_client_1, _ = await self.run(sample_types, self.config(iterations=[2, 5]), client_id=1)
        for samples in (samples_client_0, samples_client_1):
            assert [s.profile["iteration"] for s in samples if s.profile] == [2, 5]


class TestProfilingStatisticsIsolation:
    def race_results(self, profiled, downsample_factor):
        cfg = config.Config()
        cfg.add(config.Scope.application, "system", "env.name", "unittest")
        cfg.add(config.Scope.application, "track", "params", {})
        store = metrics.InMemoryMetricsStore(cfg)
        store.open("race-id", datetime(2026, 11, 3), "unittest", "default", "defaults", create=True)

        task = track.Task("search-task", track.Operation("search-op", "search"), warmup_iterations=6, iterations=12)
        challenge = track.Challenge("default", schedule=[task])
        test_track = track.Track(name="unittest", challenges=[challenge])

        samples = []
        for i in range(18):
            sample_type = metrics.SampleType.Warmup if i < 6 else metrics.SampleType.Normal
            profile = None
            if profiled and i in (1, 4):
                profile = {"mode": "warmup", "iteration": i + 1, "complete": True, "response": {"shards": []}}
            service_time = 0.001 * (1 + (i * 7) % 11)
            samples.append(
                driver.Sample(
                    0,
                    1000 + i,
                    i,
                    0,
                    task,
                    sample_type,
                    {"success": True},
                    service_time,
                    service_time,
                    service_time,
                    None,
                    1,
                    "ops",
                    i + 1,
                    (i + 1) / 18,
                    profile=profile,
                )
            )
        if profiled:
            for n in range(3):
                profile = {"mode": "post_measurement", "iteration": n + 1, "complete": True, "response": {"drivers": []}}
                samples.append(
                    driver.Sample(
                        0,
                        2000 + n,
                        100 + n,
                        0,
                        task,
                        metrics.SampleType.Normal,
                        {"success": False},
                        9.0,
                        9.0,
                        9.0,
                        None,
                        1,
                        "ops",
                        100 + n,
                        1.0,
                        profile=profile,
                    )
                )

        driver.SamplePostprocessor(store, downsample_factor=downsample_factor, track_meta_data={}, challenge_meta_data={})(samples)
        stats = metrics.GlobalStatsCalculator(store, test_track, challenge)()
        return stats, store

    def test_profiling_samples_do_not_change_ordinary_statistics(self):
        plain_stats, _ = self.race_results(profiled=False, downsample_factor=1)
        profiled_stats, profiled_store = self.race_results(profiled=True, downsample_factor=1)
        assert profiled_stats.op_metrics == plain_stats.op_metrics
        # the diagnostic documents exist, but outside ordinary statistics
        sample_types = {d["sample-type"] for d in profiled_store.docs if d["name"] == "service_time"}
        assert {"profile_warmup", "profile_post_measurement", "normal", "warmup"} <= sample_types

    def test_downsampling_only_affects_the_approximate_warmup_window(self):
        # NOTE: with downsampling, the warmup window of a plain run is computed from the kept warmup documents
        # only and under-reports the warmup end. Profiled warmup documents bypass downsampling, so the window
        # of a profiled run can only move toward the true warmup boundaries; measured statistics are identical.
        plain_stats, _ = self.race_results(profiled=False, downsample_factor=3)
        profiled_stats, _ = self.race_results(profiled=True, downsample_factor=3)
        exact_stats, _ = self.race_results(profiled=False, downsample_factor=1)
        warmup_window_keys = {"warmup_start_timestamp", "warmup_end_timestamp"}
        plain, profiled, exact = plain_stats.op_metrics[0], profiled_stats.op_metrics[0], exact_stats.op_metrics[0]
        assert {k: v for k, v in profiled.items() if k not in warmup_window_keys} == {
            k: v for k, v in plain.items() if k not in warmup_window_keys
        }
        assert plain["warmup_start_timestamp"] == profiled["warmup_start_timestamp"] == exact["warmup_start_timestamp"]
        assert plain["warmup_end_timestamp"] <= profiled["warmup_end_timestamp"] <= exact["warmup_end_timestamp"]


class TestPostMeasurementAllocation:
    def search_task(self, name, clients=1, completes_parent=False):
        return track.Task(name, op(name, track.OperationType.Search), clients=clients, completes_parent=completes_parent)

    @staticmethod
    def measured_entries(allocations):
        # NOTE: profile steps occupy the same columns for all clients; drop them and their trailing join point
        profile_columns = set()
        for column in range(len(allocations[0])):
            if any(isinstance(row[column], driver.TaskAllocation) and row[column].is_post_measurement_profile for row in allocations):
                profile_columns.update({column, column + 1})

        def comparable(entry):
            # join point ids shift when profile steps are inserted; their coordination semantics must not change
            if isinstance(entry, driver.JoinPoint):
                return ("join-point", entry.clients_executing_completing_task, entry.any_task_completes_parent)
            return entry

        return [[comparable(entry) for column, entry in enumerate(row) if column not in profile_columns] for row in allocations]

    def test_no_profiling_keeps_the_allocation_matrix(self):
        task = self.search_task("search", clients=2)
        plain = driver.Allocator([task]).allocations
        with_resolver = driver.Allocator([task], post_measurement_iterations=lambda t: 0).allocations
        assert with_resolver == plain

    def test_profile_step_follows_the_measured_join_point(self):
        task = self.search_task("search", clients=2)
        allocator = driver.Allocator([task], post_measurement_iterations=lambda t: 3)
        for client_index, client_allocations in enumerate(allocator.allocations):
            assert isinstance(client_allocations[0], driver.JoinPoint)
            measured, measured_join_point, profile, profile_join_point = client_allocations[1:]
            assert not measured.is_post_measurement_profile
            assert isinstance(measured_join_point, driver.JoinPoint)
            assert profile.is_post_measurement_profile
            assert profile.post_measurement_iterations == 3
            assert profile.task is task
            assert profile.client_index_in_task == measured.client_index_in_task == client_index
            assert isinstance(profile_join_point, driver.JoinPoint)
        assert len(allocator.join_points) == 3
        assert allocator.tasks_per_joinpoint == [{task}, {task}]

    def test_measured_allocations_are_unchanged(self):
        a = self.search_task("a", clients=2)
        b = self.search_task("b", clients=3)
        c = self.search_task("c")
        schedule = [a, track.Parallel([b, c]), a]
        plain = driver.Allocator(schedule).allocations
        profiled = driver.Allocator(schedule, post_measurement_iterations=lambda t: 2 if t.name in ("a", "b") else 0).allocations
        assert self.measured_entries(profiled) == self.measured_entries(plain)

    def test_parallel_element_gets_one_combined_profile_step(self):
        b = self.search_task("b", clients=2, completes_parent=True)
        c = self.search_task("c")
        allocator = driver.Allocator([track.Parallel([b, c])], post_measurement_iterations=lambda t: 1 if t.name == "b" else 0)
        allocations = allocator.allocations
        # leading join point, measured step, join point, one profile step, join point
        assert all(len(client_allocations) == 5 for client_allocations in allocations)
        profile_step = [entry for client_allocations in allocations for column, entry in enumerate(client_allocations) if column == 3]
        assert [e.task.name if e else None for e in profile_step] == ["b", "b", None]
        # completion semantics stay on the measured join point only
        assert allocator.join_points[1].preceding_task_completes_parent
        assert not allocator.join_points[2].preceding_task_completes_parent
        assert allocator.join_points[2].clients_executing_completing_task == []

    def test_matrix_stays_rectangular_when_tasks_exceed_clients(self):
        tasks = [self.search_task(f"t{i}") for i in range(5)]
        allocator = driver.Allocator([track.Parallel(tasks, clients=2)], post_measurement_iterations=lambda t: 1)
        lengths = {len(client_allocations) for client_allocations in allocator.allocations}
        assert len(lengths) == 1


class TestPostMeasurementSchedule:
    def setup_method(self, method):
        runner.register_default_runners()

    def test_runs_exactly_the_requested_iterations_as_normal_samples(self):
        task = track.Task(
            "search",
            track.Operation("search", track.OperationType.Search.to_hyphenated_string(), params={"index": "logs", "body": {}}),
            warmup_iterations=100,
            iterations=1000,
        )
        test_track = track.Track(name="unittest", description="unittest track", indices=None, challenges=None)
        allocation = driver.TaskAllocation(task, 0, 0, 1, post_measurement_iterations=3)
        handle = driver.schedule_for(allocation, track.operation_parameters(test_track, task))
        assert handle.ramp_up_wait_time == 0
        handle.start()

        async def collect():
            return [sample_type async for _, sample_type, _, _, _ in handle()]

        assert asyncio.run(collect()) == [metrics.SampleType.Normal] * 3

    def test_ramp_up_does_not_apply(self):
        task = track.Task(
            "search",
            track.Operation("search", track.OperationType.Search.to_hyphenated_string(), params={"index": "logs", "body": {}}),
            warmup_time_period=10,
            ramp_up_time_period=10,
            clients=2,
        )
        test_track = track.Track(name="unittest", description="unittest track", indices=None, challenges=None)
        allocation = driver.TaskAllocation(task, 1, 1, 2, post_measurement_iterations=1)
        assert driver.schedule_for(allocation, track.operation_parameters(test_track, task)).ramp_up_wait_time == 0


class TestPostMeasurementExecution:
    FakeSchedule = TestAsyncExecutorWarmupProfiling.FakeSchedule
    CapturingRunner = TestAsyncExecutorWarmupProfiling.CapturingRunner

    def task(self):
        return track.Task("search-task", track.Operation("search-op", "search"))

    def config(self):
        return profiling.ProfileConfig.from_dict({"enabled": True})

    async def run_post_measurement(self, iterations, executed=None, fail=False, extra_params=None, task=None, complete=None):
        es = mock.Mock()
        es.new_request_context.return_value = TestAsyncExecutor.StaticRequestTiming(task_start=0)
        capturing_runner = self.CapturingRunner(fail=fail)
        source_params = {"index": "logs", "body": {}, **(extra_params or {})}
        sample_types = [metrics.SampleType.Normal] * (iterations if executed is None else executed)
        sampler = driver.Sampler(start_timestamp=0)
        executor = driver.AsyncExecutor(
            client_id=1,
            task=task or self.task(),
            schedule=self.FakeSchedule(capturing_runner, sample_types, source_params),
            es=driver.EsClients({"default": es}),
            sampler=sampler,
            cancel=threading.Event(),
            complete=complete or threading.Event(),
            on_error=OnErrorBehavior.CONTINUE_ON_NETWORK,
            profile_config=self.config(),
            post_measurement_iterations=iterations,
        )
        await executor()
        return capturing_runner, sampler.samples

    @pytest.mark.parametrize("completion", [{"completes_parent": True}, {"any_completes_parent": True}])
    @pytest.mark.asyncio
    async def test_parent_completion_neither_stops_nor_is_signaled(self, completion):
        # NOTE: in the measured step, another client of the same worker sets the shared event when it finishes
        task = track.Task("search-task", track.Operation("search-op", "search"), clients=2, **completion)
        complete = threading.Event()
        complete.set()
        capturing_runner, samples = await self.run_post_measurement(3, task=task, complete=complete)
        assert len(capturing_runner.calls) == 3
        assert [s.profile["iteration"] for s in samples] == [1, 2, 3]

        complete.clear()
        await self.run_post_measurement(1, task=task, complete=complete)
        assert not complete.is_set()

    @pytest.mark.asyncio
    async def test_profiles_every_iteration_with_per_client_numbering(self):
        capturing_runner, samples = await self.run_post_measurement(3)
        assert len(capturing_runner.calls) == 3
        assert all(call["profile-capture"] for call in capturing_runner.calls)
        assert [s.profile["iteration"] for s in samples] == [1, 2, 3]
        assert all(s.profile["mode"] == "post_measurement" and s.profile["requested_iterations"] == 3 for s in samples)
        assert all(s.profile_only for s in samples)

    @pytest.mark.asyncio
    async def test_drops_assertions_from_diagnostic_requests(self):
        capturing_runner, _ = await self.run_post_measurement(
            1, extra_params={"assertions": [{"property": "hits", "condition": ">", "value": 0}]}
        )
        assert "assertions" not in capturing_runner.calls[0]

    @pytest.mark.asyncio
    async def test_shortfall_is_reported_and_not_fatal(self, caplog):
        with caplog.at_level(logging.WARNING, logger="esrally.driver.driver"):
            _, samples = await self.run_post_measurement(5, executed=2)
        assert len(samples) == 2
        assert any("ran [2] of [5] iterations" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_failures_are_recorded_and_not_fatal(self, caplog):
        with caplog.at_level(logging.WARNING, logger="esrally.driver.driver"):
            _, samples = await self.run_post_measurement(2, fail=True)
        assert [s.profile["capture_error"] for s in samples] == ["request_failed", "request_failed"]
        assert any("[2] of [2] post-measurement profiling requests" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_network_errors_do_not_abort(self):
        class ConnectionFailingRunner(self.CapturingRunner):
            async def __call__(self, es, params):
                self.calls.append(dict(params))
                raise elasticsearch.ConnectionError("node unreachable")

        es = mock.Mock()
        es.new_request_context.return_value = TestAsyncExecutor.StaticRequestTiming(task_start=0)
        failing_runner = ConnectionFailingRunner()
        sampler = driver.Sampler(start_timestamp=0)
        executor = driver.AsyncExecutor(
            client_id=0,
            task=self.task(),
            schedule=self.FakeSchedule(failing_runner, [metrics.SampleType.Normal] * 2, {"index": "logs", "body": {}}),
            es=driver.EsClients({"default": es}),
            sampler=sampler,
            cancel=threading.Event(),
            complete=threading.Event(),
            on_error=OnErrorBehavior.CONTINUE_ON_NETWORK,
            profile_config=self.config(),
            post_measurement_iterations=2,
        )
        await executor()
        assert len(failing_runner.calls) == 2
        assert [s.profile["capture_error"] for s in sampler.samples] == ["request_failed", "request_failed"]


class TestPostMeasurementErrorBehavior:
    def adapter(self, on_error):
        cfg = config.Config()
        cfg.add(config.Scope.application, "driver", "profiling", False)
        cfg.add(config.Scope.application, "driver", "assertions", False)
        return driver.AsyncIoAdapter(cfg, None, [], None, None, None, on_error, {}, 0)

    def test_profile_steps_never_abort(self):
        task = track.Task("search", op("search", track.OperationType.Search))
        adapter = self.adapter(OnErrorBehavior.ABORT)
        assert (
            adapter.error_behavior(driver.TaskAllocation(task, 0, 0, 1, post_measurement_iterations=1))
            == OnErrorBehavior.CONTINUE_ON_NETWORK
        )
        assert adapter.error_behavior(driver.TaskAllocation(task, 0, 0, 1)) == OnErrorBehavior.ABORT


class TestPostMeasurementResolution:
    def resolver(self, profile_config):
        cfg = config.Config()
        if profile_config is not None:
            cfg.add(config.Scope.application, "driver", "profile", profile_config)
        d = driver.Driver(mock.Mock(), cfg)
        return d.post_measurement_iterations

    def test_resolves_global_and_task_level_settings(self):
        global_config = profiling.ProfileConfig.from_dict({"enabled": True, "post_measurement": {"extra_iterations": 2}})
        resolve = self.resolver(global_config)
        search = track.Task("search", track.Operation("search", "search"))
        bulk = track.Task("bulk", track.Operation("bulk", "bulk"))
        override = track.Task("esql", track.Operation("esql", "esql"), params={"profile": {"post_measurement": {"extra_iterations": 5}}})
        disabled = track.Task("search-2", track.Operation("search", "search"), params={"profile": False})
        assert resolve(search) == 2
        assert resolve(bulk) == 0
        assert resolve(override) == 5
        assert resolve(disabled) == 0

    def test_without_configuration_nothing_is_added(self):
        assert self.resolver(None)(track.Task("search", track.Operation("search", "search"))) == 0


class TestProfileStorage:
    @mock.patch("esrally.metrics.MetricsStore")
    def test_disabled_payload_persistence_marks_documents_incomplete(self, metrics_store):
        task = track.Task("search-task", track.Operation("search-op", "search"))
        profile = {"mode": "warmup", "iteration": 1, "complete": True, "response": {"shards": []}, "response_bytes": 10}
        sample = driver.Sample(
            0, 38598, 24, 0, task, metrics.SampleType.Warmup, None, 0.01, 0.007, 0.009, None, 1, "ops", 1, 1, profile=profile
        )
        post_process = driver.SamplePostprocessor(metrics_store, downsample_factor=1, track_meta_data={}, challenge_meta_data={})
        post_process.persist_profile_responses = False
        post_process([sample])
        doc = metrics_store.put_doc.call_args.args[0]
        meta = metrics_store.put_doc.call_args.kwargs["meta_data"]
        assert "profile_response" not in doc
        assert meta["profile_complete"] is False
        assert meta["profile_capture_error"] == "storage_failed"
        assert meta["profile_response_bytes"] == 10

    def prepared_driver(self, profile_config, metrics_store):
        cfg = config.Config()
        if profile_config is not None:
            cfg.add(config.Scope.application, "driver", "profile", profile_config)
        d = driver.Driver(mock.Mock(), cfg)
        d.challenge = track.Challenge("default", schedule=[track.Task("search", track.Operation("search", "search"))])
        d.metrics_store = metrics_store
        d.sample_post_processor = driver.SamplePostprocessor(metrics_store, 1, {}, {})
        return d

    def test_profiling_is_inactive_without_configuration(self):
        d = self.prepared_driver(None, mock.Mock())
        assert not d.profiles_requested()

    def test_profiling_is_active_for_a_supported_task(self):
        d = self.prepared_driver(profiling.ProfileConfig.from_dict({"enabled": True}), mock.Mock())
        assert d.profiles_requested()

    def test_rejected_mapping_disables_payload_persistence(self):
        store = mock.Mock(persists_raw_documents=True)
        store.ensure_profile_response_mapping.return_value = "the template is stale"
        d = self.prepared_driver(profiling.ProfileConfig.from_dict({"enabled": True}), store)
        d.prepare_profile_storage()
        assert d.sample_post_processor.persist_profile_responses is False

    def test_compatible_mapping_keeps_payload_persistence(self):
        store = mock.Mock(persists_raw_documents=True)
        store.ensure_profile_response_mapping.return_value = None
        d = self.prepared_driver(profiling.ProfileConfig.from_dict({"enabled": True}), store)
        d.prepare_profile_storage()
        assert d.sample_post_processor.persist_profile_responses is True

    def test_in_memory_store_warns_and_skips_the_preflight(self, caplog):
        store = mock.Mock(persists_raw_documents=False)
        d = self.prepared_driver(profiling.ProfileConfig.from_dict({"enabled": True}), store)
        with caplog.at_level(logging.WARNING, logger="esrally.driver.driver"):
            d.prepare_profile_storage()
        store.ensure_profile_response_mapping.assert_not_called()
        assert any("does not persist profile documents" in r.getMessage() for r in caplog.records)

    def test_in_memory_store_neither_keeps_nor_forwards_payloads(self):
        cfg = config.Config()
        cfg.add(config.Scope.application, "system", "env.name", "unittest")
        cfg.add(config.Scope.application, "track", "params", {})
        store = metrics.InMemoryMetricsStore(cfg)
        store.open("6ebc6e53-ee20-4b0c-99b4-09697987e9f4", datetime(2016, 1, 31), "test", "default", "defaults", create=True)
        d = self.prepared_driver(profiling.ProfileConfig.from_dict({"enabled": True}), store)
        d.prepare_profile_storage()
        task = track.Task("search-task", track.Operation("search-op", "search"))
        profile = {"mode": "warmup", "iteration": 1, "complete": True, "response": {"shards": ["payload"]}, "response_bytes": 20}
        sample = driver.Sample(
            0, 38598, 24, 0, task, metrics.SampleType.Warmup, None, 0.01, 0.007, 0.009, None, 1, "ops", 1, 1, profile=profile
        )

        d.sample_post_processor([sample])

        profile_docs = [doc for doc in store.docs if doc.get("sample-type") == profiling.PROFILE_WARMUP_SAMPLE_TYPE]
        assert profile_docs
        assert all("profile_response" not in doc for doc in profile_docs)
        assert all(doc["meta"]["profile_capture_error"] == "storage_failed" for doc in profile_docs)
        assert b"payload" not in zlib.decompress(store.to_externalizable())
