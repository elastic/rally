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
# pylint: disable=protected-access

import asyncio
import collections
import copy
import gzip
import io
import json
import math
import random
import typing
from unittest import mock
from uuid import uuid4

import elastic_transport
import elasticsearch
import pytest
from elastic_transport import ApiResponse, ApiResponseMeta, HttpHeaders, NodeConfig

from esrally import client, config, exceptions
from esrally.client.asynchronous import RallyAsyncElasticsearch
from esrally.driver import runner


class BaseUnitTestContextManagerRunner:
    async def __aenter__(self):
        self.fp = io.StringIO("many\nlines\nin\na\nfile")
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        self.fp.close()
        return False


class TestRegisterRunner:
    def teardown_method(self, method):
        runner.remove_runner("unit_test")

    @mock.patch("esrally.driver.runner._single_cluster_runner")
    @mock.patch("esrally.driver.runner._multi_cluster_runner")
    @pytest.mark.asyncio
    async def test_register_wrapped_runner_with_multi_cluster_attribute(self, multi_cluster_runner, single_cluster_runner):
        class Wrapper(runner.Delegator):
            def __init__(self, delegate=None):
                super().__init__(delegate=delegate)

            async def __call__(self, *args):
                return args

        class BaseRunner:
            multi_cluster = True

            async def __call__(self, es, params):
                pass

        base_runner = BaseRunner()
        wrapped_runner = Wrapper(base_runner)

        es = None
        params = {}

        single_cluster_runner.return_value = runner.MultiClientRunner(wrapped_runner, "delegate", es, False)
        multi_cluster_runner.return_value = runner.MultiClientRunner(wrapped_runner, "delegate", es, False)
        runner.register_runner(operation_type="unit_test", runner=wrapped_runner, async_runner=True)

        await wrapped_runner(es, params)

        multi_cluster_runner.assert_called_once()
        single_cluster_runner.assert_not_called()

    @mock.patch("esrally.driver.runner._single_cluster_runner")
    @mock.patch("esrally.driver.runner._multi_cluster_runner")
    @pytest.mark.asyncio
    async def test_register_wrapped_runner_with_no_multi_cluster_attribute(self, multi_cluster_runner, single_cluster_runner):
        class Wrapper(runner.Delegator):
            def __init__(self, delegate=None):
                super().__init__(delegate=delegate)

            async def __call__(self, *args):
                return args

        class BaseRunner:
            async def __call__(self, es, params):
                pass

        base_runner = BaseRunner()
        wrapped_runner = Wrapper(base_runner)

        es = None
        params = {}

        single_cluster_runner.return_value = runner.MultiClientRunner(wrapped_runner, "delegate", es, False)
        multi_cluster_runner.return_value = runner.MultiClientRunner(wrapped_runner, "delegate", es, False)
        runner.register_runner(operation_type="unit_test", runner=wrapped_runner, async_runner=True)

        await wrapped_runner(es, params)

        multi_cluster_runner.assert_not_called()
        single_cluster_runner.assert_called_once()

    @pytest.mark.asyncio
    async def test_runner_function_should_be_wrapped(self):
        async def runner_function(*args):
            return args

        runner.register_runner(operation_type="unit_test", runner=runner_function, async_runner=True)
        returned_runner = runner.runner_for("unit_test")
        assert isinstance(returned_runner, runner.NoCompletion)
        assert repr(returned_runner) == "user-defined runner for [runner_function]"
        assert await returned_runner({"default": "default_client", "other": "other_client"}, "param") == ("default_client", "param")

    @pytest.mark.asyncio
    async def test_single_cluster_runner_class_with_context_manager_should_be_wrapped_with_context_manager_enabled(self):
        class UnitTestSingleClusterContextManagerRunner(BaseUnitTestContextManagerRunner):
            async def __call__(self, *args):
                return args

            def __str__(self):
                return "UnitTestSingleClusterContextManagerRunner"

        test_runner = UnitTestSingleClusterContextManagerRunner()
        runner.register_runner(operation_type="unit_test", runner=test_runner, async_runner=True)
        returned_runner = runner.runner_for("unit_test")
        assert isinstance(returned_runner, runner.NoCompletion)
        assert repr(returned_runner) == "user-defined context-manager enabled runner for [UnitTestSingleClusterContextManagerRunner]"
        # test that context_manager functionality gets preserved after wrapping
        async with returned_runner:
            assert await returned_runner({"default": "default_client", "other": "other_client"}, "param") == ("default_client", "param")
        # check that the context manager interface of our inner runner has been respected.
        assert test_runner.fp.closed

    @pytest.mark.asyncio
    async def test_multi_cluster_runner_class_with_context_manager_should_be_wrapped_with_context_manager_enabled(self):
        class UnitTestMultiClusterContextManagerRunner(BaseUnitTestContextManagerRunner):
            multi_cluster = True

            async def __call__(self, *args):
                return args

            def __str__(self):
                return "UnitTestMultiClusterContextManagerRunner"

        test_runner = UnitTestMultiClusterContextManagerRunner()
        runner.register_runner(operation_type="unit_test", runner=test_runner, async_runner=True)
        returned_runner = runner.runner_for("unit_test")
        assert isinstance(returned_runner, runner.NoCompletion)
        assert repr(returned_runner) == "user-defined context-manager enabled runner for [UnitTestMultiClusterContextManagerRunner]"

        # test that context_manager functionality gets preserved after wrapping
        all_clients = {"default": "default_client", "other": "other_client"}
        async with returned_runner:
            assert await returned_runner(all_clients, "param1", "param2") == (all_clients, "param1", "param2")
        # check that the context manager interface of our inner runner has been respected.
        assert test_runner.fp.closed

    @pytest.mark.asyncio
    async def test_single_cluster_runner_class_should_be_wrapped(self):
        class UnitTestSingleClusterRunner:
            async def __call__(self, *args):
                return args

            def __str__(self):
                return "UnitTestSingleClusterRunner"

        test_runner = UnitTestSingleClusterRunner()
        runner.register_runner(operation_type="unit_test", runner=test_runner, async_runner=True)
        returned_runner = runner.runner_for("unit_test")
        assert isinstance(returned_runner, runner.NoCompletion)
        assert repr(returned_runner) == "user-defined runner for [UnitTestSingleClusterRunner]"
        assert await returned_runner({"default": "default_client", "other": "other_client"}, "param") == ("default_client", "param")

    @pytest.mark.asyncio
    async def test_multi_cluster_runner_class_should_be_wrapped(self):
        class UnitTestMultiClusterRunner:
            multi_cluster = True

            async def __call__(self, *args):
                return args

            def __str__(self):
                return "UnitTestMultiClusterRunner"

        test_runner = UnitTestMultiClusterRunner()
        runner.register_runner(operation_type="unit_test", runner=test_runner, async_runner=True)
        returned_runner = runner.runner_for("unit_test")
        assert isinstance(returned_runner, runner.NoCompletion)
        assert repr(returned_runner) == "user-defined runner for [UnitTestMultiClusterRunner]"
        all_clients = {"default": "default_client", "other": "other_client"}
        assert await returned_runner(all_clients, "some_param") == (all_clients, "some_param")


class TestTransportRequestParams:
    # pylint: disable=protected-access
    def test_does_not_mutate_params(self):
        params = {
            "index": "test",
            "request-timeout": 3600,
            "headers": {"header1": "value1"},
            "opaque-id": "test-id1",
            "request-params": {"ignore": [404], "wait_for_completion": "true"},
        }
        original_params = copy.deepcopy(params)

        for _ in range(2):
            actual_params, request_params, transport_params, headers = runner.Runner._transport_request_params(params)

            assert actual_params == {"index": "test", "request-params": {"ignore": [404], "wait_for_completion": "true"}}
            assert request_params == {"wait_for_completion": "true"}
            assert transport_params == {"request_timeout": 3600, "ignore_status": [404]}
            assert headers == {"header1": "value1", "x-opaque-id": "test-id1"}
            assert params == original_params

    def test_does_not_mutate_params_with_top_level_ignore(self):
        params = {"index": "test", "ignore": [400, 404]}
        original_params = copy.deepcopy(params)

        for _ in range(2):
            actual_params, request_params, transport_params, headers = runner.Runner._transport_request_params(params)

            assert actual_params == {"index": "test"}
            assert request_params == {}
            assert transport_params == {"ignore_status": [400, 404]}
            assert headers == {}
            assert params == original_params


class TestAssertingRunner:
    def setup_method(self, method):
        runner.enable_assertions(True)

    def teardown_method(self, method):
        runner.enable_assertions(False)

    @pytest.mark.asyncio
    async def test_asserts_equal_succeeds(self):
        es = None
        response = {
            "hits": {
                "hits": {
                    "value": 5,
                    "relation": "eq",
                },
            },
        }
        delegate = mock.AsyncMock(return_value=response)
        r = runner.AssertingRunner(delegate)
        async with r:
            final_response = await r(
                es,
                {
                    "name": "test-task",
                    "assertions": [
                        {"property": "hits.hits.value", "condition": "==", "value": 5},
                        {"property": "hits.hits.relation", "condition": "==", "value": "eq"},
                    ],
                },
            )

        assert final_response == response

    @pytest.mark.asyncio
    async def test_asserts_equal_fails(self):
        es = None
        response = {
            "hits": {
                "hits": {
                    "value": 10000,
                    "relation": "gte",
                },
            },
        }
        delegate = mock.AsyncMock(return_value=response)
        r = runner.AssertingRunner(delegate)
        with pytest.raises(
            exceptions.RallyTaskAssertionError, match=r"Expected \[hits.hits.relation\] in \[test-task\] to be == \[eq\] but was \[gte\]."
        ):
            async with r:
                await r(
                    es,
                    {
                        "name": "test-task",
                        "assertions": [
                            {"property": "hits.hits.value", "condition": "==", "value": 10000},
                            {"property": "hits.hits.relation", "condition": "==", "value": "eq"},
                        ],
                    },
                )

    @pytest.mark.asyncio
    async def test_raise_asserts_for_non_dicts(self):
        es = None
        response = (1, "ops")
        delegate = mock.AsyncMock(return_value=response)
        r = runner.AssertingRunner(delegate)
        with pytest.raises(
            exceptions.DataError,
            match=r"Cannot check assertion in \[test-task\] as \[<AsyncMock id='\d+'>\] did not return a dict.",
        ):
            async with r:
                await r(
                    es,
                    {
                        "name": "test-task",
                        "assertions": [
                            {
                                "property": "hits.hits.value",
                                "condition": "==",
                                "value": 5,
                            },
                        ],
                    },
                )

    def test_predicates(self):
        r = runner.AssertingRunner(delegate=None)
        assert len(r.predicates) == 5

        predicate_success = {
            # predicate: (expected, actual)
            ">": (5, 10),
            ">=": (5, 5),
            "<": (5, 4),
            "<=": (5, 5),
            "==": (5, 5),
        }

        for predicate, vals in predicate_success.items():
            expected, actual = vals
            assert r.predicates[predicate](expected, actual), f"Expected [{expected} {predicate} {actual}] to succeed."

        predicate_fail = {
            # predicate: (expected, actual)
            ">": (5, 5),
            ">=": (5, 4),
            "<": (5, 5),
            "<=": (5, 6),
            "==": (5, 6),
        }

        for predicate, vals in predicate_fail.items():
            expected, actual = vals
            assert not r.predicates[predicate](expected, actual), f"Expected [{expected} {predicate} {actual}] to fail."


class TestSelectiveJsonParser:
    def doc_as_text(self, doc):
        return io.BytesIO(json.dumps(doc).encode())

    def test_parse_all_expected(self):
        doc = self.doc_as_text(
            {
                "title": "Hello",
                "meta": {
                    "length": 100,
                    "date": {
                        "year": 2000,
                    },
                },
            },
        )

        parsed = runner.parse(
            doc,
            [
                # simple property
                "title",
                # a nested property
                "meta.date.year",
                # ignores unknown properties
                "meta.date.month",
            ],
        )

        assert parsed == {
            "title": "Hello",
            "meta.date.year": 2000,
        }

    def test_list_length(self):
        doc = self.doc_as_text(
            {
                "title": "Hello",
                "meta": {
                    "length": 100,
                    "date": {
                        "year": 2000,
                    },
                },
                "authors": ["George", "Harry"],
                "readers": [
                    {
                        "name": "Tom",
                        "age": 14,
                    },
                    {
                        "name": "Bob",
                        "age": 17,
                    },
                    {
                        "name": "Alice",
                        "age": 22,
                    },
                ],
                "supporters": [],
            }
        )

        parsed = runner.parse(
            doc,
            [
                # simple property
                "title",
                # a nested property
                "meta.date.year",
                # ignores unknown properties
                "meta.date.month",
            ],
            ["authors", "readers", "supporters"],
        )

        assert parsed == {
            "title": "Hello",
            "meta.date.year": 2000,
            "authors": False,
            "readers": False,
            "supporters": True,
        }

    def test_parse_returns_only_found_props(self):
        doc = self.doc_as_text(
            {
                "num_reduce_phases": 3,
                "hits": {"total": {"value": 10}},
                "_clusters": {"total": 2, "successful": 2},
            }
        )
        found = runner.parse(
            doc,
            ["hits.total.value", "num_reduce_phases", "_clusters.total", "_clusters.successful", "nonexistent"],
        )
        assert found == {
            "hits.total.value": 10,
            "num_reduce_phases": 3,
            "_clusters.total": 2,
            "_clusters.successful": 2,
        }
        assert "nonexistent" not in found

    def test_parse_missing_props_not_in_result(self):
        doc = self.doc_as_text({"a": 1, "b": 2})
        found = runner.parse(doc, ["a", "x", "y.z"])
        assert found == {"a": 1}
        assert "x" not in found
        assert "y.z" not in found

    def test_parse_with_cluster_details(self):
        doc = self.doc_as_text(
            {
                "_clusters": {
                    "total": 2,
                    "details": {
                        "c1": {
                            "status": "successful",
                            "indices": "idx1",
                            "took": 5,
                            "timed_out": False,
                            "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
                        },
                        "c2": {
                            "status": "successful",
                            "indices": "idx2",
                            "took": 10,
                            "timed_out": False,
                        },
                    },
                }
            }
        )
        result = runner.parse(doc, ["_clusters.total"], with_cluster_details=True)
        assert result["_clusters.total"] == 2
        details = result["_clusters.details"]
        assert isinstance(details, list)
        assert len(details) == 2
        c1 = next(d for d in details if d["name"] == "c1")
        c2 = next(d for d in details if d["name"] == "c2")
        assert c1["took"] == 5
        assert c1["_shards"] == {"total": 1, "successful": 1, "skipped": 0, "failed": 0}
        assert c2["took"] == 10
        assert "_shards" not in c2

    def test_parse_with_cluster_details_empty_when_absent(self):
        doc = self.doc_as_text({"hits": {"total": {"value": 0}}})
        result = runner.parse(doc, ["hits.total.value"], with_cluster_details=True)
        assert result == {"hits.total.value": 0}
        assert "_clusters.details" not in result


def _build_bulk_body(*lines):
    return "".join(line + "\n" for line in lines)


# pylint: disable=too-many-public-methods
class TestBulkIndexRunner:
    _headers = HttpHeaders()
    _headers["content-type"] = "application/json"
    _node = NodeConfig(scheme="http", host="localhost", port=9200)

    BULK_RESPONSE_META = ApiResponseMeta(status=200, http_version="1.1", headers=_headers, duration=0.1, node=_node)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_missing_params(self, es):
        bulk_response = {
            "errors": False,
            "took": 8,
        }
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response).encode()), meta=self.BULK_RESPONSE_META)
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
            )
        }

        with pytest.raises(exceptions.DataError) as exc:
            await bulk(es, bulk_params)
        assert exc.value.args[0] == (
            "Parameter source for operation 'bulk-index' did not provide the mandatory parameter 'action-metadata-present'. "
            "Add it to your parameter source and try again."
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_success_with_timeout(self, es):
        bulk_response = {
            "errors": False,
            "took": 8,
        }

        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response).encode()), meta=self.BULK_RESPONSE_META)
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
            ),
            "action-metadata-present": True,
            "bulk-size": 3,
            "unit": "docs",
            "timeout": "1m",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 8,
            "index": None,
            "weight": 3,
            "unit": "docs",
            "success": True,
            "success-count": 3,
            "error-count": 0,
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={"timeout": "1m"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_success_with_metadata(self, es):
        bulk_response = {
            "errors": False,
            "took": 8,
        }
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response).encode()), meta=self.BULK_RESPONSE_META)
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
            ),
            "action-metadata-present": True,
            "bulk-size": 3,
            "unit": "docs",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 8,
            "index": None,
            "weight": 3,
            "unit": "docs",
            "success": True,
            "success-count": 3,
            "error-count": 0,
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_simple_bulk_with_timeout_and_headers(self, es):
        bulk_response = {
            "errors": False,
            "took": 8,
        }
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response).encode()), meta=self.BULK_RESPONSE_META)
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                "index_line",
                "index_line",
                "index_line",
            ),
            "action-metadata-present": False,
            "index": "test1",
            "request-timeout": 3.0,
            "headers": {"x-test-id": "1234"},
            "opaque-id": "DESIRED-OPAQUE-ID",
            "bulk-size": 3,
            "unit": "docs",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 8,
            "index": "test1",
            "weight": 3,
            "unit": "docs",
            "success": True,
            "success-count": 3,
            "error-count": 0,
        }

        es.bulk.assert_awaited_with(
            params={},
            body="index_line\nindex_line\nindex_line\n",
            headers={"x-test-id": "1234"},
            index="test1",
            opaque_id="DESIRED-OPAQUE-ID",
            request_timeout=3.0,
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_success_without_metadata(self, es):
        bulk_response = {
            "errors": False,
            "took": 8,
        }
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response).encode()), meta=self.BULK_RESPONSE_META)
        )
        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                "index_line",
                "index_line",
                "index_line",
            ),
            "action-metadata-present": False,
            "bulk-size": 3,
            "unit": "docs",
            "index": "test-index",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 8,
            "index": "test-index",
            "weight": 3,
            "unit": "docs",
            "success": True,
            "success-count": 3,
            "error-count": 0,
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], index="test-index", params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_error(self, es):
        bulk_response_body = {
            "took": 5,
            "errors": True,
            "items": [
                {"index": {"status": 201, "_shards": {"total": 2, "successful": 1, "failed": 0}}},
                {"index": {"status": 500, "_shards": {"total": 2, "successful": 0, "failed": 2}}},
                {"index": {"status": 404, "_shards": {"total": 2, "successful": 0, "failed": 2}}},
            ],
        }
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response_body).encode()), meta=self.BULK_RESPONSE_META)
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
            ),
            "action-metadata-present": True,
            "bulk-size": 3,
            "unit": "docs",
            "index": "test",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "max-doc-status": 500,
            "request-status": 200,
            "took": 5,
            "index": "test",
            "weight": 3,
            "unit": "docs",
            "success": False,
            "success-count": 1,
            "error-count": 2,
            "error-type": "bulk",
            "error-description": "HTTP status: 404 | HTTP status: 500",
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_error_no_shards(self, es):
        bulk_response = {
            "took": 20,
            "errors": True,
            "items": [
                {
                    "create": {
                        "_index": "test",
                        "_type": "doc",
                        "_id": "1",
                        "status": 429,
                        "error": "EsRejectedExecutionException #1",
                    }
                },
                {
                    "create": {
                        "_index": "test",
                        "_type": "doc",
                        "_id": "2",
                        "status": 429,
                        "error": "EsRejectedExecutionException #2",
                    }
                },
                {
                    "create": {
                        "_index": "test",
                        "_type": "doc",
                        "_id": "3",
                        "status": 429,
                        "error": "EsRejectedExecutionException #3",
                    }
                },
            ],
        }

        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response).encode()), meta=self.BULK_RESPONSE_META)
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "index_line",
            ),
            "action-metadata-present": True,
            "detailed-results": False,
            "bulk-size": 3,
            "unit": "docs",
            "index": "test",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 429,
            "took": 20,
            "index": "test",
            "weight": 3,
            "unit": "docs",
            "success": False,
            "success-count": 0,
            "error-count": 3,
            "error-type": "bulk",
            "error-description": " | ".join([f"HTTP status: 429, message: EsRejectedExecutionException #{i}" for i in (1, 2, 3)]),
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_mixed_bulk_with_simple_stats(self, es):
        bulk_response = {
            "took": 30,
            "ingest_took": 20,
            "errors": True,
            "items": [
                {
                    "index": {
                        "_index": "test",
                        "_type": "type1",
                        "_id": "1",
                        "_version": 1,
                        "result": "created",
                        "_shards": {"total": 2, "successful": 1, "failed": 0},
                        "created": True,
                        "status": 201,
                        "_seq_no": 0,
                    }
                },
                {
                    "update": {
                        "_index": "test",
                        "_type": "type1",
                        "_id": "2",
                        "_version": 2,
                        "result": "updated",
                        "_shards": {"total": 2, "successful": 1, "failed": 0},
                        "status": 200,
                        "_seq_no": 1,
                    }
                },
                {
                    "index": {
                        "_index": "test",
                        "_type": "type1",
                        "_id": "3",
                        "_version": 1,
                        "result": "noop",
                        "_shards": {"total": 2, "successful": 0, "failed": 2},
                        "created": False,
                        "status": 500,
                        "_seq_no": -2,
                    }
                },
                {
                    "update": {
                        "_index": "test",
                        "_type": "type1",
                        "_id": "6",
                        "_version": 2,
                        "result": "noop",
                        "_shards": {"total": 2, "successful": 0, "failed": 2},
                        "status": 404,
                        "_seq_no": 5,
                    }
                },
            ],
        }
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response).encode()), meta=self.BULK_RESPONSE_META)
        )
        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "update_line",
                "action_meta_data",
                "index_line",
                "action_meta_data",
                "update_line",
            ),
            "action-metadata-present": True,
            "detailed-results": False,
            "bulk-size": 4,
            "unit": "docs",
            "index": "test",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 500,
            "took": 30,
            "index": "test",
            "weight": 4,
            "unit": "docs",
            "success": False,
            "success-count": 2,
            "error-count": 2,
            "error-type": "bulk",
            "error-description": "HTTP status: 404 | HTTP status: 500",
        }
        assert "ingest_took" not in result, "ingest_took is not extracted with simple stats"

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_mixed_bulk_with_detailed_stats_body_as_string(self, es):
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(
                body={
                    "took": 30,
                    "ingest_took": 20,
                    "errors": True,
                    "items": [
                        {
                            "index": {
                                "_index": "test",
                                "_type": "type1",
                                "_id": "1",
                                "_version": 1,
                                "result": "created",
                                "_shards": {"total": 2, "successful": 1, "failed": 0},
                                "created": True,
                                "status": 201,
                                "_seq_no": 0,
                            }
                        },
                        {
                            "update": {
                                "_index": "test",
                                "_type": "type1",
                                "_id": "2",
                                "_version": 2,
                                "result": "updated",
                                "_shards": {"total": 2, "successful": 1, "failed": 0},
                                "status": 200,
                                "_seq_no": 1,
                            }
                        },
                        {
                            "index": {
                                "_index": "test",
                                "_type": "type1",
                                "_id": "3",
                                "_version": 1,
                                "result": "noop",
                                "_shards": {"total": 2, "successful": 0, "failed": 2},
                                "created": False,
                                "status": 500,
                                "_seq_no": -2,
                            }
                        },
                        {
                            "index": {
                                "_index": "test",
                                "_type": "type1",
                                "_id": "4",
                                "_version": 1,
                                "result": "noop",
                                "_shards": {"total": 2, "successful": 1, "failed": 1},
                                "created": False,
                                "status": 500,
                                "_seq_no": -2,
                            }
                        },
                        {
                            "index": {
                                "_index": "test",
                                "_type": "type1",
                                "_id": "5",
                                "_version": 1,
                                "result": "created",
                                "_shards": {"total": 2, "successful": 1, "failed": 0},
                                "created": True,
                                "status": 201,
                                "_seq_no": 4,
                            }
                        },
                        {
                            "update": {
                                "_index": "test",
                                "_type": "type1",
                                "_id": "6",
                                "_version": 2,
                                "result": "noop",
                                "_shards": {"total": 2, "successful": 0, "failed": 2},
                                "status": 404,
                                "_seq_no": 5,
                            }
                        },
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            )
        )
        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                '{ "index" : { "_index" : "test", "_type" : "type1" } }',
                '{"location" : [-0.1485188, 51.5250666]}',
                '{ "update" : { "_index" : "test", "_type" : "type1", "_id: "2" } }',
                '{"location" : [-0.1479949, 51.5252071]}',
                '{ "index" : { "_index" : "test", "_type" : "type1" } }',
                '{"location" : [-0.1458559, 51.5289059]}',
                '{ "index" : { "_index" : "test", "_type" : "type1" } }',
                '{"location" : [-0.1498551, 51.5282564]}',
                '{ "index" : { "_index" : "test", "_type" : "type1" } }',
                '{"location" : [-0.1487043, 51.5254843]}',
                '{ "update" : { "_index" : "test", "_type" : "type1", "_id: "3" } }',
                '{"location" : [-0.1533367, 51.5261779]}',
            ),
            "action-metadata-present": True,
            "bulk-size": 6,
            "unit": "docs",
            "detailed-results": True,
            "index": "test",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 500,
            "took": 30,
            "ingest_took": 20,
            "index": "test",
            "weight": 6,
            "unit": "docs",
            "success": False,
            "success-count": 3,
            "error-count": 3,
            "error-type": "bulk",
            "error-description": "HTTP status: 404 | HTTP status: 500",
            "ops": {
                "index": collections.Counter({"item-count": 4, "created": 2, "noop": 2}),
                "update": collections.Counter({"item-count": 2, "updated": 1, "noop": 1}),
            },
            "shards_histogram": [
                {"item-count": 3, "shards": {"total": 2, "successful": 1, "failed": 0}},
                {"item-count": 2, "shards": {"total": 2, "successful": 0, "failed": 2}},
                {"item-count": 1, "shards": {"total": 2, "successful": 1, "failed": 1}},
            ],
            "bulk-request-size-bytes": 582,
            "total-document-size-bytes": 234,
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

        es.bulk.return_value.pop("ingest_took")
        result = await bulk(es, bulk_params)
        assert "ingest_took" not in result

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_simple_bulk_with_detailed_stats_body_as_list(self, es):
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(
                body={
                    "took": 30,
                    "ingest_took": 20,
                    "errors": False,
                    "items": [
                        {
                            "index": {
                                "_index": "test",
                                "_type": "type1",
                                "_id": "1",
                                "_version": 1,
                                "result": "created",
                                "_shards": {"total": 2, "successful": 1, "failed": 0},
                                "created": True,
                                "status": 201,
                                "_seq_no": 0,
                            }
                        }
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            )
        )
        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                '{ "index" : { "_index" : "test", "_type" : "type1" } }',
                '{"location" : [-0.1485188, 51.5250666]}',
            ),
            "action-metadata-present": True,
            "bulk-size": 1,
            "unit": "docs",
            "detailed-results": True,
            "index": "test",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 30,
            "ingest_took": 20,
            "index": "test",
            "weight": 1,
            "unit": "docs",
            "success": True,
            "success-count": 1,
            "error-count": 0,
            "ops": {
                "index": collections.Counter({"item-count": 1, "created": 1}),
            },
            "shards_histogram": [
                {
                    "item-count": 1,
                    "shards": {"total": 2, "successful": 1, "failed": 0},
                }
            ],
            "bulk-request-size-bytes": 93,
            "total-document-size-bytes": 39,
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

        es.bulk.return_value.pop("ingest_took")
        result = await bulk(es, bulk_params)
        assert "ingest_took" not in result

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_simple_bulk_with_detailed_stats_body_as_bytes(self, es):
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(
                body={
                    "took": 30,
                    "ingest_took": 20,
                    "errors": False,
                    "items": [
                        {
                            "index": {
                                "_index": "bytes",
                                "_type": "bytes1",
                                "_id": "1",
                                "_version": 1,
                                "result": "created",
                                "_shards": {"total": 1, "successful": 1, "failed": 0},
                                "created": True,
                                "status": 201,
                                "_seq_no": 0,
                            }
                        }
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            )
        )
        bulk = runner.BulkIndex()

        bulk_params = {
            "body": b'{ "index" : { "_index" : "bytes", "_type" : "bytes1" } }\n{"message" : "in a bottle"}',
            "action-metadata-present": True,
            "bulk-size": 1,
            "unit": "docs",
            "detailed-results": True,
            "index": "test",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 30,
            "ingest_took": 20,
            "index": "test",
            "weight": 1,
            "unit": "docs",
            "success": True,
            "success-count": 1,
            "error-count": 0,
            "ops": {
                "index": collections.Counter({"item-count": 1, "created": 1}),
            },
            "shards_histogram": [
                {
                    "item-count": 1,
                    "shards": {"total": 1, "successful": 1, "failed": 0},
                }
            ],
            "bulk-request-size-bytes": 83,
            "total-document-size-bytes": 27,
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

        es.bulk.return_value.pop("ingest_took")
        result = await bulk(es, bulk_params)
        assert "ingest_took" not in result

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_simple_bulk_with_detailed_stats_body_as_unrecognized_type(self, es):
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(
                body={
                    "took": 30,
                    "ingest_took": 20,
                    "errors": False,
                    "items": [
                        {
                            "index": {
                                "_index": "test",
                                "_type": "type1",
                                "_id": "1",
                                "_version": 1,
                                "result": "created",
                                "_shards": {"total": 2, "successful": 1, "failed": 0},
                                "created": True,
                                "status": 201,
                                "_seq_no": 0,
                            }
                        }
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            )
        )
        bulk = runner.BulkIndex()

        bulk_params = {
            "body": {
                "items": 1,
            },
            "action-metadata-present": True,
            "bulk-size": 1,
            "unit": "docs",
            "detailed-results": True,
            "index": "test",
        }

        with pytest.raises(exceptions.DataError, match="bulk body is not of type bytes, string, or list"):
            await bulk(es, bulk_params)

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_error_logs_warning_with_detailed_stats_body(self, es):
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(
                body={
                    "took": 5,
                    "errors": True,
                    "items": [
                        {
                            "create": {
                                "_index": "test",
                                "_type": "_doc",
                                "_id": "6UNLsn0BfMD3e6iftbdV",
                                "status": 429,
                                "error": {
                                    "type": "cluster_block_exception",
                                    "reason": "index [test] blocked by: [TOO_MANY_REQUESTS/12/disk usage exceeded "
                                    "flood-stage watermark, index has read-only-allow-delete block];",
                                },
                            }
                        }
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            )
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                '{ "index" : { "_index" : "test", "_type" : "_doc" } }',
                '{"message" : "in a bottle"}',
            ),
            "action-metadata-present": True,
            "bulk-size": 1,
            "unit": "docs",
            "detailed-results": True,
            "index": "test",
        }

        with mock.patch.object(bulk.logger, "warning") as mocked_warning_logger:
            result = await bulk(es, bulk_params)
            mocked_warning_logger.assert_has_calls([mock.call("Bulk request failed: [%s]", result["error-description"])])

        assert result == {
            "request-status": 200,
            "max-doc-status": 429,
            "took": 5,
            "index": "test",
            "weight": 1,
            "unit": "docs",
            "success": False,
            "success-count": 0,
            "error-count": 1,
            "error-type": "bulk",
            "error-description": (
                "HTTP status: 429, message: index [test] blocked by: [TOO_MANY_REQUESTS/12/disk usage "
                "exceeded flood-stage watermark, index has read-only-allow-delete block];"
            ),
            "ops": {"create": collections.Counter({"item-count": 1})},
            "shards_histogram": [],
            "total-document-size-bytes": 27,
            "bulk-request-size-bytes": 80,
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_error_produces_detailed_stats_body_with_limit(self, es):
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(
                body={
                    "took": 5,
                    "errors": True,
                    "items": [
                        {
                            "create": {
                                "_index": "test",
                                "status": 409,
                                "error": {
                                    "type": "version_conflict_engine_exception",
                                    "reason": "[1]: version conflict, document already exists (current version [1])",
                                },
                            }
                        },
                        {
                            "create": {
                                "_index": "test",
                                "status": 409,
                                "error": {
                                    "type": "version_conflict_engine_exception",
                                    "reason": "[2]: version conflict, document already exists (current version [1])",
                                },
                            }
                        },
                        {
                            "create": {
                                "_index": "test",
                                "status": 409,
                                "error": {
                                    "type": "version_conflict_engine_exception",
                                    "reason": "[3]: version conflict, document already exists (current version [1])",
                                },
                            }
                        },
                        {
                            "create": {
                                "_index": "test",
                                "status": 409,
                                "error": {
                                    "type": "version_conflict_engine_exception",
                                    "reason": "[4]: version conflict, document already exists (current version [1])",
                                },
                            }
                        },
                        {
                            "create": {
                                "_index": "test",
                                "status": 409,
                                "error": {
                                    "type": "version_conflict_engine_exception",
                                    "reason": "[5]: version conflict, document already exists (current version [1])",
                                },
                            }
                        },
                        {
                            "create": {
                                "_index": "test",
                                "status": 409,
                                "error": {
                                    "type": "version_conflict_engine_exception",
                                    "reason": "[6]: version conflict, document already exists (current version [1])",
                                },
                            }
                        },
                        {
                            "create": {
                                "_index": "test",
                                "status": 429,
                                "error": {
                                    "type": "cluster_block_exception",
                                    "reason": "index [test] blocked by: [TOO_MANY_REQUESTS/12/disk usage exceeded "
                                    "flood-stage watermark, index has read-only-allow-delete block];",
                                },
                            }
                        },
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            )
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body(
                '{ "index" : { "_index" : "test" } }',
                '{"message" : "in a bottle #1"}',
                '{ "index" : { "_index" : "test" } }',
                '{"message" : "in a bottle #2"}',
                '{ "index" : { "_index" : "test" } }',
                '{"message" : "in a bottle #3"}',
                '{ "index" : { "_index" : "test" } }',
                '{"message" : "in a bottle #4"}',
                '{ "index" : { "_index" : "test" } }',
                '{"message" : "in a bottle #5"}',
                '{ "index" : { "_index" : "test" } }',
                '{"message" : "in a bottle #6"}',
                '{ "index" : { "_index" : "test" } }',
                '{"message" : "in a bottle #7"}',
            ),
            "action-metadata-present": True,
            "bulk-size": 7,
            "unit": "docs",
            "detailed-results": True,
            "index": "test",
        }

        with mock.patch.object(bulk.logger, "warning") as mocked_warning_logger:
            result = await bulk(es, bulk_params)
            mocked_warning_logger.assert_has_calls([mock.call("Bulk request failed: [%s]", result["error-description"])])

        assert result == {
            "request-status": 200,
            "max-doc-status": 429,
            "took": 5,
            "index": "test",
            "weight": 7,
            "unit": "docs",
            "success": False,
            "success-count": 0,
            "error-count": 7,
            "error-type": "bulk",
            "error-description": (
                "HTTP status: 409, message: [1]: version conflict, document already exists (current version [1]) | "
                "HTTP status: 409, message: [2]: version conflict, document already exists (current version [1]) | "
                "HTTP status: 409, message: [3]: version conflict, document already exists (current version [1]) | "
                "HTTP status: 409, message: [4]: version conflict, document already exists (current version [1]) | "
                "HTTP status: 409, message: [5]: version conflict, document already exists (current version [1]) | "
                "TRUNCATED 6x409, 1x429"
            ),
            "ops": {"create": collections.Counter({"item-count": 7})},
            "shards_histogram": [],
            "total-document-size-bytes": 210,
            "bulk-request-size-bytes": 455,
        }

        es.bulk.assert_awaited_with(body=bulk_params["body"], params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_success_with_refresh_default(self, es):
        bulk_response = {
            "errors": False,
            "took": 8,
            "items": [{"create": {"_index": "test", "result": "created", "status": 201}}],
        }
        es.bulk = mock.AsyncMock(return_value=ApiResponse(body=bulk_response, meta=self.BULK_RESPONSE_META))

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body("index_line"),
            "index": "test",
            "action-metadata-present": False,
            "bulk-size": 1,
            "unit": "docs",
            "detailed-results": True,
            "refresh": "false",
        }

        result = await bulk(es, dict(bulk_params))

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 8,
            "index": "test",
            "weight": 1,
            "unit": "docs",
            "success": True,
            "success-count": 1,
            "error-count": 0,
            "bulk-request-size-bytes": 10,
            "ops": {"create": collections.Counter({"item-count": 1, "created": 1})},
            "shards_histogram": [],
            "total-document-size-bytes": 10,
        }

        es.bulk.assert_awaited_with(index="test", body=bulk_params["body"], params={"refresh": "false"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_success_with_refresh_true(self, es):
        bulk_response = {
            "errors": False,
            "took": 8,
            "items": [{"create": {"_index": "test", "result": "created", "status": 201, "forced_refresh": True}}],
        }
        es.bulk = mock.AsyncMock(return_value=ApiResponse(body=bulk_response, meta=self.BULK_RESPONSE_META))

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body("index_line"),
            "index": "test",
            "action-metadata-present": False,
            "bulk-size": 1,
            "unit": "docs",
            "detailed-results": True,
            "refresh": "true",
        }

        result = await bulk(es, dict(bulk_params))

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 8,
            "index": "test",
            "weight": 1,
            "unit": "docs",
            "success": True,
            "success-count": 1,
            "error-count": 0,
            "bulk-request-size-bytes": 10,
            "ops": {"create": collections.Counter({"item-count": 1, "created": 1})},
            "shards_histogram": [],
            "total-document-size-bytes": 10,
        }

        es.bulk.assert_awaited_with(index="test", body=bulk_params["body"], params={"refresh": "true"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_success_with_refresh_wait_for(self, es):
        bulk_response = {
            "errors": False,
            "took": 8,
        }
        es.bulk = mock.AsyncMock(
            return_value=ApiResponse(body=io.BytesIO(json.dumps(bulk_response).encode()), meta=self.BULK_RESPONSE_META)
        )

        bulk = runner.BulkIndex()

        bulk_params = {
            "body": _build_bulk_body("index_line"),
            "index": "test",
            "action-metadata-present": False,
            "bulk-size": 1,
            "unit": "docs",
            "refresh": "wait_for",
        }

        result = await bulk(es, bulk_params)

        assert result == {
            "request-status": 200,
            "max-doc-status": 200,
            "took": 8,
            "index": "test",
            "weight": 1,
            "unit": "docs",
            "success": True,
            "success-count": 1,
            "error-count": 0,
        }

        es.bulk.assert_awaited_with(index="test", body=bulk_params["body"], params={"refresh": "wait_for"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_success_with_refresh_invalid(self, es):
        bulk_params = {
            "body": _build_bulk_body("index_line"),
            "index": "test",
            "action-metadata-present": False,
            "bulk-size": 1,
            "unit": "docs",
            "detailed-results": True,
            "refresh": "invalidvalue",
        }
        bulk = runner.BulkIndex()
        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await bulk(es, dict(bulk_params))

        assert exc.value.args[0] == ("Unsupported bulk refresh value: invalidvalue. Use one of [wait_for, true, false].")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_with_retries(self, es):
        params = {
            "body": _build_bulk_body("action_line", "index_line", "action_line", "index_line", "action_line", "index_line"),
            "index": "test",
            "action-metadata-present": True,
            "retries_on_429": 2,
            "bulk-size": 3,
            "detailed-results": True,
            "unit": "docs",
        }
        bulk_responses = [
            ApiResponse(
                body={
                    "errors": True,
                    "took": 100,
                    "items": [
                        {"index": {"_index": "test", "result": "created", "status": 201}},
                        {"index": {"_index": "test", "result": "created", "status": 429}},
                        {"index": {"_index": "test", "result": "created", "status": 201}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
            ApiResponse(
                body={
                    "errors": True,
                    "took": 100,
                    "items": [
                        {"index": {"_index": "test", "result": "created", "status": 429}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
            ApiResponse(
                body={
                    "errors": True,
                    "took": 50,
                    "items": [
                        {"index": {"_index": "test", "result": "created", "status": 201}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
        ]
        es.bulk = mock.AsyncMock(side_effect=bulk_responses)
        bulk = runner.BulkIndex()
        result = await bulk(es, dict(params))
        assert result["index"] == "test"
        assert result["unit"] == "docs"
        assert result["weight"] == 3
        assert result["retried"] is True
        assert result["retry-count"] == 2
        assert result["success"] is True
        assert result["success-count"] == 3
        assert result["error-count"] == 2
        assert result["took"] == 250
        assert result["ops"] == {}
        assert result["shards_histogram"] == []
        assert es.bulk.await_count == 3

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_with_retries_enabled_but_all_works(self, es):
        params = {
            "body": _build_bulk_body("action_line", "index_line", "action_line", "index_line", "action_line", "index_line"),
            "index": "test",
            "action-metadata-present": True,
            "retries_on_429": 2,
            "detailed-results": True,
            "bulk-size": 3,
            "unit": "docs",
        }
        bulk_responses = [
            ApiResponse(
                body={
                    "errors": True,
                    "took": 100,
                    "items": [
                        {"index": {"_index": "test", "result": "created", "status": 201}},
                        {"index": {"_index": "test", "result": "created", "status": 201}},
                        {"index": {"_index": "test", "result": "created", "status": 201}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
            ApiResponse(
                body={
                    "errors": True,
                    "took": 100,
                    "items": [
                        {"index": {"_index": "test", "result": "created", "status": 429}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
            ApiResponse(
                body={
                    "errors": True,
                    "took": 50,
                    "items": [
                        {"index": {"_index": "test", "result": "created", "status": 201}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
        ]
        es.bulk = mock.AsyncMock(side_effect=bulk_responses)
        bulk = runner.BulkIndex()
        result = await bulk(es, dict(params))
        assert result["index"] == "test"
        assert result["unit"] == "docs"
        assert result["weight"] == 3
        assert result["success"] is True
        assert result["success-count"] == 3
        assert result["error-count"] == 0
        assert result["took"] == 100
        assert result["request-status"] == 200
        assert result["max-doc-status"] == 200
        assert "retried" not in result
        assert result["ops"]["index"]["item-count"] == 3
        assert result["ops"]["index"]["created"] == 3
        assert es.bulk.await_count == 1

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_bulk_index_retries_on_429_exhausted_all_retries_fail(self, es):
        """With retries_on_429=2, initial request and both retries get 429s; final result is failure."""
        params = {
            "body": _build_bulk_body("action_line", "index_line", "action_line", "index_line"),
            "index": "test",
            "action-metadata-present": True,
            "retries_on_429": 2,
            "bulk-size": 2,
            "detailed-results": True,
            "unit": "docs",
        }
        # First response: 2 items, both 429. Then 2 retries: each 1 item, still 429.
        bulk_responses = [
            ApiResponse(
                body={
                    "errors": True,
                    "took": 10,
                    "items": [
                        {"index": {"_index": "test", "status": 429}},
                        {"index": {"_index": "test", "status": 429}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
            ApiResponse(
                body={
                    "errors": True,
                    "took": 10,
                    "items": [
                        {"index": {"_index": "test", "status": 429}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
            ApiResponse(
                body={
                    "errors": True,
                    "took": 10,
                    "items": [
                        {"index": {"_index": "test", "status": 429}},
                    ],
                },
                meta=self.BULK_RESPONSE_META,
            ),
        ]
        es.bulk = mock.AsyncMock(side_effect=bulk_responses)
        bulk = runner.BulkIndex()
        result = await bulk(es, dict(params))
        assert result["index"] == "test"
        assert result["weight"] == 2
        assert result["success"] is False
        assert result["error-count"] >= 1
        assert result["retried"] is True
        assert result["retry-count"] == 2
        assert es.bulk.await_count == 3


class TestForceMergeRunner:

    def _eight_cluster_info_output(self):
        return {
            "name": "es01",
            "cluster_name": "docker-cluster",
            "cluster_uuid": "7KTGbgcOTgSC0_X8B57-Gg",
            "version": {
                "number": "8.1.0",
                "build_flavor": "default",
                "build_type": "docker",
                "build_hash": "3700f7679f7d95e36da0b43762189bab189bc53a",
                "build_date": "2022-03-03T14:20:00.690422633Z",
                "build_snapshot": False,
                "lucene_version": "9.0.0",
                "minimum_wire_compatibility_version": "7.17.0",
                "minimum_index_compatibility_version": "7.0.0",
            },
            "tagline": "You Know, for Search",
        }

    def _seven_cluster_info_output(self):
        return {
            "name": "es01",
            "cluster_name": "escluster",
            "cluster_uuid": "4BgOtWNiQ6-zap9zDW2Q1A",
            "version": {
                "number": "7.17.3",
                "build_flavor": "default",
                "build_type": "tar",
                "build_hash": "5ad023604c8d7416c9eb6c0eadb62b14e766caff",
                "build_date": "2022-04-19T08:11:19.070913226Z",
                "build_snapshot": False,
                "lucene_version": "8.11.1",
                "minimum_wire_compatibility_version": "6.8.0",
                "minimum_index_compatibility_version": "6.0.0-beta1",
            },
            "tagline": "You Know, for Search",
        }

    def _task_list_output(self):
        return {
            "nodes": {
                "Ap3OfntPT7qL4CBeKvamxg": {
                    "name": "instance-0000000001",
                    "transport_address": "10.46.79.231:19693",
                    "host": "10.46.79.231",
                    "ip": "10.46.79.231:19693",
                    "roles": ["data", "ingest", "master", "remote_cluster_client", "transform"],
                    "attributes": {
                        "logical_availability_zone": "zone-1",
                        "server_name": "instance-0000000001.64cb4c66f4f24d85b41f120ef2df5526",
                        "availability_zone": "us-east4-a",
                        "xpack.installed": "true",
                        "instance_configuration": "gcp.data.highio.1",
                        "transform.node": "true",
                        "region": "unknown-region",
                    },
                    "tasks": {
                        "Ap3OfntPT7qL4CBeKvamxg:417009036": {
                            "node": "Ap3OfntPT7qL4CBeKvamxg",
                            "id": 417009036,
                            "type": "transport",
                            "action": "indices:admin/forcemerge",
                            "start_time_in_millis": 1598018980850,
                            "running_time_in_nanos": 3659821411,
                            "cancellable": False,
                            "headers": {},
                        }
                    },
                }
            }
        }

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_defaults(self, es):
        es.indices.forcemerge = mock.AsyncMock()
        force_merge = runner.ForceMerge()
        await force_merge(es, params={"index": "_all"})

        es.indices.forcemerge.assert_awaited_once_with(index="_all")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_timeout_and_headers(self, es):
        es.indices.forcemerge = mock.AsyncMock()
        force_merge = runner.ForceMerge()
        await force_merge(es, params={"index": "_all", "opaque-id": "test-id", "request-timeout": 3.0, "headers": {"header1": "value1"}})

        es.indices.forcemerge.assert_awaited_once_with(
            headers={"header1": "value1"}, index="_all", opaque_id="test-id", request_timeout=3.0
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_override_request_timeout(self, es):
        es.indices.forcemerge = mock.AsyncMock()

        force_merge = runner.ForceMerge()
        await force_merge(es, params={"index": "_all", "request-timeout": 50000})

        es.indices.forcemerge.assert_awaited_once_with(index="_all", request_timeout=50000)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_params(self, es):
        es.indices.forcemerge = mock.AsyncMock()

        force_merge = runner.ForceMerge()
        await force_merge(es, params={"index": "_all", "max-num-segments": 1, "request-timeout": 50000})

        es.indices.forcemerge.assert_awaited_with(index="_all", max_num_segments=1, request_timeout=50000)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_polling_no_timeout(self, es):
        es.indices.forcemerge = mock.AsyncMock(return_value={"task": "Ap3OfntPT7qL4CBeKvamxg"})
        es.info = mock.AsyncMock(
            return_value=self._eight_cluster_info_output(),
        )
        es.tasks.get = mock.AsyncMock(return_value={"completed": True})
        es.tasks.list = mock.AsyncMock(
            side_effect=[
                self._task_list_output(),
                {
                    "nodes": {},
                },
            ]
        )

        force_merge = runner.ForceMerge()
        await force_merge(es, params={"index": "_all", "mode": "polling", "poll-period": 0})
        es.indices.forcemerge.assert_awaited_once_with(index="_all", wait_for_completion=False)
        es.tasks.get.assert_awaited_once_with(task_id="Ap3OfntPT7qL4CBeKvamxg")
        es.tasks.list.assert_not_awaited()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_polling(self, es):
        es.indices.forcemerge = mock.AsyncMock(return_value={"task": "Ap3OfntPT7qL4CBeKvamxg"})
        es.info = mock.AsyncMock(
            return_value=self._eight_cluster_info_output(),
        )
        es.tasks.get = mock.AsyncMock(return_value={"completed": True})
        es.tasks.list = mock.AsyncMock(
            side_effect=[
                self._task_list_output,
                {
                    "nodes": {},
                },
            ]
        )
        force_merge = runner.ForceMerge()
        await force_merge(es, params={"index": "_all", "mode": "polling", "poll-period": 0})
        es.indices.forcemerge.assert_awaited_once_with(index="_all", wait_for_completion=False)
        es.tasks.get.assert_awaited_once_with(task_id="Ap3OfntPT7qL4CBeKvamxg")
        es.tasks.list.assert_not_awaited()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_polling_and_params(self, es):
        es.indices.forcemerge = mock.AsyncMock(return_value={"task": "Ap3OfntPT7qL4CBeKvamxg"})
        es.info = mock.AsyncMock(return_value=self._eight_cluster_info_output())
        es.tasks.get = mock.AsyncMock(return_value={"completed": True})
        es.tasks.list = mock.AsyncMock(
            side_effect=[
                self._task_list_output(),
                {
                    "nodes": {},
                },
            ]
        )
        force_merge = runner.ForceMerge()
        # request-timeout should be ignored as mode:polling
        await force_merge(
            es,
            params={
                "index": "_all",
                "mode": "polling",
                "max-num-segments": 1,
                "request-timeout": 50000,
                "poll-period": 0,
            },
        )
        es.indices.forcemerge.assert_awaited_once_with(index="_all", max_num_segments=1, request_timeout=50000, wait_for_completion=False)
        es.tasks.get.assert_awaited_once_with(task_id="Ap3OfntPT7qL4CBeKvamxg")
        es.tasks.list.assert_not_awaited()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_polling_and_params_missing_task_id(self, es):
        es.indices.forcemerge = mock.AsyncMock(return_value={})
        es.info = mock.AsyncMock(return_value=self._eight_cluster_info_output())
        es.tasks.get = mock.AsyncMock(return_value={"completed": True})
        es.tasks.list = mock.AsyncMock(
            side_effect=[
                self._task_list_output(),
                {
                    "nodes": {},
                },
            ]
        )
        force_merge = runner.ForceMerge()
        # request-timeout should be ignored as mode:polling
        await force_merge(
            es,
            params={
                "index": "_all",
                "mode": "polling",
                "max-num-segments": 1,
                "request-timeout": 50000,
                "poll-period": 0,
            },
        )
        es.indices.forcemerge.assert_awaited_once_with(index="_all", max_num_segments=1, request_timeout=50000, wait_for_completion=False)
        es.tasks.get.assert_not_awaited()
        es.tasks.list.assert_awaited()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_polling_no_timeout_pre_8_1(self, es):
        es.indices.forcemerge = mock.AsyncMock()
        es.info = mock.AsyncMock(
            return_value=self._seven_cluster_info_output(),
        )

        force_merge = runner.ForceMerge()
        await force_merge(es, params={"index": "_all", "mode": "polling", "poll-period": 0})
        es.indices.forcemerge.assert_awaited_once_with(index="_all")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_polling_pre_8_1(self, es):
        es.indices.forcemerge = mock.AsyncMock(side_effect=elasticsearch.ConnectionTimeout(message="connection timeout"))
        es.info = mock.AsyncMock(return_value=self._seven_cluster_info_output())
        es.tasks.list = mock.AsyncMock(
            side_effect=[
                self._task_list_output(),
                {
                    "nodes": {},
                },
            ]
        )
        force_merge = runner.ForceMerge()
        await force_merge(es, params={"index": "_all", "mode": "polling", "poll-period": 0})
        es.indices.forcemerge.assert_awaited_once_with(index="_all")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_force_merge_with_polling_and_params_pre_8_1(self, es):
        es.indices.forcemerge = mock.AsyncMock(return_value=elasticsearch.ConnectionTimeout("connection timeout"))
        es.info = mock.AsyncMock(
            return_value=self._seven_cluster_info_output(),
        )
        es.tasks.list = mock.AsyncMock(
            side_effect=[
                self._task_list_output(),
                {
                    "nodes": {},
                },
            ]
        )
        force_merge = runner.ForceMerge()
        # request-timeout should be ignored as mode:polling
        await force_merge(
            es,
            params={
                "index": "_all",
                "mode": "polling",
                "max-num-segments": 1,
                "request-timeout": 50000,
                "poll-period": 0,
            },
        )
        es.indices.forcemerge.assert_awaited_once_with(index="_all", max_num_segments=1, request_timeout=50000)


class TestIndicesStatsRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_indices_stats_without_parameters(self, es):
        es.indices.stats = mock.AsyncMock(return_value={})
        indices_stats = runner.IndicesStats()
        result = await indices_stats(es, params={})
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.indices.stats.assert_awaited_once_with(index="_all", metric="_all")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_indices_stats_with_timeout_and_headers(self, es):
        es.indices.stats = mock.AsyncMock(return_value={})
        indices_stats = runner.IndicesStats()
        result = await indices_stats(
            es,
            params={
                "request-timeout": 3.0,
                "headers": {"header1": "value1"},
                "opaque-id": "test-id1",
            },
        )
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.indices.stats.assert_awaited_once_with(
            index="_all", metric="_all", headers={"header1": "value1"}, opaque_id="test-id1", request_timeout=3.0
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_indices_stats_with_failed_condition(self, es):
        es.indices.stats = mock.AsyncMock(
            return_value={
                "_all": {
                    "total": {
                        "merges": {
                            "current": 2,
                            "current_docs": 292698,
                        }
                    }
                }
            }
        )

        indices_stats = runner.IndicesStats()

        result = await indices_stats(
            es, params={"index": "logs-*", "condition": {"path": "_all.total.merges.current", "expected-value": 0}}
        )
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": False,
            "condition": {
                "path": "_all.total.merges.current",
                "actual-value": "2",
                "expected-value": "0",
            },
        }

        es.indices.stats.assert_awaited_once_with(index="logs-*", metric="_all")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_indices_stats_with_successful_condition(self, es):
        es.indices.stats = mock.AsyncMock(
            return_value={
                "_all": {
                    "total": {
                        "merges": {
                            "current": 0,
                            "current_docs": 292698,
                        }
                    }
                }
            }
        )

        indices_stats = runner.IndicesStats()

        result = await indices_stats(
            es,
            params={
                "index": "logs-*",
                "condition": {
                    "path": "_all.total.merges.current",
                    "expected-value": 0,
                },
            },
        )
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "condition": {
                "path": "_all.total.merges.current",
                "actual-value": "0",
                "expected-value": "0",
            },
        }

        es.indices.stats.assert_awaited_once_with(index="logs-*", metric="_all")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_indices_stats_with_non_existing_path(self, es):
        es.indices.stats = mock.AsyncMock(return_value={"indices": {"total": {"docs": {"current": 0}}}})

        indices_stats = runner.IndicesStats()

        result = await indices_stats(
            es,
            params={
                "index": "logs-*",
                "condition": {
                    # non-existing path
                    "path": "indices.my_index.total.docs.count",
                    "expected-value": 0,
                },
            },
        )
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": False,
            "condition": {
                "path": "indices.my_index.total.docs.count",
                "actual-value": None,
                "expected-value": "0",
            },
        }

        es.indices.stats.assert_awaited_once_with(index="logs-*", metric="_all")


class TestQueryRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_match_only_request_body_defined(self, es):
        es.options.return_value = es
        search_response = {
            "timed_out": False,
            "took": 5,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": {
                    "value": 1,
                    "relation": "gte",
                },
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()

        params = {
            "operation-type": "search",
            "index": "_all",
            "detailed-results": True,
            "cache": True,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "hits": 1,
            "hits_relation": "gte",
            "timed_out": False,
            "took": 5,
            "shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
        }

        es.perform_request.assert_awaited_once_with(
            method="GET", path="/_all/_search", params={"request_cache": "true"}, body=params["body"], headers=None
        )
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_with_timeout_and_headers(self, es):
        es.options.return_value = es
        search_response = {
            "timed_out": False,
            "took": 5,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": {"value": 1, "relation": "gte"},
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()

        params = {
            "operation-type": "search",
            "index": "_all",
            "detailed-results": True,
            "cache": True,
            "request-timeout": 3.0,
            "headers": {"header1": "value1"},
            "opaque-id": "test-id1",
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "hits": 1,
            "hits_relation": "gte",
            "timed_out": False,
            "took": 5,
            "shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
        }

        es.options.assert_called_once_with(request_timeout=3.0)
        es.perform_request.assert_awaited_once_with(
            method="GET",
            path="/_all/_search",
            params={"request_cache": "true"},
            body=params["body"],
            headers={"header1": "value1", "x-opaque-id": "test-id1"},
        )
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_match_using_request_params(self, es):
        es.options.return_value = es
        response = {
            "timed_out": False,
            "took": 62,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": {
                    "value": 2,
                    "relation": "eq",
                },
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))

        query_runner = runner.Query()
        params = {
            "operation-type": "search",
            "index": "_all",
            "cache": False,
            "detailed-results": True,
            "body": None,
            "request-params": {
                "q": "user:kimchy",
            },
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "hits": 2,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 62,
            "shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
        }

        es.perform_request.assert_awaited_once_with(
            method="GET",
            path="/_all/_search",
            params={
                "request_cache": "false",
                "q": "user:kimchy",
            },
            body=params["body"],
            headers=None,
        )
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_no_detailed_results(self, es):
        es.options.return_value = es
        response = {
            "timed_out": False,
            "took": 62,
            "hits": {
                "total": {
                    "value": 2,
                    "relation": "eq",
                },
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))

        query_runner = runner.Query()
        params = {
            "operation-type": "search",
            "index": "_all",
            "body": None,
            "request-params": {"q": "user:kimchy"},
            "detailed-results": False,
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }
        assert "hits" not in result
        assert "hits_relation" not in result
        assert "timed_out" not in result
        assert "took" not in result
        assert "error-type" not in result

        es.perform_request.assert_awaited_once_with(
            method="GET",
            path="/_all/_search",
            params={
                "q": "user:kimchy",
            },
            body=params["body"],
            headers=None,
        )
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_hits_total_as_number(self, es):
        es.options.return_value = es
        search_response = {
            "timed_out": False,
            "took": 5,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": 2,
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()

        params = {
            "operation-type": "search",
            "index": "_all",
            "cache": True,
            "detailed-results": True,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "hits": 2,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 5,
            "shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
        }

        es.perform_request.assert_awaited_once_with(
            method="GET",
            path="/_all/_search",
            params={
                "request_cache": "true",
            },
            body=params["body"],
            headers=None,
        )
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_match_all(self, es):
        es.options.return_value = es
        search_response = {
            "timed_out": False,
            "took": 5,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": {
                    "value": 2,
                    "relation": "eq",
                },
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()

        params = {
            "operation-type": "search",
            "index": "unittest",
            "detailed-results": True,
            "response-compression-enabled": False,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "hits": 2,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 5,
            "shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
        }

        es.perform_request.assert_awaited_once_with(
            method="GET",
            path="/unittest/_search",
            params={},
            body=params["body"],
            headers={
                "Accept-Encoding": "identity",
            },
        )
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_detailed_results_with_num_reduce_phases_and_clusters(self, es):
        es.options.return_value = es
        search_response = {
            "took": 38,
            "timed_out": False,
            "num_reduce_phases": 22,
            "_shards": {"total": 21, "successful": 21, "skipped": 0, "failed": 0},
            "_clusters": {
                "total": 21,
                "successful": 21,
                "skipped": 0,
                "running": 0,
                "partial": 0,
                "failed": 0,
                "details": {
                    "_origin": {
                        "status": "successful",
                        "indices": "cps_scaling_test_origin_2026-01-25-1",
                        "took": 31,
                        "timed_out": False,
                        "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
                    },
                    "remote_cluster_1": {
                        "status": "successful",
                        "indices": "cps_scaling_test_*_2026-01-25-1",
                        "took": 1,
                        "timed_out": False,
                        "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
                    },
                },
            },
            "hits": {
                "total": {"value": 10000, "relation": "gte"},
                "max_score": None,
                "hits": [],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()
        params = {
            "operation-type": "search",
            "index": "_all",
            "detailed-results": True,
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result["num_reduce_phases"] == 22
        assert result["clusters"]["total"] == 21
        assert result["clusters"]["successful"] == 21
        assert result["clusters"]["skipped"] == 0
        assert result["clusters"]["running"] == 0
        assert result["clusters"]["partial"] == 0
        assert result["clusters"]["failed"] == 0
        assert isinstance(result["clusters"]["details"], list)
        assert len(result["clusters"]["details"]) == 2
        origin = next(d for d in result["clusters"]["details"] if d["name"] == "_origin")
        remote = next(d for d in result["clusters"]["details"] if d["name"] == "remote_cluster_1")
        assert origin == {
            "name": "_origin",
            "status": "successful",
            "indices": "cps_scaling_test_origin_2026-01-25-1",
            "took": 31,
            "timed_out": False,
            "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
        }
        assert remote == {
            "name": "remote_cluster_1",
            "status": "successful",
            "indices": "cps_scaling_test_*_2026-01-25-1",
            "took": 1,
            "timed_out": False,
            "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
        }
        assert result["hits"] == 10000
        assert result["took"] == 38
        assert result["shards"] == {"total": 21, "successful": 21, "skipped": 0, "failed": 0}

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_detailed_results_without_optional_fields(self, es):
        """When response has no num_reduce_phases or _clusters, result must not include those keys."""
        es.options.return_value = es
        search_response = {
            "timed_out": False,
            "took": 5,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": {"value": 2, "relation": "eq"},
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()
        params = {
            "operation-type": "search",
            "index": "_all",
            "detailed-results": True,
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert "num_reduce_phases" not in result
        assert "clusters" not in result
        assert result["hits"] == 2
        assert result["took"] == 5

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_detailed_results_clusters_summary_only(self, es):
        """When _clusters is present but details is empty or missing, result has clusters summary only."""
        es.options.return_value = es
        search_response = {
            "took": 10,
            "timed_out": False,
            "_shards": {"total": 2, "successful": 2, "skipped": 0, "failed": 0},
            "_clusters": {
                "total": 2,
                "successful": 2,
                "skipped": 0,
                "running": 0,
                "partial": 0,
                "failed": 0,
            },
            "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []},
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()
        params = {
            "operation-type": "search",
            "index": "_all",
            "detailed-results": True,
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert "clusters" in result
        assert result["clusters"] == {
            "total": 2,
            "successful": 2,
            "skipped": 0,
            "running": 0,
            "partial": 0,
            "failed": 0,
        }
        assert "details" not in result["clusters"]

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_scroll_query_only_one_page(self, es):
        es.options.return_value = es
        # page 1
        search_response = {
            "_scroll_id": "some-scroll-id",
            "took": 4,
            "timed_out": False,
            "hits": {
                "total": {"value": 2, "relation": "eq"},
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }

        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))
        es.clear_scroll = mock.AsyncMock(return_value=io.BytesIO(b'{"acknowledged": true}'))

        query_runner = runner.Query()

        params = {
            "operation-type": "scroll-search",
            "pages": 1,
            "results-per-page": 100,
            "index": "unittest",
            "cache": True,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            results = await query_runner(es, params)

        assert results == {
            "weight": 1,
            "pages": 1,
            "unit": "pages",
            "hits": 2,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 4,
        }
        assert "error-type" not in results

        es.perform_request.assert_awaited_once_with(
            method="GET",
            path="/unittest/_search",
            params={
                "request_cache": "true",
                "sort": "_doc",
                "scroll": "10s",
                "size": 100,
            },
            body=params["body"],
            headers=None,
        )
        es.clear_scroll.assert_awaited_once_with(body={"scroll_id": ["some-scroll-id"]})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_scroll_query_no_request_cache(self, es):
        es.options.return_value = es
        # page 1
        search_response = {
            "_scroll_id": "some-scroll-id",
            "took": 4,
            "timed_out": False,
            "hits": {
                "total": {"value": 2, "relation": "eq"},
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }

        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))
        es.clear_scroll = mock.AsyncMock(return_value=io.BytesIO(b'{"acknowledged": true}'))

        query_runner = runner.Query()

        params = {
            "operation-type": "scroll-search",
            "pages": 1,
            "results-per-page": 100,
            "index": "unittest",
            "response-compression-enabled": False,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            results = await query_runner(es, params)

        assert results == {
            "weight": 1,
            "pages": 1,
            "unit": "pages",
            "hits": 2,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 4,
        }
        assert "error-type" not in results

        es.perform_request.assert_awaited_once_with(
            method="GET",
            path="/unittest/_search",
            params={"sort": "_doc", "scroll": "10s", "size": 100},
            body=params["body"],
            headers={"Accept-Encoding": "identity"},
        )
        es.clear_scroll.assert_awaited_once_with(body={"scroll_id": ["some-scroll-id"]})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_scroll_query_only_one_page_only_request_body_defined(self, es):
        es.options.return_value = es
        # page 1
        search_response = {
            "_scroll_id": "some-scroll-id",
            "took": 4,
            "timed_out": False,
            "hits": {
                "total": {"value": 2, "relation": "eq"},
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }

        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))
        es.clear_scroll = mock.AsyncMock(return_value=io.BytesIO(b'{"acknowledged": true}'))

        query_runner = runner.Query()

        params = {
            "operation-type": "scroll-search",
            "index": "_all",
            "pages": 1,
            "results-per-page": 100,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            results = await query_runner(es, params)

        assert results == {
            "weight": 1,
            "pages": 1,
            "unit": "pages",
            "hits": 2,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 4,
        }
        assert "error-type" not in results

        es.perform_request.assert_awaited_once_with(
            method="GET",
            path="/_all/_search",
            params={
                "sort": "_doc",
                "scroll": "10s",
                "size": 100,
            },
            body=params["body"],
            headers=None,
        )

        es.clear_scroll.assert_awaited_once_with(body={"scroll_id": ["some-scroll-id"]})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_scroll_query_with_explicit_number_of_pages(self, es):
        es.options.return_value = es
        # page 1
        search_response = {
            "_scroll_id": "some-scroll-id",
            "timed_out": False,
            "took": 54,
            "hits": {
                "total": {
                    # includes all hits across all pages
                    "value": 3,
                    "relation": "eq",
                },
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }

        # page 2
        scroll_response = {
            "_scroll_id": "some-scroll-id",
            "timed_out": True,
            "took": 25,
            "hits": {
                "hits": [
                    {"title": "some-doc-3"},
                ],
            },
        }

        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(json.dumps(search_response).encode()),
                io.BytesIO(json.dumps(scroll_response).encode()),
            ]
        )

        es.clear_scroll = mock.AsyncMock(return_value=io.BytesIO(b'{"acknowledged": true}'))

        query_runner = runner.Query()

        params = {
            "operation-type": "scroll-search",
            "pages": 2,
            "results-per-page": 2,
            "index": "unittest",
            "cache": False,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            results = await query_runner(es, params)

        assert results == {
            "weight": 2,
            "pages": 2,
            "unit": "pages",
            "hits": 3,
            "hits_relation": "eq",
            "timed_out": True,
            "took": 79,
        }
        assert "error-type" not in results

        es.clear_scroll.assert_awaited_once_with(body={"scroll_id": ["some-scroll-id"]})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_scroll_query_cannot_clear_scroll(self, es):
        es.options.return_value = es
        # page 1
        search_response = {
            "_scroll_id": "some-scroll-id",
            "timed_out": False,
            "took": 53,
            "hits": {
                "total": {"value": 1, "relation": "eq"},
                "hits": [
                    {"title": "some-doc-1"},
                ],
            },
        }

        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))
        es.clear_scroll = mock.AsyncMock(side_effect=elasticsearch.ConnectionTimeout(message="connection timeout"))

        query_runner = runner.Query()

        params = {
            "operation-type": "scroll-search",
            "pages": 5,
            "results-per-page": 100,
            "index": "unittest",
            "cache": False,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            results = await query_runner(es, params)

        assert results == {
            "weight": 1,
            "pages": 1,
            "unit": "pages",
            "hits": 1,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 53,
        }
        assert "error-type" not in results

        es.clear_scroll.assert_awaited_once_with(body={"scroll_id": ["some-scroll-id"]})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_scroll_query_request_all_pages(self, es):
        es.options.return_value = es
        # page 1
        search_response = {
            "_scroll_id": "some-scroll-id",
            "timed_out": False,
            "took": 876,
            "hits": {
                "total": {"value": 4, "relation": "gte"},
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                    {"title": "some-doc-3"},
                    {"title": "some-doc-4"},
                ],
            },
        }

        # page 2 has no results
        scroll_response = {
            "_scroll_id": "some-scroll-id",
            "timed_out": False,
            "took": 2,
            "hits": {
                "hits": [],
            },
        }

        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(json.dumps(search_response).encode()),
                io.BytesIO(json.dumps(scroll_response).encode()),
            ]
        )
        es.clear_scroll = mock.AsyncMock(return_value=io.BytesIO(b'{"acknowledged": true}'))

        query_runner = runner.Query()

        params = {
            "operation-type": "scroll-search",
            "pages": "all",
            "results-per-page": 4,
            "index": "unittest",
            "cache": False,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            results = await query_runner(es, params)

        assert results == {
            "weight": 2,
            "pages": 2,
            "unit": "pages",
            "hits": 4,
            "hits_relation": "gte",
            "timed_out": False,
            "took": 878,
        }
        assert "error-type" not in results

        es.clear_scroll.assert_awaited_once_with(body={"scroll_id": ["some-scroll-id"]})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_runner_search_with_pages_logs_warning_and_executes(self, es):
        es.options.return_value = es
        # page 1
        search_response = {
            "_scroll_id": "some-scroll-id",
            "took": 4,
            "timed_out": False,
            "hits": {
                "total": {"value": 2, "relation": "eq"},
                "hits": [
                    {"title": "some-doc-1"},
                    {"title": "some-doc-2"},
                ],
            },
        }

        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))
        es.clear_scroll = mock.AsyncMock(return_value=io.BytesIO(b'{"acknowledged": true}'))

        query_runner = runner.Query()

        params = {
            "operation-type": "search",
            "pages": 1,
            "results-per-page": 100,
            "index": "unittest",
            "cache": True,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        with mock.patch.object(query_runner.logger, "warning") as mocked_warning_logger:
            results = await query_runner(es, params)
            mocked_warning_logger.assert_has_calls(
                [
                    mock.call(
                        "Invoking a scroll search with the 'search' operation is deprecated "
                        "and will be removed in a future release. Use 'scroll-search' instead."
                    )
                ]
            )

        assert results == {
            "weight": 1,
            "pages": 1,
            "unit": "pages",
            "hits": 2,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 4,
        }
        assert "error-type" not in results

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_runner_fails_with_unknown_operation_type(self, es):
        es.options.return_value = es
        query_runner = runner.Query()

        params = {
            "operation-type": "unknown",
            "index": "unittest",
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        with pytest.raises(exceptions.RallyError) as exc:
            await query_runner(es, params)
        assert exc.value.args[0] == "No runner available for operation-type: [unknown]"

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_no_request_cache_by_default(self, es):
        es.options.return_value = es
        search_response = {
            "timed_out": False,
            "took": 5,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": {
                    "value": 0,
                    "relation": "eq",
                },
                "hits": [],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        cfg = config.Config()
        query_runner = runner.Query(config=cfg)

        params = {
            "operation-type": "search",
            "index": "_all",
            "detailed-results": True,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "hits": 0,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 5,
            "shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
        }

        es.perform_request.assert_awaited_once_with(method="GET", path="/_all/_search", params={}, body=params["body"], headers=None)
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_no_request_cache_in_serverless_with_operator(self, es):
        es.options.return_value = es
        search_response = {
            "timed_out": False,
            "took": 5,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": {
                    "value": 0,
                    "relation": "eq",
                },
                "hits": [],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        query_runner = runner.Query(config=cfg)

        params = {
            "operation-type": "search",
            "index": "_all",
            "detailed-results": True,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "hits": 0,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 5,
            "shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
        }

        es.perform_request.assert_awaited_once_with(method="GET", path="/_all/_search", params={}, body=params["body"], headers=None)
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_request_cache_false_in_serverless(self, es):
        es.options.return_value = es
        search_response = {
            "timed_out": False,
            "took": 5,
            "_shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
            "hits": {
                "total": {
                    "value": 0,
                    "relation": "eq",
                },
                "hits": [],
            },
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", False)

        query_runner = runner.Query(config=cfg)

        params = {
            "operation-type": "search",
            "index": "_all",
            "detailed-results": True,
            "body": {
                "query": {
                    "match_all": {},
                },
            },
        }

        async with query_runner:
            result = await query_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "hits": 0,
            "hits_relation": "eq",
            "timed_out": False,
            "took": 5,
            "shards": {"total": 808, "successful": 808, "skipped": 0, "failed": 0},
        }

        es.perform_request.assert_awaited_once_with(
            method="GET", path="/_all/_search", params={"request_cache": "false"}, body=params["body"], headers=None
        )
        es.clear_scroll.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_in_a_parallel_stream_clears_blob_cache_without_recording_excluded_time(self, es):
        es.options.return_value = es
        clear_token = mock.Mock()
        es.init_request_context = mock.Mock(return_value=({}, clear_token))
        es.restore_context = mock.Mock()
        search_response = {
            "timed_out": False,
            "took": 5,
            "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []},
        }
        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(b"{}"),
                io.BytesIO(json.dumps(search_response).encode()),
            ]
        )

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        query_runner = runner.Query(config=cfg)

        params = {
            "operation-type": "search",
            "index": "_all",
            "clear-blob-cache": True,
            runner.PARALLEL_STREAM_PARAM: True,
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            await query_runner(es, params)

        assert es.perform_request.await_count == 2
        assert es.perform_request.await_args_list[0] == mock.call(method="POST", path="/_internal/blob_caches/clear")
        es.restore_context.assert_called_once_with(clear_token)
        # the clear is outside the request context, so it stays out of the service time, but overlapping clears must not add up
        es.update_excluded_time.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_clears_blob_cache_in_serverless(self, es):
        es.options.return_value = es
        clear_token = mock.Mock()
        es.init_request_context = mock.Mock(return_value=({}, clear_token))
        es.restore_context = mock.Mock()
        search_response = {
            "timed_out": False,
            "took": 5,
            "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []},
        }
        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(b"{}"),
                io.BytesIO(json.dumps(search_response).encode()),
            ]
        )

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        query_runner = runner.Query(config=cfg)

        params = {
            "operation-type": "search",
            "index": "_all",
            "clear-blob-cache": True,
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            await query_runner(es, params)

        assert es.perform_request.await_count == 2
        assert es.perform_request.await_args_list[0] == mock.call(method="POST", path="/_internal/blob_caches/clear")
        assert es.perform_request.await_args_list[1] == mock.call(
            method="GET", path="/_all/_search", params={}, body=params["body"], headers=None
        )
        es.init_request_context.assert_called_once()
        es.restore_context.assert_called_once_with(clear_token)
        es.update_excluded_time.assert_called_once()
        assert es.update_excluded_time.call_args.args[0] >= 0.0

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_reinstates_blob_cache_manifest_in_serverless(self, es):
        es.options.return_value = es
        reinstate_token = mock.Mock()
        es.init_request_context = mock.Mock(return_value=({}, reinstate_token))
        es.restore_context = mock.Mock()
        search_response = {
            "timed_out": False,
            "took": 5,
            "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []},
        }
        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(b"{}"),
                io.BytesIO(json.dumps(search_response).encode()),
            ]
        )

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        query_runner = runner.Query(config=cfg)

        params = {
            "operation-type": "search",
            "index": "_all",
            "reinstate-blob-cache-manifest": "bench",
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            await query_runner(es, params)

        assert es.perform_request.await_count == 2
        assert es.perform_request.await_args_list[0] == mock.call(method="POST", path="/_internal/blob_caches/manifest/reinstate/bench")
        assert es.perform_request.await_args_list[1] == mock.call(
            method="GET", path="/_all/_search", params={}, body=params["body"], headers=None
        )
        es.init_request_context.assert_called_once()
        es.restore_context.assert_called_once_with(reinstate_token)
        es.update_excluded_time.assert_called_once()
        assert es.update_excluded_time.call_args.args[0] >= 0.0

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_does_not_reinstate_blob_cache_manifest_when_not_serverless(self, es):
        es.options.return_value = es
        es.init_request_context = mock.Mock()
        search_response = {
            "timed_out": False,
            "took": 5,
            "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []},
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()

        params = {
            "operation-type": "search",
            "index": "_all",
            "reinstate-blob-cache-manifest": "bench",
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            await query_runner(es, params)

        es.perform_request.assert_awaited_once_with(method="GET", path="/_all/_search", params={}, body=params["body"], headers=None)
        es.init_request_context.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_does_not_clear_blob_cache_when_not_serverless(self, es):
        es.options.return_value = es
        es.init_request_context = mock.Mock()
        search_response = {
            "timed_out": False,
            "took": 5,
            "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []},
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        query_runner = runner.Query()

        params = {
            "operation-type": "search",
            "index": "_all",
            "clear-blob-cache": True,
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            await query_runner(es, params)

        es.perform_request.assert_awaited_once_with(method="GET", path="/_all/_search", params={}, body=params["body"], headers=None)
        es.init_request_context.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_does_not_clear_blob_cache_when_flag_not_set(self, es):
        es.options.return_value = es
        es.init_request_context = mock.Mock()
        search_response = {
            "timed_out": False,
            "took": 5,
            "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []},
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(search_response).encode()))

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        query_runner = runner.Query(config=cfg)

        params = {
            "operation-type": "search",
            "index": "_all",
            "body": {"query": {"match_all": {}}},
        }

        async with query_runner:
            await query_runner(es, params)

        es.perform_request.assert_awaited_once_with(method="GET", path="/_all/_search", params={}, body=params["body"], headers=None)
        es.init_request_context.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_query_fails_iteration_when_blob_cache_clear_fails(self, es):
        es.options.return_value = es
        clear_token = mock.Mock()
        es.init_request_context = mock.Mock(return_value=({}, clear_token))
        es.restore_context = mock.Mock()
        es.on_request_start = mock.Mock()
        es.on_request_end = mock.Mock()
        es.perform_request = mock.AsyncMock(side_effect=elasticsearch.ConnectionError(message="connection refused"))

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        query_runner = runner.Query(config=cfg)

        params = {
            "operation-type": "search",
            "index": "_all",
            "clear-blob-cache": True,
            "body": {"query": {"match_all": {}}},
        }

        with pytest.raises(elasticsearch.ConnectionError):
            async with query_runner:
                await query_runner(es, params)

        es.perform_request.assert_awaited_once()
        es.restore_context.assert_called_once_with(clear_token)
        es.on_request_start.assert_called_once()
        es.on_request_end.assert_called_once()


class TestPutPipelineRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_pipeline(self, es):
        es.ingest.put_pipeline = mock.AsyncMock()

        r = runner.PutPipeline()

        params = {
            "id": "rename",
            "body": {
                "description": "describe pipeline",
                "processors": [
                    {
                        "set": {"field": "foo", "value": "bar"},
                    },
                ],
            },
        }

        await r(es, params)

        es.ingest.put_pipeline.assert_awaited_once_with(id="rename", body=params["body"], master_timeout=None, timeout=None)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_body_mandatory(self, es):
        es.ingest.put_pipeline = mock.AsyncMock()

        r = runner.PutPipeline()

        params = {"id": "rename"}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'put-pipeline' did not provide the mandatory parameter 'body'. "
            "Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.ingest.put_pipeline.await_count == 0

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_id_mandatory(self, es):
        es.ingest.put_pipeline = mock.AsyncMock()

        r = runner.PutPipeline()

        params = {"body": {}}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'put-pipeline' did not provide the mandatory parameter 'id'. "
            "Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.ingest.put_pipeline.await_count == 0


class TestCreateIngestPipelinesRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_creates_all_pipelines(self, es):
        es.ingest.put_pipeline = mock.AsyncMock()

        r = runner.CreateIngestPipelines()

        params: runner.CreateIngestPipelinesParams = {
            "pipeline-definitions": [
                ("geoip", {"processors": [{"geoip": {"field": "clientip"}}]}),
                ("set-foo", {"processors": [{"set": {"field": "foo", "value": "bar"}}]}),
            ],
            "master-timeout": "30s",
            "timeout": "10s",
        }

        result = await r(es, params)

        assert result == {"weight": 2, "unit": "ops", "success": True}
        es.ingest.put_pipeline.assert_has_awaits(
            [
                mock.call(id="geoip", body=params["pipeline-definitions"][0][1], master_timeout="30s", timeout="10s"),
                mock.call(id="set-foo", body=params["pipeline-definitions"][1][1], master_timeout="30s", timeout="10s"),
            ]
        )
        assert es.ingest.put_pipeline.await_count == 2

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_pipeline_definitions_mandatory(self, es):
        es.ingest.put_pipeline = mock.AsyncMock()

        r = runner.CreateIngestPipelines()

        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'create-ingest-pipelines' did not provide the mandatory parameter "
            "'pipeline-definitions'. Add it to your parameter source and try again.",
        ):
            await r(es, {"pipelines": "pipelines/*.json"})

        assert es.ingest.put_pipeline.await_count == 0


class TestClusterHealthRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_waits_for_expected_cluster_status(self, es):
        es.cluster.health = mock.AsyncMock(return_value={"status": "green", "relocating_shards": 0})
        r = runner.ClusterHealth()

        params = {"request-params": {"wait_for_status": "green"}}

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "cluster-status": "green",
            "relocating-shards": 0,
        }

        es.cluster.health.assert_awaited_once_with(params={"wait_for_status": "green"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_accepts_better_cluster_status(self, es):
        es.cluster.health = mock.AsyncMock(return_value={"status": "green", "relocating_shards": 0})
        r = runner.ClusterHealth()

        params = {"request-params": {"wait_for_status": "yellow"}}

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "cluster-status": "green",
            "relocating-shards": 0,
        }

        es.cluster.health.assert_awaited_once_with(params={"wait_for_status": "yellow"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_cluster_health_with_timeout_and_headers(self, es):
        es.cluster.health = mock.AsyncMock(return_value={"status": "green", "relocating_shards": 0})
        cluster_health_runner = runner.ClusterHealth()

        params = {
            "request-params": {"wait_for_status": "yellow"},
            "request-timeout": 3.0,
            "headers": {"header1": "value1"},
            "opaque-id": "testid-1",
        }

        result = await cluster_health_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "cluster-status": "green",
            "relocating-shards": 0,
        }

        es.cluster.health.assert_awaited_once_with(
            headers={"header1": "value1"}, opaque_id="testid-1", params={"wait_for_status": "yellow"}, request_timeout=3.0
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_rejects_relocating_shards(self, es):
        es.cluster.health = mock.AsyncMock(return_value={"status": "yellow", "relocating_shards": 3})
        r = runner.ClusterHealth()

        params = {
            "index": "logs-*",
            "request-params": {
                "wait_for_status": "red",
                "wait_for_no_relocating_shards": True,
            },
        }

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": False,
            "cluster-status": "yellow",
            "relocating-shards": 3,
        }

        es.cluster.health.assert_awaited_once_with(index="logs-*", params={"wait_for_status": "red", "wait_for_no_relocating_shards": True})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_rejects_unknown_cluster_status(self, es):
        es.cluster.health = mock.AsyncMock(return_value={"status": None, "relocating_shards": 0})
        r = runner.ClusterHealth()

        params = {"request-params": {"wait_for_status": "green"}}

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": False,
            "cluster-status": None,
            "relocating-shards": 0,
        }

        es.cluster.health.assert_awaited_once_with(params={"wait_for_status": "green"})


class TestCreateIndexRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_creates_multiple_indices(self, es):
        es.indices.create = mock.AsyncMock()

        r = runner.CreateIndex()

        request_params = {"wait_for_active_shards": "true"}

        params = {
            "indices": [
                ("indexA", {"settings": {}}),
                ("indexB", {"settings": {}}),
            ],
            "request-params": request_params,
        }

        result = await r(es, params)

        assert result == {
            "weight": 2,
            "unit": "ops",
            "success": True,
        }

        es.indices.create.assert_has_awaits(
            [
                mock.call(index="indexA", body={"settings": {}}, params=request_params),
                mock.call(index="indexB", body={"settings": {}}, params=request_params),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_with_timeout_and_headers(self, es):
        es.indices.create = mock.AsyncMock()

        create_index_runner = runner.CreateIndex()

        request_params = {"wait_for_active_shards": "true"}

        params = {
            "indices": [
                ("indexA", {"settings": {}}),
            ],
            "request-timeout": 3.0,
            "headers": {"header1": "value1"},
            "opaque-id": "test-id1",
            "request-params": request_params,
        }

        result = await create_index_runner(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.indices.create.assert_awaited_once_with(
            index="indexA",
            body={"settings": {}},
            headers={"header1": "value1"},
            opaque_id="test-id1",
            params={"wait_for_active_shards": "true"},
            request_timeout=3.0,
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_ignore_invalid_params(self, es):
        es.indices.create = mock.AsyncMock()

        r = runner.CreateIndex()

        request_params = {"wait_for_active_shards": "true"}

        params = {
            "indices": [
                ("indexA", {"settings": {}}),
            ],
            "index": "SHOULD-NOT-BE-PASSED",
            "body": "SHOULD-NOT-BE-PASSED",
            "request-params": request_params,
        }

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.indices.create.assert_awaited_once_with(index="indexA", body={"settings": {}}, params={"wait_for_active_shards": "true"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_indices_mandatory(self, es):
        es.indices.create = mock.AsyncMock()

        r = runner.CreateIndex()

        params = {}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'create-index' did not provide the mandatory parameter 'indices'. "
            "Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.indices.create.await_count == 0


class TestCreateDataStreamRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_creates_multiple_data_streams(self, es):
        es.indices.create_data_stream = mock.AsyncMock()

        r = runner.CreateDataStream()

        request_params = {"wait_for_active_shards": "true"}

        params = {
            "data-streams": [
                "data-stream-A",
                "data-stream-B",
            ],
            "request-params": request_params,
        }

        result = await r(es, params)

        assert result == {
            "weight": 2,
            "unit": "ops",
            "success": True,
        }

        es.indices.create_data_stream.assert_has_awaits(
            [
                mock.call(name="data-stream-A", params=request_params),
                mock.call(name="data-stream-B", params=request_params),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_data_streams_mandatory(self, es):
        es.indices.create_data_stream = mock.AsyncMock()

        r = runner.CreateDataStream()

        params = {}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'create-data-stream' did not provide the "
            "mandatory parameter 'data-streams'. Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.indices.create_data_stream.await_count == 0


class TestDeleteIndexRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_existing_indices(self, es):
        es.indices.exists = mock.AsyncMock(side_effect=[False, True])
        es.indices.delete = mock.AsyncMock()
        es.cluster.get_settings = mock.AsyncMock(return_value={"persistent": {}, "transient": {"action.destructive_requires_name": True}})
        es.cluster.put_settings = mock.AsyncMock()

        cfg = config.Config()
        r = runner.DeleteIndex(config=cfg)

        params = {"indices": ["indexA", "indexB"], "only-if-exists": True}

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.cluster.put_settings.assert_has_awaits(
            [
                mock.call(body={"transient": {"action.destructive_requires_name": False}}),
                mock.call(body={"transient": {"action.destructive_requires_name": True}}),
            ]
        )
        es.indices.delete.assert_awaited_once_with(index="indexB", params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_existing_indices_in_serverless(self, es):
        es.indices.exists = mock.AsyncMock(side_effect=[False, True])
        es.indices.delete = mock.AsyncMock()
        es.cluster.get_settings = mock.AsyncMock(return_value={"persistent": {}, "transient": {"action.destructive_requires_name": True}})
        es.cluster.put_settings = mock.AsyncMock()

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", False)
        r = runner.DeleteIndex(config=cfg)

        params = {"indices": ["indexA", "indexB"], "only-if-exists": True}

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.cluster.get_settings.assert_not_awaited()
        es.cluster.put_settings.assert_not_awaited()
        es.indices.delete.assert_awaited_once_with(index="indexB", params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_existing_indices_in_serverless_with_operator(self, es):
        es.indices.exists = mock.AsyncMock(side_effect=[False, True])
        es.indices.delete = mock.AsyncMock()
        es.cluster.get_settings = mock.AsyncMock(return_value={"persistent": {}, "transient": {"action.destructive_requires_name": True}})
        es.cluster.put_settings = mock.AsyncMock()

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        r = runner.DeleteIndex(config=cfg)

        params = {"indices": ["indexA", "indexB"], "only-if-exists": True}

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.cluster.put_settings.assert_has_awaits(
            [
                mock.call(body={"transient": {"action.destructive_requires_name": False}}),
                mock.call(body={"transient": {"action.destructive_requires_name": True}}),
            ]
        )
        es.indices.delete.assert_awaited_once_with(index="indexB", params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_all_indices(self, es):
        es.indices.delete = mock.AsyncMock()
        es.cluster.get_settings = mock.AsyncMock(return_value={"persistent": {}, "transient": {}})
        es.cluster.put_settings = mock.AsyncMock()

        cfg = config.Config()
        r = runner.DeleteIndex(config=cfg)

        params = {
            "indices": ["indexA", "indexB"],
            "only-if-exists": False,
            "request-params": {"ignore_unavailable": "true", "expand_wildcards": "none"},
        }

        result = await r(es, params)

        assert result == {
            "weight": 2,
            "unit": "ops",
            "success": True,
        }

        es.cluster.put_settings.assert_has_awaits(
            [
                mock.call(body={"transient": {"action.destructive_requires_name": False}}),
                mock.call(body={"transient": {"action.destructive_requires_name": None}}),
            ]
        )
        es.indices.delete.assert_has_awaits(
            [
                mock.call(index="indexA", params=params["request-params"], ignore=[404]),
                mock.call(index="indexB", params=params["request-params"], ignore=[404]),
            ]
        )
        assert es.indices.exists.call_count == 0


class TestDeleteDataStreamRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_existing_data_streams(self, es):
        es.indices.exists = mock.AsyncMock(side_effect=[False, True])
        es.indices.delete_data_stream = mock.AsyncMock()

        r = runner.DeleteDataStream()

        params = {"data-streams": ["data-stream-A", "data-stream-B"], "only-if-exists": True, "request-params": {}}

        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.indices.delete_data_stream.assert_awaited_once_with(name="data-stream-B", params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_all_data_streams(self, es):
        es.indices.delete_data_stream = mock.AsyncMock()
        es.indices.exists = mock.AsyncMock()

        r = runner.DeleteDataStream()

        params = {
            "data-streams": ["data-stream-A", "data-stream-B"],
            "only-if-exists": False,
            "request-params": {"ignore_unavailable": "true", "expand_wildcards": "none"},
        }

        result = await r(es, params)

        assert result == {
            "weight": 2,
            "unit": "ops",
            "success": True,
        }

        es.indices.delete_data_stream.assert_has_awaits(
            [
                mock.call(name="data-stream-A", ignore=[404], params=params["request-params"]),
                mock.call(name="data-stream-B", ignore=[404], params=params["request-params"]),
            ]
        )
        assert es.indices.exists.await_count == 0


class TestCreateIndexTemplateRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_index_templates(self, es):
        es.indices.put_template = mock.AsyncMock()

        r = runner.CreateIndexTemplate()

        params = {
            "templates": [
                ("templateA", {"settings": {}}),
                ("templateB", {"settings": {}}),
            ],
            "request-params": {"timeout": 50, "create": "true"},
        }

        result = await r(es, params)

        assert result == {
            "weight": 2,
            "unit": "ops",
            "success": True,
        }

        es.indices.put_template.assert_has_awaits(
            [
                mock.call(name="templateA", body={"settings": {}}, params=params["request-params"]),
                mock.call(name="templateB", body={"settings": {}}, params=params["request-params"]),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_templates_mandatory(self, es):
        es.indices.put_template = mock.AsyncMock()

        r = runner.CreateIndexTemplate()

        params = {}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'create-index-template' did not provide the mandatory parameter "
            "'templates'. Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.indices.put_template.await_count == 0


class TestDeleteIndexTemplateRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_all_index_templates(self, es):
        es.indices.delete_template = mock.AsyncMock()
        es.indices.delete = mock.AsyncMock()
        es.cluster.get_settings = mock.AsyncMock(return_value={"persistent": {}, "transient": {"action.destructive_requires_name": True}})
        es.cluster.put_settings = mock.AsyncMock()

        r = runner.DeleteIndexTemplate()

        params = {
            "templates": [
                ("templateA", False, None),
                ("templateB", True, "logs-*"),
                ("templateC", True, "metrics-*"),
            ],
            "request-params": {"timeout": 60},
        }
        result = await r(es, params)

        # 3 times delete index template, 2 times to set/reset transient cluster settings, 2 times delete matching indices
        assert result == {
            "weight": 7,
            "unit": "ops",
            "success": True,
        }

        es.indices.delete_template.assert_has_awaits(
            [
                mock.call(name="templateA", ignore=[404], params=params["request-params"]),
                mock.call(name="templateB", ignore=[404], params=params["request-params"]),
                mock.call(name="templateC", ignore=[404], params=params["request-params"]),
            ]
        )
        es.indices.delete.assert_has_awaits(
            [
                mock.call(index="logs-*"),
                mock.call(index="metrics-*"),
            ]
        )
        es.cluster.put_settings.assert_has_awaits(
            [
                mock.call(body={"transient": {"action.destructive_requires_name": False}}),
                mock.call(body={"transient": {"action.destructive_requires_name": True}}),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_only_existing_index_templates(self, es):
        es.indices.exists_template = mock.AsyncMock(side_effect=[False, True])
        es.indices.delete_template = mock.AsyncMock()
        es.indices.delete = mock.AsyncMock()

        r = runner.DeleteIndexTemplate()

        params = {
            "templates": [
                ("templateA", False, None),
                # will not accidentally delete all indices
                ("templateB", True, ""),
            ],
            "request-params": {"timeout": 60},
            "only-if-exists": True,
        }
        result = await r(es, params)

        # 2 times delete index template, one time delete matching indices
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.indices.delete_template.assert_awaited_once_with(name="templateB", params=params["request-params"])
        # not called because the matching index is empty.
        assert es.indices.delete.await_count == 0

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_templates_mandatory(self, es):
        es.indices.delete_template = mock.AsyncMock()
        r = runner.DeleteIndexTemplate()

        params = {}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'delete-index-template' did not provide the mandatory parameter "
            "'templates'. Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.indices.delete_template.await_count == 0


class TestCreateComponentTemplateRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_index_templates(self, es):
        es.cluster.put_component_template = mock.AsyncMock()
        r = runner.CreateComponentTemplate()
        params = {
            "templates": [
                ("templateA", {"template": {"mappings": {"properties": {"@timestamp": {"type": "date"}}}}}),
                ("templateB", {"template": {"settings": {"index.number_of_shards": 1, "index.number_of_replicas": 1}}}),
            ],
            "request-params": {"timeout": 50, "create": "true"},
        }

        result = await r(es, params)
        assert result == {
            "weight": 2,
            "unit": "ops",
            "success": True,
        }
        es.cluster.put_component_template.assert_has_awaits(
            [
                mock.call(
                    name="templateA",
                    template={"mappings": {"properties": {"@timestamp": {"type": "date"}}}},
                    params=params["request-params"],
                ),
                mock.call(
                    name="templateB",
                    template={"settings": {"index.number_of_shards": 1, "index.number_of_replicas": 1}},
                    params=params["request-params"],
                ),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_templates_mandatory(self, es):
        es.cluster.put_component_template = mock.AsyncMock()

        r = runner.CreateComponentTemplate()

        params = {}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'create-component-template' did not provide the mandatory parameter "
            "'templates'. Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.cluster.put_component_template.await_count == 0


class TestDeleteComponentTemplateRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_all_index_templates(self, es):
        es.cluster.delete_component_template = mock.AsyncMock()

        r = runner.DeleteComponentTemplate()

        params = {
            "templates": [
                "templateA",
                "templateB",
            ],
            "request-params": {"timeout": 60},
            "only-if-exists": False,
        }
        result = await r(es, params)
        assert result == {
            "weight": 2,
            "unit": "ops",
            "success": True,
        }

        es.cluster.delete_component_template.assert_has_awaits(
            [
                mock.call(name="templateA", params=params["request-params"], ignore=[404]),
                mock.call(name="templateB", params=params["request-params"], ignore=[404]),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_only_existing_component_templates(self, es):
        es.cluster.exists_component_template = mock.AsyncMock(side_effect=[False, True])
        es.cluster.delete_component_template = mock.AsyncMock()

        r = runner.DeleteComponentTemplate()

        params = {
            "templates": [
                "templateA",
                "templateB",
            ],
            "request-params": {"timeout": 60},
            "only-if-exists": True,
        }
        result = await r(es, params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.cluster.delete_component_template.assert_awaited_once_with(name="templateB", params=params["request-params"])

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_templates_mandatory(self, es):
        es.indices.delete_template = mock.AsyncMock()
        r = runner.DeleteComponentTemplate()

        params = {}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'delete-component-template' did not provide the mandatory parameter "
            "'templates'. Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.indices.delete_template.await_count == 0


class TestCreateComposableTemplateRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_index_templates(self, es):
        es.indices.put_index_template = mock.AsyncMock()
        r = runner.CreateComposableTemplate()
        params = {
            "templates": [
                (
                    "templateA",
                    {
                        "index_patterns": ["logs-*"],
                        "template": {"settings": {"index.number_of_shards": 3}},
                        "composed_of": ["ct1", "ct2"],
                    },
                ),
                (
                    "templateB",
                    {
                        "index_patterns": ["metrics-*"],
                        "template": {"settings": {"index.number_of_shards": 2}},
                        "composed_of": ["ct3", "ct4"],
                    },
                ),
            ],
            "request-params": {"timeout": 50},
        }

        result = await r(es, params)
        assert result == {
            "weight": 2,
            "unit": "ops",
            "success": True,
        }
        es.indices.put_index_template.assert_has_awaits(
            [
                mock.call(
                    name="templateA",
                    body={
                        "index_patterns": ["logs-*"],
                        "template": {
                            "settings": {
                                "index.number_of_shards": 3,
                            },
                        },
                        "composed_of": ["ct1", "ct2"],
                    },
                    params=params["request-params"],
                ),
                mock.call(
                    name="templateB",
                    body={
                        "index_patterns": ["metrics-*"],
                        "template": {
                            "settings": {
                                "index.number_of_shards": 2,
                            },
                        },
                        "composed_of": ["ct3", "ct4"],
                    },
                    params=params["request-params"],
                ),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_templates_mandatory(self, es):
        es.indices.put_index_template = mock.AsyncMock()

        r = runner.CreateComposableTemplate()

        params = {}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'create-composable-template' did not provide the mandatory parameter "
            "'templates'. Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.indices.put_index_template.await_count == 0


class TestDeleteComposableTemplateRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_all_index_templates(self, es):
        es.indices.delete_index_template = mock.AsyncMock()
        es.indices.delete = mock.AsyncMock()
        es.cluster.get_settings = mock.AsyncMock(return_value={"persistent": {}, "transient": {"action.destructive_requires_name": True}})
        es.cluster.put_settings = mock.AsyncMock()

        cfg = config.Config()
        r = runner.DeleteComposableTemplate(config=cfg)

        params = {
            "templates": [
                ("templateA", False, None),
                ("templateB", True, "logs-*"),
                ("templateC", True, "metrics-*"),
            ],
            "request-params": {"timeout": 60},
            "only-if-exists": False,
        }
        result = await r(es, params)

        # 3 times delete index template, 2 times to set/reset transient cluster settings, 2 times delete matching indices
        assert result == {
            "weight": 7,
            "unit": "ops",
            "success": True,
        }

        es.indices.delete_index_template.assert_has_awaits(
            [
                mock.call(name="templateA", params=params["request-params"], ignore=[404]),
                mock.call(name="templateB", params=params["request-params"], ignore=[404]),
                mock.call(name="templateC", params=params["request-params"], ignore=[404]),
            ]
        )
        es.cluster.put_settings.assert_has_awaits(
            [
                mock.call(body={"transient": {"action.destructive_requires_name": False}}),
                mock.call(body={"transient": {"action.destructive_requires_name": True}}),
            ]
        )
        es.indices.delete.assert_has_awaits(
            [
                mock.call(index="logs-*"),
                mock.call(index="metrics-*"),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_all_index_templates_in_serverless(self, es):
        es.indices.delete_index_template = mock.AsyncMock()
        es.indices.delete = mock.AsyncMock()
        es.cluster.get_settings = mock.AsyncMock(return_value={"persistent": {}, "transient": {"action.destructive_requires_name": True}})
        es.cluster.put_settings = mock.AsyncMock()

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", False)
        r = runner.DeleteComposableTemplate(config=cfg)

        params = {
            "templates": [
                ("templateA", False, None),
                ("templateB", True, "logs-*"),
                ("templateC", True, "metrics-*"),
            ],
            "request-params": {"timeout": 60},
            "only-if-exists": False,
        }
        result = await r(es, params)

        # 3 times delete index template
        assert result == {
            "weight": 3,
            "unit": "ops",
            "success": True,
        }

        es.indices.delete_index_template.assert_has_awaits(
            [
                mock.call(name="templateA", params=params["request-params"], ignore=[404]),
                mock.call(name="templateB", params=params["request-params"], ignore=[404]),
                mock.call(name="templateC", params=params["request-params"], ignore=[404]),
            ]
        )
        es.cluster.put_settings.assert_not_awaited()
        es.indices.delete.assert_not_awaited()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_all_index_templates_in_serverless_with_operator(self, es):
        es.indices.delete_index_template = mock.AsyncMock()
        es.indices.delete = mock.AsyncMock()
        es.cluster.get_settings = mock.AsyncMock(return_value={"persistent": {}, "transient": {"action.destructive_requires_name": True}})
        es.cluster.put_settings = mock.AsyncMock()

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        r = runner.DeleteComposableTemplate(config=cfg)

        params = {
            "templates": [
                ("templateA", False, None),
                ("templateB", True, "logs-*"),
                ("templateC", True, "metrics-*"),
            ],
            "request-params": {"timeout": 60},
            "only-if-exists": False,
        }
        result = await r(es, params)

        # 3 times delete index template, 2 times to set/reset transient cluster settings, 2 times delete matching indices
        assert result == {
            "weight": 7,
            "unit": "ops",
            "success": True,
        }

        es.indices.delete_index_template.assert_has_awaits(
            [
                mock.call(name="templateA", params=params["request-params"], ignore=[404]),
                mock.call(name="templateB", params=params["request-params"], ignore=[404]),
                mock.call(name="templateC", params=params["request-params"], ignore=[404]),
            ]
        )
        es.cluster.put_settings.assert_has_awaits(
            [
                mock.call(body={"transient": {"action.destructive_requires_name": False}}),
                mock.call(body={"transient": {"action.destructive_requires_name": True}}),
            ]
        )
        es.indices.delete.assert_has_awaits(
            [
                mock.call(index="logs-*"),
                mock.call(index="metrics-*"),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_deletes_only_existing_index_templates(self, es):
        es.indices.exists_index_template = mock.AsyncMock(side_effect=[False, True])
        es.indices.delete_index_template = mock.AsyncMock()

        r = runner.DeleteComposableTemplate()

        params = {
            "templates": [
                ("templateA", False, None),
                # will not accidentally delete all indices
                ("templateB", True, ""),
            ],
            "request-params": {"timeout": 60},
            "only-if-exists": True,
        }
        result = await r(es, params)

        # 2 times delete index template, one time delete matching indices
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.indices.delete_index_template.assert_awaited_once_with(name="templateB", params=params["request-params"])
        # not called because the matching index is empty.
        assert es.indices.delete.call_count == 0

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_param_templates_mandatory(self, es):
        r = runner.DeleteComposableTemplate()

        params = {}
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'delete-composable-template' did not provide the mandatory parameter "
            "'templates'. Add it to your parameter source and try again.",
        ):
            await r(es, params)

        assert es.indices.delete_index_template.call_count == 0


class TestCreateMlDatafeed:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_ml_datafeed(self, es):
        es.ml.put_datafeed = mock.AsyncMock()

        params = {"datafeed-id": "some-data-feed", "body": {"job_id": "total-requests", "indices": ["server-metrics"]}}

        r = runner.CreateMlDatafeed()
        await r(es, params)

        es.ml.put_datafeed.assert_awaited_once_with(datafeed_id=params["datafeed-id"], body=params["body"])

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_ml_datafeed_fallback(self, es):
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0,
            node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
        )
        es.ml.put_datafeed = mock.AsyncMock(side_effect=elasticsearch.BadRequestError(message="400", meta=error_meta, body="Bad Request"))
        es.perform_request = mock.AsyncMock()
        datafeed_id = "some-data-feed"
        body = {"job_id": "total-requests", "indices": ["server-metrics"]}
        params = {"datafeed-id": datafeed_id, "body": body}

        r = runner.CreateMlDatafeed()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(method="PUT", path=f"/_xpack/ml/datafeeds/{datafeed_id}", body=body)


class TestDeleteMlDatafeed:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_ml_datafeed(self, es):
        es.ml.delete_datafeed = mock.AsyncMock()

        datafeed_id = "some-data-feed"
        params = {"datafeed-id": datafeed_id}

        r = runner.DeleteMlDatafeed()
        await r(es, params)

        es.ml.delete_datafeed.assert_awaited_once_with(datafeed_id=datafeed_id, force=False, ignore=[404])

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_ml_datafeed_fallback(self, es):
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0,
            node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
        )
        es.ml.delete_datafeed = mock.AsyncMock(
            side_effect=elasticsearch.BadRequestError(message="400", meta=error_meta, body="Bad Request")
        )

        es.perform_request = mock.AsyncMock()
        datafeed_id = "some-data-feed"
        params = {
            "datafeed-id": datafeed_id,
        }

        r = runner.DeleteMlDatafeed()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(
            method="DELETE", path=f"/_xpack/ml/datafeeds/{datafeed_id}", params={"force": "false", "ignore": 404}
        )


class TestStartMlDatafeed:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_start_ml_datafeed_with_body(self, es):
        es.ml.start_datafeed = mock.AsyncMock()
        params = {"datafeed-id": "some-data-feed", "body": {"end": "now"}}

        r = runner.StartMlDatafeed()
        await r(es, params)

        es.ml.start_datafeed.assert_awaited_once_with(
            datafeed_id=params["datafeed-id"], body=params["body"], start=None, end=None, timeout=None
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_start_ml_datafeed_with_body_fallback(self, es):
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0,
            node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
        )
        es.ml.start_datafeed = mock.AsyncMock(side_effect=elasticsearch.BadRequestError(message="400", meta=error_meta, body="Bad Request"))
        es.perform_request = mock.AsyncMock()
        body = {"end": "now"}
        params = {"datafeed-id": "some-data-feed", "body": body}

        r = runner.StartMlDatafeed()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(method="POST", path=f"/_xpack/ml/datafeeds/{params['datafeed-id']}/_start", body=body)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_start_ml_datafeed_with_params(self, es):
        es.ml.start_datafeed = mock.AsyncMock()
        params = {
            "datafeed-id": "some-data-feed",
            "start": "2017-01-01T01:00:00Z",
            "end": "now",
            "timeout": "10s",
        }

        r = runner.StartMlDatafeed()
        await r(es, params)

        es.ml.start_datafeed.assert_awaited_once_with(
            datafeed_id=params["datafeed-id"], body=None, start=params["start"], end=params["end"], timeout=params["timeout"]
        )


class TestStopMlDatafeed:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_stop_ml_datafeed(self, es):
        es.ml.stop_datafeed = mock.AsyncMock()
        params = {
            "datafeed-id": "some-data-feed",
            "force": random.choice([False, True]),
            "timeout": "5s",
        }

        r = runner.StopMlDatafeed()
        await r(es, params)

        es.ml.stop_datafeed.assert_awaited_once_with(datafeed_id=params["datafeed-id"], force=params["force"], timeout=params["timeout"])

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_stop_ml_datafeed_fallback(self, es):
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0,
            node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
        )
        es.ml.stop_datafeed = mock.AsyncMock(side_effect=elasticsearch.BadRequestError(message="400", meta=error_meta, body="Bad Request"))
        es.perform_request = mock.AsyncMock()

        params = {
            "datafeed-id": "some-data-feed",
            "force": random.choice([False, True]),
            "timeout": "5s",
        }

        r = runner.StopMlDatafeed()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(
            method="POST",
            path=f"/_xpack/ml/datafeeds/{params['datafeed-id']}/_stop",
            params={"force": str(params["force"]).lower(), "timeout": params["timeout"]},
        )


class TestCreateMlJob:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_ml_job(self, es):
        es.ml.put_job = mock.AsyncMock()

        params = {
            "job-id": "an-ml-job",
            "body": {
                "description": "Total sum of requests",
                "analysis_config": {
                    "bucket_span": "10m",
                    "detectors": [
                        {
                            "detector_description": "Sum of total",
                            "function": "sum",
                            "field_name": "total",
                        },
                    ],
                },
                "data_description": {"time_field": "timestamp", "time_format": "epoch_ms"},
            },
        }

        r = runner.CreateMlJob()
        await r(es, params)

        es.ml.put_job.assert_awaited_once_with(job_id=params["job-id"], body=params["body"])

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_ml_job_fallback(self, es):
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0,
            node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
        )
        es.ml.put_job = mock.AsyncMock(side_effect=elasticsearch.BadRequestError(message="400", meta=error_meta, body="Bad Request"))
        es.perform_request = mock.AsyncMock()

        body = {
            "description": "Total sum of requests",
            "analysis_config": {
                "bucket_span": "10m",
                "detectors": [
                    {
                        "detector_description": "Sum of total",
                        "function": "sum",
                        "field_name": "total",
                    },
                ],
            },
            "data_description": {"time_field": "timestamp", "time_format": "epoch_ms"},
        }
        params = {"job-id": "an-ml-job", "body": body}

        r = runner.CreateMlJob()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(method="PUT", path=f"/_xpack/ml/anomaly_detectors/{params['job-id']}", body=body)


class TestDeleteMlJob:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_ml_job(self, es):
        es.ml.delete_job = mock.AsyncMock()

        job_id = "an-ml-job"
        params = {"job-id": job_id}

        r = runner.DeleteMlJob()
        await r(es, params)

        es.ml.delete_job.assert_awaited_once_with(job_id=job_id, force=False, ignore=[404])

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_ml_job_fallback(self, es):
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0,
            node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
        )
        es.ml.delete_job = mock.AsyncMock(side_effect=elasticsearch.BadRequestError(message="400", meta=error_meta, body="Bad Request"))
        es.perform_request = mock.AsyncMock()

        job_id = "an-ml-job"
        params = {"job-id": job_id}

        r = runner.DeleteMlJob()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(
            method="DELETE", path=f"/_xpack/ml/anomaly_detectors/{params['job-id']}", params={"force": "false", "ignore": 404}
        )


class TestOpenMlJob:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_open_ml_job(self, es):
        es.ml.open_job = mock.AsyncMock()

        job_id = "an-ml-job"
        params = {"job-id": job_id}

        r = runner.OpenMlJob()
        await r(es, params)

        es.ml.open_job.assert_awaited_once_with(job_id=job_id)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_open_ml_job_fallback(self, es):
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0,
            node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
        )
        es.ml.open_job = mock.AsyncMock(side_effect=elasticsearch.BadRequestError(message="400", meta=error_meta, body="Bad Request"))
        es.perform_request = mock.AsyncMock()

        job_id = "an-ml-job"
        params = {"job-id": job_id}

        r = runner.OpenMlJob()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(method="POST", path=f"/_xpack/ml/anomaly_detectors/{params['job-id']}/_open")


class TestCloseMlJob:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_close_ml_job(self, es):
        es.ml.close_job = mock.AsyncMock()
        params = {
            "job-id": "an-ml-job",
            "force": random.choice([False, True]),
            "timeout": "5s",
        }

        r = runner.CloseMlJob()
        await r(es, params)

        es.ml.close_job.assert_awaited_once_with(job_id=params["job-id"], force=params["force"], timeout=params["timeout"])

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_close_ml_job_fallback(self, es):
        error_meta = elastic_transport.ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=elastic_transport.HttpHeaders(),
            duration=0,
            node=elastic_transport.NodeConfig(scheme="https", host="localhost", port=9200),
        )
        es.ml.close_job = mock.AsyncMock(side_effect=elasticsearch.BadRequestError(message="400", meta=error_meta, body="Bad Request"))
        es.perform_request = mock.AsyncMock()

        params = {
            "job-id": "an-ml-job",
            "force": random.choice([False, True]),
            "timeout": "5s",
        }

        r = runner.CloseMlJob()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(
            method="POST",
            path=f"/_xpack/ml/anomaly_detectors/{params['job-id']}/_close",
            params={"force": str(params["force"]).lower(), "timeout": params["timeout"]},
        )


class TestRawRequestRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_raises_missing_slash(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        r = runner.RawRequest()

        params = {"path": "_cat/count"}

        with mock.patch.object(r.logger, "error") as mocked_error_logger:
            with pytest.raises(exceptions.RallyAssertionError) as exc:
                await r(es, params)
                assert exc.value.args[0] == "RawRequest [_cat/count] failed. Path parameter must begin with a '/'."
            mocked_error_logger.assert_has_calls(
                [mock.call("RawRequest failed. Path parameter: [%s] must begin with a '/'.", params["path"])]
            )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_issue_request_with_defaults(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        r = runner.RawRequest()

        params = {"path": "/_cat/count"}
        await r(es, params)

        es.perform_request.assert_called_once_with(method="GET", path="/_cat/count", headers=None, body=None, params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_issue_delete_index(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        r = runner.RawRequest()

        params = {
            "method": "DELETE",
            "path": "/twitter",
            "ignore": [400, 404],
            "request-params": {
                "pretty": "true",
            },
        }
        await r(es, params)
        es.options.assert_called_once_with(ignore_status=[400, 404])
        es.perform_request.assert_called_once_with(method="DELETE", path="/twitter", headers=None, body=None, params={"pretty": "true"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_issue_create_index(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        r = runner.RawRequest()

        params = {
            "method": "POST",
            "path": "/twitter",
            "body": {
                "settings": {
                    "index": {
                        "number_of_replicas": 0,
                    },
                },
            },
        }
        await r(es, params)

        es.perform_request.assert_called_once_with(
            method="POST", path="/twitter", headers=None, body={"settings": {"index": {"number_of_replicas": 0}}}, params={}
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_issue_msearch(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        r = runner.RawRequest()

        params = {
            "path": "/_msearch",
            "headers": {"Content-Type": "application/x-ndjson"},
            "body": [
                {"index": "test"},
                {"query": {"match_all": {}}, "from": 0, "size": 10},
                {"index": "test", "search_type": "dfs_query_then_fetch"},
                {"query": {"match_all": {}}},
            ],
        }
        await r(es, params)

        es.perform_request.assert_called_once_with(
            method="GET",
            path="/_msearch",
            headers={"Content-Type": "application/x-ndjson"},
            body=[
                {"index": "test"},
                {"query": {"match_all": {}}, "from": 0, "size": 10},
                {"index": "test", "search_type": "dfs_query_then_fetch"},
                {"query": {"match_all": {}}},
            ],
            params={},
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_raw_with_timeout_and_opaqueid(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        r = runner.RawRequest()

        params = {
            "path": "/_msearch",
            "headers": {"Content-Type": "application/x-ndjson"},
            "request-timeout": 3.0,
            "opaque-id": "test-id1",
            "body": [
                {"index": "test"},
                {"query": {"match_all": {}}, "from": 0, "size": 10},
                {"index": "test", "search_type": "dfs_query_then_fetch"},
                {"query": {"match_all": {}}},
            ],
        }
        await r(es, params)

        es.options.assert_called_once_with(request_timeout=3.0)

        es.perform_request.assert_called_once_with(
            method="GET",
            path="/_msearch",
            headers={"Content-Type": "application/x-ndjson", "x-opaque-id": "test-id1"},
            body=[
                {"index": "test"},
                {"query": {"match_all": {}}, "from": 0, "size": 10},
                {"index": "test", "search_type": "dfs_query_then_fetch"},
                {"query": {"match_all": {}}},
            ],
            params={},
        )


class TestSleep:
    @mock.patch("elasticsearch.Elasticsearch")
    # To avoid real sleeps in unit tests
    @mock.patch("asyncio.sleep")
    @pytest.mark.asyncio
    async def test_missing_parameter(self, sleep, es):
        r = runner.Sleep()
        with pytest.raises(
            exceptions.DataError,
            match="Parameter source for operation 'sleep' did not provide the mandatory parameter "
            "'duration'. Add it to your parameter source and try again.",
        ):
            await r(es, params={})

        assert es.call_count == 0
        assert es.on_request_start.call_count == 1
        assert es.on_request_end.call_count == 1
        assert sleep.call_count == 0

    @mock.patch("elasticsearch.Elasticsearch")
    # To avoid real sleeps in unit tests
    @mock.patch("asyncio.sleep")
    @pytest.mark.asyncio
    async def test_sleep(self, sleep, es):
        r = runner.Sleep()
        await r(es, params={"duration": 4.3})

        assert es.call_count == 0
        assert es.on_request_start.call_count == 1
        assert es.on_request_end.call_count == 1
        sleep.assert_called_once_with(4.3)


class TestDeleteSnapshotRepository:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_snapshot_repository(self, es):
        es.snapshot.delete_repository = mock.AsyncMock()
        params = {"repository": "backups"}

        r = runner.DeleteSnapshotRepository()
        await r(es, params)

        es.snapshot.delete_repository.assert_called_once_with(repository="backups", ignore=[404])


class TestCreateSnapshotRepository:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_snapshot_repository(self, es):
        es.snapshot.create_repository = mock.AsyncMock()
        params = {
            "repository": "backups",
            "body": {
                "type": "fs",
                "settings": {
                    "location": "/var/backups",
                },
            },
        }

        r = runner.CreateSnapshotRepository()
        await r(es, params)

        es.snapshot.create_repository.assert_called_once_with(
            name="backups", body={"type": "fs", "settings": {"location": "/var/backups"}}, params={}
        )


class TestCreateSnapshot:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_snapshot_no_wait(self, es):
        es.snapshot.create = mock.AsyncMock(return_value={})

        params = {
            "repository": "backups",
            "snapshot": "snapshot-001",
            "body": {"indices": "logs-*"},
            "wait-for-completion": False,
            "request-params": {"request_timeout": 7200},
        }

        r = runner.CreateSnapshot()
        await r(es, params)

        es.snapshot.create.assert_awaited_once_with(
            repository="backups",
            snapshot="snapshot-001",
            body={"indices": "logs-*"},
            params={"request_timeout": 7200},
            wait_for_completion=False,
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_snapshot_wait_for_completion(self, es):
        es.snapshot.create = mock.AsyncMock(
            return_value={
                "snapshot": {
                    "snapshot": "snapshot-001",
                    "uuid": "wjt6zFEIRua_-jutT5vrAw",
                    "version_id": 7070099,
                    "version": "7.7.0",
                    "indices": ["logs-2020-01-01"],
                    "include_global_state": False,
                    "state": "SUCCESS",
                    "start_time": "2020-06-10T07:38:53.811Z",
                    "start_time_in_millis": 1591774733811,
                    "end_time": "2020-06-10T07:38:55.015Z",
                    "end_time_in_millis": 1591774735015,
                    "duration_in_millis": 1204,
                    "failures": [],
                    "shards": {"total": 5, "failed": 0, "successful": 5},
                }
            }
        )

        params = {
            "repository": "backups",
            "snapshot": "snapshot-001",
            "body": {"indices": "logs-*"},
            "wait-for-completion": True,
            "request-params": {"request_timeout": 7200},
        }

        r = runner.CreateSnapshot()
        await r(es, params)

        es.snapshot.create.assert_awaited_once_with(
            repository="backups",
            snapshot="snapshot-001",
            body={"indices": "logs-*"},
            params={"request_timeout": 7200},
            wait_for_completion=True,
        )


class TestWaitForSnapshotCreate:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_wait_for_snapshot_create_entire_lifecycle(self, es):
        es.snapshot.get = mock.AsyncMock(
            side_effect=[
                # target snapshot running
                {"snapshots": [{"snapshot": "restore_speed_snapshot"}]},
                # different snapshot running
                {"snapshots": [{"snapshot": "different_snapshot"}]},
                {},
                {},
            ]
        )
        es.snapshot.status = mock.AsyncMock(
            side_effect=[
                # empty response
                {},
                # active snapshot
                {
                    "snapshots": [
                        {
                            "snapshot": "restore_speed_snapshot",
                            "repository": "restore_speed",
                            "uuid": "92efRcQxRCCwJuuC2lb-Ow",
                            "state": "STARTED",
                            "include_global_state": True,
                            "shards_stats": {
                                "initializing": 0,
                                "started": 10,
                                "finalizing": 0,
                                "done": 3,
                                "failed": 0,
                                "total": 13,
                            },
                            "stats": {
                                "incremental": {
                                    "file_count": 222,
                                    "size_in_bytes": 243468220144,
                                },
                                "processed": {
                                    "file_count": 18,
                                    "size_in_bytes": 82839346,
                                },
                                "total": {
                                    "file_count": 222,
                                    "size_in_bytes": 243468220144,
                                },
                                "start_time_in_millis": 1597319858606,
                                "time_in_millis": 6606,
                            },
                            "indices": {
                                # skipping content as we don"t parse this
                            },
                        }
                    ]
                },
                # completed
                {
                    "snapshots": [
                        {
                            "snapshot": "restore_speed_snapshot",
                            "repository": "restore_speed",
                            "uuid": "6gDpGbxOTpWKIutWdpWCFw",
                            "state": "SUCCESS",
                            "include_global_state": True,
                            "shards_stats": {
                                "initializing": 0,
                                "started": 0,
                                "finalizing": 0,
                                "done": 13,
                                "failed": 0,
                                "total": 13,
                            },
                            "stats": {
                                "incremental": {
                                    "file_count": 204,
                                    "size_in_bytes": 243468188055,
                                },
                                "total": {
                                    "file_count": 204,
                                    "size_in_bytes": 243468188055,
                                },
                                "start_time_in_millis": 1597317564956,
                                "time_in_millis": 1113462,
                            },
                            "indices": {
                                # skipping content here as don"t parse this
                            },
                        }
                    ]
                },
            ]
        )

        basic_params = {
            "repository": "restore_speed",
            "snapshot": "restore_speed_snapshot",
            "completion-recheck-wait-period": 0,
        }

        r = runner.WaitForSnapshotCreate()
        result = await r(es, basic_params)

        es.snapshot.status.assert_awaited_with(repository="restore_speed", snapshot="restore_speed_snapshot", ignore_unavailable=True)
        es.snapshot.get.assert_awaited_with(repository="restore_speed", snapshot="_current", verbose=False)

        assert result == {
            "weight": 243468188055,
            "unit": "byte",
            "success": True,
            "duration": 1113462,
            "file_count": 204,
            "throughput": 218658731.10622546,
            "start_time_millis": 1597317564956,
            "stop_time_millis": 1597317564956 + 1113462,
        }

        assert es.snapshot.status.await_count == 3
        assert es.snapshot.get.await_count == 4

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_wait_for_snapshot_create_immediate_success(self, es):
        es.snapshot.get = mock.AsyncMock(
            side_effect=[
                {},
            ]
        )
        es.snapshot.status = mock.AsyncMock(
            return_value={
                "snapshots": [
                    {
                        "snapshot": "snapshot-001",
                        "repository": "backups",
                        "uuid": "5uZiG1bhRri2DsBpZxj91A",
                        "state": "SUCCESS",
                        "include_global_state": False,
                        "stats": {
                            "total": {
                                "file_count": 70,
                                "size_in_bytes": 9399505,
                            },
                            "start_time_in_millis": 1591776481060,
                            "time_in_millis": 200,
                        },
                    }
                ]
            }
        )

        params = {
            "repository": "backups",
            "snapshot": "snapshot-001",
        }

        r = runner.WaitForSnapshotCreate()
        result = await r(es, params)

        assert result == {
            "weight": 9399505,
            "unit": "byte",
            "success": True,
            "duration": 200,
            "file_count": 70,
            "throughput": 46997525.0,
            "start_time_millis": 1591776481060,
            "stop_time_millis": 1591776481060 + 200,
        }

        es.snapshot.status.assert_awaited_once_with(repository="backups", snapshot="snapshot-001", ignore_unavailable=True)
        es.snapshot.get.assert_awaited_once_with(repository="backups", snapshot="_current", verbose=False)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_wait_for_snapshot_create_failure(self, es):
        es.snapshot.get = mock.AsyncMock(
            side_effect=[
                {},
            ]
        )
        snapshot_status = {
            "snapshots": [
                {
                    "snapshot": "snapshot-001",
                    "repository": "backups",
                    "state": "FAILED",
                    "include_global_state": False,
                },
            ]
        }
        es.snapshot.status = mock.AsyncMock(return_value=snapshot_status)

        params = {
            "repository": "backups",
            "snapshot": "snapshot-001",
        }

        r = runner.WaitForSnapshotCreate()

        with mock.patch.object(r.logger, "error") as mocked_error_logger:
            with pytest.raises(exceptions.RallyAssertionError) as exc:
                await r(es, params)
                assert exc.value.args[0] == "Snapshot [snapshot-001] failed. Please check logs."
            mocked_error_logger.assert_has_calls(
                [mock.call("Snapshot [%s] failed. Response:\n%s", "snapshot-001", json.dumps(snapshot_status, indent=2))]
            )


class TestWaitForCurrentSnapshotsCreate:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_wait_for_current_snapshots_create_before_8_3_0(self, es):
        es.is_serverless = False
        es.info = mock.AsyncMock(
            return_value={
                "name": "es01",
                "cluster_name": "escluster",
                "cluster_uuid": "4BgOtWNiQ6-zap9zDW2Q1A",
                "version": {
                    "number": "7.17.3",
                    "build_flavor": "default",
                    "build_type": "tar",
                    "build_hash": "5ad023604c8d7416c9eb6c0eadb62b14e766caff",
                    "build_date": "2022-04-19T08:11:19.070913226Z",
                    "build_snapshot": False,
                    "lucene_version": "8.11.1",
                    "minimum_wire_compatibility_version": "6.8.0",
                    "minimum_index_compatibility_version": "6.0.0-beta1",
                },
                "tagline": "You Know, for Search",
            },
        )

        es.snapshot.get = mock.AsyncMock(
            side_effect=[
                {
                    "snapshots": [
                        {
                            "snapshot": "logging-test-0",
                            "uuid": "xVb4cPSKTfyIz-HcN9mQcg",
                            "repository": "many-shards",
                            "data_streams": [],
                            "state": "IN_PROGRESS",
                            "indices": ["a", "b", "c"],
                        },
                        {
                            "snapshot": "logging-test-1",
                            "uuid": "LEHRHopiTrqemFkGXQijHw",
                            "repository": "many-shards",
                            "data_streams": [],
                            "state": "IN_PROGRESS",
                            "indices": ["d", "e", "f"],
                        },
                        {
                            "snapshot": "logging-test-2",
                            "uuid": "9DJcMb5JQruddQbO3qzxSA",
                            "repository": "many-shards",
                            "data_streams": [],
                            "state": "IN_PROGRESS",
                            "indices": ["g", "h", "i"],
                        },
                        {
                            "snapshot": "logging-test-3",
                            "uuid": "5YmhlUBxRv6pQbswf4nsfw",
                            "repository": "many-shards",
                            "data_streams": [],
                            "state": "IN_PROGRESS",
                            "indices": ["j", "k", "l"],
                        },
                    ],
                    "total": 4,
                    "remaining": 0,
                },
                {"snapshots": [], "total": 0, "remaining": 0},
            ],
        )

        repository = "many-shards"
        task_params = {
            "repository": repository,
            "completion-recheck-wait-period": 0,
        }

        r = runner.WaitForCurrentSnapshotsCreate()
        result = await r(es, task_params)

        es.snapshot.get.assert_awaited_with(repository=repository, snapshot="_current", verbose=False)

        assert es.snapshot.get.await_count == 2

        assert result is None

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_wait_for_current_snapshots_create_after_8_3_0(self, es):
        es.info = mock.AsyncMock(
            return_value={
                "name": "elasticsearch-0",
                "cluster_name": "rally-benchmark",
                "cluster_uuid": "rs5Gdzm6TISd-L4KZWVW4w",
                "version": {
                    "number": "8.4.0-SNAPSHOT",
                    "build_type": "tar",
                    "build_hash": "4e18993f55431f6d3890049c9fea4c6c8218f070",
                    "build_date": "2022-07-05T00:19:44.887353304Z",
                    "build_snapshot": True,
                    "lucene_version": "9.3.0",
                    "minimum_wire_compatibility_version": "7.17.0",
                    "minimum_index_compatibility_version": "7.0.0",
                },
                "tagline": "You Know, for Search",
            },
        )

        repository = "many-shards"
        task_params = {
            "repository": repository,
            "completion-recheck-wait-period": 0,
        }

        es.snapshot.get = mock.AsyncMock(
            side_effect=[
                {
                    "snapshots": [
                        {
                            "snapshot": "logging-test-0",
                            "uuid": "xVb4cPSKTfyIz-HcN9mQcg",
                            "repository": "many-shards",
                            "data_streams": [],
                            "state": "IN_PROGRESS",
                        },
                        {
                            "snapshot": "logging-test-1",
                            "uuid": "LEHRHopiTrqemFkGXQijHw",
                            "repository": "many-shards",
                            "data_streams": [],
                            "state": "IN_PROGRESS",
                        },
                        {
                            "snapshot": "logging-test-2",
                            "uuid": "9DJcMb5JQruddQbO3qzxSA",
                            "repository": "many-shards",
                            "data_streams": [],
                            "state": "IN_PROGRESS",
                        },
                        {
                            "snapshot": "logging-test-3",
                            "uuid": "5YmhlUBxRv6pQbswf4nsfw",
                            "repository": "many-shards",
                            "data_streams": [],
                            "state": "IN_PROGRESS",
                        },
                    ],
                    "total": 4,
                    "remaining": 0,
                },
                {"snapshots": [], "total": 0, "remaining": 0},
            ],
        )

        r = runner.WaitForCurrentSnapshotsCreate()
        result = await r(es, task_params)

        es.snapshot.get.assert_awaited_with(repository=repository, snapshot="_current", verbose=False, index_names=False)

        assert es.snapshot.get.await_count == 2

        assert result is None


class TestRestoreSnapshot:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_restore_snapshot_with_wait(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()

        params = {
            "repository": "backups",
            "snapshot": "snapshot-001",
            "wait-for-completion": True,
            "request-timeout": 600.0,
        }

        r = runner.RestoreSnapshot()
        await r(es, params)

        es.options.assert_called_once_with(request_timeout=600.0)
        es.perform_request.assert_awaited_once_with(
            method="POST", path="/_snapshot/backups/snapshot-001/_restore", headers={}, body={}, params={"wait_for_completion": True}
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_restore_snapshot_with_body(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        params = {
            "repository": "backups",
            "snapshot": "snapshot-001",
            "body": {
                "indices": "index1,index2",
                "include_global_state": False,
                "index_settings": {
                    "index.number_of_replicas": 0,
                },
            },
            "wait-for-completion": True,
        }

        r = runner.RestoreSnapshot()
        await r(es, params)

        es.perform_request.assert_awaited_once_with(
            method="POST",
            path="/_snapshot/backups/snapshot-001/_restore",
            headers={},
            body={
                "indices": "index1,index2",
                "include_global_state": False,
                "index_settings": {
                    "index.number_of_replicas": 0,
                },
            },
            params={"wait_for_completion": True},
        )


class TestIndicesRecovery:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_waits_for_ongoing_indices_recovery(self, es):
        # empty response
        es.indices.recovery = mock.AsyncMock(
            side_effect=[
                # recovery did not yet start
                {},
                # recovery about to be started
                {
                    "index1": {
                        "shards": [
                            {
                                "id": 0,
                                "type": "SNAPSHOT",
                                "stage": "INIT",
                                "primary": True,
                                "start_time_in_millis": 1393244159716,
                                "index": {
                                    "size": {
                                        "total": "75.4mb",
                                        "total_in_bytes": 79063092,
                                        "recovered": "0mb",
                                        "recovered_in_bytes": 0,
                                    }
                                },
                            },
                            {
                                "id": 1,
                                "type": "SNAPSHOT",
                                "stage": "DONE",
                                "primary": True,
                                "start_time_in_millis": 1393244155000,
                                "stop_time_in_millis": 1393244158000,
                                "index": {
                                    "size": {
                                        "total": "175.4mb",
                                        "total_in_bytes": 179063092,
                                        "recovered": "165.7mb",
                                        "recovered_in_bytes": 168891939,
                                    }
                                },
                            },
                        ]
                    }
                },
                # active recovery - one shard is not yet finished
                {
                    "index1": {
                        "shards": [
                            {
                                "id": 0,
                                "type": "SNAPSHOT",
                                "stage": "INDEX",
                                "primary": True,
                                "start_time_in_millis": 1393244159716,
                                "stop_time_in_millis": 0,
                                "index": {
                                    "size": {
                                        "total": "75.4mb",
                                        "total_in_bytes": 79063092,
                                        "recovered": "65.7mb",
                                        "recovered_in_bytes": 68891939,
                                    }
                                },
                            },
                            {
                                "id": 1,
                                "type": "SNAPSHOT",
                                "stage": "DONE",
                                "primary": True,
                                "start_time_in_millis": 1393244155000,
                                "stop_time_in_millis": 1393244158000,
                                "index": {
                                    "size": {
                                        "total": "175.4mb",
                                        "total_in_bytes": 179063092,
                                        "recovered": "165.7mb",
                                        "recovered_in_bytes": 168891939,
                                    }
                                },
                            },
                        ]
                    }
                },
                # completed
                {
                    "index1": {
                        "shards": [
                            {
                                "id": 0,
                                "type": "SNAPSHOT",
                                "stage": "DONE",
                                "primary": True,
                                "start_time_in_millis": 1393244159716,
                                "stop_time_in_millis": 1393244160000,
                                "index": {
                                    "size": {
                                        "total": "75.4mb",
                                        "total_in_bytes": 79063092,
                                        "recovered": "65.7mb",
                                        "recovered_in_bytes": 68891939,
                                    }
                                },
                            },
                            {
                                "id": 1,
                                "type": "SNAPSHOT",
                                "stage": "DONE",
                                "primary": True,
                                "start_time_in_millis": 1393244155000,
                                "stop_time_in_millis": 1393244158000,
                                "index": {
                                    "size": {
                                        "total": "175.4mb",
                                        "total_in_bytes": 179063092,
                                        "recovered": "165.7mb",
                                        "recovered_in_bytes": 168891939,
                                    }
                                },
                            },
                        ]
                    }
                },
            ]
        )

        r = runner.IndicesRecovery()

        result = await r(es, {"completion-recheck-wait-period": 0, "index": "index1"})

        # sum of both shards
        assert result == {
            "weight": 237783878,
            "unit": "byte",
            "success": True,
            # bytes recovered within these 5 seconds
            "throughput": 47556775.6,
            "start_time_millis": 1393244155000,
            "stop_time_millis": 1393244160000,
        }

        es.indices.recovery.assert_awaited_with(index="index1")
        # retries four times
        assert es.indices.recovery.await_count == 4


class TestShrinkIndex:
    @mock.patch("elasticsearch.Elasticsearch")
    # To avoid real sleeps in unit tests
    @mock.patch("asyncio.sleep")
    @pytest.mark.asyncio
    async def test_shrink_index_with_shrink_node(self, sleep, es):
        es.indices.get = mock.AsyncMock(return_value={"src": {}})
        # cluster health API
        es.cluster.health = mock.AsyncMock(return_value={"status": "green", "relocating_shards": 0})
        es.indices.put_settings = mock.AsyncMock()
        es.indices.shrink = mock.AsyncMock()

        r = runner.ShrinkIndex()
        params = {
            "source-index": "src",
            "target-index": "target",
            "target-body": {
                "settings": {
                    "index.number_of_replicas": 2,
                    "index.number_of_shards": 0,
                },
            },
            "shrink-node": "rally-node-0",
        }

        await r(es, params)

        es.indices.put_settings.assert_awaited_once_with(
            index="src",
            body={
                "settings": {
                    "index.routing.allocation.require._name": "rally-node-0",
                    "index.blocks.write": "true",
                },
            },
            preserve_existing=True,
        )

        es.cluster.health.assert_has_awaits(
            [
                mock.call(index="src", params={"wait_for_no_relocating_shards": "true"}),
                mock.call(index="target", params={"wait_for_no_relocating_shards": "true"}),
            ]
        )

        es.indices.shrink.assert_awaited_once_with(
            index="src",
            target="target",
            body={
                "settings": {
                    "index.number_of_replicas": 2,
                    "index.number_of_shards": 0,
                    "index.routing.allocation.require._name": None,
                    "index.blocks.write": None,
                }
            },
        )

    @mock.patch("elasticsearch.Elasticsearch")
    # To avoid real sleeps in unit tests
    @mock.patch("asyncio.sleep")
    @pytest.mark.asyncio
    async def test_shrink_index_derives_shrink_node(self, sleep, es):
        es.indices.get = mock.AsyncMock(return_value={"src": {}})
        # cluster health API
        es.cluster.health = mock.AsyncMock(return_value={"status": "green", "relocating_shards": 0})
        es.nodes.info = mock.AsyncMock(
            return_value={
                "_nodes": {"total": 3, "successful": 3, "failed": 0},
                "cluster_name": "elasticsearch",
                "nodes": {
                    "lsM0-tKnQqKEGVw-OZU5og": {"name": "node0", "roles": ["master", "data", "ingest"]},
                    "kxM0-tKnQqKEGVw-OZU5og": {"name": "node1", "roles": ["master"]},
                    "yyM0-tKnQqKEGVw-OZU5og": {"name": "node0", "roles": ["ingest"]},
                },
            }
        )
        es.indices.put_settings = mock.AsyncMock()
        es.indices.shrink = mock.AsyncMock()

        r = runner.ShrinkIndex()
        params = {
            "source-index": "src",
            "target-index": "target",
            "target-body": {"settings": {"index.number_of_replicas": 2, "index.number_of_shards": 0}},
        }

        await r(es, params)

        es.indices.put_settings.assert_awaited_once_with(
            index="src",
            body={
                "settings": {
                    # the only data node in the cluster was chosen
                    "index.routing.allocation.require._name": "node0",
                    "index.blocks.write": "true",
                }
            },
            preserve_existing=True,
        )

        es.cluster.health.assert_has_awaits(
            [
                mock.call(index="src", params={"wait_for_no_relocating_shards": "true"}),
                mock.call(index="target", params={"wait_for_no_relocating_shards": "true"}),
            ]
        )

        es.indices.shrink.assert_awaited_once_with(
            index="src",
            target="target",
            body={
                "settings": {
                    "index.number_of_replicas": 2,
                    "index.number_of_shards": 0,
                    "index.routing.allocation.require._name": None,
                    "index.blocks.write": None,
                }
            },
        )

    @mock.patch("elasticsearch.Elasticsearch")
    # To avoid real sleeps in unit tests
    @mock.patch("asyncio.sleep")
    @pytest.mark.asyncio
    async def test_shrink_index_pattern_with_shrink_node(self, sleep, es):
        es.indices.get = mock.AsyncMock(return_value={"src1": {}, "src2": {}, "src-2020": {}})
        # cluster health API
        es.cluster.health = mock.AsyncMock(return_value={"status": "green", "relocating_shards": 0})
        es.indices.put_settings = mock.AsyncMock()
        es.indices.shrink = mock.AsyncMock()

        r = runner.ShrinkIndex()
        params = {
            "source-index": "src*",
            "target-index": "target",
            "target-body": {"settings": {"index.number_of_replicas": 2, "index.number_of_shards": 0}},
            "shrink-node": "rally-node-0",
        }

        await r(es, params)

        es.indices.put_settings.assert_has_awaits(
            [
                mock.call(
                    index="src1",
                    body={"settings": {"index.routing.allocation.require._name": "rally-node-0", "index.blocks.write": "true"}},
                    preserve_existing=True,
                ),
                mock.call(
                    index="src2",
                    body={"settings": {"index.routing.allocation.require._name": "rally-node-0", "index.blocks.write": "true"}},
                    preserve_existing=True,
                ),
                mock.call(
                    index="src-2020",
                    body={"settings": {"index.routing.allocation.require._name": "rally-node-0", "index.blocks.write": "true"}},
                    preserve_existing=True,
                ),
            ]
        )

        es.cluster.health.assert_has_awaits(
            [
                mock.call(index="src1", params={"wait_for_no_relocating_shards": "true"}),
                mock.call(index="target1", params={"wait_for_no_relocating_shards": "true"}),
                mock.call(index="src2", params={"wait_for_no_relocating_shards": "true"}),
                mock.call(index="target2", params={"wait_for_no_relocating_shards": "true"}),
                mock.call(index="src-2020", params={"wait_for_no_relocating_shards": "true"}),
                mock.call(index="target-2020", params={"wait_for_no_relocating_shards": "true"}),
            ]
        )

        es.indices.shrink.assert_has_awaits(
            [
                mock.call(
                    index="src1",
                    target="target1",
                    body={
                        "settings": {
                            "index.number_of_replicas": 2,
                            "index.number_of_shards": 0,
                            "index.routing.allocation.require._name": None,
                            "index.blocks.write": None,
                        }
                    },
                ),
                mock.call(
                    index="src2",
                    target="target2",
                    body={
                        "settings": {
                            "index.number_of_replicas": 2,
                            "index.number_of_shards": 0,
                            "index.routing.allocation.require._name": None,
                            "index.blocks.write": None,
                        }
                    },
                ),
                mock.call(
                    index="src-2020",
                    target="target-2020",
                    body={
                        "settings": {
                            "index.number_of_replicas": 2,
                            "index.number_of_shards": 0,
                            "index.routing.allocation.require._name": None,
                            "index.blocks.write": None,
                        }
                    },
                ),
            ]
        )


class TestPutSettings:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_put_settings(self, es):
        es.cluster.put_settings = mock.AsyncMock()
        params = {"body": {"transient": {"indices.recovery.max_bytes_per_sec": "20mb"}}}

        r = runner.PutSettings()
        await r(es, params)

        es.cluster.put_settings.assert_awaited_once_with(body={"transient": {"indices.recovery.max_bytes_per_sec": "20mb"}})


class TestCreateTransform:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_transform(self, es):
        es.transform.put_transform = mock.AsyncMock()

        params = {
            "transform-id": "a-transform",
            "body": {
                "source": {"index": "source"},
                "pivot": {
                    "group_by": {"event_id": {"terms": {"field": "event_id"}}},
                    "aggregations": {"max_metric": {"max": {"field": "metric"}}},
                },
                "description": "an example transform",
                "dest": {"index": "dest"},
            },
            "defer-validation": random.choice([False, True]),
        }

        r = runner.CreateTransform()
        await r(es, params)

        es.transform.put_transform.assert_awaited_once_with(
            transform_id=params["transform-id"], body=params["body"], defer_validation=params["defer-validation"]
        )


class TestStartTransform:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_start_transform(self, es):
        es.transform.start_transform = mock.AsyncMock()

        transform_id = "a-transform"
        params = {"transform-id": transform_id, "timeout": "5s"}

        r = runner.StartTransform()
        await r(es, params)

        es.transform.start_transform.assert_awaited_once_with(transform_id=transform_id, timeout=params["timeout"])


class TestWaitForTransform:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_wait_for_transform(self, es):
        es.transform.stop_transform = mock.AsyncMock()
        transform_id = "a-transform"
        params = {
            "transform-id": transform_id,
            "force": random.choice([False, True]),
            "timeout": "5s",
            "wait-for-completion": random.choice([False, True]),
            "wait-for-checkpoint": random.choice([False, True]),
        }

        es.transform.get_transform_stats = mock.AsyncMock(
            return_value={
                "count": 1,
                "transforms": [
                    {
                        "id": "a-transform",
                        "state": "stopped",
                        "stats": {
                            "pages_processed": 1,
                            "documents_processed": 2,
                            "documents_indexed": 3,
                            "trigger_count": 4,
                            "index_time_in_ms": 5,
                            "index_total": 6,
                            "index_failures": 7,
                            "search_time_in_ms": 8,
                            "search_total": 9,
                            "search_failures": 10,
                            "processing_time_in_ms": 11,
                            "processing_total": 12,
                            "exponential_avg_checkpoint_duration_ms": 13.13,
                            "exponential_avg_documents_indexed": 14.14,
                            "exponential_avg_documents_processed": 15.15,
                        },
                        "checkpointing": {"last": {"checkpoint": 1, "timestamp_millis": 16}, "changes_last_detected_at": 16},
                    }
                ],
            }
        )

        r = runner.WaitForTransform()
        assert not r.completed
        assert r.percent_completed == 0.0

        result = await r(es, params)

        assert r.completed
        assert r.percent_completed == 1.0
        assert result.pop("throughput")
        assert result == {
            "weight": 2,
            "unit": "docs",
            "success": True,
            "transform-id": transform_id,
        }

        es.transform.stop_transform.assert_awaited_once_with(
            transform_id=transform_id,
            force=params["force"],
            timeout=params["timeout"],
            wait_for_completion=False,
            wait_for_checkpoint=params["wait-for-checkpoint"],
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_wait_for_transform_progress(self, es):
        es.transform.stop_transform = mock.AsyncMock()
        transform_id = "a-transform"
        params = {
            "transform-id": transform_id,
            "force": random.choice([False, True]),
            "timeout": "5s",
        }

        # return 4 times, simulating progress
        es.transform.get_transform_stats = mock.AsyncMock(
            side_effect=[
                {
                    "count": 1,
                    "transforms": [
                        {
                            "id": "a-transform",
                            "state": "indexing",
                            "stats": {
                                "pages_processed": 1,
                                "documents_processed": 10000,
                                "documents_indexed": 3,
                                "trigger_count": 4,
                                "index_time_in_ms": 200,
                                "index_total": 6,
                                "index_failures": 7,
                                "search_time_in_ms": 300,
                                "search_total": 9,
                                "search_failures": 10,
                                "processing_time_in_ms": 50,
                                "processing_total": 12,
                                "exponential_avg_checkpoint_duration_ms": 13.13,
                                "exponential_avg_documents_indexed": 14.14,
                                "exponential_avg_documents_processed": 15.15,
                            },
                            "checkpointing": {
                                "last": {},
                                "next": {"checkpoint": 1, "timestamp_millis": 16, "checkpoint_progress": {"percent_complete": 10.20}},
                                "changes_last_detected_at": 16,
                            },
                        }
                    ],
                },
                {
                    "count": 1,
                    "transforms": [
                        {
                            "id": "a-transform",
                            "state": "indexing",
                            "stats": {
                                "pages_processed": 2,
                                "documents_processed": 20000,
                                "documents_indexed": 3,
                                "trigger_count": 4,
                                "index_time_in_ms": 500,
                                "index_total": 6,
                                "index_failures": 7,
                                "search_time_in_ms": 1500,
                                "search_total": 9,
                                "search_failures": 10,
                                "processing_time_in_ms": 300,
                                "processing_total": 12,
                                "exponential_avg_checkpoint_duration_ms": 13.13,
                                "exponential_avg_documents_indexed": 14.14,
                                "exponential_avg_documents_processed": 15.15,
                            },
                            "checkpointing": {
                                "last": {},
                                "next": {"checkpoint": 1, "timestamp_millis": 16, "checkpoint_progress": {"percent_complete": 20.40}},
                                "changes_last_detected_at": 16,
                            },
                        }
                    ],
                },
                {
                    "count": 1,
                    "transforms": [
                        {
                            "id": "a-transform",
                            "state": "started",
                            "stats": {
                                "pages_processed": 1,
                                "documents_processed": 30000,
                                "documents_indexed": 3,
                                "trigger_count": 4,
                                "index_time_in_ms": 1000,
                                "index_total": 6,
                                "index_failures": 7,
                                "search_time_in_ms": 2000,
                                "search_total": 9,
                                "search_failures": 10,
                                "processing_time_in_ms": 600,
                                "processing_total": 12,
                                "exponential_avg_checkpoint_duration_ms": 13.13,
                                "exponential_avg_documents_indexed": 14.14,
                                "exponential_avg_documents_processed": 15.15,
                            },
                            "checkpointing": {
                                "last": {},
                                "next": {"checkpoint": 1, "timestamp_millis": 16, "checkpoint_progress": {"percent_complete": 30.60}},
                                "changes_last_detected_at": 16,
                            },
                        }
                    ],
                },
                {
                    "count": 1,
                    "transforms": [
                        {
                            "id": "a-transform",
                            "state": "stopped",
                            "stats": {
                                "pages_processed": 1,
                                "documents_processed": 60000,
                                "documents_indexed": 3,
                                "trigger_count": 4,
                                "index_time_in_ms": 1500,
                                "index_total": 6,
                                "index_failures": 7,
                                "search_time_in_ms": 3000,
                                "search_total": 9,
                                "search_failures": 10,
                                "processing_time_in_ms": 1000,
                                "processing_total": 12,
                                "exponential_avg_checkpoint_duration_ms": 13.13,
                                "exponential_avg_documents_indexed": 14.14,
                                "exponential_avg_documents_processed": 15.15,
                            },
                            "checkpointing": {"last": {"checkpoint": 1, "timestamp_millis": 16}, "changes_last_detected_at": 16},
                        }
                    ],
                },
            ]
        )

        r = runner.WaitForTransform()
        assert not r.completed
        assert r.percent_completed == 0.0

        total_calls = 0
        while not r.completed:
            result = await r(es, params)
            total_calls += 1
            if total_calls < 4:
                assert round(abs(r.percent_completed - (total_calls * 10.20) / 100.0), 7) == 0

        assert total_calls == 4
        assert r.completed
        assert r.percent_completed == 1.0
        assert result.pop("throughput")
        assert result == {
            "weight": 60_000,
            "unit": "docs",
            "success": True,
            "transform-id": "a-transform",
        }

        es.transform.stop_transform.assert_awaited_once_with(
            transform_id=transform_id, force=params["force"], timeout=params["timeout"], wait_for_completion=False, wait_for_checkpoint=True
        )


class TestDeleteTransform:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_transform(self, es):
        es.transform.delete_transform = mock.AsyncMock()

        transform_id = "a-transform"
        params = {"transform-id": transform_id, "force": random.choice([False, True])}

        r = runner.DeleteTransform()
        await r(es, params)

        es.transform.delete_transform.assert_awaited_once_with(transform_id=transform_id, force=params["force"], ignore=[404])


class TestTransformStatsRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_transform_stats_with_timeout_and_headers(self, es):
        es.transform.get_transform_stats = mock.AsyncMock(return_value={})
        transform_stats = runner.TransformStats()
        transform_id = "a-transform"
        result = await transform_stats(
            es,
            params={
                "transform-id": transform_id,
                "request-timeout": 3.0,
                "headers": {"header1": "value1"},
                "opaque-id": "test-id1",
            },
        )
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.transform.get_transform_stats.assert_awaited_once_with(
            transform_id=transform_id,
            headers={"header1": "value1"},
            opaque_id="test-id1",
            request_timeout=3.0,
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_transform_stats_with_failed_condition(self, es):
        transform_id = "a-transform"
        es.transform.get_transform_stats = mock.AsyncMock(
            return_value={
                "count": 3,
                "transforms": [
                    {
                        "id": transform_id,
                        "state": "started",
                        "stats": {},
                        "checkpointing": {
                            "last": {},
                            "operations_behind": 10000,
                        },
                    }
                ],
            }
        )

        transform_stats = runner.TransformStats()

        result = await transform_stats(
            es,
            params={
                "transform-id": transform_id,
                "condition": {
                    "path": "checkpointing.operations_behind",
                    "expected-value": None,
                },
            },
        )
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": False,
            "condition": {
                "path": "checkpointing.operations_behind",
                "actual-value": "10000",
                "expected-value": None,
            },
        }
        es.transform.get_transform_stats.assert_awaited_once_with(transform_id=transform_id)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_transform_stats_with_successful_condition(self, es):
        transform_id = "a-transform"
        es.transform.get_transform_stats = mock.AsyncMock(
            return_value={
                "count": 3,
                "transforms": [
                    {
                        "id": transform_id,
                        "state": "started",
                        "stats": {},
                        "checkpointing": {
                            "last": {},
                        },
                    }
                ],
            }
        )

        transform_stats = runner.TransformStats()

        result = await transform_stats(
            es,
            params={
                "transform-id": transform_id,
                "condition": {
                    "path": "checkpointing.operations_behind",
                    "expected-value": None,
                },
            },
        )
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "condition": {
                "path": "checkpointing.operations_behind",
                "actual-value": None,
                "expected-value": None,
            },
        }

        es.transform.get_transform_stats.assert_awaited_once_with(transform_id=transform_id)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_transform_stats_with_non_existing_path(self, es):
        transform_id = "a-transform"
        es.transform.get_transform_stats = mock.AsyncMock(
            return_value={
                "count": 3,
                "transforms": [
                    {
                        "id": transform_id,
                        "state": "started",
                        "stats": {},
                        "checkpointing": {
                            "last": {},
                        },
                    }
                ],
            }
        )

        transform_stats = runner.TransformStats()

        result = await transform_stats(
            es,
            params={
                "transform-id": transform_id,
                "condition": {
                    "path": "checkpointing.last.checkpoint",
                    "expected-value": 42,
                },
            },
        )
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": False,
            "condition": {
                "path": "checkpointing.last.checkpoint",
                "actual-value": None,
                "expected-value": "42",
            },
        }

        es.transform.get_transform_stats.assert_awaited_once_with(transform_id=transform_id)


class TestCreateIlmPolicyRunner:
    params = {
        "policy-name": "my-ilm-policy",
        "request-params": {"master_timeout": "30s", "timeout": "30s"},
        "body": {
            "policy": {
                "phases": {"hot": {"min_age": "0ms", "actions": {"rollover": {"max_age": "30d"}, "set_priority": {"priority": 100}}}}
            }
        },
    }

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_ilm_policy_with_request_params(self, es):
        es.ilm.put_lifecycle = mock.AsyncMock(return_value={})
        create_ilm_policy = runner.CreateIlmPolicy()
        result = await create_ilm_policy(es, params=self.params)

        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.ilm.put_lifecycle.assert_awaited_once_with(
            name=self.params["policy-name"],
            policy=self.params["body"]["policy"],
            master_timeout=self.params["request-params"].get("master_timeout"),
            timeout=self.params["request-params"].get("timeout"),
            error_trace=None,
            filter_path=None,
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_create_ilm_policy_without_request_params(self, es):
        es.ilm.put_lifecycle = mock.AsyncMock(return_value={})
        create_ilm_policy = runner.CreateIlmPolicy()
        params = copy.deepcopy(self.params)
        del params["request-params"]
        result = await create_ilm_policy(es, params=params)
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.ilm.put_lifecycle.assert_awaited_once_with(
            name=params["policy-name"],
            policy=self.params["body"]["policy"],
            master_timeout=None,
            timeout=None,
            error_trace=None,
            filter_path=None,
        )

    @mock.patch("esrally.client.asynchronous.IlmClient")
    @pytest.mark.asyncio
    @typing.no_type_check
    async def test_RallyIlmClient_rewrites_kwargs(self, es_ilm):
        es = RallyAsyncElasticsearch(hosts=["http://localhost:9200"])
        es_ilm.put_lifecycle = mock.AsyncMock(return_value={})

        # simulating a custom runner that hasn't been refactored
        # to suit the new 'elasticsearch-py' 8.x kwarg only method signature
        await es.ilm.put_lifecycle("test-name", body=self.params["body"])

        es_ilm.put_lifecycle.assert_awaited_once_with(
            es.ilm,
            policy=self.params["body"]["policy"],
            name="test-name",
        )


class TestDeleteIlmPolicyRunner:
    params = {"policy-name": "my-ilm-policy", "request-params": {"master_timeout": "30s", "timeout": "30s"}}

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_ilm_policy_with_request_params(self, es):
        es.ilm.delete_lifecycle = mock.AsyncMock(return_value={})
        delete_ilm_policy = runner.DeleteIlmPolicy()
        result = await delete_ilm_policy(es, params=self.params)
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.ilm.delete_lifecycle.assert_awaited_once_with(
            name=self.params["policy-name"],
            master_timeout=self.params["request-params"].get("master_timeout"),
            timeout=self.params["request-params"].get("timeout"),
            error_trace=None,
            filter_path=None,
            ignore=[404],
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_ilm_policy_without_request_params(self, es):
        es.ilm.delete_lifecycle = mock.AsyncMock(return_value={})
        delete_ilm_policy = runner.DeleteIlmPolicy()
        params = copy.deepcopy(self.params)
        del params["request-params"]
        result = await delete_ilm_policy(es, params=params)
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
        }

        es.ilm.delete_lifecycle.assert_awaited_once_with(
            name=self.params["policy-name"],
            master_timeout=None,
            timeout=None,
            error_trace=None,
            filter_path=None,
            ignore=[404],
        )


class TestSqlRunner:
    default_response = {
        "columns": [{"name": "first_name", "type": "text"}],
        "rows": [
            ["Georgi"],
            ["Bezalel"],
        ],
        "cursor": "firstCursor",
    }

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_fetch_one_page(self, es):
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(self.default_response).encode()))

        sql_runner = runner.Sql()
        params = {
            "operation-type": "sql",
            "body": {
                "query": "SELECT first_name FROM emp",
                "fetch_size": 2,
                "page_timeout": "10s",
                "request_timeout": "20s",
            },
        }

        async with sql_runner:
            result = await sql_runner(es, params)

        assert result == {"success": True, "weight": 1, "unit": "ops"}

        es.perform_request.assert_awaited_once_with(method="POST", path="/_sql", body=params["body"])

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_fetch_all_pages(self, es):
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(self.default_response).encode()))

        sql_runner = runner.Sql()
        params = {"operation-type": "sql", "body": {"query": "SELECT first_name FROM emp"}, "pages": 3}

        async with sql_runner:
            result = await sql_runner(es, params)

        assert result == {"success": True, "weight": 3, "unit": "ops"}

        es.perform_request.assert_has_calls(
            [
                mock.call(method="POST", path="/_sql", body=params["body"]),
                mock.call(method="POST", path="/_sql", body={"cursor": self.default_response["cursor"]}),
                mock.call(method="POST", path="/_sql", body={"cursor": self.default_response["cursor"]}),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_failure_on_too_few_pages(self, es):
        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(json.dumps(self.default_response).encode()),
                io.BytesIO(json.dumps({"rows": [["John"]]}).encode()),
            ]
        )

        sql_runner = runner.Sql()
        params = {
            "operation-type": "sql",
            "body": {
                "query": "SELECT first_name FROM emp",
            },
            "pages": 3,
        }

        with pytest.raises(exceptions.DataError) as ctx:
            async with sql_runner:
                await sql_runner(es, params)

        assert ctx.value.message == "Result set has been exhausted before all pages have been fetched, 1 page(s) remaining."

        es.perform_request.assert_has_calls(
            [
                mock.call(method="POST", path="/_sql", body=params["body"]),
                mock.call(method="POST", path="/_sql", body={"cursor": self.default_response["cursor"]}),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_mandatory_body_param(self, es):
        sql_runner = runner.Sql()
        params = {
            "operation-type": "sql",
            "pages": 3,
        }

        with pytest.raises(exceptions.DataError) as exc:
            await sql_runner(es, params)
        assert exc.value.args[0] == (
            "Parameter source for operation 'sql' did not provide the mandatory parameter 'body'. "
            "Add it to your parameter source and try again."
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_mandatory_query_in_body_param(self, es):
        sql_runner = runner.Sql()
        params = {
            "operation-type": "sql",
            "body": {},
            "pages": 3,
        }

        with pytest.raises(exceptions.DataError) as exc:
            await sql_runner(es, params)
        assert exc.value.args[0] == (
            "Parameter source for operation 'sql' did not provide the mandatory parameter 'body.query'. "
            "Add it to your parameter source and try again."
        )


class TestDownsampleRunner:
    default_response = {}

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_index_downsample(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(self.default_response).encode()))

        sql_runner = runner.Downsample()
        params = {"operation-type": "downsample", "fixed-interval": "1d", "source-index": "source-index", "target-index": "target-index"}
        sampling_method = random.choice(["aggregate", "last_value", None])
        if sampling_method:
            params["sampling-method"] = sampling_method

        async with sql_runner:
            result = await sql_runner(es, params)

        assert result == {"success": True, "weight": 1, "unit": "ops"}

        expected_request_body = {"fixed_interval": params.get("fixed-interval")}
        if sampling_method:
            expected_request_body["sampling_method"] = sampling_method
        es.perform_request.assert_awaited_once_with(
            method="POST",
            path="/source-index/_downsample/target-index",
            body=expected_request_body,
            params={},
            headers={},
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_mandatory_fixed_interval_in_body_param(self, es):
        es.options.return_value = es
        sql_runner = runner.Downsample()
        params = {"operation-type": "downsample", "source-index": "source-index", "target-index": "target-index"}

        with pytest.raises(exceptions.DataError) as exc:
            await sql_runner(es, params)
        assert exc.value.args[0] == (
            "Parameter source for operation 'downsample' did not provide the mandatory parameter 'fixed-interval'. "
            "Add it to your parameter source and try again."
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_mandatory_source_index_in_body_param(self, es):
        es.options.return_value = es
        sql_runner = runner.Downsample()
        params = {"operation-type": "downsample", "fixed-interval": "1d", "target-index": "target-index"}

        with pytest.raises(exceptions.DataError) as exc:
            await sql_runner(es, params)
        assert exc.value.args[0] == (
            "Parameter source for operation 'downsample' did not provide the mandatory parameter 'source-index'. "
            "Add it to your parameter source and try again."
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_mandatory_target_index_in_body_param(self, es):
        es.options.return_value = es
        sql_runner = runner.Downsample()
        params = {"operation-type": "downsample", "fixed-interval": "1d", "source-index": "source-index"}

        with pytest.raises(exceptions.DataError) as exc:
            await sql_runner(es, params)
        assert exc.value.args[0] == (
            "Parameter source for operation 'downsample' did not provide the mandatory parameter 'target-index'. "
            "Add it to your parameter source and try again."
        )


class TestSubmitAsyncSearch:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_submit_async_search(self, es):
        es.async_search.submit = mock.AsyncMock(return_value={"id": "12345"})
        r = runner.SubmitAsyncSearch()
        params = {
            "name": "search-1",
            "body": {
                "query": {
                    "match_all": {},
                },
            },
            "index": "_all",
        }

        async with runner.CompositeContext():
            await r(es, params)
            # search id is registered in context
            assert runner.CompositeContext.get("search-1") == "12345"

        es.async_search.submit.assert_awaited_once_with(
            body={"query": {"match_all": {}}}, index="_all", params={"wait_for_completion_timeout": 0}
        )


class TestGetAsyncSearch:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_get_async_search(self, es):
        es.async_search.get = mock.AsyncMock(
            return_value={
                "is_running": False,
                "response": {
                    "took": 1122,
                    "timed_out": False,
                    "hits": {
                        "total": {
                            "value": 1520,
                            "relation": "eq",
                        },
                    },
                },
            }
        )
        r = runner.GetAsyncSearch()
        params = {"retrieve-results-for": "search-1"}

        async with runner.CompositeContext():
            runner.CompositeContext.put("search-1", "12345")
            response = await r(es, params)
            assert response == {
                "weight": 1,
                "unit": "ops",
                "success": True,
                "stats": {
                    "search-1": {
                        "hits": 1520,
                        "hits_relation": "eq",
                        "timed_out": False,
                        "took": 1122,
                    },
                },
            }

        es.async_search.get.assert_awaited_once_with(id="12345", params={})


class TestDeleteAsyncSearch:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_delete_async_search(self, es):
        es.async_search.delete = mock.AsyncMock(side_effect=[{}, {}])
        r = runner.DeleteAsyncSearch()
        params = {"delete-results-for": ["search-1", "search-2", "search-3"]}

        async with runner.CompositeContext():
            runner.CompositeContext.put("search-1", "12345")
            runner.CompositeContext.put("search-2", None)
            runner.CompositeContext.put("search-3", "6789")
            await r(es, params)

        es.async_search.delete.assert_has_awaits(
            [
                mock.call(id="12345"),
                mock.call(id="6789"),
            ]
        )


class TestOpenPointInTime:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_creates_point_in_time(self, es):
        pit_id = "0123456789abcdef"
        params = {"name": "open-pit-test", "index": "test-index"}

        es.open_point_in_time = mock.AsyncMock(return_value={"id": pit_id})

        r = runner.OpenPointInTime()
        async with runner.CompositeContext():
            await r(es, params)
            assert runner.CompositeContext.get("open-pit-test") == pit_id

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_can_only_be_run_in_composite(self, es):
        pit_id = "0123456789abcdef"
        params = {"name": "open-pit-test", "index": "test-index"}

        es.open_point_in_time = mock.AsyncMock(return_value={"id": pit_id})

        r = runner.OpenPointInTime()
        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await r(es, params)

        assert exc.value.args[0] == "This operation is only allowed inside a composite operation."


class TestClosePointInTime:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_closes_point_in_time(self, es):
        pit_id = "0123456789abcdef"
        params = {
            "name": "close-pit-test",
            "with-point-in-time-from": "open-pit-task1",
        }
        es.close_point_in_time = mock.AsyncMock()
        r = runner.ClosePointInTime()
        async with runner.CompositeContext():
            runner.CompositeContext.put("open-pit-task1", pit_id)
            await r(es, params)

        es.close_point_in_time.assert_awaited_once_with(body={"id": "0123456789abcdef"}, params={}, headers=None)


class TestQueryWithSearchAfterScroll:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_search_after_with_pit(self, es):
        es.options.return_value = es
        pit_op = "open-point-in-time1"
        pit_id = "0123456789abcdef"
        params = {
            "name": "search-with-pit",
            "index": "test-index",
            "operation-type": "paginated-search",
            "with-point-in-time-from": pit_op,
            "pages": "all",
            "results-per-page": 2,
            "body": {
                "sort": [
                    {"timestamp": "asc", "tie_breaker_id": "asc"},
                ],
                "query": {
                    "match_all": {},
                },
            },
        }

        page_1 = {
            "pit_id": "fedcba9876543210",
            "took": 10,
            "timed_out": False,
            "hits": {
                "total": {"value": 3, "relation": "eq"},
                "hits": [
                    {"_id": "1", "timestamp": 1609780186, "sort": [1609780186, "1"]},
                    {"_id": "2", "timestamp": 1609780186, "sort": [1609780186, "2"]},
                ],
            },
        }

        page_2 = {
            "pit_id": "fedcba9876543211",
            "took": 10,
            "timed_out": False,
            "hits": {
                "total": {"value": "3", "relation": "eq"},
                "hits": [
                    {"_id": "3", "timestamp": 1609780187, "sort": [1609780187, "3"]},
                ],
            },
        }

        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(json.dumps(page_1).encode()),
                io.BytesIO(json.dumps(page_2).encode()),
            ]
        )

        r = runner.Query()

        async with runner.CompositeContext():
            runner.CompositeContext.put(pit_op, pit_id)
            await r(es, params)
            # make sure pit_id is updated afterward
            assert runner.CompositeContext.get(pit_op) == "fedcba9876543211"

        es.perform_request.assert_has_awaits(
            [
                mock.call(
                    method="GET",
                    path="/_search",
                    params={},
                    body={
                        "query": {
                            "match_all": {},
                        },
                        "sort": [
                            {
                                "timestamp": "asc",
                                "tie_breaker_id": "asc",
                            }
                        ],
                        "size": 2,
                        "pit": {
                            "id": "0123456789abcdef",
                            "keep_alive": "1m",
                        },
                    },
                    headers=None,
                ),
                mock.call(
                    method="GET",
                    path="/_search",
                    params={},
                    body={
                        "query": {
                            "match_all": {},
                        },
                        "sort": [
                            {
                                "timestamp": "asc",
                                "tie_breaker_id": "asc",
                            }
                        ],
                        "size": 2,
                        "pit": {
                            "id": "fedcba9876543210",
                            "keep_alive": "1m",
                        },
                        "search_after": [1609780186, "2"],
                    },
                    headers=None,
                ),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_search_after_without_pit(self, es):
        es.options.return_value = es
        params = {
            "name": "search-with-pit",
            "operation-type": "paginated-search",
            "index": "test-index-1",
            "pages": "all",
            "results-per-page": 2,
            "body": {
                "sort": [{"timestamp": "asc", "tie_breaker_id": "asc"}],
                "query": {
                    "match_all": {},
                },
            },
        }
        page_1 = {
            "took": 10,
            "timed_out": False,
            "hits": {
                "total": {
                    "value": 3,
                    "relation": "eq",
                },
                "hits": [
                    {"_id": "1", "timestamp": 1609780186, "sort": [1609780186, "1"]},
                    {"_id": "2", "timestamp": 1609780186, "sort": [1609780186, "2"]},
                ],
            },
        }

        page_2 = {
            "took": 10,
            "timed_out": False,
            "hits": {
                "total": {
                    "value": 3,
                    "relation": "eq",
                },
                "hits": [
                    {"_id": "3", "timestamp": 1609780187, "sort": [1609780187, "3"]},
                ],
            },
        }

        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(json.dumps(page_1).encode()),
                io.BytesIO(json.dumps(page_2).encode()),
            ]
        )
        r = runner.Query()
        await r(es, params)

        es.perform_request.assert_has_awaits(
            [
                mock.call(
                    method="GET",
                    path="/test-index-1/_search",
                    params={},
                    body={
                        "query": {
                            "match_all": {},
                        },
                        "sort": [
                            {"timestamp": "asc", "tie_breaker_id": "asc"},
                        ],
                        "size": 2,
                    },
                    headers=None,
                ),
                mock.call(
                    method="GET",
                    path="/test-index-1/_search",
                    params={},
                    body={
                        "query": {
                            "match_all": {},
                        },
                        "sort": [
                            {"timestamp": "asc", "tie_breaker_id": "asc"},
                        ],
                        "size": 2,
                        "search_after": [1609780186, "2"],
                    },
                    headers=None,
                ),
            ]
        )


class TestSearchAfterExtractor:
    response_text = """
        {
            "pit_id": "fedcba9876543210",
            "took": 10,
            "timed_out": false,
            "hits": {
                "total": 2,
                "hits": [
                    {
                        "_id": "1",
                         "timestamp": 1609780186,
                         "sort": [1609780186, "1"]
                    },
                    {
                        "_id": "2",
                         "timestamp": 1609780186,
                         "sort": [1609780186, "2"]
                    }
                ]
            }
        }"""
    response = io.BytesIO(response_text.encode())

    def test_extract_all_properties(self):
        target = runner.SearchAfterExtractor()
        props, last_sort = target(response=self.response, get_point_in_time=True, hits_total=None)
        expected_props = {"hits.total.relation": "eq", "hits.total.value": 2, "pit_id": "fedcba9876543210", "timed_out": False, "took": 10}
        expected_sort_value = [1609780186, "2"]
        assert props == expected_props
        assert last_sort == expected_sort_value

    def test_extract_ignore_point_in_time(self):
        target = runner.SearchAfterExtractor()
        props, last_sort = target(response=self.response, get_point_in_time=False, hits_total=None)
        expected_props = {"hits.total.relation": "eq", "hits.total.value": 2, "timed_out": False, "took": 10}
        expected_sort_value = [1609780186, "2"]
        assert props == expected_props
        assert last_sort == expected_sort_value

    def test_extract_uses_provided_hits_total(self):
        target = runner.SearchAfterExtractor()
        # we use an incorrect hits_total just to prove we didn't extract it from the response
        props, last_sort = target(response=self.response, get_point_in_time=False, hits_total=10)
        expected_props = {"hits.total.relation": "eq", "hits.total.value": 10, "timed_out": False, "took": 10}
        expected_sort_value = [1609780186, "2"]
        assert props == expected_props
        assert last_sort == expected_sort_value

    def test_extract_missing_required_point_in_time(self):
        response_copy = json.loads(self.response_text)
        del response_copy["pit_id"]
        response_copy_bytesio = io.BytesIO(json.dumps(response_copy).encode())
        target = runner.SearchAfterExtractor()
        with pytest.raises(exceptions.RallyAssertionError) as exc:
            target(response=response_copy_bytesio, get_point_in_time=True, hits_total=None)
        assert exc.value.args[0] == "Paginated query failure: pit_id was expected but not found in the response."

    def test_extract_missing_ignored_point_in_time(self):
        response_copy = json.loads(self.response_text)
        del response_copy["pit_id"]
        response_copy_bytesio = io.BytesIO(json.dumps(response_copy).encode())
        target = runner.SearchAfterExtractor()
        props, last_sort = target(response=response_copy_bytesio, get_point_in_time=False, hits_total=None)
        expected_props = {"hits.total.relation": "eq", "hits.total.value": 2, "timed_out": False, "took": 10}
        expected_sort_value = [1609780186, "2"]
        assert props == expected_props
        assert last_sort == expected_sort_value


class TestCompositeAgg:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_composite_agg_without_pit(self, es):
        es.options.return_value = es
        params = {
            "name": "composite-agg-without-pit",
            "operation-type": "composite-agg",
            "index": "test-index-1",
            "pages": "all",
            "results-per-page": 2,
            "body": {
                "aggs": {
                    "vendor_filter": {
                        "filter": {"term": {"vendor": "vendorX"}},
                        "aggs": {
                            "vendor_payment": {
                                "composite": {
                                    "sources": [
                                        {"vendor_id": {"terms": {"field": "vendor_id"}}},
                                        {"payment_type": {"terms": {"field": "payment_type"}}},
                                    ]
                                }
                            }
                        },
                    }
                }
            },
        }
        page_1 = {
            "took": 10,
            "timed_out": False,
            "hits": {
                "total": {"value": 3, "relation": "eq"},
                "hits": [],
            },
            "aggregations": {
                "vendor_filter": {
                    "doc_count": 9835454,
                    "vendor_payment": {
                        "after_key": {"vendor_id": "2", "payment_type": "5"},
                        "buckets": [
                            {"key": {"vendor_id": "2", "payment_type": "1"}, "doc_count": 135454},
                            {"key": {"vendor_id": "2", "payment_type": "2"}, "doc_count": 137223},
                        ],
                    },
                }
            },
        }

        page_2 = {
            "took": 10,
            "timed_out": False,
            "hits": {
                "total": {"value": 3, "relation": "eq"},
                "hits": [],
            },
            "aggregations": {
                "vendor_filter": {
                    "doc_count": 9835454,
                    "vendor_payment": {"buckets": [{"key": {"vendor_id": "3", "payment_type": "1"}, "doc_count": 135434}]},
                }
            },
        }

        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(json.dumps(page_1).encode()),
                io.BytesIO(json.dumps(page_2).encode()),
            ]
        )
        r = runner.Query()
        await r(es, params)

        es.perform_request.assert_has_awaits(
            [
                mock.call(
                    method="GET",
                    path="/test-index-1/_search",
                    params={},
                    body={
                        "aggs": {
                            "vendor_filter": {
                                "filter": {"term": {"vendor": "vendorX"}},
                                "aggs": {
                                    "vendor_payment": {
                                        "composite": {
                                            "sources": [
                                                {"vendor_id": {"terms": {"field": "vendor_id"}}},
                                                {"payment_type": {"terms": {"field": "payment_type"}}},
                                            ],
                                            "size": 2,
                                        }
                                    }
                                },
                            },
                        },
                    },
                    headers=None,
                ),
                mock.call(
                    method="GET",
                    path="/test-index-1/_search",
                    params={},
                    body={
                        "aggs": {
                            "vendor_filter": {
                                "filter": {"term": {"vendor": "vendorX"}},
                                "aggs": {
                                    "vendor_payment": {
                                        "composite": {
                                            "sources": [
                                                {"vendor_id": {"terms": {"field": "vendor_id"}}},
                                                {"payment_type": {"terms": {"field": "payment_type"}}},
                                            ],
                                            "size": 2,
                                            "after": {"vendor_id": "2", "payment_type": "5"},
                                        }
                                    }
                                },
                            },
                        },
                    },
                    headers=None,
                ),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_composite_agg_with_pit(self, es):
        es.options.return_value = es
        pit_op = "open-point-in-time1"
        pit_id = "0123456789abcdef"
        params = {
            "name": "composite-agg-with-pit",
            "index": "test-index",
            "operation-type": "composite-agg",
            "with-point-in-time-from": pit_op,
            "pages": "all",
            "results-per-page": 2,
            "body": {
                "aggs": {
                    "vendor_filter": {
                        "filter": {"term": {"vendor": "vendorX"}},
                        "aggs": {
                            "vendor_payment": {
                                "composite": {
                                    "sources": [
                                        {"vendor_id": {"terms": {"field": "vendor_id"}}},
                                        {"payment_type": {"terms": {"field": "payment_type"}}},
                                    ]
                                }
                            }
                        },
                    },
                }
            },
        }

        page_1 = {
            "pit_id": "fedcba9876543210",
            "took": 10,
            "timed_out": False,
            "hits": {
                "total": {"value": 3, "relation": "eq"},
                "hits": [],
            },
            "aggregations": {
                "vendor_filter": {
                    "doc_count": 9835454,
                    "vendor_payment": {
                        "after_key": {"vendor_id": "2", "payment_type": "5"},
                        "buckets": [
                            {"key": {"vendor_id": "2", "payment_type": "1"}, "doc_count": 135454},
                            {"key": {"vendor_id": "2", "payment_type": "2"}, "doc_count": 137223},
                        ],
                    },
                }
            },
        }

        page_2 = {
            "pit_id": "fedcba9876543210",
            "took": 10,
            "timed_out": False,
            "hits": {
                "total": {"value": 3, "relation": "eq"},
                "hits": [],
            },
            "aggregations": {
                "vendor_filter": {
                    "doc_count": 9835454,
                    "vendor_payment": {"buckets": [{"key": {"vendor_id": "3", "payment_type": "1"}, "doc_count": 135434}]},
                }
            },
        }

        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(json.dumps(page_1).encode()),
                io.BytesIO(json.dumps(page_2).encode()),
            ]
        )

        r = runner.Query()

        async with runner.CompositeContext():
            runner.CompositeContext.put(pit_op, pit_id)
            await r(es, params)
            # make sure pit_id is updated afterward
            assert runner.CompositeContext.get(pit_op) == "fedcba9876543210"

        es.perform_request.assert_has_awaits(
            [
                mock.call(
                    method="GET",
                    path="/_search",
                    params={},
                    body={
                        "aggs": {
                            "vendor_filter": {
                                "filter": {"term": {"vendor": "vendorX"}},
                                "aggs": {
                                    "vendor_payment": {
                                        "composite": {
                                            "sources": [
                                                {"vendor_id": {"terms": {"field": "vendor_id"}}},
                                                {"payment_type": {"terms": {"field": "payment_type"}}},
                                            ],
                                            "size": 2,
                                        }
                                    }
                                },
                            },
                        },
                        "pit": {
                            "id": "0123456789abcdef",
                            "keep_alive": "1m",
                        },
                    },
                    headers=None,
                ),
                mock.call(
                    method="GET",
                    path="/_search",
                    params={},
                    body={
                        "aggs": {
                            "vendor_filter": {
                                "filter": {"term": {"vendor": "vendorX"}},
                                "aggs": {
                                    "vendor_payment": {
                                        "composite": {
                                            "after": {"vendor_id": "2", "payment_type": "5"},
                                            "sources": [
                                                {"vendor_id": {"terms": {"field": "vendor_id"}}},
                                                {"payment_type": {"terms": {"field": "payment_type"}}},
                                            ],
                                            "size": 2,
                                        }
                                    }
                                },
                            },
                        },
                        "pit": {
                            "id": "fedcba9876543210",
                            "keep_alive": "1m",
                        },
                    },
                    headers=None,
                ),
            ]
        )


class TestCompositeAggExtractor:
    response_text = """
        {
            "pit_id": "fedcba9876543210",
            "took": 132,
            "timed_out": false,
            "_shards": {
                "total": 1,
                "successful": 1,
                "skipped": 0,
                "failed": 0
            },
            "hits": {
                "total": {
                    "value": 10000,
                    "relation": "gte"
                },
                "max_score": null,
                "hits": []
            },
            "aggregations": {
                "vendor_filter": {
                    "doc_count": 9835454,
                    "vendor_payment": {
                        "after_key": {
                            "vendor_id": "1",
                            "payment_type": "5"
                        },
                        "buckets": [
                            {
                            "key": {
                                "vendor_id": "2",
                                "payment_type": "1"
                            },
                            "doc_count": 135454
                            },
                            {
                            "key": {
                                "vendor_id": "2",
                                "payment_type": "2"
                            },
                            "doc_count": 137223
                            },
                            {
                            "key": {
                                "vendor_id": "2",
                                "payment_type": "3"
                            },
                            "doc_count": 191
                            }
                        ]
                    }
                }
            }
        }"""
    response = io.BytesIO(response_text.encode())

    def test_extract_all_properties(self):
        target = runner.CompositeAggExtractor()
        props = target(
            response=self.response, get_point_in_time=True, path_to_composite_agg=["vendor_filter", "vendor_payment"], hits_total=None
        )
        expected_props = {
            "hits.total.relation": "gte",
            "hits.total.value": 10000,
            "pit_id": "fedcba9876543210",
            "timed_out": False,
            "took": 132,
            "after_key": {"vendor_id": "1", "payment_type": "5"},
        }
        assert props == expected_props

    def test_extract_ignore_point_in_time(self):
        target = runner.CompositeAggExtractor()
        props = target(
            response=self.response, get_point_in_time=False, path_to_composite_agg=["vendor_filter", "vendor_payment"], hits_total=None
        )
        expected_props = {
            "hits.total.relation": "gte",
            "hits.total.value": 10000,
            "timed_out": False,
            "took": 132,
            "after_key": {"vendor_id": "1", "payment_type": "5"},
        }
        assert props == expected_props

    def test_extract_uses_provided_hits_total(self):
        target = runner.CompositeAggExtractor()
        # we use an incorrect hits_total just to prove we didn't extract it from the response
        props = target(
            response=self.response, get_point_in_time=False, path_to_composite_agg=["vendor_filter", "vendor_payment"], hits_total=10
        )
        expected_props = {
            "hits.total.relation": "eq",
            "hits.total.value": 10,
            "timed_out": False,
            "took": 132,
            "after_key": {"vendor_id": "1", "payment_type": "5"},
        }
        assert props == expected_props

    def test_extract_missing_required_point_in_time(self):
        response_copy = json.loads(self.response_text)
        del response_copy["pit_id"]
        response_copy_bytesio = io.BytesIO(json.dumps(response_copy).encode())
        target = runner.CompositeAggExtractor()
        with pytest.raises(exceptions.RallyAssertionError) as exc:
            target(
                response=response_copy_bytesio,
                get_point_in_time=True,
                path_to_composite_agg=["vendor_filter", "vendor_payment"],
                hits_total=None,
            )
        assert exc.value.args[0] == "Paginated query failure: pit_id was expected but not found in the response."

    def test_extract_missing_ignored_point_in_time(self):
        response_copy = json.loads(self.response_text)
        del response_copy["pit_id"]
        response_copy_bytesio = io.BytesIO(json.dumps(response_copy).encode())
        target = runner.CompositeAggExtractor()
        props = target(
            response=response_copy_bytesio,
            get_point_in_time=False,
            path_to_composite_agg=["vendor_filter", "vendor_payment"],
            hits_total=None,
        )
        expected_props = {
            "hits.total.relation": "gte",
            "hits.total.value": 10000,
            "timed_out": False,
            "took": 132,
            "after_key": {"vendor_id": "1", "payment_type": "5"},
        }
        assert props == expected_props

    def test_no_after_key_found(self):
        target = runner.CompositeAggExtractor()
        props = target(response=self.response, get_point_in_time=True, path_to_composite_agg=["foo"], hits_total=None)
        expected_props = {
            "hits.total.relation": "gte",
            "hits.total.value": 10000,
            "pit_id": "fedcba9876543210",
            "timed_out": False,
            "took": 132,
            "after_key": None,
        }
        assert props == expected_props


class TestCompositeContext:
    def test_cannot_be_used_outside_of_composite(self):
        with pytest.raises(exceptions.RallyAssertionError) as exc:
            runner.CompositeContext.put("test", 1)

        assert exc.value.args[0] == "This operation is only allowed inside a composite operation."

    @pytest.mark.asyncio
    async def test_put_get_and_remove(self):
        async with runner.CompositeContext():
            runner.CompositeContext.put("test", 1)
            runner.CompositeContext.put("don't clear this key", 1)
            assert runner.CompositeContext.get("test") == 1
            runner.CompositeContext.remove("test")

        # context is cleared properly
        async with runner.CompositeContext():
            with pytest.raises(KeyError) as exc:
                runner.CompositeContext.get("don't clear this key")
            assert exc.value.args[0] == "Unknown property [don't clear this key]. Currently recognized properties are []."

    @pytest.mark.asyncio
    async def test_fails_to_read_unknown_key(self):
        async with runner.CompositeContext():
            with pytest.raises(KeyError) as exc:
                runner.CompositeContext.put("test", 1)
                runner.CompositeContext.get("unknown")
            assert exc.value.args[0] == "Unknown property [unknown]. Currently recognized properties are [test]."

    @pytest.mark.asyncio
    async def test_fails_to_remove_unknown_key(self):
        async with runner.CompositeContext():
            with pytest.raises(KeyError) as exc:
                runner.CompositeContext.put("test", 1)
                runner.CompositeContext.remove("unknown")
            assert exc.value.args[0] == "Unknown property [unknown]. Currently recognized properties are [test]."


class TestComposite:
    class CounterRunner:
        def __init__(self):
            self.max_value = 0
            self.current = 0

        async def __aenter__(self):
            self.current += 1
            return self

        async def __call__(self, es, params):
            self.max_value = max(self.max_value, self.current)
            # wait for a short moment to ensure overlap
            await asyncio.sleep(0.1)

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            self.current -= 1
            return False

    class CallRecorderRunner:
        def __init__(self):
            self.calls = []
            self.received = []

        async def __call__(self, es, params):
            self.calls.append(params["name"])
            self.received.append(params)
            # wait for a short moment to ensure overlap
            await asyncio.sleep(0.1)

    def setup_method(self, method):
        runner.register_default_runners()
        self.counter_runner = self.CounterRunner()
        self.call_recorder_runner = self.CallRecorderRunner()
        runner.register_runner("counter", self.counter_runner, async_runner=True)
        runner.register_runner("call-recorder", self.call_recorder_runner, async_runner=True)
        runner.enable_assertions(True)

    def teardown_method(self, method):
        runner.enable_assertions(False)
        runner.remove_runner("counter")
        runner.remove_runner("call-recorder")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_execute_multiple_streams(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(
            side_effect=[
                # raw-request
                None,
                # search
                io.BytesIO(
                    json.dumps(
                        {
                            "hits": {
                                "total": {
                                    "value": 10,
                                    "relation": "eq",
                                },
                            },
                        },
                    ).encode()
                ),
            ]
        )

        params = {
            "max-connections": 4,
            "requests": [
                {
                    "stream": [
                        {
                            "operation-type": "raw-request",
                            "path": "/",
                            "body": {},
                        },
                        {
                            "operation-type": "search",
                            "index": "test",
                            "detailed-results": True,
                            "assertions": [
                                {
                                    "property": "hits",
                                    "condition": ">",
                                    "value": 0,
                                }
                            ],
                            "body": {
                                "query": {
                                    "match_all": {},
                                }
                            },
                        },
                    ]
                },
                {
                    "stream": [
                        {
                            "operation-type": "sleep",
                            "duration": 0.1,
                        }
                    ]
                },
            ],
        }

        r = runner.Composite()
        await r(es, params)

        es.perform_request.assert_has_awaits(
            [
                mock.call(method="GET", path="/", headers=None, body={}, params={}),
                mock.call(method="GET", path="/test/_search", params={}, body={"query": {"match_all": {}}}, headers=None),
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_propagates_violated_assertions(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(
            side_effect=[
                # search
                io.BytesIO(
                    json.dumps(
                        {
                            "hits": {
                                "total": {
                                    "value": 0,
                                    "relation": "eq",
                                },
                            }
                        }
                    ).encode()
                )
            ]
        )

        params = {
            "max-connections": 4,
            "requests": [
                {
                    "stream": [
                        {
                            "operation-type": "search",
                            "index": "test",
                            "detailed-results": True,
                            "assertions": [
                                {
                                    "property": "hits",
                                    "condition": ">",
                                    "value": 0,
                                }
                            ],
                            "body": {
                                "query": {
                                    "match_all": {},
                                }
                            },
                        }
                    ]
                }
            ],
        }

        r = runner.Composite()
        with pytest.raises(exceptions.RallyTaskAssertionError, match=r"Expected \[hits\] to be > \[0\] but was \[0\]."):
            await r(es, params)

        es.perform_request.assert_has_awaits(
            [
                mock.call(
                    method="GET",
                    path="/test/_search",
                    params={},
                    body={
                        "query": {
                            "match_all": {},
                        }
                    },
                    headers=None,
                )
            ]
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_executes_tasks_in_specified_order(self, es):
        es.perform_request = mock.AsyncMock()

        params = {
            "requests": [
                {
                    "name": "initial-call",
                    "operation-type": "call-recorder",
                },
                {
                    "stream": [
                        {
                            "name": "stream-a",
                            "operation-type": "call-recorder",
                        }
                    ]
                },
                {
                    "stream": [
                        {
                            "name": "stream-b",
                            "operation-type": "call-recorder",
                        }
                    ]
                },
                {
                    "name": "call-after-stream-ab",
                    "operation-type": "call-recorder",
                },
                {
                    "stream": [
                        {
                            "name": "stream-c",
                            "operation-type": "call-recorder",
                        }
                    ]
                },
                {
                    "stream": [
                        {
                            "name": "stream-d",
                            "operation-type": "call-recorder",
                        }
                    ]
                },
                {
                    "name": "call-after-stream-cd",
                    "operation-type": "call-recorder",
                },
            ]
        }

        r = runner.Composite()
        r.supported_op_types = ["call-recorder"]
        await r(es, params)

        assert self.call_recorder_runner.calls == [
            "initial-call",
            # stream-a and stream-b are concurrent
            "stream-a",
            "stream-b",
            "call-after-stream-ab",
            # stream-c and stream-d are concurrent
            "stream-c",
            "stream-d",
            "call-after-stream-cd",
        ]

    @pytest.mark.asyncio
    async def test_adds_request_timings(self):
        # We only need the request context holder functionality but not any calls to Elasticsearch.
        # Therefore we can use the the request context holder as a substitute and get proper timing info.
        es = client.RequestContextHolder()

        timestamps = {
            "initial-call": (10.0, 10.1),
            "stream-a": (10.1, 10.3),
            "stream-b": (10.1, 10.2),
        }

        async def sleep_with_timestamps(self, es, params):
            start, end = timestamps[params["name"]]
            es.update_request_start(start)
            # Let concurrent streams overlap without depending on elapsed wall-clock time.
            await asyncio.sleep(0)
            es.update_request_end(end)

        params = {
            "requests": [
                {
                    "name": "initial-call",
                    "operation-type": "sleep",
                    "duration": 0.1,
                },
                {
                    "stream": [
                        {
                            "name": "stream-a",
                            "operation-type": "sleep",
                            "duration": 0.2,
                        }
                    ]
                },
                {
                    "stream": [
                        {
                            "name": "stream-b",
                            "operation-type": "sleep",
                            "duration": 0.1,
                        }
                    ]
                },
            ]
        }

        r = runner.Composite()
        with mock.patch.object(runner.Sleep, "__call__", new=sleep_with_timestamps):
            response = await r(es, params)

        assert response["weight"] == 1
        assert response["unit"] == "ops"
        timings = response["dependent_timing"]
        assert len(timings) == 3
        assert timings[0]["dependent_timing"]["operation"] == "initial-call"
        assert timings[0]["dependent_timing"]["service_time"] == pytest.approx(0.1)

        assert timings[1]["dependent_timing"]["operation"] == "stream-a"
        assert timings[1]["dependent_timing"]["service_time"] == pytest.approx(0.2)

        assert timings[2]["dependent_timing"]["operation"] == "stream-b"
        assert timings[2]["dependent_timing"]["service_time"] == pytest.approx(0.1)

        # common properties
        for timing in timings:
            assert timing["dependent_timing"]["operation-type"] == "sleep"
            assert "absolute_time" in timing["dependent_timing"]
            start, end = timestamps[timing["dependent_timing"]["operation"]]
            assert timing["dependent_timing"]["request_start"] == start
            assert timing["dependent_timing"]["request_end"] == end
            assert timing["dependent_timing"]["request_end"] > timing["dependent_timing"]["request_start"]

    @pytest.mark.asyncio
    async def test_executes_nested_composite_with_shared_context(self):
        class FixedRequestContext:
            def __enter__(self):
                self.request_start = 1.0
                self.request_end = 1.1
                return self

            def __exit__(self, exc_type, exc_val, exc_tb):
                return False

        es = mock.Mock()
        es.new_request_context = mock.Mock(side_effect=FixedRequestContext)
        es.open_point_in_time = mock.AsyncMock(return_value={"id": "pit-id"})
        es.close_point_in_time = mock.AsyncMock()

        params = {
            "requests": [
                {
                    "name": "parent-pit",
                    "operation-type": "open-point-in-time",
                    "index": "test-index",
                },
                {
                    "operation-type": "composite",
                    "requests": [
                        {
                            "operation-type": "close-point-in-time",
                            "with-point-in-time-from": "parent-pit",
                        }
                    ],
                },
            ]
        }

        r = runner.Composite()
        response = await r(es, params)

        assert len(response["dependent_timing"]) == 2
        assert response["dependent_timing"][0]["dependent_timing"]["operation-type"] == "open-point-in-time"
        nested_response = response["dependent_timing"][1]["dependent_timing"]
        assert len(nested_response) == 1
        assert nested_response[0]["dependent_timing"]["operation-type"] == "close-point-in-time"
        es.open_point_in_time.assert_awaited_once_with(index="test-index", params=None, keep_alive="1m")
        es.close_point_in_time.assert_awaited_once_with(body={"id": "pit-id"}, params={}, headers=None)

    @pytest.mark.asyncio
    async def test_parallel_streams_dependent_timing_equals_longest_stream(self):
        """Two streams each holding one search run concurrently: the effective total is max, not sum.

        Simulated timing (both searches start at the same wall-clock instant):
          search-1: request_start=0.0, request_end=0.1  → service_time=0.1
          search-2: request_start=0.0, request_end=0.3  → service_time=0.3

        Because they run concurrently the elapsed span is:
          max(request_end) - min(request_start) = 0.3 - 0.0 = 0.3 = max(service_times)
        NOT sum(service_times) = 0.4.
        """

        timing_values = [(0.0, 0.1), (0.0, 0.3)]
        call_count = [0]

        class SimulatedParallelContext:
            def __enter__(self):
                self.request_start, self.request_end = timing_values[call_count[0]]
                call_count[0] += 1
                return self

            def __exit__(self, exc_type, exc_val, exc_tb):
                return False

        search_response = io.BytesIO(json.dumps({"hits": {"total": {"value": 0, "relation": "eq"}, "hits": []}}).encode())
        es = mock.Mock()
        es.options.return_value = es
        es.new_request_context = mock.Mock(side_effect=SimulatedParallelContext)
        es.perform_request = mock.AsyncMock(return_value=search_response)

        params = {
            "requests": [
                {
                    "stream": [
                        {"operation-type": "search", "name": "search-1", "index": "test", "body": {"query": {"match_all": {}}}},
                    ]
                },
                {
                    "stream": [
                        {"operation-type": "search", "name": "search-2", "index": "test", "body": {"query": {"match_all": {}}}},
                    ]
                },
            ]
        }

        r = runner.Composite()
        response = await r(es, params)

        timings = response["dependent_timing"]
        assert len(timings) == 2
        assert {t["dependent_timing"]["operation"] for t in timings} == {"search-1", "search-2"}

        request_starts = [t["dependent_timing"]["request_start"] for t in timings]
        request_ends = [t["dependent_timing"]["request_end"] for t in timings]
        service_times = [t["dependent_timing"]["service_time"] for t in timings]

        # The span from first start to last end is the true parallel elapsed time.
        total_elapsed = max(request_ends) - min(request_starts)  # 0.3 - 0.0 = 0.3
        assert total_elapsed == pytest.approx(max(service_times))  # 0.3 == max(0.1, 0.3)
        assert total_elapsed != pytest.approx(sum(service_times))  # 0.3 != 0.4

    @pytest.mark.asyncio
    async def test_single_stream_sequential_searches_dependent_timing_equals_sum(self):
        """One stream holding two searches runs them sequentially: the effective total is the sum, not the max.

        Simulated timing (search-2 starts only after search-1 finishes):
          search-1: request_start=0.0, request_end=0.1  → service_time=0.1
          search-2: request_start=0.1, request_end=0.4  → service_time=0.3

        Because they run sequentially the elapsed span is:
          max(request_end) - min(request_start) = 0.4 - 0.0 = 0.4 = sum(service_times)
        NOT max(service_times) = 0.3.
        """

        timing_values = [(0.0, 0.1), (0.1, 0.4)]
        call_count = [0]

        class SimulatedSequentialContext:
            def __enter__(self):
                self.request_start, self.request_end = timing_values[call_count[0]]
                call_count[0] += 1
                return self

            def __exit__(self, exc_type, exc_val, exc_tb):
                return False

        search_response = io.BytesIO(json.dumps({"hits": {"total": {"value": 0, "relation": "eq"}, "hits": []}}).encode())
        es = mock.Mock()
        es.options.return_value = es
        es.new_request_context = mock.Mock(side_effect=SimulatedSequentialContext)
        es.perform_request = mock.AsyncMock(return_value=search_response)

        params = {
            "requests": [
                {
                    "stream": [
                        {"operation-type": "search", "name": "search-1", "index": "test", "body": {"query": {"match_all": {}}}},
                        {"operation-type": "search", "name": "search-2", "index": "test", "body": {"query": {"match_all": {}}}},
                    ]
                }
            ]
        }

        r = runner.Composite()
        response = await r(es, params)

        timings = response["dependent_timing"]
        assert len(timings) == 2
        # Sequential order is deterministic: search-1 runs first, search-2 second.
        assert timings[0]["dependent_timing"]["operation"] == "search-1"
        assert timings[1]["dependent_timing"]["operation"] == "search-2"

        request_starts = [t["dependent_timing"]["request_start"] for t in timings]
        request_ends = [t["dependent_timing"]["request_end"] for t in timings]
        service_times = [t["dependent_timing"]["service_time"] for t in timings]

        # The span from first start to last end is the true sequential elapsed time.
        total_elapsed = max(request_ends) - min(request_starts)  # 0.4 - 0.0 = 0.4
        assert total_elapsed == pytest.approx(sum(service_times))  # 0.4 == 0.1 + 0.3
        assert total_elapsed != pytest.approx(max(service_times))  # 0.4 != 0.3

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_limits_connections(self, es):
        params = {
            "max-connections": 2,
            "requests": [
                {
                    "stream": [
                        {
                            "operation-type": "counter",
                        }
                    ]
                },
                {
                    "stream": [
                        {
                            "operation-type": "counter",
                        }
                    ]
                },
                {
                    "stream": [
                        {
                            "operation-type": "counter",
                        }
                    ]
                },
            ],
        }

        r = runner.Composite()
        r.supported_op_types = ["counter"]
        await r(es, params)

        # composite runner should limit to two concurrent connections
        assert self.counter_runner.max_value == 2

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_nested_composite_reuses_parent_connection_limit(self, es):
        class FixedRequestContext:
            def __enter__(self):
                self.request_start = 1.0
                self.request_end = 1.1
                return self

            def __exit__(self, exc_type, exc_val, exc_tb):
                return False

        in_flight = 0
        max_in_flight = 0
        lock = asyncio.Lock()

        async def perform_request(*args, **kwargs):
            nonlocal in_flight, max_in_flight
            async with lock:
                in_flight += 1
                max_in_flight = max(max_in_flight, in_flight)
            await asyncio.sleep(0.1)
            async with lock:
                in_flight -= 1
            return io.BytesIO(json.dumps({"hits": {"total": {"value": 0, "relation": "eq"}, "hits": []}}).encode())

        es.options.return_value = es
        es.new_request_context = mock.Mock(side_effect=FixedRequestContext)
        es.perform_request = mock.AsyncMock(side_effect=perform_request)

        params = {
            "max-connections": 2,
            "requests": [
                {
                    "operation-type": "composite",
                    "requests": [
                        {"stream": [{"operation-type": "search", "index": "test", "body": {"query": {"match_all": {}}}}]},
                        {"stream": [{"operation-type": "search", "index": "test", "body": {"query": {"match_all": {}}}}]},
                        {"stream": [{"operation-type": "search", "index": "test", "body": {"query": {"match_all": {}}}}]},
                    ],
                }
            ],
        }

        r = runner.Composite()
        await r(es, params)

        assert max_in_flight == 2

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_rejects_invalid_stream(self, es):
        # params contains a "streams" property (plural) but it should be "stream" (singular)
        params = {
            "max-connections": 2,
            "requests": [{"stream": [{"operation-type": "counter"}]}, {"streams": [{"operation-type": "counter"}]}],
        }

        r = runner.Composite()
        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await r(es, params)

        assert exc.value.args[0] == "Requests structure must contain [stream] or [operation-type]."

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_rejects_unsupported_operations(self, es):
        params = {"requests": [{"stream": [{"operation-type": "bulk"}]}]}

        r = runner.Composite()
        with pytest.raises(exceptions.RallyAssertionError) as exc:
            await r(es, params)

        assert exc.value.args[0] == (
            "Unsupported operation-type [bulk]. Use one of [composite, open-point-in-time, close-point-in-time, "
            "search, paginated-search, composite-agg, raw-request, sleep, submit-async-search, get-async-search, "
            "delete-async-search, field-caps]."
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_rejects_reinstating_a_manifest_in_parallel_streams(self, es):
        params = {
            "requests": [{"stream": [{"name": "parallel", "operation-type": "call-recorder", "reinstate-blob-cache-manifest": "bench"}]}]
        }

        r = runner.Composite()
        r.supported_op_types = ["call-recorder"]
        with pytest.raises(
            exceptions.RallyAssertionError, match=r"\[reinstate-blob-cache-manifest\] is not supported in a parallel stream"
        ):
            await r(es, params)

        assert self.call_recorder_runner.calls == []

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_marks_clearing_the_blob_cache_in_parallel_streams(self, es):
        params = {
            "requests": [
                {"name": "alone", "operation-type": "call-recorder", "clear-blob-cache": True},
                {
                    "stream": [
                        {"name": "parallel", "operation-type": "call-recorder", "clear-blob-cache": True},
                        {"name": "plain", "operation-type": "call-recorder"},
                    ]
                },
            ]
        }

        r = runner.Composite()
        r.supported_op_types = ["call-recorder"]
        await r(es, params)

        received = {p["name"]: p for p in self.call_recorder_runner.received}
        assert received["parallel"][runner.PARALLEL_STREAM_PARAM] is True
        # only the requests that clear the cache in a parallel stream are marked, and the caller's own params are not changed
        assert runner.PARALLEL_STREAM_PARAM not in received["alone"]
        assert runner.PARALLEL_STREAM_PARAM not in received["plain"]
        assert runner.PARALLEL_STREAM_PARAM not in params["requests"][1]["stream"][0]

    @pytest.mark.parametrize("param, value", [("clear-blob-cache", True), ("reinstate-blob-cache-manifest", "bench")])
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_allows_untimed_calls_outside_of_parallel_streams(self, es, param, value):
        params = {
            "requests": [
                {"name": "first", "operation-type": "call-recorder", param: value},
                # the streams are done before the next request starts, so this one does not run at the same time as another one
                {"stream": [{"name": "parallel", "operation-type": "call-recorder"}]},
                {"name": "last", "operation-type": "call-recorder", param: value},
            ]
        }

        r = runner.Composite()
        r.supported_op_types = ["call-recorder"]
        await r(es, params)

        assert self.call_recorder_runner.calls == ["first", "parallel", "last"]


class TestRequestTiming:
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
            return self.current_request_start + 0.1

        def __exit__(self, exc_type, exc_val, exc_tb):
            return False

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_merges_timing_info(self, es):
        multi_cluster_client = {"default": es}
        es.new_request_context.return_value = self.StaticRequestTiming(task_start=2)

        delegate = mock.AsyncMock(return_value={"weight": 5, "unit": "ops", "success": True})
        params = {"name": "unit-test-operation", "operation-type": "test-op"}
        timer = runner.RequestTiming(delegate)

        response = await timer(multi_cluster_client, params)

        assert math.isclose(response["dependent_timing"].pop("service_time"), 0.1)
        assert response["dependent_timing"].pop("absolute_time") is not None
        assert response == {
            "weight": 5,
            "unit": "ops",
            "success": True,
            "dependent_timing": {
                "operation": "unit-test-operation",
                "operation-type": "test-op",
                "request_start": 7,
                "request_end": 7.1,
            },
        }

        delegate.assert_called_once_with(multi_cluster_client, params)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_creates_new_timing_info(self, es):
        multi_cluster_client = {"default": es}
        es.new_request_context.return_value = self.StaticRequestTiming(task_start=2)

        # a simple runner without a return value
        delegate = mock.AsyncMock()
        params = {"name": "unit-test-operation", "operation-type": "test-op"}
        timer = runner.RequestTiming(delegate)

        response = await timer(multi_cluster_client, params)

        assert math.isclose(response["dependent_timing"].pop("service_time"), 0.1)
        assert response["dependent_timing"].pop("absolute_time") is not None
        assert response == {
            # defaults added by the timing runner
            "weight": 1,
            "unit": "ops",
            "success": True,
            "dependent_timing": {
                "operation": "unit-test-operation",
                "operation-type": "test-op",
                "request_start": 7,
                "request_end": 7.1,
            },
        }

        delegate.assert_called_once_with(multi_cluster_client, params)


class TestRetry:
    @pytest.mark.asyncio
    async def test_is_transparent_on_success_when_no_retries(self):
        delegate = mock.AsyncMock()
        es = None
        params = {
            # no retries
        }
        retrier = runner.Retry(delegate)

        await retrier(es, params)

        delegate.assert_called_once_with(es, params)

    @pytest.mark.asyncio
    async def test_is_transparent_on_exception_when_no_retries(self):
        delegate = mock.AsyncMock(side_effect=elasticsearch.ConnectionError(message="no route to host"))
        es = None
        params = {
            # no retries
        }
        retrier = runner.Retry(delegate)

        with pytest.raises(elasticsearch.ConnectionError):
            await retrier(es, params)

        delegate.assert_called_once_with(es, params)

    @pytest.mark.asyncio
    async def test_is_transparent_on_application_error_when_no_retries(self):
        original_return_value = {"weight": 1, "unit": "ops", "success": False}

        delegate = mock.AsyncMock(return_value=original_return_value)
        es = None
        params = {
            # no retries
        }
        retrier = runner.Retry(delegate)

        result = await retrier(es, params)

        assert result == original_return_value
        delegate.assert_called_once_with(es, params)

    @pytest.mark.asyncio
    async def test_is_does_not_retry_on_success(self):
        delegate = mock.AsyncMock()
        es = None
        params = {"retries": 3, "retry-wait-period": 0.1, "retry-on-timeout": True, "retry-on-error": True}
        retrier = runner.Retry(delegate)

        await retrier(es, params)

        delegate.assert_called_once_with(es, params)

    @pytest.mark.asyncio
    async def test_retries_on_timeout_if_wanted_and_raises_if_no_recovery(self):
        delegate = mock.AsyncMock(
            side_effect=[
                elasticsearch.ConnectionError(message="no route to host"),
                elasticsearch.ConnectionError(message="no route to host"),
                elasticsearch.ConnectionError(message="no route to host"),
                elasticsearch.ConnectionError(message="no route to host"),
            ]
        )
        es = None
        params = {"retries": 3, "retry-wait-period": 0.01, "retry-on-timeout": True, "retry-on-error": True}
        retrier = runner.Retry(delegate)

        with pytest.raises(elasticsearch.ConnectionError):
            await retrier(es, params)

        delegate.assert_has_calls(
            [
                mock.call(es, params),
                mock.call(es, params),
                mock.call(es, params),
            ]
        )

    @pytest.mark.asyncio
    async def test_retries_on_timeout_if_wanted_and_returns_first_call(self):
        failed_return_value = {"weight": 1, "unit": "ops", "success": False}

        delegate = mock.AsyncMock(
            side_effect=[
                elasticsearch.ConnectionError(message="no route to host"),
                failed_return_value,
            ]
        )
        es = None
        params = {"retries": 3, "retry-wait-period": 0.01, "retry-on-timeout": True, "retry-on-error": False}
        retrier = runner.Retry(delegate)

        result = await retrier(es, params)
        assert result == failed_return_value

        delegate.assert_has_calls(
            [
                # has returned a connection error
                mock.call(es, params),
                # has returned normally
                mock.call(es, params),
            ]
        )

    @pytest.mark.asyncio
    async def test_retries_mixed_timeout_and_application_errors(self):
        connection_error = elasticsearch.ConnectionError(message="no route to host")
        failed_return_value = {"weight": 1, "unit": "ops", "success": False}
        success_return_value = {"weight": 1, "unit": "ops", "success": False}

        delegate = mock.AsyncMock(
            side_effect=[
                connection_error,
                failed_return_value,
                connection_error,
                connection_error,
                failed_return_value,
                success_return_value,
            ]
        )
        es = None
        params = {
            # we try exactly as often as there are errors to also test the semantics of "retry".
            "retries": 5,
            "retry-wait-period": 0.01,
            "retry-on-timeout": True,
            "retry-on-error": True,
        }
        retrier = runner.Retry(delegate)

        result = await retrier(es, params)
        assert result == success_return_value

        delegate.assert_has_calls(
            [
                # connection error
                mock.call(es, params),
                # application error
                mock.call(es, params),
                # connection error
                mock.call(es, params),
                # connection error
                mock.call(es, params),
                # application error
                mock.call(es, params),
                # success
                mock.call(es, params),
            ]
        )

    @pytest.mark.asyncio
    async def test_does_not_retry_on_timeout_if_not_wanted(self):
        delegate = mock.AsyncMock(side_effect=elasticsearch.ConnectionTimeout(message="timed out"))
        es = None
        params = {"retries": 3, "retry-wait-period": 0.01, "retry-on-timeout": False, "retry-on-error": True}
        retrier = runner.Retry(delegate)

        with pytest.raises(elasticsearch.ConnectionTimeout):
            await retrier(es, params)

        delegate.assert_called_once_with(es, params)

    @pytest.mark.asyncio
    async def test_retries_on_application_error_if_wanted(self):
        failed_return_value = {"weight": 1, "unit": "ops", "success": False}
        success_return_value = {"weight": 1, "unit": "ops", "success": True}

        delegate = mock.AsyncMock(side_effect=[failed_return_value, success_return_value])
        es = None
        params = {"retries": 3, "retry-wait-period": 0.01, "retry-on-timeout": False, "retry-on-error": True}
        retrier = runner.Retry(delegate)

        result = await retrier(es, params)

        assert result == success_return_value

        delegate.assert_has_calls(
            [
                mock.call(es, params),
                # one retry
                mock.call(es, params),
            ]
        )

    @pytest.mark.asyncio
    async def test_does_not_retry_on_application_error_if_not_wanted(self):
        failed_return_value = {"weight": 1, "unit": "ops", "success": False}

        delegate = mock.AsyncMock(return_value=failed_return_value)
        es = None
        params = {"retries": 3, "retry-wait-period": 0.01, "retry-on-timeout": True, "retry-on-error": False}
        retrier = runner.Retry(delegate)

        result = await retrier(es, params)

        assert result == failed_return_value

        delegate.assert_called_once_with(es, params)

    @pytest.mark.asyncio
    async def test_assumes_success_if_runner_returns_non_dict(self):
        delegate = mock.AsyncMock(return_value=(1, "ops"))
        es = None
        params = {"retries": 3, "retry-wait-period": 0.01, "retry-on-timeout": True, "retry-on-error": True}
        retrier = runner.Retry(delegate)

        result = await retrier(es, params)

        assert result == (1, "ops")

        delegate.assert_called_once_with(es, params)

    @pytest.mark.asyncio
    async def test_retries_until_success(self):
        failure_count = 5

        failed_return_value = {"weight": 1, "unit": "ops", "success": False}
        success_return_value = {"weight": 1, "unit": "ops", "success": True}

        responses = []
        responses += failure_count * [failed_return_value]
        responses += [success_return_value]

        delegate = mock.AsyncMock(side_effect=responses)
        es = None
        params = {"retry-until-success": True, "retry-wait-period": 0.01}
        retrier = runner.Retry(delegate)

        result = await retrier(es, params)

        assert result == success_return_value

        delegate.assert_has_calls([mock.call(es, params) for _ in range(failure_count + 1)])


class TestRemovePrefix:
    def test_remove_matching_prefix(self):
        suffix = "index-20201117".removeprefix("index")

        assert suffix == "-20201117"

    def test_prefix_doesnt_exit(self):
        index_name = "index-20201117"
        suffix = index_name.removeprefix("unrelatedprefix")

        assert index_name == suffix


class TestRefreshRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_refresh_with_defaults(self, es):
        es.indices.refresh = mock.AsyncMock()
        refresh = runner.Refresh()
        await refresh(es, params={"index": "_all"})

        es.indices.refresh.assert_awaited_once_with(index="_all")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_refresh_request_timeout(self, es):
        es.indices.refresh = mock.AsyncMock()
        refresh = runner.Refresh()
        await refresh(es, params={"index": "_all", "request-timeout": 50000})

        es.indices.refresh.assert_awaited_once_with(index="_all", request_timeout=50000)


class TestFieldCapsRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_field_caps_without_index_filter(self, es):
        es.field_caps = mock.AsyncMock()
        field_caps = runner.FieldCaps()
        result = await field_caps(es, params={"index": "log-*"})
        assert result == {"weight": 1, "unit": "ops", "success": True}

        es.field_caps.assert_awaited_once_with(index="log-*", fields="*", body={}, params=None)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_field_caps_with_index_filter(self, es):
        es.field_caps = mock.AsyncMock()
        field_caps = runner.FieldCaps()
        index_filter = {"range": {"@timestamp": {"gte": "2022"}}}
        result = await field_caps(es, params={"fields": "time-*", "index_filter": index_filter})
        assert result == {"weight": 1, "unit": "ops", "success": True}

        expected_body = {"index_filter": index_filter}
        es.field_caps.assert_awaited_once_with(index="_all", fields="time-*", body=expected_body, params=None)


class TestEsqlRunner:
    @pytest.mark.asyncio
    async def test_json_response_through_rally_client(self, httpserver):
        response = {"took": 5, "is_partial": False, "values": [[1], [2]]}
        raw = json.dumps(response).encode()
        httpserver.expect_request("/_query", method="POST", query_string="format=json").respond_with_data(
            raw, content_type="application/json", headers={"x-elastic-product": "Elasticsearch"}
        )
        factory = client.EsClientFactory(
            hosts=[{"host": "127.0.0.1", "port": httpserver.port}], client_options={}, distribution_version="9.3.0"
        )
        es = factory.create_async(client_id=0)
        try:
            with es.new_request_context():
                result = await runner.Esql()(es, params={"query": "ROW value = 1", "format": "json", "detailed-results": True})
            assert result["took"] == 5
            assert result["esql_response_bytes"] == len(raw)
        finally:
            await es.close()

    @pytest.mark.asyncio
    async def test_response_size_is_decompressed_body_size(self, httpserver):
        raw = b'{"is_partial":false,"values":[[1],[2]]}'
        compressed = gzip.compress(raw)
        httpserver.expect_request("/_query", method="POST", query_string="format=json").respond_with_data(
            compressed,
            content_type="application/json",
            headers={"content-encoding": "gzip", "x-elastic-product": "Elasticsearch"},
        )
        factory = client.EsClientFactory(
            hosts=[{"host": "127.0.0.1", "port": httpserver.port}], client_options={}, distribution_version="9.3.0"
        )
        es = factory.create_async(client_id=0)
        try:
            with es.new_request_context():
                result = await runner.Esql()(es, params={"query": "ROW value = 1", "format": "json"})
            assert result["esql_response_bytes"] == len(raw)
            assert len(raw) != len(compressed)
        finally:
            await es.close()

    @pytest.mark.asyncio
    async def test_arrow_response_through_rally_client(self, httpserver):
        pa = pytest.importorskip("pyarrow")
        batch = pa.record_batch({"value": [1, 2]})
        stream = io.BytesIO()
        with pa.ipc.new_stream(stream, batch.schema) as writer:
            writer.write_batch(batch)
        raw = stream.getvalue()
        httpserver.expect_request(
            "/_query",
            method="POST",
            query_string={"format": "arrow", "allow_partial_results": "false"},
            headers={"accept": "application/vnd.elasticsearch+json; compatible-with=9"},
        ).respond_with_data(raw, content_type="application/vnd.apache.arrow.stream", headers={"x-elastic-product": "Elasticsearch"})
        factory = client.EsClientFactory(
            hosts=[{"host": "127.0.0.1", "port": httpserver.port}], client_options={}, distribution_version="9.3.0"
        )
        es = factory.create_async(client_id=0)
        try:
            with es.new_request_context() as context:
                result = await runner.Esql()(
                    es, params={"query": "ROW value = 1", "format": "arrow", "request-params": {"format": "arrow"}}
                )
            assert context.request_start is not None
            assert context.request_end >= context.request_start
            assert result["esql_response_bytes"] == len(raw)
        finally:
            await es.close()

    @pytest.mark.asyncio
    async def test_arrow_response_uses_native_client_representation(self, httpserver):
        pa = pytest.importorskip("pyarrow")

        batch = pa.record_batch({"value": [1, 2]})
        stream = io.BytesIO()
        with pa.ipc.new_stream(stream, batch.schema) as writer:
            writer.write_batch(batch)
        httpserver.expect_request(
            "/_query", method="POST", query_string={"format": "arrow", "allow_partial_results": "false"}
        ).respond_with_data(
            stream.getvalue(), content_type="application/vnd.apache.arrow.stream", headers={"x-elastic-product": "Elasticsearch"}
        )
        factory = client.EsClientFactory(
            hosts=[{"host": "127.0.0.1", "port": httpserver.port}], client_options={}, distribution_version="9.3.0"
        )
        es = factory.create_async(client_id=0)
        try:
            with es.new_request_context():
                response = await es.esql.query(format="arrow", body={"query": "ROW value = 1"}, allow_partial_results=False)
            assert isinstance(response.body, pa.Table)
            assert response.body.to_pydict() == {"value": [1, 2]}
        finally:
            await es.close()

    @pytest.mark.asyncio
    async def test_malformed_arrow_response_is_not_counted_as_success(self, httpserver):
        httpserver.expect_request(
            "/_query", method="POST", query_string={"format": "arrow", "allow_partial_results": "false"}
        ).respond_with_data(
            b"not an Arrow stream",
            content_type="application/vnd.apache.arrow.stream",
            headers={"x-elastic-product": "Elasticsearch"},
        )
        factory = client.EsClientFactory(
            hosts=[{"host": "127.0.0.1", "port": httpserver.port}], client_options={}, distribution_version="9.3.0"
        )
        es = factory.create_async(client_id=0)
        try:
            with es.new_request_context():
                with pytest.raises(elasticsearch.SerializationError):
                    await runner.Esql()(es, params={"query": "ROW value = 1", "format": "arrow"})
        finally:
            await es.close()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_selectively_parses_json_when_format_is_explicit(self, es):
        es.options.return_value = es
        response = {"took": 5, "is_partial": False, "columns": [{"name": "value", "type": "integer"}], "values": [[1], [2]]}
        raw = json.dumps(response).encode()
        es.esql.query = mock.AsyncMock(return_value=mock.Mock(body=io.BytesIO(raw)))
        es.request_context.get.return_value = {"esql_response_bytes": len(raw)}

        result = await runner.Esql()(es, params={"query": "ROW value = 1", "format": "json"})

        assert result["success"] is True
        assert result["is_partial"] is False
        assert result["esql_response_bytes"] == len(raw)
        es.return_raw_response.assert_called_once()
        es.esql.query.assert_awaited_once_with(body={"query": "ROW value = 1"}, format="json")

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_decodes_arrow_when_format_is_explicit(self, es):
        pa = pytest.importorskip("pyarrow")

        es.options.return_value = es
        batch = pa.record_batch({"value": [1, 2, 3]})
        sink = io.BytesIO()
        with pa.ipc.new_stream(sink, batch.schema) as writer:
            writer.write_batch(batch)
        raw = sink.getvalue()
        es.esql.query = mock.AsyncMock(return_value=mock.Mock(body=pa.Table.from_batches([batch])))
        es.request_context.get.return_value = {"esql_response_bytes": len(raw)}

        result = await runner.Esql()(es, params={"query": "ROW value = 1", "format": "arrow"})

        assert result["success"] is True
        assert "is_partial" not in result
        assert result["esql_response_bytes"] == len(raw)
        es.return_raw_response.assert_not_called()
        es.esql.query.assert_awaited_once_with(body={"query": "ROW value = 1"}, format="arrow", allow_partial_results=False)

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_rejects_malformed_arrow_stream(self, es):
        es.options.return_value = es
        es.esql.query = mock.AsyncMock(side_effect=elasticsearch.SerializationError("Unable to deserialize as Arrow stream"))
        with pytest.raises(elasticsearch.SerializationError, match="Unable to deserialize"):
            await runner.Esql()(es, params={"query": "ROW value = 1", "format": "arrow"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_rejects_partial_results_setting_for_arrow(self, es):
        es.options.return_value = es
        with pytest.raises(exceptions.RallyAssertionError, match="allow_partial_results=false"):
            await runner.Esql()(es, params={"query": "ROW value = 1", "format": "arrow", "request-params": {"allow_partial_results": True}})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_rejects_conflicting_request_format(self, es):
        es.options.return_value = es
        with pytest.raises(exceptions.RallyAssertionError, match="format and request-params.format must match"):
            await runner.Esql()(es, params={"query": "ROW value = 1", "format": "arrow", "request-params": {"format": "json"}})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_rejects_partial_json_response(self, es):
        es.options.return_value = es
        raw = b'{"is_partial":true,"values":[]}'
        es.esql.query = mock.AsyncMock(return_value=mock.Mock(body=io.BytesIO(raw)))
        es.request_context.get.return_value = {"esql_response_bytes": len(raw)}
        result = await runner.Esql()(es, params={"query": "ROW value = 1", "format": "json"})
        assert result["success"] is False
        assert result["error-type"] == "esql"

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_rejects_unexpected_format(self, es):
        es.options.return_value = es
        with pytest.raises(exceptions.RallyAssertionError, match="Unsupported ES\\|QL response format"):
            await runner.Esql()(es, params={"query": "ROW value = 1", "format": "yaml"})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_without_query_filter(self, es):
        es.options.return_value = es
        response = {"is_partial": False, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()
        result = await esql(es, params={"query": "from logs-* | stats c = count(*)"})
        assert result == {"weight": 1, "unit": "ops", "success": True, "is_partial": False}
        expected_body = {"query": "from logs-* | stats c = count(*)"}
        es.perform_request.assert_awaited_once_with(method="POST", path="/_query", headers=None, body=expected_body, params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_with_query_filter(self, es):
        es.options.return_value = es
        response = {"is_partial": False, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()
        query_filter = {"range": {"@timestamp": {"gte": "2023"}}}
        result = await esql(es, params={"query": "from * | limit 1", "filter": query_filter})
        assert result == {"weight": 1, "unit": "ops", "success": True, "is_partial": False}
        expected_body = {"query": "from * | limit 1", "filter": query_filter}
        es.perform_request.assert_awaited_once_with(method="POST", path="/_query", headers=None, body=expected_body, params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_with_body(self, es):
        es.options.return_value = es
        response = {"is_partial": False, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()
        pragma = {"data_partitioning": "doc"}
        result = await esql(es, params={"query": "from * | limit 1", "body": {"pragma": pragma}})
        assert result == {"weight": 1, "unit": "ops", "success": True, "is_partial": False}

        expected_body = {"pragma": pragma, "query": "from * | limit 1"}
        es.perform_request.assert_awaited_once_with(method="POST", path="/_query", headers=None, body=expected_body, params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_is_partial_false(self, es):
        es.options.return_value = es
        response = {"is_partial": False, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()
        result = await esql(es, params={"query": "from * | limit 1"})
        assert result["success"] is True
        assert result["is_partial"] is False
        assert "error-type" not in result
        assert "error-description" not in result

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_is_partial_true(self, es):
        es.options.return_value = es
        response = {"is_partial": True, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()
        result = await esql(es, params={"query": "from * | limit 1"})
        assert result["success"] is False
        assert result["is_partial"] is True
        assert result["error-type"] == "esql"
        assert result["error-description"] == "ES|QL query returned partial results"

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_detailed_results(self, es):
        es.options.return_value = es
        response = {
            "took": 14,
            "is_partial": False,
            "completion_time_in_millis": 1772217296434,
            "documents_found": 1,
            "values_loaded": 4,
            "start_time_in_millis": 1772217296420,
            "expiration_time_in_millis": 1772649296247,
            "columns": [{"name": "@timestamp", "type": "date"}],
            "values": [["2026-02-13T11:49:58.810Z"]],
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()
        result = await esql(es, params={"query": "from * | limit 1", "detailed-results": True})
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "is_partial": False,
            "took": 14,
            "documents_found": 1,
            "values_loaded": 4,
            "completion_time_in_millis": 1772217296434,
            "start_time_in_millis": 1772217296420,
            "expiration_time_in_millis": 1772649296247,
        }

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_detailed_results_with_partial(self, es):
        es.options.return_value = es
        response = {
            "took": 14,
            "is_partial": True,
            "completion_time_in_millis": 1772217296434,
            "documents_found": 1,
            "values_loaded": 4,
            "start_time_in_millis": 1772217296420,
            "expiration_time_in_millis": 1772649296247,
            "columns": [{"name": "@timestamp", "type": "date"}],
            "values": [["2026-02-13T11:49:58.810Z"]],
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()
        result = await esql(es, params={"query": "from * | limit 1", "detailed-results": True})
        assert result["success"] is False
        assert result["is_partial"] is True
        assert result["took"] == 14
        assert result["documents_found"] == 1
        assert result["values_loaded"] == 4
        assert result["completion_time_in_millis"] == 1772217296434
        assert result["start_time_in_millis"] == 1772217296420
        assert result["expiration_time_in_millis"] == 1772649296247
        assert result["error-type"] == "esql"
        assert result["error-description"] == "ES|QL query returned partial results"

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_detailed_results_missing_optional_fields(self, es):
        es.options.return_value = es
        response = {
            "is_partial": False,
            "columns": [],
            "values": [],
        }
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()
        result = await esql(es, params={"query": "from * | limit 1", "detailed-results": True})
        assert result["success"] is True
        assert result["is_partial"] is False
        assert result["took"] is None
        assert result["documents_found"] is None
        assert result["values_loaded"] is None
        assert result["completion_time_in_millis"] is None
        assert result["start_time_in_millis"] is None
        assert result["expiration_time_in_millis"] is None

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_clears_blob_cache_in_serverless(self, es):
        es.options.return_value = es
        clear_token = mock.Mock()
        es.init_request_context = mock.Mock(return_value=({}, clear_token))
        es.restore_context = mock.Mock()
        response = {"is_partial": False, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(b"{}"),
                io.BytesIO(json.dumps(response).encode()),
            ]
        )

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        esql = runner.Esql(config=cfg)

        params = {"query": "from logs-* | stats c = count(*)", "clear-blob-cache": True}
        result = await esql(es, params)

        assert result == {"weight": 1, "unit": "ops", "success": True, "is_partial": False}
        assert es.perform_request.await_count == 2
        assert es.perform_request.await_args_list[0] == mock.call(method="POST", path="/_internal/blob_caches/clear")
        expected_body = {"query": "from logs-* | stats c = count(*)"}
        assert es.perform_request.await_args_list[1] == mock.call(
            method="POST", path="/_query", headers=None, body=expected_body, params={}
        )
        es.init_request_context.assert_called_once()
        es.restore_context.assert_called_once_with(clear_token)
        es.update_excluded_time.assert_called_once()
        assert es.update_excluded_time.call_args.args[0] >= 0.0

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_reinstates_blob_cache_manifest_in_serverless(self, es):
        es.options.return_value = es
        reinstate_token = mock.Mock()
        es.init_request_context = mock.Mock(return_value=({}, reinstate_token))
        es.restore_context = mock.Mock()
        response = {"is_partial": False, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(
            side_effect=[
                io.BytesIO(b"{}"),
                io.BytesIO(json.dumps(response).encode()),
            ]
        )

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        esql = runner.Esql(config=cfg)

        params = {"query": "from logs-* | stats c = count(*)", "reinstate-blob-cache-manifest": "bench"}
        await esql(es, params)

        assert es.perform_request.await_count == 2
        assert es.perform_request.await_args_list[0] == mock.call(method="POST", path="/_internal/blob_caches/manifest/reinstate/bench")
        es.init_request_context.assert_called_once()
        es.restore_context.assert_called_once_with(reinstate_token)
        es.update_excluded_time.assert_called_once()
        assert es.update_excluded_time.call_args.args[0] >= 0.0

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_does_not_clear_blob_cache_when_not_serverless(self, es):
        es.options.return_value = es
        es.init_request_context = mock.Mock()
        response = {"is_partial": False, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))
        esql = runner.Esql()

        params = {"query": "from logs-* | stats c = count(*)", "clear-blob-cache": True}
        await esql(es, params)

        expected_body = {"query": "from logs-* | stats c = count(*)"}
        es.perform_request.assert_awaited_once_with(method="POST", path="/_query", headers=None, body=expected_body, params={})
        es.init_request_context.assert_not_called()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_does_not_clear_blob_cache_when_flag_not_set(self, es):
        es.options.return_value = es
        es.init_request_context = mock.Mock()
        response = {"is_partial": False, "columns": [], "values": []}
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(json.dumps(response).encode()))

        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        esql = runner.Esql(config=cfg)

        params = {"query": "from logs-* | stats c = count(*)"}
        await esql(es, params)

        expected_body = {"query": "from logs-* | stats c = count(*)"}
        es.perform_request.assert_awaited_once_with(method="POST", path="/_query", headers=None, body=expected_body, params={})
        es.init_request_context.assert_not_called()


class TestCaptureBlobCacheManifestRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_captures_manifest_in_serverless(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(b"{}"))
        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        capture = runner.CaptureBlobCacheManifest(config=cfg)

        result = await capture(es, {"manifest-name": "bench"})

        assert result == {"weight": 1, "unit": "ops", "success": True}
        es.perform_request.assert_awaited_once_with(
            method="POST", path="/_internal/blob_caches/manifest/capture/bench", headers=None, params={}
        )

    @pytest.mark.parametrize(
        "indices, expected",
        [("logs-*,metrics-*", "logs-*,metrics-*"), (["logs-*", "metrics-*"], "logs-*,metrics-*"), ("logs-*", "logs-*")],
    )
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_captures_manifest_of_the_given_indices(self, es, indices, expected):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(b"{}"))
        capture = runner.CaptureBlobCacheManifest(config=_serverless_operator_config())

        await capture(es, {"manifest-name": "bench", "indices": indices, "request-params": {"pretty": "true"}})

        es.perform_request.assert_awaited_once_with(
            method="POST",
            path="/_internal/blob_caches/manifest/capture/bench",
            headers=None,
            params={"pretty": "true", "index": expected},
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_captures_manifest_with_common_request_options(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(b"{}"))
        cfg = config.Config()
        cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
        cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
        capture = runner.CaptureBlobCacheManifest(config=cfg)

        await capture(
            es,
            {
                "manifest-name": "bench",
                "request-timeout": 600,
                "headers": {"X-Custom": "value"},
                "opaque-id": "capture-1",
                "request-params": {"pretty": "true"},
            },
        )

        es.options.assert_called_once_with(request_timeout=600)
        es.perform_request.assert_awaited_once_with(
            method="POST",
            path="/_internal/blob_caches/manifest/capture/bench",
            headers={"X-Custom": "value", "x-opaque-id": "capture-1"},
            params={"pretty": "true"},
        )

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_does_nothing_when_not_serverless(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        es.on_request_start = mock.Mock()
        es.on_request_end = mock.Mock()
        capture = runner.CaptureBlobCacheManifest()

        result = await capture(es, {"manifest-name": "bench"})

        assert result == {"weight": 1, "unit": "ops", "success": True}
        es.perform_request.assert_not_awaited()
        # the driver subtracts the request timestamps, so they must be set even though no request is issued
        es.on_request_start.assert_called_once()
        es.on_request_end.assert_called_once()

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_requires_manifest_name(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock()
        capture = runner.CaptureBlobCacheManifest()

        with pytest.raises(exceptions.DataError):
            await capture(es, {})


def _serverless_operator_config():
    cfg = config.Config()
    cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)
    cfg.add(config.Scope.benchmark, "driver", "serverless.operator", True)
    return cfg


@pytest.mark.parametrize("param, value", [("clear-blob-cache", True), ("reinstate-blob-cache-manifest", "bench")])
@pytest.mark.parametrize("runner_class, params", [(runner.Query, {"index": "_all"}), (runner.Esql, {"query": "ROW value = 1"})])
@mock.patch("elasticsearch.Elasticsearch")
@pytest.mark.asyncio
async def test_blob_cache_operations_need_operator_access_on_serverless(es, runner_class, params, param, value):
    cfg = config.Config()
    cfg.add(config.Scope.benchmark, "driver", "serverless.mode", True)

    async with runner_class(config=cfg) as query_runner:
        with pytest.raises(exceptions.RallyAssertionError, match=rf"\[{param}\] needs operator access"):
            await query_runner(es, {**params, param: value})


class TestBlobCacheRunnerRegistration:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_registered_capture_runner_honours_serverless_config(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(b"{}"))
        runner.register_default_runners(_serverless_operator_config())

        capture = runner.runner_for("capture-blob-cache-manifest")
        await capture({"default": es}, {"manifest-name": "bench"})

        es.perform_request.assert_awaited_once()
        assert es.perform_request.await_args.kwargs["path"] == "/_internal/blob_caches/manifest/capture/bench"

    @pytest.mark.parametrize(
        "op_type, params, response",
        [
            (
                "search",
                {"operation-type": "search", "index": "_all", "body": {"query": {"match_all": {}}}},
                {"hits": {"hits": []}},
            ),
            ("esql", {"query": "from logs-* | limit 1"}, {"columns": [], "values": []}),
        ],
    )
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_registered_query_runners_honour_serverless_config(self, es, op_type, params, response):
        es.options.return_value = es
        es.init_request_context = mock.Mock(return_value=({}, mock.Mock()))
        es.restore_context = mock.Mock()
        es.perform_request = mock.AsyncMock(side_effect=[io.BytesIO(b"{}"), io.BytesIO(json.dumps(response).encode())])
        runner.register_default_runners(_serverless_operator_config())

        subject = runner.runner_for(op_type)
        async with subject:
            await subject({"default": es}, {**params, "reinstate-blob-cache-manifest": "bench"})

        assert es.perform_request.await_args_list[0] == mock.call(method="POST", path="/_internal/blob_caches/manifest/reinstate/bench")


class TestBlobCacheManifestNameEncoding:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_capture_url_encodes_manifest_name(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value=io.BytesIO(b"{}"))
        capture = runner.CaptureBlobCacheManifest(config=_serverless_operator_config())

        await capture(es, {"manifest-name": "a/b c"})

        assert es.perform_request.await_args.kwargs["path"] == "/_internal/blob_caches/manifest/capture/a%2Fb%20c"

    @pytest.mark.parametrize(
        "runner_cls, params, response",
        [
            (runner.Query, {"operation-type": "search", "index": "_all", "body": {"query": {"match_all": {}}}}, {"hits": {"hits": []}}),
            (runner.Esql, {"query": "from logs-* | limit 1"}, {"columns": [], "values": []}),
        ],
    )
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_reinstate_url_encodes_manifest_name(self, es, runner_cls, params, response):
        es.options.return_value = es
        es.init_request_context = mock.Mock(return_value=({}, mock.Mock()))
        es.restore_context = mock.Mock()
        es.perform_request = mock.AsyncMock(side_effect=[io.BytesIO(b"{}"), io.BytesIO(json.dumps(response).encode())])
        subject = runner_cls(config=_serverless_operator_config())

        async with subject:
            await subject(es, {**params, "reinstate-blob-cache-manifest": "a/b c"})

        assert es.perform_request.await_args_list[0] == mock.call(method="POST", path="/_internal/blob_caches/manifest/reinstate/a%2Fb%20c")


class TestEsqlProfileRunner:
    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_without_filter(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value={"profile": {}})
        esql_profile = runner.EsqlProfile()
        result = await esql_profile(es, params={"query": "from logs-* | stats c = count(*)"})
        assert result == {"weight": 1, "unit": "ops", "success": True}
        expected_body = {"query": "from logs-* | stats c = count(*)", "profile": True}
        es.perform_request.assert_awaited_once_with(method="POST", path="/_query", headers=None, body=expected_body, params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_with_filter(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value={"profile": {}})
        esql_profile = runner.EsqlProfile()
        query_filter = {"range": {"@timestamp": {"gte": "2023"}}}
        result = await esql_profile(es, params={"query": "from * | limit 1", "filter": query_filter})
        assert result == {"weight": 1, "unit": "ops", "success": True}
        expected_body = {"query": "from * | limit 1", "profile": True, "filter": query_filter}
        es.perform_request.assert_awaited_once_with(method="POST", path="/_query", headers=None, body=expected_body, params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_with_body(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value={"profile": {}})
        esql_profile = runner.EsqlProfile()
        pragma = {"data_partitioning": "doc"}
        result = await esql_profile(es, params={"query": "from * | limit 1", "body": {"pragma": pragma}})
        assert result == {"weight": 1, "unit": "ops", "success": True}
        expected_body = {"pragma": pragma, "query": "from * | limit 1", "profile": True}
        es.perform_request.assert_awaited_once_with(method="POST", path="/_query", headers=None, body=expected_body, params={})

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_extracts_phase_metrics(self, es):
        es.options.return_value = es
        profile_response = {
            "profile": {
                "query": {"took_nanos": 5_000_000},
                "planning": {"took_nanos": 2_000_000},
                "parsing": {"took_nanos": 500_000},
                "drivers": [],
                "plans": [],
            }
        }
        es.perform_request = mock.AsyncMock(return_value=profile_response)
        esql_profile = runner.EsqlProfile()
        result = await esql_profile(es, params={"query": "from logs-* | limit 10"})
        assert result["weight"] == 1
        assert result["unit"] == "ops"
        assert result["success"] is True
        assert result["query.took_ms"] == 5.0
        assert result["planning.took_ms"] == 2.0
        assert result["parsing.took_ms"] == 0.5

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_extracts_resolution_phase_metrics(self, es):
        es.options.return_value = es
        profile_response = {
            "profile": {
                "view_resolution": {"took_nanos": 100_000},
                "dataset_resolution": {"took_nanos": 200_000},
                "preanalysis": {"took_nanos": 300_000},
                "indices_resolution": {"took_nanos": 1_000_000},
                "enrich_resolution": {"took_nanos": 2_000_000},
                "inference_resolution": {"took_nanos": 0},
                "analysis": {"took_nanos": 400_000},
            }
        }
        es.perform_request = mock.AsyncMock(return_value=profile_response)
        esql_profile = runner.EsqlProfile()
        result = await esql_profile(es, params={"query": "from logs-* | limit 10"})
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "view_resolution.took_ms": 0.1,
            "dataset_resolution.took_ms": 0.2,
            "preanalysis.took_ms": 0.3,
            "indices_resolution.took_ms": 1.0,
            "enrich_resolution.took_ms": 2.0,
            "analysis.took_ms": 0.4,
        }

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_extracts_legacy_dependency_resolution(self, es):
        es.options.return_value = es
        profile_response = {"profile": {"dependency_resolution": {"took_nanos": 3_000_000}}}
        es.perform_request = mock.AsyncMock(return_value=profile_response)
        esql_profile = runner.EsqlProfile()
        result = await esql_profile(es, params={"query": "from logs-* | limit 10"})
        assert result == {"weight": 1, "unit": "ops", "success": True, "dependency_resolution.took_ms": 3.0}

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_extracts_response_counters(self, es):
        es.options.return_value = es
        response = {
            "took": 12,
            "is_partial": False,
            "documents_found": 1000,
            "values_loaded": 5000,
            "rows_emitted": 1000,
            "bytes_read": 65536,
            "read_nanos": 0,
            "read_cpu_nanos": 3_000_000,
            "cpu_nanos": 7_000_000,
            "profile": {"query": {"took_nanos": 5_000_000}},
        }
        es.perform_request = mock.AsyncMock(return_value=response)
        esql_profile = runner.EsqlProfile()
        result = await esql_profile(es, params={"query": "from logs-* | limit 10"})
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "documents_found": 1000,
            "values_loaded": 5000,
            "rows_emitted": 1000,
            "bytes_read": 65536,
            "read_nanos": 0,
            "read_cpu_nanos": 3_000_000,
            "cpu_nanos": 7_000_000,
            "query.took_ms": 5.0,
        }

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_extracts_response_counters_with_empty_profile(self, es):
        es.options.return_value = es
        response = {"documents_found": 10, "values_loaded": 20, "profile": {}}
        es.perform_request = mock.AsyncMock(return_value=response)
        esql_profile = runner.EsqlProfile()
        result = await esql_profile(es, params={"query": "from logs-* | limit 10"})
        assert result == {"weight": 1, "unit": "ops", "success": True, "documents_found": 10, "values_loaded": 20}

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_extracts_driver_metrics(self, es):
        es.options.return_value = es
        profile_response = {
            "profile": {
                "drivers": [
                    {
                        "description": "data",
                        "took_nanos": 10_000_000,
                        "cpu_nanos": 8_000_000,
                        "operators": [
                            {"operator": "LuceneSourceOperator[...]", "status": {"process_nanos": 3_000_000, "processed_slices": 5}},
                            {"operator": "TopNOperator[...]", "status": {"emit_nanos": 1_000_000, "receive_nanos": 1_500_000}},
                        ],
                    },
                    {
                        "description": "data",
                        "took_nanos": 12_000_000,
                        "cpu_nanos": 6_000_000,
                        "operators": [],
                    },
                ],
                "plans": [],
            }
        }
        es.perform_request = mock.AsyncMock(return_value=profile_response)
        esql_profile = runner.EsqlProfile()
        result = await esql_profile(es, params={"query": "from logs-* | limit 10"})
        assert result["data.number"] == 2
        assert result["data.took_ms"] == 12.0  # max
        assert result["data.cpu_ms"] == 8.0  # max
        assert result["data.took_total_ms"] == 22.0  # sum
        assert result["data.cpu_total_ms"] == 14.0  # sum
        assert result["data.LuceneSourceOperator.process_ms"] == 3.0
        assert result["data.LuceneSourceOperator.processed_slices"] == 5
        assert result["data.TopNOperator.process_ms"] == 2.5

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_extracts_plan_metrics(self, es):
        es.options.return_value = es
        profile_response = {
            "profile": {
                "drivers": [],
                "plans": [
                    {
                        "description": "node_reduction",
                        "logical_optimization_nanos": 1_000_000,
                        "physical_optimization_nanos": 2_000_000,
                        "reduction_nanos": 500_000,
                    }
                ],
            }
        }
        es.perform_request = mock.AsyncMock(return_value=profile_response)
        esql_profile = runner.EsqlProfile()
        result = await esql_profile(es, params={"query": "from logs-* | limit 10"})
        assert result["node_reduction.logical_optimization.took_ms"] == 1.0
        assert result["node_reduction.physical_optimization.took_ms"] == 2.0
        assert result["node_reduction.reduction.took_ms"] == 0.5

    @mock.patch("elasticsearch.Elasticsearch")
    @pytest.mark.asyncio
    async def test_esql_profile_reuses_params_across_calls(self, es):
        es.options.return_value = es
        es.perform_request = mock.AsyncMock(return_value={"profile": {}})
        esql_profile = runner.EsqlProfile()
        params = {
            "query": "from logs-* | limit 10",
            "request-timeout": 3600,
            "headers": {"header1": "value1"},
            "opaque-id": "test-id1",
            "request-params": {"ignore": [404], "drop_null_columns": "true"},
        }
        original_params = copy.deepcopy(params)

        await esql_profile(es, params=params)
        await esql_profile(es, params=params)

        assert es.options.call_args_list == [
            mock.call(request_timeout=3600, ignore_status=[404]),
            mock.call(request_timeout=3600, ignore_status=[404]),
        ]
        expected_call = mock.call(
            method="POST",
            path="/_query",
            headers={"header1": "value1", "x-opaque-id": "test-id1"},
            body={"query": "from logs-* | limit 10", "profile": True},
            params={"drop_null_columns": "true"},
        )
        assert es.perform_request.await_args_list == [expected_call, expected_call]
        assert params == original_params


class TestEnrichPolicy:

    @pytest.mark.asyncio
    async def test_call(self):
        policy_count = 5
        policy_data = {uuid4().hex: mock.MagicMock() for _ in range(policy_count)}
        params = {"policies": policy_data}
        es = mock.AsyncMock()

        await runner.EnrichPolicy()(es, params)

        es.enrich.delete_policy.assert_has_awaits(
            [mock.call(name=policy_name, ignore=[404]) for policy_name in policy_data], any_order=True
        )
        es.enrich.put_policy.assert_has_awaits(
            [mock.call(name=policy, **req_params) for policy, req_params in policy_data.items()], any_order=True
        )
        es.indices.refresh.assert_awaited_once_with(index="_all")
        es.enrich.execute_policy.assert_has_awaits(
            [mock.call(name=policy_name, wait_for_completion=True) for policy_name in policy_data], any_order=True
        )

    @mock.patch("esrally.driver.runner.EnrichPolicy._execute_enrich_policy", new_callable=mock.AsyncMock)
    @mock.patch("esrally.driver.runner.EnrichPolicy._refresh_indices", new_callable=mock.AsyncMock)
    @mock.patch("esrally.driver.runner.EnrichPolicy._create_enrich_policy", new_callable=mock.AsyncMock)
    @pytest.mark.asyncio
    async def test_delete_is_false(self, create_mock, refresh_mock, exec_mock):
        es = mock.AsyncMock()
        params = {"policies": {uuid4().hex: {}}, "delete": False}

        await runner.EnrichPolicy()(es, params)

        es.enrich.delete_policy.assert_not_awaited()
        create_mock.assert_awaited()
        refresh_mock.assert_awaited()
        exec_mock.assert_awaited()

    def test_str(self):
        assert str(runner.EnrichPolicy()) == "enrich-policy"


class TestProtobufSerializer:
    def test_dumps_bytes_passes_through(self):
        serializer = runner._ProtobufSerializer()
        payload = b"\x08\x96\x01"  # arbitrary protobuf-shaped bytes
        assert serializer.dumps(payload) == payload

    def test_dumps_rejects_non_bytes(self):
        serializer = runner._ProtobufSerializer()
        with pytest.raises(TypeError):
            serializer.dumps({"not": "bytes"})

    def test_loads_returns_data_unchanged(self):
        serializer = runner._ProtobufSerializer()
        assert serializer.loads(b"\x00\x01") == b"\x00\x01"

    def test_mimetype(self):
        assert runner._ProtobufSerializer.mimetype == "application/x-protobuf"


class TestOtlpIngestRunner:
    _headers = HttpHeaders()
    _node = NodeConfig(scheme="http", host="localhost", port=9200)
    _OK_META = ApiResponseMeta(status=200, http_version="1.1", headers=_headers, duration=0.1, node=_node)

    def _make_es_mock(self):
        es = mock.MagicMock()
        # transport.serializers.serializers is a dict the runner mutates to register the protobuf serializer
        es.transport.serializers.serializers = {}
        # es.options(**kw) returns the same client so chained mutations stay observable
        es.options.return_value = es
        return es

    @pytest.mark.asyncio
    async def test_posts_to_metrics_endpoint_with_protobuf_body(self):
        es = self._make_es_mock()
        body = b"\x0a\x05hello"

        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(return_value=ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)),
        ) as pr:
            result = await runner.OtlpIngest()(es, {"body": body, "signal": "metrics"})

        pr.assert_awaited_once()
        kwargs = pr.await_args.kwargs
        assert kwargs["method"] == "POST"
        assert kwargs["path"] == "/_otlp/v1/metrics"
        assert kwargs["headers"] == {"Content-Type": "application/x-protobuf"}
        assert kwargs["body"] is body
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": True,
            "request-status": 200,
            "request-size-bytes": len(body),
        }

    @pytest.mark.asyncio
    async def test_request_timeout_applied_via_options(self):
        es = self._make_es_mock()
        body = b"\x0a\x01"

        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(return_value=ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)),
        ):
            await runner.OtlpIngest()(es, {"body": body, "signal": "metrics", "request-timeout": 42})

        # both transport retry disable AND custom timeout flow through es.options
        es.options.assert_called_once_with(max_retries=0, request_timeout=42)

    @pytest.mark.asyncio
    async def test_transport_retries_always_disabled(self):
        # Our outer retry loop handles backoff; the transport's same-node retries fire without delay
        # and would just hammer an overloaded ES, so we always disable them.
        es = self._make_es_mock()

        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(return_value=ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)),
        ):
            await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics"})

        es.options.assert_called_once_with(max_retries=0)

    @pytest.mark.asyncio
    async def test_registers_protobuf_serializer(self):
        es = self._make_es_mock()
        assert "application/x-protobuf" not in es.transport.serializers.serializers

        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(return_value=ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)),
        ):
            await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics"})

        registered = es.transport.serializers.serializers["application/x-protobuf"]
        assert isinstance(registered, runner._ProtobufSerializer)

    @pytest.mark.asyncio
    async def test_does_not_replace_existing_serializer(self):
        es = self._make_es_mock()
        existing = runner._ProtobufSerializer()
        es.transport.serializers.serializers["application/x-protobuf"] = existing

        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(return_value=ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)),
        ):
            await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics"})

        # the existing serializer instance is preserved
        assert es.transport.serializers.serializers["application/x-protobuf"] is existing

    @pytest.mark.asyncio
    async def test_missing_body_raises(self):
        es = self._make_es_mock()
        with pytest.raises(exceptions.DataError):
            await runner.OtlpIngest()(es, {"signal": "metrics"})

    @pytest.mark.asyncio
    async def test_missing_signal_raises(self):
        es = self._make_es_mock()
        with pytest.raises(exceptions.DataError, match="mandatory parameter 'signal'"):
            await runner.OtlpIngest()(es, {"body": b"\x0a"})

    @pytest.mark.asyncio
    async def test_unsupported_signal_raises(self):
        es = self._make_es_mock()
        with (
            mock.patch("elasticsearch.AsyncElasticsearch.perform_request", new=mock.AsyncMock()) as pr,
            pytest.raises(exceptions.DataError, match=r"unsupported OTLP signal \[profiles\]"),
        ):
            await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "profiles"})
        pr.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_zero_retry_params_allowed(self):
        es = self._make_es_mock()
        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(return_value=ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)),
        ) as pr:
            result = await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics", "retries-on-error": 0, "retry-wait-period": 0})

        pr.assert_awaited_once()
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_non_retryable_api_error_returns_failure_dict(self):
        # 4xx errors other than 429 are not retryable (e.g. malformed request) — we surface them
        # as a failed operation so the benchmark continues with a non-zero error rate.
        es = self._make_es_mock()
        err_meta = ApiResponseMeta(status=400, http_version="1.1", headers=self._headers, duration=0.1, node=self._node)
        api_error = elasticsearch.BadRequestError(message="bad", meta=err_meta, body={"error": "boom"})

        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(side_effect=api_error),
        ) as pr:
            result = await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics"})

        # only one attempt — no retry for non-retryable status
        assert pr.await_count == 1
        assert result["success"] is False
        assert result["request-status"] == 400
        assert result["error-type"] == "rejected"

    @pytest.mark.asyncio
    async def test_429_retried_with_backoff_then_succeeds(self):
        # 429 should trigger our retry loop with backoff. On the third attempt the mock returns OK
        # and we expect a success result (with no leakage of the prior failed attempts).
        es = self._make_es_mock()
        err_meta = ApiResponseMeta(status=429, http_version="1.1", headers=self._headers, duration=0.1, node=self._node)
        api_error = elasticsearch.ApiError(message="too many", meta=err_meta, body=b"\x12\xc5\x01rejected")

        ok_response = ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)
        # first two attempts → 429, third → 200
        perform = mock.AsyncMock(side_effect=[api_error, api_error, ok_response])

        sleeps: list[float] = []

        async def fake_sleep(s):
            sleeps.append(s)

        with (
            mock.patch("elasticsearch.AsyncElasticsearch.perform_request", new=perform),
            mock.patch("esrally.driver.runner.asyncio.sleep", new=fake_sleep),
        ):
            result = await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics"})

        assert perform.await_count == 3
        # two sleeps for the two retries
        assert len(sleeps) == 2
        # each sleep is non-negative (full-jitter exponential — value depends on random.uniform but is bounded)
        assert all(s >= 0 for s in sleeps)
        assert result["success"] is True
        assert result["request-status"] == 200

    @pytest.mark.asyncio
    async def test_429_retries_exhausted_returns_backpressure_failure(self):
        # All retries fail with 429 → we should return a failure dict with error-type=backpressure.
        es = self._make_es_mock()
        err_meta = ApiResponseMeta(status=429, http_version="1.1", headers=self._headers, duration=0.1, node=self._node)
        api_error = elasticsearch.ApiError(message="too many", meta=err_meta, body=b"backpressure body")

        with (
            mock.patch(
                "elasticsearch.AsyncElasticsearch.perform_request",
                new=mock.AsyncMock(side_effect=api_error),
            ) as pr,
            mock.patch("esrally.driver.runner.asyncio.sleep", new=mock.AsyncMock()),
        ):
            result = await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics", "retries-on-error": 2})

        # 2 retries + 1 initial attempt = 3 attempts
        assert pr.await_count == 3
        assert result == {
            "weight": 1,
            "unit": "ops",
            "success": False,
            "error-type": "backpressure",
            "request-status": 429,
            "request-size-bytes": 1,
        }

    @pytest.mark.asyncio
    async def test_5xx_retried_like_429(self):
        es = self._make_es_mock()
        err_meta = ApiResponseMeta(status=503, http_version="1.1", headers=self._headers, duration=0.1, node=self._node)
        api_error = elasticsearch.ApiError(message="unavailable", meta=err_meta, body=b"")

        with (
            mock.patch(
                "elasticsearch.AsyncElasticsearch.perform_request",
                new=mock.AsyncMock(side_effect=api_error),
            ) as pr,
            mock.patch("esrally.driver.runner.asyncio.sleep", new=mock.AsyncMock()),
        ):
            result = await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics", "retries-on-error": 1})

        assert pr.await_count == 2  # 1 retry + 1 initial
        assert result["error-type"] == "transport"
        assert result["request-status"] == 503

    @pytest.mark.asyncio
    async def test_connection_error_retried(self):
        es = self._make_es_mock()
        with (
            mock.patch(
                "elasticsearch.AsyncElasticsearch.perform_request",
                new=mock.AsyncMock(side_effect=elasticsearch.ConnectionError("refused")),
            ) as pr,
            mock.patch("esrally.driver.runner.asyncio.sleep", new=mock.AsyncMock()),
        ):
            result = await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics", "retries-on-error": 2})

        assert pr.await_count == 3
        assert result["success"] is False
        assert result["error-type"] == "transport"
        assert "request-status" not in result  # connection errors have no HTTP status

    @pytest.mark.asyncio
    async def test_retry_wait_period_param_honoured(self):
        # base=10 with attempt=0 → uniform(0, 10) → at least we know it sleeps once and cap is 10
        es = self._make_es_mock()
        err_meta = ApiResponseMeta(status=429, http_version="1.1", headers=self._headers, duration=0.1, node=self._node)
        api_error = elasticsearch.ApiError(message="too many", meta=err_meta, body=b"")
        ok = ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)
        perform = mock.AsyncMock(side_effect=[api_error, ok])

        captured: list[float] = []

        async def fake_sleep(s):
            captured.append(s)

        with (
            mock.patch("elasticsearch.AsyncElasticsearch.perform_request", new=perform),
            mock.patch("esrally.driver.runner.asyncio.sleep", new=fake_sleep),
        ):
            await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics", "retry-wait-period": 10})

        assert len(captured) == 1
        # full-jitter: random.uniform(0, base*2^0) = uniform(0, 10)
        assert 0 <= captured[0] <= 10

    @pytest.mark.asyncio
    async def test_gzip_param_sets_content_encoding_header(self):
        es = self._make_es_mock()

        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(return_value=ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)),
        ) as pr:
            await runner.OtlpIngest()(es, {"body": b"\x1f\x8b...gzipped...", "signal": "metrics", "gzip": True})

        assert pr.await_args.kwargs["headers"] == {
            "Content-Type": "application/x-protobuf",
            "Content-Encoding": "gzip",
        }

    @pytest.mark.asyncio
    async def test_gzip_false_omits_content_encoding(self):
        es = self._make_es_mock()

        with mock.patch(
            "elasticsearch.AsyncElasticsearch.perform_request",
            new=mock.AsyncMock(return_value=ApiResponse(body=io.BytesIO(b""), meta=self._OK_META)),
        ) as pr:
            await runner.OtlpIngest()(es, {"body": b"\x0a", "signal": "metrics", "gzip": False})

        assert pr.await_args.kwargs["headers"] == {"Content-Type": "application/x-protobuf"}

    def test_repr(self):
        assert repr(runner.OtlpIngest()) == "otlp-ingest"
