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

import contextvars
import time


def _merge(intervals):
    """
    :return: The given `(start, end)` intervals as a sorted list of disjoint intervals.
    """
    merged = []
    for start, end in sorted(intervals):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def _subtract(intervals, holes):
    """
    :param intervals: Sorted, disjoint intervals.
    :param holes: Sorted, disjoint intervals to remove from `intervals`.
    :return: The parts of `intervals` that are not covered by `holes`.
    """
    result = []
    for start, end in intervals:
        position = start
        for hole_start, hole_end in holes:
            if hole_end <= position:
                continue
            if hole_start >= end:
                break
            if hole_start > position:
                result.append((position, hole_start))
            position = max(position, hole_end)
        if position < end:
            result.append((position, end))
    return result


class RequestContextManager:
    """
    Ensures that request context span the defined scope and allow nesting of request contexts with proper propagation.
    This means that we can span a top-level request context, open sub-request contexts that can be used to measure
    individual timings and still measure the proper total time on the top-level request context.
    """

    def __init__(self, request_context_holder):
        self.ctx_holder = request_context_holder
        self.ctx = None
        self.token = None

    def __enter__(self):
        self.ctx, self.token = self.ctx_holder.init_request_context()
        return self

    @property
    def request_start(self):
        return self.ctx.get("request_start")

    @property
    def request_end(self):
        return self.ctx.get("request_end")

    @property
    def excluded_intervals(self):
        return self.ctx.get("excluded_intervals", [])

    @property
    def measured_intervals(self):
        return self.ctx.get("measured_intervals", [])

    @property
    def excluded_time(self):
        """
        :return: The total time that was spent on untimed requests while no measured request was running. Overlapping
                 intervals, for example from parallel streams, count once, and so does time that overlaps a measured
                 request of another stream, because the elapsed time is already part of that request.
        """
        return sum(end - start for start, end in self._excluded_only_intervals())

    def excluded_time_within(self, start, end):
        """
        :return: The part of `excluded_time` that lies between the given `time.perf_counter()` values.
        """
        return sum(max(0.0, min(e, end) - max(s, start)) for s, e in self._excluded_only_intervals())

    def _excluded_only_intervals(self):
        return _subtract(_merge(self.excluded_intervals), _merge(self.measured_intervals))

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.ctx_holder.restore_context(self.token)
        # don't attempt to restore these values on the top-level context as they don't exist
        if self.token.old_value != contextvars.Token.MISSING:
            # propagate earliest request start and most recent request end to parent
            self.ctx_holder.update_request_start(self.request_start)
            self.ctx_holder.update_request_end(self.request_end)
            for start, end in self.excluded_intervals:
                self.ctx_holder.add_excluded_interval(start, end)
            # a nested request that itself consists of several requests passes on those, otherwise its own span
            measured = self.measured_intervals
            if not measured and self.request_start is not None and self.request_end is not None:
                measured = [(self.request_start, self.request_end)]
            for start, end in measured:
                self.ctx_holder.add_measured_interval(start, end)
        self.token = None
        return False


class RequestContextHolder:
    """
    Holds request context variables. This class is only meant to be used together with RequestContextManager.
    """

    request_context = contextvars.ContextVar("rally_request_context")

    def new_request_context(self):
        return RequestContextManager(self)

    @classmethod
    def init_request_context(cls):
        ctx = {}
        token = cls.request_context.set(ctx)
        return ctx, token

    @classmethod
    def restore_context(cls, token):
        cls.request_context.reset(token)

    @classmethod
    def update_request_start(cls, new_request_start):
        meta = cls.request_context.get()
        # this can happen if multiple requests are sent on the wire for one logical request (e.g. scrolls)
        if "request_start" not in meta:
            meta["request_start"] = new_request_start

    @classmethod
    def update_request_end(cls, new_request_end):
        meta = cls.request_context.get()
        meta["request_end"] = new_request_end

    @classmethod
    def add_excluded_interval(cls, start, end):
        """
        Records that a runner spent the time between the given `time.perf_counter()` values on a request that is
        not part of the measured request, such as a preparation call issued before it. The interval is added to the
        current request context.
        """
        meta = cls.request_context.get()
        meta.setdefault("excluded_intervals", []).append((start, end))

    @classmethod
    def add_measured_interval(cls, start, end):
        """
        Records that a measured request ran between the given `time.perf_counter()` values. Nested request contexts
        pass these on to their parent.
        """
        meta = cls.request_context.get()
        meta.setdefault("measured_intervals", []).append((start, end))

    @classmethod
    def on_request_start(cls):
        cls.update_request_start(time.perf_counter())

    @classmethod
    def on_request_end(cls):
        cls.update_request_end(time.perf_counter())

    @classmethod
    def return_raw_response(cls):
        ctx = cls.request_context.get()
        ctx["raw_response"] = True
