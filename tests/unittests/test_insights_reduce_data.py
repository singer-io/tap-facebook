import copy
import unittest
from unittest.mock import Mock
from facebook_business.api import Cursor
from facebook_business.exceptions import FacebookRequestError
from tap_facebook import AdsInsights, REDUCE_DATA_PAGE_SIZES


def _error(status=500, code=1,
           msg="Please reduce the amount of data you're asking for, then retry your request"):
    return FacebookRequestError("Call was not successful", {"method": "GET", "path": "p", "params": {}}, status, {},
                                {"error": {"code": code, "message": msg}})


class FakeCursor:
    """Yields pages; raises the given error whenever page `fail_at` is requested
    while the page size is still larger than `ok_limit`."""
    def __init__(self, items, fail_at, ok_limit, always_fail=False):
        self.items, self.fail_at, self.ok_limit, self.always_fail = items, fail_at, ok_limit, always_fail
        self.params, self.i = {}, 0

    def __iter__(self):
        return self

    def __next__(self):
        if self.i == self.fail_at and (self.always_fail or self.params.get('limit', 25) > self.ok_limit):
            raise _error()
        if self.i >= len(self.items):
            raise StopIteration
        self.i += 1
        return self.items[self.i - 1]


def _stream():
    return AdsInsights('ads_insights_platform_and_device', Mock(), '', '', {}, {})


class TestReduceDataRetry(unittest.TestCase):
    def test_recovers_with_smaller_page_size(self):
        job = Mock()
        cursor = FakeCursor(list(range(6)), fail_at=3, ok_limit=5)
        job.get_result.return_value = cursor
        self.assertEqual(list(_stream().iter_job_results(job)), list(range(6)))
        self.assertEqual(cursor.params['limit'], 5)

    def test_gives_up_after_all_reductions(self):
        job = Mock()
        job.get_result.return_value = FakeCursor(list(range(6)), fail_at=3, ok_limit=0, always_fail=True)
        with self.assertRaises(FacebookRequestError):
            list(_stream().iter_job_results(job))
        self.assertEqual(job.get_result.return_value.params['limit'], REDUCE_DATA_PAGE_SIZES[-1])

    def test_other_errors_not_retried(self):
        class Boom:
            params = {}
            def __iter__(self):
                return self
            def __next__(self):
                raise _error(code=2, msg="other")
        job = Mock()
        job.get_result.return_value = Boom()
        with self.assertRaises(FacebookRequestError):
            list(_stream().iter_job_results(job))
        self.assertNotIn('limit', Boom.params)


class _Resp:
    def __init__(self, body):
        self._body = body

    def json(self):
        return self._body

    def headers(self):
        return {}


class _Parser:
    def parse_multiple(self, response):
        return [dict(row) for row in response['data']]


class TestReduceDataRetryAtApiBoundary(unittest.TestCase):
    """Uses the real facebook_business Cursor and mocks only the HTTP-level
    FacebookAdsApi.call, to protect the retry of the same `after` cursor
    with a smaller `limit`."""

    def _run(self, failures):
        calls = []
        pages = {
            None: {'data': [{'id': 1}, {'id': 2}],
                   'paging': {'cursors': {'after': 'CUR1'}, 'next': 'n'}},
            'CUR1': {'data': [{'id': 3}, {'id': 4}],
                     'paging': {'cursors': {'after': 'CUR2'}, 'next': 'n'}},
            'CUR2': {'data': [{'id': 5}], 'paging': {'cursors': {'after': 'CUR3'}}},
        }
        fail_left = {'n': failures}

        def api_call(method, path, params=None, **_):
            calls.append(copy.deepcopy(params))
            if params.get('after') == 'CUR1' and fail_left['n'] > 0:
                fail_left['n'] -= 1
                raise _error()
            return _Resp(pages[params.get('after')])

        api = Mock()
        api.call.side_effect = api_call
        target = Mock()
        target._assign_fields_to_params = Mock()
        cursor = Cursor(target_objects_class=target, params={}, api=api,
                        node_id='report_run', endpoint='insights',
                        object_parser=_Parser(), include_summary=False)
        job = Mock()
        job.get_result.return_value = cursor
        ids = [row['id'] for row in _stream().iter_job_results(job)]
        return ids, calls

    def test_same_cursor_retried_with_smaller_limit(self):
        ids, calls = self._run(failures=1)
        self.assertEqual(ids, [1, 2, 3, 4, 5])
        self.assertEqual(calls, [
            {},                                   # first page
            {'after': 'CUR1'},                    # fails with 500 / code 1
            {'after': 'CUR1', 'limit': 10},       # same cursor, smaller page
            {'after': 'CUR2', 'limit': 10},       # reduced limit kept for later pages
        ])

    def test_limit_reduced_stepwise_until_page_succeeds(self):
        ids, calls = self._run(failures=2)
        self.assertEqual(ids, [1, 2, 3, 4, 5])
        self.assertEqual([c.get('limit') for c in calls if c.get('after') == 'CUR1'],
                         [None, 10, 5])
