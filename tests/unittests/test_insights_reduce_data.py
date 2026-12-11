import unittest
from unittest.mock import Mock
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
