"""The events-poll rules: paging and throttled failure logging."""
from polymarket.polling import FailureLog, last_page


def test_paging_stops_at_a_short_page_or_one_not_all_live() -> None:
    live, idle = {"live": True}, {"live": False}
    assert last_page([live] * 49)
    assert last_page([live] * 49 + [idle])
    assert not last_page([live] * 50)
    assert last_page([], limit=50)


def test_failure_log_is_throttled_and_reports_recovery() -> None:
    lines: list[str] = []
    f = FailureLog(lines.append, every=300)
    f.recovered("tennis", 0.0)                       # was not failing: nothing to say
    f.failed("tennis", TimeoutError("slow"), 1000.0)
    f.failed("tennis", TimeoutError("slow"), 1100.0)
    f.failed("tennis", TimeoutError("slow"), 1300.0)
    f.recovered("tennis", 1310.0)
    assert lines == ["tennis: TimeoutError: slow (failing for 0s)", "tennis: TimeoutError: slow (failing for 300s)",
                     "tennis: recovered after 310s"]
