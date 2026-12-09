from datetime import date
from intake_functions import REGISTRY, bind, to_minutes
from intake_rules import UNKNOWN

REF = date(2026, 12, 7)
def call(name, answers): return bind(answers, REF)[name]()

def test_required_daily_counts_from_reference_date():
    a = {"biz.backlog": {"files": 400000, "deadline": "2027-01-06"}, "biz.throughput_daily": 3000}
    assert call("required_daily", a) == 400000 // 30 + 1 + 3000   # ceil(13333.3) + 3000 = 16334
    assert call("backlog_fits", a) is False

def test_backlog_fits_when_peak_is_small():
    a = {"biz.backlog": {"files": 1000, "deadline": "2027-01-06"}, "biz.throughput_daily": 3000}
    assert call("backlog_fits", a) is True

def test_backlog_deadline_passed():
    a = {"biz.backlog": {"files": 10, "deadline": "2026-12-01"}, "biz.throughput_daily": 3000}
    assert call("required_daily", a) is None and call("backlog_fits", a) is False

def test_backlog_absent_or_unknown_fits():
    assert call("backlog_fits", {"biz.backlog": None, "biz.throughput_daily": 5}) is True
    assert call("backlog_fits", {"biz.backlog": UNKNOWN, "biz.throughput_daily": 5}) is True

def test_sla_fits_arrival():
    h = lambda v, u: {"value": v, "unit": u}
    assert call("sla_fits_arrival", {"biz.freshness_sla": h(1, "hours"), "src.arrival": "batch_schedule",
                                     "src.batch_interval": h(1, "days")}) is False
    assert call("sla_fits_arrival", {"biz.freshness_sla": h(2, "days"), "src.arrival": "batch_schedule",
                                     "src.batch_interval": h(1, "days")}) is True
    assert call("sla_fits_arrival", {"biz.freshness_sla": h(30, "minutes"), "src.arrival": "one_time",
                                     "src.batch_interval": None}) is False
    assert call("sla_fits_arrival", {"biz.freshness_sla": UNKNOWN, "src.arrival": "one_time",
                                     "src.batch_interval": None}) is True

def test_reads_declared():
    assert REGISTRY["sla_fits_arrival"].reads == ("biz.freshness_sla", "src.arrival", "src.batch_interval")
    assert to_minutes({"value": 2, "unit": "hours"}) == 120.0
