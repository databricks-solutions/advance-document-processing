import pytest
from intake_rules import UNKNOWN, RuleError, compile_rule, render_template

ENV = {"src.location": "external", "prof.file_types": ["pdf", "email_msg"],
       "biz.backlog": {"files": 400000, "deadline": "2027-03-01"},
       "gt.level": UNKNOWN, "biz.accuracy_target": "none", "stage.goal": None,
       "test": {"classify_first_n": {"n": 2, "agreement": 0.97}}}
FNS = {"backlog_fits": lambda: False}


@pytest.mark.parametrize("expr,expected", [
    ("src.location == 'external'", True),
    ("'email_msg' in prof.file_types", True),
    ("'excel' not in prof.file_types", True),
    ("biz.backlog.files > 100000", True),
    ("biz.backlog.missing == none", True),
    ("gt.level == 'none'", False),
    ("gt.level != 'none'", False),
    ("gt.level == unknown", True),
    ("not gt.level", False),
    ("gt.level in ['none', 'low_quality']", False),
    ("biz.accuracy_target >= 95", False),
    ("'x' in stage.goal", False),
    ("not fn.backlog_fits", True),
    ("test.classify_first_n.agreement >= 0.95", True),
    ("test.precision_vs_standard.gain > 0", False),
    ("src.location == 'external' and (gt.level == 'none' or true)", True),
])
def test_evaluate(expr, expected):
    assert compile_rule(expr).evaluate(ENV, FNS) is expected


@pytest.mark.parametrize("expr", ["__import__('os')", "src.location.__class__", "len(prof.file_types)",
                                  "prof.file_types[0]", "1 + 2", "lambda: 1", "foo", "[x for x in y]"])
def test_rejects(expr):
    with pytest.raises(RuleError):
        compile_rule(expr)


def test_refs_and_fns():
    r = compile_rule("biz.backlog.deadline != none and fn.backlog_fits and test.x.y > 1 and gt.level == unknown")
    assert r.refs == {"biz.backlog", "gt.level"}
    assert r.fns == {"backlog_fits"}


def test_render_template():
    assert render_template("by {biz.backlog.deadline}, labels {gt.level}, ok {fn.backlog_fits}", ENV, FNS) \
        == "by 2027-03-01, labels unknown, ok no"


def test_render_template_formats_values_for_people():
    env = {"stage.pii": ["pii", "pci"], "stage.reconcile": False, "stage.reasoning_fields": True,
           "biz.freshness_sla": {"value": 1, "unit": "hours"}, "src.batch_interval": {"value": 24, "unit": "hours"},
           "prof.file_size": {"max_mb": 120, "count_over_100mb": 2}, "gt.level": UNKNOWN, "stage.goal": None}
    out = render_template("{stage.pii}|{stage.reconcile}|{stage.reasoning_fields}|{biz.freshness_sla}|"
                          "{src.batch_interval}|{prof.file_size}|{gt.level}|{stage.goal}", env, {})
    assert out == "pii, pci|no|yes|1 hour|24 hours|max_mb=120, count_over_100mb=2|unknown|none"


def test_render_template_uses_option_labels():
    env = {"src.external_system": "s3_gcs_adls", "stage.pii": ["pii", "phi"]}
    labels = {"src.external_system": {"s3_gcs_adls": "Cloud storage (S3, GCS, or ADLS)"}, "stage.pii": {"pii": "PII"}}
    assert render_template("in {src.external_system}: {stage.pii}", env, {}, labels) \
        == "in Cloud storage (S3, GCS, or ADLS): PII, phi"
    assert render_template("{fn.n}", {}, {"n": lambda: 16334}, labels) == "16334"
