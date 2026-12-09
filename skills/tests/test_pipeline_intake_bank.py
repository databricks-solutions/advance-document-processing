import pytest
import yaml
from intake_bank import BankError, load_bank


def q(id, layer="source", type="text", **kw):
    return {"id": id, "layer": layer, "ask": "?", "why": "w", "type": type, **kw}


def make_bank(tmp_path, questions, conflicts=None, catalog=None):
    (tmp_path / "questions.yaml").write_text(yaml.safe_dump({"version": "1", "questions": questions}))
    if conflicts is not None:
        (tmp_path / "conflicts.yaml").write_text(yaml.safe_dump({"conflicts": conflicts}))
    if catalog is not None:
        (tmp_path / "catalog.yaml").write_text(yaml.safe_dump(catalog))
    return tmp_path


LOC = q("src.location", type="enum", options=[{"value": "external", "label": "External"}])


def err(tmp_path, questions, **kw):
    with pytest.raises(BankError) as e:
        load_bank(make_bank(tmp_path, questions, **kw))
    return str(e.value)


def test_loads_minimal_bank(tmp_path):
    bank = load_bank(make_bank(tmp_path, [LOC, q("biz.goal", layer="business")]))
    assert bank.by_id["src.location"].type == "enum"
    assert bank.by_id["src.location"].spec_field == "sources.location"
    assert bank.by_id["biz.goal"].source == "ask" and bank.conflicts == ()


def test_unknown_ref_names_file_and_rule(tmp_path):
    m = err(tmp_path, [LOC, q("src.b", when="src.locaton == 'x'")])
    assert "questions.yaml" in m and "src.b" in m and "src.locaton" in m


def test_forward_reference_rejected(tmp_path):
    assert "earlier" in err(tmp_path, [q("src.a", when="src.b == 'x'"), q("src.b")])


def test_prefix_must_match_layer(tmp_path):
    assert "biz.a" in err(tmp_path, [q("biz.a", layer="source")])


def test_unknown_function_rejected(tmp_path):
    assert "nope" in err(tmp_path, [LOC, q("src.b", when="fn.nope")])


def test_enum_needs_options(tmp_path):
    assert "options" in err(tmp_path, [q("src.a", type="enum")])


def test_bad_catalog_pattern_name(tmp_path):
    cat = {"patterns": [{"name": "p1", "availability": "not_built"}],
           "rules": [{"id": "r1", "when": "src.location == 'external'",
                      "adds": {"pattern": "p2", "stage": "silver"}, "reason": "x"}]}
    m = err(tmp_path, [LOC], catalog=cat)
    assert "catalog.yaml" in m and "r1" in m and "p2" in m


def test_bad_availability(tmp_path):
    m = err(tmp_path, [LOC], catalog={"patterns": [{"name": "p", "availability": "x"}]})
    assert "catalog.yaml" in m and "availability" in m


def test_duplicate_id_and_bad_type(tmp_path):
    assert "duplicate" in err(tmp_path, [q("src.a"), q("src.a")])
    assert "type" in err(tmp_path, [q("src.a", type="blob")])


def test_quantity_and_object_requirements(tmp_path):
    assert "units" in err(tmp_path, [q("src.a", type="quantity")])
    assert "fields" in err(tmp_path, [q("src.a", type="records")])


def test_conflict_validation(tmp_path):
    base = {"id": "c1", "involves": ["src.location"], "when": "src.location == 'x'",
            "check": None, "message": "m", "tradeoff": False,
            "resolutions": [{"value": "a", "label": "A", "revises": "src.location"}]}
    bank = load_bank(make_bank(tmp_path, [LOC], conflicts=[base]))
    assert bank.conflicts[0].resolutions[0].revises == "src.location"
    bad = dict(base, resolutions=[{"value": "a", "label": "A", "revises": "src.zzz"}])
    assert "src.zzz" in err(tmp_path, [LOC], conflicts=[bad])
    assert "nope" in err(tmp_path, [LOC], conflicts=[dict(base, check="nope")])
    assert "src.q" in err(tmp_path, [LOC], conflicts=[dict(base, when="src.q == 1")])


def test_dependents_transitive(tmp_path):
    bank = load_bank(make_bank(tmp_path, [
        q("src.a"), q("src.b", when="src.a == 'x'"), q("src.c", when="src.b == true")]))
    assert bank.dependents["src.a"] == {"src.b", "src.c"}
    assert bank.dependents["src.c"] == frozenset()


def test_dependents_through_function_reads(tmp_path):
    bank = load_bank(make_bank(tmp_path, [
        q("src.arrival"), q("src.batch_interval", when="fn.sla_fits_arrival")]))
    assert "src.batch_interval" in bank.dependents["src.arrival"]
    assert "src.batch_interval" not in bank.dependents["src.batch_interval"]


def _raw(tmp_path, name, text, questions=True):
    if questions:
        make_bank(tmp_path, [LOC])
    (tmp_path / name).write_text(text)
    with pytest.raises(BankError) as e:
        load_bank(tmp_path)
    return str(e.value)


@pytest.mark.parametrize("name,text,expect", [
    ("conflicts.yaml", "conflicts:\n- id: c1\n  message: m\n", "conflicts.yaml: c1: missing 'when'"),
    ("conflicts.yaml", "conflicts:\n- when: 'true'\n", "conflicts.yaml: #1: missing 'id'"),
    ("conflicts.yaml", "conflicts:\n- id: c1\n  when: 'true'\n  resolutions:\n  - label: x\n", "c1: missing 'value'"),
    ("conflicts.yaml", "conflicts:\n- id: c1\n  when: 'true'\n  resolutions: [oops]\n", "c1: each resolution"),
    ("conflicts.yaml", "conflicts: [oops]\n", "conflicts.yaml: #1"),
    ("conflicts.yaml", "conflicts: {a: 1}\n", "conflicts.yaml: -: 'conflicts' must be a list"),
    ("conflicts.yaml", "- a\n", "top level"),
    ("conflicts.yaml", "conflicts: [unclosed\n", "invalid YAML"),
    ("catalog.yaml", "rules:\n- id: r1\n  reason: x\n", "catalog.yaml: r1: missing 'when'"),
    ("catalog.yaml", "patterns:\n- availability: not_built\n", "catalog.yaml: #1: missing 'name'"),
    ("catalog.yaml", "rules:\n- id: r1\n  when: 'true'\n  adds: [oops]\n", "r1: each 'adds'"),
    ("catalog.yaml", "rules:\n- id: r1\n  when: src.nope == 1\n", "src.nope"),
])
def test_malformed_side_banks_raise_bank_error(tmp_path, name, text, expect):
    assert expect in _raw(tmp_path, name, text)


@pytest.mark.parametrize("text,expect", [
    ("version: '1'\nquestions: [oops]\n", "questions.yaml: #1"),
    ("version: '1'\nquestions: {a: 1}\n", "must be a list"),
    ("- a\n", "top level"),
    ("questions: [unclosed\n", "invalid YAML"),
    ("questions:\n- {layer: source, type: text}\n", "questions.yaml: #1"),
    ("questions:\n- {id: src.a, layer: source, type: enum, options: [{label: x}]}\n", "src.a: missing 'value'"),
])
def test_malformed_questions_raise_bank_error(tmp_path, text, expect):
    assert expect in _raw(tmp_path, "questions.yaml", text, questions=False)


def test_missing_questions_file(tmp_path):
    with pytest.raises(BankError, match="questions.yaml"):
        load_bank(tmp_path)


@pytest.mark.parametrize("name,text,expect", [
    ("catalog.yaml", "rules:\n- id: r1\n  when: 'true'\n", "catalog.yaml: r1: missing 'adds'"),
    ("catalog.yaml", "rules:\n- id: r1\n  when: 'true'\n  adds: null\n", "r1: missing 'adds'"),
    ("catalog.yaml", "rules:\n- id: r1\n  when: 'true'\n  adds: []\n", "r1: missing 'adds'"),
    ("catalog.yaml", "rules:\n- id: r1\n  when: true\n  adds: {gap: x}\n", "catalog.yaml: r1: 'when' must be a string"),
    ("conflicts.yaml", "conflicts:\n- id: c1\n  when: true\n", "conflicts.yaml: c1: 'when' must be a string"),
    ("conflicts.yaml", "conflicts:\n- id: c1\n  when: 'true'\n  involves: 5\n", "c1: 'involves' must be a list"),
    ("conflicts.yaml", "conflicts:\n- id: c1\n  when: 'true'\n  resolutions: 5\n", "c1: 'resolutions' must be a list"),
    ("conflicts.yaml", "conflicts:\n- id: c1\n  when: 'true'\n  resolutions: [{value: a, records: 5}]\n", "'records' must be a mapping"),
])
def test_scalar_and_non_string_when_in_side_banks(tmp_path, name, text, expect):
    assert expect in _raw(tmp_path, name, text)


@pytest.mark.parametrize("text,expect", [
    ("questions:\n- {id: src.a, layer: source, type: enum, options: 5}\n", "src.a: 'options' must be a list"),
    ("questions:\n- {id: src.a, layer: source, type: quantity, units: 5}\n", "src.a: 'units' must be a list"),
    ("questions:\n- {id: src.a, layer: source, type: object, fields: [x]}\n", "src.a: 'fields' must be a mapping"),
    ("questions:\n- {id: src.a, layer: source, type: text, when: true}\n", "questions.yaml: src.a: 'when' must be a string"),
    ("questions:\n- {layer: source, type: text}\n", "questions.yaml: #1: missing 'id'"),
])
def test_scalar_shapes_in_questions(tmp_path, text, expect):
    assert expect in _raw(tmp_path, "questions.yaml", text, questions=False)
