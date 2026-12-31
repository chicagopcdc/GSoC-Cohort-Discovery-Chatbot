import sys
from pathlib import Path

import pytest

_BACKEND = Path(__file__).resolve().parents[1] / "backend"
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

from services.filter_rewriter import propagate_disease_phase
from services.schema_loader import FieldSpec, SchemaIndex
from services.term_normalizer import FieldPlacement, NormalizedQuery, RecognizedTerm


@pytest.fixture
def schema():
    path = "tumor_assessments"
    return SchemaIndex({
        (path, "tumor_site"): FieldSpec("tumor_site", "enum", ("Skin",), parent_path=path),
        (path, "disease_phase"): FieldSpec(
            "disease_phase", "enum", ("Initial Diagnosis", "Relapse"), parent_path=path
        ),
    })


def _query(text, *phases):
    placement = FieldPlacement("disease_phase", "tumor_assessments")
    terms = [
        RecognizedTerm(value, (placement,), (0, 0), negated) for value, negated in phases
    ]
    return NormalizedQuery(text, terms, [], [])


def _wire(*extra):
    return {"nested": {
        "path": "tumor_assessments",
        "AND": [{"IN": {"tumor_site": ["Skin"]}}, *extra],
    }}


def test_a_requested_phase_is_added_to_the_nested_filter(schema):
    nq = _query("skin tumors at relapse", ("Relapse", False))

    got = propagate_disease_phase(_wire(), nq, schema)

    assert got == _wire({"IN": {"disease_phase": ["Relapse"]}})


@pytest.mark.parametrize("extra", [(), ({"!=": {"disease_phase": "Relapse"}},)])
def test_an_excluded_phase_is_not_added(schema, extra):
    nq = _query("skin tumors but not at relapse", ("Relapse", True))

    got = propagate_disease_phase(_wire(*extra), nq, schema)

    assert got == _wire(*extra)


def test_an_excluded_phase_does_not_hide_the_requested_one(schema):
    nq = _query(
        "skin tumors at initial diagnosis, not relapse",
        ("Initial Diagnosis", False),
        ("Relapse", True),
    )

    got = propagate_disease_phase(_wire(), nq, schema)

    assert got == _wire({"IN": {"disease_phase": ["Initial Diagnosis"]}})
