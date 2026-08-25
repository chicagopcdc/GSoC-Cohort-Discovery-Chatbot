import json
import sys
from pathlib import Path


def _find_upwards(relative: str) -> Path:
    here = Path(__file__).resolve()
    for parent in here.parents:
        candidate = parent / relative
        if candidate.exists():
            return candidate
    raise FileNotFoundError(f"could not find {relative} above {here}")


_SERVICES = _find_upwards("backend/services")
if str(_SERVICES.parent) not in sys.path:
    sys.path.insert(0, str(_SERVICES.parent))

from types import SimpleNamespace

from services.filter_generator import (
    FilterGenerator,
    GeneratorConfig,
    _enforce_resolved_numeric_bounds,
    _is_removal_edit,
    _merge_updated_filter,
)
from services.schema_loader import FieldSpec, SchemaIndex
from services.term_normalizer import (
    FieldPlacement,
    NormalizedQuery,
    NumericConstraint,
    RecognizedTerm,
)


def test_without_constraint_is_not_treated_as_filter_removal():
    assert not _is_removal_edit("also include patients without relapse")


def test_explicit_filter_removal_is_still_detected():
    assert _is_removal_edit("remove the sex restriction")


def test_updated_filter_preserves_top_level_and_merges_same_nested_path():
    current = {
        "AND": [
            {"IN": {"consortium": ["INRG"]}},
            {"IN": {"sex": ["Female"]}},
            {"nested": {"path": "tumor_assessments", "AND": [
                {"IN": {"tumor_site": ["Bone"]}},
            ]}},
        ]
    }
    addition = {"nested": {"path": "tumor_assessments", "AND": [
        {"IN": {"tumor_classification": ["Metastatic"]}},
        {"IN": {"disease_phase": ["Relapse"]}},
    ]}}

    assert _merge_updated_filter(current, addition) == {
        "AND": [
            {"IN": {"consortium": ["INRG"]}},
            {"IN": {"sex": ["Female"]}},
            {"nested": {"path": "tumor_assessments", "AND": [
                {"IN": {"tumor_site": ["Bone"]}},
                {"IN": {"tumor_classification": ["Metastatic"]}},
                {"IN": {"disease_phase": ["Relapse"]}},
            ]}},
        ]
    }


def test_updated_filter_does_not_duplicate_an_or_bodied_nested_clause():
    """An OR-bodied nested clause is still a nested clause.

    Anchored multi-value requests ("Stage 4 or Stage M at initial diagnosis")
    build `nested.OR`. A later edit re-emits that clause, and if the merge does
    not recognise the OR body it keeps the old copy *and* appends the new one,
    so the filter grows a duplicate on every edit.
    """
    staging = {"nested": {"path": "stagings", "OR": [
        {"AND": [
            {"IN": {"stage": ["Stage 4"]}},
            {"IN": {"disease_phase": ["Initial Diagnosis"]}},
        ]},
        {"AND": [
            {"IN": {"stage": ["Stage M"]}},
            {"IN": {"disease_phase": ["Initial Diagnosis"]}},
        ]},
    ]}}
    current = {"AND": [{"IN": {"consortium": ["INRG"]}}, staging]}
    addition = {"AND": [staging, {"IN": {"sex": ["Male"]}}]}

    merged = _merge_updated_filter(current, addition)

    staging_clauses = [c for c in merged["AND"] if "nested" in c]
    assert len(staging_clauses) == 1, "the OR-bodied nested clause was duplicated"
    assert merged == {"AND": [
        {"IN": {"consortium": ["INRG"]}},
        staging,
        {"IN": {"sex": ["Male"]}},
    ]}


def test_updated_filter_replaces_an_existing_condition_for_the_same_field():
    current = {"AND": [
        {"IN": {"consortium": ["INRG"]}},
        {"IN": {"sex": ["Female"]}},
    ]}
    addition = {"IN": {"sex": ["Male"]}}

    assert _merge_updated_filter(current, addition) == {
        "AND": [
            {"IN": {"consortium": ["INRG"]}},
            {"IN": {"sex": ["Male"]}},
        ]
    }


def _nq(*ranges):
    """A normalized query carrying only the resolver's numeric ranges."""
    resolved = []
    for item in ranges:
        field, value, op, *rest = item
        resolved.append(SimpleNamespace(
            field=field,
            value=value,
            op=op,
            path=rest[0] if rest else None,
        ))
    return SimpleNamespace(ranges=resolved)


class TestResolvedNumericBoundsAreAuthoritative:
    """The resolver decides a numeric bound: its field, its converted value and
    its operator. The model's only job is to place that bound in the filter.

    Two things go wrong when it does not. Asked for "the young patients", where
    the resolver found no number at all, it wrote age_at_tumor_assessment >= 0 --
    a bound that excludes nobody, which then persisted into the session. And
    asked for "older than 10 years", where the resolver said GT 3652, it wrote
    GTE 3652; discarding that mismatch threw away a correct constraint and
    returned the whole consortium instead.

    So a bound the resolver produced is corrected to its wording, and only a
    bound it never produced is dropped.
    """

    def test_a_bound_the_resolver_never_produced_is_dropped(self):
        wire = {"nested": {"path": "tumor_assessments", "AND": [
            {"GTE": {"age_at_tumor_assessment": 0}},
        ]}}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire, _nq()
        )

        assert cleaned is None
        assert dropped == ("age_at_tumor_assessment GTE 0",)
        assert corrected == ()
        assert missing == ()

    def test_a_matching_bound_is_left_alone(self):
        wire = {"AND": [
            {"IN": {"consortium": ["INSTRuCT"]}},
            {"nested": {"path": "tumor_assessments", "AND": [
                {"LT": {"age_at_tumor_assessment": 1827}},
            ]}},
        ]}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire,
            _nq(("age_at_tumor_assessment", 1827, "lt", "tumor_assessments")),
        )

        assert cleaned == wire
        assert (dropped, corrected, missing) == ((), (), ())

    def test_a_widened_boundary_is_corrected_not_discarded(self):
        """GT and GTE differ by exactly the boundary subject, so the model may not
        choose between them -- but the constraint itself is the resolver's and
        must survive."""
        wire = {"nested": {"path": "tumor_assessments", "AND": [
            {"GTE": {"age_at_tumor_assessment": 3652}},
        ]}}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire,
            _nq(("age_at_tumor_assessment", 3652, "gt", "tumor_assessments")),
        )

        assert cleaned == {"nested": {"path": "tumor_assessments", "AND": [
            {"GT": {"age_at_tumor_assessment": 3652}},
        ]}}
        assert corrected == ("age_at_tumor_assessment GTE 3652 -> GT 3652",)
        assert dropped == ()
        assert missing == ()

    def test_a_reversed_direction_is_corrected_too(self):
        """A request for "under 5" arriving as ">= 5" inverts the cohort.

        The number is the resolver's, so the operator is restored rather than
        the bound lost.
        """
        wire = {"nested": {"path": "tumor_assessments", "AND": [
            {"GTE": {"age_at_tumor_assessment": 1827}},
        ]}}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire,
            _nq(("age_at_tumor_assessment", 1827, "lt", "tumor_assessments")),
        )

        assert cleaned == {"nested": {"path": "tumor_assessments", "AND": [
            {"LT": {"age_at_tumor_assessment": 1827}},
        ]}}
        assert corrected == ("age_at_tumor_assessment GTE 1827 -> LT 1827",)
        assert dropped == ()
        assert missing == ()

    def test_an_invented_bound_goes_while_a_resolved_one_stays(self):
        wire = {"nested": {"path": "tumor_assessments", "AND": [
            {"GTE": {"age_at_tumor_assessment": 0}},
            {"LT": {"age_at_tumor_assessment": 1827}},
        ]}}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire,
            _nq(("age_at_tumor_assessment", 1827, "lt", "tumor_assessments")),
        )

        assert cleaned == {"nested": {"path": "tumor_assessments", "AND": [
            {"LT": {"age_at_tumor_assessment": 1827}},
        ]}}
        assert dropped == ("age_at_tumor_assessment GTE 0",)
        assert corrected == ()
        assert missing == ()

    def test_enum_conditions_are_never_touched(self):
        """Mapping wording onto a schema value is the model's job, unlike numbers."""
        wire = {"AND": [
            {"IN": {"consortium": ["INRG"]}},
            {"nested": {"path": "histologies", "AND": [
                {"IN": {"histology": ["Neuroblastoma (Schwannian Stroma-Poor)"]}},
            ]}},
        ]}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire, _nq()
        )

        assert cleaned == wire
        assert (dropped, corrected, missing) == ((), (), ())

    def test_surviving_siblings_keep_the_cohort(self):
        wire = {"AND": [
            {"IN": {"sex": ["Male"]}},
            {"GTE": {"age_at_censor_status": 0}},
        ]}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire, _nq()
        )

        assert cleaned == {"AND": [{"IN": {"sex": ["Male"]}}]}
        assert dropped == ("age_at_censor_status GTE 0",)
        assert corrected == ()
        assert missing == ()

    def test_an_ambiguous_value_is_not_guessed(self):
        """Both bounds on the same number give no single operator to restore."""
        wire = {"AND": [{"GT": {"year_at_disease_phase": 2003}}]}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire,
            _nq(("year_at_disease_phase", 2003, "gte"),
                ("year_at_disease_phase", 2003, "lte")))

        assert cleaned is None
        assert dropped == ("year_at_disease_phase GT 2003",)
        assert corrected == ()
        assert missing == (
            "year_at_disease_phase GTE 2003 at subject level",
            "year_at_disease_phase LTE 2003 at subject level",
        )

    def test_an_omitted_resolver_bound_is_reported(self):
        wire = {"IN": {"consortium": ["INRG"]}}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire,
            _nq(("age_at_tumor_assessment", 3652, "gt", "tumor_assessments")),
        )

        assert cleaned == wire
        assert (dropped, corrected) == ((), ())
        assert missing == (
            "age_at_tumor_assessment GT 3652 under tumor_assessments",
        )


class _FixedNormalizer:
    def __init__(self, normalized):
        self.normalized = normalized

    def normalize(self, _query):
        return self.normalized


class _EmptyRetriever:
    def retrieve(self, _query, *, top_k):
        return []


def _generator_for_numeric_repair(outputs):
    schema = SchemaIndex({
        (None, "consortium"): FieldSpec(
            "consortium", "enum", ("INRG",), "Consortium", None
        ),
        ("tumor_assessments", "age_at_tumor_assessment"): FieldSpec(
            "age_at_tumor_assessment",
            "number",
            (),
            "Age in days at tumor assessment",
            "tumor_assessments",
        ),
    })
    normalized = NormalizedQuery(
        text="INRG patients older than 10 years at tumor assessment",
        terms=[RecognizedTerm(
            "INRG", (FieldPlacement("consortium", None),), (0, 4)
        )],
        ranges=[NumericConstraint(
            op="gt",
            value=3652,
            unit="days",
            quantity="age",
            span=(20, 33),
            field="age_at_tumor_assessment",
            path="tumor_assessments",
        )],
        negations=[],
    )
    calls = []

    def chat_fn(messages, _response_format):
        calls.append(messages)
        return outputs[len(calls) - 1]

    generator = FilterGenerator(
        schema,
        _FixedNormalizer(normalized),
        _EmptyRetriever(),
        config=GeneratorConfig(
            max_attempts=len(outputs), use_strict_schema=False
        ),
        chat_fn=chat_fn,
    )
    return generator, calls


_INRG_ONLY = json.dumps({
    "filter": {"op": "IN", "field": "consortium", "values": ["INRG"]}
})
_INRG_WITH_AGE = json.dumps({
    "filter": {
        "op": "AND",
        "clauses": [
            {"op": "IN", "field": "consortium", "values": ["INRG"]},
            {
                "op": "nested",
                "path": "tumor_assessments",
                "body": {
                    "op": "AND",
                    "clauses": [{
                        "op": "GT",
                        "field": "age_at_tumor_assessment",
                        "value": 3652,
                    }],
                },
            },
        ],
    }
})


class TestMissingResolvedNumericBounds:
    def test_an_omission_enters_repair_instead_of_returning_a_broad_filter(self):
        generator, calls = _generator_for_numeric_repair(
            [_INRG_ONLY, _INRG_WITH_AGE]
        )

        result = generator.generate(
            "INRG patients older than 10 years at tumor assessment"
        )

        assert result.ok
        assert result.attempts == 2
        assert result.wire == {
            "AND": [
                {"IN": {"consortium": ["INRG"]}},
                {"nested": {"path": "tumor_assessments", "AND": [
                    {"GT": {"age_at_tumor_assessment": 3652}},
                ]}},
            ]
        }
        assert "missing_resolved_numeric_bound" in calls[1][-1]["content"]

    def test_a_repeated_omission_fails_instead_of_returning_inrg_only(self):
        generator, _calls = _generator_for_numeric_repair([_INRG_ONLY])

        result = generator.generate(
            "INRG patients older than 10 years at tumor assessment"
        )

        assert not result.ok
        assert result.wire is None
        assert result.validation.issues[0].code == "missing_resolved_numeric_bound"

    def test_the_same_field_and_value_on_the_wrong_path_is_not_corrected(self):
        wire = {"nested": {"path": "diagnoses", "AND": [
            {"GTE": {"age_at_tumor_assessment": 3652}},
        ]}}

        cleaned, dropped, corrected, missing = _enforce_resolved_numeric_bounds(
            wire,
            _nq(("age_at_tumor_assessment", 3652, "gt", "tumor_assessments")),
        )

        assert cleaned is None
        assert dropped == ("age_at_tumor_assessment GTE 3652",)
        assert corrected == ()
        assert missing == (
            "age_at_tumor_assessment GT 3652 under tumor_assessments",
        )
