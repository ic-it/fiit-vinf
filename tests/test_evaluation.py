"""Focused checks for complete labels and honest top-k denominators."""

import math
import unittest
from datetime import UTC, datetime

from vinf_core.models import VinfError
from vinf_lucene.models import Comparison, ComparisonCase, InputArtifact, MeasuredRun

from vinf.evaluation import (
    EvaluationCase,
    Judgment,
    Judgments,
    Protocol,
    Snapshot,
    assess,
)


class EvaluationChecks(unittest.TestCase):
    def test_thematic_unknown_bounds_and_pooled_graded_discount(self):
        from vinf.google_evaluation import metrics

        unknown = metrics("g", "web", [1, None, 0, None, 1], [1, None, 0, None, 1])
        self.assertEqual((unknown.precision_lower, unknown.precision_upper), (0, 0.4))
        self.assertEqual((unknown.hit_lower, unknown.hit_upper), (0, 1))
        self.assertIsNone(unknown.pooled_ndcg)
        known = metrics("g", "local", [1, 2], [1, 2, 2])
        self.assertEqual(known.precision_lower, 0.2)
        self.assertEqual(known.hit_lower, 1)
        self.assertAlmostEqual(
            known.pooled_ndcg,
            (1 + 3 / math.log2(3)) / (3 + 3 / math.log2(3) + 1 / math.log2(4)),
        )

    def test_structured_reference_metrics_and_exclusions(self):
        from vinf_core.records import SpeciesRecord, Taxonomy

        from vinf.benchmark import FactRule, reference_metric

        metric = reference_metric("f1", "check", ("other", "target"), {"target"}, 10)
        self.assertEqual(metric.precision_at_k, 0.1)
        self.assertEqual(metric.recall_at_k, 1)
        self.assertAlmostEqual(metric.ndcg_at_k, 1 / math.log2(3))
        record = SpeciesRecord(
            profile="test",
            source_name="test",
            scientific_name="Test fish",
            species_key="test fish",
            taxonomy=Taxonomy(),
            environments=("marine", "freshwater"),
        )
        self.assertTrue(FactRule(environments=("marine",)).matches(record))
        self.assertFalse(
            FactRule(
                environments=("marine",), exclude_environments=("freshwater",)
            ).matches(record)
        )

    def setUp(self):
        self.case = EvaluationCase(
            id="q1",
            task="discovery",
            query="cave blind",
            question="Find blind cave fish",
            description="Require both properties.",
            criterion="Both facts must apply to the returned species.",
        )
        self.protocol = Protocol(description="Small check", cases=(self.case,))
        self.snapshot = Snapshot(
            protocol_sha256="test",
            evidence_sha256="test",
            comparison=Comparison(
                created_at=datetime.now(UTC),
                old_index=InputArtifact(path="old", sha256="test"),
                lucene_index=InputArtifact(path="new", sha256="test"),
                documents=2,
                top_k=5,
                repetitions=1,
                cases=(
                    ComparisonCase(
                        question=self.case.question,
                        description=self.case.description,
                        query=self.case.query,
                        runs=(
                            MeasuredRun(
                                engine="test",
                                total_matches=2,
                                median_ms=1,
                                top_source_ids=("1", "2"),
                                top_names=("Species one", "Species two"),
                            ),
                        ),
                        old_vs_lucene_fishbase_overlap=0,
                        old_vs_lucene_enriched_overlap=0,
                    ),
                ),
            ),
        )
        self.labels = Judgments(
            assessed_on="2026-12-01",
            method="Inspect source facts",
            labels=(
                Judgment(
                    case_id="q1",
                    source_id="1",
                    relevant=True,
                    reason="Both required facts occur in its own description.",
                ),
                Judgment(
                    case_id="q1",
                    source_id="2",
                    relevant=False,
                    reason="Blind refers to a different organism in this description.",
                ),
            ),
        )

    def test_fixed_denominator_and_lookup_identity(self):
        self.assertEqual(
            assess(self.protocol, self.snapshot, self.labels)[0].value, 1 / 5
        )
        lookup = self.case.model_copy(
            update={"task": "lookup", "expected_source_id": "2"}
        )
        metrics = assess(
            Protocol(description="Lookup", cases=(lookup,)),
            self.snapshot,
            self.labels.model_copy(update={"labels": ()}),
        )
        self.assertEqual(metrics[0].value, 0)
        self.assertEqual(metrics[0].metric, "Hit@1")

    def test_missing_duplicate_and_unused_labels_are_rejected(self):
        for values in (
            self.labels.labels[:1],
            self.labels.labels + self.labels.labels[:1],
            self.labels.labels
            + (self.labels.labels[0].model_copy(update={"source_id": "3"}),),
        ):
            with self.subTest(values=values), self.assertRaises(VinfError):
                assess(
                    self.protocol,
                    self.snapshot,
                    self.labels.model_copy(update={"labels": values}),
                )
