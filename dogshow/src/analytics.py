"""Aggregate steps — the FK-only tables, derived from the parsed entities.

These declare table inputs, so the pipeline orders them after ``parse`` and
re-runs them whenever the upstream results/dogs fingerprints change.
"""

import polars as pl

from .meta import BreedWins, Dog, KennelStanding, Result
from .tables import breed_wins, dogs, kennel_standing, pipeline, results


def _results_with(dog_column: str) -> pl.DataFrame:
    """Every result, with a column of its dog joined in."""
    return results.collect().join(
        dogs.collect().select(Dog.dog_id, dog_column),
        left_on=Result.dog,
        right_on=Dog.dog_id,
    )


@pipeline.step(inputs=[results, dogs], outputs=[breed_wins])
def aggregate_breed_wins():
    wins = (
        _results_with(Dog.breed)
        .filter(pl.col(Result.rank) == 1)
        .group_by(Dog.breed)
        .agg(pl.len().alias(BreedWins.wins))
    )
    breed_wins.write(wins)


@pipeline.step(inputs=[results, dogs], outputs=[kennel_standing])
def aggregate_kennel_standing():
    standing = (
        _results_with(Dog.kennel)
        .filter(pl.col(Dog.kennel).is_not_null())
        .group_by(Dog.kennel)
        .agg(pl.col(Result.points).sum().alias(KennelStanding.total_points))
    )
    kennel_standing.write(standing)
