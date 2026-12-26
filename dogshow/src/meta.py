"""The dogshow star schema.

Rich enough to exercise the whole metadata surface: a nullable scalar
(``Breed.origin``), a nullable foreign key (``Dog.kennel``), single-column
indexes, and two FK-only aggregate tables with no index of their own.

Fields are declared as ``Col``, so each one is also its column name:
``Dog.breed`` is ``"breed__breed_id"``. Plain annotations (``breed: Breed``)
declare the same fields.
"""

from datetime import datetime
from typing import Annotated

from datazimmer import Col, Entity, Index


class Breed(Entity):
    """A recognized dog breed."""

    breed_id = Col(Annotated[str, Index])
    name = Col(str)
    group = Col(str)
    origin = Col(str | None)


class Kennel(Entity):
    """A breeder/owner organization."""

    kennel_id = Col(Annotated[str, Index])
    name = Col(str)
    country = Col(str)


class Dog(Entity):
    """A competing dog."""

    dog_id = Col(Annotated[str, Index])
    name = Col(str)
    breed = Col(Breed)
    kennel = Col(Kennel | None)
    weight_kg = Col(float)
    born_on = Col(datetime)


class Show(Entity):
    """A dog show event."""

    show_id = Col(Annotated[str, Index])
    held_on = Col(datetime)
    city = Col(str)
    country = Col(str)


class Result(Entity):
    """A dog's placement at a show."""

    result_id = Col(Annotated[str, Index])
    dog = Col(Dog)
    show = Col(Show)
    rank = Col(int)
    points = Col(float)


class BreedWins(Entity):
    """First-place finishes per breed (aggregate, FK-only)."""

    breed = Col(Breed)
    wins = Col(int)


class KennelStanding(Entity):
    """Total points per kennel (aggregate, FK-only)."""

    kennel = Col(Kennel)
    total_points = Col(float)
