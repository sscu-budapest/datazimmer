"""The step that turns collected pages into typed entity tables.

``dz collect`` drives aswan (``DogFederation`` in ``collection``); ``parse``
reshapes the parsed events the depot holds into the breed/kennel/dog/show/result
tables. Its input is the collector itself, fingerprinted by the depot's saved
runs, so a new collection re-runs it and an unchanged depot is never read to
find out. The raw events stay in aswan's versioned, content-addressed depot —
datazimmer owns only the typed side of the boundary.
"""

from datetime import datetime

import polars as pl

from .collection import (
    BreedPageHandler,
    DogFederation,
    KennelHandler,
    ResultFeedHandler,
    ShowScheduleHandler,
    get_collector,
)
from .meta import Breed, Dog, Result, Show
from .tables import breeds, dogs, kennels, pipeline, results, shows


@pipeline.step(inputs=[DogFederation], outputs=[breeds, kennels, dogs, shows, results])
def parse():
    col = get_collector()

    breed_events = [e.content for e in col.events(BreedPageHandler)]
    breeds.write(
        pl.DataFrame(
            [
                {
                    Breed.breed_id: ev["breed_id"],
                    Breed.name: ev["name"],
                    Breed.group: ev["group"],
                    Breed.origin: ev["origin"],
                }
                for ev in breed_events
            ]
        )
    )
    dogs.write(
        pl.DataFrame(
            [
                {
                    Dog.dog_id: d["dog_id"],
                    Dog.name: d["name"],
                    Dog.breed: ev["breed_id"],
                    Dog.kennel: d["kennel_id"],
                    Dog.weight_kg: d["weight_kg"],
                    Dog.born_on: datetime.fromisoformat(d["born_on"]),
                }
                for ev in breed_events
                for d in ev["dogs"]
            ]
        )
    )

    kennels.write(
        pl.DataFrame([k for e in col.events(KennelHandler) for k in e.content])
    )

    shows.write(
        pl.DataFrame(
            [
                {
                    Show.show_id: s["show_id"],
                    Show.held_on: datetime.fromisoformat(s["held_on"]),
                    Show.city: s["city"],
                    Show.country: s["country"],
                }
                for e in col.events(ShowScheduleHandler)
                for s in e.content
            ]
        )
    )

    results.purge()  # the record writer appends
    with results.get_record_writer() as writer:
        for e in col.events(ResultFeedHandler):
            for r in e.content:
                writer.add_to_batch(
                    {
                        Result.result_id: r["result_id"],
                        Result.dog: r["dog_id"],
                        Result.show: r["show_id"],
                        Result.rank: r["rank"],
                        Result.points: r["points"],
                    }
                )
