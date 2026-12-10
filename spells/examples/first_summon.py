"""What spells knows about the data you have.

Run it with `python first_summon.py`, then change something and run it again.
`columns` are what you want measured, `group_by` is what you want them measured
across; every name comes from `spells.enums.ColName`.
"""

from spells import inventory, summon
from spells.enums import ColName, EventType


def event_types_by_set(inv: inventory.Inventory) -> dict[str, list[EventType]]:
    """Each downloaded set, mapped to the event types it actually has.

    `dataset_event_type` takes whichever shape suits the question. Leave it out
    entirely for each set's Premier draft data, pass a list to ask every set for the same
    ones, or pass a mapping like this one to give each set its own.
    """
    by_set = {
        set_inv.set_code: sorted(
            (e for e, files in set_inv.events.items() if files.is_complete), key=str
        )
        for set_inv in inv.sets.values()
        if set_inv.has_external
    }
    return {code: events for code, events in by_set.items() if events}


def main() -> None:
    by_set = event_types_by_set(inventory.scan())
    if not by_set:
        print("No sets downloaded yet. Run `spells` to get some.")
        return

    df = summon(
        sorted(by_set),
        columns=[ColName.NUM_TAKEN, ColName.NUM_GAMES],
        group_by=[ColName.EXPANSION, ColName.DATASET_EVENT_TYPE],
        dataset_event_type=by_set,
    )
    print(df.sort([ColName.EXPANSION, ColName.DATASET_EVENT_TYPE]))


if __name__ == "__main__":
    main()
