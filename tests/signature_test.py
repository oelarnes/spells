import polars as pl

from spells import ColSpec, ColType, cache, summon
from spells.columns import get_specs
from spells.draft_data import _hydrate_col_defs, get_names
from spells.enums import EventType, View

# A per-card column whose expression depends on each card's rarity
RARES_SEEN = ColSpec(
    col_type=ColType.NAME_SUM,
    expr=lambda name, card_context: pl.col(f"pack_card_{name}")
    * (1 if card_context[name]["rarity"] == "rare" else 0),
)


def signature() -> str:
    specs = {**get_specs(), "rares_seen": RARES_SEEN}
    defs = _hydrate_col_defs("TST", specs, None, None, EventType.PREMIER)
    return defs["rares_seen"].signature


def make_last_card_rare() -> None:
    fp = cache.data_file_path("TST", View.CARD)
    cards = pl.read_parquet(fp)
    last = cards["name"][-1]
    cards.with_columns(
        pl.when(pl.col("name") == last)
        .then(pl.lit("rare"))
        .otherwise(pl.col("rarity"))
        .alias("rarity")
    ).write_parquet(fp)
    get_names.cache_clear()


def test_a_per_card_signature_covers_every_card_not_just_the_first(fake_draft_sets):
    before = signature()
    make_last_card_rare()
    assert signature() != before


def test_summon_misses_the_cache_when_a_later_card_changes(fake_draft_sets):
    summon("TST", columns=["rares_seen"], extensions={"rares_seen": RARES_SEEN})
    make_last_card_rare()
    summon("TST", columns=["rares_seen"], extensions={"rares_seen": RARES_SEEN})

    assert len(list((fake_draft_sets / "cache" / "TST").iterdir())) == 2
