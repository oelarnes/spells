"""
Tests for sealed datasets.

17Lands publishes Sealed, TradSealed and, from TRK on, SealedCombined (Sealed,
Arena Direct and Qualifier play-in events together) with game data but no
draft data: a sealed pool isn't drafted.
"""

import datetime

import pytest

from spells import cards, external, inventory, summon, wizard
from spells.catalog import Catalog, Dataset
from spells.enums import EventType
from spells.inventory import AnomalyKind
from tests.conftest import FAKE_CARD_NAMES, _make_game_row, _write_set_parquets
from tests.external_test import _held, record_io, set_dir  # noqa: F401

SEALED = EventType.SEALED
COMBINED = EventType.SEALED_COMBINED


@pytest.fixture
def sealed_set(tmp_path, monkeypatch):
    """SLD published as SealedCombined: two Sealed games, one Arena Direct game."""
    monkeypatch.setenv("SPELLS_DATA_HOME", str(tmp_path))
    first = FAKE_CARD_NAMES[0]
    rows = [
        _make_game_row("SLD", "s1", 1, 1, deck={first: 2}, event_type="Sealed"),
        _make_game_row("SLD", "s1", 1, 2, won=False, event_type="Sealed"),
        _make_game_row(
            "SLD", "a1", 1, 1, deck={first: 1}, event_type="ArenaDirect_Sealed"
        ),
    ]
    _write_set_parquets(
        tmp_path / "external", "SLD", None, game_rows=rows, event_type=COMBINED
    )
    return tmp_path


def test_card_names_come_from_the_game_file(sealed_set):
    assert cards.names_from_parquet("SLD", COMBINED) == FAKE_CARD_NAMES


def test_games_are_counted_by_queue(sealed_set):
    df = summon(
        "SLD",
        ["num_games", "num_won"],
        group_by=["event_type"],
        dataset_event_type=COMBINED,
    )
    assert df.sort("event_type").rows() == [
        ("ArenaDirect_Sealed", 1, 1),
        ("Sealed", 2, 1),
    ]


def test_card_game_columns_work(sealed_set):
    df = summon("SLD", ["num_gp"], dataset_event_type=COMBINED)
    assert dict(df.rows())[FAKE_CARD_NAMES[0]] == 3


def test_a_draft_column_is_refused_plainly(sealed_set):
    with pytest.raises(ValueError, match="no draft data"):
        summon("SLD", ["num_taken"], dataset_event_type=COMBINED)


def test_a_queue_is_kept_with_filter_spec(sealed_set):
    df = summon(
        "SLD",
        ["num_games"],
        group_by=["dataset_event_type"],
        dataset_event_type=COMBINED,
        filter_spec={"event_type": "ArenaDirect_Sealed"},
    )
    assert df.rows() == [("SealedCombined", 1)]


def test_asking_for_a_sealed_queue_as_a_dataset_points_to_filter_spec(sealed_set):
    with pytest.raises(ValueError, match="filter_spec"):
        summon("SLD", ["num_games"], dataset_event_type="ArenaDirect_Sealed")


def test_set_context_comes_from_the_games(sealed_set, monkeypatch):
    monkeypatch.setattr(external, "RELEASE_DAY_MIN_GAMES", 0)
    context = sealed_set / "external" / "SLD" / "SLD_SealedCombined_context.parquet"
    context.unlink()

    external.get_set_context("SLD", COMBINED, booster_sets=[])

    import polars as pl

    row = pl.read_parquet(context).row(0, named=True)
    assert row["release_date"] == datetime.date(2026, 1, 1)
    assert row["picks_per_pack"] is None


# ---------------------------------------------------------------------------
# Adding and holding sealed data
# ---------------------------------------------------------------------------


def _hold_sealed(set_dir, event_type):  # noqa: F811
    for view in ("game", "context"):
        (set_dir / f"TST_{event_type}_{view}.parquet").write_bytes(b"x")


def test_adding_sealed_downloads_only_games(record_io, set_dir):  # noqa: F811
    external._add("TST", event_type=COMBINED)
    assert [view for _, view, _ in record_io["download"]] == ["game"]
    assert record_io["card"] and record_io["context"]


def test_adding_combined_sealed_drops_the_plain_sealed_dataset(
    record_io,  # noqa: F811
    set_dir,  # noqa: F811
):
    _hold_sealed(set_dir, SEALED)
    _hold_sealed(set_dir, COMBINED)

    external._add("TST", event_type=COMBINED)

    assert _held(set_dir) == [
        "TST_SealedCombined_context.parquet",
        "TST_SealedCombined_game.parquet",
        "TST_card.parquet",
    ]


def test_a_sealed_dataset_is_complete_without_draft_data(set_dir):  # noqa: F811
    _hold_sealed(set_dir, COMBINED)
    inv = inventory.scan()

    assert inv.sets["TST"].events[COMBINED].is_complete
    assert not inv.sets["TST"].anomalies


def test_a_sealed_dataset_missing_its_games_is_incomplete(set_dir):  # noqa: F811
    (set_dir / "TST_Sealed_context.parquet").write_bytes(b"x")

    (anomaly,) = inventory.scan().sets["TST"].anomalies
    assert anomaly.kind == AnomalyKind.INCOMPLETE_SET
    assert anomaly.detail.endswith("missing game")


def test_sealed_data_beside_combined_sealed_is_superseded(set_dir):  # noqa: F811
    _hold_sealed(set_dir, SEALED)
    _hold_sealed(set_dir, COMBINED)

    anomalies = inventory.scan().sets["TST"].anomalies
    assert {a.kind for a in anomalies} == {AnomalyKind.SUPERSEDED_DATASET}
    assert {a.path.name for a in anomalies} == {
        "TST_Sealed_game.parquet",
        "TST_Sealed_context.parquet",
    }


def test_a_new_set_offers_sealed_unticked(set_dir):  # noqa: F811
    stub = "https://example/{}_data_public.NEW.{}.csv.gz"
    cat = Catalog(
        datasets=(
            Dataset(
                "NEW",
                "PremierDraftCombined",
                EventType.PREMIER_COMBINED,
                datetime.date(2026, 12, 8),
                stub.format("draft", "PremierDraftCombined"),
                stub.format("game", "PremierDraftCombined"),
            ),
            Dataset(
                "NEW",
                "SealedCombined",
                COMBINED,
                datetime.date(2026, 12, 8),
                None,
                stub.format("game", "SealedCombined"),
            ),
        )
    )
    _hold_sealed(set_dir, EventType.PREMIER)
    inv = inventory.scan()

    offered = {
        c.event_type: c.wanted
        for c in wizard.candidates(inv, cat, wizard._check(inv, cat))
        if c.expansion == "NEW"
    }
    assert offered == {EventType.PREMIER_COMBINED: True, COMBINED: False}
