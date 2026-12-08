"""
Tests for defaulting to a set's Premier Draft data.

From TRK on, 17Lands publishes Premier and Contender drafts together as
PremierDraftCombined and no longer publishes a PremierDraft dataset for the
set, so "the set's Premier data" can be either event type.
"""

import datetime
import pathlib

import pytest
from typer.testing import CliRunner

from spells import cache, catalog, cli, external, inventory, wizard
from spells.catalog import Catalog, Dataset
from spells.draft_data import _event_type_cells
from spells.enums import EventType

PREMIER = EventType.PREMIER
COMBINED = EventType.PREMIER_COMBINED

runner = CliRunner()


def _dataset(expansion, event_type, draft=True, updated=datetime.date(2026, 12, 8)):
    stub = f"https://example/{{}}_data_public.{expansion}.{event_type}.csv.gz"
    return Dataset(
        expansion=expansion,
        format_name=str(event_type),
        event_type=event_type,
        last_updated=updated,
        draft_url=stub.format("draft") if draft else None,
        game_url=stub.format("game"),
    )


@pytest.fixture
def data_home(tmp_path, monkeypatch):
    monkeypatch.setenv("SPELLS_DATA_HOME", str(tmp_path))
    return tmp_path


def hold(home, set_code, event_type):
    d = home / "external" / set_code
    d.mkdir(parents=True, exist_ok=True)
    for view in ("draft", "game", "context"):
        (d / f"{set_code}_{event_type}_{view}.parquet").write_bytes(b"x" * 10)
    (d / f"{set_code}_card.parquet").write_bytes(b"x" * 10)


@pytest.fixture
def cat():
    return Catalog(
        datasets=(
            _dataset("NEW", COMBINED),
            _dataset("NEW", EventType.TRADITIONAL),
            _dataset("TST", PREMIER),
            _dataset("OLD", PREMIER, draft=False),
        )
    )


# ---------------------------------------------------------------------------
# On disk
# ---------------------------------------------------------------------------


def test_combined_data_on_disk_is_the_premier_data(data_home):
    hold(data_home, "NEW", COMBINED)
    assert cache.premier_event_type("NEW") == COMBINED


def test_combined_wins_over_a_superseded_premier_download(data_home):
    """TRK's early draft-only PremierDraft file is replaced, not extended."""
    hold(data_home, "NEW", PREMIER)
    hold(data_home, "NEW", COMBINED)
    assert cache.premier_event_type("NEW") == COMBINED


def test_premier_data_on_disk_stays_premier(data_home):
    hold(data_home, "TST", PREMIER)
    assert cache.premier_event_type("TST") == PREMIER


def test_nothing_on_disk_means_premier(data_home):
    assert cache.premier_event_type("TST") == PREMIER


def test_a_query_without_an_event_type_reads_each_sets_premier_data(data_home):
    hold(data_home, "NEW", COMBINED)
    hold(data_home, "TST", PREMIER)

    assert _event_type_cells(None, ["NEW", "TST"]) == [
        ("NEW", COMBINED),
        ("TST", PREMIER),
    ]


def test_an_explicit_premier_is_taken_literally(data_home):
    hold(data_home, "NEW", COMBINED)
    assert _event_type_cells(PREMIER, ["NEW"]) == [("NEW", PREMIER)]


# ---------------------------------------------------------------------------
# Published
# ---------------------------------------------------------------------------


def test_the_catalog_names_the_combined_dataset(cat):
    assert cat.premier_event_type("NEW") == COMBINED


def test_the_catalog_names_plain_premier_where_that_is_published(cat):
    assert cat.premier_event_type("TST") == PREMIER


def test_game_data_alone_is_not_premier_data(cat):
    assert cat.premier_event_type("OLD") is None


def test_add_downloads_the_published_premier_data(monkeypatch, data_home, cat):
    monkeypatch.setattr(catalog, "fetch", lambda refresh=False: cat)
    calls = []
    monkeypatch.setattr(
        external, "_add", lambda set_code, event_type: calls.append(event_type) or 0
    )

    runner.invoke(cli.app, ["add", "NEW"])
    assert calls == [COMBINED]


def test_add_falls_back_to_disk_when_the_catalog_is_unreachable(monkeypatch, data_home):
    hold(data_home, "NEW", COMBINED)
    monkeypatch.setattr(
        catalog, "fetch", lambda refresh=False: Catalog((), is_fallback=True)
    )
    calls = []
    monkeypatch.setattr(
        external, "_add", lambda set_code, event_type: calls.append(event_type) or 0
    )

    runner.invoke(cli.app, ["add", "NEW"])
    assert calls == [COMBINED]


def test_card_commands_read_disk_without_asking_17lands(monkeypatch, data_home):
    hold(data_home, "NEW", COMBINED)
    monkeypatch.setattr(
        catalog, "fetch", lambda refresh=False: pytest.fail("fetched the catalog")
    )
    calls = []
    monkeypatch.setattr(
        external,
        "_add_card_only",
        lambda set_code, event_type: calls.append(event_type) or 0,
    )

    runner.invoke(cli.app, ["cards", "NEW"])
    assert calls == [COMBINED]


def test_a_new_combined_set_is_pre_selected(data_home, cat):
    hold(data_home, "TST", PREMIER)
    inv = inventory.scan()

    new = [
        c
        for c in wizard.candidates(inv, cat, wizard._check(inv, cat))
        if c.expansion == "NEW"
    ]
    assert {c.event_type: c.wanted for c in new} == {
        COMBINED: True,
        EventType.TRADITIONAL: False,
    }


def test_a_first_run_ticks_combined_premier(cat):
    empty = inventory.Inventory(data_home=pathlib.Path("/tmp/nothing-here"))

    ticked = [c for c in wizard.candidates(empty, cat, []) if c.wanted]
    assert [(c.expansion, c.event_type) for c in ticked] == [
        ("NEW", COMBINED),
        ("TST", PREMIER),
    ]
