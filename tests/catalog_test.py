import datetime
from dataclasses import replace
import json
from pathlib import Path

import pytest

from spells import catalog
from spells.catalog import Catalog, Freshness, RemoteFile, Target
from spells.enums import EventType, View

# A slice of /api/public_datasets: MSH (three formats), BLB, KHM, newest first
FIXTURE = Path(__file__).parent / "data" / "public_datasets.json"


@pytest.fixture
def parsed() -> Catalog:
    with open(FIXTURE) as f:
        return catalog.parse(json.load(f))


def test_parse_reads_every_dataset(parsed):
    assert len(parsed.datasets) == 6


def test_parse_maps_known_formats_to_event_types(parsed):
    premier = parsed.get("MSH", EventType.PREMIER)
    assert premier is not None
    assert premier.format_name == "PremierDraft"
    assert premier.is_supported


def test_parse_reads_the_published_urls(parsed):
    premier = parsed.get("MSH", EventType.PREMIER)
    assert premier.draft_url == (
        "https://data.17landscapes.com/analysis_data/draft_data/"
        "draft_data_public.MSH.PremierDraft.csv.gz"
    )
    assert premier.url(View.GAME).endswith("game_data_public.MSH.PremierDraft.csv.gz")


def test_parse_marks_unpublished_dataset_as_no_url(parsed):
    """KHM has game data but no draft data."""
    khm = parsed.get("KHM", EventType.PREMIER)
    assert khm.draft_url is None
    assert khm.game_url is not None


def _entries(
    label: str, draft_url: str | None, game_url: str | None = None
) -> list[dict]:
    urls = {"draft": draft_url, "game": game_url}
    return [
        {
            "expansion": label,
            "event_type": "PremierDraft",
            "last_updated": "2026-07-26",
            "urls": {kind: url for kind, url in urls.items() if url},
        }
    ]


CUBE_DRAFT_URL = (
    "https://data.17landscapes.com/analysis_data/draft_data/"
    "draft_data_public.Cube_-_Powered.PremierDraft.csv.gz"
)


def test_expansion_comes_from_the_filename_not_the_display_name():
    """17Lands displays the Powered Cube as prose but publishes it as
    `Cube_-_Powered`; the filename is what a download has to ask for."""
    cat = catalog.parse(_entries("Powered Cube", CUBE_DRAFT_URL))

    assert cat.expansions == ("Cube_-_Powered",)
    assert cat.get("Cube_-_Powered", EventType.PREMIER) is not None
    assert cat.get("Powered Cube", EventType.PREMIER) is None


def test_a_derived_expansion_rebuilds_its_own_url():
    """The templated fallback and the published link have to agree, or an
    offline `add` would ask for a name that was never published."""
    cat = catalog.parse(_entries("Powered Cube", CUBE_DRAFT_URL))

    assert (
        catalog.fallback_url("Cube_-_Powered", View.DRAFT, EventType.PREMIER)
        == CUBE_DRAFT_URL
    )
    assert cat.get("Cube_-_Powered", EventType.PREMIER).draft_url == CUBE_DRAFT_URL


def test_expansion_falls_back_to_the_label_when_nothing_is_published():
    cat = catalog.parse(_entries("KHM", None, None))

    assert cat.expansions == ("KHM",)


def test_expansion_is_read_from_game_data_when_draft_is_unpublished():
    game_url = (
        "https://data.17landscapes.com/analysis_data/game_data/"
        "game_data_public.Cube_-_Powered.PremierDraft.csv.gz"
    )
    cat = catalog.parse(_entries("Powered Cube", None, game_url))

    assert cat.expansions == ("Cube_-_Powered",)


def test_parse_keeps_unsupported_formats_but_leaves_event_type_unset(parsed):
    quick = [d for d in parsed.datasets if d.format_name == "QuickDraft"]
    assert len(quick) == 1
    assert quick[0].event_type is None
    assert not quick[0].is_supported


def test_a_sealed_dataset_is_addable_from_its_games_alone(parsed):
    sealed = parsed.get("MSH", EventType.SEALED)
    assert sealed.draft_url is None and sealed.is_addable


def test_a_draft_format_without_draft_data_is_not_addable(parsed):
    assert not parsed.get("KHM", EventType.PREMIER).is_addable


def test_get_never_matches_an_unsupported_format(parsed):
    """`get` is keyed by EventType, so QuickDraft rows are unreachable through it."""
    for dataset in parsed.datasets:
        if not dataset.is_supported:
            continue
        assert parsed.get(dataset.expansion, dataset.event_type) is not None


def test_parse_reads_last_updated_as_a_date(parsed):
    assert parsed.get("BLB", EventType.TRADITIONAL).last_updated == datetime.date(
        2024, 9, 5
    )


def test_expansions_are_deduplicated_in_order(parsed):
    assert parsed.expansions == ("MSH", "BLB", "KHM")


def test_for_expansion_groups_every_format(parsed):
    assert len(parsed.for_expansion("MSH")) == 4


def test_parse_skips_rows_missing_identity():
    assert catalog.parse([{"expansion": "", "event_type": ""}]) == Catalog(datasets=())


def test_parse_tolerates_an_empty_response():
    assert catalog.parse([]).datasets == ()


def test_fetch_falls_back_when_17lands_is_unreachable(monkeypatch):
    import requests

    monkeypatch.setattr(catalog, "_cached", None)

    def unreachable(url):
        raise requests.ConnectionError("no network")

    monkeypatch.setattr(catalog.http, "get_json", unreachable)

    result = catalog.fetch()
    assert result.is_fallback
    assert result.datasets == ()


def test_fetch_falls_back_on_an_unexpected_response(monkeypatch):
    monkeypatch.setattr(catalog, "_cached", None)
    monkeypatch.setattr(catalog.http, "get_json", lambda url: {"error": "nope"})

    assert catalog.fetch().is_fallback


def test_fallback_url_matches_the_published_layout(parsed):
    assert (
        catalog.fallback_url("MSH", View.DRAFT, EventType.PREMIER)
        == parsed.get("MSH", EventType.PREMIER).draft_url
    )


UTC = datetime.timezone.utc


def _remote(last_modified: datetime.datetime | None) -> RemoteFile:
    return RemoteFile(url="https://example/x.csv.gz", last_modified=last_modified)


def test_compare_reports_stale_when_remote_is_newer():
    local = datetime.datetime(2026, 7, 1, tzinfo=UTC).timestamp()
    remote = _remote(datetime.datetime(2026, 7, 27, tzinfo=UTC))
    assert catalog.compare(local, remote) == Freshness.STALE


def test_compare_reports_current_when_local_is_newer():
    local = datetime.datetime(2026, 8, 5, tzinfo=UTC).timestamp()
    remote = _remote(datetime.datetime(2026, 7, 27, tzinfo=UTC))
    assert catalog.compare(local, remote) == Freshness.CURRENT


def test_compare_reports_absent_when_published_but_not_downloaded():
    remote = _remote(datetime.datetime(2026, 7, 27, tzinfo=UTC))
    assert catalog.compare(None, remote) == Freshness.ABSENT


def test_compare_reports_unpublished_when_neither_side_has_it():
    assert catalog.compare(None, None) == Freshness.UNPUBLISHED


def test_compare_will_not_call_a_local_file_unpublished():
    """We have the data, so whatever the remote is doing, it is not "unpublished"."""
    local = datetime.datetime(2026, 8, 5, tzinfo=UTC).timestamp()
    assert catalog.compare(local, None) == Freshness.UNKNOWN


def test_compare_is_unknown_without_a_publication_date():
    local = datetime.datetime(2026, 8, 5, tzinfo=UTC).timestamp()
    assert catalog.compare(local, _remote(None)) == Freshness.UNKNOWN


def _at(year: int, month: int, day: int, hour: int = 0) -> float:
    return datetime.datetime(year, month, day, hour, tzinfo=UTC).timestamp()


@pytest.fixture
def offline(monkeypatch):
    """Fail any request, since resolving needs nothing beyond the catalog."""

    def no_request(url):
        raise AssertionError(f"unexpected request to {url}")

    monkeypatch.setattr(catalog, "head", no_request)
    monkeypatch.setattr(catalog.http, "get_json", no_request)


@pytest.mark.parametrize(
    "local_mtime, freshness",
    [
        (_at(2026, 7, 25, 23), Freshness.STALE),
        (_at(2026, 7, 26, 1), Freshness.CURRENT),
        (_at(2026, 8, 5), Freshness.CURRENT),
    ],
)
def test_resolve_judges_held_files_by_publication_date(
    parsed, offline, local_mtime, freshness
):
    """MSH was last published 2026-07-26: a file written before that day is stale."""
    (row,) = catalog.resolve(
        [Target("MSH", EventType.PREMIER, View.DRAFT, local_mtime)], parsed
    )
    assert row.freshness == freshness
    assert row.remote.last_modified.date() == datetime.date(2026, 7, 26)


def test_resolve_reports_absent_with_the_url_it_would_fetch(parsed, offline):
    (row,) = catalog.resolve(
        [Target("MSH", EventType.PREMIER, View.GAME, None)], parsed
    )
    assert row.freshness == Freshness.ABSENT
    assert row.remote.url.endswith("game_data_public.MSH.PremierDraft.csv.gz")


def test_resolve_calls_an_unpublished_dataset_unpublished(parsed, offline):
    (row,) = catalog.resolve(
        [Target("KHM", EventType.PREMIER, View.DRAFT, None)], parsed
    )
    assert row.freshness == Freshness.UNPUBLISHED


def test_resolve_will_not_claim_unpublished_when_the_catalog_is_unreachable(offline):
    (row,) = catalog.resolve(
        [Target("MSH", EventType.PREMIER, View.DRAFT, None)],
        Catalog(datasets=(), is_fallback=True),
    )
    assert row.freshness == Freshness.UNKNOWN


def test_resolve_preserves_target_order(parsed, offline):
    targets = [
        Target("KHM", EventType.PREMIER, View.DRAFT, None),
        Target("MSH", EventType.PREMIER, View.DRAFT, _at(2026, 1, 1)),
        Target("BLB", EventType.TRADITIONAL, View.GAME, None),
    ]
    rows = catalog.resolve(targets, parsed)
    assert [r.target for r in rows] == targets


def test_needs_download_covers_stale_and_absent_only(parsed, offline):
    rows = catalog.resolve(
        [
            Target("MSH", EventType.PREMIER, View.DRAFT, _at(2026, 1, 1)),
            Target("MSH", EventType.PREMIER, View.GAME, None),
            Target("KHM", EventType.PREMIER, View.DRAFT, None),
            Target("BLB", EventType.TRADITIONAL, View.DRAFT, _at(2026, 8, 7)),
        ],
        parsed,
    )
    assert [r.needs_download for r in rows] == [True, True, False, False]


def test_is_addable_requires_published_draft_data(parsed):
    """KHM's game data is published but its draft data is not, so it cannot be added."""
    assert parsed.is_addable("MSH")
    assert not parsed.is_addable("KHM")


def test_updated_takes_the_newest_across_event_types(parsed):
    assert parsed.updated("MSH") == datetime.date(2026, 7, 26)


def test_unadded_reports_newer_expansions_than_the_oldest_held(parsed):
    """Catalog order is MSH, BLB, KHM, newest first; holding BLB anchors there."""
    assert catalog.unadded(parsed, {"BLB"}) == ["MSH"]


def test_unadded_ignores_expansions_predating_the_collection(parsed):
    """MSH is the newest in this fixture, so holding it means nothing is newer."""
    assert catalog.unadded(parsed, {"MSH"}) == []


def test_unadded_never_offers_a_set_with_no_draft_data(parsed):
    assert "KHM" not in catalog.unadded(parsed, set())


def test_unadded_with_nothing_held_offers_everything_addable(parsed):
    assert catalog.unadded(parsed, set()) == ["MSH", "BLB"]


def test_unadded_is_empty_when_everything_is_held(parsed):
    assert catalog.unadded(parsed, {"MSH", "KHM", "BLB"}) == []


def test_unadded_ignores_held_sets_absent_from_the_catalog(parsed):
    """A local set 17Lands has retired must not break the anchor."""
    assert catalog.unadded(parsed, {"MSH", "NOTASET"}) == []


def test_unadded_orders_by_catalog_position_not_last_updated(parsed):
    """17Lands bumps last_updated when regenerating old files; catalog order is
    the stable release signal, so a regenerated old set must not look new."""
    regenerated = Catalog(
        datasets=tuple(
            d
            if d.expansion != "BLB"
            else replace(d, last_updated=datetime.date(2099, 1, 1))
            for d in parsed.datasets
        )
    )
    assert catalog.unadded(regenerated, set()) == ["MSH", "BLB"]


def test_in_release_order_is_newest_first(parsed):
    assert catalog.in_release_order(parsed, ["KHM", "MSH", "BLB"]) == [
        "MSH",
        "BLB",
        "KHM",
    ]


def test_in_release_order_keeps_retired_expansions_at_the_end(parsed):
    """A set on disk that 17Lands no longer lists must still be reported."""
    assert catalog.in_release_order(parsed, ["ZZZ", "MSH", "AAA"]) == [
        "MSH",
        "AAA",
        "ZZZ",
    ]


def test_in_release_order_survives_an_unreachable_catalog():
    """With no catalog there is no release order, so fall back to alphabetical
    rather than an arbitrary one."""
    empty = Catalog(datasets=(), is_fallback=True)
    assert catalog.in_release_order(empty, ["MSH", "BLB"]) == ["BLB", "MSH"]
