import gzip
import json

import polars as pl
import pytest

from spells import ColName, cache, cards, scryfall, summon
from spells.draft_data import get_names
from spells.enums import EventType, View


def printing(name, set_code, number, **fields):
    return {
        "id": f"{set_code}-{number}-{fields.get('lang', 'en')}",
        "name": name,
        "set": set_code,
        "collector_number": number,
        "lang": "en",
        "layout": "normal",
        "released_at": "2026-01-01",
        "image_status": "highres_scan",
        "border_color": "black",
        "rarity": "common",
        **fields,
    }


@pytest.fixture
def cache_of(monkeypatch, tmp_path):
    """Build a cache holding exactly the given printings."""
    monkeypatch.setenv("SPELLS_DATA_HOME", str(tmp_path))

    def build(printings):
        (tmp_path / "scryfall").mkdir(exist_ok=True)
        gz = tmp_path / "bulk.jsonl.gz"
        with gzip.open(gz, "wt", encoding="utf-8") as f:
            for p in printings:
                f.write(json.dumps(p) + "\n")
        scryfall._build(
            str(gz),
            scryfall.db_path(),
            None,
            {"bulk_type": scryfall.DEFAULT_CARDS, "lang": "", "updated_at": "x"},
        )

    return build


def numbers(found):
    return {name: f"{c['set']}#{c['collector_number']}" for name, c in found.items()}


def test_the_regular_printing_beats_treatments_in_its_set(cache_of):
    cache_of(
        [
            printing("Subadjunct", "trk", "341", border_color="borderless"),
            printing("Subadjunct", "trk", "364", frame_effects=["showcase"]),
            printing("Subadjunct", "trk", "569", promo_types=["surgefoil"]),
            printing("Subadjunct", "trk", "9"),
        ]
    )
    assert numbers(scryfall.lookup(["Subadjunct"], ["trk"])) == {"Subadjunct": "trk#9"}


def test_preferred_sets_win_in_the_order_given(cache_of):
    cache_of(
        [
            printing("Bolt", "new", "1", released_at="2026-10-01"),
            printing("Bolt", "spg", "7", released_at="2025-01-01"),
            printing("Bolt", "old", "3", released_at="2020-01-01"),
        ]
    )
    assert numbers(scryfall.lookup(["Bolt"], ["tst", "spg"])) == {"Bolt": "spg#7"}
    assert numbers(scryfall.lookup(["Bolt"], ["old", "spg"])) == {"Bolt": "old#3"}


def test_without_a_preferred_set_the_newest_regular_printing_wins(cache_of):
    cache_of(
        [
            printing("Bolt", "new", "1", released_at="2026-10-01", full_art=True),
            printing("Bolt", "mid", "2", released_at="2025-01-01"),
            printing("Bolt", "lst", "CLB-187", released_at="2026-11-01"),
            printing("Bolt", "old", "3", released_at="2020-01-01"),
        ]
    )
    assert numbers(scryfall.lookup(["Bolt"])) == {"Bolt": "mid#2"}


def test_english_beats_other_languages(cache_of):
    cache_of(
        [
            printing("Opt", "tst", "2", lang="ja"),
            printing("Opt", "tst", "2"),
        ]
    )
    assert scryfall.lookup(["Opt"], ["tst"])["Opt"]["lang"] == "en"


def test_a_low_res_scan_still_beats_an_alternate_art(cache_of):
    """Only a placeholder image costs a printing its place."""
    cache_of(
        [
            printing("Nazgul", "ltr", "332"),
            printing("Nazgul", "ltr", "100", image_status="lowres"),
            printing("Shock", "tst", "5", image_status="placeholder"),
            printing("Shock", "tst", "50"),
        ]
    )
    assert numbers(scryfall.lookup(["Nazgul", "Shock"], ["ltr", "tst"])) == {
        "Nazgul": "ltr#100",
        "Shock": "tst#50",
    }


def test_names_are_matched_the_way_17lands_spells_them(cache_of):
    faces = [{"name": "Front"}, {"name": "Back"}]
    cache_of(
        [
            printing("Fire // Ice", "tst", "1", layout="split", card_faces=faces),
            printing("Front // Back", "tst", "2", layout="transform", card_faces=faces),
        ]
    )
    found = scryfall.lookup(["Fire // Ice", "Front", "Back", "Fire"], ["tst"])
    assert numbers(found) == {"Fire // Ice": "tst#1", "Front": "tst#2"}


def test_tokens_and_missing_names_are_left_out(cache_of):
    cache_of([printing("Goblin", "ttst", "1", layout="token")])
    assert scryfall.lookup(["Goblin", "Nothing"]) == {}


def test_card_attributes_come_from_the_chosen_printing(cache_of, monkeypatch):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: ["TST", "SPG"])
    cache_of(
        [
            printing(
                "Kuja // Trance Kuja",
                "tst",
                "232",
                layout="transform",
                cmc=4.0,
                color_identity=["R", "B", "U"],
                card_faces=[
                    {
                        "name": "Kuja",
                        "type_line": "Legendary Creature — Human Wizard",
                        "mana_cost": "{2}{B}{R}",
                        "colors": ["R", "B"],
                        "power": "3",
                        "toughness": "4",
                        "oracle_text": "Front text",
                        "image_uris": {"large": "https://img/kuja.jpg?123"},
                    },
                    {"name": "Trance Kuja", "type_line": "Creature", "colors": ["U"]},
                ],
            ),
            printing("Guest", "spg", "7", type_line="Instant", colors=["G"]),
            printing("Guest", "zzz", "1", released_at="2026-12-01"),
        ]
    )
    df = cards.card_df("TST", ["Kuja", "Guest", "Unknown"])
    kuja, guest, unknown = df.to_dicts()

    assert kuja["set_code"] == "TST"
    assert kuja["color"] == "BR"
    assert kuja["color_identity"] == "UBR"
    assert kuja["card_type"] == "Creature"
    assert kuja["subtype"] == "Human Wizard"
    assert (kuja["mana_cost"], kuja["mana_value"]) == ("{2}{B}{R}", 4.0)
    assert (kuja["power"], kuja["toughness"]) == ("3", "4")
    assert kuja["oracle_text"] == "Front text"
    assert kuja["is_dfc"] and not kuja["is_bonus_sheet"]
    assert kuja["image_url"] == "https://img/kuja.jpg?123"

    assert guest["set_code"] == "SPG"
    assert guest["is_bonus_sheet"]

    assert unknown["name"] == "Unknown"
    assert unknown["set_code"] == "" and not unknown["is_bonus_sheet"]


def no_mtgjson(code):
    raise AssertionError("booster sets should come from the caller or set context")


def test_a_card_file_records_the_cache_version_it_was_built_from(cache_of, monkeypatch):
    monkeypatch.setattr(cards, "booster_source_sets", no_mtgjson)
    cache_of([printing("Opt", "tst", "1"), printing("Opt", "spg", "9")])

    cards.write_card_file("TST", ["Opt"], booster_sets=["SPG"])

    df = pl.read_parquet(cache.data_file_path("TST", View.CARD))
    assert set(df[cards.SCRYFALL_VERSION]) == {"x"}
    assert df.filter(pl.col("name") == "Opt")["set_code"][0] == "TST"


def _stamp(version):
    fp = cache.data_file_path("TST", View.CARD)
    pl.read_parquet(fp).with_columns(
        pl.lit(version).alias(cards.SCRYFALL_VERSION)
    ).write_parquet(fp)


def test_a_card_file_from_older_scryfall_data_is_rebuilt(cache_of, monkeypatch):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: [])
    cache_of([printing("Opt", "tst", "1", rarity="common")])
    cards.write_card_file("TST", ["Opt"])
    cache_of([printing("Opt", "tst", "1", rarity="rare")])

    assert not cards.refresh_stale_card_file("TST")
    _stamp("older")
    assert cards.refresh_stale_card_file("TST")

    df = pl.read_parquet(cache.data_file_path("TST", View.CARD))
    assert df.filter(pl.col("name") == "Opt")["rarity"][0] == "rare"
    assert set(df[cards.SCRYFALL_VERSION]) == {"x"}


def test_without_a_cache_the_card_file_is_left_alone(monkeypatch, tmp_path):
    monkeypatch.setenv("SPELLS_DATA_HOME", str(tmp_path))
    fp = cache.data_file_path("TST", View.CARD)
    (tmp_path / "external" / "TST").mkdir(parents=True)
    pl.DataFrame({"name": ["Opt"], "rarity": ["common"]}).write_parquet(fp)

    assert not cards.refresh_stale_card_file("TST")
    assert pl.read_parquet(fp).columns == ["name", "rarity"]


def test_a_rebuild_prefers_the_booster_sets_stored_in_the_set_context(
    cache_of, monkeypatch
):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: [])
    cache_of(
        [
            printing("Guest", "spg", "7", released_at="2025-01-01"),
            printing("Guest", "new", "1", released_at="2026-06-01"),
        ]
    )
    cards.write_card_file("TST", ["Guest"])
    assert (
        pl.read_parquet(cache.data_file_path("TST", View.CARD)).filter(
            pl.col("name") == "Guest"
        )["set_code"][0]
        == "NEW"
    )

    monkeypatch.setattr(cards, "booster_source_sets", no_mtgjson)
    pl.DataFrame(
        {"picks_per_pack": [14], "booster_sets": [["SPG"]]},
        schema={"picks_per_pack": pl.Int64, "booster_sets": pl.List(pl.String)},
    ).write_parquet(cache.data_file_path("TST", "context", EventType.PREMIER))
    _stamp("older")
    cards.refresh_stale_card_file("TST")

    df = pl.read_parquet(cache.data_file_path("TST", View.CARD))
    assert df.filter(pl.col("name") == "Guest")["set_code"][0] == "SPG"


def test_summon_rebuilds_a_stale_card_file_before_using_it(
    fake_draft_sets, cache_of, monkeypatch
):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: [])
    names = get_names("TST")
    cache_of(
        [
            printing(name, "tst", str(i + 1), rarity="mythic")
            for i, name in enumerate(names)
        ]
    )

    result = summon("TST", columns=[ColName.RARITY], group_by=[ColName.NAME])

    assert set(result[ColName.RARITY].drop_nulls()) == {"mythic"}


def test_names_17lands_spells_differently_are_matched_by_spelling(cache_of):
    cache_of(
        [
            printing("Sol'Kanar the Tainted", "dmu", "219"),
            printing("All Good Things...", "trk", "226"),
            printing("Bespoke Bō", "tmt", "31"),
            printing("Baba Lysaga, Night Witch", "hbg", "232"),
        ]
    )
    requested = [
        "Sol'kanar the Tainted",
        "All Good Things . . .",
        "Bespoke B?",
        "A-Baba Lysaga, Night Witch",
    ]
    assert {
        name: card["name"] for name, card in scryfall.lookup(requested).items()
    } == {
        "Sol'kanar the Tainted": "Sol'Kanar the Tainted",
        "All Good Things . . .": "All Good Things...",
        "Bespoke B?": "Bespoke Bō",
        "A-Baba Lysaga, Night Witch": "Baba Lysaga, Night Witch",
    }


def test_a_spelling_that_fits_two_cards_is_left_unmatched(cache_of):
    cache_of([printing("Bespoke Bō", "tmt", "31"), printing("Bespoke Bé", "abc", "1")])
    assert scryfall.lookup(["Bespoke B?"]) == {}


def test_a_preferred_set_settles_a_spelling_that_fits_two_cards(cache_of):
    cache_of([printing("Bespoke Bō", "tmt", "31"), printing("Bespoke Bé", "abc", "1")])
    assert (
        scryfall.lookup(["Bespoke B?"], ["tmt"])["Bespoke B?"]["name"] == "Bespoke Bō"
    )


def test_a_card_file_keeps_the_17lands_spelling(cache_of, monkeypatch):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: [])
    cache_of([printing("Bespoke Bō", "tmt", "31", rarity="common")])

    row = cards.card_df("TMT", ["Bespoke B?"]).to_dicts()[0]
    assert (row["name"], row["set_code"], row["rarity"]) == (
        "Bespoke B?",
        "TMT",
        "common",
    )


def test_prefer_oldest_takes_the_original_printing_by_the_same_rules(cache_of):
    cache_of(
        [
            printing("Bolt", "new", "1", released_at="2026-10-01"),
            printing("Bolt", "lea", "161", released_at="1993-08-05"),
            printing("Bolt", "pre", "1", released_at="1990-01-01", promo=True),
            printing("Bolt", "mid", "2", released_at="2010-01-01"),
        ]
    )
    assert numbers(scryfall.lookup(["Bolt"], prefer_oldest=True)) == {"Bolt": "lea#161"}
    assert numbers(scryfall.lookup(["Bolt"], ["mid"], prefer_oldest=True)) == {
        "Bolt": "mid#2"
    }
    assert numbers(scryfall.lookup(["Bolt"])) == {"Bolt": "new#1"}


def test_a_name_no_card_has_matches_a_printed_name(cache_of, monkeypatch):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: [])
    cache_of(
        [
            printing("Origin of Spider-Man", "spm", "14", rarity="rare"),
            printing(
                "Origin of Spider-Man",
                "om1",
                "14",
                rarity="rare",
                printed_name="A Most Helpful Weaver",
            ),
            printing(
                "Spider-Man // Peter",
                "om1",
                "20",
                layout="transform",
                card_faces=[
                    {"name": "Spider-Man", "printed_name": "Ademi of the Silkchutes"},
                    {"name": "Peter", "printed_name": "Ademi, Unmasked"},
                ],
            ),
        ]
    )
    found = scryfall.lookup(
        ["A Most Helpful Weaver", "Ademi of the Silkchutes"], ["om1"]
    )
    assert numbers(found) == {
        "A Most Helpful Weaver": "om1#14",
        "Ademi of the Silkchutes": "om1#20",
    }
    row = cards.card_df("OM1", ["A Most Helpful Weaver"]).to_dicts()[0]
    assert (row["name"], row["set_code"]) == ("A Most Helpful Weaver", "OM1")


def test_a_real_name_is_never_taken_by_another_cards_printed_name(cache_of):
    cache_of(
        [
            printing("Shock", "tst", "5"),
            printing(
                "Other Card", "sld", "1", printed_name="Shock", released_at="2026-12-01"
            ),
        ]
    )
    assert numbers(scryfall.lookup(["Shock"])) == {"Shock": "tst#5"}


def test_oracle_name_is_the_name_in_the_oracle_reference(cache_of, monkeypatch):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: [])
    cache_of(
        [
            printing(
                "Origin of Spider-Man",
                "om1",
                "14",
                printed_name="A Most Helpful Weaver",
            ),
            printing(
                "Spider-Man // Peter",
                "om1",
                "20",
                layout="transform",
                card_faces=[
                    {"name": "Spider-Man", "printed_name": "Ademi of the Silkchutes"},
                    {"name": "Peter"},
                ],
            ),
            printing("Bespoke Bō", "om1", "31"),
        ]
    )
    names = ["A Most Helpful Weaver", "Ademi of the Silkchutes", "Bespoke B?", "Nope"]
    df = cards.card_df("OM1", names)
    assert dict(zip(df["name"], df["oracle_name"])) == {
        "A Most Helpful Weaver": "Origin of Spider-Man",
        "Ademi of the Silkchutes": "Spider-Man",
        "Bespoke B?": "Bespoke Bō",
        "Nope": "Nope",
    }


def test_a_card_file_without_oracle_name_reads_its_own_names(monkeypatch, tmp_path):
    monkeypatch.setenv("SPELLS_DATA_HOME", str(tmp_path))
    (tmp_path / "external" / "TST").mkdir(parents=True)
    pl.DataFrame({"name": ["Opt"], "rarity": ["common"]}).write_parquet(
        cache.data_file_path("TST", View.CARD)
    )
    df = cards.read_card_file("TST")
    assert df["oracle_name"].to_list() == ["Opt"]
    assert df["image_url"].to_list() == [None]


def test_a_card_file_missing_an_attribute_is_rebuilt(cache_of, monkeypatch):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: [])
    cache_of([printing("Opt", "tst", "1")])
    cards.write_card_file("TST", ["Opt"])
    fp = cache.data_file_path("TST", View.CARD)
    pl.read_parquet(fp).drop("oracle_name").write_parquet(fp)

    assert cards.refresh_stale_card_file("TST")
    assert "oracle_name" in pl.read_parquet(fp).columns


def test_grouping_by_oracle_name_merges_names_for_the_same_card(fake_draft_sets):
    fp = cache.data_file_path("TST", View.CARD)
    card_file = pl.read_parquet(fp)
    first, second = card_file["name"][0], card_file["name"][1]
    card_file.with_columns(
        pl.when(pl.col("name").is_in([first, second]))
        .then(pl.lit("Shared Card"))
        .otherwise(pl.col("name"))
        .alias("oracle_name")
    ).write_parquet(fp)
    get_names.cache_clear()

    by_name = summon("TST", columns=[ColName.NUM_TAKEN], group_by=[ColName.NAME])
    by_oracle = summon(
        "TST", columns=[ColName.NUM_TAKEN], group_by=[ColName.ORACLE_NAME]
    )

    taken = dict(zip(by_name["name"], by_name[ColName.NUM_TAKEN]))
    merged = dict(zip(by_oracle["oracle_name"], by_oracle[ColName.NUM_TAKEN]))
    assert merged["Shared Card"] == taken[first] + taken[second]
    assert len(by_oracle) == len(by_name) - 1


def test_oracle_id_is_shared_across_printings_and_spellings(cache_of, monkeypatch):
    monkeypatch.setattr(cards, "booster_source_sets", lambda code: [])
    cache_of(
        [
            printing("Origin of Spider-Man", "spm", "14", oracle_id="o-origin"),
            printing(
                "Origin of Spider-Man",
                "om1",
                "14",
                oracle_id="o-origin",
                printed_name="A Most Helpful Weaver",
            ),
            printing(
                "Mirror // Mirror",
                "om1",
                "30",
                layout="reversible_card",
                card_faces=[
                    {"name": "Mirror", "oracle_id": "o-mirror"},
                    {"name": "Mirror", "oracle_id": "o-mirror"},
                ],
            ),
        ]
    )
    om1 = cards.card_df("OM1", ["A Most Helpful Weaver", "Mirror", "Nope"])
    spm = cards.card_df("SPM", ["Origin of Spider-Man"])
    assert dict(zip(om1["name"], om1["oracle_id"])) == {
        "A Most Helpful Weaver": "o-origin",
        "Mirror": "o-mirror",
        "Nope": None,
    }
    assert spm["oracle_id"][0] == "o-origin"
