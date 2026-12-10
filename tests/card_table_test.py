import datetime

import polars as pl
import pytest

from spells import cards, scryfall
from tests.scryfall_lookup_test import cache_of, numbers, printing  # noqa: F401


@pytest.fixture
def bolts(cache_of):  # noqa: F811
    cache_of(
        [
            printing("Bolt", "lea", "161", released_at="1993-08-05"),
            printing("Bolt", "m10", "133", released_at="2009-07-17"),
            printing("Bolt", "m10", "300", released_at="2009-07-17", full_art=True),
            printing("Bolt", "new", "1", released_at="2026-10-01"),
            printing("Shock", "m10", "150", released_at="2009-07-17"),
        ]
    )


def picked(df):
    return [f"{s}#{n}" for s, n in df.select("set_code", "collector_number").rows()]


def test_a_set_and_collector_number_pick_that_printing(bolts):
    df = cards.card_table([{"set_code": "M10", "collector_number": "300"}])
    assert picked(df) == ["M10#300"]
    assert df["name"].to_list() == ["Bolt"]


def test_a_name_and_set_take_the_names_best_printing_in_the_set(bolts):
    df = cards.card_table([{"name": "Bolt", "set_code": "m10"}])
    assert picked(df) == ["M10#133"]


def test_a_set_that_doesnt_print_the_name_falls_back_to_its_best_printing(bolts):
    df = cards.card_table([{"name": "Bolt", "set_code": "zzz"}])
    assert picked(df) == ["NEW#1"]


def test_a_name_alone_follows_the_preference_options(bolts):
    assert picked(cards.card_table(["Bolt"])) == ["NEW#1"]
    assert picked(cards.card_table(["Bolt"], prefer_oldest=True)) == ["LEA#161"]
    assert picked(cards.card_table(["Bolt"], set_codes=["M10"])) == ["M10#133"]


def test_rows_keep_their_order_and_other_columns(bolts):
    listed = pl.DataFrame(
        {
            "name": ["Bolt", "Bolt", "Shock"],
            "set_code": ["LEA", None, None],
            "collector_number": [None, None, None],
            "count": [1, 2, 3],
        }
    )
    df = cards.card_table(listed)

    assert df.columns[:4] == ["name", "set_code", "collector_number", "count"]
    assert picked(df) == ["LEA#161", "NEW#1", "M10#150"]
    assert df["count"].to_list() == [1, 2, 3]


def test_a_number_naming_another_card_keeps_the_printing(bolts):
    df = cards.card_table(
        [{"name": "Shock", "set_code": "M10", "collector_number": "133"}]
    )
    assert picked(df) == ["M10#133"]
    assert df["oracle_name"].to_list() == ["Bolt"]


def test_a_missing_number_falls_back_to_the_name(bolts):
    df = cards.card_table(
        [{"name": "Bolt", "set_code": "M10", "collector_number": "9"}]
    )
    assert picked(df) == ["M10#133"]


def test_a_card_the_cache_lacks_keeps_its_row_with_null_attributes(bolts):
    df = cards.card_table([{"name": "Nope", "set_code": "M10", "count": 4}])
    row = df.row(0, named=True)

    assert (row["name"], row["set_code"], row["count"]) == ("Nope", "M10", 4)
    assert row["oracle_id"] is None and row["faces"] is None
    assert row["mana_value"] is None


@pytest.mark.parametrize(
    "listed, message",
    [
        ([{"name": "Bolt", "set": "m10"}], "'set_code', not 'set'"),
        ([{"name": "Bolt", "color": "R"}], "card attributes"),
        ([{"set_code": "m10"}], "needs a name"),
        ([{"collector_number": "133"}], "needs a name"),
    ],
)
def test_lists_that_cant_name_a_card_are_refused(bolts, listed, message):
    with pytest.raises(ValueError, match=message):
        cards.card_table(listed)


def test_card_table_parses_the_attributes_card_json_holds(cache_of):  # noqa: F811
    cache_of(
        [
            printing(
                "Bonecrusher Giant // Stomp",
                "eld",
                "115",
                layout="adventure",
                set_type="expansion",
                arena_id=70202,
                cmc=3.0,
                keywords=[],
                type_line="Creature — Giant // Instant — Adventure",
                card_faces=[
                    {
                        "name": "Bonecrusher Giant",
                        "mana_cost": "{2}{R}",
                        "type_line": "Creature — Giant",
                        "oracle_text": "Front",
                        "power": "4",
                        "toughness": "3",
                    },
                    {
                        "name": "Stomp",
                        "mana_cost": "{1}{R}",
                        "type_line": "Instant — Adventure",
                        "oracle_text": "Back",
                    },
                ],
            ),
            printing(
                "Nissa, Steward",
                "war",
                "2",
                type_line="Legendary Planeswalker — Nissa",
                loyalty="5",
                keywords=["Proliferate"],
            ),
            printing(
                "Arch of Orazca",
                "rix",
                "185",
                type_line="Legendary Snow Land",
                produced_mana=["C"],
            ),
        ]
    )
    giant, nissa, land = cards.card_table(
        ["Bonecrusher Giant", "Nissa, Steward", "Arch of Orazca"]
    ).to_dicts()

    assert giant["layout"] == "adventure"
    assert giant["type_line"] == "Creature — Giant"
    assert [f["name"] for f in giant["faces"]] == ["Bonecrusher Giant", "Stomp"]
    assert giant["faces"][1]["oracle_text"] == "Back"
    assert giant["faces"][1]["power"] is None
    assert giant["arena_id"] == 70202
    assert giant["released_at"] == datetime.date(2026, 1, 1)
    assert giant["set_type"] == "expansion"

    assert nissa["supertype"] == "Legendary"
    assert nissa["card_type"] == "Planeswalker"
    assert nissa["loyalty"] == "5"
    assert nissa["keywords"] == ["Proliferate"]
    assert [f["name"] for f in nissa["faces"]] == ["Nissa, Steward"]

    assert land["supertype"] == "Legendary Snow"
    assert land["produced_mana"] == ["C"]


def test_a_draft_sets_printing_beats_a_newer_product_printing(cache_of):  # noqa: F811
    cache_of(
        [
            printing("Bolt", "m10", "133", released_at="2009-07-17", set_type="core"),
            printing("Bolt", "sld", "8", released_at="2026-01-01", set_type="box"),
            printing(
                "Bolt",
                "ana",
                "9",
                released_at="2025-01-01",
                set_type="core",
                digital=True,
            ),
        ]
    )
    assert numbers(scryfall.lookup(["Bolt"])) == {"Bolt": "m10#133"}


def test_a_product_printing_still_stands_in_when_its_the_only_one(cache_of):  # noqa: F811
    cache_of([printing("Lair Only", "sld", "8", set_type="box", digital=True)])
    assert numbers(scryfall.lookup(["Lair Only"])) == {"Lair Only": "sld#8"}


def test_card_files_carry_the_new_scalar_attributes(cache_of, monkeypatch):  # noqa: F811
    cache_of([printing("Bolt", "tst", "1", type_line="Instant", set_type="expansion")])
    df = cards.card_df("TST", ["Bolt", "Nope"], booster_sets=[])

    assert df.columns == list(cards.CardAttr)
    bolt, nope = df.to_dicts()
    assert (bolt["collector_number"], bolt["type_line"]) == ("1", "Instant")
    assert (nope["collector_number"], nope["layout"], nope["oracle_name"]) == (
        "",
        "",
        "Nope",
    )
    assert not nope["is_bonus_sheet"]


def test_an_original_commander_printing_is_a_cards_own(cache_of):  # noqa: F811
    cache_of(
        [
            printing(
                "Deluge", "c13", "96", released_at="2013-11-01", set_type="commander"
            ),
            printing(
                "Deluge", "ema", "108", released_at="2016-06-10", set_type="masters"
            ),
            printing("Deluge", "sld", "3", released_at="2012-01-01", set_type="box"),
        ]
    )
    assert numbers(scryfall.lookup(["Deluge"], prefer_oldest=True)) == {
        "Deluge": "c13#96"
    }


def test_an_early_sets_alternate_arts_are_regular_printings_in_order(cache_of):  # noqa: F811
    cache_of(
        [
            printing("Factory", "atq", "80c", released_at="1994-03-01"),
            printing("Factory", "atq", "80a", released_at="1994-03-01"),
            printing("Factory", "4ed", "361", released_at="1995-04-01"),
        ]
    )
    assert numbers(scryfall.lookup(["Factory"], prefer_oldest=True)) == {
        "Factory": "atq#80a"
    }


def test_a_physical_card_in_any_treatment_beats_a_digital_only_one(cache_of):  # noqa: F811
    cache_of(
        [
            printing("Spidey", "om1", "1", released_at="2025-09-23", digital=True),
            printing(
                "Spidey",
                "spm",
                "14",
                released_at="2025-09-26",
                border_color="borderless",
                frame_effects=["inverted"],
            ),
        ]
    )
    assert numbers(scryfall.lookup(["Spidey"], prefer_oldest=True)) == {
        "Spidey": "spm#14"
    }
    assert numbers(scryfall.lookup(["Spidey"], ["om1"])) == {"Spidey": "om1#1"}


def test_a_flavor_name_stands_for_its_card(cache_of):  # noqa: F811
    cache_of(
        [
            printing("Pack Rat", "rtr", "72", released_at="2012-10-05"),
            printing(
                "Pack Rat",
                "sld",
                "9",
                released_at="2022-01-01",
                set_type="box",
                flavor_name="Rodents of Unusual Size",
            ),
        ]
    )
    df = cards.card_table(["Rodents of Unusual Size"], prefer_oldest=True)
    assert picked(df) == ["RTR#72"]
    assert df["oracle_name"].to_list() == ["Pack Rat"]
    assert picked(cards.card_table(["Rodents of Unusual Size"], ["SLD"])) == ["SLD#9"]


def test_an_alias_two_cards_carry_is_left_unmatched(cache_of):  # noqa: F811
    cache_of(
        [
            printing("Pack Rat", "sld", "9", flavor_name="Rodent"),
            printing("Rat Colony", "sld", "10", flavor_name="Rodent"),
        ]
    )
    assert scryfall.lookup(["Rodent"], respell=False) == {}


def test_notes_go_to_stderr_so_piped_output_stays_clean(bolts, capfd):
    cards.card_table([{"name": "Bolt", "set_code": "zzz"}, "Nope"])
    out, err = capfd.readouterr()
    assert out == ""
    assert "isn't printed in ZZZ" in err and "Nope" in err
