import gzip
import json

import pytest

from spells import cards, scryfall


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
    monkeypatch.setattr(cards, "_booster_source_sets", lambda code: ["TST", "SPG"])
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
