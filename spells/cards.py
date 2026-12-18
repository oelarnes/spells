import datetime as dt
import json
import os
from collections.abc import Sequence
from enum import StrEnum

import polars as pl
import requests

from spells import cache
from spells import console
from spells import http
from spells import scryfall
from spells.enums import ColName, View, EventType, dataset_views


class CardAttr(StrEnum):
    NAME = ColName.NAME
    SET_CODE = ColName.SET_CODE
    COLOR = ColName.COLOR
    RARITY = ColName.RARITY
    COLOR_IDENTITY = ColName.COLOR_IDENTITY
    CARD_TYPE = ColName.CARD_TYPE
    SUBTYPE = ColName.SUBTYPE
    MANA_VALUE = ColName.MANA_VALUE
    MANA_COST = ColName.MANA_COST
    POWER = ColName.POWER
    TOUGHNESS = ColName.TOUGHNESS
    IS_BONUS_SHEET = ColName.IS_BONUS_SHEET
    IS_DFC = ColName.IS_DFC
    ORACLE_TEXT = ColName.ORACLE_TEXT
    CARD_JSON = ColName.CARD_JSON
    SCRYFALL_ID = ColName.SCRYFALL_ID
    IMAGE_URL = ColName.IMAGE_URL
    ORACLE_NAME = ColName.ORACLE_NAME
    ORACLE_ID = ColName.ORACLE_ID
    COLLECTOR_NUMBER = ColName.COLLECTOR_NUMBER
    LAYOUT = ColName.LAYOUT
    TYPE_LINE = ColName.TYPE_LINE
    SUPERTYPE = ColName.SUPERTYPE
    LOYALTY = ColName.LOYALTY
    DEFENSE = ColName.DEFENSE
    SET_TYPE = ColName.SET_TYPE
    RELEASED_AT = ColName.RELEASED_AT
    ARENA_ID = ColName.ARENA_ID


class CardTableAttr(StrEnum):
    """Attributes only `card_table` provides: lists, which summon doesn't group
    or filter by."""

    FACES = "faces"
    KEYWORDS = "keywords"
    PRODUCED_MANA = "produced_mana"


FACE_FIELDS = (
    "name",
    "mana_cost",
    "type_line",
    "oracle_text",
    "power",
    "toughness",
    "loyalty",
    "defense",
)

ATTR_DTYPES = {
    **{attr: pl.String for attr in CardAttr},
    CardAttr.MANA_VALUE: pl.Float64,
    CardAttr.IS_BONUS_SHEET: pl.Boolean,
    CardAttr.IS_DFC: pl.Boolean,
    CardAttr.RELEASED_AT: pl.Date,
    CardAttr.ARENA_ID: pl.Int64,
    CardTableAttr.FACES: pl.List(
        pl.Struct({field: pl.String for field in FACE_FIELDS})
    ),
    CardTableAttr.KEYWORDS: pl.List(pl.String),
    CardTableAttr.PRODUCED_MANA: pl.List(pl.String),
}

# a draft set's attribute, which a card list has no draft set to measure against
TABLE_ATTRS = [attr for attr in CardAttr if attr != CardAttr.IS_BONUS_SHEET] + list(
    CardTableAttr
)

KEY_COLUMNS = (ColName.NAME, ColName.SET_CODE, ColName.COLLECTOR_NUMBER)
MISNAMED_KEYS = {"set": ColName.SET_CODE, "number": ColName.COLLECTOR_NUMBER}


MTG_JSON_TEMPLATE = "https://mtgjson.com/api/v5/{set_code}.json"


def _fetch_mtg_json(set_code: str) -> dict:
    return http.get_json(MTG_JSON_TEMPLATE.format(set_code=set_code))


SUPERTYPES = frozenset({"Basic", "Legendary", "Snow", "World", "Ongoing", "Host"})


def _wubrg(colors) -> str:
    return "".join(color for color in "WUBRG" if color in (colors or ()))


def _extract_value(
    set_code: str, name: str, card: dict, field: CardAttr | CardTableAttr
):
    # per-face fields come from the front face, the side 17Lands names the card by
    front = (card.get("card_faces") or [card])[0]
    types, _, subtypes = front.get("type_line", "").partition(" — ")
    match field:
        case CardAttr.NAME:
            return name
        case CardAttr.SET_CODE:
            return card.get("set", "").upper()
        case CardAttr.COLOR:
            return _wubrg(card.get("colors", front.get("colors")))
        case CardAttr.RARITY:
            return card.get("rarity", "")
        case CardAttr.COLOR_IDENTITY:
            return _wubrg(card.get("color_identity"))
        case CardAttr.CARD_TYPE:
            return " ".join(t for t in types.split() if t not in SUPERTYPES)
        case CardAttr.SUBTYPE:
            return subtypes
        case CardAttr.MANA_VALUE:
            return float(card.get("cmc", 0))
        case CardAttr.MANA_COST:
            return front.get("mana_cost", "")
        case CardAttr.POWER:
            return front.get("power")
        case CardAttr.TOUGHNESS:
            return front.get("toughness")
        case CardAttr.IS_BONUS_SHEET:
            return bool(card) and card["set"].upper() != set_code.upper()
        case CardAttr.IS_DFC:
            return bool(card.get("card_faces"))
        case CardAttr.ORACLE_TEXT:
            return front.get("oracle_text", "")
        case CardAttr.CARD_JSON:
            return json.dumps(card) if card else ""
        case CardAttr.SCRYFALL_ID:
            return card.get("id", "")
        case CardAttr.ORACLE_NAME:
            # the card's name in the Oracle reference rather than as 17Lands or
            # the printing spell it; a card the cache lacks keeps its own name
            return scryfall.seventeen_lands_name(card) if card else name
        case CardAttr.ORACLE_ID:
            # Scryfall's identifier for the card across every printing and
            # spelling; a reversible card carries it on its faces
            return card.get("oracle_id", front.get("oracle_id")) if card else None
        case CardAttr.IMAGE_URL:
            return (card.get("image_uris") or front.get("image_uris") or {}).get(
                "large", ""
            )
        case CardAttr.COLLECTOR_NUMBER:
            return card.get("collector_number", "")
        case CardAttr.LAYOUT:
            return card.get("layout", "")
        case CardAttr.TYPE_LINE:
            return front.get("type_line", "")
        case CardAttr.SUPERTYPE:
            return " ".join(t for t in types.split() if t in SUPERTYPES)
        case CardAttr.LOYALTY:
            return front.get("loyalty")
        case CardAttr.DEFENSE:
            return front.get("defense")
        case CardAttr.SET_TYPE:
            return card.get("set_type", "")
        case CardAttr.RELEASED_AT:
            released = card.get("released_at")
            return dt.date.fromisoformat(released) if released else None
        case CardAttr.ARENA_ID:
            return card.get("arena_id")
        case CardTableAttr.FACES:
            return [
                {field: face.get(field) for field in FACE_FIELDS}
                for face in card.get("card_faces") or [card]
            ]
        case CardTableAttr.KEYWORDS:
            return card.get("keywords", [])
        case CardTableAttr.PRODUCED_MANA:
            return card.get("produced_mana", [])


def booster_source_sets(draft_set_code: str) -> list[str]:
    """Sets the draft booster pulls from, per MTGJSON, or none if it doesn't say."""
    try:
        booster_info = _fetch_mtg_json(draft_set_code)["data"].get("booster") or {}
    except (requests.RequestException, KeyError):
        return []
    if not booster_info:
        return []
    booster_type = next(
        (kind for kind in ("play", "draft") if kind in booster_info),
        next(iter(booster_info)),
    )
    return booster_info[booster_type].get("sourceSetCodes", [])


def card_df(
    draft_set_code: str, names: list[str], booster_sets: list[str] | None = None
) -> pl.DataFrame:
    """Card attributes for `names` from the local Scryfall cache, preferring
    printings from the draft set and then the sets its booster pulls from.
    Without `booster_sets`, MTGJSON is asked for them."""
    if booster_sets is None:
        booster_sets = booster_source_sets(draft_set_code)
    preferred = [draft_set_code] + [
        code for code in booster_sets if code != draft_set_code
    ]
    table = card_table(names, preferred)

    # a card the cache lacks gets the values an empty printing gives, so card
    # attribute expressions never meet a null
    empty = {attr: _extract_value(draft_set_code, "", {}, attr) for attr in CardAttr}
    return table.select(
        pl.col(attr)
        if attr == CardAttr.NAME
        else (
            pl.col(CardAttr.SET_CODE).is_not_null()
            & (pl.col(CardAttr.SET_CODE) != draft_set_code.upper())
        ).alias(attr)
        if attr == CardAttr.IS_BONUS_SHEET
        else pl.col(attr).fill_null(pl.col(CardAttr.NAME))
        if attr == CardAttr.ORACLE_NAME
        else pl.col(attr).fill_null(empty[attr])
        if empty[attr] is not None
        else pl.col(attr)
        for attr in CardAttr
    )


def card_table(
    cards: Sequence[str | dict] | pl.DataFrame,
    set_codes: Sequence[str] = (),
    prefer_oldest: bool = False,
    respell: bool = True,
) -> pl.DataFrame:
    """Card attributes for a list of cards, one row per entry, from the local
    Scryfall cache.

    `cards` is a list of names, or rows (dicts or a DataFrame) keyed by any of
    `name`, `set_code` and `collector_number`, naming a card as precisely as
    the list knows it: a set and collector number pick that printing, a name
    and set the name's best printing in that set, and a name alone its best
    printing in `set_codes`, in order, or anywhere, by the rules of
    `scryfall.lookup`. Other columns are kept as they are, so a list can hold
    one card twice in different printings. Where a set doesn't print the
    name, the name's best printing elsewhere stands in; a card the cache lacks
    keeps its row, with null attributes.
    """
    rows, columns = _card_rows(cards)
    scryfall.ensure()
    printings = _resolve(
        rows, [code.lower() for code in set_codes], prefer_oldest, respell
    )

    table = []
    for row, card in zip(rows, printings):
        if card is None:
            attrs = {attr: None for attr in TABLE_ATTRS} | {
                key: row.get(key) for key in KEY_COLUMNS
            }
        else:
            name = row.get(ColName.NAME) or scryfall.seventeen_lands_name(card)
            attrs = {attr: _extract_value("", name, card, attr) for attr in TABLE_ATTRS}
        table.append(row | attrs)

    order = columns + [attr for attr in TABLE_ATTRS if attr not in columns]
    passthrough = (
        {col: dtype for col, dtype in cards.schema.items() if col not in KEY_COLUMNS}
        if isinstance(cards, pl.DataFrame)
        else {}
    )
    return pl.DataFrame(
        table,
        schema={col: passthrough.get(col) or ATTR_DTYPES.get(col) for col in order},
        infer_schema_length=None,
    )


def _card_rows(
    cards: Sequence[str | dict] | pl.DataFrame,
) -> tuple[list[dict], list[str]]:
    if isinstance(cards, pl.DataFrame):
        raw, columns = cards.to_dicts(), list(cards.columns)
    else:
        raw = [{ColName.NAME: c} if isinstance(c, str) else dict(c) for c in cards]
        columns = list(dict.fromkeys(key for row in raw for key in row))

    if misnamed := [key for key in columns if key in MISNAMED_KEYS]:
        raise ValueError(
            "Name the card keys "
            + ", ".join(f"{str(MISNAMED_KEYS[key])!r}, not {key!r}" for key in misnamed)
        )
    if taken := [
        col for col in columns if col in TABLE_ATTRS and col not in KEY_COLUMNS
    ]:
        raise ValueError(f"Rename input columns that are card attributes: {taken}")

    rows = []
    for index, row in enumerate(raw):
        keys = {
            key: str(row[key])
            for key in KEY_COLUMNS
            if row.get(key) is not None and str(row[key]) != ""
        }
        if ColName.NAME not in keys and len(keys) < 2:
            raise ValueError(
                f"Row {index} needs a name, or a set_code and collector_number: {row}"
            )
        rows.append({k: v for k, v in row.items() if k not in KEY_COLUMNS} | keys)
    return rows, columns


def _resolve(
    rows: list[dict], preferred: list[str], prefer_oldest: bool, respell: bool
) -> list[dict | None]:
    """Each row's printing, by the most specific keys it has."""
    by_number = scryfall.printings_at(
        (row[ColName.SET_CODE], row[ColName.COLLECTOR_NUMBER])
        for row in rows
        if ColName.SET_CODE in row and ColName.COLLECTOR_NUMBER in row
    )
    notes = []
    found: list[dict | None] = []
    by_name: dict[str | None, set[str]] = {}
    for row in rows:
        name, set_code = row.get(ColName.NAME), row.get(ColName.SET_CODE)
        card = None
        if ColName.COLLECTOR_NUMBER in row and set_code:
            key = (set_code, row[ColName.COLLECTOR_NUMBER])
            card = by_number.get(key)
            if card is None:
                notes.append(f"no printing at {set_code.upper()} #{key[1]}")
            elif name and scryfall._spelling(name) not in {
                scryfall._spelling(n) for n in scryfall.names_of(card)
            }:
                notes.append(
                    f"{set_code.upper()} #{key[1]} is {card['name']}, not {name}"
                )
        if card is None and name:
            by_name.setdefault(set_code.lower() if set_code else None, set()).add(name)
        found.append(card)

    printings = {
        (set_code, name): card
        for set_code, names in by_name.items()
        for name, card in scryfall.lookup(
            names,
            ([set_code] if set_code else []) + [s for s in preferred if s != set_code],
            respell=respell,
            prefer_oldest=prefer_oldest,
        ).items()
    }
    for index, row in enumerate(rows):
        if found[index] is not None or ColName.NAME not in row:
            continue
        name, set_code = row[ColName.NAME], row.get(ColName.SET_CODE)
        card = printings.get((set_code.lower() if set_code else None, name))
        if card is None:
            notes.append(f"{name} isn't in the Scryfall cache")
        elif set_code and card["set"] != set_code.lower():
            notes.append(
                f"{name} isn't printed in {set_code.upper()}; "
                f"using {card['set'].upper()} #{card['collector_number']}"
            )
        found[index] = card

    if notes:
        console.note(f"{len(notes)} cards not matched as listed:")
        console.note_detail("; ".join(notes))
    return found


NAME_COLUMN_PREFIX = {View.DRAFT: "pack_card_", View.GAME: "deck_"}


def names_from_parquet(draft_set_code: str, event_type: EventType) -> list[str]:
    """The set's card names, from the columns 17Lands pivots by card: a draft
    file's packs, or a game file's decks for a dataset with no draft data."""
    view = dataset_views(event_type)[0]
    filepath = cache.data_file_path(draft_set_code, view, event_type)
    if not os.path.isfile(filepath):
        raise FileNotFoundError(f"No {event_type} {view} file for {draft_set_code}")
    columns = pl.scan_parquet(filepath).collect_schema().names()
    prefix = NAME_COLUMN_PREFIX[view]
    return [col[len(prefix) :] for col in columns if col.startswith(prefix)]


class CardListUnavailable(LookupError):
    """MTGJSON has no card list for the set yet."""


def _seventeen_lands_name(card_dict: dict) -> str:
    """17Lands names split cards in full and every other multi-face card by its
    front face."""
    if card_dict.get("layout") == "split":
        return card_dict["name"]
    return card_dict.get("faceName") or card_dict["name"]


def draftable_names(draft_set_code: str) -> list[str]:
    """The set's own booster cards, for use before 17Lands has draft data.

    These are the cards numbered before the set's first basic land, leaving out
    alternate printings. Bonus-sheet cards from other sets aren't included.
    """
    try:
        set_json = _fetch_mtg_json(draft_set_code)
    except requests.HTTPError as e:
        if e.response is not None and e.response.status_code == 404:
            raise CardListUnavailable(
                f"MTGJSON has no card list for {draft_set_code} yet"
            ) from e
        raise

    numbered = sorted(
        (
            c
            for c in set_json["data"]["cards"]
            if c["number"].isdigit() and c.get("side") in (None, "a")
        ),
        key=lambda c: int(c["number"]),
    )
    first_basic = next(
        (i for i, c in enumerate(numbered) if "Basic" in c.get("supertypes", [])),
        None,
    )
    if first_basic is None:
        raise ValueError(f"MTGJSON lists no basic lands for {draft_set_code}")

    names = [_seventeen_lands_name(c) for c in numbered[:first_basic]]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise ValueError(
            f"{draft_set_code} numbers these cards more than once before its "
            f"basic lands: {', '.join(duplicates)}"
        )

    after_basics = sorted(
        {
            _seventeen_lands_name(c)
            for c in numbered[first_basic:]
            if "Basic" not in c.get("supertypes", [])
        }
        - set(names)
    )
    if after_basics:
        console.info(
            f"{len(after_basics)} cards numbered after {draft_set_code}'s basic "
            "lands are left out:"
        )
        console.detail(", ".join(after_basics))

    return names


BASIC_LANDS = frozenset({"Plains", "Island", "Swamp", "Mountain", "Forest"})


class CardFileMismatch(ValueError):
    """The card file on disk describes a different set of cards than the draft
    data does.

    Carries both sides so a caller can say which is which; formatting a
    readable summary is the caller's job, since the lists run to hundreds of
    names when the wrong set is compared.
    """

    def __init__(self, set_code: str, only_in_data: list[str], only_in_file: list[str]):
        self.set_code = set_code
        self.only_in_data = only_in_data
        self.only_in_file = only_in_file
        super().__init__(
            f"Card list for {set_code} is inconsistent with the existing file "
            f"({len(only_in_data)} only in draft data, "
            f"{len(only_in_file)} only in card file). "
            f"Run `spells cards {set_code} --rebuild` to regenerate."
        )


# the Scryfall cache version a card file was built from, on every row
SCRYFALL_VERSION = "scryfall_updated_at"


def _stored_booster_sets(draft_set_code: str) -> list[str] | None:
    """The booster sets recorded in any of the set's context files."""
    set_dir = cache.external_set_path(draft_set_code)
    if not os.path.isdir(set_dir):
        return None
    for entry in sorted(os.listdir(set_dir)):
        if entry.endswith("_context.parquet"):
            context = pl.read_parquet(os.path.join(set_dir, entry))
            if "booster_sets" in context.columns and len(context) == 1:
                return context["booster_sets"][0].to_list()
    return None


def _build_card_file(
    draft_set_code: str, names: list[str], booster_sets: list[str] | None
) -> None:
    if booster_sets is None:
        booster_sets = _stored_booster_sets(draft_set_code)
    df = card_df(draft_set_code, names, booster_sets)
    version = scryfall.meta()["updated_at"]
    card_filepath = cache.data_file_path(draft_set_code, View.CARD)
    os.makedirs(os.path.dirname(card_filepath), exist_ok=True)
    df.with_columns(pl.lit(version).alias(SCRYFALL_VERSION)).write_parquet(
        card_filepath
    )
    console.info(f"Wrote file {card_filepath}")


def read_card_file(draft_set_code: str) -> pl.DataFrame:
    """The set's card file, with any card attribute it predates filled in: an
    oracle name falls back to the card's own name, anything else is null."""
    df = pl.read_parquet(cache.data_file_path(draft_set_code, View.CARD))
    return df.with_columns(
        (pl.col(ColName.NAME) if attr == CardAttr.ORACLE_NAME else pl.lit(None)).alias(
            attr
        )
        for attr in CardAttr
        if attr not in df.columns
    )


def refresh_stale_card_file(
    draft_set_code: str, booster_sets: list[str] | None = None
) -> bool:
    """Rebuild the set's card file if it was built from older Scryfall data than
    the cache now holds, or lacks a card attribute spells now provides. Without
    a cache, or a card file, nothing changes."""
    current = scryfall.meta()
    card_filepath = cache.data_file_path(draft_set_code, View.CARD)
    if current is None or not os.path.isfile(card_filepath):
        return False
    existing = pl.read_parquet(card_filepath)
    if (
        SCRYFALL_VERSION in existing.columns
        and existing[SCRYFALL_VERSION][0] == current["updated_at"]
        and set(CardAttr) <= set(existing.columns)
    ):
        return False
    console.info(f"Rebuilding the {draft_set_code} card file from the Scryfall cache")
    _build_card_file(draft_set_code, existing["name"].to_list(), booster_sets)
    return True


def write_card_file(
    draft_set_code: str,
    names: list[str],
    force_download: bool = False,
    booster_sets: list[str] | None = None,
) -> int:
    """Write (or validate) the set-level card attribute parquet, a cache of the
    Scryfall utility's output for the set.

    Basic lands are always included: they appear in every set's game data but
    not always in draft packs (the `names_from_parquet` source) or the card
    ratings API, so the card file's name set is canonicalized to include them
    regardless of caller. On first call: builds the card file from the
    Scryfall cache. On subsequent calls with the same names: rebuilds it if the
    Scryfall cache has moved on, otherwise validates and returns 1. On
    subsequent calls with different names: raises ValueError — run
    `spells refresh {set_code}` to regenerate. With force_download=True:
    always overwrites.
    """
    names = sorted(set(names) | BASIC_LANDS)
    card_filepath = cache.data_file_path(draft_set_code, View.CARD)

    if os.path.isfile(card_filepath) and not force_download:
        existing = frozenset(pl.read_parquet(card_filepath)["name"].to_list())
        incoming = frozenset(names)
        if existing != incoming:
            raise CardFileMismatch(
                draft_set_code,
                only_in_data=sorted(incoming - existing),
                only_in_file=sorted(existing - incoming),
            )
        if refresh_stale_card_file(draft_set_code, booster_sets):
            return 0
        console.info(f"Card file validated ({len(names)} cards match)")
        return 1

    console.info("Writing card file from the Scryfall cache")
    _build_card_file(draft_set_code, names, booster_sets)
    return 0
