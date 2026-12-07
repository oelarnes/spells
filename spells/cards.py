import json
import os
from enum import StrEnum

import polars as pl
import requests

from spells import cache
from spells import console
from spells import http
from spells import scryfall
from spells.enums import ColName, View, EventType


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


MTG_JSON_TEMPLATE = "https://mtgjson.com/api/v5/{set_code}.json"


def _fetch_mtg_json(set_code: str) -> dict:
    return http.get_json(MTG_JSON_TEMPLATE.format(set_code=set_code))


SUPERTYPES = frozenset({"Basic", "Legendary", "Snow", "World", "Ongoing", "Host"})


def _wubrg(colors) -> str:
    return "".join(color for color in "WUBRG" if color in (colors or ()))


def _extract_value(set_code: str, name: str, card: dict, field: CardAttr):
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
    scryfall.ensure()
    if booster_sets is None:
        booster_sets = booster_source_sets(draft_set_code)
    preferred = [draft_set_code] + [
        code for code in booster_sets if code != draft_set_code
    ]
    printings = scryfall.lookup(names, preferred)
    if missing := [name for name in names if name not in printings]:
        console.info(f"{len(missing)} cards not found in the Scryfall cache:")
        console.detail(", ".join(missing))

    return pl.DataFrame(
        [
            {
                field: _extract_value(
                    draft_set_code, name, printings.get(name, {}), field
                )
                for field in CardAttr
            }
            for name in names
        ]
    )


def names_from_parquet(draft_set_code: str, event_type: EventType) -> list[str]:
    """Extract card names from pack_card_* columns of a draft parquet."""
    draft_filepath = cache.data_file_path(draft_set_code, View.DRAFT, event_type)
    if not os.path.isfile(draft_filepath):
        raise FileNotFoundError(f"No {event_type} draft file for {draft_set_code}")
    columns = pl.scan_parquet(draft_filepath).collect_schema().names()
    prefix = "pack_card_"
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
