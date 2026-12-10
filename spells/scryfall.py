"""Local cache of Scryfall's bulk card data, the card source for spells and other apps.

One SQLite file holds every printing exactly as Scryfall sent it (`printings.data`),
next to indexed columns for lookup by id, name, face name, set, collector number and
language. Its `meta` table records which bulk file and language it came from and
Scryfall's `updated_at`, which doubles as the cache version.
"""

import datetime as dt
import gzip
import json
import os
import re
import sqlite3
from collections.abc import Iterable, Iterator, Sequence
from contextlib import closing

from spells import cache, console, http
from spells.cache import DataDir

BULK_DATA_URL = "https://api.scryfall.com/bulk-data"
DEFAULT_CARDS = "default_cards"
ALL_CARDS = "all_cards"

# sync() keeps whatever bulk file and language the cache already holds
KEEP = object()

# the cache's table layout; a cache built with another one is rebuilt on sync
SCHEMA_VERSION = "3"

SCHEMA = """
create table printings (
    id text primary key,
    oracle_id text,
    name text not null,
    set_code text not null,
    collector_number text not null,
    lang text not null,
    data text not null
);
create table face_names (id text not null, name text not null);
-- names a printing carries other than its card's, such as OM1's Arena names
-- and Secret Lair flavor names
create table printed_names (id text not null, name text not null);
create table meta (key text primary key, value text);
"""

INDEXES = """
create index printings_name on printings (name);
create index printings_set on printings (set_code, collector_number);
create index printings_lang on printings (lang);
create index printings_oracle on printings (oracle_id);
create index face_names_name on face_names (name);
create index printed_names_name on printed_names (name);
"""


def scryfall_dir() -> str:
    return cache.data_dir_path(DataDir.SCRYFALL)


def db_path() -> str:
    return os.path.join(scryfall_dir(), "cards.sqlite")


def connect() -> sqlite3.Connection:
    """A read-only connection to the cache."""
    return sqlite3.connect(f"file:{db_path()}?mode=ro", uri=True)


def meta() -> dict | None:
    """What the cache holds, or None if it has never been synced."""
    if not os.path.isfile(db_path()):
        return None
    with closing(connect()) as db:
        stored = dict(db.execute("select key, value from meta"))
    return {**stored, "lang": stored.get("lang") or None}


def _bulk_entry(bulk_type: str) -> dict:
    listing = http.get_json(BULK_DATA_URL)["data"]
    return next(entry for entry in listing if entry["type"] == bulk_type)


def _printings(gz_path: str, lang: str | None) -> Iterator[tuple[dict, str]]:
    with gzip.open(gz_path, "rt", encoding="utf-8") as f:
        for line in f:
            card = json.loads(line)
            if lang is None or card["lang"] == lang:
                yield card, line.rstrip("\n")


def _build(gz_path: str, path: str, lang: str | None, meta_values: dict) -> int:
    if os.path.exists(path):
        os.remove(path)
    db = sqlite3.connect(path)
    try:
        db.executescript(SCHEMA)
        count = 0
        for card, line in _printings(gz_path, lang):
            db.execute(
                "insert into printings values (?, ?, ?, ?, ?, ?, ?)",
                (
                    card["id"],
                    card.get("oracle_id"),
                    card["name"],
                    card["set"],
                    card["collector_number"],
                    card["lang"],
                    line,
                ),
            )
            faces = card.get("card_faces", [])
            db.executemany(
                "insert into face_names values (?, ?)",
                [(card["id"], face["name"]) for face in faces],
            )
            db.executemany(
                "insert into printed_names values (?, ?)",
                [(card["id"], alias) for alias in _aliases(card)],
            )
            count += 1
        db.executescript(INDEXES)
        db.executemany(
            "insert into meta values (?, ?)",
            [
                (key, value)
                for key, value in {**meta_values, "printings": count}.items()
            ],
        )
        db.commit()
    finally:
        db.close()
    return count


def sync(lang: str | None | object = KEEP, force: bool = False) -> int:
    """Bring the cache up to date with Scryfall, downloading only when Scryfall has
    published newer bulk data than the cache holds.

    `lang=None` uses Scryfall's `default_cards` (English where an English printing
    exists). A language code such as "ja" keeps only that language's printings from
    `all_cards`. By default the cache keeps its current choice.
    """
    current = meta()
    if lang is KEEP:
        lang = current["lang"] if current else None
    bulk_type = DEFAULT_CARDS if lang is None else ALL_CARDS

    entry = _bulk_entry(bulk_type)
    if (
        not force
        and current is not None
        and current.get("schema") == SCHEMA_VERSION
        and (current["bulk_type"], current["lang"], current["updated_at"])
        == (bulk_type, lang, entry["updated_at"])
    ):
        console.info(f"Scryfall cache is current ({bulk_type}, {entry['updated_at']})")
        return 0

    os.makedirs(scryfall_dir(), exist_ok=True)
    gz_path = os.path.join(scryfall_dir(), f"{bulk_type}.jsonl.gz")
    part = f"{db_path()}.part"
    http.download(entry["jsonl_download_uri"], gz_path, description=bulk_type)
    try:
        count = _build(
            gz_path,
            part,
            lang,
            {
                "bulk_type": bulk_type,
                "lang": lang or "",
                "updated_at": entry["updated_at"],
                "synced_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                "schema": SCHEMA_VERSION,
            },
        )
        if count == 0:
            raise ValueError(
                f"Scryfall's bulk data has no printings in language {lang!r}"
            )
        os.replace(part, db_path())
    finally:
        os.remove(gz_path)
        if os.path.exists(part):
            os.remove(part)

    console.info(
        f"Wrote {count} printings to {db_path()} "
        f"({bulk_type}{f', lang {lang}' if lang else ''}, {entry['updated_at']})"
    )
    return 0


def ensure() -> None:
    """Sync once if the cache has never been built; otherwise use it as it is."""
    if meta() is None:
        sync()


# not cards a drafter can hold
SKIPPED_LAYOUTS = frozenset({"token", "double_faced_token", "emblem", "art_series"})

VARIANT_FRAMES = frozenset({"showcase", "extendedart", "inverted", "etched"})

# a preview stand-in, not a scan of the card
UNSCANNED = frozenset({"placeholder", "missing"})

# sets of playable cards, whose printings are the card as most players know it,
# unlike a Secret Lair, bonus sheet or other collector product
DRAFT_SET_TYPES = frozenset(
    {
        "core",
        "expansion",
        "masters",
        "draft_innovation",
        "commander",
        "planechase",
        "starter",
        "funny",
    }
)

# a number like 80a is one of an early set's regular alternate arts
REGULAR_NUMBER = re.compile(r"\d+[a-f]?")


def seventeen_lands_name(card: dict) -> str:
    """17Lands names split cards in full and other multi-face cards by their
    front face."""
    faces = card.get("card_faces")
    if faces and card.get("layout") != "split":
        return faces[0]["name"]
    return card["name"]


def _is_variant(card: dict) -> bool:
    return (
        not REGULAR_NUMBER.fullmatch(card["collector_number"])
        or card.get("promo", False)
        or card.get("variation", False)
        or card.get("full_art", False)
        or card.get("border_color") == "borderless"
        or bool(VARIANT_FRAMES & set(card.get("frame_effects") or ()))
    )


def _preference(card: dict, set_codes: Sequence[str], oldest: bool = False) -> tuple:
    """Sort key: the first set listed, then English, then a physical card over
    a digital-only one, then the regular printing over showcase, borderless
    and promo treatments, then a scanned image over a placeholder, then a
    playable set's printing over a Secret Lair or other product's, then the
    newest printing (or the oldest) and, within a set, the lowest collector
    number, 80a before 80b."""
    set_code = card["set"].lower()
    number = re.match(r"(\d+)(.*)", card["collector_number"])
    return (
        set_codes.index(set_code) if set_code in set_codes else len(set_codes),
        card["lang"] != "en",
        card.get("digital", False),
        _is_variant(card),
        card.get("image_status", "missing") in UNSCANNED,
        card.get("set_type") not in DRAFT_SET_TYPES,
        (1 if oldest else -1) * dt.date.fromisoformat(card["released_at"]).toordinal(),
        (int(number[1]), number[2]) if number else (float("inf"), ""),
    )


def lookup(
    names: Iterable[str],
    set_codes: Sequence[str] = (),
    respell: bool = True,
    prefer_oldest: bool = False,
) -> dict[str, dict]:
    """The preferred printing of each name, as Scryfall's JSON.

    Names are matched as 17Lands spells them, or by Scryfall's full name.
    `set_codes` lists the sets to prefer, in order; a name printed in none of
    them comes from whichever printing ranks best across the whole cache: the
    newest, which carries the current text, or with `prefer_oldest` the
    original printing, as a cube wants.
    A name no card has may be one printed on a card in place of its own, such
    as OM1's Arena names or a Secret Lair flavor name; it stands for that card,
    whose printings are ranked the same way. Names that still match nothing
    are tried by spelling, unless `respell` is off. Names the cache doesn't
    have are left out.
    """
    wanted = set(names)
    preferred_sets = [code.lower() for code in set_codes]
    candidates: dict[str, list[dict]] = {}
    by_alias: dict[str, set[str]] = {}
    with closing(connect()) as db:
        ordered = sorted(wanted)
        for start in range(0, len(ordered), 500):
            chunk = ordered[start : start + 500]
            marks = ",".join("?" * len(chunk))
            rows = db.execute(
                f"""select data from printings where name in ({marks})
                union
                select p.data from face_names f join printings p using (id)
                where f.name in ({marks})
                union
                select p.data from printed_names n join printings p using (id)
                where n.name in ({marks})""",
                chunk * 3,
            )
            for (data,) in rows:
                card = json.loads(data)
                if card.get("layout") in SKIPPED_LAYOUTS:
                    continue
                names_of_card = {seventeen_lands_name(card), card["name"]}
                for key in names_of_card & wanted:
                    candidates.setdefault(key, []).append(card)
                for key in (_aliases(card) - names_of_card) & wanted:
                    by_alias.setdefault(key, set()).add(seventeen_lands_name(card))

    found = {
        name: min(
            printings, key=lambda card: _preference(card, preferred_sets, prefer_oldest)
        )
        for name, printings in candidates.items()
    }
    # a real card's name is never taken by another card's alias
    aliases = {}
    for alias, real in by_alias.items():
        if alias in found:
            continue
        if len(real) > 1:
            console.note(f"{alias!r} could be any of {sorted(real)}; left unmatched")
            continue
        aliases[alias] = real.pop()
    if aliases:
        printings = lookup(
            set(aliases.values()),
            preferred_sets,
            respell=False,
            prefer_oldest=prefer_oldest,
        )
        found |= {
            alias: printings[real]
            for alias, real in aliases.items()
            if real in printings
        }
    if respell and (unmatched := wanted - found.keys()):
        found |= _respelled(unmatched, preferred_sets, prefer_oldest)
    return found


def printings_at(keys: Iterable[tuple[str, str]]) -> dict[tuple[str, str], dict]:
    """The printing at each (set code, collector number), as Scryfall's JSON,
    keyed as given; English where the cache holds other languages too. Keys
    the cache doesn't have are left out."""
    found = {}
    with closing(connect()) as db:
        for set_code, number in set(keys):
            rows = db.execute(
                "select data from printings where set_code = ? and collector_number = ?",
                (set_code.lower(), number),
            )
            printings = [json.loads(data) for (data,) in rows]
            if printings:
                found[(set_code, number)] = min(
                    printings, key=lambda card: card["lang"] != "en"
                )
    return found


def _aliases(card: dict) -> set[str]:
    """Names printed on a card in place of its own: a printed name (OM1's Arena
    names, or the card's name in another language) or a flavor name."""
    return {
        part[field]
        for part in [card, *card.get("card_faces", [])]
        for field in ("printed_name", "flavor_name")
        if part.get(field)
    }


def names_of(card: dict) -> set[str]:
    """Every name a printing answers to: its own, its faces' and its aliases."""
    faces = card.get("card_faces", [])
    return (
        {card["name"], seventeen_lands_name(card)}
        | {face["name"] for face in faces if "name" in face}
        | _aliases(card)
    )


def _spelling(name: str) -> str:
    """A name with case, punctuation and spacing ignored. 17Lands writes a
    character it can't encode as `?`, which is kept to match any one letter."""
    return re.sub(r"[^\w?]", "", name.casefold())


def _spelling_pattern(name: str) -> re.Pattern:
    # Alchemy's rebalanced `A-` cards aren't in Scryfall's bulk data, so they
    # match the card they rebalance
    name = name.removeprefix("A-")
    return re.compile(
        "".join("\\w" if c == "?" else re.escape(c) for c in _spelling(name)) + "$"
    )


def _respelled(
    names: Iterable[str], preferred_sets: Sequence[str], prefer_oldest: bool
) -> dict[str, dict]:
    """Printings for names 17Lands spells differently from Scryfall, matched by
    spelling: the preferred sets first, then the whole cache. A spelling that
    fits more than one card is left unmatched."""
    in_sets = "where p.set_code in ({})".format(",".join("?" * len(preferred_sets)))
    names_query = """select p.name from printings p {where}
        union select f.name from face_names f join printings p using (id) {where}
        union select n.name from printed_names n join printings p using (id) {where}"""
    with closing(connect()) as db:
        scopes = [
            [
                row[0]
                for row in db.execute(
                    names_query.format(where=in_sets), preferred_sets * 3
                )
            ]
            if preferred_sets
            else [],
            [row[0] for row in db.execute(names_query.format(where=""))],
        ]
    spellings = [{_spelling(real): real for real in scope} for scope in scopes]

    matches = {}
    for name in names:
        pattern = _spelling_pattern(name)
        for spelled in spellings:
            # the name's own spelling already failed the exact lookup, as a
            # back face or a token does
            hits = {
                real
                for key, real in spelled.items()
                if pattern.match(key) and real != name
            }
            if len(hits) == 1:
                matches[name] = hits.pop()
                break
            if len(hits) > 1:
                console.note(f"{name!r} could be any of {sorted(hits)}; left unmatched")
                break
    if not matches:
        return {}

    console.note(f"Matched {len(matches)} names by spelling:")
    console.note_detail(", ".join(f"{name} → {real}" for name, real in matches.items()))
    printings = lookup(
        set(matches.values()),
        preferred_sets,
        respell=False,
        prefer_oldest=prefer_oldest,
    )
    return {
        name: printings[real] for name, real in matches.items() if real in printings
    }
