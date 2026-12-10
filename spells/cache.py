"""
Module for caching the result of distributed dataframe calculations to parquet files.

Caches are keyed by a hash that is function of set code, aggregation type, base filter,
and groupbys.

Caches are cleared per-set when new files are downloaded.
"""

import datetime as dt
from enum import StrEnum
import os
from pathlib import Path
import sys

from spells import console

import polars as pl

from spells.enums import EventType, TimePeriod


class Env(StrEnum):
    PROD = "prod"
    TEST = "test"


env = Env.PROD


class DataDir(StrEnum):
    CACHE = "cache"
    EXTERNAL = "external"
    RATINGS = "ratings"
    DECK_COLOR = "deck_color"
    DRAFT = "draft"
    SCRYFALL = "scryfall"


def set_test_env():
    global env
    env = Env.TEST


def set_prod_env():
    global env
    env = Env.PROD


def data_home() -> str:
    is_win = sys.platform == "win32"
    global env

    if env == Env.TEST:
        return os.path.expanduser(
            os.environ.get(
                "SPELLS_TEST_HOME",
                r"~\AppData\Local\SpellsTest"
                if is_win
                else "~/.local/share/spellstest/",
            )
        )

    return os.path.expanduser(
        os.environ.get(
            "SPELLS_DATA_HOME",
            os.environ.get(
                "XDG_DATA_HOME",
                r"~\AppData\Local\Spells" if is_win else "~/.local/share/spells/",
            ),
        )
    )


def ad_hoc_dir():
    ad_hoc_dir = Path(data_home()) / "ad_hoc"
    if not os.path.isdir(ad_hoc_dir):
        os.makedirs(ad_hoc_dir)
    return ad_hoc_dir


def save_ad_hoc_dataset(df: pl.DataFrame, key: str):
    df.write_parquet(ad_hoc_dir() / f"{key}.parquet")


def read_ad_hoc_dataset(key: str):
    path = ad_hoc_dir() / f"{key}.parquet"
    if os.path.exists(path):
        return pl.read_parquet(ad_hoc_dir() / f"{key}.parquet")
    else:
        return None


def create_test_data(set_code: str, test_num_drafts: int = 100):
    """
    run from prod environment to write test data for `set_code` into
    the test environment. Then set `SPELLS_DATA_HOME=test_data_home`
    to run from the test environment
    """

    context_df = pl.scan_parquet(
        data_file_path(set_code, "context", EventType.PREMIER)
    ).collect()
    picks_per_pack = context_df["picks_per_pack"][0]

    draft_df = (
        pl.scan_parquet(data_file_path(set_code, "draft", EventType.PREMIER))
        .head(50 * (test_num_drafts + 2))
        .collect()
    )

    sample_draft_ids = (
        draft_df.group_by("draft_id")
        .len()
        .filter(pl.col("len") == picks_per_pack * 3)["draft_id"][0:test_num_drafts]
    )

    draft_sample_df = draft_df.filter(pl.col("draft_id").is_in(sample_draft_ids))
    game_sample_df = (
        pl.scan_parquet(data_file_path(set_code, "game", EventType.PREMIER))
        .filter(pl.col("draft_id").is_in(sample_draft_ids))
        .collect()
    )
    card_df = pl.scan_parquet(data_file_path(set_code, "card")).collect()

    set_test_env()
    if not os.path.isdir(set_dir := external_set_path(set_code)):
        os.makedirs(set_dir)
    context_df.write_parquet(data_file_path(set_code, "context", EventType.PREMIER))
    draft_sample_df.write_parquet(data_file_path(set_code, "draft", EventType.PREMIER))
    game_sample_df.write_parquet(data_file_path(set_code, "game", EventType.PREMIER))
    card_df.write_parquet(data_file_path(set_code, "card"))
    set_prod_env()


def data_dir_path(cache_dir: DataDir) -> str:
    """
    Where 17Lands data is stored. MDU_DATA_DIR environment variable is used, if it exists,
    otherwise the cwd is used
    """
    is_win = sys.platform == "win32"

    ext = {
        DataDir.CACHE: "Cache" if is_win else "cache",
        DataDir.EXTERNAL: "External" if is_win else "external",
        DataDir.RATINGS: "Ratings" if is_win else "ratings",
        DataDir.DECK_COLOR: "DeckColor" if is_win else "deck_color",
        DataDir.DRAFT: "Draft" if is_win else "draft",
        DataDir.SCRYFALL: "Scryfall" if is_win else "scryfall",
    }[cache_dir]

    data_dir = os.path.join(data_home(), ext)
    return data_dir


def external_set_path(set_code):
    return os.path.join(data_dir_path(DataDir.EXTERNAL), set_code)


def data_file_path(set_code, dataset_type: str, event_type: EventType | None = None):
    # card attributes come from MTGJSON and are set-level (one per set, shared
    # across formats). draft, game, and context are all format-specific and
    # require an event_type.
    if dataset_type == "card":
        return os.path.join(external_set_path(set_code), f"{set_code}_card.parquet")

    assert (
        event_type is not None
    ), f"event_type is required to locate {dataset_type} files"
    return os.path.join(
        external_set_path(set_code), f"{set_code}_{event_type}_{dataset_type}.parquet"
    )


PREMIER_EVENT_TYPES = (EventType.PREMIER_COMBINED, EventType.PREMIER)


def premier_event_type(set_code: str) -> EventType:
    """The event type holding a set's Premier Draft data on disk.

    17Lands publishes newer sets' Premier and Contender drafts together as
    PremierDraftCombined, which then stands in for PremierDraft.
    """
    for event_type in PREMIER_EVENT_TYPES:
        if os.path.isfile(data_file_path(set_code, "draft", event_type)):
            return event_type
    return EventType.PREMIER


def _card_ratings_stub(
    event_type: EventType,
    user_group: str,
    deck_color: str,
    time_period: TimePeriod,
) -> str:
    return f"{event_type}_{user_group}_{deck_color}_{time_period}"


def card_ratings_file_stub(
    set_code: str,
    event_type: EventType,
    user_group: str,
    deck_color: str,
    time_period: TimePeriod,
) -> tuple[str, str]:
    """Directory + filename prefix shared by every dated snapshot of this
    query, for globbing to find the most recently cached one."""
    return os.path.join(
        data_dir_path(DataDir.RATINGS),
        set_code,
    ), _card_ratings_stub(event_type, user_group, deck_color, time_period)


def card_ratings_file_path(
    set_code: str,
    event_type: EventType,
    user_group: str,
    deck_color: str,
    time_period: TimePeriod,
    as_of: dt.date,
) -> tuple[str, str]:
    target_dir, stub = card_ratings_file_stub(
        set_code, event_type, user_group, deck_color, time_period
    )
    return target_dir, f"{stub}_{as_of.strftime('%Y-%m-%d')}.json"


def draft_file_path(draft_id: str) -> tuple[str, str]:
    """Completed drafts are immutable, so files are cached indefinitely by id."""
    return data_dir_path(DataDir.DRAFT), f"{draft_id}.json"


def _deck_color_stub(
    event_type: EventType,
    user_group: str,
    time_period: TimePeriod,
) -> str:
    return f"{event_type}_{user_group}_{time_period}"


def deck_color_file_stub(
    set_code: str,
    event_type: EventType,
    user_group: str,
    time_period: TimePeriod,
) -> tuple[str, str]:
    """Directory + filename prefix shared by every dated snapshot of this
    query, for globbing to find the most recently cached one."""
    return os.path.join(
        data_dir_path(DataDir.DECK_COLOR),
        set_code,
    ), _deck_color_stub(event_type, user_group, time_period)


def deck_color_file_path(
    set_code: str,
    event_type: EventType,
    user_group: str,
    time_period: TimePeriod,
    as_of: dt.date,
) -> tuple[str, str]:
    target_dir, stub = deck_color_file_stub(
        set_code, event_type, user_group, time_period
    )
    return target_dir, f"{stub}_{as_of.strftime('%Y-%m-%d')}.json"


def cache_dir_for_set(set_code: str) -> str:
    return os.path.join(data_dir_path(DataDir.CACHE), set_code)


def cache_path_for_key(set_code: str, cache_key: str) -> str:
    return os.path.join(cache_dir_for_set(set_code), cache_key + ".parquet")


def cache_exists(set_code: str, cache_key: str) -> bool:
    return os.path.isdir(cache_dir_for_set(set_code)) and os.path.isfile(
        cache_path_for_key(set_code, cache_key)
    )


def read_cache(set_code: str, cache_key: str) -> pl.DataFrame:
    return pl.read_parquet(cache_path_for_key(set_code, cache_key))


def write_cache(set_code: str, cache_key: str, df: pl.DataFrame) -> None:
    cache_dir = cache_dir_for_set(set_code)
    if not os.path.isdir(cache_dir):
        os.makedirs(cache_dir)

    df.write_parquet(cache_path_for_key(set_code, cache_key))


def clean(set_code: str) -> int:
    if set_code == "all":
        cache_dir = data_dir_path(DataDir.CACHE)
        with os.scandir(cache_dir) as set_dir:
            for entry in set_dir:
                clean(entry.name)
        return 0

    cache_dir = cache_dir_for_set(set_code)
    if os.path.isdir(cache_dir):
        with os.scandir(cache_dir) as set_dir:
            count = 0
            for entry in set_dir:
                if not entry.name.endswith(".parquet"):
                    console.info(
                        f"Unexpected file {entry.name} found in local cache, please sort that out!",
                    )
                    return 1
                count += 1
                os.remove(entry)
            console.info(f"Removed {count} files from local cache for set {set_code}")
        os.rmdir(cache_dir)
        console.info(f"Removed local cache dir {cache_dir}")
        return 0
    else:
        console.info(f"No local cache found for set {set_code}")
        return 0
