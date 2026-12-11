"""
download public data sets from 17Lands.com and generate a card
file containing card attributes using MTGJSON
"""

import gzip
import os
import shutil
from enum import StrEnum

import polars as pl
import requests
from polars.exceptions import ComputeError

from spells import cards
from spells import cache
from spells import console
from spells import http
from spells import scryfall
from spells.catalog import DATASET_TEMPLATE, RESOURCE_TEMPLATE
from spells.enums import SUPERSEDED_BY, View, ColName, EventType, dataset_views
from spells.schema import schema
from spells.draft_data import summon


class FileFormat(StrEnum):
    CSV = "csv"
    PARQUET = "parquet"


def _add(
    set_code: str,
    event_type: EventType,
    force_download: bool = False,
) -> int:
    console.info(
        f"{'Refreshing' if force_download else 'Adding'} {set_code} {event_type} "
        f"in {cache.external_set_path(set_code)}",
    )

    names_view, *other_views = dataset_views(event_type)
    download_data_set(
        set_code, names_view, event_type=event_type, force_download=force_download
    )
    names = cards.names_from_parquet(set_code, event_type)
    # a new set's cards are only in a cache synced since it was released
    _sync_scryfall()
    booster_sets = cards.booster_source_sets(set_code)
    cards.write_card_file(
        set_code, names, force_download=force_download, booster_sets=booster_sets
    )
    for view in other_views:
        download_data_set(
            set_code, view, event_type=event_type, force_download=force_download
        )

    get_set_context(
        set_code,
        event_type=event_type,
        force_download=force_download,
        booster_sets=booster_sets,
    )
    _drop_superseded(set_code, event_type)
    return 0


def _drop_superseded(set_code: str, event_type: EventType) -> None:
    """17Lands publishes a set's Premier drafts, or its Sealed events, either
    alone or in a combined dataset, never both, so the combined dataset
    replaces the other."""
    for replaced, combined in SUPERSEDED_BY.items():
        if combined != event_type:
            continue
        prefix = f"{set_code}_{replaced}_"
        if any(
            name.startswith(prefix)
            for name in os.listdir(cache.external_set_path(set_code))
        ):
            console.info(f"{combined} replaces {set_code}'s {replaced} data")
            _remove_event_type(set_code, replaced)


def _sync_scryfall() -> None:
    """Keep the card cache current alongside 17Lands data, without letting a
    Scryfall outage fail the 17Lands download."""
    try:
        scryfall.sync()
    except requests.RequestException as e:
        console.error(f"Scryfall cache not updated: {e}")


def _add_card_only(set_code: str, event_type: EventType) -> int:
    console.info(
        f"Checking card file for {set_code} against existing {event_type} data",
    )
    try:
        names = cards.names_from_parquet(set_code, event_type)
    except FileNotFoundError as e:
        console.error(str(e))
        return 1

    # no force_download: builds the file if missing, validates and raises on
    # mismatch if it already exists — a spot check, not a rebuild
    cards.write_card_file(set_code, names)
    return 0


def _refresh(set_code: str, event_type: EventType):
    return _add(set_code, event_type=event_type, force_download=True)


def _refresh_card_only(set_code: str, event_type: EventType) -> int:
    console.info(
        f"Rebuilding card file for {set_code} from existing {event_type} data",
    )
    try:
        names = cards.names_from_parquet(set_code, event_type)
    except FileNotFoundError as e:
        console.error(str(e))
        return 1

    cards.write_card_file(set_code, names, force_download=True)
    cache.clean(set_code)
    return 0


def _remove(set_code: str):
    dir_path = cache.external_set_path(set_code)
    if os.path.isdir(dir_path):
        with os.scandir(dir_path) as set_dir:
            count = 0
            for entry in set_dir:
                if not entry.name.endswith(".parquet"):
                    console.info(
                        f"Unexpected file {entry.name} found in external cache, please sort that out!",
                    )
                    return 1
                count += 1
                os.remove(entry)
            console.info(
                f"Removed {count} files from external cache for set {set_code}"
            )
        os.rmdir(dir_path)
    else:
        console.info(f"No external cache found for set {set_code}")

    return cache.clean(set_code)


def _remove_event_type(set_code: str, event_type: EventType) -> int:
    """Delete one event type's datasets, leaving the rest of the set.

    The card file describes the whole set, so it only goes when the last event
    type does — a card file with no draft data beside it is not something the
    scanner would call a set, and nothing can rebuild from it.
    """
    dir_path = cache.external_set_path(set_code)
    if not os.path.isdir(dir_path):
        console.info(f"No external cache found for set {set_code}")
        return 1

    prefix = f"{set_code}_{event_type}_"
    removed = 0
    with os.scandir(dir_path) as entries:
        for entry in entries:
            if entry.name.startswith(prefix):
                os.remove(entry.path)
                removed += 1

    if not removed:
        console.info(f"No {event_type} data found for set {set_code}")
        return 1

    console.info(f"Removed {removed} {event_type} files for set {set_code}")

    leftovers = [e.name for e in os.scandir(dir_path)]
    if all(name == f"{set_code}_card.parquet" for name in leftovers):
        for name in leftovers:
            os.remove(os.path.join(dir_path, name))
        os.rmdir(dir_path)
        console.info(f"Removed {set_code}; no event types left")

    return cache.clean(set_code)


def _process_zipped_file(gzip_path, target_path):
    csv_path = gzip_path[:-3]
    part_path = f"{target_path}.part"
    try:
        # if polars supports streaming from file obj, we can just stream straight
        # from urllib.Request through GzipFile to sink_parquet without intermediate files
        with gzip.open(gzip_path, "rb") as f_in:
            with open(csv_path, "wb") as f_out:
                shutil.copyfileobj(f_in, f_out)  # type: ignore
        os.remove(gzip_path)

        dtypes = schema(csv_path)
        try:
            pl.scan_csv(csv_path, schema=dtypes).sink_parquet(part_path)
        except ComputeError:
            console.info(
                "Bad schema found, loading dataset into memory "
                "and attempting to cast to the correct schema"
            )
            inferred = pl.scan_csv(csv_path, new_columns=list(dtypes))
            inferred.select(
                pl.col(name).cast(dtype) for name, dtype in dtypes.items()
            ).collect().write_parquet(part_path)
        os.replace(part_path, target_path)
    finally:
        for path in (gzip_path, csv_path, part_path):
            if os.path.exists(path):
                os.remove(path)


def download_data_set(
    set_code,
    dataset_type: View,
    event_type: EventType,
    force_download=False,
    clear_set_cache=True,
):
    console.info(
        f"Downloading {set_code} {event_type} {dataset_type} dataset from 17Lands.com",
    )

    if not os.path.isdir(set_dir := cache.external_set_path(set_code)):
        os.makedirs(set_dir)

    target_path = cache.data_file_path(set_code, dataset_type, event_type)

    if os.path.isfile(target_path) and not force_download:
        console.info(
            f"File {target_path} already exists, use `spells refresh {set_code}` to overwrite",
        )
        return 1

    dataset_file = DATASET_TEMPLATE.format(
        set_code=set_code, dataset_type=dataset_type, event_type=event_type
    )
    source_url = RESOURCE_TEMPLATE.format(dataset_type=dataset_type) + dataset_file
    dataset_path = os.path.join(cache.external_set_path(set_code), dataset_file)
    console.info(f"Fetching {source_url}")
    http.download(source_url, dataset_path, description=dataset_file)

    console.info(
        "Unzipping and transforming to parquet (this might take a few minutes)..."
    )
    _process_zipped_file(dataset_path, target_path)
    console.info(f"Wrote file {target_path}")
    if clear_set_cache:
        cache.clean(set_code)

    return 0


# the fewest games a sealed dataset logs on a day for it to count as the
# release, rather than a handful of early games
RELEASE_DAY_MIN_GAMES = 100


def get_set_context(
    set_code: str,
    event_type: EventType,
    force_download=False,
    booster_sets: list[str] | None = None,
) -> int:
    context_fp = cache.data_file_path(set_code, "context", event_type)
    console.info("Calculating set context")
    if os.path.isfile(context_fp) and not force_download:
        console.info(
            f"File {context_fp} already exists, use `spells refresh {set_code}` to overwrite",
        )
        return 1

    if View.DRAFT in dataset_views(event_type):
        df = summon(
            set_code,
            columns=[ColName.NUM_TAKEN],
            group_by=[ColName.DRAFT_DATE, ColName.PICK_NUM],
            dataset_event_type=event_type,
        ).filter(pl.col(ColName.NUM_TAKEN) > 1000)
        picks_per_pack = pl.col(ColName.PICK_NUM).max()
    else:
        # a sealed dataset has no picks; its release is the first day with
        # games in earnest
        df = summon(
            set_code,
            columns=[ColName.NUM_GAMES],
            group_by=[ColName.DRAFT_DATE],
            dataset_event_type=event_type,
        ).filter(pl.col(ColName.NUM_GAMES) > RELEASE_DAY_MIN_GAMES)
        picks_per_pack = pl.lit(None, dtype=pl.Int64)

    context_df = df.select(
        [
            pl.col(ColName.DRAFT_DATE).min().alias("release_date"),
            picks_per_pack.alias("picks_per_pack"),
            # the sets the draft booster pulls from, which card lookups prefer
            pl.lit(
                cards.booster_source_sets(set_code)
                if booster_sets is None
                else booster_sets,
                dtype=pl.List(pl.String),
            ).alias("booster_sets"),
        ]
    )

    context_df.write_parquet(context_fp)

    console.info(f"Wrote file {context_fp}")

    return 0
