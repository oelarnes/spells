"""
This is where calculations are performed on the 17Lands public data sets and
aggregate calculations are returned.

Aggregate dataframes containing raw counts are cached in the local file system
for performance.
"""

import datetime
import functools
import hashlib
import re
import logging
import warnings
from inspect import signature
import os
from typing import Callable, TypeVar, Any

import polars as pl
from polars.exceptions import ColumnNotFoundError

from spells import cache
import spells.filter as spells_filter
from spells import manifest
from spells.columns import ColDef, ColSpec, get_specs
from spells.cards import (
    names_from_parquet,
    read_card_file,
    refresh_stale_card_file,
    write_card_file,
)
from spells.enums import (
    COMBINED_EVENT_TYPES,
    dataset_views,
    View,
    ColName,
    ColType,
    EventType,
    TimePeriod,
)
from spells.log import make_verbose
from spells.card_data_files import base_ratings_df, CacheUsage

DF = TypeVar("DF", pl.LazyFrame, pl.DataFrame)

FIRST_PICK_ONLY = (ColName.PICK_MAINDECK_RATE, ColName.PICK_SIDEBOARD_IN_RATE)
PICK_TWO_AGG_VERSION = 4


def _cache_key(args) -> str:
    """
    cache arguments by __str__ (based on the current value of a mutable, so be careful)
    """
    return hashlib.md5(str(args).encode("utf-8")).hexdigest()


@functools.lru_cache(maxsize=None)
def get_names(set_code: str) -> list[str]:
    card_fp = cache.data_file_path(set_code, View.CARD)
    card_view = pl.read_parquet(card_fp)
    return card_view.get_column("name").to_list()


def _get_card_context(
    set_code: str,
    specs: dict[str, ColSpec],
    card_context: pl.DataFrame | dict[str, dict[str, Any]] | None,
    set_context: pl.DataFrame | dict[str, Any] | None,
    event_type: EventType,
    card_only: bool = False,
    names: list[str] | None = None,
) -> dict[str, dict[str, Any]]:
    card_attr_specs = {
        col: spec
        for col, spec in specs.items()
        if spec.col_type == ColType.CARD_ATTR or col == ColName.NAME
    }

    if not card_only:
        col_def_map = _hydrate_col_defs(
            set_code,
            card_attr_specs,
            card_context,
            set_context,
            event_type,
            card_only=True,
        )

        columns = list(col_def_map.keys())

        fp = cache.data_file_path(set_code, View.CARD)
        if not os.path.isfile(fp):
            write_card_file(set_code, names_from_parquet(set_code, event_type))
        card_df = read_card_file(set_code)
        select_rows = _view_select(
            card_df, frozenset(columns), col_def_map, is_agg_view=False
        ).to_dicts()

        names = get_names(set_code)
        loaded_context = {row[ColName.NAME]: row for row in select_rows}

        for name in names:
            loaded_context[name] = loaded_context.get(name, {})
    else:
        if names is None:
            names = get_names(set_code)
        loaded_context = {name: {} for name in names}

    if card_context is not None:
        if isinstance(card_context, pl.DataFrame):
            try:
                card_context = {
                    row[ColName.NAME]: row for row in card_context.to_dicts()
                }
            except ColumnNotFoundError:
                raise ValueError("card_context DataFrame must have column 'name'")

        names = list(loaded_context.keys())
        for name in names:
            for col, value in card_context.get(name, {}).items():
                loaded_context[name][col] = value

    return loaded_context


def _determine_expression(
    col: str,
    spec: ColSpec,
    names: list[str],
    card_context: dict[str, dict],
    set_context: dict[str, Any],
) -> pl.Expr | tuple[pl.Expr, ...]:
    def seed_params(expr):
        params = {}

        sig_params = signature(expr).parameters
        if "names" in sig_params:
            params["names"] = names
        if "card_context" in sig_params:
            params["card_context"] = card_context
        if "set_context" in sig_params:
            params["set_context"] = set_context
        return params

    if spec.col_type == ColType.NAME_SUM:
        if spec.expr is not None:
            try:
                assert isinstance(
                    spec.expr, Callable
                ), f"NAME_SUM column {col} must have a callable `expr` accepting a `name` argument"
                unnamed_exprs = [
                    spec.expr(**{"name": name, **seed_params(spec.expr)})
                    for name in names
                ]

                expr = tuple(
                    map(
                        lambda ex, name: ex.alias(f"{col}_{name}"),
                        unnamed_exprs,
                        names,
                    )
                )
            except KeyError:
                logging.warning(
                    f"KeyError raised in calculation of {col}, probably caused by "
                    + "missing context. Column will have value `None`"
                )
                expr = tuple(pl.lit(None).alias(f"{col}_{name}") for name in names)
        else:
            expr = tuple(map(lambda name: pl.col(f"{col}_{name}"), names))

    elif spec.expr is not None:
        if isinstance(spec.expr, Callable):
            try:
                assert (
                    not spec.col_type == ColType.AGG
                ), f"AGG column {col} must be a pure spells expression"
                params = seed_params(spec.expr)
                if (
                    spec.col_type in (ColType.PICK_SUM, ColType.CARD_ATTR)
                    and "name" in signature(spec.expr).parameters
                ):
                    condition_col = (
                        ColName.PICK
                        if spec.col_type == ColType.PICK_SUM
                        else ColName.NAME
                    )
                    expr = pl.lit(None)
                    for name in names:
                        name_params = {"name": name, **params}
                        expr = (
                            pl.when(pl.col(condition_col) == name)
                            .then(spec.expr(**name_params))
                            .otherwise(expr)
                        )
                else:
                    expr = spec.expr(**params)
            except KeyError:
                expr = pl.lit(None)
        else:
            expr = spec.expr
        expr = expr.alias(col)

        if spec.col_type == ColType.AGG:
            expr = expr.fill_nan(None)
    else:
        expr = pl.col(col)

    return expr


def _infer_dependencies(
    name: str,
    expr: pl.Expr | tuple[pl.Expr, ...],
    specs: dict[str, ColSpec],
    names: list[str],
) -> set[str]:
    dependencies = set()
    tricky_ones = set()

    if isinstance(expr, pl.Expr):
        dep_cols = [c for c in expr.meta.root_names() if c != name]
        for dep_col in dep_cols:
            if dep_col in specs.keys():
                dependencies.add(dep_col)
            else:
                tricky_ones.add(dep_col)
    else:
        for idx, exp in enumerate(expr):
            pattern = f"_{names[idx]}$"
            dep_cols = [c for c in exp.meta.root_names() if c != name]
            for dep_col in dep_cols:
                if dep_col in specs.keys():
                    dependencies.add(dep_col)
                elif (
                    len(split := re.split(pattern, dep_col)) == 2 and split[0] in specs
                ):
                    dependencies.add(split[0])
                else:
                    tricky_ones.add(dep_col)

    for item in tricky_ones:
        found = False
        for n in names:
            pattern = f"_{n}$"
            if (
                not found
                and len(split := re.split(pattern, item)) == 2
                and split[0] in specs
            ):
                dependencies.add(split[0])
                found = True
        if not found:
            logging.warning(
                f"No column definition found matching dependency {item}! "
                + "`summon` will fail if called with this column"
            )

    return dependencies


def _get_set_context(
    set_code: str,
    set_context: pl.DataFrame | dict[str, Any] | None,
    event_type: EventType,
) -> dict[str, Any]:
    context_fp = cache.data_file_path(set_code, "context", event_type)

    context = {}
    if os.path.isfile(context_fp):
        context_df = pl.read_parquet(context_fp)
        if len(context_df) == 1:
            context.update(context_df.to_dicts()[0])

    if isinstance(set_context, pl.DataFrame):
        assert len(set_context) == 1, "Invalid set context provided"
        context.update(set_context.to_dicts()[0])
    elif isinstance(set_context, dict):
        context.update(set_context)

    return context


def _hydrate_col_defs(
    set_code: str,
    specs: dict[str, ColSpec],
    card_context: pl.DataFrame | dict[str, dict] | None,
    set_context: pl.DataFrame | dict[str, Any] | None,
    event_type: EventType,
    card_only: bool = False,
    names: list[str] | None = None,
):
    if not card_only:
        # the card file caches the Scryfall utility's output for the set
        refresh_stale_card_file(set_code)

    if names is None:
        names = get_names(set_code)

    set_context = _get_set_context(set_code, set_context, event_type)

    card_context = _get_card_context(
        set_code,
        specs,
        card_context,
        set_context,
        event_type,
        card_only=card_only,
        names=names,
    )

    assert len(names) > 0, "there should be names"
    hydrated = {}
    for col, spec in specs.items():
        expr = _determine_expression(col, spec, names, card_context, set_context)
        dependencies = _infer_dependencies(col, expr, specs, names)

        # a per-card column has one expression per card, each built from that
        # card's context, so all of them have to be in the signature
        sig_exprs = (expr,) if isinstance(expr, pl.Expr) else expr
        sig_expr = sig_exprs[0]
        try:
            expr_sig = hashlib.md5(
                "".join(e.meta.serialize(format="json") for e in sig_exprs).encode()
            ).hexdigest()
        except pl.exceptions.ComputeError:
            if spec.version is not None:
                expr_sig = col + spec.version
            else:
                logging.warning(
                    "Column %s has a non-serializable expression and no version, "
                    "so its cache signature is session-only and nothing will be "
                    "reused across runs. Set `version` on its ColSpec.",
                    col,
                )
                expr_sig = str(sig_expr)

        signature = str(
            (
                col,
                spec.col_type.value,
                expr_sig,
                sorted(dependencies),
            )
        )

        cdef = ColDef(
            name=col,
            col_type=spec.col_type,
            views=set(spec.views or set()),
            expr=expr,
            dependencies=dependencies,
            signature=signature,
        )
        hydrated[col] = cdef
    return hydrated


def _view_select(
    df: DF,
    view_cols: frozenset[str],
    col_def_map: dict[str, ColDef],
    is_agg_view: bool,
) -> DF:
    base_cols = frozenset()
    cdefs = [col_def_map[c] for c in sorted(view_cols)]
    select = []
    for cdef in cdefs:
        if isinstance(df, pl.DataFrame) and cdef.name in df.columns:
            base_cols = base_cols.union(frozenset({cdef.name}))
            select.append(cdef.name)
        elif is_agg_view:
            if cdef.col_type == ColType.AGG:
                base_cols = base_cols.union(cdef.dependencies)
                select.append(cdef.expr)
            else:
                base_cols = base_cols.union(frozenset({cdef.name}))
                select.append(cdef.name)
        else:
            if cdef.dependencies:
                base_cols = base_cols.union(cdef.dependencies)
            else:
                base_cols = base_cols.union(frozenset({cdef.name}))
            if isinstance(cdef.expr, tuple):
                select.extend(cdef.expr)
            else:
                select.append(cdef.expr)

    if base_cols != view_cols:
        df = _view_select(df, base_cols, col_def_map, is_agg_view)

    return df.select(select)


def _fetch_or_cache(
    calc_fn: Callable,
    set_code: str,
    cache_args,
    read_cache: bool = True,
    write_cache: bool = True,
):
    key = _cache_key(cache_args)

    if read_cache:
        if cache.cache_exists(set_code, key):
            logging.info(f"Cache {key} found")
            return cache.read_cache(set_code, key)

    logging.info("Cache not found, calculating")
    logging.debug(f"Signature:\n{cache_args}")
    df = calc_fn()

    if write_cache:
        cache.write_cache(set_code, key, df)

    return df


def _prepared(
    frame: pl.LazyFrame, cols_for_view: frozenset[str], m: manifest.Manifest
) -> pl.LazyFrame:
    selected = _view_select(frame, cols_for_view, m.col_def_map, is_agg_view=False)
    return selected.filter(m.filter.expr) if m.filter is not None else selected


def _pick_ordinal_col(ordinal: int) -> pl.Expr:
    return pl.lit(ordinal, dtype=pl.Int8).alias(ColName.PICK_ORDINAL)


def _pick_events(
    draft_df: pl.LazyFrame, view: View, event_type: EventType
) -> pl.LazyFrame:
    first = draft_df.with_columns(_pick_ordinal_col(1))
    if view != View.DRAFT or event_type != EventType.PICK_TWO:
        return first

    second = draft_df.drop(ColName.PICK).rename({ColName.PICK_2: ColName.PICK})
    second = second.with_columns(
        _pick_ordinal_col(2),
        *(
            pl.lit(None, dtype=pl.Float64).alias(col)
            for col in FIRST_PICK_ONLY
            if col in draft_df.collect_schema().names()
        ),
    )
    return pl.concat([first.drop(ColName.PICK_2), second], how="vertical_relaxed")


def _scan_dataset(set_code: str, view: View, event_type: EventType) -> pl.LazyFrame:
    if view not in dataset_views(event_type):
        raise ValueError(
            f"{event_type} has no {view} data: 17Lands publishes only "
            f"{', '.join(dataset_views(event_type))} data for it, so columns from "
            f"the {view} view, such as picks, aren't available"
        )
    return pl.scan_parquet(
        cache.data_file_path(set_code, view, event_type)
    ).with_columns(pl.lit(str(event_type)).alias(ColName.DATASET_EVENT_TYPE))


def _base_agg_df(
    set_code: str,
    m: manifest.Manifest,
    event_type: EventType,
    use_streaming: bool = True,
) -> pl.DataFrame:
    join_dfs = []
    group_by = m.base_view_group_by

    is_name_gb = ColName.NAME in group_by
    nonname_gb = tuple(gb for gb in group_by if gb != ColName.NAME)

    for view, cols_for_view in m.view_cols.items():
        if view == View.CARD:
            continue
        raw_df = _scan_dataset(set_code, view, event_type)

        sum_cols = tuple(
            c
            for c in cols_for_view
            if m.col_def_map[c].col_type in (ColType.PICK_SUM, ColType.GAME_SUM)
        )
        name_sum_cols = tuple(
            c for c in cols_for_view if m.col_def_map[c].col_type == ColType.NAME_SUM
        )

        if sum_cols or not name_sum_cols:
            # manifest will verify that GAME_SUM manifests do not use NAME grouping
            name_col_tuple = (
                (pl.col(ColName.PICK).alias(ColName.NAME),) if is_name_gb else ()
            )

            # per pick, so a pick-two row counts as the two picks it records
            per_pick_df = _prepared(
                _pick_events(raw_df, view, event_type), cols_for_view, m
            )
            sum_col_df = per_pick_df.select(nonname_gb + name_col_tuple + sum_cols)

            grouped = sum_col_df.group_by(group_by) if group_by else sum_col_df
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore",
                    "The old streaming engine is being deprecated",
                    DeprecationWarning,
                )
                join_dfs.append(grouped.sum().collect(streaming=use_streaming))

        # per pack, and both picks of a pick-two row come out of one pack, so
        # this counts the row once however many picks it records
        per_pack_df = (
            _prepared(raw_df.with_columns(_pick_ordinal_col(1)), cols_for_view, m)
            if name_sum_cols
            else None
        )

        for col in name_sum_cols:
            assert per_pack_df is not None

            names = get_names(set_code)
            expr = tuple(pl.col(f"{col}_{name}").alias(name) for name in names)

            pre_agg_df = per_pack_df.select(expr + nonname_gb)

            if nonname_gb:
                agg_df = pre_agg_df.group_by(nonname_gb).sum()
            else:
                agg_df = pre_agg_df.sum()

            index = nonname_gb if nonname_gb else None
            unpivoted = agg_df.unpivot(
                index=index,
                value_name=col,
                variable_name=ColName.NAME,
            )

            if not is_name_gb:
                grouped = (
                    unpivoted.drop("name").group_by(nonname_gb)
                    if nonname_gb
                    else unpivoted.drop("name")
                )
                df = grouped.sum().collect(streaming=use_streaming)
            else:
                df = unpivoted.collect(streaming=use_streaming)

            join_dfs.append(df)

    if group_by:
        joined_df = functools.reduce(
            lambda prev, curr: prev.join(curr, on=group_by, how="full", coalesce=True),
            join_dfs,
        )
    else:
        joined_df = pl.concat(join_dfs, how="horizontal")

    joined_df = joined_df.select(sorted(joined_df.schema.names()))
    return joined_df


EventTypeSpec = (
    EventType
    | str
    | list[EventType | str]
    | dict[str, "EventType | str | list[EventType | str]"]
)


_QUEUES_ONLY_IN_COMBINED = {
    queue: combined
    for combined, queues in COMBINED_EVENT_TYPES.items()
    for queue in queues
    if queue not in set(EventType)
}


def _dataset_event_type_arg(
    dataset_event_type: Any, event_type: Any, stacklevel: int
) -> Any:
    """Accept `event_type=`, the deprecated name of `dataset_event_type=`."""
    if event_type is None:
        return dataset_event_type
    if dataset_event_type is not None:
        raise TypeError(
            "Pass dataset_event_type alone: event_type is its deprecated name."
        )
    warnings.warn(
        "The `event_type=` argument is deprecated and will be removed in a "
        "future release: pass `dataset_event_type=` instead. It chooses the "
        "dataset to read, while the `event_type` column is each row's own queue.",
        FutureWarning,
        stacklevel=stacklevel + 1,
    )
    return event_type


def _check_dataset_event_type(dataset_event_type: EventType | str) -> None:
    if combined := _QUEUES_ONLY_IN_COMBINED.get(dataset_event_type):
        raise ValueError(
            f"{dataset_event_type} is published only inside {combined}. Read "
            f"that dataset and keep its rows with "
            f"filter_spec={{'event_type': '{dataset_event_type}'}}."
        )


def _event_type_cells(
    event_type: EventTypeSpec | None, codes: list[str]
) -> list[tuple[str, EventType]]:
    if event_type is None:
        per_code = {code: cache.premier_event_type(code) for code in codes}
    elif isinstance(event_type, dict):
        if missing := [code for code in codes if code not in event_type]:
            raise ValueError(
                f"No event type given for {', '.join(sorted(missing))}. Name "
                "every set in the dict, or pass one value to use for all."
            )
        per_code = {code: event_type[code] for code in codes}
    else:
        per_code = {code: event_type for code in codes}

    cells = []
    for code in codes:
        chosen = per_code[code]
        chosen = chosen if isinstance(chosen, list) else [chosen]
        if not chosen:
            raise ValueError(f"No event type given for {code}")
        for et in chosen:
            _check_dataset_event_type(et)
        cells.extend((code, et) for et in dict.fromkeys(chosen))
    return cells


def _normalize_context_keys(
    context: pl.DataFrame | dict | Any | None,
    cells: list[tuple[str, EventType]],
) -> dict[tuple[str, EventType], Any]:
    if context is None:
        return {cell: None for cell in cells}

    if isinstance(context, pl.DataFrame):
        result = {}
        for code, event_type in cells:
            cell_df = context
            if ColName.EXPANSION in cell_df.columns:
                cell_df = cell_df.filter(pl.col(ColName.EXPANSION) == code)
            if ColName.DATASET_EVENT_TYPE in cell_df.columns:
                cell_df = cell_df.filter(
                    pl.col(ColName.DATASET_EVENT_TYPE) == event_type
                )
            elif ColName.EVENT_TYPE in cell_df.columns:
                if event_type in COMBINED_EVENT_TYPES:
                    raise ValueError(
                        f"{code} {event_type} rows carry their own queue as "
                        f"event_type ({', '.join(COMBINED_EVENT_TYPES[event_type])}), "
                        "so a context frame can't be matched on it. Key the frame "
                        "by dataset_event_type instead, e.g. by including it in "
                        "the group_by that built it."
                    )
                cell_df = cell_df.filter(pl.col(ColName.EVENT_TYPE) == event_type)
            result[(code, event_type)] = cell_df
        return result

    if isinstance(context, dict):
        if any(isinstance(k, tuple) for k in context):
            return {cell: context.get(cell) for cell in cells}
        codes = {code for code, _ in cells}
        if context and all(k in codes for k in context):
            return {cell: context.get(cell[0]) for cell in cells}
        return {cell: context for cell in cells}

    return {cell: context for cell in cells}


def _finalize_agg(concat_dfs: list[pl.DataFrame], m: manifest.Manifest) -> pl.DataFrame:
    full_agg_df = pl.concat(concat_dfs, how="vertical")

    if m.group_by:
        gb = m.group_by
        # an agg may depend on some card column that hasn't been explicitly requested, but can be safely
        # depended on if we are grouping by name
        if ColName.NAME in m.group_by and View.CARD in m.view_cols:
            for col in m.view_cols[View.CARD]:
                if col not in m.group_by:
                    gb = tuple([*gb, col])
        full_agg_df = full_agg_df.group_by(gb).sum()
    else:
        full_agg_df = full_agg_df.sum()

    ret_cols = m.group_by + m.columns
    return (
        _view_select(full_agg_df, frozenset(ret_cols), m.col_def_map, is_agg_view=True)
        .select(ret_cols)
        .sort(m.group_by)
    )


@make_verbose()
def summon(
    set_code: str | list[str],
    columns: list[str] | None = None,
    group_by: list[str] | None = None,
    filter_spec: dict | None = None,
    extensions: dict[str, ColSpec] | list[dict[str, ColSpec]] | None = None,
    use_streaming: bool = True,
    read_cache: bool = True,
    write_cache: bool = True,
    card_context: pl.DataFrame | dict | None = None,
    set_context: pl.DataFrame | dict | None = None,
    dataset_event_type: EventTypeSpec | None = None,
    *,
    event_type: EventTypeSpec | None = None,
) -> pl.DataFrame:
    dataset_event_type = _dataset_event_type_arg(
        dataset_event_type, event_type, stacklevel=3
    )
    specs = get_specs()

    if extensions is not None:
        if not isinstance(extensions, list):
            extensions = [extensions]
        for ext in extensions:
            specs.update(ext)

    codes = [set_code] if isinstance(set_code, str) else set_code

    assert codes, "Please ask for at least one set"

    cells = _event_type_cells(dataset_event_type, codes)
    card_context_by_cell = _normalize_context_keys(card_context, cells)
    set_context_by_cell = _normalize_context_keys(set_context, cells)

    m = None

    concat_dfs = []
    for cell in cells:
        code, code_event_type = cell
        logging.info(f"Calculating agg df for {code} {code_event_type}")
        col_def_map = _hydrate_col_defs(
            code,
            specs,
            card_context_by_cell[cell],
            set_context_by_cell[cell],
            code_event_type,
        )
        m = manifest.create(col_def_map, columns, group_by, filter_spec)

        calc_fn = functools.partial(
            _base_agg_df,
            code,
            m,
            code_event_type,
            use_streaming=use_streaming,
        )
        agg_df = _fetch_or_cache(
            calc_fn,
            code,
            (
                code,
                str(code_event_type),
                sorted(m.view_cols.get(View.DRAFT, set())),
                sorted(m.view_cols.get(View.GAME, set())),
                sorted(c.signature or "" for c in m.col_def_map.values()),
                sorted(m.base_view_group_by),
                filter_spec,
                # counting both picks changed every pick-two total without
                # changing a column definition, so anything cached under the
                # old meaning has to miss
                *(
                    (PICK_TWO_AGG_VERSION,)
                    if code_event_type == EventType.PICK_TWO
                    else ()
                ),
            ),
            read_cache=read_cache,
            write_cache=write_cache,
        )
        if View.CARD in m.view_cols:
            card_cols = m.view_cols[View.CARD].union({ColName.NAME})
            card_df = read_card_file(code)
            select_df = _view_select(
                card_df, card_cols, m.col_def_map, is_agg_view=False
            )
            agg_df = agg_df.join(select_df, on="name", how="full", coalesce=True)

        concat_dfs.append(agg_df)

    assert (
        m is not None
    ), "What happened? We mean to use one of the sets manifest, it shouldn't matter which."

    return _finalize_agg(concat_dfs, m)


@make_verbose()
def card_ratings_view(
    set_code: str | list[str],
    dataset_event_type: EventTypeSpec | None = None,
    player_cohort: str = "all",
    deck_colors: str | list[str] = "any",
    time_period: TimePeriod = TimePeriod.ALL_TIME,
    cache_usage: datetime.date | CacheUsage = CacheUsage.NONE,
    columns: list[str] | None = None,
    group_by: list[str] | None = None,
    extensions: dict[str, ColSpec] | list[dict[str, ColSpec]] | None = None,
    *,
    event_type: EventTypeSpec | None = None,
) -> pl.DataFrame:
    """
    Fetch pre-aggregated card ratings from 17Lands and apply custom aggs. The
    live-fetch counterpart to `summon()` — no `filter_spec`/`card_context`/
    `set_context` (the API already returns one aggregated row per card).

    `cache_usage` given a concrete date reads that day's cached snapshot,
    downloading it live only if the date is today; a past date with nothing
    cached raises, since 17lands resolves `time_period` against its own
    current date and a missed day can't be reconstructed. `CacheUsage.LAST`
    (or `"LAST_CACHED"`) reads whatever snapshot is most recently cached,
    however old, falling back to a live query (as of today) if nothing is
    cached yet. `CacheUsage.NONE` (the default) means today: cached if
    present, live otherwise.
    """
    dataset_event_type = _dataset_event_type_arg(
        dataset_event_type, event_type, stacklevel=3
    )
    if dataset_event_type is None:
        dataset_event_type = EventType.PREMIER
    specs = get_specs()

    if extensions is not None:
        if not isinstance(extensions, list):
            extensions = [extensions]
        for ext in extensions:
            specs.update(ext)

    codes = [set_code] if isinstance(set_code, str) else set_code

    assert codes, "Please ask for at least one set"

    cells = _event_type_cells(dataset_event_type, codes)

    m = None

    concat_dfs = []
    for code, code_event_type in cells:
        agg_df = base_ratings_df(
            set_code=code,
            event_type=code_event_type,
            player_cohort=player_cohort,
            deck_colors=deck_colors,
            time_period=time_period,
            cache_usage=cache_usage,
        )
        names = agg_df[ColName.NAME].to_list()

        col_def_map = _hydrate_col_defs(
            code,
            specs,
            None,
            None,
            code_event_type,
            card_only=True,
            names=names,
        )
        m = manifest.create(col_def_map, columns, group_by, None)
        concat_dfs.append(agg_df)

    assert (
        m is not None
    ), "What happened? We mean to use one of the sets manifest, it shouldn't matter which."

    return _finalize_agg(concat_dfs, m)


def lazy_select(
    set_code: str,
    view: View,
    columns: list[str],
    dataset_event_type: EventType | None = None,
    filter_spec: dict | None = None,
    extensions: dict[str, ColSpec] | list[dict[str, ColSpec]] | None = None,
    card_context: dict | pl.DataFrame | None = None,
    set_context: dict | pl.DataFrame | None = None,
    *,
    event_type: EventType | None = None,
) -> pl.LazyFrame:
    event_type = _dataset_event_type_arg(dataset_event_type, event_type, stacklevel=2)
    specs = get_specs()

    if extensions is not None:
        if not isinstance(extensions, list):
            extensions = [extensions]
        for ext in extensions:
            specs.update(ext)

    if event_type is None:
        event_type = cache.premier_event_type(set_code)
    _check_dataset_event_type(event_type)
    cell = (set_code, event_type)
    col_def_map = _hydrate_col_defs(
        set_code,
        specs,
        _normalize_context_keys(card_context, [cell])[cell],
        _normalize_context_keys(set_context, [cell])[cell],
        event_type,
    )

    base_view_df = _scan_dataset(set_code, view, event_type).with_columns(
        _pick_ordinal_col(1)
    )

    select_cols = frozenset(columns)

    filter_ = spells_filter.from_spec(filter_spec)
    if filter_ is not None:
        select_cols = select_cols.union(filter_.lhs)

    base_df_prefilter = _view_select(
        base_view_df,
        select_cols,
        col_def_map,
        is_agg_view=False,
    )

    if filter_ is not None:
        base_df = base_df_prefilter.filter(filter_.expr)
    else:
        base_df = base_df_prefilter

    select_defs = [col_def_map[c] for c in columns]
    select_names = []
    for d in select_defs:
        if d.col_type == ColType.NAME_SUM:
            select_names.extend([expr.meta.output_name() for expr in d.expr])
        else:
            select_names.append(d.expr.meta.output_name())

    return base_df.select(select_names)
