# Changelog

Earlier releases are listed on the [GitHub releases page](https://github.com/oelarnes/spells/releases).

## 0.22.0 — sealed

### Added

- **Sealed datasets:** `Sealed`, `TradSealed` and `SealedCombined`. From TRK on, `SealedCombined` holds Sealed, Arena Direct and Qualifier play-in events, with each row's queue in `event_type` (`Sealed`, `ArenaDirect_Sealed`, `QualifierPlayInSealed`). Add one with `spells add TRK SealedCombined`, and read it with `summon(..., dataset_event_type="SealedCombined")` or `card_ratings_view`.
- 17Lands publishes sealed datasets with game data only, so:
  - card names come from the game file;
  - the set context's release date is the first day with more than 100 games, and `picks_per_pack` is null;
  - asking a sealed dataset for a pick column raises a `ValueError` saying it has no draft data.
- `SealedCombined` replaces a set's `Sealed` data, as `PremierDraftCombined` replaces `PremierDraft`: adding it removes the other, and `spells doctor` reports one held beside it.
- `spells check`, `status` and the wizard treat a sealed dataset as complete with its game file and set context. The wizard offers it for new sets, unticked.

### Fixed

- `spells add` built the set context with the deprecated `event_type=` argument, raising a `FutureWarning` of its own.

## 0.21.1 — flavor names

### Changed

- **Flavor names find their card.** A Secret Lair or Universes Within flavor name ("Rodents of Unusual Size") now finds its card (Pack Rat), as printed names (OM1's Arena names) already did.
- **An alias stands for its card, not just the printing that carries it.** Its printing is chosen like any other name's, so `prefer_oldest=True` gives Pack Rat's original RTR printing, and preferring OM1 still gives the OM1 printing. An alias that two cards carry is left unmatched.
- **Lookup notes go to stderr.** `card_table` and `lookup` notes (unmatched entries, spelling matches) no longer mix into output a script pipes to a file.
- The Scryfall cache is rebuilt on the next `spells scryfall`, `add` or `refresh` to index flavor names. Until every environment sharing a data home is on 0.21.1, an older spells rebuilds it back when it syncs.

## 0.21.0 — card lists

### Added

- **`card_table(cards, set_codes=(), prefer_oldest=False, respell=True)`**, exported from `spells`: card attributes for any card list, one row per entry. Entries are names, or rows with any of `name`, `set_code` and `collector_number` to pin a printing; other columns pass through. See [card_table](README.md#card_table).
- **New card attributes** in every card file and in `card_table`: `collector_number`, `layout`, `type_line`, `supertype`, `loyalty`, `defense`, `set_type`, `released_at` and `arena_id`. Card files are rebuilt the first time they're read to add them.
- **`card_table` only:** `faces` (each face's name, cost, type line, text and stats), `keywords` and `produced_mana`.

### Changed

- **Printing choice:** among otherwise equal printings, a playable set's (expansion, core, masters, draft innovation, Commander, Planechase, starter, Un-set) now beats a Secret Lair, bonus sheet or other product's. Outside the preferred sets, a physical card beats a digital-only one, ahead of every treatment rule, so a card whose only paper printing is borderless (SPM's Spectacular Spider-Man) beats its MTGO-only OM1 printing. An early set's alternate arts (`80a`, `80b`) count as regular printings, in collector-number order. Draft sets' card files keep the printings they had; a card outside the draft and booster sets can move to a playable set's printing.

## 0.20.0 — card data from Scryfall

Card attributes (color, rarity, types, mana value, oracle text, images and the rest of the card file) now come from a local copy of [Scryfall](https://scryfall.com/docs/api/bulk-data)'s bulk card data instead of MTGJSON. Each set's card file becomes a cache of that data, rebuilt automatically when the Scryfall copy is updated. MTGJSON is still used for one thing: which sets a draft booster pulls its cards from.

### What happens when you upgrade

1. **Nothing, until spells needs fresh card data.** Upgrading alone downloads nothing and leaves your card files as they are.
2. **The first `spells add`, `spells refresh` or `spells scryfall` downloads Scryfall's bulk data** (about 80 MB, stored as about 720 MB under `<data home>/scryfall/`; around 15 seconds). Building a card file for a set you've never added does the same.
3. **After that, each set's card file is rebuilt from Scryfall the first time it's read** (by `summon`, `lazy_select` or a draft lookup), in about a second, and again whenever the Scryfall copy is updated. `spells add` and `refresh` update it only when Scryfall has published something newer.
4. **Cached `summon` results are recomputed once**, because their cache keys now cover every card's attributes (see Fixed).

To keep using your current card files, don't run those commands. To rebuild everything at once instead of set by set, run `spells scryfall` and then `spells cards SET --rebuild` for each set.

### What changes in the card file

The card file keeps its columns, with these differences:

- **`card_json`** holds the Scryfall card object for the chosen printing (keys like `type_line`, `oracle_text`, `cmc`, `card_faces`, `image_uris`) instead of MTGJSON's (`type`, `text`, `manaValue`, one record per face). Code that reads keys out of `card_json` needs updating. While sets are being rebuilt one by one, a data home can hold both shapes.
- **`color`** and **`color_identity`** are in WUBRG order (`WU`, `UR`), as 17Lands writes them, and a split card carries both halves' colors (DSK's `Restricted Office // Lecture Hall` is `WU`, not `W`).
- **`image_url`** is Scryfall's versioned image URL, so a browser or CDN never shows an outdated image (such as a preview-season scan) for a card.
- **Printing choice:** each card comes from the draft set if it was printed there, then from the sets the booster pulls from, preferring the regular printing over showcase, borderless and promo versions. A card printed in none of those sets comes from its newest regular printing.
- **Names 17Lands spells differently** from Scryfall are matched by spelling (`Bespoke B?` → Bespoke Bō, `Sol'kanar` → Sol'Kanar, Alchemy `A-` names → the original card). The card file keeps 17Lands' spelling as the name.
- **Names printed on a card other than its own**, such as Through the Omenpaths (OM1)'s Arena names, match the printing they're printed on, so OM1 card files describe OM1's cards. Cards Scryfall doesn't have at all get blank attributes, as cards MTGJSON lacked did before.
- A new **`scryfall_updated_at`** column records which Scryfall data built the file.

### Added

- An `oracle_name` card attribute: the card's name in the Oracle reference (comprehensive rules 201.4, 201.6), next to `name`, which stays 17Lands' spelling and keeps joining to the draft and game data. Grouping or filtering by `oracle_name` lines up a card across sets however each one spells it, such as Through the Omenpaths' Arena names (interchangeable with the Spider-Man names, rule 201.3) or `Bespoke B?`. Card files built without it are rebuilt from the Scryfall cache, or read with `oracle_name` equal to `name` when there is no cache.
- An `oracle_id` card attribute: Scryfall's identifier for the card, shared by every printing and spelling of it, for joining to Scryfall or anything else keyed by it. Null for a card spells can't find, and in card files built before it when there is no cache.
- `spells scryfall [--lang LANG|default] [--force]` updates the Scryfall cache. `--lang ja` keeps one language's printings from Scryfall's all-languages file.
- `spells.scryfall.lookup(names, set_codes=(), prefer_oldest=False)` returns each name's preferred printing as Scryfall's JSON. `prefer_oldest=True` takes original printings instead of the newest, for cubes.
- Premier Draft data published as `PremierDraftCombined` (Premier and Contender drafts together, from TRK on) is the default wherever spells defaults to a set's Premier data: `spells add`, `refresh` and `cards`, the download wizard, `summon`, `lazy_select` and the draft lookups. Each set uses whichever of `PremierDraftCombined` and `PremierDraft` it has. Passing `dataset_event_type="PremierDraft"` still reads exactly that dataset. Adding or refreshing a set's `PremierDraftCombined` data deletes its `PremierDraft` files, which 17Lands stops publishing once it combines a set, so a held set never has both. `spells status` reports `PremierDraft` files already held beside combined data as superseded, and `spells doctor` and the wizard's cleanup step offer to remove them.
- A new `dataset_event_type` column names the dataset each row was read from (`PremierDraftCombined`), in `summon`, `lazy_select` and `card_ratings_view`. A row's `event_type` stays the queue 17Lands recorded (`PremierDraft` or `ContenderDraft`), so for combined datasets the two differ. `card_context` and `set_context` DataFrames are matched on `dataset_event_type` when they have it. A frame keyed only by `event_type` can't be matched to a combined dataset and now raises an error saying so; build it with `dataset_event_type` in its `group_by` instead.
- The set context now records `booster_sets`, the sets the draft booster pulls from, filled in by `spells add`.

### Deprecated

- The `event_type=` argument of `summon`, `card_ratings_view`, `lazy_select` and `draft_from_public_data` is now `dataset_event_type=`, matching the column of the same name: it chooses which dataset to read, while the `event_type` column is each row's queue. `event_type=` still works and gives a `FutureWarning`; it will be removed in a later release. Passing a queue that exists only inside a combined dataset (`dataset_event_type="ContenderDraft"`) raises an error pointing to `filter_spec={"event_type": "ContenderDraft"}`.

### Fixed

- A `set_context` DataFrame with more than one row was accepted, and only its first row was used. It now raises an error.

- Cached aggregates went stale when a card other than the set's first changed attributes: a per-card column's cache key covered only the first card. It now covers all of them.
