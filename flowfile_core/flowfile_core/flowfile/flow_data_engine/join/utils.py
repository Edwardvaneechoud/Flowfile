from typing import NamedTuple, TypeVar

import polars as pl

from flowfile_core.schemas import transform_schema as transform_schemas

T = TypeVar("T", pl.DataFrame, pl.LazyFrame)

RIGHT_SUFFIX = "_FLOWFILE_RIGHT"


def rename_df_table_for_join(
    left_df: T, right_df: T, join_key_rename: transform_schemas.FullJoinKeyResponse
) -> tuple[T, T]:
    return (
        left_df.rename({r[0]: r[1] for r in join_key_rename.left.join_key_renames}),
        right_df.rename({r[0]: r[1] for r in join_key_rename.right.join_key_renames}),
    )


def get_undo_rename_mapping_join(join_input: transform_schemas.JoinInputManager) -> dict[str, str]:
    join_key_rename = join_input.get_join_key_renames(True)
    return {r[1]: r[0] for r in join_key_rename.right.join_key_renames + join_key_rename.left.join_key_renames}


def get_col_name_to_delete(col: transform_schemas.SelectInput, side: transform_schemas.SideLit):
    return col.new_name if not col.join_key else transform_schemas.construct_join_key_name(side, col.new_name)


class NativeJoin(NamedTuple):
    """An inner or left join run on its inputs' own key columns, and the columns its output keeps.

    A join key renamed before the join is what makes a join expensive: Polars then holds far more of its inputs in
    memory. So the inputs go in as they are, ``suffix`` keeps a right column apart from a left one of the same
    name, ``coalesce=False`` keeps the right keys where the settings keep one, and every rename, drop and
    reorder happens in one selection after the join.
    """

    left_on: list[str]
    right_on: list[str]
    keeps_right_keys: bool
    suffix: str
    joined_columns: list[str]
    output: list[tuple[str, str]]

    def apply(self, left: pl.LazyFrame, right: pl.LazyFrame, how: str) -> pl.LazyFrame:
        """The join of ``left`` and ``right``; the selection is left out where the join's own output is it."""
        coalesce = {"coalesce": False} if self.keeps_right_keys else {}
        joined = left.join(
            other=right, left_on=self.left_on, right_on=self.right_on, how=how, suffix=self.suffix, **coalesce
        )
        if self.output == [(name, name) for name in self.joined_columns]:
            return joined
        return joined.select(
            [pl.col(source) if source == name else pl.col(source).alias(name) for source, name in self.output]
        )


def _selected(side: transform_schemas.JoinInputsManager) -> list[transform_schemas.SelectInput]:
    return [column for column in side.select_inputs.renames if column.is_available and (column.keep or column.join_key)]


def _right_suffix(wanted: set[str], clashing: list[str], taken: set[str]) -> str:
    """The suffix for right columns named as a left one: the one the settings ask for when it is free.

    ``wanted`` holds a suffix when every clashing column the output keeps is renamed to its name plus that one
    suffix, so Polars' own ``suffix`` does the rename. A suffix is free when no suffixed name is a column already.
    """
    candidates = [*wanted, RIGHT_SUFFIX] if len(wanted) == 1 else [RIGHT_SUFFIX]
    while any(name + candidates[0] in taken for name in clashing):
        candidates = candidates[1:] or [candidates[0] + "_"]
    return candidates[0]


def native_join(
    manager: transform_schemas.JoinInputManager, left_columns: list[str], right_columns: list[str]
) -> NativeJoin | None:
    """How an inner or left join runs on its inputs' own columns, else ``None``.

    ``None`` leaves the join to its keys under temporary names: a right or outer join, a column used twice as a
    key, a selection that does not hold each key as a key, or one that keeps no column. The output is the left
    selection in its order without the keys it drops, the right columns it keeps that are no key, then the right
    keys it keeps.
    """
    if manager.how not in ("inner", "left"):
        return None
    left_on = [pair.left_col for pair in manager.join_mapping]
    right_on = [pair.right_col for pair in manager.join_mapping]
    if len(set(left_on)) != len(left_on) or len(set(right_on)) != len(right_on):
        return None
    left_selected, right_selected = _selected(manager.left_manager), _selected(manager.right_manager)
    for selected, keys, columns in ((left_selected, left_on, left_columns), (right_selected, right_on, right_columns)):
        names = [column.old_name for column in selected]
        if len(set(names)) != len(names) or not set(names) <= set(columns):
            return None
        if {column.old_name for column in selected if column.join_key} != set(keys):
            return None

    keeps_right_keys = any(column.keep for column in right_selected if column.join_key)
    joined_right = [name for name in right_columns if keeps_right_keys or name not in right_on]
    clashing = [name for name in joined_right if name in left_columns]
    right_kept = [column for column in right_selected if column.keep and not column.join_key]
    right_kept += [column for column in right_selected if column.keep and column.join_key]
    renamed = [column for column in right_kept if column.old_name in clashing]
    wanted = {column.new_name[len(column.old_name) :] for column in renamed}
    if not all(column.new_name.startswith(column.old_name) for column in renamed) or "" in wanted:
        wanted = set()
    suffix = _right_suffix(wanted, clashing, set(left_columns) | set(right_columns))

    def joined_name(name: str) -> str:
        return name + suffix if name in clashing else name

    output = [(column.old_name, column.new_name) for column in left_selected if column.keep]
    output += [(joined_name(column.old_name), column.new_name) for column in right_kept]
    if not output or len({name for _, name in output}) != len(output):
        return None
    return NativeJoin(
        left_on=left_on,
        right_on=right_on,
        keeps_right_keys=keeps_right_keys,
        suffix=suffix,
        joined_columns=left_columns + [joined_name(name) for name in joined_right],
        output=output,
    )
