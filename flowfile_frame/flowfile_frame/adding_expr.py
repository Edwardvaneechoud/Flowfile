from __future__ import annotations

from collections.abc import Callable
from functools import wraps
from typing import TYPE_CHECKING, TypeVar

import polars as pl

from flowfile_frame.callable_utils import process_callable_args
from flowfile_frame.config import logger
from flowfile_frame.native import NativeNodeError
from flowfile_frame.parameters import contains_parameter

if TYPE_CHECKING:
    from flowfile_frame.expr import Expr

ExprT = TypeVar("ExprT", bound="Expr")
PASSTHROUGH_METHODS = {"map_elements", "map_batches"}
_BUILD_KEYWORDS = frozenset({"convertable_to_code", "ff_repr", "_repr_override"})
"""Keywords of ``Expr._create_next_expr`` that no Polars method takes; a caller must not set them."""


def refuse_parameter_argument(
    method_name: str, args: tuple, kwargs: dict, hint: str = "pass it as an expression with ff.lit(parameter)"
) -> None:
    """Raise when a ``ff.Parameter`` sits, at any nesting, in the arguments of an ``Expr`` method.

    The method hands its arguments to Polars as they are, and a ``Parameter`` is no Polars value:
    Polars refuses it, or its repr lands in the node's code as an undefined name.
    """
    if contains_parameter(args) or contains_parameter(kwargs):
        raise NativeNodeError(f"{method_name}() takes no ff.Parameter as an argument; {hint}")


def create_expr_method_wrapper(method_name: str, original_method: Callable) -> Callable:
    """
    Creates a wrapper for a polars Expr method that properly integrates with your custom Expr class.

    Parameters
    ----------
    method_name : str
        Name of the polars Expr method.
    original_method : Callable
        The original polars Expr method.

    Returns
    -------
    Callable
        A wrapper method appropriate for your Expr class.
    """

    @wraps(original_method)
    def wrapper(self: Expr, *args, **kwargs):
        if self.expr is None:
            raise ValueError(f"Cannot call '{method_name}' on Expr with no underlying polars expression.")
        refuse_parameter_argument(method_name, args, kwargs)
        internal = sorted(_BUILD_KEYWORDS & kwargs.keys())
        if internal:
            raise TypeError(f"{method_name}() got an unexpected keyword argument {internal[0]!r}")

        processed = process_callable_args(args, kwargs)

        from flowfile_frame.expr import _polars_argument

        try:
            result_expr = getattr(self.expr, method_name)(*_polars_argument(args), **_polars_argument(kwargs))
        except Exception as e:
            logger.debug(f"Warning: Error in {method_name}() call: {e}")
            result_expr = None

        # Methods that typically change the aggregation status or complexity
        agg_methods = {
            "sum",
            "mean",
            "min",
            "max",
            "median",
            "first",
            "last",
            "std",
            "var",
            "count",
            "n_unique",
            "quantile",
            "implode",
            "explode",
        }
        # Methods that typically make expressions complex
        complex_methods = {
            "filter",
            "map",
            "shift",
            "fill_null",
            "fill_nan",
            "round",
            "abs",
            "alias",
            "cast",
            "is_between",
            "over",
            "sort",
            "arg_sort",
            "arg_unique",
            "arg_min",
            "arg_max",
            "rolling",
            "interpolate",
            "ewm_mean",
            "ewm_std",
            "ewm_var",
            "backward_fill",
            "forward_fill",
            "rank",
            "diff",
            "clip",
            "dot",
            "mode",
            "drop_nulls",
            "drop_nans",
            "take",
            "gather",
            "shift_and_fill",
        }

        new_agg_func = method_name if method_name in agg_methods else self.agg_func

        is_complex = self.is_complex or method_name in complex_methods

        callable_kwargs = {}
        if processed.function_sources or not processed.all_resolved:
            # A function argument is written by its name, as the passthrough methods write it, never by its repr.
            callable_kwargs = {
                "_repr_override": f"{self._repr_str}.{method_name}({processed.params_repr})",
                "convertable_to_code": processed.all_resolved and self.convertable_to_code,
            }
        result = self._create_next_expr(
            *args,
            **kwargs,
            result_expr=result_expr,
            is_complex=is_complex,
            method_name=method_name,
            _function_sources=processed.function_sources,
            **callable_kwargs,
        )

        if new_agg_func != self.agg_func:
            result.agg_func = new_agg_func

        return result

    return wrapper


def add_expr_methods(cls: type[ExprT]) -> type[ExprT]:
    """
    Class decorator that adds all polars Expr methods to a custom Expr class.

    This adds the methods at class creation time, so they are visible to static type checkers.
    Methods already defined in the class are not overwritten.

    Parameters
    ----------
    cls : Type[ExprT]
        The class to which the methods will be added.

    Returns
    -------
    Type[ExprT]
        The modified class.
    """
    existing_methods = set(dir(cls))

    # `geo` is a namespace GeoPolars registers when it is imported, not a method to wrap.
    skip_methods = {"geo"} | {
        name for name in dir(pl.Expr) if name.startswith("_") or isinstance(getattr(pl.Expr, name, None), property)
    }

    for name in dir(pl.Expr):
        if name in existing_methods or name in skip_methods:
            continue

        attr = getattr(pl.Expr, name)
        if callable(attr):
            if name in PASSTHROUGH_METHODS:

                def create_passthrough_method(method_name, method_attr):
                    @wraps(method_attr)
                    def passthrough_method(self, *args, **kwargs):
                        if not hasattr(self, "expr") or self.expr is None:
                            raise ValueError(
                                f"Cannot call '{method_name}' on Expr with no underlying polars expression."
                            )

                        processed = process_callable_args(args, kwargs)
                        convertable_to_code = processed.all_resolved

                        if not convertable_to_code:
                            logger.warning(
                                f"Warning: Using anonymous functions in {method_name} is not convertable to UI code"
                            )
                            logger.warning(
                                "Consider using defined functions (def abc(a, b, c): return ...), "
                                "In a separate script"
                            )

                        result_expr = getattr(self.expr, method_name)(*args, **kwargs)

                        new_repr = f"{self._repr_str}.{method_name}({processed.params_repr})"
                        result = self._create_next_expr(
                            *args,
                            method_name=method_name,
                            result_expr=result_expr,
                            is_complex=True,
                            convertable_to_code=convertable_to_code,
                            _function_sources=processed.function_sources,
                            _repr_override=new_repr,
                            **kwargs,
                        )
                        return result

                    return passthrough_method

                setattr(cls, name, create_passthrough_method(name, attr))
            else:
                wrapped_method = create_expr_method_wrapper(name, attr)
                setattr(cls, name, wrapped_method)

    overlap = {
        name
        for name in existing_methods
        if name in dir(pl.Expr) and not name.startswith("_") and callable(getattr(pl.Expr, name))
    }
    if overlap:
        logger.debug(f"Preserved existing methods in {cls.__name__}: {', '.join(sorted(overlap))}")

    return cls
