from __future__ import annotations

from collections.abc import Callable
from typing import Any


class Field:
    """Describes how one source attribute is exported.

    ``name`` is the output key. ``column_type``, when given, converts non-null
    values (e.g. ``int``). ``default_value`` is used when the source attribute
    is missing; it may be a callable, evaluated on every conversion.
    ``callback_func`` post-processes the final value.
    """

    def __init__(
        self,
        name: str,
        column_type: Callable[[Any], Any] | None = None,
        default_value: Any = "",
        callback_func: Callable[[Any], Any] | None = None,
    ) -> None:
        self.name = name
        self.column_type = column_type
        self.default_value = default_value
        self.callback_func = callback_func

    def resolve(self, value: Any, present: bool) -> Any:
        if not present:
            value = self.default_value() if callable(self.default_value) else self.default_value
        if value is not None and self.column_type is not None:
            is_type = isinstance(self.column_type, type) and isinstance(value, self.column_type)
            if not is_type:
                value = self.column_type(value)
        if self.callback_func is not None:
            value = self.callback_func(value)
        return value

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__}:{self.name}>"

    __str__ = __repr__
