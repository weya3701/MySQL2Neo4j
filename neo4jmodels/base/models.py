from __future__ import annotations

from typing import Any, ClassVar

from neo4jmodels.base.fields import Field


class Model(dict[str, Any]):
    """A dict holding one source row, with declared :class:`Field` mappings.

    Subclass it and declare fields as class attributes::

        class Customer(Model):
            fullname = Field("完整姓名")
            age = Field("年齡", column_type=int)

    ``Customer(**row).convert()`` returns ``{"完整姓名": ..., "年齡": ...}``.
    Fields are inherited by subclasses.
    """

    __fields__: ClassVar[dict[str, Field]] = {}
    __mappings__: ClassVar[dict[str, Field]] = {}
    __table__: ClassVar[str] = "Model"

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        fields: dict[str, Field] = {}
        for base in reversed(cls.__mro__[1:]):
            fields.update(getattr(base, "__fields__", {}))
        for key, value in list(vars(cls).items()):
            if isinstance(value, Field):
                fields[key] = value
                delattr(cls, key)
        cls.__fields__ = fields
        cls.__mappings__ = fields
        cls.__table__ = cls.__name__

    def __getattr__(self, key: str) -> Any:
        try:
            return self[key]
        except KeyError:
            raise AttributeError(f"{type(self).__name__!r} object has no attribute {key!r}") from None

    def __setattr__(self, key: str, value: Any) -> None:
        self[key] = value

    @classmethod
    def source_attributes(cls) -> list[str]:
        return list(cls.__fields__)

    def convert(self) -> dict[str, Any]:
        return {
            field.name: field.resolve(self.get(key), key in self) for key, field in self.__fields__.items()
        }

    to_json = convert
