import pytest
from sqlalchemy import Integer, String, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from examples.sql_models import DemoUser
from neo4jmodels.config import Condition
from neo4jmodels.errors import ConfigError
from neo4jmodels.source import TableReader, build_where


def _read_all(reader):
    pages, cursor = [], None
    while True:
        rows, cursor = reader.fetch(cursor)
        if not rows:
            return pages
        pages.append(rows)


def test_keyset_pagination_reads_every_row_once(registry):
    reader = TableReader(registry.engine("ETLSQL"), DemoUser, ["fullname"], None, batch_size=4)
    assert reader.keyset
    pages = _read_all(reader)
    assert [len(p) for p in pages] == [4, 2]
    assert [r["id"] for p in pages for r in p] == [1, 2, 3, 4, 5, 6]
    assert set(pages[0][0]) == {"fullname", "id"}
    sql = str(reader.statement(4))
    assert "demo_user.id >" in sql and "ORDER BY demo_user.id" in sql and "OFFSET" not in sql


def test_start_offset_and_all_columns(registry):
    reader = TableReader(registry.engine("ETLSQL"), DemoUser, None, None, batch_size=10, start_offset=4)
    rows, cursor = reader.fetch(None)
    assert [r["id"] for r in rows] == [5, 6] and cursor == 6
    assert set(rows[0]) == {"id", "fullname", "age", "idcode", "name"} | {
        "created_at",
        "updated_at",
        "is_deleted",
    }


def test_unknown_column(registry):
    with pytest.raises(ConfigError, match="nope"):
        TableReader(registry.engine("ETLSQL"), DemoUser, ["nope"], None, batch_size=1)


def test_conditions(registry):
    def ids(conds, mode="and"):
        where = build_where(DemoUser, [Condition(**c) for c in conds], mode)
        reader = TableReader(registry.engine("ETLSQL"), DemoUser, [], where, batch_size=100)
        return [r["id"] for r in reader.fetch(None)[0]]

    assert ids([]) == [1, 2, 3, 4, 5, 6]
    assert ids([{"attr": "age", "operation": "gte", "value": 33}]) == [3, 4, 5]
    assert ids(
        [{"attr": "age", "operation": "lt", "value": 30}, {"attr": "idcode", "value": "C005"}], "or"
    ) == [2, 6]
    assert ids([{"attr": "idcode", "operation": "in", "value": ["C001", "C004"]}]) == [1, 5]
    assert ids([{"attr": "idcode", "operation": "ne", "value": "C003"}]) == [1, 2, 5, 6]
    assert ids([{"attr": "created_at", "operation": "gte", "value": 1, "value_type": "DateTime"}]) == [
        1,
        2,
        3,
        4,
        5,
        6,
    ]
    with pytest.raises(ConfigError, match="no column attribute 'nope'"):
        build_where(DemoUser, [Condition(attr="nope")], "and")


class _Base(DeclarativeBase):
    pass


class Pair(_Base):
    __tablename__ = "pair"
    a: Mapped[int] = mapped_column(Integer, primary_key=True)
    b: Mapped[int] = mapped_column(Integer, primary_key=True)
    label: Mapped[str] = mapped_column(String(8))


def test_composite_key_falls_back_to_ordered_offset(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'p.sqlite'}")
    _Base.metadata.create_all(engine)
    with Session(engine) as s:
        s.add_all(Pair(a=a, b=b, label=f"{a}{b}") for a in (2, 1) for b in (2, 1))
        s.commit()
    reader = TableReader(engine, Pair, ["label"], None, batch_size=3)
    assert not reader.keyset
    pages = _read_all(reader)
    assert [r["label"] for p in pages for r in p] == ["11", "12", "21", "22"]
    assert reader.fetch(None)[1] == 3
