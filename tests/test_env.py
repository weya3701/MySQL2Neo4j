import pytest

from neo4jmodels.env import load_neo4j_env, load_sql_env
from neo4jmodels.errors import EnvError

BASE = {
    "host": "db:3306",
    "dbaccount": "etl@corp",
    "dbpasswd": "p@ss:w/rd",
    "db": "demo",
    "data_base_model": "m",
}


def test_legacy_unprefixed_variables_and_url_encoding():
    env = load_sql_env("ETLSQL", BASE)
    assert env.url() == "mysql+pymysql://etl%40corp:p%40ss%3Aw%2Frd@db:3306/demo"


def test_password_is_not_in_repr():
    env = load_sql_env("ETLSQL", BASE)
    assert "p@ss" not in repr(env) and "p@ss" not in str(env.model_dump())
    neo = load_neo4j_env(environ={"neo_conn": "bolt://x", "neo_account": "neo4j", "neo_token": "secret"})
    assert "secret" not in repr(neo)
    assert neo.neo_token.get_secret_value() == "secret"


def test_prefixed_environment_and_no_fallback_for_other_names():
    environ = {f"CRM_{k}": v for k, v in BASE.items()} | {"CRM_db": "crm"}
    assert load_sql_env("CRM", environ).db == "crm"
    assert load_sql_env("ETLSQL", {**BASE, "ETLSQL_db": "override"}).db == "override"
    with pytest.raises(EnvError, match="CRM_host"):
        load_sql_env("CRM", BASE)


def test_missing_variables_are_listed():
    with pytest.raises(EnvError, match=r"ETLSQL_dbpasswd \(or dbpasswd\)"):
        load_sql_env("ETLSQL", {k: v for k, v in BASE.items() if k != "dbpasswd"})
    with pytest.raises(EnvError, match="neo_token"):
        load_neo4j_env(environ={"neo_conn": "bolt://x", "neo_account": "neo4j"})


def test_custom_engine_template_only_requires_its_placeholders():
    env = load_sql_env("ETLSQL", {"dbengine": "sqlite:///{db}", "db": "/tmp/x.db", "data_base_model": "m"})
    assert env.url() == "sqlite:////tmp/x.db"
    with pytest.raises(EnvError, match="unknown placeholders"):
        load_sql_env("ETLSQL", {**BASE, "dbengine": "mysql://{user}@{host}/{db}"})
