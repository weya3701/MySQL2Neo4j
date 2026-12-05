"""Connection settings read from environment variables (and ``.env``).

SQL environments are named in the YAML ``env`` key. For an environment named
``CRM`` the variables are ``CRM_host``, ``CRM_dbaccount``, ``CRM_dbpasswd``,
``CRM_db``, ``CRM_dbengine``, ``CRM_data_base_model`` and
``CRM_formatter_base_model``. The default environment ``ETLSQL`` also accepts
the unprefixed names (``host``, ``dbaccount``, ...), as earlier versions did.

Neo4j settings come from ``neo_conn``, ``neo_account``, ``neo_token`` and the
optional ``neo_database`` (prefixed ``ETLNeo4j_...`` also accepted).
"""

from __future__ import annotations

import os
import string
from collections.abc import Mapping
from urllib.parse import quote_plus

from pydantic import BaseModel, ConfigDict, SecretStr

from neo4jmodels.errors import EnvError

DEFAULT_SQL_ENV = "ETLSQL"
DEFAULT_NEO4J_ENV = "ETLNeo4j"
DEFAULT_DBENGINE = "mysql+pymysql://{dbaccount}:{dbpasswd}@{host}/{db}"
_URL_PLACEHOLDERS = ("host", "dbaccount", "dbpasswd", "db")


class SQLEnv(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    dbengine: str = DEFAULT_DBENGINE
    host: str = ""
    dbaccount: str = ""
    dbpasswd: SecretStr = SecretStr("")
    db: str = ""
    data_base_model: str
    formatter_base_model: str = ""

    def url(self) -> str:
        """The SQLAlchemy URL, with account and password URL-encoded."""
        return self.dbengine.format(
            host=self.host,
            dbaccount=quote_plus(self.dbaccount),
            dbpasswd=quote_plus(self.dbpasswd.get_secret_value()),
            db=self.db,
        )


class Neo4jEnv(BaseModel):
    model_config = ConfigDict(frozen=True)

    neo_conn: str
    neo_account: str
    neo_token: SecretStr
    neo_database: str | None = None


def _lookup(environ: Mapping[str, str], env_name: str, key: str, legacy: bool) -> str | None:
    value = environ.get(f"{env_name}_{key}")
    if value is None and legacy:
        value = environ.get(key)
    return value


def _placeholders(template: str) -> set[str]:
    try:
        return {field for _, field, _, _ in string.Formatter().parse(template) if field}
    except ValueError as exc:
        raise EnvError(f"dbengine template is invalid: {exc}") from None


def load_sql_env(name: str = DEFAULT_SQL_ENV, environ: Mapping[str, str] | None = None) -> SQLEnv:
    environ = os.environ if environ is None else environ
    legacy = name == DEFAULT_SQL_ENV
    keys = ("dbengine", *_URL_PLACEHOLDERS, "data_base_model", "formatter_base_model")
    values = {k: v for k in keys if (v := _lookup(environ, name, k, legacy)) is not None}

    template = values.get("dbengine") or DEFAULT_DBENGINE
    unknown = _placeholders(template) - set(_URL_PLACEHOLDERS)
    if unknown:
        raise EnvError(f"dbengine of environment {name!r} uses unknown placeholders: {sorted(unknown)}")
    required = (_placeholders(template) & set(_URL_PLACEHOLDERS)) | {"data_base_model"}
    missing = sorted(k for k in required if not values.get(k))
    if missing:
        prefix = f"{name}_"
        names = [f"{prefix}{k}" + (f" (or {k})" if legacy else "") for k in missing]
        raise EnvError(f"SQL environment {name!r} is missing variables: {', '.join(names)}")
    return SQLEnv(name=name, **values)


def load_neo4j_env(name: str = DEFAULT_NEO4J_ENV, environ: Mapping[str, str] | None = None) -> Neo4jEnv:
    environ = os.environ if environ is None else environ
    keys = ("neo_conn", "neo_account", "neo_token", "neo_database")
    values = {k: v for k in keys if (v := _lookup(environ, name, k, True))}
    missing = [k for k in keys[:3] if k not in values]
    if missing:
        raise EnvError(f"Neo4j environment is missing variables: {', '.join(missing)}")
    return Neo4jEnv(**values)
