"""Validated 1:1 inheritance extension configuration and SQL fragments."""

import json
import re
from pathlib import Path

import psycopg
import yaml
from psycopg import sql

from .sql_conditions import ConditionSet, ConditionsParser, SQLValue, ValueType
from .utils import insert_command, select_columns, table_parts, update_command

_NAME = re.compile(r"^[A-Za-z_][A-Za-z_0-9]*$")


def _identifier(value, *, qualified=False):
    if not isinstance(value, str) or not value:
        raise ValueError("Expected nonempty SQL identifier")
    parts = value.split(".")
    if (not qualified and len(parts) != 1) or (qualified and len(parts) not in (1, 2)):
        raise ValueError(f"Invalid identifier: {value!r}")
    if not all(_NAME.fullmatch(part) for part in parts):
        raise ValueError(f"Invalid identifier: {value!r}")
    return value


def _keys(data, allowed, required=(), label="definition"):
    if not isinstance(data, dict):
        raise TypeError(f"{label} must be a mapping")
    missing = set(required) - set(data)
    unknown = set(data) - set(allowed)
    if missing or unknown:
        raise ValueError(f"{label}: missing={sorted(missing)}, unknown={sorted(unknown)}")


def _mapping(data, label):
    if not isinstance(data, dict):
        raise TypeError(f"{label} must be a mapping")
    for key, value in data.items():
        _identifier(key)
        _identifier(value)


class InheritanceExtension:
    """One extension table; SQL generation uses validated ConditionSet objects.

    The caller must join its fragments into SingleInheritance in FK-safe order.
    DML is UPDATE-only on existing extension rows; no implicit upsert.
    """

    def __init__(
        self,
        *,
        connection: psycopg.Connection,
        configuration: dict,
        join_on: ConditionSet,
        where_clause: ConditionSet | None = None,
        case_condition: ConditionSet | None = None,
        insert_condition: ConditionSet | None = None,
        update_condition: ConditionSet | None = None,
    ):
        self.conn = connection
        self.configuration = configuration
        self.join_on = join_on
        self.where_clause = where_clause
        self.case_condition = case_condition
        self.insert_condition = insert_condition
        self.update_condition = update_condition
        self._assert_syntax()
        self.table_schema, self.table_name = table_parts(configuration["table"])

    def _assert_syntax(self):
        c = self.configuration
        _keys(c, {"table", "alias", "columns", "write"}, {"table"}, "extension")
        _identifier(c["table"], qualified=True)
        if "alias" in c:
            _identifier(c["alias"])
        if not isinstance(self.join_on, ConditionSet):
            raise TypeError("join_on must be ConditionSet")
        for name in ("where_clause", "case_condition", "insert_condition", "update_condition"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, ConditionSet):
                raise TypeError(f"{name} must be ConditionSet or None")
        cols = c.get("columns", {})
        _keys(cols, {"prefix", "skip", "remap"}, label="columns")
        if "prefix" in cols:
            _identifier(cols["prefix"])
        skipped = cols.get("skip", [])
        if not isinstance(skipped, list):
            raise TypeError("columns.skip must be a list")
        for col in skipped:
            _identifier(col)
        _mapping(cols.get("remap", {}), "columns.remap")
        write = c.get("write", {})
        _keys(
            write,
            {"enabled", "remove_pkey", "remap_columns", "insert_values", "update_values"},
            label="write",
        )
        for flag in ("enabled", "remove_pkey"):
            if flag in write and type(write[flag]) is not bool:
                raise TypeError(f"write.{flag} must be boolean")
        _mapping(write.get("remap_columns", {}), "write.remap_columns")
        for name in ("insert_values", "update_values"):
            overrides = write.get(name, {})
            if not isinstance(overrides, dict):
                raise TypeError(f"write.{name} must be a mapping")
            for col, value in overrides.items():
                _identifier(col)
                if not isinstance(value, SQLValue):
                    raise TypeError(f"write.{name}.{col} must be SQLValue")
        if self.editable and self.where_clause is None:
            raise ValueError("Editable extension requires write.where_clause")
        if not self.editable and (
            self.where_clause
            or self.case_condition
            or self.insert_condition
            or self.update_condition
        ):
            raise ValueError("Read-only extension cannot declare write conditions")

    @property
    def alias(self):
        return self.configuration.get("alias", self.table_name)

    @property
    def editable(self):
        return self.configuration.get("write", {}).get("enabled", False)

    @property
    def read_only(self):
        return not self.editable

    def _columns(self):
        return self.configuration.get("columns", {})

    def _write(self):
        return self.configuration.get("write", {})

    def _render(self, condition):
        return condition.to_sql().as_string(self.conn)

    def _values(self, key):
        return {
            column: value.to_sql().as_string(self.conn)
            for column, value in self._write().get(key, {}).items()
        }

    def select_columns(self, skip_prefix: bool = False) -> str:
        columns = self._columns()
        return select_columns(
            connection=self.conn,
            table_schema=self.table_schema,
            table_name=self.table_name,
            skip_columns=columns.get("skip", []),
            remap_columns=columns.get("remap", {}),
            prefix=None if skip_prefix else columns.get("prefix"),
            table_alias=self.alias,
        )

    def joins(self) -> str:
        return (
            sql.SQL("LEFT JOIN {} AS {} ON {}")
            .format(
                sql.Identifier(self.table_schema, self.table_name),
                sql.Identifier(self.alias),
                self.join_on.to_sql(),
            )
            .as_string(self.conn)
        )

    def _wrap_condition(self, statement: str, operation: str) -> str:
        if not statement:
            return ""
        specific = self.insert_condition if operation == "insert" else self.update_condition
        conditions = [
            condition.to_sql()
            for condition in (self.case_condition, specific)
            if condition is not None
        ]
        if not conditions:
            return statement
        predicate = sql.SQL(" AND ").join(
            sql.SQL("({})").format(condition) for condition in conditions
        )
        # statement is generated by trusted Pirogue utilities, not user SQL.
        return (
            sql.SQL("IF {} THEN\n{}\nEND IF;")
            .format(predicate, sql.SQL(statement))
            .as_string(self.conn)
        )

    def _skip_for_write(self):
        return [
            col
            for col in self._columns().get("skip", [])
            if col not in self._write().get("remap_columns", {})
        ]

    def insert(self) -> str:
        if not self.editable:
            return ""
        write = self._write()
        statement = insert_command(
            connection=self.conn,
            table_schema=self.table_schema,
            table_name=self.table_name,
            remove_pkey=write.get("remove_pkey", False),
            indent=2,
            skip_columns=self._skip_for_write(),
            remap_columns=write.get("remap_columns", {}),
            prefix=self._columns().get("prefix"),
            table_alias=self.alias,
            insert_values=self._values("insert_values"),
        )
        return self._wrap_condition(statement, "insert")

    def update(self) -> str:
        if not self.editable:
            return ""
        write = self._write()
        statement = update_command(
            connection=self.conn,
            table_schema=self.table_schema,
            table_name=self.table_name,
            remove_pkey=write.get("remove_pkey", False),
            indent=2,
            skip_columns=self._skip_for_write(),
            remap_columns=write.get("remap_columns", {}),
            prefix=self._columns().get("prefix"),
            table_alias=self.alias,
            update_values=self._values("update_values"),
            where_clause=self._render(self.where_clause),
        )
        return self._wrap_condition(statement, "update")

    def delete(self) -> str:
        """Deletion is delegated to the extension FK's ON DELETE CASCADE."""
        return ""


class InheritanceExtensionParser:
    """Load YAML for production or JSON for CI, delegating predicates to ConditionsParser."""

    def __init__(self, *, connection: psycopg.Connection):
        self.conn = connection
        self.conditions_parser = ConditionsParser()

    def parse_file(self, path: str | Path) -> list[InheritanceExtension]:
        with open(path, encoding="utf-8") as stream:
            return self._parse_dict(yaml.safe_load(stream))

    def parse_json(self, document: str) -> list[InheritanceExtension]:
        return self._parse_dict(json.loads(document))

    def _parse_condition(self, data, name):
        if data is None:
            return None
        if not isinstance(data, dict):
            raise TypeError(f"{name} must be a condition mapping")
        _keys(data, {"conditions", "exists"}, label=name)
        if not data.get("conditions") and not data.get("exists"):
            raise ValueError(f"{name} must contain at least one predicate")
        # ConditionSet's identifier is metadata; the key gives it a stable name.
        return self.conditions_parser.parse_json(
            json.dumps(
                {
                    "identifier": name,
                    "conditions": data.get("conditions", []),
                    "exists": data.get("exists", []),
                }
            )
        )

    def _parse_values(self, mapping, label):
        if not isinstance(mapping, dict):
            raise TypeError(f"{label} must be a mapping")
        result = {}
        for key, value in mapping.items():
            if not isinstance(value, dict) or set(value) != {"type", "value"}:
                raise ValueError(f"{label}.{key} requires type and value")
            result[key] = SQLValue(value=value["value"], type=ValueType(value["type"]))
        return result

    def _parse_dict(self, configurations: dict) -> list[InheritanceExtension]:
        if not isinstance(configurations, dict):
            raise TypeError("Extensions must be a mapping")
        extensions = []
        for name, raw in configurations.items():
            if not isinstance(raw, dict):
                raise TypeError(f"Extension {name!r} must be a mapping")
            _keys(
                raw,
                {"table", "alias", "join_on", "columns", "write"},
                {"table", "join_on"},
                f"extension {name}",
            )
            write = dict(raw.get("write", {}))
            _keys(
                write,
                {
                    "enabled",
                    "remove_pkey",
                    "remap_columns",
                    "insert_values",
                    "update_values",
                    "where_clause",
                    "case_condition",
                    "insert_condition",
                    "update_condition",
                },
                label=f"{name}.write",
            )
            where = self._parse_condition(write.pop("where_clause", None), f"{name}.where_clause")
            shared = self._parse_condition(
                write.pop("case_condition", None), f"{name}.case_condition"
            )
            insert_cond = self._parse_condition(
                write.pop("insert_condition", None), f"{name}.insert_condition"
            )
            update_cond = self._parse_condition(
                write.pop("update_condition", None), f"{name}.update_condition"
            )
            for key in ("insert_values", "update_values"):
                if key in write:
                    write[key] = self._parse_values(write[key], f"{name}.{key}")
            configuration = {key: raw[key] for key in ("table", "alias", "columns") if key in raw}
            configuration["write"] = write
            extensions.append(
                InheritanceExtension(
                    connection=self.conn,
                    configuration=configuration,
                    join_on=self._parse_condition(raw["join_on"], f"{name}.join_on"),
                    where_clause=where,
                    case_condition=shared,
                    insert_condition=insert_cond,
                    update_condition=update_cond,
                )
            )
        return extensions
