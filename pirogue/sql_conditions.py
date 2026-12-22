import json
import math
from pathlib import Path
import re

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from psycopg import sql


IDENTIFIER_PATTERN = re.compile(
    r"^[a-zA-Z_][a-zA-Z0-9_]*$"
)

class ValueType(StrEnum):
    IDENTIFIER = "identifier"
    NUMBER = "number"
    LITERAL = "literal"

class Operator(StrEnum):
    EQUALS = "="
    DISTINCT = "<>"
    LESS = "<"
    MORE = ">"
    LEQ = "<="
    MEQ = ">="
    NULL = "IS NULL"
    IN = "IN"

class Conditional(StrEnum):
    AND = "AND"
    OR = "OR"

@dataclass
class SQLValue:
    """
    A typed SQL value.

    Converts identifiers and literals into safe
    psycopg.sql.Composable objects.
    """

    value: Any
    type: ValueType

    def __post_init__(self):
        self.type = ValueType(self.type)

        if self.type == ValueType.IDENTIFIER:
            if not isinstance(self.value, str):
                raise TypeError(
                    "Identifier must be a string."
                )

            parts = self.value.split(".")

            if not 1 <= len(parts) <= 3:
                raise ValueError(
                    "Invalid qualified identifier."
                )

            if not all(
                IDENTIFIER_PATTERN.fullmatch(part)
                for part in parts
            ):
                raise ValueError(
                    f"Invalid identifier: {self.value}"
                )

        elif self.type == ValueType.NUMBER:
            if type(self.value) not in (int, float):
                raise TypeError(
                    "Number must be int or float."
                )

            if isinstance(self.value, float):
                if not math.isfinite(self.value):
                    raise ValueError(
                        "Number must be finite."
                    )

        elif self.type == ValueType.LITERAL:
            if not (
                type(self.value) in (str, int, float, bool)
            ):
                raise TypeError(
                    "Literal must be str, int, float or bool."
                )

            if isinstance(self.value, float):
                if not math.isfinite(self.value):
                    raise ValueError(
                        "Literal must be finite."
                    )


    def to_sql(self) -> sql.Composable:
        if self.type == ValueType.IDENTIFIER:
            return sql.Identifier(*self.value.split("."))

        if self.type == ValueType.NULL:
            return sql.SQL("NULL")

        return sql.Literal(self.value)

@dataclass
class Operand:
    """
    An atomic SQL predicate.

    Example:
        NEW.obj_id = OLD.obj_id
    """

    identifier: SQLValue
    operator: Operator
    value: SQLValue | list[SQLValue] | None = None
    negated: bool = False

    def __post_init__(self):
        self.operator = Operator(self.operator)

        if self.identifier.type != ValueType.IDENTIFIER:
            raise ValueError(
                "Left operand must be an identifier."
            )

        if self.operator == Operator.NULL:
            if self.value is not None:
                raise ValueError(
                    "IS NULL does not accept a value."
                )

        elif self.operator == Operator.IN:
            if isinstance(self.value, SQLValue):
                self.value =[self.value]

            if not isinstance(self.value, list) or self.value is None:
                raise ValueError(
                    "IN requires at least one value."
                )

            if not all(
                isinstance(item, SQLValue)
                for item in self.value
            ):
                raise TypeError(
                    "IN values must be SQLValue instances."
                )

        else:
            if not isinstance(self.value, SQLValue):
                raise TypeError(
                    "Comparison requires a SQLValue."
                )

    def to_sql(self) -> sql.Composable:
        left = self.identifier.to_sql()

        if self.operator == Operator.NULL:
            expression = sql.SQL(
                "{} IS NULL"
            ).format(left)

        elif self.operator == Operator.IN:
            values = sql.SQL(", ").join(
                value.to_sql()
                for value in self.value
            )

            expression = sql.SQL(
                "{} IN ({})"
            ).format(left, values)

        else:
            expression = sql.SQL(
                "{} {} {}"
            ).format(
                left,
                sql.SQL(self.operator.value),
                self.value.to_sql(),
            )

        if self.negated:
            return sql.SQL(
                "NOT ({})"
            ).format(expression)

        return expression

@dataclass
class Condition:
    """
    Recursive combination of SQL predicates.
    """

    conditional: Conditional
    operands: list["Operand | Condition"] = field(
        default_factory=list
    )
    negated: bool = False

    def __post_init__(self):
        self.conditional = Conditional(self.conditional)

        if type(self.negated) is not bool:
            raise TypeError(
                "negated must be boolean."
            )

        if len(self.operands) < 2:
            raise ValueError(
                "Condition requires at least two operands."
            )

        if not all(
            isinstance(item, (Operand, Condition))
            for item in self.operands
        ):
            raise TypeError(
                "Invalid condition operand."
            )

    def to_sql(self) -> sql.Composable:
        separator = sql.SQL(
            f" {self.conditional.value} "
        )

        expression = sql.SQL("({})").format(
            separator.join(
                sql.SQL("({})").format(
                    operand.to_sql()
                )
                for operand in self.operands
            )
        )

        if self.negated:
            return sql.SQL(
                "NOT ({})"
            ).format(expression)

        return expression

@dataclass
class Exists:
    table: SQLValue
    where: "Operand | Condition"
    negated: bool = False

    def __post_init__(self):
        if self.table.type != ValueType.IDENTIFIER:
            raise ValueError(
                "EXISTS table must be an identifier."
            )

    def to_sql(self) -> sql.Composable:
        expression = sql.SQL(
            "EXISTS (SELECT 1 FROM {} WHERE {})"
        ).format(
            self.table.to_sql(),
            self.where.to_sql(),
        )

        if self.negated:
            return sql.SQL("NOT ({})").format(expression)

        return expression

@dataclass
class ConditionSet:
    identifier: str
    exists: list[Exists] = field(default_factory=list)
    conditions: list[Condition] = field(default_factory=list)

    def to_sql(self) -> sql.Composable:
        expressions = [
            item.to_sql()
            for item in (*self.exists, *self.conditions)
        ]

        if not expressions:
            raise ValueError(
                f"ConditionSet '{self.identifier}' is empty."
            )

        return sql.SQL("({})").format(
            sql.SQL(" AND ").join(
                sql.SQL("({})").format(expression)
                for expression in expressions
            )
        )

class ConditionsParser:
    def parse_file(
        self,
        path: str | Path,
    ) -> ConditionSet:
        with open(path, encoding="utf-8") as file:
            data = json.load(file)

        return self._parse_dict(
            data,
        )

    def parse_json(
        self,
        document: str,
    ) -> ConditionSet:
        return self._parse_dict(
            json.loads(document),
        )

    def _parse_dict(self, data: dict) -> ConditionSet:
        if not isinstance(data, dict):
            raise TypeError(
                "ConditionSet definition must be a dictionary."
            )

        required = {"identifier"}
        allowed = required | {"exists", "conditions"}

        if missing := required - data.keys():
            raise ValueError(
                f"Missing properties: {sorted(missing)}"
            )

        if unknown := data.keys() - allowed:
            raise ValueError(
                f"Unknown properties: {sorted(unknown)}"
            )

        identifier = data["identifier"]

        if not isinstance(identifier, str) or not identifier:
            raise ValueError(
                "ConditionSet identifier must be a nonempty string."
            )

        exists = data.get("exists", [])
        conditions = data.get("conditions", [])

        if not isinstance(exists, list):
            raise TypeError("'exists' must be a list.")

        if not isinstance(conditions, list):
            raise TypeError("'conditions' must be a list.")

        return ConditionSet(
            identifier=identifier,
            exists=[
                self._parse_exists(item)
                for item in exists
            ],
            conditions=[
                self._parse_condition(item)
                for item in conditions
            ],
        )

    def _parse_value(self, data: dict) -> SQLValue:
        if not isinstance(data, dict):
            raise TypeError(
                "SQLValue definition must be a dictionary."
            )

        if set(data) != {"type", "value"}:
            raise ValueError(
                "SQLValue requires 'type' and 'value'."
            )

        return SQLValue(
            value=data["value"],
            type=ValueType(data["type"]),
        )

    def _parse_operand(self, data: dict) -> Operand:
        if not isinstance(data, dict):
            raise TypeError(
                "Operand definition must be a dictionary."
            )

        allowed = {
            "identifier",
            "operator",
            "value",
            "negated",
        }

        if unknown := set(data) - allowed:
            raise ValueError(
                f"Unknown Operand properties: {sorted(unknown)}"
            )

        operator = Operator(data["operator"])
        value = data.get("value")

        if operator == Operator.IN:
            if isinstance(value, list):
                value = [
                    self._parse_value(item)
                    for item in value
                ]
            elif value is not None:
                value = self._parse_value(value)

        elif value is not None:
            value = self._parse_value(value)

        return Operand(
            identifier=self._parse_value(data["identifier"]),
            operator=operator,
            value=value,
            negated=data.get("negated", False),
        )

    def _parse_condition(self, data: dict) -> Condition:
        if not isinstance(data, dict):
            raise TypeError(
                "Condition definition must be a dictionary."
            )

        allowed = {
            "conditional",
            "operands",
            "negated",
        }

        if unknown := set(data) - allowed:
            raise ValueError(
                f"Unknown Condition properties: {sorted(unknown)}"
            )

        operands = data["operands"]

        if not isinstance(operands, list):
            raise TypeError(
                "Condition operands must be a list."
            )

        parsed = []

        for item in operands:
            if not isinstance(item, dict):
                raise TypeError(
                    "Condition operand must be a dictionary."
                )

            if "conditional" in item:
                parsed.append(self._parse_condition(item))

            elif "exists" in item:
                parsed.append(self._parse_exists(item))

            else:
                parsed.append(self._parse_operand(item))

        return Condition(
            conditional=Conditional(data["conditional"]),
            operands=parsed,
            negated=data.get("negated", False),
        )

    def _parse_exists(self, data: dict) -> Exists:
        if not isinstance(data, dict):
            raise TypeError(
                "EXISTS definition must be a dictionary."
            )

        # Accept both the nested EXISTS predicate syntax
        # and the direct definition used in ConditionSet.
        if "exists" in data:
            if set(data) - {"exists", "negated"}:
                raise ValueError(
                    "Unknown EXISTS wrapper properties."
                )

            definition = data["exists"]
            negated = data.get("negated", False)
        else:
            definition = data
            negated = definition.get("negated", False)

        if not isinstance(definition, dict):
            raise TypeError(
                "EXISTS definition must be a dictionary."
            )

        allowed = {"table", "where", "negated"}

        if unknown := set(definition) - allowed:
            raise ValueError(
                f"Unknown EXISTS properties: {sorted(unknown)}"
            )

        where = definition["where"]

        if "conditional" in where:
            predicate = self._parse_condition(where)
        else:
            predicate = self._parse_operand(where)

        return Exists(
            table=self._parse_value(definition["table"]),
            where=predicate,
            negated=negated,
        )