#!/usr/bin/env python3

import copy
import json
import unittest
from pathlib import Path

import psycopg
from psycopg import sql
import yaml

from pirogue.sql_definition import ConditionsParser


pg_service = "pirogue_test"
TEST_DIR = Path(__file__).resolve().parent
FIXTURE = TEST_DIR / "conditions.yaml"
DEMO_SQL = TEST_DIR / "demo_data.sql"


class TestConditionsParser(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.parser = ConditionsParser()
        cls.fixture = yaml.safe_load(FIXTURE.read_text(encoding="utf-8"))

    def setUp(self):
        self.conn = psycopg.connect(f"service={pg_service}")
        try:
            self.conn.execute(DEMO_SQL.read_text(encoding="utf-8"))
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            self.conn.close()
            raise

    def tearDown(self):
        self.conn.close()

    def _evaluate(self, condition_set, breed_id=1):
        query = sql.SQL(
            "SELECT {} FROM pirogue_test.cat_breed AS cb WHERE cb.id = %s"
        ).format(condition_set.to_sql())
        row = self.conn.execute(query, (breed_id,)).fetchone()
        self.assertIsNotNone(row)
        return row[0]

    def test_parse_yaml_file(self):
        result = self.parser.parse_file(FIXTURE)
        self.assertEqual(result.identifier, "cat_breed_eligibility")
        self.assertTrue(self._evaluate(result, 1))
        self.assertFalse(self._evaluate(result, 2))

    def test_parse_json_document(self):
        result = self.parser.parse_json(json.dumps(self.fixture))
        self.assertEqual(result.identifier, "cat_breed_eligibility")
        self.assertTrue(self._evaluate(result, 1))

    def test_yaml_and_json_produce_equivalent_sql(self):
        from_file = self.parser.parse_file(FIXTURE)
        from_json = self.parser.parse_json(json.dumps(self.fixture))
        self.assertEqual(
            from_file.to_sql().as_string(self.conn),
            from_json.to_sql().as_string(self.conn),
        )

    def test_nested_or_and_singleton_in(self):
        result = self.parser.parse_json(json.dumps(self.fixture))
        self.assertTrue(self._evaluate(result, 1))
        self.assertFalse(self._evaluate(result, 2))

    def test_negated_exists(self):
        data = copy.deepcopy(self.fixture)
        data["exists"][0]["negated"] = True
        result = self.parser.parse_json(json.dumps(data))
        self.assertFalse(self._evaluate(result, 1))

    def test_negated_condition(self):
        data = copy.deepcopy(self.fixture)
        data["conditions"][0]["negated"] = True
        result = self.parser.parse_json(json.dumps(data))
        self.assertFalse(self._evaluate(result, 1))

    def test_sql_injection_identifier_rejected(self):
        data = copy.deepcopy(self.fixture)
        data["conditions"][0]["operands"][0]["identifier"]["value"] = (
            "cb.id; DROP SCHEMA pirogue_test CASCADE; --"
        )
        with self.assertRaises((ValueError, TypeError)):
            self.parser.parse_json(json.dumps(data))

    def test_literal_is_quoted_not_executed(self):
        data = copy.deepcopy(self.fixture)
        malicious = "Abyssinian'; DROP SCHEMA pirogue_test CASCADE; --"
        data["conditions"][0]["operands"][1]["operands"][0]["value"]["value"] = malicious
        result = self.parser.parse_json(json.dumps(data))
        rendered = result.to_sql().as_string(self.conn)
        self.assertIn("Abyssinian''; DROP SCHEMA", rendered)
        self.assertFalse(self._evaluate(result, 1))
        self.assertEqual(
            self.conn.execute("SELECT count(*) FROM pirogue_test.cat_breed").fetchone()[0],
            2,
        )

    def test_empty_in_rejected(self):
        data = copy.deepcopy(self.fixture)
        data["conditions"][0]["operands"][0]["value"] = []
        with self.assertRaises(ValueError):
            self.parser.parse_json(json.dumps(data))

    def test_unknown_operator_rejected(self):
        data = copy.deepcopy(self.fixture)
        data["conditions"][0]["operands"][0]["operator"] = "DROP"
        with self.assertRaises(ValueError):
            self.parser.parse_json(json.dumps(data))

    def test_empty_condition_set_rejected(self):
        with self.assertRaises(ValueError):
            self.parser.parse_json(json.dumps({"identifier": "empty"})).to_sql()


if __name__ == "__main__":
    unittest.main()
