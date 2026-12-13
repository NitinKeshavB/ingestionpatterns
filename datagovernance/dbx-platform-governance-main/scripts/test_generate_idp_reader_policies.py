from __future__ import annotations

import csv
import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import yaml

import generate_idp_reader_policies as generator
from generate_idp_reader_policies import load_mapping, render_schema


class IdpGovernedTagsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.csv_path = Path(self.temp.name) / "mapping.csv"
        self.row = {
            "table_schema": "gi_hub_client",
            "table_name": "clients",
            "column_name": "email",
            "table_status": "verified",
            "column_status": "verified",
            "aal_business_domain": "customer",
            "data_classification": "confidential",
            "pii_present": "true",
            "aal_pii_category": "contact",
            "aal_quality_tier": "silver",
            "aal_backup_policy": "monthly",
            "cif_flag": "false",
            "data_availability": "high",
            "data_integrity": "maximum",
            "data_owner": "customer team",
            "data_residency": "au",
            "cost_center": "1234",
            "regulatory_scope": "ifrs17",
            "retention_class": "regulatory_7y",
        }

    def write_row(self, path: Path | None = None, row: dict[str, str] | None = None) -> None:
        row = self.row if row is None else row
        with (path or self.csv_path).open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(row))
            writer.writeheader()
            writer.writerow(row)

    def test_central_keys_are_unprefixed_in_generated_table_tags(self) -> None:
        self.write_row()
        tables = load_mapping(self.csv_path)["gi_hub_client"]
        rendered = yaml.safe_load(render_schema("gi_hub_client", tables))
        tags = rendered["definitions"]["schemas"]["idp|gi_hub_client"]["tables"][0]["tags"]
        for key in (
            "cif_flag", "data_availability", "data_integrity",
            "data_residency", "regulatory_scope", "retention_class",
        ):
            with self.subTest(key=key):
                self.assertEqual(tags[key], self.row[key])
                self.assertNotIn(f"aal_{key}", tags)
        self.assertEqual(tags["aal_backup_policy"], "monthly")
        self.assertEqual(tags["aal_business_domain"], "customer")

    def test_free_text_tags_are_never_assigned(self) -> None:
        for key in ("data_owner", "cost_center"):
            for value in ("", "not_defined", "customer team"):
                with self.subTest(key=key, value=value):
                    self.write_row(row={**self.row, key: value})
                    tables = load_mapping(self.csv_path)["gi_hub_client"]
                    rendered = yaml.safe_load(render_schema("gi_hub_client", tables))
                    tags = rendered["definitions"]["schemas"]["idp|gi_hub_client"]["tables"][0]["tags"]
                    self.assertNotIn(key, tags)
                    self.assertNotIn(f"aal_{key}", tags)

    def test_central_tag_values_are_validated(self) -> None:
        for key in ("cif_flag", "data_availability", "data_integrity"):
            with self.subTest(key=key):
                row = {**self.row, key: "invalid"}
                self.write_row(row=row)
                with self.assertRaisesRegex(SystemExit, f"{key}='invalid' is not an allowed value"):
                    load_mapping(self.csv_path)

    def test_cli_combines_default_and_explicit_layer_inputs(self) -> None:
        self.write_row()
        mart_path = self.csv_path.with_name("mart.csv")
        self.write_row(mart_path, {**self.row, "table_schema": "wc_mrt_armwc"})
        for mode in ("default", "explicit"):
            with self.subTest(mode=mode):
                root = Path(self.temp.name) / mode
                root.mkdir()
                catalog = root / "catalog.yml"
                catalog.write_text(
                    f"{generator.BEGIN_MARKER}\n{generator.END_MARKER}\n", encoding="utf-8"
                )
                argv = ["generate"]
                if mode == "explicit":
                    argv += ["--csv", str(self.csv_path), "--csv", str(mart_path)]
                with (
                    patch.object(generator, "DEFAULT_CSVS", (self.csv_path, mart_path)),
                    patch.object(generator, "SCHEMAS_DIR", root / "schemas"),
                    patch.object(generator, "CATALOG_FILE", catalog),
                    patch("sys.argv", argv),
                    redirect_stdout(io.StringIO()),
                ):
                    generator.main()
                self.assertEqual(
                    {path.stem for path in (root / "schemas").glob("*.yml")},
                    {"gi_hub_client", "wc_mrt_armwc"},
                )
                catalog_text = catalog.read_text(encoding="utf-8")
                self.assertIn("$defs/schemas/idp|gi_hub_client", catalog_text)
                self.assertIn("$defs/schemas/idp|wc_mrt_armwc", catalog_text)

    def test_duplicates_and_conflicting_tags_across_files_fail(self) -> None:
        self.write_row()
        other = self.csv_path.with_name("other.csv")
        for row, error in (
            (self.row, "duplicate column"),
            ({**self.row, "column_name": "phone", "data_integrity": "standard"},
             "table-level tags differ"),
        ):
            with self.subTest(error=error):
                self.write_row(other, row)
                with self.assertRaisesRegex(SystemExit, error):
                    load_mapping(self.csv_path, other)

    def test_missing_layer_does_not_remove_existing_schema_files(self) -> None:
        self.write_row()
        schemas = Path(self.temp.name) / "schemas"
        schemas.mkdir()
        existing = schemas / "existing.yml"
        existing.write_text("unchanged", encoding="utf-8")
        with (
            patch.object(generator, "DEFAULT_CSVS", (self.csv_path, self.csv_path.with_name("missing.csv"))),
            patch.object(generator, "SCHEMAS_DIR", schemas),
            patch("sys.argv", ["generate"]),
        ):
            with self.assertRaises(FileNotFoundError):
                generator.main()
        self.assertEqual(existing.read_text(encoding="utf-8"), "unchanged")

    def test_partial_custom_input_requires_explicit_schema_removal(self) -> None:
        self.write_row()
        root = Path(self.temp.name)
        schemas = root / "schemas"
        schemas.mkdir()
        existing = schemas / "wc_mrt_armwc.yml"
        existing.write_text("unchanged", encoding="utf-8")
        catalog = root / "catalog.yml"
        original_catalog = f"{generator.BEGIN_MARKER}\n{generator.END_MARKER}\n"
        catalog.write_text(original_catalog, encoding="utf-8")
        with (
            patch.object(generator, "SCHEMAS_DIR", schemas),
            patch.object(generator, "CATALOG_FILE", catalog),
            patch.object(generator, "REPO_ROOT", root),
            patch("sys.argv", ["generate", "--csv", str(self.csv_path)]),
        ):
            with self.assertRaisesRegex(SystemExit, "--allow-schema-removal"):
                generator.main()
            self.assertEqual(existing.read_text(encoding="utf-8"), "unchanged")
            self.assertEqual(catalog.read_text(encoding="utf-8"), original_catalog)
        with (
            patch.object(generator, "SCHEMAS_DIR", schemas),
            patch.object(generator, "CATALOG_FILE", catalog),
            patch.object(generator, "REPO_ROOT", root),
            patch("sys.argv", ["generate", "--csv", str(self.csv_path), "--allow-schema-removal"]),
            redirect_stdout(io.StringIO()),
        ):
            generator.main()
        self.assertFalse(existing.exists())
        self.assertTrue((schemas / "gi_hub_client.yml").exists())


if __name__ == "__main__":
    unittest.main()
