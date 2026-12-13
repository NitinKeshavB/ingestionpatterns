"""Governed tag constants stay aligned with the Phase 3 snapshot YAML.

The live platform SoT is the external governance repo. This repo keeps a frozen
copy under ``phase3_upgrades/governed_tags_snapshot/`` so CI does not need that
project checked out. Refresh the snapshot when platform changes allowed values.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from lakeflow_framework import governance_tags as gov

GOVERNANCE = (
    Path(__file__).resolve().parents[1]
    / "phase3_upgrades"
    / "governed_tags_snapshot"
)


def _load_allowed() -> dict[str, list[str] | None]:
    found: dict[str, list[str] | None] = {}
    if not GOVERNANCE.is_dir():
        pytest.skip(f"governance tags folder missing: {GOVERNANCE}")
    for path in sorted(GOVERNANCE.glob("*.yaml")) + sorted(GOVERNANCE.glob("*.yaml.disable")):
        document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        tags = (document.get("resources") or {}).get("governed_tags") or {}
        for key, meta in tags.items():
            if not isinstance(meta, dict):
                continue
            allowed = meta.get("allowed_values")
            found[key] = list(allowed) if allowed is not None else None
    return found


def test_allowed_values_match_governance_yaml():
    yaml_allowed = _load_allowed()
    for key, expected in gov.ALLOWED.items():
        assert key in yaml_allowed, f"{key} missing from governance YAML"
        actual = yaml_allowed[key]
        if actual is None:
            # Free-text governed tag: framework should not list an enum for it.
            continue
        assert tuple(actual) == expected, f"{key}: framework {expected} != governance {actual}"


def test_required_and_column_tags_are_documented_in_governance():
    yaml_allowed = _load_allowed()
    for key in (*gov.REQUIRED_TABLE_TAGS, gov.COLUMN_TAG):
        assert key in yaml_allowed


def test_quality_tier_for_layer():
    assert gov.quality_tier_for_layer("raw") == "raw"
    assert gov.quality_tier_for_layer("bronze") == "bronze"
    assert gov.quality_tier_for_layer("quarantine") == "bronze"
    assert gov.quality_tier_for_layer("silver") == "silver"


def test_strongest_pii_and_defaults():
    assert gov.strongest_pii(["basic", "financial", "contact"]) == "financial"
    assert gov.default_column_pii("true") == "not_defined"
    assert gov.default_column_pii("false") == "none"


def test_legacy_maps_cover_old_spec_values():
    assert set(gov.LEGACY_CLASSIFICATION) == {
        "internal",
        "confidential",
        "highly_confidential",
    }
    assert gov.LEGACY_CLASSIFICATION["highly_confidential"] == "strictly_confidential"
    assert gov.LEGACY_PII["pii_personal"] == "contact"
    assert gov.LEGACY_PII["pii_finance"] == "financial"
