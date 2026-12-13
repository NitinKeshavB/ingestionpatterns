"""Governed Unity Catalog tags that table specs declare.

Keys and allowed values match the platform governance repo. This package keeps a
frozen copy under ``phase3_upgrades/governed_tags_snapshot/``; a drift test fails
when that snapshot diverges from this module. Refresh both when platform changes
allowed values. Platform-owned keys that governance does not define (domain,
owner, layer, …) stay elsewhere in the spec and are not listed here.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

# Table-level governed tags that a spec may set under ``governance:``.
# Required ones have no default; optional ones fall back to DEFAULTS.
REQUIRED_TABLE_TAGS = ("data_classification", "pii_present")

OPTIONAL_TABLE_TAGS = (
    "retention_class",
    "aal_backup_policy",
    "aal_business_domain",
    "data_availability",
    "data_integrity",
    "cif_flag",
    "aal_cif_category",
    "regulatory_scope",
    "data_residency",
)

# Derived at apply / registry time; authors must not set them in the spec.
DERIVED_TABLE_TAGS = ("aal_source_system", "aal_quality_tier", "aal_environment")

# Free-text governed tags. Specs may set them; they have no enum.
FREE_TEXT_TABLE_TAGS = ("data_owner", "cost_center", "aal_owning_oe")

SPEC_TABLE_TAGS = (*REQUIRED_TABLE_TAGS, *OPTIONAL_TABLE_TAGS, *FREE_TEXT_TABLE_TAGS)

# Column-level governed tag.
COLUMN_TAG = "aal_pii_category"

ALLOWED: dict[str, tuple[str, ...]] = {
    "data_classification": (
        "not_defined",
        "internal",
        "public",
        "confidential",
        "strictly_confidential",
    ),
    "pii_present": ("not_defined", "false", "true"),
    "retention_class": (
        "short",
        "standard",
        "long",
        "regulatory_7y",
        "regulatory_10y",
        "regulatory_30y",
        "indefinite",
        "not_defined",
    ),
    "aal_backup_policy": ("hourly", "daily", "weekly", "monthly", "not_defined"),
    "aal_business_domain": (
        "finance",
        "claim",
        "customer",
        "employee",
        "distribution",
        "corporate_governance",
        "shared_reference_geography",
        "product",
        "contract_underwriting",
        "billing_payments",
        "reinsurance",
        "investment",
        "marketing_campaign",
        "other_party",
        "sustainability",
        "technology_security",
        "finops",
    ),
    "data_availability": (
        "very_low",
        "low",
        "medium",
        "high",
        "very_high",
        "not_defined",
    ),
    "data_integrity": ("standard", "advanced", "maximum", "not_defined"),
    "cif_flag": ("true", "false", "not_defined"),
    "aal_cif_category": (
        "core",
        "data_products",
        "group",
        "high_internal_value",
        "management",
        "operational",
        "regulatory",
        "statutory",
        "transaction",
        "not_defined",
    ),
    "regulatory_scope": (
        "basel",
        "dora",
        "finra",
        "gdpr",
        "hipaa",
        "ifrs17",
        "none",
        "pci_dss",
        "solvency_ii",
        "sox",
        "not_defined",
    ),
    "data_residency": ("au",),
    "aal_quality_tier": ("raw", "bronze", "silver", "gold", "not_defined"),
    "aal_environment": ("dev", "test", "preprod", "prod", "lab", "not_defined"),
    "aal_pii_category": (
        "none",
        "basic",
        "contact",
        "financial",
        "health",
        "biometric",
        "special_category",
        "not_defined",
    ),
}

# Defaults for optional table tags when the author omits them.
DEFAULTS: dict[str, str] = {
    "retention_class": "not_defined",
    "aal_backup_policy": "not_defined",
    "data_availability": "not_defined",
    "data_integrity": "not_defined",
    "cif_flag": "not_defined",
    "aal_cif_category": "not_defined",
    "regulatory_scope": "not_defined",
    "data_residency": "au",
}

# Strongest category wins when several legacy PII labels map onto one column.
PII_STRENGTH: tuple[str, ...] = (
    "none",
    "basic",
    "contact",
    "financial",
    "health",
    "biometric",
    "special_category",
    "not_defined",
)

# Legacy spec values → governed values (migration and error messages).
LEGACY_CLASSIFICATION = {
    "internal": "internal",
    "confidential": "confidential",
    "highly_confidential": "strictly_confidential",
}

LEGACY_PII = {
    "pii_basic": "basic",
    "pii_finance": "financial",
    "pii_health": "health",
    "pii_biometric": "biometric",
    "pii_personal": "contact",  # flagged for owner review at migration
}

# Schema-level tags that the governance repo owns. The framework must not SET or UNSET them.
GOVERNANCE_OWNED_SCHEMA_TAGS = frozenset({"aal_source_system", "aal_quality_tier"})

# Table tags applied to Unity Catalog (spec + derived).
UC_TABLE_TAGS = (
    "data_classification",
    "pii_present",
    "retention_class",
    "aal_backup_policy",
    "aal_business_domain",
    "aal_source_system",
    "aal_quality_tier",
    "aal_environment",
    "data_availability",
    "data_integrity",
    "cif_flag",
    "aal_cif_category",
    "regulatory_scope",
    "data_residency",
    "data_owner",
    "cost_center",
    "aal_owning_oe",
)

UC_COLUMN_TAGS = (COLUMN_TAG,)


def quality_tier_for_layer(layer: str) -> str:
    """Map a framework layer onto an allowed ``aal_quality_tier`` value.

    Quarantine is not an allowed tier, so quarantine tables share bronze.
    """

    if layer in ("bronze", "quarantine"):
        return "bronze"
    if layer in ("raw", "silver", "gold"):
        return layer
    return "not_defined"


def strongest_pii(categories: list[str]) -> str:
    """Return the strongest category in ``categories``, or ``none`` when empty."""

    if not categories:
        return "none"
    order = {name: index for index, name in enumerate(PII_STRENGTH)}
    return max(categories, key=lambda name: order.get(name, -1))


def default_column_pii(pii_present: str) -> str:
    """Column default when the author omits ``aal_pii_category``."""

    if pii_present == "true":
        return "not_defined"
    return "none"


def validate_allowed(tag: str, value: str, label: str, errors: list[str]) -> str | None:
    """Append an error and return None when ``value`` is not allowed for ``tag``."""

    allowed = ALLOWED.get(tag)
    if allowed is None:
        return value
    if value not in allowed:
        errors.append(f"{label}: {tag} must be one of {', '.join(allowed)}")
        return None
    return value


def governance_from_mapping(
    shared: Mapping[str, Any],
    section: Mapping[str, Any],
    label: str,
    errors: list[str],
    *,
    domain: str | None = None,
) -> dict[str, str] | None:
    """Build one layer's governed tag map from a ``governance:`` block and optional overrides.

    ``section`` may carry per-layer overrides (bronze / quarantine / raw blocks). Required tags
    must be present on the shared block (or the section). Optional tags fall back to DEFAULTS.
    ``aal_business_domain`` defaults from ``domain`` when that value is an allowed domain slug.
    """

    tags: dict[str, str] = {}
    for key in DERIVED_TABLE_TAGS:
        if key in shared or key in section:
            errors.append(
                f"{label}: {key} is derived (source system / layer / environment) and must not "
                f"be set in the spec"
            )

    for key in REQUIRED_TABLE_TAGS:
        raw = section[key] if key in section else shared.get(key)
        if raw is None or str(raw).strip() == "":
            errors.append(f"{label}: governance.{key} is required")
            continue
        text = _as_tag_value(raw)
        if validate_allowed(key, text, label, errors) is not None:
            tags[key] = text

    for key in OPTIONAL_TABLE_TAGS:
        raw = section[key] if key in section else shared.get(key)
        if raw is None or str(raw).strip() == "":
            if key == "aal_business_domain" and domain in ALLOWED["aal_business_domain"]:
                tags[key] = str(domain)
            elif key in DEFAULTS:
                tags[key] = DEFAULTS[key]
            continue
        text = _as_tag_value(raw)
        if validate_allowed(key, text, label, errors) is not None:
            tags[key] = text

    for key in FREE_TEXT_TABLE_TAGS:
        raw = section[key] if key in section else shared.get(key)
        if raw is None or str(raw).strip() == "":
            continue
        tags[key] = str(raw).strip()

    unknown = sorted(
        key
        for key in {**dict(shared), **dict(section)}
        if key not in SPEC_TABLE_TAGS and key not in DERIVED_TABLE_TAGS
    )
    for key in unknown:
        errors.append(
            f"{label}: unknown governance key '{key}'; "
            f"allowed keys are {', '.join(SPEC_TABLE_TAGS)}"
        )

    if any(key not in tags for key in REQUIRED_TABLE_TAGS):
        return None
    return tags


def refuse_legacy_keys(document: Mapping[str, Any], label: str, errors: list[str]) -> None:
    """Refuse the old ``data:`` / ``classification`` / ``pii`` spellings with rename guidance."""

    if "data" in document:
        errors.append(
            f"{label}: 'data' has been replaced by 'governance'. Rename "
            f"data.classification → governance.data_classification "
            f"(highly_confidential → strictly_confidential) and data.pii → "
            f"governance.pii_present / column aal_pii_category "
            f"(pii_basic→basic, pii_finance→financial, pii_health→health, "
            f"pii_biometric→biometric, pii_personal→contact)"
        )
    for key in ("classification", "pii"):
        if key in document:
            errors.append(
                f"{label}: '{key}' is no longer a top-level key; use governance."
                f"{'data_classification' if key == 'classification' else 'pii_present'}"
            )


def _as_tag_value(raw: Any) -> str:
    """Boolean YAML true/false become the string forms the tag policy expects."""

    if isinstance(raw, bool):
        return "true" if raw else "false"
    return str(raw).strip()
