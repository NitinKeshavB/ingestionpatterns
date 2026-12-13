#!/usr/bin/env python3
"""One-off: rewrite legacy data.classification / data.pii into governance tags.

Keeps comments. Prints paths that mapped pii_personal → contact for owner review.
Run from the repo root: python3 scripts/migrate_governance_tags.py
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

CLASS_MAP = {
    "internal": "internal",
    "confidential": "confidential",
    "highly_confidential": "strictly_confidential",
}
PII_MAP = {
    "pii_basic": "basic",
    "pii_finance": "financial",
    "pii_health": "health",
    "pii_biometric": "biometric",
    "pii_personal": "contact",
}
STRENGTH = {
    "none": 0,
    "basic": 1,
    "contact": 2,
    "financial": 3,
    "health": 4,
    "biometric": 5,
    "special_category": 6,
    "not_defined": 7,
}

SCOPE = [
    ROOT / "framework_ingestion" / "sources",
    ROOT / "framework_ingestion" / "profiles",
    ROOT / "framework_spec_examples",
    ROOT / "sample files",
]


def strongest(values: list[str]) -> str:
    if not values:
        return "none"
    return max(values, key=lambda name: STRENGTH.get(name, -1))


def map_pii_tokens(text: str) -> tuple[list[str], bool]:
    found = re.findall(r"\bpii_(?:basic|finance|health|biometric|personal)\b", text)
    mapped = [PII_MAP[name] for name in found]
    return mapped, "pii_personal" in found


def extract_pii_list(block: str) -> list[str]:
    """Pull only list-item pii_* tokens (ignore comment mentions)."""

    items = re.findall(
        r"(?:^|\n)\s*-\s*(pii_(?:basic|finance|health|biometric|personal))\b"
        r"|(?:^|\n)\s*pii:\s*\[([^\]]*)\]",
        block,
    )
    names: list[str] = []
    for dash_item, bracket in items:
        if dash_item:
            names.append(PII_MAP[dash_item])
        elif bracket:
            for token in re.findall(r"pii_(?:basic|finance|health|biometric|personal)", bracket):
                names.append(PII_MAP[token])
    return names


def rewrite_inline_column(match: re.Match[str]) -> str:
    body = match.group(0)
    body = re.sub(r",?\s*classification:\s*\w+", "", body)
    pii_match = re.search(r"pii:\s*\[([^\]]*)\]", body)
    if pii_match:
        mapped = extract_pii_list(f"pii: [{pii_match.group(1)}]")
        category = strongest(mapped) if mapped else "none"
        body = re.sub(r",?\s*pii:\s*\[[^\]]*\]", f", aal_pii_category: {category}", body, count=1)
    body = re.sub(r",\s*,", ",", body)
    body = re.sub(r"\{\s*,", "{", body)
    body = re.sub(r",\s*\}", "}", body)
    return body


def migrate_data_block(match: re.Match[str]) -> str:
    indent = match.group(1)
    trailer = match.group(2) or ""
    body = match.group(3)
    class_match = re.search(r"(?m)^\s*classification:\s*(\w+)", body)
    classification = CLASS_MAP.get(
        class_match.group(1) if class_match else "internal",
        class_match.group(1) if class_match else "internal",
    )
    mapped = extract_pii_list(body)
    pii_present = '"true"' if mapped else '"false"'
    hint = ""
    if mapped:
        hint = f"{indent}  # migrated from data.pii; strongest was {strongest(mapped)}\n"
    # Keep any non-classification / non-pii lines that might have been under data: (none expected)
    header = f"{indent}governance:{trailer}\n" if trailer.strip() else f"{indent}governance:\n"
    return (
        f"{header}"
        f"{indent}  data_classification: {classification}"
        f"  # public | internal | confidential | strictly_confidential | not_defined\n"
        f"{indent}  pii_present: {pii_present}  # \"true\" | \"false\" | not_defined\n"
        f"{hint}"
    )


def migrate_column_pii_block(match: re.Match[str]) -> str:
    indent = match.group(1)
    body = match.group(0)
    mapped = extract_pii_list(body)
    category = strongest(mapped) if mapped else "none"
    return f"{indent}aal_pii_category: {category}\n"


def migrate_text(text: str) -> tuple[str, bool]:
    flagged = "pii_personal" in text

    # 1) Table-level data: blocks first (before column pii rewrites steal the list).
    text = re.sub(
        r"^([ \t]*)data:([^\n]*)\n((?:[ \t]+[^\n]*\n)*)",
        migrate_data_block,
        text,
        flags=re.MULTILINE,
    )

    # 2) Inline column maps.
    text = re.sub(
        r"-\s*\{[^{}\n]*\b(?:classification|pii)\b[^{}\n]*\}",
        rewrite_inline_column,
        text,
    )

    # 3) Multi-line column classification (remove; no column-level classification).
    # Only under columns, not already-migrated governance.
    text = re.sub(
        r"^([ \t]+)classification:\s*\w+[^\n]*\n",
        "",
        text,
        flags=re.MULTILINE,
    )

    # 4) Multi-line / bracket column pii → aal_pii_category
    text = re.sub(
        r"^([ \t]+)pii:\s*\[[^\]]*\][^\n]*\n",
        migrate_column_pii_block,
        text,
        flags=re.MULTILINE,
    )
    text = re.sub(
        r"^([ \t]+)pii:\s*(?:#[^\n]*)?\n((?:\1[ \t]+-[^\n]+\n)+)",
        migrate_column_pii_block,
        text,
        flags=re.MULTILINE,
    )

    # 5) Comment / docs cleanup
    replacements = [
        (
            "#   classification: internal         # internal | confidential | highly_confidential",
            "#   data_classification: internal    # public | internal | confidential | strictly_confidential | not_defined",
        ),
        (
            "#   pii: [pii_finance]               # pii_health | pii_basic | pii_finance | pii_biometric | pii_personal",
            '#   pii_present: "true"              # "true" | "false" | not_defined',
        ),
        (
            "#       classification: internal     # overrides the table's, for this column",
            "#       aal_pii_category: none       # none|basic|contact|financial|health|biometric|special_category|not_defined",
        ),
        ("#       pii: [pii_personal]", "#       aal_pii_category: contact"),
        (
            "columns:  # optional list. Each: name required, type (default string), description, classification, pii",
            "columns:  # optional list. Each: name required, type (default string), description, aal_pii_category",
        ),
        (
            "# REQUIRED. classification is required; pii is optional",
            "# REQUIRED. data_classification and pii_present are required",
        ),
    ]
    for old, new in replacements:
        text = text.replace(old, new)

    text = text.replace("highly_confidential", "strictly_confidential")
    # Comment mentions of old pii_* labels
    for old, new in PII_MAP.items():
        text = re.sub(rf"\b{old}\b", new, text)

    return text, flagged


def main() -> int:
    flagged_paths: list[Path] = []
    changed = 0
    files: list[Path] = []
    for root in SCOPE:
        if root.exists():
            files.extend(sorted(root.rglob("*.yaml")))
            files.extend(sorted(root.rglob("*.yml")))
    for path in files:
        if not path.is_file():
            continue
        original = path.read_text(encoding="utf-8")
        if not any(
            token in original
            for token in ("\ndata:", "\ndata: ", "classification", "pii_", "pii:")
        ) and not original.startswith("data:"):
            continue
        rewritten, flagged = migrate_text(original)
        if rewritten != original:
            path.write_text(rewritten, encoding="utf-8")
            changed += 1
            print(f"updated {path.relative_to(ROOT)}")
        if flagged:
            flagged_paths.append(path)
    print(f"\n{changed} files updated")
    if flagged_paths:
        print("\npii_personal → contact (owner review):")
        for path in flagged_paths:
            print(f"  {path.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
