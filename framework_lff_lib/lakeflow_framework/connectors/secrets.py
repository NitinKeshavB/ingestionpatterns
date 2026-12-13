"""Secret expressions for a Unity Catalog connection. The value stays in the scope."""

from __future__ import annotations


def secret_expr(scope: str, key: str) -> str:
    """``secret('<scope>', '<key>')``. A scope or key that is not a single name is refused."""

    for label, value in (("scope", scope), ("key", key)):
        if not value or any(character in value for character in " '\"/\\\n"):
            raise ValueError(f"secret {label} must be one name, with no space, quote, or slash")
    return f"secret('{scope}', '{key}')"


def pem_in_spec(value: str) -> bool:
    """A PEM block in a spec. The text belongs in the secret scope, named by a key."""

    return "BEGIN " in value
