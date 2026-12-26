"""Webhook HMAC-SHA256 signature verification."""

import hashlib
import hmac


def verify_hmac_signature(
    body: bytes,
    signature_header: str | None,
    secret: str,
) -> bool:
    """Verify a GitHub-style `sha256=<hex>` HMAC signature in constant time."""
    if not secret:
        return True
    if not signature_header:
        return False

    provided = signature_header.strip()
    if provided.startswith("sha256="):
        provided = provided[len("sha256=") :]

    expected = hmac.new(
        secret.encode("utf-8"),
        body,
        hashlib.sha256,
    ).hexdigest()

    return hmac.compare_digest(expected.lower(), provided.lower())


def compute_hmac_signature(body: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"
