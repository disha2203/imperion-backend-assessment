import hashlib
import hmac
from urllib.parse import urlparse


def compute_hmac_signature(raw_body: bytes, secret: str) -> str:
    """Compute lowercase hex HMAC-SHA256 digest for the raw webhook payload."""
    return hmac.new(
        secret.encode("utf-8"),
        raw_body,
        hashlib.sha256,
    ).hexdigest()


def verify_hmac_signature(
    raw_body: bytes,
    provided_signature: str | None,
    secret: str,
) -> bool:
    """Verify HMAC-SHA256 signature using constant-time comparison."""
    if not provided_signature:
        return False

    normalized = provided_signature.strip()
    if normalized.lower().startswith("sha256="):
        normalized = normalized[7:]

    expected = compute_hmac_signature(raw_body, secret)
    return hmac.compare_digest(expected, normalized.lower())


def verify_tenant_secret(provided_secret: str | None, expected_secret: str) -> bool:
    """Compare tenant API secrets in constant time."""
    if not provided_secret:
        return False
    return hmac.compare_digest(expected_secret, provided_secret.strip())


def validate_webhook_url(url: str) -> str:
    """Ensure outbound CRM webhook URL uses http/https and includes a host."""
    cleaned = url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"Invalid CRM webhook URL: {url!r}")
    return cleaned
