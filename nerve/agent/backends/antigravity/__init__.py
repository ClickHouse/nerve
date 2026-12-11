"""Google Antigravity backend package (optional extra ``antigravity``).

Importing this package does not import the SDK.
"""

from nerve.agent.backends.antigravity.backend import (
    AntigravityBackend,
    AntigravityClient,
)

__all__ = ["AntigravityBackend", "AntigravityClient"]
