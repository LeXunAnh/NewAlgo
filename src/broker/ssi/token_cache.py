import json
import logging
import os

from ssi_sdk.models import Token

logger = logging.getLogger(__name__)

TOKEN_FILE = os.path.join(os.path.dirname(__file__), "token_cache.json")


def load_token() -> Token | None:
    """Load the cached token; None if the file does not exist."""
    if not os.path.exists(TOKEN_FILE):
        return None
    with open(TOKEN_FILE, "r", encoding="utf-8") as f:
        return Token.from_dict(json.load(f))


def save_token(token: Token) -> None:
    with open(TOKEN_FILE, "w", encoding="utf-8") as f:
        json.dump(token.to_dict(), f, indent=2)
    logger.info("Token cache saved: %s", TOKEN_FILE)