import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jose import jwt

from src.environment import Config  # same Config you already use in casbin_enforcer

logger = logging.getLogger(__name__)


class JWTManager:
    """
    Handles JWT creation using RS256.
    For internal calls, Verity backend disables signature verification
    when Is-Internal=True, so ephemeral keys are OK.
    """

    private_key: Optional[bytes] = None  # in-memory only

    @classmethod
    def initialize_keys(cls):
        """
        If missing, generates new RSA keys.
        We don't persist them because backend doesn't verify signature
        for internal calls (Is-Internal=True).
        """
        logger.warning("Generating new RSA key pair for internal JWT signing.")
        private_key_obj = rsa.generate_private_key(
            public_exponent=65537,
            key_size=2048,
        )

        private_pem = private_key_obj.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        cls.private_key = private_pem
        logger.info(
            "New RSA private key generated for JWT signing "
            f"({len(private_pem)} bytes)."
        )

    @classmethod
    def generate_token(cls, email: str) -> str:
        """
        Generates an RS256-signed JWT token.

        Args:
            email: Email address to include in the token payload

        Returns:
            JWT token string
        """
        try:
            if cls.private_key is None:
                cls.initialize_keys()

            now = datetime.now(timezone.utc)
            payload = {
                "email": email,
                "exp": now + timedelta(hours=24),
                "iat": now,
            }

            iss = getattr(Config, "JWT_ISSUER", None)
            if iss:
                payload["iss"] = iss
            aud = getattr(Config, "JWT_AUDIENCE", None)
            if aud:
                payload["aud"] = aud

            logger.info("Generating JWT token for email: %s", email)
            logger.info("JWT Payload: %s", payload)
            logger.info(
                "Using RSA Private Key: %s",
                cls.private_key.decode("utf-8")[:30] + "...",
            )
            token = jwt.encode(payload, cls.private_key, algorithm="RS256")
            return token
        except Exception as e:
            logger.error("Failed to generate JWT token for email %s: %s", email, str(e))
            raise

    @classmethod
    def generate_trace_id(cls) -> str:
        """Generate a unique trace ID for request correlation."""
        return f"req_{uuid.uuid4().hex[:8]}"
