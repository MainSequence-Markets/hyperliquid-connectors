"""Write-only custody. The public reader never opens a credential or signs an action."""

import json
import os
import re
from base64 import urlsafe_b64decode, urlsafe_b64encode

from Crypto.Hash import keccak
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from mainsequence.client import Secret

from .binding import Wallet

KEY_NAME = "HYPERLIQUID_CONNECTORS_DATA_KEY"


class InvalidAgent(Exception):
    """No matching active named delegation on this network."""


def production_cipher():
    # Keep only the cipher in memory. There is no plaintext or environment fallback.
    value = Secret.get(name=KEY_NAME).value
    key = urlsafe_b64decode(value.get_secret_value())
    if len(key) != 32:
        raise ValueError("Invalid wallet storage configuration")
    return AESGCM(key)


def context(uid, owner, locator, agent):
    return json.dumps(
        ["hl-v1", uid, owner.gateway_uid, owner.user_uid, locator, agent], separators=(",", ":")
    ).encode()


def seal(cipher, reader, uid, owner, locator, body):
    wallet = Wallet.parse(locator, owner)
    agent = body.api_wallet_address.lower()
    raw = body.api_wallet_private_key.get_secret_value()
    if (
        owner.is_external
        or body.address.lower() != wallet.address
        or body.network != wallet.network
        or agent == wallet.address
        or not re.fullmatch(r"(?:0x)?[0-9a-fA-F]{64}", raw)
    ):
        raise InvalidAgent
    private = bytes.fromhex(raw.removeprefix("0x"))
    try:
        public = ec.derive_private_key(int.from_bytes(private, "big"), ec.SECP256K1()).public_key()
    except ValueError:
        raise InvalidAgent from None
    point = public.public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
    )
    derived = "0x" + keccak.new(digest_bits=256, data=point[1:]).hexdigest()[-40:]
    if derived != agent or not reader.active_agent(wallet.address, agent, network=wallet.network):
        raise InvalidAgent
    nonce = os.urandom(12)
    sealed = cipher.encrypt(nonce, private, context(uid, owner, locator, agent))
    return dict(agent=agent, envelope="v1." + urlsafe_b64encode(nonce + sealed).decode("ascii"))
