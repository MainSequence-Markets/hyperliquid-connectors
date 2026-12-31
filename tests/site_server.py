"""Loopback-only Playwright peer. Never mount this app in a release."""

import json
import os
from tempfile import TemporaryDirectory
from unittest.mock import patch

import httpx
import uvicorn
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastapi.middleware.cors import CORSMiddleware
from msm.api.remote import use_remote_backend
from msm.client import LazyRemoteBackend
from test_markets import ADDRESS, UNIVERSE, Double

from hyperliquid_connectors.application import Runtime, create_app
from hyperliquid_connectors.ledger import Ledger
from hyperliquid_connectors.markets import MarketsPublisher
from hyperliquid_connectors.venue import InfoReader

OWNER = "19c6a9c2-9a03-4c62-a6e9-ab85058ee781"
OTHER = "7ace1234-495f-4efd-b4da-e2a23716b338"


def identity(endpoint, *, headers, **kwargs):
    assert endpoint == "https://identity.invalid/api/v1/users/me/"
    uid = {"Bearer site-owner": OWNER, "Bearer site-viewer": OTHER}.get(headers["Authorization"])
    return httpx.Response(200 if uid else 401, json={"uid": uid})


def main():
    os.environ["MAINSEQUENCE_ENDPOINT"] = "https://identity.invalid"
    markets = Double()
    use_remote_backend(LazyRemoteBackend(lambda: markets))
    operator = MarketsPublisher.from_config(markets.config)
    publisher = MarketsPublisher.from_config(operator.register(UNIVERSE, operator.plan(UNIVERSE)))

    def info(request):
        assert request.url.path == "/info"
        body = json.loads(request.content)
        if body["type"] != "meta":
            assert body["user"] == ADDRESS
        # The second sync closes the short. Review reads never change this state.
        closed = bool(markets.requests)
        return httpx.Response(
            200,
            json={
                "meta": {"universe": UNIVERSE},
                "clearinghouseState": {
                    "time": 1736220955123 + int(closed),
                    "marginSummary": {"accountValue": "16.73"},
                    "assetPositions": []
                    if closed
                    else [{"position": {"coin": "ETH", "szi": "-0.032"}}],
                },
                "userFillsByTime": [],
                "extraAgents": [
                    {
                        "address": "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf",
                        "validUntil": 4102444800000,
                    }
                ],
            }[body["type"]],
        )

    with TemporaryDirectory() as work, patch("requests.get", identity):
        db = Ledger(f"sqlite:///{work}/accounts.db")
        db.migrate()
        app = create_app(
            Runtime(
                db,
                InfoReader(httpx.MockTransport(info)),
                publisher,
                AESGCM(AESGCM.generate_key(bit_length=256)),
            )
        )
        app.add_middleware(
            CORSMiddleware,
            allow_origins=["http://127.0.0.1:4574"],
            allow_methods=["GET", "POST"],
            allow_headers=["authorization", "content-type", "x-resource-release-uid"],
        )
        try:
            uvicorn.run(app, host="127.0.0.1", port=8517, access_log=False, log_level="warning")
        finally:
            db.engine.dispose()


if __name__ == "__main__":
    main()
