"""Focused tests for issuer binding and read-only deployed probe behavior."""

import json
import unittest
from email.message import Message
from unittest.mock import Mock, patch

from verify_deployed_mcp import (
    INFO_TOOL,
    MODERN,
    ProbeError,
    https_url,
    issuer_discovery,
    probe,
)

RESOURCE = "https://relaydb.example/mcp"
ISSUER = "https://auth.example/tenant"
METADATA_URL = "https://relaydb.example/.well-known/oauth-protected-resource/mcp"
TOKEN = "synthetic.fixture.token"


def reply(body=None, *, status=200, challenge=None):
    headers = Message()
    headers["Content-Type"] = "application/json"
    if challenge:
        headers["WWW-Authenticate"] = challenge
    return status, headers, json.dumps(body).encode() if body is not None else b""


def issuer_metadata():
    return {
        "issuer": ISSUER,
        "authorization_endpoint": "https://auth.example/authorize",
        "token_endpoint": "https://auth.example/token",
        "code_challenge_methods_supported": ["S256"],
    }


def rpc(request_id, result):
    return reply({"jsonrpc": "2.0", "id": request_id, "result": result})


class DeployedProbeTests(unittest.TestCase):
    def test_oidc_issuer_path_fallback_order(self):
        with patch("verify_deployed_mcp.exchange", side_effect=[
            reply(status=404), reply(status=404), reply(issuer_metadata()),
        ]) as exchange:
            self.assertEqual(issuer_discovery(Mock(), ISSUER, https_url(ISSUER, "issuer")), "openid")
        self.assertEqual([call.args[1] for call in exchange.call_args_list], [
            "https://auth.example/.well-known/oauth-authorization-server/tenant",
            "https://auth.example/.well-known/openid-configuration/tenant",
            "https://auth.example/tenant/.well-known/openid-configuration",
        ])

    def test_issuer_identity_mismatch_fails_without_fallback(self):
        response = reply({**issuer_metadata(), "issuer": "https://different.example/tenant"})
        with patch("verify_deployed_mcp.exchange", return_value=response) as exchange:
            with self.assertRaisesRegex(ProbeError, "issuer identity differs"):
                issuer_discovery(Mock(), ISSUER, https_url(ISSUER, "issuer"))
        exchange.assert_called_once()

    def test_rejects_redirected_challenge_before_sending_any_token(self):
        response = reply(status=401, challenge=(
            'Bearer resource_metadata="https://other.example/metadata", scope="relaydb:access"'
        ))
        with patch("verify_deployed_mcp.exchange", return_value=response) as exchange:
            with self.assertRaisesRegex(ProbeError, "missing the RelayDB resource metadata URL"):
                probe(RESOURCE, ISSUER, TOKEN, opener=Mock())
        exchange.assert_called_once()
        self.assertNotIn("Authorization", exchange.call_args.kwargs["headers"])

    def test_never_sends_token_to_issuer_and_stops_at_broader_catalogue(self):
        challenge = reply(status=401, challenge=(
            f'Bearer resource_metadata="{METADATA_URL}", scope="relaydb:access"'
        ))
        metadata = reply({
            "resource": RESOURCE,
            "authorization_servers": [ISSUER],
            "scopes_supported": ["relaydb:access"],
            "bearer_methods_supported": ["header"],
        })
        with patch("verify_deployed_mcp.exchange", side_effect=[
            challenge, reply(status=401), metadata, reply(issuer_metadata()),
            rpc(1, {"supportedVersions": [MODERN]}),
            rpc(2, {"tools": [{"name": INFO_TOOL}, {"name": "relaydb_v1_record_mutate"}]}),
        ]) as exchange:
            with self.assertRaisesRegex(ProbeError, "exactly the operations:read catalogue"):
                probe(RESOURCE, ISSUER, TOKEN, opener=Mock())

        calls = exchange.call_args_list
        self.assertEqual(len(calls), 6)
        for call in calls:
            if call.args[1] != RESOURCE:
                self.assertNotIn("Authorization", call.kwargs.get("headers", {}))
        self.assertEqual(calls[-1].kwargs["message"]["method"], "tools/list")
        self.assertEqual(calls[-1].kwargs["headers"]["Authorization"], f"Bearer {TOKEN}")


if __name__ == "__main__":
    unittest.main()
