"""Who a per-client limit counts: the visitor behind trusted proxies, never an address the visitor chose.

Addresses come from the documentation ranges (RFC 5737 and RFC 3849).
"""
import asyncio
import logging
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient
from starlette.requests import Request

from app.core.config import load_settings
from app.errors import ErrorCode, api_error

TRUSTED = "172.16.0.0/12,127.0.0.1/32,::1/128"
NGINX = "172.18.0.5"
GATEWAY = "172.18.0.1"
VISITOR = "203.0.113.7"


def settings_with(monkeypatch, cidrs: str):
    monkeypatch.setenv("TRUSTED_PROXY_CIDRS", cidrs)
    return load_settings()


@pytest.fixture
def counted(monkeypatch):
    """The address a request is counted under, given its socket peer and X-Forwarded-For headers."""
    from app.services import client_address

    def resolve(peer: str | None, *forwarded: str, cidrs: str = TRUSTED) -> str:
        monkeypatch.setattr(client_address, "settings", settings_with(monkeypatch, cidrs))
        return client_address.client_limit_key(Request({
            "type": "http",
            "client": (peer, 40000) if peer else None,
            "headers": [(b"x-forwarded-for", value.encode("latin-1")) for value in forwarded],
        }))

    return resolve


def test_the_visitor_is_counted_behind_the_tunnel_and_nginx(counted):
    assert counted(NGINX, f"{VISITOR}, {GATEWAY}") == VISITOR


@pytest.mark.parametrize("forged", ["198.51.100.1", "127.0.0.1", "172.18.0.9", "not-an-address", "", "198.51.100.1, ::1"])
def test_a_forged_left_hand_entry_never_wins(counted, forged):
    assert counted(NGINX, f"{forged}, {VISITOR}, {GATEWAY}") == VISITOR


def test_repeated_headers_are_read_as_one_list(counted):
    assert counted(NGINX, "198.51.100.1", f"{VISITOR}, {GATEWAY}") == VISITOR


@pytest.mark.parametrize("peer", ["198.51.100.20", "10.0.0.8"])
def test_an_untrusted_peer_cannot_name_another_client(counted, peer):
    assert counted(peer, f"{VISITOR}, {GATEWAY}") == peer


@pytest.mark.parametrize("forwarded", [
    (), ("",), (GATEWAY,), (f"127.0.0.1, {GATEWAY}",),
    (f"{VISITOR}, garbage",), (f"{VISITOR}, garbage, {GATEWAY}",), (f"{VISITOR}:443, {GATEWAY}",),
])
def test_a_missing_or_malformed_header_counts_the_socket_peer(counted, forwarded):
    assert counted(NGINX, *forwarded) == NGINX


def test_ipv6_clients_are_grouped_by_64(counted):
    first = counted(NGINX, f"2001:db8:1:2::1, {GATEWAY}")
    same = counted(NGINX, f"2001:db8:1:2:ffff:ffff:ffff:ffff, {GATEWAY}")
    other = counted(NGINX, f"2001:db8:1:3::1, {GATEWAY}")

    assert first == same == "2001:db8:1:2::/64"
    assert other == "2001:db8:1:3::/64"
    assert counted("2001:db8:9::1") == "2001:db8:9::/64"


def test_ipv4_mapped_addresses_count_as_ipv4(counted):
    assert counted(f"::ffff:{NGINX}", f"::ffff:{VISITOR}, ::ffff:{GATEWAY}") == VISITOR


def test_a_request_without_a_peer_is_still_counted(counted):
    assert counted(None, f"{VISITOR}, {GATEWAY}") == "unknown"
    assert counted("testclient", VISITOR) == "testclient"


@pytest.mark.parametrize("cidrs", ["172.16.0.0/12,172.16.0.0/33", "172.16.0.0/12,nginx", "172.16.5.4/12"])
def test_an_invalid_network_trusts_nobody(counted, monkeypatch, cidrs):
    configured = settings_with(monkeypatch, cidrs)

    assert configured.trusted_proxy_cidrs == ()
    assert configured.trusted_proxy_configuration_error == "trusted_proxy_configuration_invalid"
    assert counted(NGINX, f"{VISITOR}, {GATEWAY}", cidrs=cidrs) == NGINX


def test_an_unset_list_trusts_nobody_without_an_error(counted, monkeypatch):
    assert settings_with(monkeypatch, "").trusted_proxy_configuration_error is None
    assert counted(NGINX, f"{VISITOR}, {GATEWAY}", cidrs="") == NGINX


def test_startup_names_an_invalid_setting(monkeypatch, caplog):
    import app.main as main

    monkeypatch.setattr(main, "settings", settings_with(monkeypatch, "172.16.0.0/99"))
    for name in ("open_db_pool", "close_db_pool", "reclassify_review_noise"):
        monkeypatch.setattr(main, name, lambda: None)

    async def start_and_stop():
        async with main.lifespan(main.app):
            pass

    with caplog.at_level(logging.WARNING, logger="api"):
        asyncio.run(start_and_stop())

    assert "TRUSTED_PROXY_CIDRS" in caplog.text


@pytest.mark.parametrize(("path", "body", "refused"), [
    ("/api/auth/login", {"password": "wrong-password"}, 401),
    ("/api/auth/register", {"password": "valid-password", "invite_code": "invalid"}, 400),
])
def test_one_visitor_does_not_exhaust_anothers_limit(monkeypatch, path, body, refused):
    import app.routers.auth as auth_router
    from app.core.rate_limit import RateLimiter
    from app.main import app
    from app.services import client_address

    monkeypatch.setattr(client_address, "settings", settings_with(monkeypatch, TRUSTED))
    monkeypatch.setattr(auth_router, "rate_limiter", RateLimiter(redis_url=None, key_prefix="test"))
    monkeypatch.setattr(auth_router, "settings", replace(auth_router.settings, login_rate_limit=2, register_rate_limit=2))
    failure = ErrorCode.INVALID_CREDENTIALS if refused == 401 else ErrorCode.INVALID_INVITE_CODE

    def refuse(*_args, **_fields):
        raise api_error(refused, failure)

    monkeypatch.setattr(auth_router, "authenticate_user", refuse)
    monkeypatch.setattr(auth_router, "register_user", refuse)
    nginx = TestClient(app, base_url="https://testserver", client=(NGINX, 40000))

    def attempt(number: int, visitor: str, forged: str = "") -> int:
        # A new username each time, so only the per-client limit can answer 429.
        return nginx.post(path, json={"username": f"user-{number}", **body}, headers={
            "X-Forwarded-For": f"{forged}{visitor}, {GATEWAY}",
        }).status_code

    statuses = [attempt(number, VISITOR, forged=f"198.51.100.{number}, ") for number in range(3)]

    assert statuses == [refused, refused, 429]
    assert attempt(9, "203.0.113.8") == refused
