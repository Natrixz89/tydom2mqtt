import re

import pytest
from tydom.TydomClient import TydomClient

MAC = "001A25AABBCC"
PASSWORD = "secret"
LOCAL_HOST = "192.168.1.10"

# What a hub running firmware 03.27.x answers to the upgrade request. The
# realm is capitalised, and the fields are not in the order older firmwares
# used.
LOCAL_CHALLENGE = (
    'Digest realm="Protected Area", qop="auth", nonce="QUFBQUFB", opaque="QkJCQkJC"'
)


def _client(host=LOCAL_HOST):
    return TydomClient(
        mac=MAC,
        password=PASSWORD,
        polling_interval=300,
        thermostat_cool_mode_temp_default=26,
        thermostat_heat_mode_temp_default=16,
        host=host,
    )


def _field(header, name):
    match = re.search(rf'\b{name}="?([^",]+)"?', header)
    return match.group(1) if match else None


def test_parse_digest_challenge_reads_fields_by_name():
    chal = TydomClient.parse_digest_challenge(LOCAL_CHALLENGE)

    assert chal == {
        "realm": "Protected Area",
        "qop": "auth",
        "nonce": "QUFBQUFB",
        "opaque": "QkJCQkJC",
    }


def test_parse_digest_challenge_survives_reordered_fields():
    reordered = (
        'Digest nonce="QUFBQUFB", opaque="QkJCQkJC", realm="Protected Area", qop="auth"'
    )

    assert TydomClient.parse_digest_challenge(
        reordered
    ) == TydomClient.parse_digest_challenge(LOCAL_CHALLENGE)


def test_parse_digest_challenge_accepts_unquoted_values():
    chal = TydomClient.parse_digest_challenge(
        'Digest realm="Protected Area", qop=auth, nonce=QUFBQUFB, algorithm=MD5'
    )

    assert chal["qop"] == "auth"
    assert chal["nonce"] == "QUFBQUFB"
    assert chal["algorithm"] == "MD5"


# The realm is hashed into HA1, so taking it from the hub instead of guessing
# it is the whole point: this is the regression that broke every local
# connection when the firmware renamed "protected area" to "Protected Area".
def test_build_digest_headers_uses_the_realm_sent_by_the_hub():
    header = _client().build_digest_headers(LOCAL_CHALLENGE)

    assert _field(header, "realm") == "Protected Area"
    assert _field(header, "nonce") == "QUFBQUFB"
    assert _field(header, "opaque") == "QkJCQkJC"
    assert _field(header, "username") == MAC
    assert _field(header, "uri") == f"/mediation/client?mac={MAC}&appli=1"
    assert _field(header, "nc") == "00000001"


def test_build_digest_headers_answers_differently_per_realm():
    other_realm = LOCAL_CHALLENGE.replace("Protected Area", "protected area")

    assert _field(
        _client().build_digest_headers(LOCAL_CHALLENGE), "response"
    ) != _field(_client().build_digest_headers(other_realm), "response")


@pytest.mark.parametrize(
    "host,expected_realm",
    [(LOCAL_HOST, "protected area"), ("mediation.tydom.com", "ServiceMedia")],
)
def test_build_digest_headers_falls_back_when_the_hub_sends_no_realm(
    host, expected_realm
):
    header = _client(host).build_digest_headers('Digest nonce="QUFBQUFB"')

    assert _field(header, "realm") == expected_realm


def test_build_digest_headers_rejects_a_challenge_without_a_nonce():
    with pytest.raises(ValueError):
        _client().build_digest_headers('Digest realm="Protected Area", qop="auth"')


# Everything in the challenge comes from the hub, including the algorithm.
# An unknown one must be reported, not turned into an empty header.
def test_build_digest_headers_rejects_an_unknown_algorithm():
    with pytest.raises(ValueError, match="algorithm"):
        _client().build_digest_headers(
            'Digest realm="Protected Area", nonce="QUFBQUFB", algorithm=SHA-3'
        )


# A local hub closes an idle websocket after 60 s; a remote one does not.
def test_keepalive_is_enabled_for_local_connections_only():
    assert _client().keepalive_interval == 30
    assert _client("mediation.tydom.com").keepalive_interval is None


# /devices/cmeta is re-parsed on every reconnect and periodic config refresh:
# the poll list must not accumulate duplicates.
def test_add_poll_device_url_skips_duplicates():
    client = _client()
    index_url = "/devices/1/endpoints/1/cdata?name=energyIndex&dest=ELEC&reset=false"
    instant_url = "/devices/1/endpoints/1/cdata?name=energyInstant&unit=AMPERE"
    client.add_poll_device_url(index_url)
    client.add_poll_device_url(index_url)
    client.add_poll_device_url(instant_url)
    assert client.poll_device_urls == [index_url, instant_url]


def _expected_response(realm, password, header):
    import hashlib
    from requests.utils import parse_dict_header

    d = parse_dict_header(header.split(" ", 1)[1])
    md5 = lambda s: hashlib.md5(s.encode()).hexdigest()  # noqa: E731
    ha1 = md5(f"{d['username']}:{realm}:{password}")
    ha2 = md5(f"GET:{d['uri']}")
    return d, md5(f"{ha1}:{d['nonce']}:{d['nc']}:{d['cnonce']}:{d['qop']}:{ha2}")


def test_build_digest_headers_uses_realm_and_opaque_from_challenge():
    client = TydomClient(
        mac="001A25000000",
        password="secret",
        polling_interval=300,
        thermostat_cool_mode_temp_default=26,
        thermostat_heat_mode_temp_default=16,
        host="192.168.1.10",
    )
    header = client.build_digest_headers(
        'Digest realm="Protected Area", qop="auth", nonce="abc", opaque="xyz"'
    )
    d, expected = _expected_response("Protected Area", "secret", header)
    assert d["realm"] == "Protected Area"
    assert d["opaque"] == "xyz"
    assert d["nonce"] == "abc"
    assert d["response"] == expected
