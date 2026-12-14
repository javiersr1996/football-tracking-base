# New in ftbase (no tracklab origin): the GITHUB_TOKEN fallback of ingest.
"""GITHUB_TOKEN is a convenience: a GitHub host that rejects it gets one retry without it.

httpx.MockTransport, no network.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import httpx
import pytest

from ftbase.ingest.fetch import download_verified, make_client
from ftbase.ingest.manifest import FileEntry

BODY = b"public open data\n"
ENTRY = FileEntry(
    "data/x.json", len(BODY), hashlib.sha256(BODY).hexdigest(), False, "matches", None
)
RAW = "https://raw.githubusercontent.com/owner/repo/abc/data/x.json"


class Server:
    """``rejected`` status when the Authorization header is present, ``without`` when not."""

    def __init__(self, rejected: int, without: int = 200) -> None:
        self.rejected = rejected
        self.without = without
        self.seen: list[tuple[str, bool]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        has_token = "Authorization" in request.headers
        self.seen.append((request.url.host, has_token))
        status = self.rejected if has_token else self.without
        return httpx.Response(status, content=BODY if status == 200 else b"nope")


def fetch(server: Server | httpx.MockTransport, dest: Path, url: str = RAW) -> None:
    transport = server if isinstance(server, httpx.MockTransport) else httpx.MockTransport(server)
    with make_client(transport) as client:
        download_verified(client, url, dest, ENTRY)


@pytest.fixture
def token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_TOKEN", "secret-token")


@pytest.mark.parametrize("status", [401, 403, 404])
def test_rejected_token_is_retried_once_without_it_and_warns(
    token: None, status: int, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = Server(rejected=status)
    dest = tmp_path / "x.json"
    fetch(server, dest)
    assert dest.read_bytes() == BODY
    assert server.seen == [
        ("raw.githubusercontent.com", True),
        ("raw.githubusercontent.com", False),
    ]
    err = capsys.readouterr().err
    assert err.count("\n") == 1
    assert "GITHUB_TOKEN was rejected" in err
    assert "secret-token" not in err


def test_no_token_means_one_request_and_no_retry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    server = Server(rejected=404, without=404)
    with pytest.raises(httpx.HTTPStatusError):
        fetch(server, tmp_path / "x.json")
    assert server.seen == [("raw.githubusercontent.com", False)]
    assert capsys.readouterr().err == ""


def test_404_with_and_without_the_token_still_fails(
    token: None, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = Server(rejected=404, without=404)
    dest = tmp_path / "x.json"
    with pytest.raises(httpx.HTTPStatusError) as info:
        fetch(server, dest)
    assert info.value.response.status_code == 404
    assert len(server.seen) == 2
    assert not dest.exists()
    assert not dest.with_name("x.json.part").exists()


def test_server_error_with_the_token_is_not_retried(token: None, tmp_path: Path) -> None:
    server = Server(rejected=500, without=200)
    with pytest.raises(httpx.HTTPStatusError):
        fetch(server, tmp_path / "x.json")
    assert len(server.seen) == 1


def test_token_never_reaches_a_non_github_host(token: None, tmp_path: Path) -> None:
    server = Server(rejected=200)
    fetch(server, tmp_path / "direct.json", url="https://example.org/data/x.json")
    assert server.seen == [("example.org", False)]


def test_token_is_dropped_on_a_redirect_to_a_non_github_host(token: None, tmp_path: Path) -> None:
    server = Server(rejected=200)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "raw.githubusercontent.com":
            assert "Authorization" in request.headers
            return httpx.Response(302, headers={"Location": "https://cdn.example.org/x.json"})
        return server(request)

    fetch(httpx.MockTransport(handler), tmp_path / "x.json")
    assert server.seen == [("cdn.example.org", False)]


def test_the_warning_appears_once_per_client_and_every_download_succeeds(
    token: None, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = Server(rejected=404)
    with make_client(httpx.MockTransport(server)) as client:
        for n in range(3):
            download_verified(client, RAW, tmp_path / f"x{n}.json", ENTRY)
    assert all((tmp_path / f"x{n}.json").read_bytes() == BODY for n in range(3))
    assert len(server.seen) == 6  # each download still tries the token, then goes without
    err = capsys.readouterr().err
    assert err.count("GITHUB_TOKEN was rejected") == 1
