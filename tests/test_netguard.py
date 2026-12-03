"""The fetcher must never reach private, loopback, link-local or metadata addresses."""
import httpx
import pytest

from services.fetcher import netguard


@pytest.mark.parametrize("url", [
    "http://169.254.169.254/computeMetadata/v1/",   # cloud metadata server
    "http://metadata.google.internal/",              # its DNS name (resolves in GCP only)
    "http://127.0.0.1:8000/",
    "http://localhost/",
    "http://10.0.0.1/", "http://192.168.1.1/", "http://172.16.0.1/",
    "http://100.64.0.1/",                            # carrier-grade NAT
    "http://[::1]/", "http://[fe80::1]/", "http://[::ffff:127.0.0.1]/",
    "http://0.0.0.0/",
    "file:///etc/passwd", "ftp://example.com/",
])
def test_blocked(url):
    with pytest.raises((netguard.BlockedAddress, httpx.ConnectError)):
        netguard.check(url)


def test_public_allowed():
    netguard.check("https://en.wikipedia.org/wiki/Canberra")
    netguard.check("http://1.1.1.1/")


def test_redirect_to_private_is_blocked(monkeypatch):
    # A public page that redirects to the metadata server: the hook runs for every hop.
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "1.1.1.1":
            return httpx.Response(302, headers={"Location": "http://169.254.169.254/latest/"})
        return httpx.Response(200, text="secret")
    client = httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True,
                          event_hooks={"request": [netguard.request_hook]})
    with pytest.raises(netguard.BlockedAddress):
        client.get("http://1.1.1.1/")
