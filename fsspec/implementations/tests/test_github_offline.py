"""Run the public GitHub filesystem entry points against a local API fixture."""

import base64
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.parse import parse_qs, urlsplit

import pytest

import fsspec

requests = pytest.importorskip("requests")

PREFIX = "/repos/example/fixture"
FILES = {
    "small.csv": b"species,island\nfixture,local\n",
    "empty": b"",
    "large.csv": b"network,1,1,2,2,3,3,\n" * 55000,
    "lfs.txt": b"SAMPLE_ID\tmutations\nfixture\tvariant\n",
}
POINTER = (
    b"version https://git-lfs.github.com/spec/v1\noid sha256:"
    + b"0" * 64
    + f"\nsize {len(FILES['lfs.txt'])}\n".encode()
)
DOWNLOADS = {"large.csv", "lfs.txt"}


@pytest.fixture
def github_api(monkeypatch):
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, data, status=200, headers=None):
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            for key, value in (headers or {}).items():
                self.send_header(key, value)
            self.end_headers()
            if self.command != "HEAD":
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    # Streaming clients may close before reading the full body.
                    pass

        def reply_json(self, data, status=200, headers=None):
            self.reply(json.dumps(data).encode(), status, headers)

        def do_GET(self):
            url = urlsplit(self.path)
            calls.append((self.command, url.path))
            if url.path == PREFIX:
                return self.reply_json({"default_branch": "main"})
            if url.path == PREFIX + "/git/trees/main":
                return self.reply_json(
                    {
                        "tree": [
                            {
                                "path": name,
                                "type": "blob",
                                "mode": "100644",
                                "sha": str(i),
                                "size": len(data),
                            }
                            for i, (name, data) in enumerate(FILES.items())
                        ]
                    }
                )
            name = url.path.rsplit("/", 1)[-1]
            if url.path.startswith(PREFIX + "/contents/"):
                if parse_qs(url.query) != {"ref": ["main"]}:
                    return self.reply_json({"message": "Unexpected ref"}, 400)
                if name in {"over-quota", "forbidden"}:
                    exhausted = name == "over-quota"
                    return self.reply_json(
                        {
                            "message": "API rate limit exceeded"
                            if exhausted
                            else "Forbidden"
                        },
                        403,
                        {"X-RateLimit-Remaining": "0" if exhausted else "50"},
                    )
                if name not in FILES:
                    return self.reply_json({"message": "Not found"}, 404)
                data = POINTER if name == "lfs.txt" else FILES[name]
                inline = name != "large.csv"
                return self.reply_json(
                    {
                        "sha": "fixture",
                        "size": len(data),
                        "encoding": "base64" if inline else "none",
                        "content": base64.b64encode(data).decode() if inline else "",
                        "download_url": f"{origin}/download/{name}",
                    }
                )
            if url.path.startswith("/download/"):
                return self.reply(FILES[name])
            return self.reply_json({"message": "Unexpected URL"}, 500)

        do_HEAD = do_GET

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        origin = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        request = requests.Session.request

        def local_request(self, method, url, **kwargs):
            parsed = urlsplit(url)
            assert parsed.hostname == "api.github.com"
            assert parsed.path.startswith(PREFIX)
            local_url = origin + parsed.path
            if parsed.query:
                local_url += f"?{parsed.query}"
            kwargs["timeout"] = 2
            kwargs["proxies"] = {"http": "", "https": "", "all": ""}
            return request(self, method, local_url, **kwargs)

        monkeypatch.setattr(requests.Session, "request", local_request)
        thread.start()
        try:
            yield calls
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("name", list(FILES))
def test_github_open(name, github_api):
    if name in DOWNLOADS:
        pytest.importorskip("aiohttp")
    with fsspec.open(
        f"github://example:fixture@main/{name}", block_size=0, skip_instance_cache=True
    ) as handle:
        assert handle.read(19) == FILES[name][:19]
        if name not in DOWNLOADS:
            assert handle.read() == FILES[name][19:]
    assert ("GET", f"{PREFIX}/contents/{name}") in github_api
    assert (("GET", f"/download/{name}") in github_api) == (name in DOWNLOADS)


def make_filesystem(**kwargs):
    return fsspec.filesystem(
        "github", org="example", repo="fixture", skip_instance_cache=True, **kwargs
    )


def test_github_cat_list(github_api):
    fs = make_filesystem()
    assert set(fs.ls("")) == set(FILES)
    assert fs.cat(["small.csv", "empty"]) == {
        "small.csv": FILES["small.csv"],
        "empty": b"",
    }
    assert ("GET", PREFIX) in github_api


def test_github_not_found(github_api):
    with pytest.raises(FileNotFoundError, match="missing"):
        make_filesystem().open("missing", "rb")


@pytest.mark.parametrize("name, remaining", [("over-quota", "0"), ("forbidden", "50")])
def test_github_403_unchanged(github_api, name, remaining):
    with pytest.raises(requests.HTTPError) as err:
        make_filesystem().open(name, "rb")
    assert err.value.response.status_code == 403
    assert err.value.response.headers["X-RateLimit-Remaining"] == remaining


def test_github_remove_validation(github_api):
    with pytest.raises(ValueError, match="Authentication required"):
        make_filesystem().rm("small.csv")
    with pytest.raises(FileNotFoundError):
        make_filesystem(username="fixture", token="not-a-key").rm("/missing")
    assert all(method != "DELETE" for method, _ in github_api)
