import asyncio
import gzip
import io
import json
import os
import pickle
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import pytest

import fsspec.asyn
import fsspec.utils
from fsspec.implementations.http import (
    _RETRYABLE_STATUSES,
    HTTPStreamFile,
)
from fsspec.tests.conftest import (  # noqa: F401
    HTTPTestHandler,
    data,
    reset_faults,
    reset_files,
    server,
    win,
)


@pytest.fixture
def encoded_range_server(request):
    content = getattr(request, "param", bytes(range(256)) * 32)
    encoded = gzip.compress(content, mtime=0)
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def respond(self, head=False):
            encoding = self.headers.get("Accept-Encoding", "")
            compress = "gzip" in encoding or not encoding
            representation = encoded if compress else content
            total = len(representation)
            headers = {"Accept-Ranges": "bytes", "Vary": "Accept-Encoding"}
            if compress:
                headers["Content-Encoding"] = "gzip"
            requests.append((self.command, dict(self.headers)))
            status = 200
            if not head and "Range" in self.headers:
                start, end = self.headers["Range"].removeprefix("bytes=").split("-")
                start = int(start)
                end = min(int(end), total - 1)
                if start >= total:
                    status = 416
                    headers["Content-Range"] = f"bytes */{total}"
                    representation = b""
                else:
                    status = 206
                    headers["Content-Range"] = f"bytes {start}-{end}/{total}"
                    representation = representation[start : end + 1]
            headers["Content-Length"] = str(len(representation))
            self.send_response(status)
            for key, value in headers.items():
                self.send_header(key, value)
            self.end_headers()
            if not head:
                self.wfile.write(representation)

        def do_HEAD(self):
            if "head_unavailable" in self.headers:
                requests.append((self.command, dict(self.headers)))
                self.send_response(405)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.respond(head=True)

        def do_GET(self):
            self.respond()

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as httpd:
        thread = threading.Thread(target=httpd.serve_forever)
        thread.start()
        try:
            yield SimpleNamespace(
                url=f"http://127.0.0.1:{httpd.server_port}/data",
                content=content,
                encoded=encoded,
                requests=requests,
            )
        finally:
            httpd.shutdown()
            thread.join(timeout=5)
            assert not thread.is_alive()


@pytest.mark.parametrize("start", [0, 4096])
@pytest.mark.parametrize("metadata_method", ["HEAD", "GET"])
def test_range_uses_identity_representation(
    encoded_range_server, start, metadata_method
):
    server = encoded_range_server
    headers = {"X-Test": "preserved"}
    if metadata_method == "GET":
        headers["head_unavailable"] = "true"
    original = headers.copy()
    fs = fsspec.filesystem("http", headers=headers)
    with fs.open(server.url, block_size=16, cache_type="none") as f:
        assert f.size == len(server.content)
        f.seek(start)
        assert f.read(5) == server.content[start : start + 5]
    assert headers == original
    assert all(h["X-Test"] == "preserved" for _, h in server.requests)
    metadata = [(m, h) for m, h in server.requests if "Range" not in h]
    assert [m for m, _ in metadata] == (
        ["HEAD"] if metadata_method == "HEAD" else ["HEAD", "GET"]
    )
    assert all(h["Accept-Encoding"] == "identity" for _, h in metadata)


@pytest.mark.parametrize(
    "encoded_range_server",
    [
        b'def main():\n    print("Hallo, R\xc3\xa4uber Hotzenplotz.")  # noqa: T201\n'
        b"    return 42\n"
    ],
    indirect=True,
)
def test_small_file_read_all_with_encoding(encoded_range_server):
    server = encoded_range_server
    assert len(server.encoded) > len(server.content)
    fs = fsspec.filesystem("http")
    with fs.open(server.url) as f:
        assert f.size == len(server.content)
        assert f.size < f.blocksize
        assert f.read() == server.content
    assert server.requests[-1][1]["Range"] == f"bytes=0-{len(server.content) - 1}"


@pytest.mark.parametrize(
    "header_name", ["Accept-Encoding", "accept-encoding", "aCcEpT-EnCoDiNg"]
)
@pytest.mark.parametrize("location", ["request", "session", "request_over_session"])
def test_range_preserves_explicit_encoding(encoded_range_server, header_name, location):
    server = encoded_range_server
    headers = {header_name: "gzip", "X-Test": "preserved"}
    original = headers.copy()
    options = {"client_kwargs": {"auto_decompress": False}}
    if location != "session":
        options["headers"] = headers
        if location == "request_over_session":
            options["client_kwargs"]["headers"] = {"Accept-Encoding": "identity"}
    else:
        options["client_kwargs"]["headers"] = headers
    fs = fsspec.filesystem("http", **options)
    with fs.open(
        server.url, size=len(server.encoded), block_size=16, cache_type="none"
    ) as f:
        assert f.read(5) == server.encoded[:5]
        f.seek(100)
        assert f.read(5) == server.encoded[100:105]
    assert headers == original
    assert all(h["X-Test"] == "preserved" for _, h in server.requests)


@pytest.mark.parametrize("block_size", [0, 16])
def test_full_read_preserves_compression(encoded_range_server, block_size):
    server = encoded_range_server
    fs = fsspec.filesystem("http")
    with fs.open(server.url, block_size=block_size) as f:
        assert f.read() == server.content
    get_headers = [h for method, h in server.requests if method == "GET"]
    assert len(get_headers) == 1
    assert "gzip" in get_headers[0]["Accept-Encoding"]


def test_list(server):
    h = fsspec.filesystem("http")
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]


@pytest.mark.parametrize("same_scheme", [True, False])
@pytest.mark.parametrize("simple_links", [True, False])
@pytest.mark.parametrize("detail", [True, False])
def test_list_same_scheme(
    server, reset_files, reset_faults, same_scheme, simple_links, detail
):
    url = server.address + "/same-scheme"
    same = url + "/same.txt"
    other = url.replace("http://", "https://", 1) + "/other.txt"
    links = [same, other, "/same-scheme/absolute.txt", "relative.txt"]
    links.append("http://example.invalid/same-scheme/unrelated.txt")
    HTTPTestHandler.dynamic_files["/same-scheme"] = "".join(
        f'<a href="{link}">file</a>' for link in links
    ).encode()
    h = fsspec.filesystem(
        "http",
        same_scheme=same_scheme,
        simple_links=simple_links,
        skip_instance_cache=True,
    )
    try:
        result = h.ls(url, detail=detail)
        expected = [same, url + "/absolute.txt", url + "/relative.txt"]
        if not same_scheme:
            expected.append(other)
        names = [entry["name"] for entry in result] if detail else result
        assert sorted(names) == sorted(expected)
        assert HTTPTestHandler.get_counts["/same-scheme"] == 1
    finally:
        if h._session is not None:
            h.close_session(h.loop, h._session)


def test_list_pathological_listing(server, reset_files):
    # a long whitespace run inside an anchor used to make the link regex
    # backtrack cubically, so listing this page took about a minute
    from fsspec.tests.conftest import HTTPTestHandler

    body = b"<a" + b" " * 1500 + b'x><a href="/slow/file">file</a>'
    HTTPTestHandler.dynamic_files["/slow"] = body
    h = fsspec.filesystem("http", skip_instance_cache=True)
    start = time.monotonic()
    out = h.ls(server.address + "/slow", detail=False)
    assert time.monotonic() - start < 10
    assert out == [server.address + "/slow/file"]


def test_list_invalid_args(server):
    with pytest.raises(TypeError):
        h = fsspec.filesystem("http", use_foobar=True)
        h.glob(server.address + "/index/*")


@pytest.mark.parametrize("retry_without_slash", [False, True])
def test_list_request_options(server, monkeypatch, retry_without_slash):
    from fsspec.tests.conftest import HTTPTestHandler

    received = []
    original_handler = HTTPTestHandler.do_GET

    def respond(handler):
        if handler.path not in ("/options", "/options/"):
            return original_handler(handler)
        received.append((handler.path, handler.headers.get("X-Listing")))
        body = (
            b"" if handler.path.endswith("/") else b'<a href="/options/file">file</a>'
        )
        handler._respond(data=body)

    monkeypatch.setattr(HTTPTestHandler, "do_GET", respond)
    h = fsspec.filesystem(
        "http",
        headers={"X-Listing": "default"},
        allow_redirects=True,
        skip_instance_cache=True,
    )
    session = fsspec.asyn.sync(h.loop, h.set_session)
    redirects = []
    original_get = session.get

    def get(*args, **kwargs):
        redirects.append(kwargs.get("allow_redirects"))
        return original_get(*args, **kwargs)

    monkeypatch.setattr(session, "get", get)
    suffix = "/" if retry_without_slash else ""
    url = server.address + "/options" + suffix
    paths = ["/options/", "/options"] if retry_without_slash else ["/options"]
    try:
        assert h.ls(
            url, detail=False, headers={"X-Listing": "call"}, allow_redirects=False
        ) == [server.address + "/options/file"]
        assert received == [(path, "call") for path in paths]
        assert redirects == [False] * len(paths)
        received.clear()
        redirects.clear()
        assert h.ls(url, detail=False) == [server.address + "/options/file"]
        assert received == [(path, "default") for path in paths]
        assert redirects == [True] * len(paths)
        assert h.kwargs == {
            "headers": {"X-Listing": "default"},
            "allow_redirects": True,
        }
    finally:
        h.close_session(h.loop, session)


def test_list_cache(server):
    h = fsspec.filesystem("http", use_listings_cache=True)
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]


@pytest.mark.parametrize("first_detail", [True, False])
def test_list_cache_detail_shape_is_independent_of_the_first_caller(
    server, first_detail
):
    """The cached listing must not depend on which shape the first caller asked for.

    ``info``, ``find``, ``glob`` and ``walk`` all go through ``ls(detail=True)`` while
    ordinary user code calls ``ls(detail=False)`` on the same URL. Caching whichever shape
    arrived first meant the first caller decided the type handed to every later one, so a
    single ``ls(url, detail=False)`` left a list of strings where dicts were expected.
    """
    h = fsspec.filesystem("http", use_listings_cache=True)
    url = server.address + "/index/"

    first = h.ls(url, detail=first_detail)
    second = h.ls(url, detail=not first_detail)
    third = h.ls(url, detail=first_detail)

    # Whichever order the two shapes arrive in, each call gets what it asked for.
    shape = {True: dict, False: str}
    assert all(type(x) is shape[first_detail] for x in first)
    assert all(type(x) is shape[not first_detail] for x in second)
    assert all(type(x) is shape[first_detail] for x in third)

    # The projected names must be the ones the detailed listing carries.
    detailed = h.ls(url, detail=True)
    assert h.ls(url, detail=False) == sorted(d["name"] for d in detailed)


def test_list_cache_detail_false_does_not_poison_the_detailed_consumers(server):
    """info/find/glob read the cached entry as dicts and must keep working."""
    h = fsspec.filesystem("http", use_listings_cache=True)
    url = server.address + "/index/"

    h.ls(url, detail=False)

    assert h.ls(url) == h.ls(url, detail=True)
    assert h.glob(url + "*") == [server.realfile]
    assert h.find(url) == [server.realfile]
    assert h.info(server.realfile)["type"] == "file"


def test_list_cache_with_expiry_time_cached(server):
    h = fsspec.filesystem("http", use_listings_cache=True, listings_expiry_time=30)

    # First, the directory cache is not initialized.
    assert not h.dircache

    # By querying the filesystem with "use_listings_cache=True",
    # the cache will automatically get populated.
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]

    # Verify cache content.
    assert len(h.dircache) == 1

    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]


def test_list_cache_with_expiry_time_purged(server):
    h = fsspec.filesystem("http", use_listings_cache=True, listings_expiry_time=0.3)

    # First, the directory cache is not initialized.
    assert not h.dircache

    # By querying the filesystem with "use_listings_cache=True",
    # the cache will automatically get populated.
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]
    assert len(h.dircache) == 1

    # Verify cache content.
    assert server.address + "/index/" in h.dircache
    assert len(h.dircache.get(server.address + "/index/")) == 1

    # Wait beyond the TTL / cache expiry time.
    time.sleep(0.31)

    # Verify that the cache item should have been purged.
    cached_items = h.dircache.get(server.address + "/index/")
    assert cached_items is None

    # Verify that after clearing the item from the cache,
    # it can get populated again.
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]
    cached_items = h.dircache.get(server.address + "/index/")
    assert len(cached_items) == 1


def test_list_cache_reuse(server):
    h = fsspec.filesystem("http", use_listings_cache=True, listings_expiry_time=5)

    # First, the directory cache is not initialized.
    assert not h.dircache

    # By querying the filesystem with "use_listings_cache=True",
    # the cache will automatically get populated.
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]

    # Verify cache content.
    assert len(h.dircache) == 1

    # Verify another instance without caching enabled does not have cache content.
    h = fsspec.filesystem("http", use_listings_cache=False)
    assert not h.dircache

    # Verify that yet another new instance, with caching enabled,
    # will see the same cache content again.
    h = fsspec.filesystem("http", use_listings_cache=True, listings_expiry_time=5)
    assert len(h.dircache) == 1

    # However, yet another instance with a different expiry time will also not have
    # any valid cache content.
    h = fsspec.filesystem("http", use_listings_cache=True, listings_expiry_time=666)
    assert len(h.dircache) == 0


def test_ls_raises_filenotfound(server):
    h = fsspec.filesystem("http")

    with pytest.raises(FileNotFoundError):
        h.ls(server.address + "/not-a-key")


def test_list_cache_with_max_paths(server):
    h = fsspec.filesystem("http", use_listings_cache=True, max_paths=5)
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]


def test_list_cache_with_skip_instance_cache(server):
    h = fsspec.filesystem("http", use_listings_cache=True, skip_instance_cache=True)
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]


def test_glob_return_subfolders(server):
    h = fsspec.filesystem("http")
    out = h.glob(server.address + "/simple/*")
    assert set(out) == {
        server.address + "/simple/dir/",
        server.address + "/simple/file",
    }


def test_isdir(server):
    h = fsspec.filesystem("http", headers={"give_mimetype": "true"})
    assert h.isdir(server.address + "/index/")
    assert not h.isdir(server.realfile)
    assert not h.isdir(server.address + "doesnotevenexist")

    h = fsspec.filesystem("http")
    assert h.isdir(server.address + "/index/")
    assert not h.isdir(server.realfile)
    assert not h.isdir(server.address + "doesnotevenexist")


def test_policy_arg(server):
    h = fsspec.filesystem("http", size_policy="get")
    out = h.glob(server.address + "/index/*")
    assert out == [server.realfile]


def test_exists(server):
    h = fsspec.filesystem("http")
    assert not h.exists(server.address + "/notafile")
    with pytest.raises(FileNotFoundError):
        h.cat(server.address + "/notafile")


def test_exists_strict(server):
    h = fsspec.filesystem("http")
    assert not h.exists(server.address + "/notafile", strict=True)
    with pytest.raises(aiohttp.ClientResponseError) as e:
        h.exists(server.address + "/unauthorized", strict=True)
    assert e.value.status == 401


@pytest.mark.parametrize("length", [None, -1])
def test_read(server, length):
    h = fsspec.filesystem("http")
    out = server.realfile
    with h.open(out, "rb") as f:
        assert f.read(length) == data
    with h.open(out, "rb", block_size=0) as f:
        assert f.read(length) == data
    with h.open(out, "rb") as f:
        assert f.read(100) + f.read(length) == data


@pytest.mark.parametrize("block_size", [0, 32, 2**20])
@pytest.mark.parametrize("position", [0, 10])
def test_read_none(server, block_size, position):
    h = fsspec.filesystem("http", headers={"head_ok": "true", "give_length": "true"})
    with h.open(server.realfile, block_size=block_size) as f:
        assert f.read(position) == data[:position]
        assert f.read(None) == data[position:]
        assert f.tell() == len(data)
        assert f.read(None) == b""


@pytest.mark.parametrize("filesystem_default", [False, True])
def test_reopen_with_known_parts(encoded_range_server, filesystem_default):
    content = encoded_range_server.content
    parts = {(0, 5): content[:5], (5, 10): content[5:10]}
    expected = parts.copy()
    options = {"cache_type": "parts", "cache_options": {"data": parts, "strict": True}}
    h = fsspec.filesystem(
        "http",
        **(options if filesystem_default else {}),
    )
    for _ in range(2):
        with h.open(
            encoded_range_server.url, **({} if filesystem_default else options)
        ) as f:
            assert f.read(5) == content[:5]
            f.seek(8)
            assert f.read(2) == content[8:10]
    assert parts == expected


def test_file_pickle(server):
    import pickle

    # via HTTPFile
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    out = server.realfile

    with fsspec.open(out, headers={"give_length": "true", "head_ok": "true"}) as f:
        pic = pickle.loads(pickle.dumps(f))
        assert pic.read() == data

    with h.open(out, "rb") as f:
        pic = pickle.dumps(f)
        assert f.read() == data
    with pickle.loads(pic) as f:
        assert f.read() == data

    # via HTTPStreamFile
    h = fsspec.filesystem("http")
    out = server.realfile
    with h.open(out, "rb") as f:
        out = pickle.dumps(f)
        assert f.read() == data
    with pickle.loads(out) as f:
        assert f.read() == data


def test_methods(server):
    h = fsspec.filesystem("http")
    url = server.realfile
    assert h.exists(url)
    assert h.cat(url) == data


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"give_length": "true"},
        {"give_length": "true", "head_ok": "true"},
        {"give_range": "true"},
        {"give_length": "true", "head_not_auth": "true"},
        {"give_range": "true", "head_not_auth": "true"},
        {"use_206": "true", "head_ok": "true", "head_give_length": "true"},
        {"use_206": "true", "give_length": "true"},
        {"use_206": "true", "give_range": "true"},
    ],
)
def test_random_access(server, headers):
    h = fsspec.filesystem("http", headers=headers)
    url = server.realfile
    with h.open(url, "rb") as f:
        if headers:
            assert f.size == len(data)
        assert f.read(5) == data[:5]

        if headers:
            f.seek(5, 1)
            assert f.read(5) == data[10:15]
        else:
            with pytest.raises(ValueError):
                f.seek(5, 1)
    assert f.closed


@pytest.mark.parametrize(
    "headers",
    [
        # HTTPFile seeks, response headers lack size, assumed no range support
        {"head_ok": "true", "head_give_length": "true"},
        # HTTPFile seeks, response is not a range
        {"ignore_range": "true", "give_length": "true"},
        {"ignore_range": "true", "give_range": "true"},
        # HTTPStreamFile does not seek (past 0)
        {"accept_range": "none", "head_ok": "true", "give_length": "true"},
    ],
)
def test_no_range_support(server, headers):
    h = fsspec.filesystem("http", headers=headers)
    url = server.realfile
    with h.open(url, "rb") as f:
        # Random access is not possible if the server doesn't respect Range
        with pytest.raises(ValueError):
            f.seek(5)
            f.read(10)

        # Reading from the beginning should still work
        f.seek(0)
        assert f.read(10) == data[:10]


def test_stream_seek(server):
    h = fsspec.filesystem("http")
    url = server.realfile
    with h.open(url, "rb", block_size=0) as f:
        assert isinstance(f, HTTPStreamFile)
        assert f.seek(0) == 0
        data1 = f.read(5)
        assert len(data1) == 5
        assert f.seek(5) == 5
        assert f.seek(0, 1) == 5
        data2 = f.read()
        assert data1 + data2 == data


def test_stream_buffered_reader_noop_seek(server):
    h = fsspec.filesystem("http")
    with io.BufferedReader(h.open(server.realfile, "rb", block_size=0)) as f:
        assert f.seek(0, 1) == 0
        assert f.read(5) == data[:5]
        assert f.seek(0, 1) == 5
        assert f.read() == data[5:]


def test_mapper_url(server):
    h = fsspec.filesystem("http")
    mapper = h.get_mapper(server.address + "/index/")
    assert mapper.root.startswith("http:")
    assert list(mapper)

    mapper2 = fsspec.get_mapper(server.address + "/index/")
    assert mapper2.root.startswith("http:")
    assert list(mapper) == list(mapper2)


def test_content_length_zero(server):
    h = fsspec.filesystem(
        "http", headers={"give_length": "true", "zero_length": "true"}
    )
    url = server.realfile

    with h.open(url, "rb") as f:
        assert f.read() == data


def test_content_encoding_gzip(server):
    h = fsspec.filesystem(
        "http", headers={"give_length": "true", "gzip_encoding": "true"}
    )
    url = server.realfile

    with h.open(url, "rb") as f:
        assert isinstance(f, HTTPStreamFile)
        assert f.size is None
        assert f.read() == data


@pytest.mark.parametrize("encoding", ["", "gzip"])
def test_file_info_content_range_with_encoding(encoding):
    from fsspec.implementations.http import _file_info

    class Response:
        headers = {"Content-Range": "bytes 0-4/5", "Content-Encoding": encoding}
        url = "https://example.com/data"

        def raise_for_status(self):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    class Session:
        async def head(self, *args, **kwargs):
            return Response()

    info = asyncio.run(_file_info("https://example.com/data", Session()))
    assert info.get("size") == (None if encoding else 5)


def test_download(server, tmpdir):
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    url = server.realfile
    fn = os.path.join(tmpdir, "afile")
    h.get(url, fn)
    assert open(fn, "rb").read() == data


def test_multi_download(server, tmpdir):
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    urla = server.realfile
    urlb = server.address + "/index/otherfile"
    fna = os.path.join(tmpdir, "afile")
    fnb = os.path.join(tmpdir, "bfile")
    h.get([urla, urlb], [fna, fnb])
    assert open(fna, "rb").read() == data
    assert open(fnb, "rb").read() == data


@pytest.mark.parametrize("path_type", [str, Path])
@pytest.mark.parametrize("parent", ["", "nested"])
def test_multi_download_relative_destinations(
    server, tmp_path, monkeypatch, path_type, parent
):
    monkeypatch.chdir(tmp_path)
    makedirs = os.makedirs

    def make_parent(path, **kwargs):
        assert os.fspath(path) not in ("", os.curdir)
        return makedirs(path, **kwargs)

    monkeypatch.setattr(os, "makedirs", make_parent)
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    destinations = [
        path_type(os.path.join(parent, name)) for name in ("afile", "bfile")
    ]

    h.get([server.realfile, server.address + "/index/otherfile"], destinations)

    assert all(Path(path).read_bytes() == data for path in destinations)


def test_ls(server):
    h = fsspec.filesystem("http")
    l = h.ls(server.address + "/data/20020401/", detail=False)
    nc = server.address + "/data/20020401/GRACEDADM_CLSM0125US_7D.A20020401.030.nc4"
    assert nc in l
    assert len(l) == 11
    assert all(u["type"] == "file" for u in h.ls(server.address + "/data/20020401/"))
    assert h.glob(server.address + "/data/20020401/*.nc4") == [nc]


def test_mcat(server):
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    urla = server.realfile
    urlb = server.address + "/index/otherfile"
    out = h.cat([urla, urlb])
    assert out == {urla: data, urlb: data}


def test_cat_file_range(server):
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    urla = server.realfile
    assert h.cat(urla, start=1, end=10) == data[1:10]
    assert h.cat(urla, start=1) == data[1:]

    assert h.cat(urla, start=-10) == data[-10:]
    assert h.cat(urla, start=-10, end=-2) == data[-10:-2]

    assert h.cat(urla, end=-10) == data[:-10]


@pytest.mark.parametrize(
    "headers",
    [
        {"ignore_range": "true", "give_length": "true"},
        {"ignore_range": "true", "give_range": "true"},
    ],
)
def test_cat_file_range_when_server_ignores_range(server, headers):
    """The body of a server that ignores ``Range`` is the whole file, not the
    window that was asked for, so the window is read out of it instead."""
    h = fsspec.filesystem("http", headers=headers)
    urla = server.realfile
    assert h.cat_file(urla, start=0, end=10) == data[:10]
    assert h.cat_file(urla, end=10) == data[:10]
    assert h.cat_file(urla, start=-10) == data[-10:]

    # a window that starts inside the file cannot be told apart from a response
    # that served more of the range than was asked for
    with pytest.raises(ValueError):
        h.cat_file(urla, start=1, end=10)


@pytest.mark.parametrize("start,end", [(None, 0), (0, 0), (1, 1), (-1, -1)])
def test_cat_file_empty_range_does_not_make_request(server, reset_faults, start, end):
    h = fsspec.filesystem("http", skip_instance_cache=True)

    assert h.cat_file(server.realfile, start=start, end=end) == b""
    assert HTTPTestHandler.get_counts.get("/index/realfile", 0) == 0


def test_cat_file_range_numpy(server):
    np = pytest.importorskip("numpy")
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    urla = server.realfile
    assert h.cat(urla, start=np.int8(1), end=np.int8(10)) == data[1:10]
    out = h.cat_ranges([urla, urla], starts=np.array([1, 5]), ends=np.array([10, 15]))
    assert out == [data[1:10], data[5:15]]


def test_mcat_cache(server):
    urla = server.realfile
    urlb = server.address + "/index/otherfile"
    fs = fsspec.filesystem("simplecache", target_protocol="http")
    assert fs.cat([urla, urlb]) == {urla: data, urlb: data}


def test_mcat_expand(server):
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    out = h.cat(server.address + "/index/*")
    assert out == {server.realfile: data}


def test_info(server):
    fs = fsspec.filesystem("http", headers={"give_etag": "true", "head_ok": "true"})
    info = fs.info(server.realfile)
    assert info["ETag"] == "xxx"

    fs = fsspec.filesystem("http", headers={"give_mimetype": "true"})
    info = fs.info(server.realfile)
    assert info["mimetype"] == "text/html"

    fs = fsspec.filesystem("http", headers={"redirect": "true"})
    info = fs.info(server.address + "/redirectme")
    assert info["url"] == server.realfile


def test_custom_headers_not_forwarded_across_origins(server):
    fs = fsspec.filesystem(
        "http", headers={"X-Api-Key": "secret", "Accept-Language": "en"}
    )

    same_origin_headers = json.loads(
        fs.cat_file(server.address + "/cross-origin-target")
    )
    assert same_origin_headers["x-api-key"] == "secret"

    redirected_headers = json.loads(
        fs.cat_file(server.address + "/redirect-cross-origin")
    )
    assert "x-api-key" not in redirected_headers
    assert redirected_headers["accept-language"] == "en"


def test_client_auth_not_forwarded_across_origins(server):
    auth = aiohttp.BasicAuth("user", "pass")
    fs = fsspec.filesystem("http", client_kwargs={"auth": auth})

    same_origin_headers = json.loads(
        fs.cat_file(server.address + "/cross-origin-target")
    )
    assert same_origin_headers["authorization"] == auth.encode()

    redirected_headers = json.loads(
        fs.cat_file(server.address + "/redirect-cross-origin")
    )
    assert "authorization" not in redirected_headers


def test_client_auth_yields_to_call_credentials(server):
    fs = fsspec.filesystem("http", client_kwargs={"auth": aiohttp.BasicAuth("u", "pw")})
    other = aiohttp.BasicAuth("other", "secret")

    call_headers = json.loads(
        fs.cat_file(server.address + "/cross-origin-target", auth=other)
    )
    assert call_headers["authorization"] == other.encode()

    url = server.address.replace(
        "http://", f"http://{other.login}:{other.password}@", 1
    )
    url_headers = json.loads(fs.cat_file(url + "/cross-origin-target"))
    assert url_headers["authorization"] == other.encode()


def test_client_auth_stays_scoped_to_base_url(server):
    # aiohttp only sends a session's auth to the base_url origin, so leave it
    # on the session rather than widening it to every requested origin
    auth = aiohttp.BasicAuth("user", "pass")
    other_origin = server.address.replace("127.0.0.1", "localhost", 1)
    fs = fsspec.filesystem(
        "http", client_kwargs={"base_url": server.address + "/", "auth": auth}
    )

    headers = json.loads(fs.cat_file(server.address + "/cross-origin-target"))
    assert headers["authorization"] == auth.encode()

    headers = json.loads(fs.cat_file(other_origin + "/cross-origin-target"))
    assert "authorization" not in headers

    headers = json.loads(fs.cat_file(server.address + "/redirect-cross-origin"))
    assert "authorization" not in headers


@pytest.mark.parametrize("method", ["POST", "PUT"])
def test_put_file(server, tmp_path, method, reset_files):
    src_file = tmp_path / "file_1"
    src_file.write_bytes(data)

    dwl_file = tmp_path / "down_1"

    fs = fsspec.filesystem("http", headers={"head_ok": "true", "give_length": "true"})
    with pytest.raises(FileNotFoundError):
        fs.info(server.address + "/hey")

    fs.put_file(src_file, server.address + "/hey", method=method)
    assert fs.info(server.address + "/hey")["size"] == len(data)

    fs.get_file(server.address + "/hey", dwl_file)
    assert dwl_file.read_bytes() == data

    src_file.write_bytes(b"xxx")
    with open(src_file, "rb") as stream:
        fs.put_file(stream, server.address + "/hey_2", method=method)
    assert fs.cat(server.address + "/hey_2") == b"xxx"

    fs.put_file(io.BytesIO(b"yyy"), server.address + "/hey_3", method=method)
    assert fs.cat(server.address + "/hey_3") == b"yyy"


async def get_aiohttp():
    from aiohttp import ClientSession

    return ClientSession()


async def get_proxy():
    class ProxyClient:
        pass

    return ProxyClient()


@pytest.mark.xfail(
    condition=sys.flags.optimize > 1, reason="no docstrings when optimised"
)
def test_docstring():
    h = fsspec.filesystem("http")
    # most methods have empty docstrings and draw from base class, but this one
    # is generated
    assert h.pipe.__doc__


def test_async_other_thread(server):
    import threading

    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:  # Python 3.14+ codepath
        loop = asyncio.new_event_loop()

    th = threading.Thread(target=loop.run_forever)

    th.daemon = True
    th.start()
    fs = fsspec.filesystem("http", asynchronous=True, loop=loop)
    asyncio.run_coroutine_threadsafe(fs.set_session(), loop=loop).result()
    url = server.realfile
    cor = fs._cat([url])
    fut = asyncio.run_coroutine_threadsafe(cor, loop=loop)
    assert fut.result() == {url: data}
    loop.call_soon_threadsafe(loop.stop)


def test_async_this_thread(server):
    async def _():
        fs = fsspec.filesystem("http", asynchronous=True)

        session = await fs.set_session()  # creates client

        url = server.realfile
        with pytest.raises((NotImplementedError, RuntimeError)):
            fs.cat([url])
        out = await fs._cat([url])
        del fs
        assert out == {url: data}
        await session.close()

    asyncio.run(_())


def _inner_pass(fs, q, fn):
    # pass the FS instance, but don't use it; in new process, the instance
    # cache should be skipped to make a new instance
    import traceback

    try:
        fs = fsspec.filesystem("http")
        q.put(fs.cat(fn))
    except Exception:
        q.put(traceback.format_exc())


@pytest.mark.parametrize("method", ["spawn", "forkserver"])
def test_processes(server, method):
    import multiprocessing as mp

    if win and method != "spawn":
        pytest.skip("Windows can only spawn")
    ctx = mp.get_context(method)
    fn = server.realfile
    fs = fsspec.filesystem("http")

    q = ctx.Queue()
    p = ctx.Process(target=_inner_pass, args=(fs, q, fn))
    p.start()
    out = q.get()
    assert out == fs.cat(fn)
    p.join()


@pytest.mark.parametrize("get_client", [get_aiohttp, get_proxy])
def test_close(get_client):
    fs = fsspec.filesystem("http", skip_instance_cache=True)
    fs.close_session(None, asyncio.run(get_client()))


@pytest.mark.asyncio
@pytest.mark.parametrize("length", [None, -1])
async def test_async_file(server, length):
    fs = fsspec.filesystem("http", asynchronous=True, skip_instance_cache=True)
    fn = server.realfile
    of = await fs.open_async(fn)
    async with of as f:
        out1 = await f.read(10)
        assert data.startswith(out1)
        out2 = await f.read(length)
        assert data == out1 + out2
    await fs._session.close()


def test_encoded(server):
    fs = fsspec.filesystem("http", encoded=True)
    out = fs.cat(
        server.address + "/Hello%3A%20G%C3%BCnter", headers={"give_path": "true"}
    )
    assert json.loads(out)["path"] == "/Hello%3A%20G%C3%BCnter"
    with pytest.raises(aiohttp.client_exceptions.ClientError):
        fs.cat(server.address + "/Hello: Günter", headers={"give_path": "true"})

    fs = fsspec.filesystem("http", encoded=False)
    out = fs.cat(server.address + "/Hello: Günter", headers={"give_path": "true"})
    assert json.loads(out)["path"] == "/Hello:%20G%C3%BCnter"


def test_with_cache(server):
    fs = fsspec.filesystem("http", headers={"head_ok": "true", "give_length": "true"})
    fn = server.realfile
    fs1 = fsspec.filesystem("blockcache", fs=fs)
    with fs1.open(fn, "rb") as f:
        out = f.read()
    assert out == fs1.cat(fn)


@pytest.mark.asyncio
async def test_async_expand_path(server):
    fs = fsspec.filesystem("http", asynchronous=True, skip_instance_cache=True)

    # maxdepth=1
    assert await fs._expand_path(
        server.address + "/index", recursive=True, maxdepth=1
    ) == [
        server.address + "/index",
        server.address + "/index/realfile",
    ]

    # maxdepth=0
    with pytest.raises(ValueError):
        await fs._expand_path(server.address + "/index", maxdepth=0)
    with pytest.raises(ValueError):
        await fs._expand_path(server.address + "/index", recursive=True, maxdepth=0)

    await fs._session.close()


@pytest.mark.asyncio
async def test_async_walk(server):
    fs = fsspec.filesystem("http", asynchronous=True, skip_instance_cache=True)

    # No maxdepth
    res = [a async for a in fs._walk(server.address + "/index")]
    assert res == [(server.address + "/index", [], ["realfile"])]

    # maxdepth=0
    with pytest.raises(ValueError):
        async for a in fs._walk(server.address + "/index", maxdepth=0):
            pass

    await fs._session.close()


def test_pipe_file(server, tmpdir, reset_files):
    """Test that the pipe_file method works correctly."""
    import io

    import fsspec

    # Create test data
    test_content = b"This is test data to pipe to a file"

    # Initialize filesystem
    fs = fsspec.filesystem("http", headers={"accept_put": "true"})

    # Test that the file doesn't exist yet
    with pytest.raises(FileNotFoundError):
        fs.info(server.address + "/piped_file")

    # Pipe data to the file
    fs.pipe_file(server.address + "/piped_file", test_content)

    # Verify the file exists now
    assert fs.exists(server.address + "/piped_file")

    # Verify content
    assert fs.cat(server.address + "/piped_file") == test_content

    # Test with different modes and headers
    fs.pipe_file(
        server.address + "/piped_file2",
        test_content,
        mode="overwrite",
        headers={"Content-Type": "text/plain"},
    )
    assert fs.cat(server.address + "/piped_file2") == test_content

    # Test with byte-like object
    bytesio = io.BytesIO(b"BytesIO content")
    fs.pipe_file(server.address + "/piped_bytes", bytesio.getvalue())
    assert fs.cat(server.address + "/piped_bytes") == b"BytesIO content"


@pytest.mark.parametrize("mode", ["append", "create", "invalid", None])
def test_pipe_file_rejects_unsupported_mode(server, reset_files, mode):
    fs = fsspec.filesystem(
        "http", headers={"accept_put": "true"}, skip_instance_cache=True
    )
    url = server.address + "/unsupported_pipe_mode"
    try:
        fs.pipe_file(url, b"original")
        with pytest.raises(ValueError, match="PUT behavior is server-dependent"):
            fs.pipe_file(url, b"replacement", mode=mode)
        assert fs.cat(url) == b"original"
    finally:
        fs.close_session(fs.loop, fs._session)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["append", "create", "invalid", None])
async def test_async_pipe_file_rejects_unsupported_mode(server, reset_files, mode):
    fs = fsspec.filesystem(
        "http",
        asynchronous=True,
        headers={"accept_put": "true"},
        skip_instance_cache=True,
    )
    url = server.address + "/unsupported_async_pipe_mode"
    try:
        await fs._pipe_file(url, b"original")
        with pytest.raises(ValueError, match="PUT behavior is server-dependent"):
            await fs._pipe_file(url, b"replacement", mode=mode)
        assert await fs._cat_file(url) == b"original"
    finally:
        if fs._session is not None:
            await fs._session.close()


@pytest.mark.parametrize("protocol", ["http", "https"])
def test_protocol_independent_of_first_used_protocol(protocol):
    from fsspec import filesystem

    filesystem(protocol)
    fs0 = filesystem("http")
    p0 = fs0.protocol[0] if isinstance(fs0.protocol, tuple) else fs0.protocol
    fs1 = filesystem("https")
    p1 = fs1.protocol[0] if isinstance(fs1.protocol, tuple) else fs1.protocol
    assert p0 == p1 == "http"


# --- retries -----------------------------------------------------------------
# The server faults are driven by request headers, see HTTPTestHandler._serve_fault.

_RETRY_HEADERS = {"give_length": "true", "head_ok": "true", "use_206": "true"}
_REALFILE_PATH = "/index/realfile"


def _retry_fs(fault_headers=None, **kwargs):
    headers = dict(_RETRY_HEADERS, **(fault_headers or {}))
    kwargs.setdefault("retry_wait", 0)
    return fsspec.filesystem(
        "http", headers=headers, skip_instance_cache=True, **kwargs
    )


def _gets(path=_REALFILE_PATH):
    return HTTPTestHandler.get_counts.get(path, 0)


def _heads(path=_REALFILE_PATH):
    return HTTPTestHandler.head_counts.get(path, 0)


def _faults(path=_REALFILE_PATH):
    return HTTPTestHandler.fault_counts.get(path, 0)


def _rearm():
    """Restore the fault budget and request counters for a second read in a test."""
    HTTPTestHandler.fault_counts.clear()
    HTTPTestHandler.get_counts.clear()
    HTTPTestHandler.head_counts.clear()


def test_retry_503_then_succeeds(server, reset_faults):
    fs = _retry_fs({"fail_status": "503"})
    with fs.open(server.realfile) as f:
        assert f.read(len(data)) == data
    assert _faults() == 1
    assert _gets() == 2


def test_retry_cat_file(server, reset_faults):
    fs = _retry_fs({"fail_status": "503", "fail_times": "2"})
    assert fs.cat_file(server.realfile, start=10, end=200) == data[10:200]
    assert _gets() == 3
    HTTPTestHandler.fault_counts.clear()
    HTTPTestHandler.get_counts.clear()
    assert fs.cat_file(server.realfile) == data
    assert _gets() == 3


@pytest.mark.parametrize("status", [400, 403, 416])
def test_retry_not_for_4xx(server, reset_faults, status):
    # via cat_file, which has no notion of file size: a 416 there is final
    fs = _retry_fs({"fail_status": str(status), "fail_times": "5"})
    with pytest.raises(aiohttp.ClientResponseError) as e:
        fs.cat_file(server.realfile)
    assert e.value.status == status
    assert _gets() == 1


def test_retry_not_for_404(server, reset_faults):
    fs = _retry_fs()
    url = server.address + "/index/missing"
    with pytest.raises(FileNotFoundError):
        fs.cat_file(url)
    assert _gets("/index/missing") == 1


def test_retry_exhausted_raises_original(server, reset_faults):
    fs = _retry_fs({"fail_status": "503", "fail_times": "10"}, retries=2)
    with pytest.raises(aiohttp.ClientResponseError) as e:
        fs.cat_file(server.realfile)
    assert e.value.status == 503
    assert _gets() == 3


def test_retry_disabled_keeps_old_behaviour(server, reset_faults):
    fs = _retry_fs({"fail_status": "503"}, retries=0)
    with pytest.raises(aiohttp.ClientResponseError) as e:
        fs.cat_file(server.realfile)
    assert e.value.status == 503
    assert _gets() == 1


def test_retry_truncated_body(server, reset_faults):
    fs = _retry_fs({"truncate_body": "true"})
    with fs.open(server.realfile) as f:
        assert f.read(len(data)) == data
    assert _faults() == 1
    assert _gets() == 2

    HTTPTestHandler.fault_counts.clear()
    fs = _retry_fs({"truncate_body": "true"}, retries=0)
    with fs.open(server.realfile) as f:
        with pytest.raises(aiohttp.ClientPayloadError):
            f.read(len(data))


def test_retry_short_206_body(server, reset_faults):
    # headers are self-consistent, so only the length check can notice
    fs = _retry_fs({"short_body": "true"})
    with fs.open(server.realfile) as f:
        assert f.read(len(data)) == data
    assert _faults() == 1
    assert _gets() == 2

    HTTPTestHandler.fault_counts.clear()
    fs = _retry_fs({"short_body": "true"}, retries=0)
    with fs.open(server.realfile) as f:
        with pytest.raises(aiohttp.ClientPayloadError, match="expected"):
            f.read(len(data))


def test_retry_416_inside_file(server, reset_faults):
    # a 416 for a range that lies inside the file is not EOF, see
    # https://github.com/fsspec/filesystem_spec/issues/1895
    fs = _retry_fs({"fail_status": "416"})
    with fs.open(server.realfile) as f:
        assert f.read(len(data)) == data
    assert _faults() == 1
    assert _gets() == 2

    HTTPTestHandler.fault_counts.clear()
    fs = _retry_fs({"fail_status": "416"}, retries=0)
    with fs.open(server.realfile) as f:
        with pytest.raises(aiohttp.ClientPayloadError, match="unsatisfiable"):
            f.read(len(data))


def test_retry_honours_retry_after(server, reset_faults, monkeypatch):
    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    fs = _retry_fs({"fail_status": "429", "retry_after": "7"}, retry_wait=1)
    assert fs.cat_file(server.realfile) == data
    assert sleeps == [7.0]

    # ... but a server asking for an hour is capped
    _rearm()
    fs = _retry_fs({"fail_status": "429", "retry_after": "3600"}, retry_wait=1)
    assert fs.cat_file(server.realfile) == data
    assert sleeps == [7.0, 60.0]


def test_retry_info_head(server, reset_faults):
    # open() needs the size from a HEAD request; a failed HEAD falls back to
    # GET at once, and the HEAD+GET sequence is what gets retried
    fs = _retry_fs({"fail_status": "503", "fail_times": "2", "fail_head": "true"})
    with fs.open(server.realfile) as f:
        assert f.read(len(data)) == data
    assert _heads() == 2  # 503, then 200 on the retry
    assert _gets() == 2  # the 503 fallback, then the block read

    # without retries the HEAD fails, the GET fallback fails too, and _info
    # reports that as "not found" (pre-existing behaviour)
    _rearm()
    fs = _retry_fs(
        {"fail_status": "503", "fail_times": "5", "fail_head": "true"}, retries=0
    )
    with pytest.raises(FileNotFoundError):
        fs.open(server.realfile)
    assert _heads() == 1
    assert _gets() == 1


def test_retry_backoff_sequence(server, reset_faults, monkeypatch):
    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(fsspec.implementations.http.random, "random", lambda: 0.5)
    fs = _retry_fs({"fail_status": "503", "fail_times": "3"}, retry_wait=1)
    assert fs.cat_file(server.realfile) == data
    assert sleeps == [1, 2, 4]
    assert _gets() == 4


def test_retry_option_validation():
    with pytest.raises(ValueError):
        fsspec.filesystem("http", retries=-1, skip_instance_cache=True)
    with pytest.raises(ValueError):
        fsspec.filesystem("http", retry_wait=-1, skip_instance_cache=True)


def test_retry_custom_statuses(server, reset_faults):
    # 403 is not retried by default, but can be opted in
    fs = _retry_fs({"fail_status": "403"}, retry_statuses=[403])
    with fs.open(server.realfile) as f:
        assert f.read(len(data)) == data
    assert _gets() == 2
    _rearm()
    assert fs.cat_file(server.realfile, start=10, end=200) == data[10:200]
    assert _gets() == 2

    # ... and the default codes can be opted out
    fs = _retry_fs({"fail_status": "503"}, retry_statuses=[403])
    _rearm()
    with pytest.raises(aiohttp.ClientResponseError):
        fs.cat_file(server.realfile)
    assert _gets() == 1


def test_retry_defaults():
    fs = fsspec.filesystem("http", skip_instance_cache=True)
    assert fs.retry_statuses == _RETRYABLE_STATUSES
    assert fs.retry_exceptions is None


def test_retry_custom_exceptions(server, reset_faults):
    # a truncated body is retried by default ...
    fs = _retry_fs({"truncate_body": "true"})
    with fs.open(server.realfile) as f:
        assert f.read(len(data)) == data
    assert _gets() == 2

    # ... but not when the retried exceptions are restricted
    _rearm()
    fs = _retry_fs({"truncate_body": "true"}, retry_exceptions=(TimeoutError,))
    with fs.open(server.realfile) as f:
        with pytest.raises(aiohttp.ClientPayloadError):
            f.read(len(data))
    assert _gets() == 1

    # ... and can be opted back in, as a tuple or a single class
    for exceptions in ((aiohttp.ClientPayloadError,), aiohttp.ClientPayloadError):
        _rearm()
        fs = _retry_fs({"truncate_body": "true"}, retry_exceptions=exceptions)
        with fs.open(server.realfile) as f:
            assert f.read(len(data)) == data
        assert _gets() == 2


@pytest.mark.asyncio
async def test_async_stream_not_seekable(server):
    fs = fsspec.filesystem("http", asynchronous=True, skip_instance_cache=True)
    stream = await fs.open_async(server.realfile)
    try:
        assert stream.tell() == 0
        assert stream.seek(0) == 0
        assert stream.seek(0, 1) == 0
        with pytest.raises(ValueError, match="Cannot seek streaming HTTP file"):
            stream.seek(5)
        assert stream.tell() == 0
        assert await stream.read(5) == data[:5]
        assert stream.tell() == 5
        assert stream.seek(5) == 5
        assert stream.seek(0, 1) == 5
        for offset, whence in [(0, 0), (1, 1), (0, 2)]:
            with pytest.raises(ValueError, match="Cannot seek streaming HTTP file"):
                stream.seek(offset, whence)
            assert stream.tell() == 5
        assert await stream.read(5) == data[5:10]
        assert stream.tell() == 10
    finally:
        await stream.close()
        await fs._session.close()


@pytest.mark.asyncio
async def test_async_stream_seekable(server):
    fs = fsspec.filesystem("http", asynchronous=True, skip_instance_cache=True)
    stream = await fs.open_async(server.realfile)
    try:
        assert stream.seekable() is False
    finally:
        await stream.close()
        await fs._session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("initial_read", [None, 1, -1])
@pytest.mark.parametrize("read_size", [0, 1, -1])
async def test_async_stream_read_after_close(
    encoded_range_server, initial_read, read_size
):
    server = encoded_range_server
    fs = fsspec.filesystem("http", asynchronous=True, skip_instance_cache=True)
    stream = await fs.open_async(server.url, size=len(server.content))
    try:
        if initial_read is not None:
            expected = (
                server.content if initial_read < 0 else server.content[:initial_read]
            )
            assert await stream.read(initial_read) == expected
        await stream.close()
        assert stream.closed
        requests_before = len(server.requests)
        with pytest.raises(ValueError, match="I/O operation on closed file"):
            await stream.read(read_size)
        assert len(server.requests) == requests_before
        assert stream.r is None
    finally:
        await stream.close()
        await fs._session.close()


@pytest.fixture
def replaceable_file():
    """Serve one file whose contents and validators can be swapped mid-read"""

    class Handler(BaseHTTPRequestHandler):
        body = b"a" * 300
        validators = {}
        gets = 0
        truncate = 0

        def _reply(self, status, body, extra=()):
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            for key, value in (*self.validators.items(), *extra):
                self.send_header(key, value)
            self.end_headers()

        def do_HEAD(self):
            self._reply(200, self.body)

        def do_GET(self):
            type(self).gets += 1
            first, last = self.headers["Range"].removeprefix("bytes=").split("-")
            part = self.body[int(first) : int(last) + 1]
            end = int(first) + len(part) - 1
            content_range = f"bytes {first}-{end}/{len(self.body)}"
            self._reply(206, part, [("Content-Range", content_range)])
            if self.truncate:
                type(self).truncate -= 1
                self.replace()
                part = part[:-1]
                self.close_connection = True
            self.wfile.write(part)

        @classmethod
        def replace(cls):
            cls.body = b"b" * 300
            cls.validators = {"ETag": '"2"'}

        def log_message(self, *args):
            pass

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    Handler.url = f"http://127.0.0.1:{httpd.server_port}/file"
    yield Handler
    httpd.shutdown()
    httpd.server_close()
    thread.join()


DAY1 = "Mon, 01 Jan 2024 00:00:00 GMT"
DAY2 = "Tue, 02 Jan 2024 00:00:00 GMT"


@pytest.mark.parametrize("position", [50, 250])  # several blocks, or just one
@pytest.mark.parametrize("cache_type", ["bytes", "readahead", "blockcache"])
@pytest.mark.parametrize(
    "before,after",
    [
        ({"ETag": '"1"'}, {"ETag": '"2"'}),
        ({"Last-Modified": DAY1}, {"Last-Modified": DAY2}),
        (
            {"ETag": '"1"', "Last-Modified": DAY1},
            {"ETag": '"2"', "Last-Modified": DAY2},
        ),
    ],
)
def test_file_replaced_during_read(
    replaceable_file, cache_type, position, before, after
):
    fs = fsspec.filesystem("http", skip_instance_cache=True)
    replaceable_file.validators = before
    with fs.open(replaceable_file.url, block_size=100, cache_type=cache_type) as f:
        assert f.read(50) == b"a" * 50
        replaceable_file.body = b"b" * 300
        replaceable_file.validators = after
        gets = replaceable_file.gets
        with pytest.raises(OSError, match="changed on the server"):
            f.seek(position)
            f.read()
        # the new version will not turn back into the old one: no retries
        assert replaceable_file.gets == gets + 1

    with fs.open(replaceable_file.url, block_size=100, cache_type=cache_type) as f:
        assert f.read(50) + f.read(250) == b"b" * 300


@pytest.mark.parametrize(
    "before,after",
    [
        ({}, {}),
        ({"ETag": '"1"'}, {"ETag": '"1"'}),
        ({"ETag": '"1"'}, {"ETag": 'W/"1"'}),
        ({"ETag": '"1"'}, {}),
        ({}, {"ETag": '"1"'}),
        ({"ETag": '"1"'}, {"Last-Modified": DAY1}),
        # mirrors of one file that build their ETags differently
        (
            {"ETag": '"1"', "Last-Modified": DAY1},
            {"ETag": '"2"', "Last-Modified": DAY1},
        ),
    ],
)
def test_file_not_replaced_during_read(replaceable_file, before, after):
    fs = fsspec.filesystem("http", skip_instance_cache=True)
    replaceable_file.validators = before
    with fs.open(replaceable_file.url, block_size=100) as f:
        out = f.read(50)
        replaceable_file.validators = after
        while chunk := f.read(50):
            out += chunk
    assert out == b"a" * 300


def test_file_replaced_before_retry(replaceable_file):
    # the first response breaks off, so nothing of the old version is kept
    fs = fsspec.filesystem("http", skip_instance_cache=True, retry_wait=0)
    replaceable_file.validators = {"ETag": '"1"'}
    replaceable_file.truncate = 1
    with fs.open(replaceable_file.url, block_size=100) as f:
        assert f.read(50) + f.read(250) == b"b" * 300


def test_blockcache_reads_through_file(replaceable_file):
    fs = fsspec.filesystem("http", skip_instance_cache=True)
    with fs.open(replaceable_file.url, block_size=100, cache_type="blockcache") as f:
        assert f.read(50) == b"a" * 50
        f.seek(250)
        assert f.read(50) == b"a" * 50
        f.seek(0)
        assert f.read(250) == b"a" * 250
        assert pickle.loads(pickle.dumps(f)).read() == b"a" * 50
