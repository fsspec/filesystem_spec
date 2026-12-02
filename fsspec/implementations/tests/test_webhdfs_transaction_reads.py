import json
from contextlib import nullcontext
from urllib.parse import parse_qs, urlparse

import pytest

requests = pytest.importorskip("requests")

from fsspec.implementations.webhdfs import WebHDFS  # noqa: E402

DATA = b"committed input\nsecond line\n"


def make_response(status, body=None, headers=None, content=b""):
    response = requests.Response()
    response.status_code = status
    if body is not None:
        content = json.dumps(body).encode()
    response._content = content
    response.headers.update(headers or {})
    return response


@pytest.fixture
def transaction_fs(monkeypatch):
    fs = WebHDFS("localhost", skip_instance_cache=True)
    fs.tempdir = "/stage"
    fs.requested = []

    def request(method, url, params, **kwargs):
        path = urlparse(url).path.split("/webhdfs/v1", 1)[1]
        fs.requested.append(path)
        if path == "/input" and params["op"] == "GETFILESTATUS":
            status = {"type": "FILE", "length": len(DATA), "pathSuffix": ""}
            return make_response(200, {"FileStatus": status})
        if path == "/input" and params["op"] == "OPEN":
            location = f"http://datanode/input?offset={params['offset']}&length={params['length']}"
            return make_response(307, headers={"Location": location})
        error = {
            "RemoteException": {
                "exception": "FileNotFoundException",
                "message": f"File {path} does not exist",
            }
        }
        return make_response(404, error)

    def get(url, **kwargs):
        query = parse_qs(urlparse(url).query)
        offset = int(query["offset"][0])
        length = int(query["length"][0])
        return make_response(200, content=DATA[offset : offset + length])

    monkeypatch.setattr(fs.session, "request", request)
    monkeypatch.setattr(fs.session, "get", get)
    return fs


@pytest.mark.parametrize("mode", ["rb", "rt"])
@pytest.mark.parametrize("options", [{}, {"autocommit": False}, {"autocommit": True}])
@pytest.mark.parametrize("transaction", [False, True])
def test_read_committed_file(transaction_fs, mode, options, transaction):
    fs = transaction_fs

    def read():
        with fs.open("/input", mode, **options) as source:
            expected = DATA.decode() if mode == "rt" else DATA
            assert source.read() == expected
            source.seek(0)
            assert source.read() == expected
        assert not fs.transaction.files

    if transaction:
        with fs.transaction:
            read()
    else:
        read()
    assert not any(path.startswith("/stage") for path in fs.requested)


@pytest.mark.parametrize("rollback", [False, True])
def test_reader_outlives_transaction(transaction_fs, rollback):
    fs = transaction_fs
    source = None
    try:
        with (
            pytest.raises(RuntimeError, match="^rollback$")
            if rollback
            else nullcontext()
        ):
            with fs.transaction:
                source = fs.open("/input", "rb")
                assert not fs.transaction.files
                if rollback:
                    raise RuntimeError("rollback")
        assert source.read() == DATA
    finally:
        if source is not None:
            source.close()
    assert not any(path.startswith("/stage") for path in fs.requested)


def test_write_still_staged(transaction_fs):
    fs = transaction_fs
    f = fs.open("/output", "wb", autocommit=False)
    try:
        assert f.target == "/output"
        assert f.path.startswith("/stage/")
    finally:
        # nothing was written, so do not upload anything on close
        f.closed = True
