"""Jupyter contents decoding without a live server."""

import json

import pytest

requests = pytest.importorskip("requests")

from fsspec.implementations.jupyter import JupyterFileSystem  # noqa: E402


@pytest.fixture
def jupyter_contents(monkeypatch):
    body = {}

    def get(url, **kwargs):
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(body).encode()
        return response

    fs = JupyterFileSystem("http://example.invalid", skip_instance_cache=True)
    monkeypatch.setattr(fs.session, "get", get)
    yield fs, body
    fs.session.close()


@pytest.mark.parametrize(
    "payload,expected",
    [
        ("SGVsbG8=", b"Hello"),
        ("SGVs\r\n bG8=", b"Hello"),
        ("", b""),
        ("SGVs!!!bG8=", None),
    ],
)
def test_cat_file_base64_payloads(jupyter_contents, payload, expected):
    # b64decode() used to drop the characters outside the alphabet and return
    # the bytes of b"Hello" left behind, rather than refusing the response
    fs, body = jupyter_contents
    body.update(format="base64", content=payload)

    if expected is None:
        with pytest.raises(ValueError):
            fs.cat_file("weights.bin")
    else:
        assert fs.cat_file("weights.bin") == expected
