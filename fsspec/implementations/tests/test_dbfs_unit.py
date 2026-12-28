"""DBFS error handling without a live service or recorded credentials."""

import base64
import json
from unittest.mock import Mock, call

import pytest

requests = pytest.importorskip("requests")

from fsspec.implementations.dbfs import (  # noqa: E402
    DatabricksException,
    DatabricksFileSystem,
)


def response(error_code=None):
    result = requests.Response()
    result.status_code = 503 if error_code else 200
    result._content = json.dumps(
        {"error_code": error_code, "message": error_code} if error_code else {}
    ).encode()
    return result


@pytest.fixture
def fs():
    filesystem = DatabricksFileSystem(
        instance="example.invalid", token="test-token", skip_instance_cache=True
    )
    yield filesystem
    filesystem.session.close()


@pytest.mark.parametrize(
    "error_code", ["PERMISSION_DENIED", "INTERNAL_ERROR", "IO_ERROR"]
)
def test_makedirs_preserves_status_error(fs, monkeypatch, error_code):
    get = Mock(return_value=response(error_code))
    post = Mock(return_value=response())
    monkeypatch.setattr(fs.session, "get", get)
    monkeypatch.setattr(fs.session, "post", post)
    fs.dircache["/parent"] = []

    with pytest.raises(DatabricksException, match=error_code) as exc:
        fs.makedirs("/parent/directory", exist_ok=False)

    assert exc.value.error_code == error_code
    post.assert_not_called()
    assert "/parent" in fs.dircache


@pytest.mark.parametrize("exist_ok", [False, True])
def test_makedirs_missing_path(fs, monkeypatch, exist_ok):
    get = Mock(return_value=response("RESOURCE_DOES_NOT_EXIST"))
    post = Mock(return_value=response())
    monkeypatch.setattr(fs.session, "get", get)
    monkeypatch.setattr(fs.session, "post", post)
    fs.dircache["/parent"] = []

    fs.makedirs("/parent/directory", exist_ok=exist_ok)

    assert get.call_count == (0 if exist_ok else 1)
    post.assert_called_once_with(
        "https://example.invalid/api/2.0/dbfs/mkdirs",
        json={"path": "/parent/directory"},
    )
    assert "/parent" not in fs.dircache


def test_makedirs_existing_path(fs, monkeypatch):
    monkeypatch.setattr(fs.session, "get", Mock(return_value=response()))
    post = Mock(return_value=response())
    monkeypatch.setattr(fs.session, "post", post)

    with pytest.raises(FileExistsError, match="already exists"):
        fs.makedirs("/parent/directory", exist_ok=False)

    post.assert_not_called()


@pytest.mark.parametrize("partial_responses", [0, 1, 2, 1100])
def test_rm_partial_delete_completes_and_invalidates_cache(
    fs, monkeypatch, partial_responses
):
    post = Mock(
        side_effect=[response("PARTIAL_DELETE") for _ in range(partial_responses)]
        + [response()]
    )
    monkeypatch.setattr(fs.session, "post", post)
    fs.dircache["/parent"] = [{"name": "/parent/directory", "type": "directory"}]

    assert fs.rm("/parent/directory", recursive=True) is None

    assert "/parent" not in fs.dircache
    assert post.call_args_list == [
        call(
            "https://example.invalid/api/2.0/dbfs/delete",
            json={"path": "/parent/directory", "recursive": True},
        )
    ] * (partial_responses + 1)


@pytest.mark.parametrize("recursive", [False, True])
def test_rm_list_of_paths(fs, monkeypatch, recursive):
    post = Mock(return_value=response())
    monkeypatch.setattr(fs.session, "post", post)
    fs.dircache["/a"] = []
    fs.dircache["/b"] = []

    assert fs.rm(["/a/file", "/b/directory"], recursive=recursive) is None

    assert post.call_args_list == [
        call(
            "https://example.invalid/api/2.0/dbfs/delete",
            json={"path": path, "recursive": recursive},
        )
        for path in ["/a/file", "/b/directory"]
    ]
    assert "/a" not in fs.dircache
    assert "/b" not in fs.dircache


@pytest.mark.parametrize("partial_responses", [0, 1])
@pytest.mark.parametrize("error_code", ["IO_ERROR", "PERMISSION_DENIED"])
def test_rm_preserves_terminal_error(fs, monkeypatch, partial_responses, error_code):
    post = Mock(
        side_effect=[response("PARTIAL_DELETE") for _ in range(partial_responses)]
        + [response(error_code)]
    )
    monkeypatch.setattr(fs.session, "post", post)
    expected = OSError if error_code == "IO_ERROR" else DatabricksException

    with pytest.raises(expected, match=error_code):
        fs.rm("/parent/directory", recursive=True)

    assert post.call_count == partial_responses + 1


@pytest.mark.parametrize("mode,overwrite", [("wb", True), ("xb", False)])
@pytest.mark.parametrize(
    "data",
    [b"", b"new contents", b"x" * (2**20 + 1)],
    ids=["empty", "small", "multi-block"],
)
def test_open_write_mode_controls_overwrite(fs, monkeypatch, mode, overwrite, data):
    created = requests.Response()
    created.status_code = 200
    created._content = b'{"handle": 1}'
    post = Mock(
        side_effect=lambda url, json: created if url.endswith("/create") else response()
    )
    monkeypatch.setattr(fs.session, "post", post)

    with fs.open("/file", mode) as file:
        file.write(data)

    assert post.call_args_list[0] == call(
        "https://example.invalid/api/2.0/dbfs/create",
        json={"path": "/file", "overwrite": overwrite},
    )
    assert post.call_args_list[-1] == call(
        "https://example.invalid/api/2.0/dbfs/close", json={"handle": 1}
    )
    uploaded = b"".join(
        base64.b64decode(request.kwargs["json"]["data"])
        for request in post.call_args_list
        if request.args[0].endswith("/add-block")
    )
    assert uploaded == data


@pytest.mark.parametrize(
    "data",
    [b"", b"new contents", b"x" * (2**20 + 1)],
    ids=["empty", "small", "multi-block"],
)
def test_exclusive_create_existing_file_stops_before_upload(fs, monkeypatch, data):
    def create(url, json):
        if url.endswith("/create") and not json["overwrite"]:
            return response("RESOURCE_ALREADY_EXISTS")
        result = response()
        result._content = b'{"handle": 1}'
        return result

    post = Mock(side_effect=create)
    monkeypatch.setattr(fs.session, "post", post)

    with pytest.raises(FileExistsError, match="RESOURCE_ALREADY_EXISTS"):
        with fs.open("/existing", "xb") as file:
            file.write(data)

    assert post.call_count == 1


def test_mapper_delitems_retries_each_path_and_invalidates_parents(fs, monkeypatch):
    post = Mock(side_effect=[response("PARTIAL_DELETE"), response(), response()])
    monkeypatch.setattr(fs.session, "post", post)
    fs.dircache["/dataset/a"] = []
    fs.dircache["/dataset/b"] = []
    fs.get_mapper("/dataset", check=False).delitems(["a/first", "b/second"])
    assert post.call_args_list == [
        call(
            "https://example.invalid/api/2.0/dbfs/delete",
            json={"path": path, "recursive": False},
        )
        for path in ["/dataset/a/first", "/dataset/a/first", "/dataset/b/second"]
    ]
    assert "/dataset/a" not in fs.dircache
    assert "/dataset/b" not in fs.dircache
