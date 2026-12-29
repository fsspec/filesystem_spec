import pickle
import shlex
import subprocess
import time
from datetime import datetime

import pytest

import fsspec

requests = pytest.importorskip("requests")

from fsspec.implementations.webhdfs import WebHDFS  # noqa: E402


@pytest.fixture(scope="module")
def hdfs_cluster():
    cmd0 = shlex.split("htcluster shutdown")
    try:
        subprocess.check_output(cmd0, stderr=subprocess.STDOUT)
    except FileNotFoundError:
        pytest.skip("htcluster not found")
    except subprocess.CalledProcessError as ex:
        pytest.skip(f"htcluster failed: {ex.output.decode()}")
    cmd1 = shlex.split("htcluster startup --image base")
    subprocess.check_output(cmd1)
    try:
        while True:
            t = 90
            try:
                requests.get("http://localhost:50070/webhdfs/v1/?op=LISTSTATUS")
            except:  # noqa: E722
                t -= 1
                assert t > 0, "Timeout waiting for HDFS"
                time.sleep(1)
                continue
            break
        time.sleep(7)
        yield "localhost"
    finally:
        subprocess.check_output(cmd0)


def test_pickle(hdfs_cluster):
    w = WebHDFS(hdfs_cluster, user="testuser")
    w2 = pickle.loads(pickle.dumps(w))
    assert w == w2


def test_simple(hdfs_cluster):
    w = WebHDFS(hdfs_cluster, user="testuser")
    home = w.home_directory()
    assert home == "/user/testuser"
    with pytest.raises(PermissionError):
        w.mkdir("/root")


def test_url(hdfs_cluster):
    url = "webhdfs://testuser@localhost:50070/user/testuser/myfile"
    fo = fsspec.open(url, "wb", data_proxy={"worker.example.com": "localhost"})
    with fo as f:
        f.write(b"hello")
    fo = fsspec.open(url, "rb", data_proxy={"worker.example.com": "localhost"})
    with fo as f:
        assert f.read() == b"hello"


def test_workflow(hdfs_cluster):
    w = WebHDFS(
        hdfs_cluster, user="testuser", data_proxy={"worker.example.com": "localhost"}
    )
    fn = "/user/testuser/testrun/afile"
    w.mkdir("/user/testuser/testrun")
    with w.open(fn, "wb") as f:
        f.write(b"hello")
    assert w.exists(fn)
    info = w.info(fn)
    assert info["size"] == 5
    assert w.isfile(fn)
    assert w.cat(fn) == b"hello"
    w.rm("/user/testuser/testrun", recursive=True)
    assert not w.exists(fn)


def test_with_gzip(hdfs_cluster):
    from gzip import GzipFile

    w = WebHDFS(
        hdfs_cluster, user="testuser", data_proxy={"worker.example.com": "localhost"}
    )
    fn = "/user/testuser/gzfile"
    with w.open(fn, "wb") as f:
        gf = GzipFile(fileobj=f, mode="w")
        gf.write(b"hello")
        gf.close()
    with w.open(fn, "rb") as f:
        gf = GzipFile(fileobj=f, mode="r")
        assert gf.read() == b"hello"


def test_workflow_transaction(hdfs_cluster):
    w = WebHDFS(
        hdfs_cluster, user="testuser", data_proxy={"worker.example.com": "localhost"}
    )
    fn = "/user/testuser/testrun/afile"
    w.mkdirs("/user/testuser/testrun")
    with w.transaction:
        with w.open(fn, "wb") as f:
            f.write(b"hello")
        assert not w.exists(fn)
    assert w.exists(fn)
    assert w.ukey(fn)
    files = w.ls("/user/testuser/testrun", True)
    summ = w.content_summary("/user/testuser/testrun")
    assert summ["length"] == files[0]["size"]
    assert summ["fileCount"] == 1

    w.rm("/user/testuser/testrun", recursive=True)
    assert not w.exists(fn)


def test_webhdfs_cp_file(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster, user="testuser", data_proxy={"worker.example.com": "localhost"}
    )

    src, dst = "/user/testuser/testrun/f1", "/user/testuser/testrun/f2"

    fs.mkdir("/user/testuser/testrun")

    with fs.open(src, "wb") as f:
        f.write(b"hello")

    fs.cp_file(src, dst)

    assert fs.exists(src)
    assert fs.exists(dst)
    assert fs.cat(src) == fs.cat(dst)


def test_path_with_equals(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster, user="testuser", data_proxy={"worker.example.com": "localhost"}
    )
    path_with_equals = "/user/testuser/some_table/datestamp=2023-11-11"

    fs.mkdir(path_with_equals)

    result = fs.ls(path_with_equals)
    assert result is not None
    assert fs.exists(path_with_equals)


def test_error_handling_with_equals_in_path(hdfs_cluster):
    fs = WebHDFS(hdfs_cluster, user="testuser")
    invalid_path_with_equals = (
        "/user/testuser/some_table/invalid_path=datestamp=2023-11-11"
    )

    with pytest.raises(FileNotFoundError):
        fs.ls(invalid_path_with_equals)


def test_create_and_touch_file_with_equals(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster,
        user="testuser",
        data_proxy={"worker.example.com": "localhost"},
    )
    base_path = "/user/testuser/some_table/datestamp=2023-11-11"
    file_path = f"{base_path}/testfile.txt"

    fs.mkdir(base_path)
    fs.touch(file_path, "wb")
    assert fs.exists(file_path)


def test_write_read_verify_file_with_equals(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster,
        user="testuser",
        data_proxy={"worker.example.com": "localhost"},
    )
    base_path = "/user/testuser/some_table/datestamp=2023-11-11"
    file_path = f"{base_path}/testfile.txt"
    content = b"This is some content!"

    fs.mkdir(base_path)
    with fs.open(file_path, "wb") as f:
        f.write(content)

    with fs.open(file_path, "rb") as f:
        assert f.read() == content

    file_info = fs.ls(base_path, detail=True)
    assert len(file_info) == 1
    assert file_info[0]["name"] == file_path
    assert file_info[0]["size"] == len(content)


def test_protocol_prefixed_path(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster, user="testuser", data_proxy={"worker.example.com": "localhost"}
    )
    protocol_prefixed_path = "webhdfs://localhost:50070/user/testuser/test_dir"

    fs.mkdir(protocol_prefixed_path)
    assert fs.exists(protocol_prefixed_path)

    file_info = fs.ls(protocol_prefixed_path, detail=True)
    assert len(file_info) == 0


def test_modified_nonexistent_path(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster,
        user="testuser",
        data_proxy={"worker.example.com": "localhost"},
    )
    nonexistent_path = "/user/testuser/nonexistent_file.txt"

    with pytest.raises(FileNotFoundError):
        fs.modified(nonexistent_path)


def test_modified_time(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster,
        user="testuser",
        data_proxy={"worker.example.com": "localhost"},
    )
    dir_path = "/user/testuser/"
    file_path = f"{dir_path}/testfile.txt"

    fs.mkdir(dir_path)

    # Check first modified time for directories
    modified_dir_date: datetime = fs.modified(dir_path)

    # I think it is the only thing we can assume, but I'm not sure if the server has a different time
    assert modified_dir_date <= datetime.now()

    # Create a file and check modified time again
    with fs.open(file_path, "wb") as f:
        f.write(b"test content")

    modified_file_date: datetime = fs.modified(file_path)
    assert modified_file_date >= modified_dir_date
    assert modified_file_date <= datetime.now()


# NOTE: These following two tests are a copy of the modified ones, as
# WebHDFS does not have a created time API, we are using modified as a proxy.


def test_created_nonexistent_path(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster,
        user="testuser",
        data_proxy={"worker.example.com": "localhost"},
    )
    nonexistent_path = "/user/testuser/nonexistent_file.txt"

    with pytest.raises(FileNotFoundError):
        fs.created(nonexistent_path)


def test_created_time(hdfs_cluster):
    fs = WebHDFS(
        hdfs_cluster,
        user="testuser",
        data_proxy={"worker.example.com": "localhost"},
    )
    dir_path = "/user/testuser/"
    file_path = f"{dir_path}/testfile.txt"

    fs.mkdir(dir_path)

    time.sleep(1)

    # Check first created time for directories
    created_dir_date: datetime = fs.created(dir_path)

    # I think it is the only thing we can assume, but I'm not sure if the server has a different time
    assert created_dir_date < datetime.now()

    # Create a file and check created time again
    with fs.open(file_path, "wb") as f:
        f.write(b"test content")

    time.sleep(1)

    created_file_date: datetime = fs.created(file_path)
    assert created_file_date > created_dir_date
    assert created_file_date < datetime.now()


@pytest.mark.parametrize("mode", [0o755, "755"], ids=["int", "str"])
def test_chmod_sends_octal_permission(monkeypatch, mode):
    fs = WebHDFS("localhost", skip_instance_cache=True)
    sent = {}

    def request(method, url, params, **kwargs):
        sent.update(params)
        response = requests.Response()
        response.status_code = 200
        return response

    monkeypatch.setattr(fs.session, "request", request)
    fs.chmod("/user/testuser/file", mode)
    assert sent["permission"] == "755"


def test_rename_response_checked(monkeypatch):
    """WebHDFS must not report success when HDFS refuses a rename."""
    from unittest.mock import Mock

    fs = object.__new__(WebHDFS)
    response = Mock()
    response.json.return_value = {"boolean": False}
    call = Mock(return_value=response)
    monkeypatch.setattr(fs, "_call", call)

    with pytest.raises(OSError, match="failed to rename"):
        fs.mv("/source", "/existing")
    call.assert_called_once_with(
        "RENAME", method="put", path="/source", destination="/existing"
    )

    response.json.return_value = {"boolean": True}
    fs.mv("/source", "/target")


def test_delete_response_checked(monkeypatch):
    """WebHDFS must not report success when HDFS refuses a delete."""
    from unittest.mock import Mock

    fs = object.__new__(WebHDFS)
    response = Mock()
    response.json.return_value = {"boolean": False}
    call = Mock(return_value=response)
    monkeypatch.setattr(fs, "_call", call)

    with pytest.raises(FileNotFoundError, match="failed to delete"):
        fs.rm("/missing")
    call.assert_called_once_with(
        "DELETE", method="delete", path="/missing", recursive="false"
    )

    with pytest.raises(FileNotFoundError, match="failed to delete"):
        fs.rm_file("/missing")

    response.json.return_value = {"boolean": True}
    fs.rm("/dir", recursive=True)
    assert call.call_args.kwargs["recursive"] == "true"


def test_rm_list_of_paths(monkeypatch):
    """rm accepts a list of paths, as the base filesystem API does."""
    from unittest.mock import Mock
    from unittest.mock import call as mock_call

    fs = object.__new__(WebHDFS)
    response = Mock()
    response.json.return_value = {"boolean": True}
    call = Mock(return_value=response)
    monkeypatch.setattr(fs, "_call", call)

    fs.rm(["/a", "/b"], recursive=True)
    assert call.call_args_list == [
        mock_call("DELETE", method="delete", path="/a", recursive="true"),
        mock_call("DELETE", method="delete", path="/b", recursive="true"),
    ]

    call.reset_mock()
    fs.rm("/c")
    call.assert_called_once_with(
        "DELETE", method="delete", path="/c", recursive="false"
    )


def _fake_delete(existing):
    """Mock _call for DELETE that reports False for paths already removed."""
    from unittest.mock import Mock

    def delete(op, method, path, recursive):
        removed = {
            p
            for p in existing
            if p == path or (recursive == "true" and p.startswith(path + "/"))
        }
        existing.difference_update(removed)
        response = Mock()
        response.json.return_value = {"boolean": bool(removed)}
        return response

    return Mock(side_effect=delete)


def test_rm_list_duplicate_paths(monkeypatch):
    """A path listed twice is deleted once and the rest of the list is reached."""
    fs = object.__new__(WebHDFS)
    existing = {"/other", "/last"}
    call = _fake_delete(existing)
    monkeypatch.setattr(fs, "_call", call)

    fs.rm(["/other", "/other", "/last"])
    assert [c.kwargs["path"] for c in call.call_args_list] == ["/other", "/last"]
    assert not existing

    with pytest.raises(FileNotFoundError, match="failed to delete"):
        fs.rm(["/missing"])


def test_rm_list_parent_and_child(monkeypatch):
    """A child listed after its parent does not stop a recursive rm."""
    fs = object.__new__(WebHDFS)
    existing = {"/d", "/d/file", "/other"}
    call = _fake_delete(existing)
    monkeypatch.setattr(fs, "_call", call)

    fs.rm(["/d", "/d/file", "/other"], recursive=True)
    assert [c.kwargs["path"] for c in call.call_args_list] == [
        "/d/file",
        "/d",
        "/other",
    ]
    assert not existing


def test_ls_file_keeps_its_name(monkeypatch):
    """LISTSTATUS on a file lists the file itself with an empty pathSuffix."""
    from unittest.mock import Mock

    fs = object.__new__(WebHDFS)
    response = Mock()
    response.json.return_value = {
        "FileStatuses": {
            "FileStatus": [{"pathSuffix": "", "type": "FILE", "length": 3}]
        }
    }
    monkeypatch.setattr(fs, "_call", Mock(return_value=response))

    assert fs.ls("/user/data.csv") == ["/user/data.csv"]
    assert fs.ls("/user/data.csv", detail=True)[0]["name"] == "/user/data.csv"


class _RedirectingAdapter(requests.adapters.BaseAdapter):
    """Answers the name-node with a redirect, and records every request sent."""

    def __init__(self, location):
        self.location = location
        self.sent = []

    def send(self, request, **kwargs):
        self.sent.append(request)
        response = requests.Response()
        response.request = request
        response.url = request.url
        response.raw = None
        response._content = b""
        if len(self.sent) == 1:
            response.status_code = 307
            response.headers["Location"] = self.location
        else:
            response.status_code = 201
        return response

    def close(self):
        pass


def _write_through_redirect(location, **kwargs):
    """Write a file with the name-node pointing the data-node hop at ``location``."""
    fs = WebHDFS(
        "namenode.example.com",
        user="hdfsuser",
        password="s3cr3t",
        skip_instance_cache=True,
        **kwargs,
    )
    adapter = _RedirectingAdapter(location)
    fs.session.mount("http://", adapter)
    fs.session.mount("https://", adapter)
    with fs.open("/user/hdfsuser/afile", "wb") as f:
        f.write(b"hello")
    return adapter.sent[-1]


@pytest.mark.parametrize(
    "location",
    [
        "http://evil.example.com:50075/webhdfs/v1/afile?op=CREATE",
        "http://namenode.example.com.evil.test:50075/webhdfs/v1/afile?op=CREATE",
    ],
    ids=["other-host", "suffix-of-the-host"],
)
def test_datanode_redirect_does_not_carry_credentials(location):
    """A Location naming another host must not be handed the credentials."""
    datanode = _write_through_redirect(location)

    assert datanode.url.startswith(location.split("?")[0])
    assert "Authorization" not in datanode.headers


def test_datanode_redirect_keeps_credentials_on_the_same_host():
    """Data nodes answer on other ports of the configured host, as before."""
    datanode = _write_through_redirect(
        "http://namenode.example.com:50075/webhdfs/v1/afile?op=CREATE"
    )

    assert datanode.headers["Authorization"].startswith("Basic ")


def test_datanode_redirect_does_not_downgrade_credentials_to_http():
    """TLS was asked for, so a plain-http data node gets no credentials."""
    datanode = _write_through_redirect(
        "http://namenode.example.com:50075/webhdfs/v1/afile?op=CREATE",
        use_https=True,
    )

    assert "Authorization" not in datanode.headers
