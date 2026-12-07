"""
Test SMBFileSystem class using a docker container
"""

import logging
import os
import shlex
import subprocess
import time
from unittest.mock import Mock

import pytest

import fsspec

pytest.importorskip("smbprotocol")


def delay_rerun(*args):
    time.sleep(0.1)
    return True


# ruff: noqa: F821

if os.environ.get("WSL_INTEROP"):
    # Running on WSL (Windows)
    port_test = [9999]

else:
    # ! pylint: disable=redefined-outer-name,missing-function-docstring

    # Test standard and non-standard ports
    default_port = 445
    port_test = [None, default_port, 9999]


def stop_docker(container):
    cmd = shlex.split(f'docker ps -a -q --filter "name={container}"')
    cid = subprocess.check_output(cmd).strip().decode()
    if cid:
        subprocess.call(["docker", "rm", "-f", "-v", cid])


@pytest.fixture(scope="module", params=port_test)
def smb_params(request):
    try:
        pchk = ["docker", "run", "--name", "fsspec_test_smb", "hello-world"]
        subprocess.check_call(pchk)
        stop_docker("fsspec_test_smb")
    except (subprocess.CalledProcessError, FileNotFoundError):
        pytest.skip("docker run not available")

    # requires docker
    container = "fsspec_smb"
    stop_docker(container)
    cfg = "-p -u 'testuser;testpass' -s 'home;/share;no;no;no;testuser'"
    port = request.param if request.param is not None else default_port
    img = (
        f"docker run --name {container} --detach -p 139:139 -p {port}:445 dperson/samba"
    )
    cmd = f"{img} {cfg}"
    try:
        cid = subprocess.check_output(shlex.split(cmd)).strip().decode()
        logger = logging.getLogger("fsspec")
        logger.debug("Container: %s", cid)
        time.sleep(1)
        yield {
            "host": "localhost",
            "port": request.param,
            "username": "testuser",
            "password": "testpass",
            "register_session_retries": 100,  # max ~= 10 seconds
        }
    finally:
        import smbclient  # pylint: disable=import-outside-toplevel

        smbclient.reset_connection_cache()
        stop_docker(container)


@pytest.mark.flaky(max_runs=3, rerun_filter=delay_rerun)
def test_simple(smb_params):
    adir = "/home/adir"
    adir2 = "/home/adir/otherdir/"
    afile = "/home/adir/otherdir/afile"
    fsmb = fsspec.get_filesystem_class("smb")(**smb_params)
    fsmb.mkdirs(adir2)
    fsmb.touch(afile)
    assert fsmb.find(adir) == [afile]
    assert fsmb.ls(adir2, detail=False) == [afile]
    assert fsmb.info(afile)["type"] == "file"
    assert fsmb.info(afile)["size"] == 0
    assert fsmb.exists(adir)
    fsmb.rm(adir, recursive=True)
    assert not fsmb.exists(adir)


@pytest.mark.flaky(max_runs=3, rerun_filter=delay_rerun)
def test_auto_mkdir(smb_params):
    adir = "/home/adir"
    adir2 = "/home/adir/otherdir/"
    afile = "/home/adir/otherdir/afile"
    fsmb = fsspec.get_filesystem_class("smb")(**smb_params, auto_mkdir=True)
    fsmb.touch(afile)
    assert fsmb.exists(adir)
    assert fsmb.exists(adir2)
    assert fsmb.exists(afile)
    assert fsmb.info(afile)["type"] == "file"

    another_dir = "/home/another_dir"
    another_dir2 = "/home/another_dir/another_nested_dir/"
    another_file = "/home/another_dir/another_nested_dir/another_file"
    fsmb.copy(afile, another_file)
    assert fsmb.exists(another_dir)
    assert fsmb.exists(another_dir2)
    assert fsmb.exists(another_file)
    assert fsmb.info(another_file)["type"] == "file"

    fsmb.rm(adir, recursive=True)
    fsmb.rm(another_dir, recursive=True)
    assert not fsmb.exists(adir)
    assert not fsmb.exists(another_dir)


@pytest.mark.flaky(max_runs=3, rerun_filter=delay_rerun)
def test_copy(smb_params):
    fsmb = fsspec.get_filesystem_class("smb")(**smb_params)
    fsmb.mkdirs("/home/src/sub")
    fsmb.pipe_file("/home/src/a.txt", b"a")
    fsmb.pipe_file("/home/src/sub/b.txt", b"b")

    fsmb.copy("/home/src/a.txt", "/home/a2.txt", recursive=False)
    assert fsmb.cat_file("/home/a2.txt") == b"a"

    fsmb.copy("/home/src", "/home/dst", recursive=True)
    assert fsmb.find("/home/dst") == ["/home/dst/a.txt", "/home/dst/sub/b.txt"]
    assert fsmb.cat_file("/home/dst/sub/b.txt") == b"b"

    fsmb.mkdir("/home/flat")
    fsmb.copy(["/home/src/a.txt", "/home/src/sub/b.txt"], "/home/flat/")
    assert fsmb.find("/home/flat") == ["/home/flat/a.txt", "/home/flat/b.txt"]

    for path in ["/home/src", "/home/dst", "/home/flat", "/home/a2.txt"]:
        fsmb.rm(path, recursive=True)


@pytest.mark.flaky(max_runs=3, rerun_filter=delay_rerun)
def test_with_url(smb_params):
    if smb_params["port"] is None:
        smb_url = "smb://{username}:{password}@{host}/home/someuser.txt"
    else:
        smb_url = "smb://{username}:{password}@{host}:{port}/home/someuser.txt"
    fwo = fsspec.open(smb_url.format(**smb_params), "wb")
    with fwo as fwr:
        fwr.write(b"hello")
    fro = fsspec.open(smb_url.format(**smb_params), "rb")
    with fro as frd:
        read_result = frd.read()
        assert read_result == b"hello"


@pytest.mark.flaky(max_runs=3, rerun_filter=delay_rerun)
def test_transaction(smb_params):
    afile = "/home/afolder/otherdir/afile"
    afile2 = "/home/afolder/otherdir/afile2"
    adir = "/home/afolder"
    adir2 = "/home/afolder/otherdir"
    fsmb = fsspec.get_filesystem_class("smb")(**smb_params)
    fsmb.mkdirs(adir2)
    fsmb.start_transaction()
    fsmb.touch(afile)
    assert fsmb.find(adir) == []
    fsmb.end_transaction()
    assert fsmb.find(adir) == [afile]

    with fsmb.transaction:
        assert fsmb._intrans
        fsmb.touch(afile2)
        assert fsmb.find(adir) == [afile]
    assert fsmb.find(adir) == [afile, afile2]


@pytest.mark.flaky(max_runs=3, rerun_filter=delay_rerun)
def test_makedirs_exist_ok(smb_params):
    fsmb = fsspec.get_filesystem_class("smb")(**smb_params)
    fsmb.makedirs("/home/a/b/c")
    fsmb.makedirs("/home/a/b/c", exist_ok=True)


@pytest.mark.flaky(max_runs=3, rerun_filter=delay_rerun)
def test_rename_from_upath(smb_params):
    fsmb = fsspec.get_filesystem_class("smb")(**smb_params)
    fsmb.makedirs("/home/a/b/c", exist_ok=True)
    fsmb.mv("/home/a/b/c", "/home/a/b/d", recursive=False, maxdepth=None)


def test_parent_pathlike():
    from pathlib import PurePosixPath

    fsmb = fsspec.get_filesystem_class("smb")(
        host="example",
        username="user",
        password="pass",
        register_session_retries=-1,
    )
    assert fsmb._parent(PurePosixPath("/share/dir/file.txt")) == "/share/dir"


@pytest.mark.parametrize(
    "path, expected",
    [
        ("/share/d/", "/share/d"),
        ("smb://example/share/d/", "/share/d"),
        ("/share/d", "/share/d"),
        ("/", "/"),
        ("smb://example/", "/"),
        ("", ""),
        ("smb://example", ""),
    ],
)
def test_strip_protocol_directory_separator(path, expected):
    assert fsspec.get_filesystem_class("smb")._strip_protocol(path) == expected


@pytest.fixture
def smb_tree(tmp_path, monkeypatch):
    (tmp_path / "share/d/sub").mkdir(parents=True)
    (tmp_path / "share/d/a.csv").write_bytes(b"a")
    (tmp_path / "share/d/sub/b.csv").write_bytes(b"b")

    def local_path(path):
        relative = path.removeprefix(r"\\example").replace("\\", "/").lstrip("/")
        return tmp_path / relative

    monkeypatch.setattr(
        "smbclient.stat", lambda path, **kwargs: local_path(path).stat()
    )
    monkeypatch.setattr(
        "smbclient.listdir", lambda path, **kwargs: os.listdir(local_path(path))
    )
    return fsspec.get_filesystem_class("smb")(
        host="example", register_session_retries=-1
    )


@pytest.mark.parametrize(
    "path", ["/share/d/sub", "/share/d/sub/", "/share/d/a.csv", "/share/d/sub/b.csv"]
)
def test_info_listing_names(smb_tree, path):
    assert smb_tree.info(path)["name"] == path.rstrip("/")
    names = smb_tree.ls("/share/d", detail=False)
    assert sorted(item["name"] for item in smb_tree.ls("/share/d")) == sorted(names)


@pytest.mark.parametrize("pattern", ["*", "*/", "**/*", "**/*.csv"])
@pytest.mark.parametrize("detail", [False, True])
def test_glob_includes_directories(smb_tree, m, pattern, detail):
    m.makedirs("/share/d/sub")
    m.pipe_file("/share/d/a.csv", b"a")
    m.pipe_file("/share/d/sub/b.csv", b"b")
    path = "/share/d/" + pattern
    expected = m.glob(path, detail=detail)
    result = smb_tree.glob(path, detail=detail)
    assert sorted(result) == sorted(expected)
    if detail:
        assert {name: info["name"] for name, info in result.items()} == {
            name: info["name"] for name, info in expected.items()
        }
        assert {name: info["type"] for name, info in result.items()} == {
            name: info["type"] for name, info in expected.items()
        }


@pytest.fixture
def session_registration(monkeypatch):
    register = Mock()
    sleep = Mock()
    monkeypatch.setattr("smbclient.register_session", register)
    monkeypatch.setattr(time, "sleep", sleep)
    return register, sleep


@pytest.mark.parametrize(
    "retries, exponents",
    [(0, []), (1, [0]), (2, [-1, 0]), (4, [-1, -2 / 3, -1 / 3, 0])],
)
@pytest.mark.parametrize("wait, factor", [(0, 10), (2, 1), (2, 10)])
@pytest.mark.parametrize("succeed", [False, True])
def test_session_registration_retries(
    session_registration, retries, exponents, wait, factor, succeed
):
    register, sleep = session_registration
    errors = [OSError(f"connection attempt {i}") for i in range(retries + 1)]
    register.side_effect = errors[:-1] + [None] if succeed else errors
    kwargs = {
        "host": "example",
        "register_session_retries": retries,
        "register_session_retry_wait": wait,
        "register_session_retry_factor": factor,
        "skip_instance_cache": True,
    }
    if succeed:
        fsspec.get_filesystem_class("smb")(**kwargs)
    else:
        with pytest.raises(OSError) as exc:
            fsspec.get_filesystem_class("smb")(**kwargs)
        assert exc.value is errors[-1]

    assert register.call_count == retries + 1
    assert [call.args[0] for call in sleep.call_args_list] == pytest.approx(
        [wait * factor**exponent for exponent in exponents]
    )


@pytest.mark.parametrize("retries", [-2, -1, 0, 1, 4])
def test_session_registration_without_retries(session_registration, retries):
    register, sleep = session_registration
    fsspec.get_filesystem_class("smb")(
        host="example", register_session_retries=retries, skip_instance_cache=True
    )
    assert register.call_count == (0 if retries < 0 else 1)
    sleep.assert_not_called()


@pytest.mark.parametrize("error", ["authentication", "logon", "configuration"])
def test_session_registration_non_retryable_error(session_registration, error):
    from smbprotocol.exceptions import LogonFailure, SMBAuthenticationError

    register, sleep = session_registration
    exc = {
        "authentication": SMBAuthenticationError("invalid credentials"),
        "logon": LogonFailure(),
        "configuration": ValueError("invalid configuration"),
    }[error]
    register.side_effect = exc
    with pytest.raises(type(exc)) as raised:
        fsspec.get_filesystem_class("smb")(
            host="example", register_session_retries=1, skip_instance_cache=True
        )
    assert raised.value is exc
    register.assert_called_once()
    sleep.assert_not_called()


def test_session_registration_retries_network_value_error(session_registration):
    register, sleep = session_registration
    register.side_effect = [ValueError("[Errno -2] Name or service not known"), None]
    fsspec.get_filesystem_class("smb")(
        host="example", register_session_retries=1, skip_instance_cache=True
    )
    assert register.call_count == 2
    sleep.assert_called_once_with(1)


@pytest.mark.flaky(max_runs=3, rerun_filter=delay_rerun)
def test_open_not_pathlike(smb_params):
    fsmb = fsspec.get_filesystem_class("smb")(**smb_params)
    with fsmb.open("/home/someuser.txt", "wb") as f:
        assert not isinstance(f, os.PathLike)
