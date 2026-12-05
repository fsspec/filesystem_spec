import pytest

import fsspec
from fsspec.generic import GenericFileSystem, rsync
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.registry import _registry, register_implementation
from fsspec.tests.conftest import data, server  # noqa: F401


def test_remote_async_ops(server):
    fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    fs = fsspec.filesystem("generic", default_method="current")
    out = fs.info(server.realfile)
    assert out["size"] == len(data)
    assert out["type"] == "file"
    assert fs.isfile(server.realfile)  # this method from superclass


def test_touch_rm(m):
    m.touch("afile")
    m.touch("dir/afile")

    fs = fsspec.filesystem("generic", default_method="current")
    fs.rm("memory://afile")
    assert not m.exists("afile")

    fs.rm("memory://dir", recursive=True)
    assert not m.exists("dir/afile")
    assert not m.exists("dir")


def test_cp_async_to_sync(server, m):
    fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    fs = fsspec.filesystem("generic", default_method="current")
    fs.cp([server.realfile], ["memory://realfile"])
    assert m.cat("realfile") == data

    fs.rm("memory://realfile")
    assert not m.exists("realfile")


def test_pipe_cat_sync(m):
    fs = fsspec.filesystem("generic", default_method="current")
    fs.pipe("memory://afile", b"data")
    assert fs.cat("memory://afile") == b"data"


def test_cat_async(server):
    fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    fs = fsspec.filesystem("generic", default_method="current")
    assert fs.cat(server.realfile) == data


@pytest.mark.parametrize(
    "method,as_list",
    [("copy", True), ("copy", False), ("cp", True), ("cp_file", False)],
)
def test_cp_one(server, tmpdir, method, as_list):
    fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    local = fsspec.filesystem("file")
    fn = f"file://{tmpdir}/afile"
    fs = fsspec.filesystem("generic", default_method="current")

    source, destination = (
        ([server.realfile], [fn]) if as_list else (server.realfile, fn)
    )
    getattr(fs, method)(source, destination)
    assert local.cat(fn) == data
    fs.rm(fn)
    assert not fs.exists(fn)


@pytest.mark.parametrize("mixed", ["source", "destination", "both"])
@pytest.mark.parametrize("reverse", [False, True])
def test_copy_mixed_protocols(m, tmp_path, mixed, reverse):
    m.pipe_file("source-a", b"memory-a")
    m.pipe_file("source-b", b"memory-b")
    local_source = tmp_path / "source-b"
    local_source.write_bytes(b"local-b")
    local_destination = tmp_path / "destination-b"
    fsspec.filesystem("file")
    fs = fsspec.filesystem("generic", default_method="current")
    sources = ["memory://source-a", "memory://source-b"]
    destinations = ["memory://destination-a", "memory://destination-b"]
    if mixed in ("source", "both"):
        sources[1] = local_source.as_uri()
    if mixed in ("destination", "both"):
        destinations[1] = local_destination.as_uri()
    if reverse:
        sources.reverse()
        destinations.reverse()

    side = "destination" if mixed == "destination" else "source"
    with pytest.raises(ValueError, match=f"Multiple {side} backends"):
        fs.copy(sources, destinations, on_error="raise")

    assert not m.exists("destination-a")
    assert not m.exists("destination-b")
    assert not m.exists(local_destination.as_uri())
    assert not local_destination.exists()


def test_copy_mixed_async_source(server, m):
    fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    m.pipe_file("source", b"memory-data")
    fs = fsspec.filesystem("generic", default_method="current")

    with pytest.raises(ValueError, match="Multiple source backends"):
        fs.copy(
            [server.realfile, "memory://source"],
            ["memory://from-http", "memory://from-memory"],
            batch_size=1,
            on_error="raise",
        )

    assert not m.exists("from-http")
    assert not m.exists("from-memory")


@pytest.mark.parametrize("local", [False, True])
def test_copy_homogeneous_batches(m, tmp_path, local):
    m.pipe({"source-a": b"a", "source-b": b"b"})
    if local:
        fsspec.filesystem("file")
        destinations = [(tmp_path / name).as_uri() for name in ("a", "b")]
        # Different protocol aliases still resolve to the same backend.
        destinations[1] = destinations[1].replace("file://", "local://", 1)
    else:
        destinations = ["memory://a", "memory://b"]
    fs = fsspec.filesystem("generic", default_method="current")

    fs.copy(["memory://source-a", "memory://source-b"], destinations, on_error="raise")

    if local:
        assert (tmp_path / "a").read_bytes() == b"a"
        assert (tmp_path / "b").read_bytes() == b"b"
    else:
        assert m.cat_file("a") == b"a"
        assert m.cat_file("b") == b"b"


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("recursive", [False, True])
def test_rm_mixed_protocols(m, tmp_path, reverse, recursive):
    m.pipe_file("target", b"memory target")
    local_target = tmp_path / "target"
    local_target.write_bytes(b"local target")
    # An unrelated memory object named after the local URL: without the
    # check below, the whole batch goes to the first backend and this
    # object is deleted instead of the local file.
    m.pipe_file(local_target.as_uri(), b"unrelated memory object")
    fsspec.filesystem("file")
    fs = fsspec.filesystem("generic", default_method="current")
    urls = ["memory://target", local_target.as_uri()]
    if reverse:
        urls.reverse()

    with pytest.raises(ValueError, match="Multiple backends"):
        fs.rm(urls, recursive=recursive)

    assert local_target.exists()
    assert m.exists("target")
    assert m.exists(local_target.as_uri())


@pytest.mark.parametrize("local", [False, True])
def test_rm_homogeneous_batches(m, tmp_path, local):
    if local:
        targets = [tmp_path / "a", tmp_path / "b"]
        for target in targets:
            target.write_bytes(b"x")
        urls = [target.as_uri() for target in targets]
        # Different protocol aliases still resolve to the same backend.
        urls[1] = urls[1].replace("file://", "local://", 1)
        fsspec.filesystem("file")
    else:
        m.pipe({"target-a": b"a", "target-b": b"b"})
        urls = ["memory://target-a", "memory://target-b"]
    fs = fsspec.filesystem("generic", default_method="current")

    fs.rm(urls)

    if local:
        assert not (tmp_path / "a").exists()
        assert not (tmp_path / "b").exists()
    else:
        assert not m.exists("target-a")
        assert not m.exists("target-b")


@pytest.mark.parametrize("as_list", [False, True])
def test_rm_uncached_single_target(as_list):
    backend = MemoryFileSystem()
    path = "/uncached-rm-single"
    backend.pipe_file(path, b"payload")
    fs = GenericFileSystem(
        default_method="options",
        storage_options={"memory": {"skip_instance_cache": True}},
    )
    url = "memory://" + path
    try:
        fs.rm([url] if as_list else url)
        assert not backend.exists(path)
    finally:
        if backend.exists(path):
            backend.rm(path)


@pytest.mark.parametrize("method", ["copy", "cp_file"])
def test_copy_preserves_tempdir(method, m, tmp_path):
    tempdir = tmp_path / "staging"
    tempdir.mkdir()
    sentinel = tempdir / "unrelated"
    sentinel.write_bytes(b"keep me")
    destination = tmp_path / "copied"
    m.pipe_file("source", b"data")
    fs = fsspec.filesystem("generic")

    getattr(fs, method)("memory://source", destination.as_uri(), tempdir=str(tempdir))

    assert destination.read_bytes() == b"data"
    assert tempdir.is_dir()
    assert sentinel.read_bytes() == b"keep me"
    assert list(tempdir.iterdir()) == [sentinel]


@pytest.mark.parametrize("method", ["copy", "cp_file"])
@pytest.mark.parametrize("missing_source", [True, False])
def test_copy_preserves_tempdir_on_error(method, missing_source, m, tmp_path):
    tempdir = tmp_path / "staging"
    tempdir.mkdir()
    sentinel = tempdir / "unrelated"
    sentinel.write_bytes(b"keep me")
    destination = tmp_path / "missing" / "copied"
    if not missing_source:
        m.pipe_file("source", b"data")
    fs = fsspec.filesystem("generic")

    with pytest.raises(FileNotFoundError):
        getattr(fs, method)(
            "memory://source",
            destination.as_uri(),
            tempdir=str(tempdir),
            on_error="raise",
        )

    assert not destination.exists()
    assert tempdir.is_dir()
    assert sentinel.read_bytes() == b"keep me"
    assert list(tempdir.iterdir()) == [sentinel]


def test_rsync_rejects_names_escaping_destination(tmp_path, m):
    m.pipe({"/src/ok": b"ok", "/src/../../escaped": b"data"})
    dest = tmp_path / "out" / "dest"
    dest.mkdir(parents=True)

    with pytest.raises(ValueError, match="outside the destination"):
        rsync("memory://src", f"file://{dest}")
    assert not (tmp_path / "escaped").exists()
    assert not (dest / "ok").exists()


@pytest.mark.parametrize("relative", ["ordinary.txt", "nested/memory:///src/data"])
def test_rsync_preserves_source_url_in_relative_name(m, relative):
    source = f"memory:///src/{relative}"
    destination = f"memory:///dst/{relative}"
    m.pipe_file(source, b"payload")

    copied = rsync("memory:///src", "memory:///dst")

    assert copied == {source: destination}
    assert m.cat(destination) == b"payload"
    assert m.find("/dst") == [destination.removeprefix("memory://")]


@pytest.mark.parametrize("relative", ["ordinary.txt", "nested/memory:///dst/data"])
def test_rsync_delete_missing_preserves_destination_url_in_relative_name(m, relative):
    source = f"memory:///src/{relative}"
    destination = f"memory:///dst/{relative}"
    m.pipe(
        {source: b"payload", destination: b"payload", "memory:///dst/obsolete": b"old"}
    )

    assert rsync("memory:///src", "memory:///dst", delete_missing=True) == {}

    assert m.cat(destination) == b"payload"
    assert not m.exists("/dst/obsolete")


def test_rsync(tmpdir, m):
    from fsspec.generic import GenericFileSystem, rsync

    fs = GenericFileSystem()
    fs.pipe("memory:///deep/path/afile", b"data1")
    fs.pipe("memory:///deep/afile", b"data2")

    with pytest.raises(ValueError):
        rsync("memory:///deep/afile", f"file://{tmpdir}")
    rsync("memory://", f"file://{tmpdir}")

    allfiles = fs.find(f"file://{tmpdir}", withdirs=True, detail=True)
    pos_tmpdir = fsspec.implementations.local.make_path_posix(str(tmpdir))  # for WIN
    assert set(allfiles) == {
        f"file://{pos_tmpdir}{_}"
        for _ in [
            "",
            "/deep",
            "/deep/path",
            "/deep/path/afile",
            "/deep/afile",
        ]
    }
    fs.rm("memory:///deep/afile")
    rsync("memory://", f"file://{tmpdir}", delete_missing=True)
    allfiles2 = fs.find(f"file://{tmpdir}", withdirs=True, detail=True)
    assert set(allfiles2) == {
        f"file://{pos_tmpdir}{_}"
        for _ in [
            "",
            "/deep",
            "/deep/path",
            "/deep/path/afile",
        ]
    }
    # the file was not updated, since size was correct
    assert (
        allfiles[f"file://{pos_tmpdir}/deep/path/afile"]
        == allfiles2[f"file://{pos_tmpdir}/deep/path/afile"]
    )


@pytest.mark.parametrize(
    "kwargs, copied_existing",
    [
        ({"update_cond": "always"}, {"same_size", "other_size"}),
        ({"update_cond": "never"}, set()),
        ({"update_cond": "different"}, {"other_size"}),
        ({}, {"other_size"}),  # "different" is the default
        (
            # fields may be functions of the info dict
            {
                "source_field": lambda info: info["size"] > 2,
                "dest_field": lambda _: True,
            },
            {"other_size"},
        ),
    ],
)
def test_rsync_update_cond(m, kwargs, copied_existing):
    m.pipe(
        {
            "/src/same_size": b"new",
            "/src/other_size": b"n",
            "/src/missing": b"new",
            "/dst/same_size": b"old",
            "/dst/other_size": b"old",
        }
    )

    copied = rsync("memory:///src", "memory:///dst", **kwargs)

    assert copied == {
        f"memory:///src/{name}": f"memory:///dst/{name}"
        for name in copied_existing | {"missing"}
    }


@pytest.mark.parametrize("delete_missing", [False, True])
@pytest.mark.parametrize(
    "files",
    [
        {"/src/afile": b"new", "/dst/afile": b"old"},  # a file in both trees
        {"/src/new": b"new", "/dst/keep": b"old"},  # no file in both trees
    ],
)
def test_rsync_rejects_unknown_update_cond(m, files, delete_missing):
    m.pipe(files)

    with pytest.raises(ValueError, match="Unknown update_cond 'sometimes'"):
        rsync(
            "memory:///src",
            "memory:///dst",
            update_cond="sometimes",
            delete_missing=delete_missing,
        )
    # nothing was copied or deleted
    assert m.cat(m.find("/")) == files


class _OptionsRequiredFS(MemoryFileSystem):
    """Backend that raises unless its storage_options reached the constructor."""

    protocol = "optsrequired"

    def __init__(self, *args, token=None, **kwargs):
        if token is None:
            raise ValueError("storage_options were not propagated")
        super().__init__(*args, **kwargs)

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, str):
            path = path.removeprefix(f"{cls.protocol}://")
        return MemoryFileSystem._strip_protocol(path)


@pytest.fixture()
def opts_fs(m):
    register_implementation(
        _OptionsRequiredFS.protocol, _OptionsRequiredFS, clobber=True
    )
    m.pipe_file("/afile", b"hello")
    m.makedirs("/adir", exist_ok=True)
    m.pipe_file("/adir/nested", b"world")
    yield fsspec.filesystem(
        "generic",
        default_method="options",
        storage_options={_OptionsRequiredFS.protocol: {"token": "set"}},
    )
    _registry.pop(_OptionsRequiredFS.protocol, None)
    _OptionsRequiredFS.clear_instance_cache()


def test_storage_options_propagated_to_backend(opts_fs):
    opts_fs.info("optsrequired:///afile")
    opts_fs.ls("optsrequired:///adir")
    opts_fs.cat_file("optsrequired:///afile")
    opts_fs.isdir("optsrequired:///adir")
    opts_fs.find("optsrequired:///adir")


def test_storage_options_propagated_cross_protocol(opts_fs, tmpdir):
    rsync(
        "optsrequired:///adir",
        f"file://{tmpdir}",
        inst_kwargs={
            "default_method": "options",
            "storage_options": {_OptionsRequiredFS.protocol: {"token": "set"}},
        },
    )
    assert (tmpdir / "nested").read_binary() == b"world"


@pytest.mark.parametrize("on_error", [None, "raise"])
def test_copy_reports_missing_source(m, tmp_path, on_error):
    fs = fsspec.filesystem("generic")
    destination = tmp_path / "copied"

    with pytest.raises(FileNotFoundError):
        fs.copy("memory://missing", destination.as_uri(), on_error=on_error)


def test_copy_ignore_skips_only_missing_files(m, tmp_path):
    fs = fsspec.filesystem("generic")
    m.pipe_file("source", b"data")
    destination = tmp_path / "copied"

    fs.copy(
        ["memory://missing", "memory://source"],
        [(tmp_path / "skipped").as_uri(), destination.as_uri()],
        on_error="ignore",
    )
    assert destination.read_bytes() == b"data"

    # a destination that is a directory fails for a reason other than a missing file
    with pytest.raises(OSError) as exc:
        fs.copy("memory://source", tmp_path.as_uri(), on_error="ignore")
    assert not isinstance(exc.value, FileNotFoundError)


def test_rsync_reports_failed_copy(m, tmp_path):
    m.pipe_file("/source/a", b"data")
    destination = tmp_path / "dest"
    # a directory is in the way, so the file cannot be written
    (destination / "a").mkdir(parents=True)

    with pytest.raises(OSError):
        rsync("memory:///source", destination.as_uri())


def test_rsync_keeps_destination_files_when_copy_fails(m, tmp_path):
    # delete_missing must not run after a failed copy, or the destination
    # loses files although the source was never copied over
    m.pipe_file("/source/a", b"data")
    destination = tmp_path / "dest"
    (destination / "a").mkdir(parents=True)
    extra = destination / "destination-only"
    extra.write_bytes(b"keep if copy fails")

    with pytest.raises(OSError):
        rsync("memory:///source", destination.as_uri(), delete_missing=True)
    assert extra.read_bytes() == b"keep if copy fails"
