import os
import tarfile
from io import BytesIO
from pathlib import Path

import pytest

import fsspec
from fsspec.asyn import AsyncFileSystem
from fsspec.core import OpenFile, OpenFiles
from fsspec.generic import GenericFileSystem
from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper
from fsspec.implementations.dirfs import DirFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.implementations.tar import TarFileSystem
from fsspec.spec import AbstractFileSystem

PATH = "path/to/dir"
ARGS = ["foo", "bar"]
KWARGS = {"baz": "baz", "qux": "qux"}


@pytest.fixture
def make_fs(mocker):
    def _make_fs(async_impl=False, asynchronous=False):
        attrs = {
            "sep": "/",
            "async_impl": async_impl,
            "_strip_protocol": lambda path: path,
        }

        if async_impl:
            attrs["asynchronous"] = asynchronous
            cls = AsyncFileSystem
        else:
            cls = AbstractFileSystem

        fs = mocker.MagicMock(spec=cls, **attrs)

        return fs

    return _make_fs


@pytest.fixture(
    params=[
        pytest.param(False, id="sync"),
        pytest.param(True, id="async"),
    ]
)
def fs(make_fs, request):
    return make_fs(async_impl=request.param)


@pytest.fixture
def asyncfs(make_fs):
    return make_fs(async_impl=True, asynchronous=True)


@pytest.fixture
def make_dirfs():
    def _make_dirfs(fs, asynchronous=False):
        return DirFileSystem(PATH, fs, asynchronous=asynchronous)

    return _make_dirfs


@pytest.fixture
def dirfs(make_dirfs, fs):
    return make_dirfs(fs)


@pytest.fixture
def adirfs(make_dirfs, asyncfs):
    return make_dirfs(asyncfs, asynchronous=True)


@pytest.mark.parametrize("backend", ["memory", "local", "dir", "async_wrapper"])
def test_async_impl_matches_backend(backend, tmp_path):
    from fsspec.implementations.memory import MemoryFileSystem

    fs = MemoryFileSystem(skip_instance_cache=True)
    if backend == "local":
        fs = LocalFileSystem()
        root = str(tmp_path)
    else:
        root = "/async_impl_test"
        if backend == "dir":
            fs = DirFileSystem("/", fs, skip_instance_cache=True)
        elif backend == "async_wrapper":
            fs = AsyncFileSystemWrapper(fs=fs, asynchronous=False)

    dirfs = DirFileSystem(root, fs, skip_instance_cache=True)
    assert dirfs.async_impl is (backend == "async_wrapper")
    assert dirfs.async_impl == fs.async_impl
    dirfs.pipe_file("file", b"data")
    assert dirfs.cat_file("file") == b"data"


@pytest.mark.asyncio
async def test_async_impl_matches_async_backend():
    from fsspec.implementations.memory import MemoryFileSystem

    fs = AsyncFileSystemWrapper(
        fs=MemoryFileSystem(skip_instance_cache=True), asynchronous=True
    )
    dirfs = DirFileSystem("/async_impl_test", fs, asynchronous=True)
    assert dirfs.async_impl is True
    await dirfs._pipe_file("async_file", b"data")
    assert await dirfs._cat_file("async_file") == b"data"


def test_dirfs(fs, asyncfs):
    DirFileSystem("path", fs)
    DirFileSystem("path", asyncfs, asynchronous=True)

    with pytest.raises(ValueError):
        DirFileSystem("path", asyncfs)

    with pytest.raises(ValueError):
        DirFileSystem("path", fs, asynchronous=True)


@pytest.mark.parametrize(
    "root, rel, full",
    [
        ("", "", ""),
        ("", "foo", "foo"),
        ("root", "", "root"),
        ("root", "foo", "root/foo"),
        ("/root", "", "/root"),
        ("/root", "foo", "/root/foo"),
    ],
)
def test_path(fs, root, rel, full):
    dirfs = DirFileSystem(root, fs)
    assert dirfs._join(rel) == full
    assert dirfs._relpath(full) == rel


@pytest.mark.parametrize(
    "root, rel, full",
    [
        ("/root", "foo", "root/foo"),
        ("/root", "", "root"),
    ],
)
def test_path_no_leading_slash(fs, root, rel, full):
    dirfs = DirFileSystem(root, fs)
    assert dirfs._relpath(full) == rel


@pytest.mark.parametrize(
    "path",
    ["..", "../", "../secret", "foo/../..", "foo/../../secret", "/../secret"],
)
def test_join_rejects_escape_local(tmp_path, path):
    dirfs = DirFileSystem(str(tmp_path), LocalFileSystem())
    with pytest.raises(ValueError):
        dirfs._join(path)


def _wrap_local(wrapper, tmp_path):
    from fsspec.implementations.cached import (
        CachingFileSystem,
        SimpleCacheFileSystem,
        WholeFileCacheFileSystem,
    )

    local = LocalFileSystem()
    cache = str(tmp_path / "cache")
    return {
        "async_wrapper": lambda: AsyncFileSystemWrapper(local, asynchronous=False),
        "dir": lambda: DirFileSystem("/", local),
        "blockcache": lambda: CachingFileSystem(fs=local, cache_storage=cache),
        "filecache": lambda: WholeFileCacheFileSystem(fs=local, cache_storage=cache),
        "simplecache": lambda: SimpleCacheFileSystem(fs=local, cache_storage=cache),
        "nested": lambda: AsyncFileSystemWrapper(
            DirFileSystem("/", local), asynchronous=False
        ),
    }[wrapper]()


WRAPPERS = ["async_wrapper", "dir", "blockcache", "filecache", "simplecache", "nested"]


@pytest.mark.parametrize("wrapper", WRAPPERS)
def test_join_rejects_escape_wrapped_local(tmp_path, wrapper):
    # wrappers pass ".." through to the local filesystem, which resolves it
    # against the real directory tree, so the root must still be enforced
    root = tmp_path / "root"
    root.mkdir()
    (tmp_path / "secret").write_bytes(b"secret")
    dirfs = DirFileSystem(str(root), _wrap_local(wrapper, tmp_path))
    with pytest.raises(ValueError, match="escapes"):
        dirfs.cat_file("../secret")
    assert dirfs._join("foo/../bar") == f"{dirfs.path}/foo/../bar"


@pytest.mark.asyncio
async def test_join_rejects_escape_async_wrapped_local(tmp_path):
    fs = AsyncFileSystemWrapper(LocalFileSystem(), asynchronous=True)
    dirfs = DirFileSystem(str(tmp_path), fs, asynchronous=True)
    with pytest.raises(ValueError, match="escapes"):
        await dirfs._cat_file("../secret")


def test_join_rejects_escape_of_outer_root_over_inner_dirfs(tmp_path):
    # the outer root must hold even though the inner root is wider
    (tmp_path / "outer").mkdir()
    (tmp_path / "secret").write_bytes(b"secret")
    inner = DirFileSystem(str(tmp_path), LocalFileSystem())
    outer = DirFileSystem("outer", inner)
    with pytest.raises(ValueError, match="escapes"):
        outer.cat_file("../secret")


@pytest.mark.parametrize("path", ["../secret", ".."])
def test_join_keeps_dotdot_for_wrapped_non_local(m, path):
    # ".." stays a literal path part when the innermost filesystem is not local
    wrapped = AsyncFileSystemWrapper(DirFileSystem("/", m), asynchronous=False)
    dirfs = DirFileSystem("root", wrapped)
    assert dirfs._join(path) == f"root/{path}"


@pytest.mark.parametrize("path", ["foo", "foo/bar", "foo/../bar"])
def test_join_allows_internal_local(tmp_path, path):
    dirfs = DirFileSystem(str(tmp_path), LocalFileSystem())
    assert dirfs._join(path) == f"{dirfs.path}/{path}"


@pytest.mark.parametrize("path", ["../secret", "foo/../../secret", ".."])
def test_join_keeps_dotdot_for_non_local(fs, path):
    # ".." is only special on local-style filesystems; elsewhere it is a
    # legitimate path part and must not be rejected.
    dirfs = DirFileSystem("root", fs)
    assert dirfs._join(path) == f"root/{path}"


def test_join_preserves_trailing_slash(tmp_path):
    # a trailing slash requests "copy the contents" in bulk operations
    # (docs/source/copying.rst), so it must survive the join
    dirfs = DirFileSystem(str(tmp_path), LocalFileSystem())
    assert dirfs._join("foo/") == f"{dirfs.path}/foo/"


def test_get_directory_contents_to_existing_directory(tmp_path):
    # https://github.com/fsspec/filesystem_spec/issues/1851: without the
    # trailing slash preserved, the second get() nests a fresh copy inside
    # the existing target instead of copying the contents (copying.rst 1e)
    source = tmp_path / "source"
    (source / "dir").mkdir(parents=True)
    (source / "dir" / "file.txt").write_text("data")
    target = tmp_path / "target"
    target.mkdir()

    dirfs = DirFileSystem(str(source), LocalFileSystem())
    for _ in range(2):
        dirfs.get("dir/", str(target / "dir"), recursive=True)

    assert (target / "dir" / "file.txt").is_file()
    assert not (target / "dir" / "dir").exists()


def test_sep(mocker, dirfs):
    sep = mocker.Mock()
    dirfs.fs.sep = sep
    assert dirfs.sep == sep


@pytest.mark.asyncio
async def test_set_session(mocker, adirfs):
    adirfs.fs.set_session = mocker.AsyncMock()
    assert (
        await adirfs.set_session(*ARGS, **KWARGS) == adirfs.fs.set_session.return_value
    )
    adirfs.fs.set_session.assert_called_once_with(*ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_rm_file(adirfs):
    await adirfs._rm_file("file", **KWARGS)
    adirfs.fs._rm_file.assert_called_once_with(f"{PATH}/file", **KWARGS)


def test_rm_file(dirfs):
    dirfs.rm_file("file", **KWARGS)
    dirfs.fs.rm_file.assert_called_once_with("path/to/dir/file", **KWARGS)


@pytest.mark.asyncio
async def test_async_rm(adirfs):
    await adirfs._rm("file", *ARGS, **KWARGS)
    adirfs.fs._rm.assert_called_once_with("path/to/dir/file", *ARGS, **KWARGS)


def test_rm(dirfs):
    dirfs.rm("file", *ARGS, **KWARGS)
    dirfs.fs.rm.assert_called_once_with("path/to/dir/file", *ARGS, **KWARGS)


def test_delete(dirfs):
    dirfs.delete("file", recursive=True, maxdepth=2)
    dirfs.fs.delete.assert_called_once_with(
        "path/to/dir/file", recursive=True, maxdepth=2
    )


@pytest.mark.asyncio
async def test_async_cp_file(adirfs):
    await adirfs._cp_file("one", "two", **KWARGS)
    adirfs.fs._cp_file.assert_called_once_with(f"{PATH}/one", f"{PATH}/two", **KWARGS)


def test_cp_file(dirfs):
    dirfs.cp_file("one", "two", **KWARGS)
    dirfs.fs.cp_file.assert_called_once_with(f"{PATH}/one", f"{PATH}/two", **KWARGS)


@pytest.mark.asyncio
async def test_async_copy(adirfs):
    await adirfs._copy("one", "two", *ARGS, **KWARGS)
    adirfs.fs._copy.assert_called_once_with(
        f"{PATH}/one", f"{PATH}/two", *ARGS, **KWARGS
    )


def test_copy(dirfs):
    dirfs.copy("one", "two", *ARGS, **KWARGS)
    dirfs.fs.copy.assert_called_once_with(f"{PATH}/one", f"{PATH}/two", *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_pipe(adirfs):
    await adirfs._pipe("file", *ARGS, **KWARGS)
    adirfs.fs._pipe.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


def test_pipe(dirfs):
    dirfs.pipe("file", *ARGS, **KWARGS)
    dirfs.fs.pipe.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


def test_pipe_dict(dirfs):
    dirfs.pipe({"file": b"foo"}, *ARGS, **KWARGS)
    dirfs.fs.pipe.assert_called_once_with({f"{PATH}/file": b"foo"}, *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_pipe_file(adirfs):
    await adirfs._pipe_file("file", *ARGS, **KWARGS)
    adirfs.fs._pipe_file.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


def test_pipe_file(dirfs):
    dirfs.pipe_file("file", *ARGS, **KWARGS)
    dirfs.fs.pipe_file.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


def test_write_text(dirfs):
    dirfs.write_text("file", "value", encoding="utf-8", newline="\n")
    dirfs.fs.write_text.assert_called_once_with(
        "path/to/dir/file", "value", encoding="utf-8", errors=None, newline="\n"
    )


@pytest.mark.asyncio
async def test_async_cat_file(adirfs):
    assert (
        await adirfs._cat_file("file", *ARGS, **KWARGS)
        == adirfs.fs._cat_file.return_value
    )
    adirfs.fs._cat_file.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


def test_cat_file(dirfs):
    assert dirfs.cat_file("file", *ARGS, **KWARGS) == dirfs.fs.cat_file.return_value
    dirfs.fs.cat_file.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_cat(adirfs):
    assert await adirfs._cat("file", *ARGS, **KWARGS) == adirfs.fs._cat.return_value
    adirfs.fs._cat.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


def test_cat(dirfs):
    assert dirfs.cat("file", *ARGS, **KWARGS) == dirfs.fs.cat.return_value
    dirfs.fs.cat.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_cat_list(adirfs):
    adirfs.fs._cat.return_value = {f"{PATH}/one": "foo", f"{PATH}/two": "bar"}
    assert await adirfs._cat(["one", "two"], *ARGS, **KWARGS) == {
        "one": "foo",
        "two": "bar",
    }
    adirfs.fs._cat.assert_called_once_with(
        [f"{PATH}/one", f"{PATH}/two"], *ARGS, **KWARGS
    )


def test_cat_list(dirfs):
    dirfs.fs.cat.return_value = {f"{PATH}/one": "foo", f"{PATH}/two": "bar"}
    assert dirfs.cat(["one", "two"], *ARGS, **KWARGS) == {"one": "foo", "two": "bar"}
    dirfs.fs.cat.assert_called_once_with(
        [f"{PATH}/one", f"{PATH}/two"], *ARGS, **KWARGS
    )


@pytest.mark.asyncio
async def test_async_put_file(adirfs):
    await adirfs._put_file("local", "file", **KWARGS)
    adirfs.fs._put_file.assert_called_once_with("local", f"{PATH}/file", **KWARGS)


def test_put_file(dirfs):
    dirfs.put_file("local", "file", **KWARGS)
    dirfs.fs.put_file.assert_called_once_with("local", f"{PATH}/file", **KWARGS)


@pytest.mark.asyncio
async def test_async_put(adirfs):
    await adirfs._put("local", "file", **KWARGS)
    adirfs.fs._put.assert_called_once_with("local", f"{PATH}/file", **KWARGS)


def test_put(dirfs):
    dirfs.put("local", "file", **KWARGS)
    dirfs.fs.put.assert_called_once_with("local", f"{PATH}/file", **KWARGS)


@pytest.mark.asyncio
async def test_async_get_file(adirfs):
    await adirfs._get_file("file", "local", **KWARGS)
    adirfs.fs._get_file.assert_called_once_with(f"{PATH}/file", "local", **KWARGS)


def test_get_file(dirfs):
    dirfs.get_file("file", "local", **KWARGS)
    dirfs.fs.get_file.assert_called_once_with(f"{PATH}/file", "local", **KWARGS)


@pytest.mark.asyncio
async def test_async_get(adirfs):
    await adirfs._get("file", "local", **KWARGS)
    adirfs.fs._get.assert_called_once_with(f"{PATH}/file", "local", **KWARGS)


def test_get(dirfs):
    dirfs.get("file", "local", **KWARGS)
    dirfs.fs.get.assert_called_once_with(f"{PATH}/file", "local", **KWARGS)


@pytest.mark.asyncio
async def test_async_isfile(adirfs):
    assert await adirfs._isfile("file") == adirfs.fs._isfile.return_value
    adirfs.fs._isfile.assert_called_once_with(f"{PATH}/file")


def test_isfile(dirfs):
    assert dirfs.isfile("file") == dirfs.fs.isfile.return_value
    dirfs.fs.isfile.assert_called_once_with(f"{PATH}/file")


@pytest.mark.asyncio
async def test_async_isdir(adirfs):
    assert await adirfs._isdir("file") == adirfs.fs._isdir.return_value
    adirfs.fs._isdir.assert_called_once_with(f"{PATH}/file")


def test_isdir(dirfs):
    assert dirfs.isdir("file") == dirfs.fs.isdir.return_value
    dirfs.fs.isdir.assert_called_once_with(f"{PATH}/file")


@pytest.mark.asyncio
async def test_async_size(adirfs):
    assert await adirfs._size("file") == adirfs.fs._size.return_value
    adirfs.fs._size.assert_called_once_with(f"{PATH}/file")


def test_size(dirfs):
    assert dirfs.size("file") == dirfs.fs.size.return_value
    dirfs.fs.size.assert_called_once_with(f"{PATH}/file")


@pytest.mark.asyncio
async def test_async_sizes(adirfs):
    assert await adirfs._sizes(["file1", "file2"]) == adirfs.fs._sizes.return_value
    adirfs.fs._sizes.assert_called_once_with([f"{PATH}/file1", f"{PATH}/file2"])


def test_sizes(dirfs):
    assert dirfs.sizes(["file1", "file2"]) == dirfs.fs.sizes.return_value
    dirfs.fs.sizes.assert_called_once_with([f"{PATH}/file1", f"{PATH}/file2"])


@pytest.mark.asyncio
async def test_async_cat_ranges(adirfs):
    assert (
        await adirfs._cat_ranges(["file"], [0], [2], *ARGS, **KWARGS)
        == adirfs.fs._cat_ranges.return_value
    )
    adirfs.fs._cat_ranges.assert_called_once_with(
        [f"{PATH}/file"], [0], [2], *ARGS, **KWARGS
    )


def test_cat_ranges(dirfs):
    assert (
        dirfs.cat_ranges(["file"], [0], [2], *ARGS, **KWARGS)
        == dirfs.fs.cat_ranges.return_value
    )
    dirfs.fs.cat_ranges.assert_called_once_with(
        [f"{PATH}/file"], [0], [2], *ARGS, **KWARGS
    )


def test_sizes_and_cat_ranges_over_sync_filesystem(tmp_path):
    # A sync filesystem has no _size or _cat_file coroutines, so the inherited
    # AsyncFileSystem versions of these methods broke: sizes raised
    # AttributeError and cat_ranges returned the exceptions as results.
    (tmp_path / "a.txt").write_bytes(b"hello")
    (tmp_path / "b.txt").write_bytes(b"world!")
    dirfs = DirFileSystem(str(tmp_path), LocalFileSystem())

    assert dirfs.sizes(["a.txt", "b.txt"]) == [5, 6]
    assert dirfs.cat_ranges(["a.txt", "b.txt"], [0, 1], [2, 3]) == [b"he", b"or"]


def test_invalidate_cache(dirfs):
    dirfs.invalidate_cache("file")
    dirfs.fs.invalidate_cache.assert_called_once_with(f"{PATH}/file")


def test_invalidate_cache_without_path(dirfs):
    dirfs.invalidate_cache()
    dirfs.fs.invalidate_cache.assert_called_once_with(PATH)


def test_invalidate_cache_without_path_or_root(make_dirfs, fs):
    dirfs = DirFileSystem("", fs)
    dirfs.invalidate_cache()
    fs.invalidate_cache.assert_called_once_with(None)


def test_ukey(dirfs):
    assert dirfs.ukey("file") == dirfs.fs.ukey.return_value
    dirfs.fs.ukey.assert_called_once_with(f"{PATH}/file")


def test_checksum(dirfs):
    assert dirfs.checksum("file") == dirfs.fs.checksum.return_value
    dirfs.fs.checksum.assert_called_once_with(f"{PATH}/file")


@pytest.mark.asyncio
async def test_async_exists(adirfs):
    assert await adirfs._exists("file") == adirfs.fs._exists.return_value
    adirfs.fs._exists.assert_called_once_with(f"{PATH}/file")


def test_exists(dirfs):
    assert dirfs.exists("file") == dirfs.fs.exists.return_value
    dirfs.fs.exists.assert_called_once_with(f"{PATH}/file")


@pytest.mark.asyncio
async def test_async_info(adirfs):
    adirfs.fs._info.return_value = {"name": f"{PATH}/file", "foo": "bar"}
    assert await adirfs._info("file", **KWARGS) == {"name": "file", "foo": "bar"}
    adirfs.fs._info.assert_called_once_with(f"{PATH}/file", **KWARGS)


def test_info(dirfs):
    dirfs.fs.info.return_value = {"name": f"{PATH}/file", "foo": "bar"}
    assert dirfs.info("file", **KWARGS) == {"name": "file", "foo": "bar"}
    dirfs.fs.info.assert_called_once_with(f"{PATH}/file", **KWARGS)


@pytest.mark.asyncio
async def test_async_ls(adirfs):
    adirfs.fs._ls.return_value = [f"{PATH}/file"]
    assert await adirfs._ls("file", detail=False, **KWARGS) == ["file"]
    adirfs.fs._ls.assert_called_once_with(f"{PATH}/file", detail=False, **KWARGS)


def test_ls(dirfs):
    dirfs.fs.ls.return_value = [f"{PATH}/file"]
    assert dirfs.ls("file", detail=False, **KWARGS) == ["file"]
    dirfs.fs.ls.assert_called_once_with(f"{PATH}/file", detail=False, **KWARGS)


@pytest.mark.asyncio
async def test_async_ls_detail(adirfs):
    adirfs.fs._ls.return_value = [{"name": f"{PATH}/file", "foo": "bar"}]
    assert await adirfs._ls("file", detail=True, **KWARGS) == [
        {"name": "file", "foo": "bar"}
    ]
    adirfs.fs._ls.assert_called_once_with(f"{PATH}/file", detail=True, **KWARGS)


def test_ls_detail(dirfs):
    dirfs.fs.ls.return_value = [{"name": f"{PATH}/file", "foo": "bar"}]
    assert dirfs.ls("file", detail=True, **KWARGS) == [{"name": "file", "foo": "bar"}]
    dirfs.fs.ls.assert_called_once_with(f"{PATH}/file", detail=True, **KWARGS)


@pytest.mark.asyncio
async def test_async_walk(adirfs, mocker):
    async def _walk(path, *args, **kwargs):
        yield (f"{PATH}/root", ["foo", "bar"], ["baz", "qux"])

    adirfs.fs._walk = mocker.MagicMock()
    adirfs.fs._walk.side_effect = _walk

    actual = [entry async for entry in adirfs._walk("root", *ARGS, **KWARGS)]
    assert actual == [("root", ["foo", "bar"], ["baz", "qux"])]
    adirfs.fs._walk.assert_called_once_with(f"{PATH}/root", *ARGS, **KWARGS)


def test_walk(dirfs):
    if dirfs.fs.async_impl:
        pytest.skip()
    else:
        dirfs.fs.walk.return_value = iter(
            [(f"{PATH}/root", ["foo", "bar"], ["baz", "qux"])]
        )

    assert list(dirfs.walk("root", *ARGS, **KWARGS)) == [
        ("root", ["foo", "bar"], ["baz", "qux"])
    ]
    dirfs.fs.walk.assert_called_once_with(f"{PATH}/root", *ARGS, **KWARGS)


def test_walk_detail(dirfs):
    dir_info = {"name": f"{PATH}/root/foo", "type": "directory"}
    file_info = {"name": f"{PATH}/root/baz", "type": "file"}
    dirfs.fs.walk.return_value = iter(
        [
            (
                f"{PATH}/root",
                {"foo": dir_info},
                {"baz": file_info},
            )
        ]
    )

    assert list(dirfs.walk("root", detail=True)) == [
        (
            "root",
            {"foo": {"name": "root/foo", "type": "directory"}},
            {"baz": {"name": "root/baz", "type": "file"}},
        )
    ]
    assert dir_info["name"] == f"{PATH}/root/foo"
    assert file_info["name"] == f"{PATH}/root/baz"


@pytest.mark.parametrize("detail", [False, True])
def test_walk_prune(m, detail):
    m.pipe({"/root/keep/data.csv": b"data", "/root/skip/data.csv": b"skip"})
    dirfs = DirFileSystem("/root", m)

    visited = []
    for root, dirs, files in dirfs.walk("", detail=detail):
        if "skip" in dirs:
            if detail:
                del dirs["skip"]
            else:
                dirs.remove("skip")
        visited.append(root)

    assert visited == ["", "keep"]


@pytest.mark.asyncio
@pytest.mark.parametrize("detail", [False, True])
async def test_async_walk_prune(m, detail):
    m.pipe({"/root/keep/data.csv": b"data", "/root/skip/data.csv": b"skip"})
    fs = AsyncFileSystemWrapper(fs=m, asynchronous=True)
    dirfs = DirFileSystem("/root", fs, asynchronous=True)

    visited = []
    async for root, dirs, files in dirfs._walk("", detail=detail):
        if "skip" in dirs:
            if detail:
                del dirs["skip"]
            else:
                dirs.remove("skip")
        visited.append(root)

    assert visited == ["", "keep"]


@pytest.mark.asyncio
async def test_async_walk_detail(adirfs, mocker):
    async def _walk(path, *args, **kwargs):
        yield (
            f"{PATH}/root",
            {"foo": {"name": f"{PATH}/root/foo", "type": "directory"}},
            {"baz": {"name": f"{PATH}/root/baz", "type": "file"}},
        )

    adirfs.fs._walk = mocker.MagicMock()
    adirfs.fs._walk.side_effect = _walk

    actual = [entry async for entry in adirfs._walk("root", detail=True)]
    assert actual == [
        (
            "root",
            {"foo": {"name": "root/foo", "type": "directory"}},
            {"baz": {"name": "root/baz", "type": "file"}},
        )
    ]


@pytest.mark.asyncio
async def test_async_glob(adirfs):
    adirfs.fs._glob.return_value = [f"{PATH}/one", f"{PATH}/two"]
    assert await adirfs._glob("*", **KWARGS) == ["one", "two"]
    adirfs.fs._glob.assert_called_once_with(f"{PATH}/*", **KWARGS)


def test_glob(dirfs):
    dirfs.fs.glob.return_value = [f"{PATH}/one", f"{PATH}/two"]
    assert dirfs.glob("*", **KWARGS) == ["one", "two"]
    dirfs.fs.glob.assert_called_once_with(f"{PATH}/*", **KWARGS)


def test_glob_with_protocol(dirfs):
    dirfs.fs.glob.return_value = [f"{PATH}/one", f"{PATH}/two"]
    assert dirfs.glob("dir://*", **KWARGS) == ["one", "two"]
    dirfs.fs.glob.assert_called_once_with(f"{PATH}/*", **KWARGS)


@pytest.mark.asyncio
async def test_async_glob_detail(adirfs):
    adirfs.fs._glob.return_value = {
        f"{PATH}/one": {"name": f"{PATH}/one", "foo": "bar"},
        f"{PATH}/two": {"name": f"{PATH}/two", "baz": "qux"},
    }
    assert await adirfs._glob("*", detail=True, **KWARGS) == {
        "one": {"name": "one", "foo": "bar"},
        "two": {"name": "two", "baz": "qux"},
    }
    for name, info in adirfs.fs._glob.return_value.items():
        assert info["name"] == name
    adirfs.fs._glob.assert_called_once_with(f"{PATH}/*", detail=True, **KWARGS)


def test_glob_detail(dirfs):
    dirfs.fs.glob.return_value = {
        f"{PATH}/one": {"name": f"{PATH}/one", "foo": "bar"},
        f"{PATH}/two": {"name": f"{PATH}/two", "baz": "qux"},
    }
    assert dirfs.glob("*", detail=True, **KWARGS) == {
        "one": {"name": "one", "foo": "bar"},
        "two": {"name": "two", "baz": "qux"},
    }
    for name, info in dirfs.fs.glob.return_value.items():
        assert info["name"] == name
    dirfs.fs.glob.assert_called_once_with(f"{PATH}/*", detail=True, **KWARGS)


@pytest.mark.asyncio
async def test_async_du(adirfs):
    adirfs.fs._du.return_value = 1234
    assert await adirfs._du("file", *ARGS, **KWARGS) == 1234
    adirfs.fs._du.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


def test_du(dirfs):
    dirfs.fs.du.return_value = 1234
    assert dirfs.du("file", *ARGS, **KWARGS) == 1234
    dirfs.fs.du.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_du_granular(adirfs):
    adirfs.fs._du.return_value = {f"{PATH}/dir/one": 1, f"{PATH}/dir/two": 2}
    assert await adirfs._du("dir", *ARGS, total=False, **KWARGS) == {
        "dir/one": 1,
        "dir/two": 2,
    }
    adirfs.fs._du.assert_called_once_with(f"{PATH}/dir", *ARGS, total=False, **KWARGS)


def test_du_granular(dirfs):
    dirfs.fs.du.return_value = {f"{PATH}/dir/one": 1, f"{PATH}/dir/two": 2}
    assert dirfs.du("dir", *ARGS, total=False, **KWARGS) == {"dir/one": 1, "dir/two": 2}
    dirfs.fs.du.assert_called_once_with(f"{PATH}/dir", *ARGS, total=False, **KWARGS)


@pytest.mark.asyncio
async def test_async_find(adirfs):
    adirfs.fs._find.return_value = [f"{PATH}/dir/one", f"{PATH}/dir/two"]
    assert await adirfs._find("dir", *ARGS, **KWARGS) == ["dir/one", "dir/two"]
    adirfs.fs._find.assert_called_once_with(f"{PATH}/dir", *ARGS, **KWARGS)


def test_find(dirfs):
    dirfs.fs.find.return_value = [f"{PATH}/dir/one", f"{PATH}/dir/two"]
    assert dirfs.find("dir", *ARGS, **KWARGS) == ["dir/one", "dir/two"]
    dirfs.fs.find.assert_called_once_with(f"{PATH}/dir", *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_find_detail(adirfs):
    adirfs.fs._find.return_value = {
        f"{PATH}/dir/one": {"name": f"{PATH}/dir/one", "foo": "bar"},
        f"{PATH}/dir/two": {"name": f"{PATH}/dir/two", "baz": "qux"},
    }
    assert await adirfs._find("dir", *ARGS, detail=True, **KWARGS) == {
        "dir/one": {"name": "dir/one", "foo": "bar"},
        "dir/two": {"name": "dir/two", "baz": "qux"},
    }
    for name, info in adirfs.fs._find.return_value.items():
        assert info["name"] == name
    adirfs.fs._find.assert_called_once_with(f"{PATH}/dir", *ARGS, detail=True, **KWARGS)


def test_find_detail(dirfs):
    dirfs.fs.find.return_value = {
        f"{PATH}/dir/one": {"name": f"{PATH}/dir/one", "foo": "bar"},
        f"{PATH}/dir/two": {"name": f"{PATH}/dir/two", "baz": "qux"},
    }
    assert dirfs.find("dir", *ARGS, detail=True, **KWARGS) == {
        "dir/one": {"name": "dir/one", "foo": "bar"},
        "dir/two": {"name": "dir/two", "baz": "qux"},
    }
    for name, info in dirfs.fs.find.return_value.items():
        assert info["name"] == name
    dirfs.fs.find.assert_called_once_with(f"{PATH}/dir", *ARGS, detail=True, **KWARGS)


@pytest.mark.asyncio
async def test_async_expand_path(adirfs):
    adirfs.fs._expand_path.return_value = [f"{PATH}/file"]
    assert await adirfs._expand_path("*", *ARGS, **KWARGS) == ["file"]
    adirfs.fs._expand_path.assert_called_once_with(f"{PATH}/*", *ARGS, **KWARGS)


def test_expand_path(dirfs):
    dirfs.fs.expand_path.return_value = [f"{PATH}/file"]
    assert dirfs.expand_path("*", *ARGS, **KWARGS) == ["file"]
    dirfs.fs.expand_path.assert_called_once_with(f"{PATH}/*", *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_expand_path_list(adirfs):
    adirfs.fs._expand_path.return_value = [f"{PATH}/1file", f"{PATH}/2file"]
    assert await adirfs._expand_path(["1*", "2*"], *ARGS, **KWARGS) == [
        "1file",
        "2file",
    ]
    adirfs.fs._expand_path.assert_called_once_with(
        [f"{PATH}/1*", f"{PATH}/2*"], *ARGS, **KWARGS
    )


def test_expand_path_list(dirfs):
    dirfs.fs.expand_path.return_value = [f"{PATH}/1file", f"{PATH}/2file"]
    assert dirfs.expand_path(["1*", "2*"], *ARGS, **KWARGS) == ["1file", "2file"]
    dirfs.fs.expand_path.assert_called_once_with(
        [f"{PATH}/1*", f"{PATH}/2*"], *ARGS, **KWARGS
    )


@pytest.mark.asyncio
async def test_async_mkdir(adirfs):
    await adirfs._mkdir("dir", *ARGS, **KWARGS)
    adirfs.fs._mkdir.assert_called_once_with(f"{PATH}/dir", *ARGS, **KWARGS)


def test_mkdir(dirfs):
    dirfs.mkdir("dir", *ARGS, **KWARGS)
    dirfs.fs.mkdir.assert_called_once_with(f"{PATH}/dir", *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_async_makedirs(adirfs):
    await adirfs._makedirs("dir", *ARGS, **KWARGS)
    adirfs.fs._makedirs.assert_called_once_with(f"{PATH}/dir", *ARGS, **KWARGS)


def test_makedirs(dirfs):
    dirfs.makedirs("dir", *ARGS, **KWARGS)
    dirfs.fs.makedirs.assert_called_once_with(f"{PATH}/dir", *ARGS, **KWARGS)


def test_rmdir(mocker, dirfs):
    dirfs.fs.rmdir = mocker.Mock()
    dirfs.rmdir("dir")
    dirfs.fs.rmdir.assert_called_once_with(f"{PATH}/dir")


def test_mv(mocker, dirfs):
    dirfs.fs.mv = mocker.Mock()
    dirfs.mv("one", "two", **KWARGS)
    dirfs.fs.mv.assert_called_once_with(f"{PATH}/one", f"{PATH}/two", **KWARGS)


def test_touch(mocker, dirfs):
    dirfs.fs.touch = mocker.Mock()
    dirfs.touch("file", **KWARGS)
    dirfs.fs.touch.assert_called_once_with(f"{PATH}/file", **KWARGS)


def test_created(mocker, dirfs):
    dirfs.fs.created = mocker.Mock(return_value="date")
    assert dirfs.created("file") == "date"
    dirfs.fs.created.assert_called_once_with(f"{PATH}/file")


def test_modified(mocker, dirfs):
    dirfs.fs.modified = mocker.Mock(return_value="date")
    assert dirfs.modified("file") == "date"
    dirfs.fs.modified.assert_called_once_with(f"{PATH}/file")


def test_sign(mocker, dirfs):
    dirfs.fs.sign = mocker.Mock(return_value="url")
    assert dirfs.sign("file", *ARGS, **KWARGS) == "url"
    dirfs.fs.sign.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


@pytest.mark.asyncio
async def test_open_async(mocker, adirfs):
    adirfs.fs.open_async = mocker.AsyncMock()
    assert (
        await adirfs.open_async("file", *ARGS, **KWARGS)
        == adirfs.fs.open_async.return_value
    )
    adirfs.fs.open_async.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


def test_open(mocker, dirfs):
    dirfs.fs.open = mocker.Mock()
    assert dirfs.open("file", *ARGS, **KWARGS) == dirfs.fs.open.return_value
    dirfs.fs.open.assert_called_once_with(f"{PATH}/file", *ARGS, **KWARGS)


@pytest.mark.parametrize("method, pattern", [("glob", "**/*.txt"), ("find", "")])
def test_detailed_listing_names_can_be_read(tmp_path, method, pattern):
    (tmp_path / "nested").mkdir()
    (tmp_path / "nested" / "report.txt").write_bytes(b"hello")
    dirfs = DirFileSystem(str(tmp_path), LocalFileSystem())

    listing = getattr(dirfs, method)
    details = listing(pattern, detail=True)
    assert list(details) == listing(pattern) == ["nested/report.txt"]
    for name, info in details.items():
        assert dirfs.cat_file(info["name"]) == b"hello"
        assert info["name"] == dirfs.info(name)["name"] == name
        assert info["size"] == 5
        assert info["type"] == "file"


@pytest.mark.asyncio
@pytest.mark.parametrize("method, pattern", [("_glob", "**/*.txt"), ("_find", "")])
async def test_async_detailed_listing_names_can_be_read(tmp_path, method, pattern):
    (tmp_path / "nested").mkdir()
    (tmp_path / "nested" / "report.txt").write_bytes(b"hello")
    fs = AsyncFileSystemWrapper(LocalFileSystem(), asynchronous=True)
    dirfs = DirFileSystem(tmp_path.as_posix(), fs, asynchronous=True)

    listing = getattr(dirfs, method)
    details = await listing(pattern, detail=True)
    assert list(details) == await listing(pattern) == ["nested/report.txt"]
    for name, info in details.items():
        assert await dirfs._cat_file(info["name"]) == b"hello"
        assert info["name"] == (await dirfs._info(name))["name"] == name
        assert info["size"] == 5
        assert info["type"] == "file"


def test_from_url(m):
    from fsspec.core import url_to_fs

    m.pipe("inner/file", b"data")
    fs, _ = url_to_fs("dir::memory://inner")
    assert fs.ls("", False) == ["file"]
    assert fs.ls("", True)[0]["name"] == "file"
    assert fs.cat("file") == b"data"


def test_find_detail_single_tar_file():
    with BytesIO() as data:
        with tarfile.open(fileobj=data, mode="w") as archive:
            entry = tarfile.TarInfo("root/report.txt")
            entry.size = 5
            archive.addfile(entry, BytesIO(b"hello"))
        data.seek(0)
        fs = TarFileSystem(fo=data)
        try:
            dirfs = DirFileSystem("root", fs)
            details = dirfs.find("report.txt", detail=True)
            assert list(details) == ["report.txt"]
            assert details["report.txt"]["name"] == "report.txt"
            assert details["report.txt"]["type"] == "file"
            assert details["report.txt"]["size"] == 5
            assert dirfs.cat_file(details["report.txt"]["name"]) == b"hello"
            assert fs.find("root/report.txt", detail=True) == {
                "root/report.txt": fs.info("root/report.txt")
            }
        finally:
            fs.close()


@pytest.mark.parametrize("method", ["glob", "find"])
def test_detail_without_name(dirfs, method):
    wrapped = getattr(dirfs.fs, method)
    wrapped.return_value = {f"{PATH}/file": {}}
    assert getattr(dirfs, method)("file", detail=True) == {"file": {"name": "file"}}
    assert wrapped.return_value == {f"{PATH}/file": {}}


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["_glob", "_find"])
async def test_async_detail_without_name(adirfs, method):
    wrapped = getattr(adirfs.fs, method)
    wrapped.return_value = {f"{PATH}/file": {}}
    assert await getattr(adirfs, method)("file", detail=True) == {
        "file": {"name": "file"}
    }
    assert wrapped.return_value == {f"{PATH}/file": {}}


@pytest.mark.parametrize("depth", [1, 2])
def test_local_file_passthrough(tmp_path, depth, monkeypatch):
    path = tmp_path / "data"
    path.write_bytes(b"data")
    fs = LocalFileSystem()
    for _ in range(depth):
        fs = DirFileSystem(str(tmp_path) if _ == 0 else ".", fs=fs)
    assert fs.local_file is True
    monkeypatch.setattr(
        fsspec.core,
        "open_files",
        lambda *a, **kw: OpenFiles([OpenFile(fs, "data")], fs=fs),
    )
    assert os.path.normpath(fsspec.open_local("data")) == str(path)
    assert path.read_bytes() == b"data"


@pytest.mark.parametrize("depth", [1, 2])
def test_local_file_missing_flag(depth, monkeypatch):
    fs = MemoryFileSystem()
    for _ in range(depth):
        fs = DirFileSystem("/root" if _ == 0 else ".", fs=fs)
    assert fs.local_file is False
    monkeypatch.setattr(
        fsspec.core,
        "open_files",
        lambda *a, **kw: OpenFiles([OpenFile(fs, "data")], fs=fs),
    )
    with pytest.raises(ValueError, match="attribute local_file=True"):
        fsspec.open_local("data")


def test_local_file_explicit_false():
    class NonLocalFileSystem(LocalFileSystem):
        local_file = False

    fs = DirFileSystem("/root", fs=NonLocalFileSystem())
    assert fs.local_file is False


class CustomPathLike:
    def __init__(self, path):
        self.path = path

    def __fspath__(self):
        return self.path


@pytest.fixture(params=["local", "memory"])
def pathlike_dirfs(request, tmp_path, m):
    fs = LocalFileSystem() if request.param == "local" else m
    return DirFileSystem(str(tmp_path), fs)


@pytest.mark.parametrize("path_type", [Path, CustomPathLike])
@pytest.mark.parametrize(
    "method, args, expected",
    [
        ("cat_file", (), b"data"),
        ("read_text", (), "data"),
        ("pipe_file", (b"updated",), None),
        ("write_text", ("updated",), None),
        ("info", (), None),
        ("copy", ("copy",), None),
        ("cp_file", ("copy",), None),
        ("rm", (), None),
        ("rm_file", (), None),
        ("delete", (), None),
    ],
)
def test_pathlike_operations(pathlike_dirfs, path_type, method, args, expected):
    fs = pathlike_dirfs
    fs.pipe_file("file", b"data")
    if method in {"copy", "cp_file"}:
        args = (path_type(args[0]),)
    result = getattr(fs, method)(path_type("file"), *args)
    if expected is not None:
        assert result == expected
    elif method == "info":
        assert result["name"] == "file"
        assert result["size"] == 4
    elif method in {"pipe_file", "write_text"}:
        assert fs.cat_file("file") == b"updated"
    elif method in {"copy", "cp_file"}:
        assert fs.cat_file("copy") == b"data"
    else:
        assert not fs.exists("file")


@pytest.mark.parametrize("path_type", [Path, CustomPathLike])
@pytest.mark.parametrize("container", [list, tuple])
def test_pathlike_collections(pathlike_dirfs, path_type, container):
    fs = pathlike_dirfs
    fs.pipe({path_type("a"): b"a", path_type("b"): b"b"})
    paths = container([path_type("a"), path_type("b")])
    assert fs.cat(paths) == {"a": b"a", "b": b"b"}
    fs.rm(paths)
    assert not fs.exists("a")
    assert not fs.exists("b")


@pytest.mark.asyncio
@pytest.mark.parametrize("path_type", [Path, CustomPathLike])
async def test_async_pathlike_operations(pathlike_dirfs, path_type):
    fs = DirFileSystem(
        pathlike_dirfs.path,
        AsyncFileSystemWrapper(fs=pathlike_dirfs.fs, asynchronous=True),
        asynchronous=True,
    )
    path = path_type("file")
    target = path_type("copy")
    await fs._pipe_file(path, b"data")
    assert await fs._cat_file(path) == b"data"
    assert (await fs._info(path))["name"] == "file"
    await fs._cp_file(path, target)
    assert await fs._cat_file(target) == b"data"
    await fs._rm_file(target)
    await fs._pipe({target: b"copy"})
    assert await fs._cat([path, target]) == {"file": b"data", "copy": b"copy"}
    await fs._rm((path, target))
    assert not await fs._exists(path)
    assert not await fs._exists(target)


@pytest.mark.parametrize("path_type", [str, Path, CustomPathLike])
def test_pathlike_join_semantics(pathlike_dirfs, path_type):
    fs = pathlike_dirfs
    assert fs._join(path_type("file")) == fs._join("file")
    path = path_type("foo/../file")
    assert fs._join(path) == fs._join(os.fspath(path))
    if isinstance(fs.fs, LocalFileSystem):
        with pytest.raises(ValueError, match="escapes"):
            fs._join(path_type(".."))
    else:
        path = path_type("../file")
        assert fs._join(path) == fs._join(os.fspath(path))


@pytest.mark.parametrize("path", ["", "dir://file", "file/", "dir://file/"])
def test_custom_pathlike_join_spelling(pathlike_dirfs, path):
    fs = pathlike_dirfs
    assert fs._join(CustomPathLike(path)) == fs._join(path)


def test_join_bytes_still_unsupported(pathlike_dirfs):
    with pytest.raises(TypeError):
        pathlike_dirfs._join(b"file")


class _ProtocolFileSystem(AbstractFileSystem):
    """A recording filesystem that only claims to speak a protocol."""

    def __init__(self, protocol, wrapped=None, target_protocol=None):
        super().__init__()
        self.protocol = protocol
        self.fs = wrapped
        self.target_protocol = target_protocol
        self.calls = []

    def ls(self, path, detail=True, **kwargs):
        self.calls.append(path)
        return []


@pytest.mark.parametrize(
    "protocol",
    ["ftp", "github", "http", "https", "jupyter", "sftp", "smb", "ssh", "webhdfs"],
)
def test_dotdot_escape_rejected_for_resolving_backends(protocol):
    backend = _ProtocolFileSystem(protocol)
    dirfs = DirFileSystem(path="root", fs=backend)
    with pytest.raises(ValueError, match="escapes the"):
        dirfs.ls("../outside")
    assert backend.calls == []
    # ".." that stays within the root is still passed through
    assert dirfs.ls("a/../b") == []
    assert backend.calls == ["root/a/../b"]


def test_dotdot_escape_rejected_behind_pass_through_wrapper():
    backend = _ProtocolFileSystem("sftp")
    wrapper = _ProtocolFileSystem("wrapper", wrapped=backend)
    dirfs = DirFileSystem(path="root", fs=wrapper)
    with pytest.raises(ValueError, match="escapes the"):
        dirfs.ls("../outside")


def test_dotdot_escape_rejected_for_target_protocol():
    # e.g. a Dask client filesystem: the target exists only on workers
    wrapper = _ProtocolFileSystem("dask", target_protocol="sftp")
    dirfs = DirFileSystem(path="root", fs=wrapper)
    with pytest.raises(ValueError, match="escapes the"):
        dirfs.ls("../outside")


@pytest.mark.parametrize("protocol", ["libarchive", "reference", "tar", "zip"])
def test_dotdot_not_unwrapped_for_literal_backends(protocol):
    # the wrapped filesystem holds archive/reference data; user paths
    # are literal keys, so ".." cannot escape through it
    backend = _ProtocolFileSystem(protocol, wrapped=LocalFileSystem())
    dirfs = DirFileSystem(path="root", fs=backend)
    assert dirfs.ls("../outside") == []
    assert backend.calls == ["root/../outside"]


def test_dotdot_escape_rejected_for_generic_file_root(tmp_path):
    # GenericFileSystem has no wrapped filesystem to unwrap; it
    # dispatches on the protocol of the root, here the local one
    root = tmp_path / "in"
    root.mkdir()
    (root / "ok.txt").write_bytes(b"inside")
    (tmp_path / "secret.txt").write_bytes(b"outside")
    dirfs = DirFileSystem(
        path=f"file://{root}", fs=GenericFileSystem(default_method="current")
    )
    assert dirfs.cat_file("ok.txt") == b"inside"
    with pytest.raises(ValueError, match="escapes the"):
        dirfs.cat_file("../secret.txt")


def test_dotdot_literal_for_generic_memory_root():
    # the same dispatch to a literal-key backend is unchanged
    mem = MemoryFileSystem()
    mem.store.clear()
    dirfs = DirFileSystem(
        path="memory://generic-root", fs=GenericFileSystem(default_method="current")
    )
    dirfs.pipe_file("../outside", b"literal")
    assert mem.cat_file("/generic-root/../outside") == b"literal"
