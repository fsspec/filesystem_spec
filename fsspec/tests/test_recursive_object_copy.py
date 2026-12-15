import pytest

from fsspec.asyn import AsyncFileSystem
from fsspec.implementations.dirfs import DirFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.spec import AbstractFileSystem


class ObjectStoreMemoryFS(MemoryFileSystem):
    """Model a store whose virtual directories are not copyable objects."""

    def cp_file(self, path1, path2, **kwargs):
        if self.isdir(path1) or path1.endswith("broken"):
            raise FileNotFoundError(path1)
        super().cp_file(path1, path2, **kwargs)


class AsyncObjectStoreFS(AsyncFileSystem):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.store = ObjectStoreMemoryFS()

    async def _ls(self, path, detail=True, **kwargs):
        return self.store.ls(path, detail=detail, **kwargs)

    async def _info(self, path, **kwargs):
        return self.store.info(path, **kwargs)

    async def _cp_file(self, path1, path2, **kwargs):
        return self.store.cp_file(path1, path2, **kwargs)

    async def _makedirs(self, path, exist_ok=False):
        return self.store.makedirs(path, exist_ok=exist_ok)

    async def _rm_file(self, path, **kwargs):
        if self.store.isfile(path):
            self.store.rm_file(path)


@pytest.fixture(params=[ObjectStoreMemoryFS, AsyncObjectStoreFS])
def object_store(request):
    fs = request.param(skip_instance_cache=True)
    store = fs.store if isinstance(fs, AsyncObjectStoreFS) else fs
    store.store.clear()
    store.pseudo_dirs[:] = [""]
    yield fs, store
    store.store.clear()
    store.pseudo_dirs[:] = [""]


@pytest.mark.parametrize("operation", ["copy", "mv"])
def test_recursive_object_copy(object_store, operation):
    fs, store = object_store
    store.pipe({"/src/a": b"a", "/src/sub/b": b"b"})
    getattr(fs, operation)(
        "/src",
        "/dst",
        recursive=True,
        **({"on_error": "raise"} if operation == "copy" else {}),
    )
    assert store.cat("/dst/a") == b"a"
    assert store.cat("/dst/sub/b") == b"b"
    assert store.exists("/src/a") == (operation == "copy")


def test_recursive_move_retains_source_on_copy_failure(object_store):
    fs, store = object_store
    store.pipe({"/src/a": b"a", "/src/broken": b"b"})
    with pytest.raises(FileNotFoundError, match="broken"):
        fs.mv("/src", "/dst", recursive=True)
    assert store.cat("/src/a") == b"a"
    assert store.cat("/src/broken") == b"b"


def test_recursive_copy_empty_directory(object_store):
    fs, store = object_store
    store.makedirs("/src/empty")
    fs.copy("/src", "/dst", recursive=True, on_error="raise")
    assert store.isdir("/dst/empty")


def test_explicit_recursive_copy_avoids_metadata_lookup():
    from unittest.mock import Mock

    from fsspec.spec import AbstractFileSystem

    fs = AbstractFileSystem(skip_instance_cache=True)
    fs.info = Mock(side_effect=AssertionError("Unexpected metadata lookup"))
    fs.cp_file = Mock()

    fs.copy(
        ["bucket/source/file"],
        ["bucket/target/file"],
        recursive=True,
        on_error="raise",
    )

    fs.info.assert_not_called()
    fs.cp_file.assert_called_once_with("bucket/source/file", "bucket/target/file")


def test_explicit_recursive_copy_preserves_slash_object():
    from unittest.mock import Mock

    from fsspec.spec import AbstractFileSystem

    fs = AbstractFileSystem(skip_instance_cache=True)
    fs.info = Mock(return_value={"type": "directory"})
    fs.cp_file = Mock()
    fs.makedirs = Mock()

    fs.copy(
        ["bucket/source/marker/"],
        ["bucket/target/marker/"],
        recursive=True,
        on_error="raise",
    )

    fs.cp_file.assert_called_once_with("bucket/source/marker/", "bucket/target/marker/")
    fs.makedirs.assert_not_called()


@pytest.mark.parametrize("payload", [b"", b"marker-content"])
@pytest.mark.parametrize("maxdepth", [None, 2])
def test_recursive_copy_flat_store_marker(payload, maxdepth):
    from unittest.mock import Mock

    from fsspec.spec import AbstractFileSystem

    fs = AbstractFileSystem(skip_instance_cache=True)

    objects = {
        "bucket/src/marker/": payload,
        "bucket/src/data": b"data",
    }

    entries = {
        "bucket/src": {
            "name": "bucket/src",
            "type": "directory",
            "size": 0,
        },
        **{
            name: {
                "name": name,
                # GCS may report a slash-suffixed marker object as a directory.
                "type": "directory" if name.endswith("marker/") else "file",
                "size": len(data),
            }
            for name, data in objects.items()
        },
    }

    fs.find = Mock(
        side_effect=lambda path, detail=False, **kwargs: (
            entries if detail else sorted(entries)
        )
    )

    def info(path, **kwargs):
        if path in ("bucket/src", "bucket/src/marker/"):
            return {"name": path.rstrip("/"), "type": "directory"}
        if path in entries:
            return entries[path]
        raise FileNotFoundError(path)

    def cp_file(source, target, **kwargs):
        objects[target] = objects[source]

    fs.info = Mock(side_effect=info)
    fs.cp_file = Mock(side_effect=cp_file)
    fs.makedirs = Mock()

    fs.copy(
        "bucket/src",
        "bucket/dst",
        recursive=True,
        maxdepth=maxdepth,
        on_error="raise",
    )

    assert objects["bucket/dst/marker/"] == payload
    assert objects["bucket/dst/data"] == b"data"
    if maxdepth is None:
        fs.makedirs.assert_called_once_with("bucket/dst", exist_ok=True)
    else:
        fs.makedirs.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [b"", b"marker-content"])
@pytest.mark.parametrize("maxdepth", [None, 2])
async def test_async_flat_store_marker(payload, maxdepth):
    from unittest.mock import AsyncMock

    fs = AsyncFileSystem(
        asynchronous=True,
        skip_instance_cache=True,
    )

    objects = {
        "bucket/src/marker/": payload,
        "bucket/src/data": b"data",
    }

    entries = {
        "bucket/src": {"type": "directory"},
        # Exercise backends that misclassify slash-suffixed marker objects.
        "bucket/src/marker/": {"type": "directory"},
        "bucket/src/data": {"type": "file"},
    }

    async def copy_file(source, target, **kwargs):
        objects[target] = objects[source]

    fs._find = AsyncMock(return_value=entries)
    fs._isdir = AsyncMock(return_value=False)
    fs._info = AsyncMock(side_effect=AssertionError("Unexpected metadata lookup"))
    fs._cp_file = AsyncMock(side_effect=copy_file)
    fs._makedirs = AsyncMock()

    await fs._copy(
        "bucket/src",
        "bucket/dst",
        recursive=True,
        maxdepth=maxdepth,
        on_error="raise",
    )

    assert objects["bucket/dst/marker/"] == payload
    assert objects["bucket/dst/data"] == b"data"
    fs._info.assert_not_awaited()
    if maxdepth is None:
        fs._makedirs.assert_awaited_once_with("bucket/dst", exist_ok=True)
    else:
        fs._makedirs.assert_not_awaited()


@pytest.mark.asyncio
async def test_async_explicit_copy_avoids_metadata_lookup():
    from unittest.mock import AsyncMock

    fs = AsyncFileSystem(
        asynchronous=True,
        skip_instance_cache=True,
    )

    fs._info = AsyncMock(side_effect=AssertionError("Unexpected metadata lookup"))
    fs._cp_file = AsyncMock()
    fs._makedirs = AsyncMock()

    await fs._copy(
        ["bucket/src/marker/"],
        ["bucket/dst/marker/"],
        recursive=True,
        on_error="raise",
    )

    fs._info.assert_not_awaited()
    fs._makedirs.assert_not_awaited()
    fs._cp_file.assert_awaited_once_with("bucket/src/marker/", "bucket/dst/marker/")


def test_recursive_copy_falls_back_to_detail_listing_for_wrapper():
    from unittest.mock import Mock

    from fsspec.spec import AbstractFileSystem

    class WrappedFileSystem(AbstractFileSystem):
        def expand_path(self, path, *args, **kwargs):
            kwargs.pop("_entries", None)
            return super().expand_path(path, *args, **kwargs)

    fs = WrappedFileSystem(skip_instance_cache=True)
    entries = {"bucket/src/file": {"name": "bucket/src/file", "type": "file"}}
    fs.find = Mock(
        side_effect=lambda path, detail=False, **kwargs: (
            entries if detail else sorted(entries)
        )
    )
    fs.exists = Mock(return_value=True)
    fs.isdir = Mock(return_value=False)
    fs.makedirs = Mock()
    fs.cp_file = Mock()

    fs.copy("bucket/src", "bucket/dst", recursive=True, on_error="raise")

    fs.makedirs.assert_called_once_with("bucket/dst", exist_ok=True)
    fs.cp_file.assert_called_once_with("bucket/src/file", "bucket/dst/file")


def test_dirfs_recursive_copy_remaps_entry_details():
    underlying = MemoryFileSystem(skip_instance_cache=True)
    underlying.pipe("/root/src/file", b"content")
    fs = DirFileSystem("root", fs=underlying, skip_instance_cache=True)

    fs.copy("src", "dst", recursive=True, on_error="raise")

    assert underlying.cat("/root/dst/file") == b"content"


@pytest.mark.asyncio
async def test_async_recursive_copy_falls_back_to_detail_listing_for_wrapper():
    from unittest.mock import AsyncMock

    class WrappedAsyncFileSystem(AsyncFileSystem):
        async def _expand_path(self, path, *args, **kwargs):
            kwargs.pop("_entries", None)
            return await super()._expand_path(path, *args, **kwargs)

    fs = WrappedAsyncFileSystem(asynchronous=True, skip_instance_cache=True)
    entries = {"bucket/src/file": {"name": "bucket/src/file", "type": "file"}}
    fs._find = AsyncMock(
        side_effect=lambda path, detail=False, **kwargs: (
            entries if detail else sorted(entries)
        )
    )
    fs._exists = AsyncMock(return_value=True)
    fs._isdir = AsyncMock(return_value=False)
    fs._makedirs = AsyncMock()
    fs._cp_file = AsyncMock()

    await fs._copy("bucket/src", "bucket/dst", recursive=True, on_error="raise")

    fs._makedirs.assert_awaited_once_with("bucket/dst", exist_ok=True)
    fs._cp_file.assert_awaited_once_with("bucket/src/file", "bucket/dst/file")


def test_recursive_copy_glob(object_store):
    fs, store = object_store
    store.pipe(
        {
            "/src/sub/a": b"a",
            "/src/sub/b": b"b",
        }
    )

    fs.copy(
        "/src/*",
        "/dst",
        recursive=True,
        on_error="raise",
    )

    assert store.cat("/dst/a") == b"a"
    assert store.cat("/dst/b") == b"b"


def test_recursive_copy_invalid_maxdepth(object_store):
    fs, store = object_store
    store.pipe("/src/a", b"a")

    with pytest.raises(ValueError, match="maxdepth"):
        fs.copy("/src", "/dst", recursive=True, maxdepth=0)


@pytest.mark.parametrize("maxdepth", [None, 2])
@pytest.mark.parametrize("fail_copy", [False, True])
def test_flat_store_marker_move(maxdepth, fail_copy):
    from unittest.mock import Mock

    from fsspec.spec import AbstractFileSystem

    fs = AbstractFileSystem(skip_instance_cache=True)

    source = "bucket/src/marker/"
    target = "bucket/dst/marker/"
    payload = b"marker-content"

    objects = {source: payload}

    entries = {
        "bucket/src": {"type": "directory"},
        source: {"type": "directory", "size": len(payload)},
    }

    fs.find = Mock(
        side_effect=lambda path, detail=False, **kwargs: (
            entries if detail else sorted(entries)
        )
    )

    fs.isdir = Mock(side_effect=lambda path: path in ("bucket/src", source))
    fs.makedirs = Mock()
    fs.exists = Mock(return_value=False)

    def copy_file(src, dst, **kwargs):
        if fail_copy:
            raise FileNotFoundError(src)
        objects[dst] = objects[src]

    def remove(paths, recursive=False, **kwargs):
        if isinstance(paths, str):
            paths = [p for p in objects if p.startswith(paths.rstrip("/") + "/")]
        for path in paths:
            objects.pop(path, None)

    fs.cp_file = Mock(side_effect=copy_file)
    fs.rm = Mock(side_effect=remove)

    if fail_copy:
        with pytest.raises(FileNotFoundError):
            fs.mv(
                "bucket/src",
                "bucket/dst",
                recursive=True,
                maxdepth=maxdepth,
            )

        assert objects[source] == payload
        assert target not in objects
        fs.rm.assert_not_called()
    else:
        fs.mv(
            "bucket/src",
            "bucket/dst",
            recursive=True,
            maxdepth=maxdepth,
        )

        assert objects[target] == payload
        assert source not in objects


@pytest.mark.asyncio
@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize(
    "relative_source",
    ["marker/", "data.txt"],
)
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_single_file_destination_preserves_relative_name(
    existing, relative_source, asynchronous
):
    from unittest.mock import AsyncMock, Mock

    from fsspec.spec import AbstractFileSystem

    source = f"bucket/src/{relative_source}"
    destination = "bucket/dst"
    expected = (
        f"bucket/dst/src/{relative_source}"
        if existing
        else f"bucket/dst/{relative_source}"
    )

    entries = {
        "bucket/src": {"type": "directory"},
        source: {
            "type": "directory" if relative_source.endswith("/") else "file",
            "size": 14,
        },
    }

    if asynchronous:
        fs = AsyncFileSystem(
            asynchronous=True,
            skip_instance_cache=True,
        )
        fs._find = AsyncMock(return_value=entries)
        fs._isdir = AsyncMock(return_value=existing)
        fs._cp_file = AsyncMock()

        await fs._copy(
            "bucket/src",
            destination,
            recursive=True,
            maxdepth=2,
            on_error="raise",
        )

        fs._cp_file.assert_awaited_once_with(source, expected)
    else:
        fs = AbstractFileSystem(skip_instance_cache=True)
        fs.find = Mock(return_value=entries)
        fs.isdir = Mock(return_value=existing)
        fs.cp_file = Mock()

        fs.copy(
            "bucket/src",
            destination,
            recursive=True,
            maxdepth=2,
            on_error="raise",
        )

        fs.cp_file.assert_called_once_with(source, expected)


class PrefixObjectStoreFS(AbstractFileSystem):
    """A flat store that can contain a key and keys beneath that key."""

    def __init__(self):
        super().__init__(skip_instance_cache=True)
        self.objects = {
            "bucket/src/overlap": b"FILE",
            "bucket/src/overlap/child": b"CHILD",
            "bucket/src/peer": b"PEER",
        }

    def isdir(self, path):
        prefix = path.rstrip("/") + "/"
        return any(key.startswith(prefix) for key in self.objects)

    def info(self, path, **kwargs):
        path = path.rstrip("/")
        if path in self.objects:
            return {"name": path, "type": "file"}
        if self.isdir(path):
            return {"name": path, "type": "directory"}
        raise FileNotFoundError(path)

    def ls(self, path, detail=True, **kwargs):
        prefix = path.rstrip("/") + "/"
        entries = []
        for key in self.objects:
            if not key.startswith(prefix):
                continue
            relative = key[len(prefix) :]
            if "/" in relative:
                entry = {"name": prefix + relative.split("/")[0], "type": "directory"}
                if entry not in entries:
                    entries.append(entry)
            else:
                entries.append({"name": key, "type": "file"})
        if not entries:
            raise FileNotFoundError(path)
        return entries if detail else [entry["name"] for entry in entries]

    def cp_file(self, source, destination, **kwargs):
        self.objects[destination] = self.objects[source]

    def makedirs(self, path, exist_ok=False):
        pass

    def rm_file(self, path):
        self.objects.pop(path, None)


@pytest.mark.parametrize("operation", ["copy", "mv"])
@pytest.mark.parametrize("source", ["bucket/src", "bucket/src/*"])
@pytest.mark.parametrize("asynchronous", [False, True])
def test_recursive_copy_and_move_preserve_object_also_used_as_prefix(
    operation, source, asynchronous
):
    store = PrefixObjectStoreFS()
    if asynchronous:

        class AsyncStore(AsyncFileSystem):
            async def _ls(self, path, detail=True, **kwargs):
                return store.ls(path, detail=detail, **kwargs)

            async def _info(self, path, **kwargs):
                return store.info(path, **kwargs)

            async def _isdir(self, path, **kwargs):
                return store.isdir(path)

            async def _cp_file(self, source, destination, **kwargs):
                store.cp_file(source, destination, **kwargs)

            async def _makedirs(self, path, exist_ok=False):
                pass

            async def _rm_file(self, path, **kwargs):
                store.rm_file(path)

        fs = AsyncStore(skip_instance_cache=True)
    else:
        fs = store

    getattr(fs, operation)(
        source,
        "bucket/dst",
        recursive=True,
        **({"on_error": "raise"} if operation == "copy" else {}),
    )

    expected = {"overlap": b"FILE", "overlap/child": b"CHILD", "peer": b"PEER"}
    for key, value in expected.items():
        assert store.objects["bucket/dst/" + key] == value
        assert ("bucket/src/" + key in store.objects) == (operation == "copy")
