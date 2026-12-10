import asyncio
import gzip
import json
import os
import pathlib
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

import fsspec
from fsspec.compression import compr
from fsspec.exceptions import BlocksizeMismatchError
from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper
from fsspec.implementations.cache_mapper import (
    BasenameCacheMapper,
    HashCacheMapper,
    create_cache_mapper,
)
from fsspec.implementations.cache_metadata import CacheMetadata
from fsspec.implementations.cached import (
    CachingFileSystem,
    LocalTempFile,
    SimpleCacheFileSystem,
    WholeFileCacheFileSystem,
    _tempfile,
)
from fsspec.implementations.local import make_path_posix
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.implementations.zip import ZipFileSystem
from fsspec.spec import AbstractBufferedFile
from fsspec.tests.conftest import win

from .test_ftp import FTPFileSystem


@pytest.fixture
def local_filecache():
    import tempfile

    original_location = tempfile.mkdtemp()
    cache_location = tempfile.mkdtemp()
    original_file = os.path.join(original_location, "afile")
    data = b"test data"
    with open(original_file, "wb") as f:
        f.write(data)

    # we can access the file and read it
    fs = fsspec.filesystem(
        "filecache", target_protocol="file", cache_storage=cache_location
    )

    return data, original_file, cache_location, fs


def test_mapper():
    mapper0 = create_cache_mapper(True)
    assert mapper0("somefile") == "somefile"
    assert mapper0("/somefile") == "somefile"
    assert mapper0("/somedir/somefile") == "somefile"
    assert mapper0("/otherdir/somefile") == "somefile"

    mapper1 = create_cache_mapper(False)
    assert (
        mapper1("somefile")
        == "dd00b9487898b02555b6a2d90a070586d63f93e80c70aaa60c992fa9e81a72fe"
    )
    assert (
        mapper1("/somefile")
        == "884c07bc2efe65c60fb9d280a620e7f180488718fb5d97736521b7f9cf5c8b37"
    )
    assert (
        mapper1("/somedir/somefile")
        == "67a6956e5a5f95231263f03758c1fd9254fdb1c564d311674cec56b0372d2056"
    )
    assert (
        mapper1("/otherdir/somefile")
        == "f043dee01ab9b752c7f2ecaeb1a5e1b2d872018e2d0a1a26c43835ebf34e7d3e"
    )

    assert mapper0 != mapper1
    assert create_cache_mapper(True) == mapper0
    assert create_cache_mapper(False) == mapper1

    assert hash(mapper0) != hash(mapper1)
    assert hash(create_cache_mapper(True)) == hash(mapper0)
    assert hash(create_cache_mapper(False)) == hash(mapper1)

    with pytest.raises(
        ValueError,
        match="BasenameCacheMapper requires zero or positive directory_levels",
    ):
        BasenameCacheMapper(-1)

    mapper2 = BasenameCacheMapper(1)
    assert mapper2("/somefile") == "somefile"
    assert mapper2("/somedir/somefile") == "somedir_@_somefile"
    assert mapper2("/otherdir/somefile") == "otherdir_@_somefile"
    assert mapper2("/dir1/dir2/dir3/somefile") == "dir3_@_somefile"

    assert mapper2 != mapper0
    assert mapper2 != mapper1
    assert BasenameCacheMapper(1) == mapper2

    assert hash(mapper2) != hash(mapper0)
    assert hash(mapper2) != hash(mapper1)
    assert hash(BasenameCacheMapper(1)) == hash(mapper2)

    mapper3 = BasenameCacheMapper(2)
    assert mapper3("/somefile") == "somefile"
    assert mapper3("/somedir/somefile") == "somedir_@_somefile"
    assert mapper3("/otherdir/somefile") == "otherdir_@_somefile"
    assert mapper3("/dir1/dir2/dir3/somefile") == "dir2_@_dir3_@_somefile"

    assert mapper3 != mapper0
    assert mapper3 != mapper1
    assert mapper3 != mapper2
    assert BasenameCacheMapper(2) == mapper3

    assert hash(mapper3) != hash(mapper0)
    assert hash(mapper3) != hash(mapper1)
    assert hash(mapper3) != hash(mapper2)
    assert hash(BasenameCacheMapper(2)) == hash(mapper3)


def test_cache_metadata_name(tmpdir):
    # With same_names=True a remote file named "cache" is stored under the
    # same name as the metadata file and replaces it; the metadata file name
    # can be configured so the two never meet.
    source = os.path.join(tmpdir, "source")
    os.mkdir(source)
    afile = os.path.join(source, "afile")
    open(afile, "w").write("test")
    outside = os.path.join(tmpdir, "outside")
    open(outside, "w").write("not the cached copy")
    storage = os.path.join(tmpdir, "storage")
    # a metadata document that points another path at a file outside storage
    poison = os.path.join(source, "cache")
    with open(poison, "w") as f:
        json.dump(
            {
                make_path_posix(afile): {
                    "original": afile,
                    "fn": os.path.relpath(outside, storage),
                    "blocks": True,
                    "time": time.time(),
                    "uid": "x",
                }
            },
            f,
        )

    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=storage,
        same_names=True,
        cache_metadata_name="metadata.json",
    )
    with open(poison, "rb") as f:
        assert fs.cat(poison) == f.read()
    assert fs.cat(afile) == b"test"
    with open(os.path.join(storage, "metadata.json")) as f:
        assert make_path_posix(afile) in json.load(f)

    # the option is part of the instance identity
    fs2 = fsspec.filesystem(
        "filecache", target_protocol="file", cache_storage=storage, same_names=True
    )
    assert fs2 != fs
    assert fs2.cache_metadata_name == "cache"


@pytest.mark.parametrize(
    "cache_mapper", [BasenameCacheMapper(), BasenameCacheMapper(1), HashCacheMapper()]
)
def test_metadata(tmpdir, cache_mapper):
    source = os.path.join(tmpdir, "source")
    afile = os.path.join(source, "afile")
    os.mkdir(source)
    open(afile, "w").write("test")

    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=os.path.join(tmpdir, "cache"),
        cache_mapper=cache_mapper,
    )

    with fs.open(afile, "rb") as f:
        assert f.read(5) == b"test"

    afile_posix = make_path_posix(afile)
    detail = fs._metadata.cached_files[0][afile_posix]
    assert sorted(detail.keys()) == ["blocks", "fn", "original", "time", "uid"]
    assert isinstance(detail["blocks"], bool)
    assert isinstance(detail["fn"], str)
    assert isinstance(detail["time"], float)
    assert isinstance(detail["uid"], str)

    assert detail["original"] == afile_posix
    assert detail["fn"] == fs._mapper(afile_posix)

    if isinstance(cache_mapper, BasenameCacheMapper):
        if cache_mapper.directory_levels == 0:
            assert detail["fn"] == "afile"
        else:
            assert detail["fn"] == "source_@_afile"


def test_constructor_kwargs(tmpdir):
    fs = fsspec.filesystem("filecache", target_protocol="file", same_names=True)
    assert isinstance(fs._mapper, BasenameCacheMapper)

    fs = fsspec.filesystem("filecache", target_protocol="file", same_names=False)
    assert isinstance(fs._mapper, HashCacheMapper)

    fs = fsspec.filesystem("filecache", target_protocol="file")
    assert isinstance(fs._mapper, HashCacheMapper)

    with pytest.raises(
        ValueError, match="Cannot specify both same_names and cache_mapper"
    ):
        fs = fsspec.filesystem(
            "filecache",
            target_protocol="file",
            cache_mapper=HashCacheMapper(),
            same_names=True,
        )


def test_whole_file_cache_ls_forwards_kwargs(tmp_path, m, mocker):
    fs = WholeFileCacheFileSystem(fs=m, cache_storage=str(tmp_path))
    backend_ls = mocker.spy(m, "ls")

    assert fs.ls("/", detail=False, refresh=True) == []
    backend_ls.assert_called_once_with("/", False, refresh=True)


@pytest.mark.skipif(win, reason="POSIX file permissions")
@pytest.mark.parametrize("protocol", ["filecache", "simplecache", "blockcache"])
def test_cache_storage_mode(tmp_path, protocol):
    import stat

    cache = tmp_path / "cache"  # does not exist yet, fsspec must create it
    old = os.umask(0o022)
    try:
        fsspec.filesystem(
            protocol,
            target_protocol="file",
            cache_storage=str(cache),
            cache_storage_mode=0o700,
        )
    finally:
        os.umask(old)

    mode = stat.S_IMODE(os.stat(cache).st_mode)
    assert mode & (stat.S_IRWXG | stat.S_IRWXO) == 0, oct(mode)


def test_idempotent():
    import pickle

    fs = CachingFileSystem("file")
    fs2 = CachingFileSystem("file")
    assert fs2 is fs
    fs3 = pickle.loads(pickle.dumps(fs))
    assert fs3.storage == fs.storage


def test_blockcache_workflow(ftp_writable, tmp_path):
    host, port, user, pw = ftp_writable
    fs = FTPFileSystem(host, port, user, pw)
    with fs.open("/out", "wb") as f:
        f.write(b"test\n" * 4096)

    fs_kwargs = {
        "skip_instance_cache": True,
        "cache_storage": str(tmp_path),
        "target_protocol": "ftp",
        "target_options": {
            "host": host,
            "port": port,
            "username": user,
            "password": pw,
        },
    }

    # Open the blockcache and read a little bit of the data
    fs = fsspec.filesystem("blockcache", **fs_kwargs)
    with fs.open("/out", "rb", block_size=5) as f:
        assert f.read(5) == b"test\n"

    # Save the cache/close it
    fs.save_cache()
    del fs

    # The exclusive end of the read does not fetch the next block.
    with open(tmp_path / "cache", "r") as f:
        cache = json.load(f)
    assert "/out" in cache
    assert cache["/out"]["blocks"] == [0]

    # Reopen the same cache and read some more...
    fs = fsspec.filesystem("blockcache", **fs_kwargs)
    with fs.open("/out", block_size=5) as f:
        assert f.read(5) == b"test\n"
        assert f.cache.blocks == {0}
        f.seek(30)
        assert f.read(5) == b"test\n"
        assert f.cache.blocks == {0, 6}


@pytest.mark.parametrize("impl", ["filecache", "blockcache", "cached"])
def test_workflow(ftp_writable, impl):
    host, port, user, pw = ftp_writable
    fs = FTPFileSystem(host, port, user, pw)
    with fs.open("/out", "wb") as f:
        f.write(b"test")
    fs = fsspec.filesystem(
        impl,
        target_protocol="ftp",
        target_options={"host": host, "port": port, "username": user, "password": pw},
    )
    assert os.listdir(fs.storage[-1]) == []
    with fs.open("/out") as f:
        assert os.listdir(fs.storage[-1])
        assert f.read() == b"test"
        assert fs._metadata.cached_files[-1]["/out"]["blocks"]
    assert fs.cat("/out") == b"test"
    assert fs._metadata.cached_files[-1]["/out"]["blocks"] is True

    with fs.open("/out", "wb") as f:
        f.write(b"changed")

    if impl == "filecache":
        assert (
            fs.cat("/out") == b"changed"
        )  # new value, because we overwrote the cached location


@pytest.mark.parametrize("impl", ["simplecache", "blockcache", "cached"])
def test_glob(ftp_writable, impl):
    host, port, user, pw = ftp_writable
    fs = FTPFileSystem(host, port, user, pw)
    with fs.open("/out", "wb") as f:
        f.write(b"test")
    with fs.open("/out2", "wb") as f:
        f.write(b"test2")
    fs = fsspec.filesystem(
        impl,
        target_protocol="ftp",
        target_options={"host": host, "port": port, "username": user, "password": pw},
    )
    assert fs.glob("/wrong*") == []
    assert fs.glob("/ou*") == ["/out", "/out2"]


def test_write():
    tmp = str(tempfile.mkdtemp())
    fn = tmp + "afile"
    url = f"simplecache::file://{fn}"
    with fsspec.open(url, "wb") as f:
        f.write(b"hello")
        assert fn not in f.name
        assert not os.listdir(tmp)

    assert open(fn, "rb").read() == b"hello"


def test_clear():
    import tempfile

    origin = tempfile.mkdtemp()
    cache1 = tempfile.mkdtemp()
    data = b"test data"
    f1 = os.path.join(origin, "afile")
    with open(f1, "wb") as f:
        f.write(data)

    # populates first cache
    fs = fsspec.filesystem("filecache", target_protocol="file", cache_storage=cache1)
    assert fs.cat(f1) == data

    assert "cache" in os.listdir(cache1)
    assert len(os.listdir(cache1)) == 2
    assert fs._check_file(f1)

    fs.clear_cache()
    assert not fs._check_file(f1)
    assert len(os.listdir(cache1)) < 2


def test_clear_expired(tmp_path):
    def __ager(cache_fn, fn, del_fn=False):
        """
        Modify the cache file to virtually add time lag to selected files.

        Parameters
        ---------
        cache_fn: str
            cache path
        fn: str
            file name to be modified
        del_fn: bool
            whether or not to delete 'fn' from cache details
        """
        import pathlib
        import time

        if os.path.exists(cache_fn):
            with open(cache_fn, "r") as f:
                cached_files = json.load(f)
            fn_posix = pathlib.Path(fn).as_posix()
            cached_files[fn_posix]["time"] = cached_files[fn_posix]["time"] - 691200
            assert os.access(cache_fn, os.W_OK), "Cache is not writable"
            if del_fn:
                del cached_files[fn_posix]["fn"]
            with open(cache_fn, "w") as f:
                json.dump(cached_files, f)
            time.sleep(1)

    origin = tmp_path.joinpath("origin")
    cache1 = tmp_path.joinpath("cache1")
    cache2 = tmp_path.joinpath("cache2")
    cache3 = tmp_path.joinpath("cache3")

    origin.mkdir()
    cache1.mkdir()
    cache2.mkdir()
    cache3.mkdir()

    data = b"test data"
    f1 = origin.joinpath("afile")
    f2 = origin.joinpath("bfile")
    f3 = origin.joinpath("cfile")
    f4 = origin.joinpath("dfile")

    with open(f1, "wb") as f:
        f.write(data)
    with open(f2, "wb") as f:
        f.write(data)
    with open(f3, "wb") as f:
        f.write(data)
    with open(f4, "wb") as f:
        f.write(data)

    # populates first cache
    fs = fsspec.filesystem(
        "filecache", target_protocol="file", cache_storage=str(cache1), cache_check=1
    )
    assert fs.cat(str(f1)) == data

    # populates "last" cache if file not found in first one
    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=[str(cache1), str(cache2)],
        cache_check=1,
    )
    assert fs.cat(str(f2)) == data
    assert fs.cat(str(f3)) == data
    assert len(os.listdir(cache2)) == 3

    # force the expiration
    cache_fn = os.path.join(fs.storage[-1], "cache")
    __ager(cache_fn, f2)

    # remove from cache2 the expired files
    fs.clear_expired_cache()
    assert len(os.listdir(cache2)) == 2

    # check complete cleanup
    __ager(cache_fn, f3)

    fs.clear_expired_cache()
    assert not fs._check_file(f2)
    assert not fs._check_file(f3)
    assert len(os.listdir(cache2)) < 2

    # check cache1 to be untouched after cleaning
    assert len(os.listdir(cache1)) == 2

    # check cleaning with 'same_name' option enabled
    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=[str(cache1), str(cache2), str(cache3)],
        same_names=True,
        cache_check=1,
    )
    assert fs.cat(str(f4)) == data

    cache_fn = os.path.join(fs.storage[-1], "cache")
    __ager(cache_fn, f4)

    fs.clear_expired_cache()
    assert not fs._check_file(str(f4))

    # check cache metadata lacking 'fn' raises RuntimeError.
    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=str(cache1),
        same_names=True,
        cache_check=1,
    )
    assert fs.cat(str(f1)) == data

    cache_fn = os.path.join(fs.storage[-1], "cache")
    __ager(cache_fn, f1, del_fn=True)

    with pytest.raises(RuntimeError, match="Cache metadata does not contain 'fn' for"):
        fs.clear_expired_cache()


def test_simplecache_clear_expired_uses_file_times(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    old_source = source / "old"
    recent_source = source / "recent"
    cache = tmp_path / "cache"
    fs = fsspec.filesystem(
        "simplecache",
        target_protocol="file",
        cache_storage=str(cache),
        skip_instance_cache=True,
    )

    with fs.open(str(old_source), "wb") as f:
        f.write(b"old")
    with fs.open(str(recent_source), "wb") as f:
        f.write(b"recent")
    old_cached = fs._check_file(fs._strip_protocol(str(old_source)))
    recent_cached = fs._check_file(fs._strip_protocol(str(recent_source)))
    assert old_cached is not None
    assert recent_cached is not None
    os.utime(old_cached, (1, 1))

    fs.clear_expired_cache(expiry_time=60)

    assert not os.path.exists(old_cached)
    assert os.path.exists(recent_cached)
    assert cache.is_dir()


def test_simplecache_clear_expired_requires_age(tmp_path):
    fs = fsspec.filesystem(
        "simplecache",
        target_protocol="file",
        cache_storage=str(tmp_path / "cache"),
        skip_instance_cache=True,
    )

    with pytest.raises(ValueError, match="expiry_time must be provided"):
        fs.clear_expired_cache()

    with pytest.raises(ValueError, match="expiry_time must be non-negative"):
        fs.clear_expired_cache(expiry_time=-1)


def test_pop():
    import tempfile

    origin = tempfile.mkdtemp()
    cache1 = tempfile.mkdtemp()
    cache2 = tempfile.mkdtemp()
    data = b"test data"
    f1 = os.path.join(origin, "afile")
    f2 = os.path.join(origin, "bfile")
    with open(f1, "wb") as f:
        f.write(data)
    with open(f2, "wb") as f:
        f.write(data)

    # populates first cache
    fs = fsspec.filesystem("filecache", target_protocol="file", cache_storage=cache1)
    fs.cat(f1)

    # populates last cache if file not found in first cache
    fs = fsspec.filesystem(
        "filecache", target_protocol="file", cache_storage=[cache1, cache2]
    )
    assert fs.cat(f2) == data
    assert len(os.listdir(cache2)) == 2
    assert fs._check_file(f1)
    with pytest.raises(PermissionError):
        fs.pop_from_cache(f1)
    fs.pop_from_cache(f2)
    fs.pop_from_cache(os.path.join(origin, "uncached-file"))
    assert len(os.listdir(cache2)) == 1
    assert not fs._check_file(f2)
    assert fs._check_file(f1)


def test_pop_metadata_persists_without_losing_other_entries(tmp_path):
    metadata = CacheMetadata([str(tmp_path)])
    (tmp_path / "one").write_bytes(b"cached data")
    metadata.update_file("one", {"fn": "one", "blocks": {0}, "time": 1, "uid": "one"})
    metadata.save()

    # Another instance adds a file after this instance last loaded the metadata.
    other = CacheMetadata([str(tmp_path)])
    other.load()
    other.update_file("two", {"fn": "two", "blocks": {0}, "time": 1, "uid": "two"})
    other.save()

    assert metadata.pop_file("one") == str(tmp_path / "one")
    assert metadata.pop_file("missing") is None
    assert set(metadata.cached_files[-1]) == {"two"}
    metadata.load()
    assert set(metadata.cached_files[-1]) == {"two"}


def test_pop_metadata_without_existing_metadata_file(tmp_path):
    metadata = CacheMetadata([str(tmp_path)])
    cached_file = tmp_path / "one"
    cached_file.write_bytes(b"cached data")
    metadata.update_file("one", {"fn": "one", "blocks": {0}, "time": 1, "uid": "one"})
    cache_path = tmp_path / "cache"
    assert not cache_path.exists()

    assert metadata.pop_file("one") == str(cached_file)

    assert cached_file.exists()
    assert metadata.cached_files[-1] == {}
    assert metadata._load(str(cache_path)) == {}


def test_pop_blockcache_then_partial_refill(tmp_path, m):
    class BufferedMemoryFile(AbstractBufferedFile):
        def _fetch_range(self, start, end):
            return self.fs.cat_file(self.path, start=start, end=end)

    class BufferedMemoryFileSystem(MemoryFileSystem):
        def _open(self, path, mode="rb", block_size=None, **kwargs):
            return BufferedMemoryFile(
                self, path, mode=mode, block_size=block_size, **kwargs
            )

    data = b"abcdefgh"
    m.pipe_file("/data", data)
    fs = CachingFileSystem(fs=BufferedMemoryFileSystem(), cache_storage=str(tmp_path))
    with fs.open("/data", block_size=2) as f:
        assert f.read() == data
    fs.pop_from_cache("/data")
    with fs.open("/data", block_size=2) as f:
        assert f.read(1) == data[:1]
    with fs.open("/data", block_size=2) as f:
        assert f.read() == data


def test_blocksize(ftp_writable):
    host, port, user, pw = ftp_writable
    fs = FTPFileSystem(host, port, user, pw)
    with fs.open("/out_block", "wb") as f:
        f.write(b"test" * 4000)

    fs = fsspec.filesystem(
        "blockcache",
        target_protocol="ftp",
        target_options={"host": host, "port": port, "username": user, "password": pw},
    )

    with fs.open("/out_block", block_size=20) as f:
        assert f.read(1) == b"t"
    with pytest.raises(BlocksizeMismatchError):
        fs.open("/out_block", block_size=30)


def test_blockcache_multiinstance(ftp_writable):
    host, port, user, pw = ftp_writable
    fs = FTPFileSystem(host, port, user, pw)
    with fs.open("/one", "wb") as f:
        f.write(b"test" * 40)
    with fs.open("/two", "wb") as f:
        f.write(b"test" * 40)
    fs = fsspec.filesystem(
        "blockcache",
        target_protocol="ftp",
        target_options={"host": host, "port": port, "username": user, "password": pw},
    )

    with fs.open("/one", block_size=20) as f:
        assert f.read(1) == b"t"
    fs2 = fsspec.filesystem(
        "blockcache",
        target_protocol="ftp",
        target_options={"host": host, "port": port, "username": user, "password": pw},
        skip_instance_cache=True,
        cache_storage=fs.storage,
    )
    assert fs2._metadata.cached_files  # loaded from metadata for "one"
    with fs2.open("/two", block_size=20) as f:
        assert f.read(1) == b"t"
    assert "/two" in fs2._metadata.cached_files[-1]
    fs.save_cache()
    assert list(fs._metadata.cached_files[-1]) == ["/one", "/two"]
    assert list(fs2._metadata.cached_files[-1]) == ["/one", "/two"]


def test_metadata_save_blocked(ftp_writable, caplog):
    import logging

    host, port, user, pw = ftp_writable
    fs = FTPFileSystem(host, port, user, pw)
    with fs.open("/one", "wb") as f:
        f.write(b"test" * 40)
    fs = fsspec.filesystem(
        "blockcache",
        target_protocol="ftp",
        target_options={"host": host, "port": port, "username": user, "password": pw},
    )

    with fs.open("/one", block_size=20) as f:
        assert f.read(1) == b"t"
    fn = os.path.join(fs.storage[-1], "cache")
    with caplog.at_level(logging.DEBUG):
        with fs.open("/one", block_size=20) as f:
            f.seek(21)
            assert f.read(1)
            os.remove(fn)
            os.mkdir(fn)
    assert "Cache saving failed while closing file" in caplog.text
    os.rmdir(fn)

    def open_raise(*_, **__):
        raise NameError

    try:
        # To simulate an interpreter shutdown we temporarily set an open function in the
        # cache_metadata module which is used on the next attempt to save metadata.
        with caplog.at_level(logging.DEBUG):
            with fs.open("/one", block_size=20) as f:
                fsspec.implementations.cache_metadata.open = open_raise
                f.seek(21)
                assert f.read(1)
    finally:
        fsspec.implementations.cache_metadata.__dict__.pop("open", None)
    assert "Cache save failed due to interpreter shutdown" in caplog.text


@pytest.mark.parametrize("impl", ["filecache", "simplecache", "blockcache", "cached"])
def test_local_filecache_creates_dir_if_needed(impl):
    import tempfile

    original_location = tempfile.mkdtemp()
    cache_location = tempfile.mkdtemp()
    os.rmdir(cache_location)
    assert not os.path.exists(cache_location)

    original_file = os.path.join(original_location, "afile")
    data = b"test data"
    with open(original_file, "wb") as f:
        f.write(data)

    # we can access the file and read it
    fs = fsspec.filesystem(impl, target_protocol="file", cache_storage=cache_location)

    with fs.open(original_file, "rb") as f:
        data_in_cache = f.read()

    assert os.path.exists(cache_location)

    assert data_in_cache == data


@pytest.mark.parametrize("toplevel", [True, False])
@pytest.mark.parametrize("impl", ["filecache", "simplecache", "blockcache"])
def test_get_mapper(impl, toplevel):
    import tempfile

    original_location = tempfile.mkdtemp()
    cache_location = tempfile.mkdtemp()
    os.rmdir(cache_location)
    original_file = os.path.join(original_location, "afile")
    data = b"test data"
    with open(original_file, "wb") as f:
        f.write(data)

    if toplevel:
        m = fsspec.get_mapper(
            f"{impl}::file://{original_location}",
            **{impl: {"cache_storage": cache_location}},
        )
    else:
        fs = fsspec.filesystem(
            impl, target_protocol="file", cache_storage=cache_location
        )
        m = fs.get_mapper(original_location)

    assert m["afile"] == data
    assert os.listdir(cache_location)
    assert m["afile"] == data


def test_local_filecache_basic(local_filecache):
    data, original_file, cache_location, fs = local_filecache

    # reading from the file contains the right data
    with fs.open(original_file, "rb") as f:
        assert f.read() == data
    assert "cache" in os.listdir(cache_location)

    # the file in the location contains the right data
    fn = next(iter(fs._metadata.cached_files[-1].values()))[
        "fn"
    ]  # this is a hash value
    assert fn in os.listdir(cache_location)
    with open(os.path.join(cache_location, fn), "rb") as f:
        assert f.read() == data

    # still there when original file is removed (check=False)
    os.remove(original_file)
    with fs.open(original_file, "rb") as f:
        assert f.read() == data


def test_local_filecache_does_not_change_when_original_data_changed(local_filecache):
    old_data, original_file, cache_location, fs = local_filecache
    new_data = b"abc"

    with fs.open(original_file, "rb") as f:
        assert f.read() == old_data

    with open(original_file, "wb") as f:
        f.write(new_data)

    with fs.open(original_file, "rb") as f:
        assert f.read() == old_data


def test_local_filecache_gets_from_original_if_cache_deleted(local_filecache):
    old_data, original_file, cache_location, fs = local_filecache
    new_data = b"abc"

    with fs.open(original_file, "rb") as f:
        assert f.read() == old_data

    with open(original_file, "wb") as f:
        f.write(new_data)

    shutil.rmtree(cache_location)
    assert os.path.exists(original_file)

    with open(original_file, "rb") as f:
        assert f.read() == new_data

    with fs.open(original_file, "rb") as f:
        assert f.read() == new_data

    # the file in the location contains the right data
    fn = next(iter(fs._metadata.cached_files[-1].values()))[
        "fn"
    ]  # this is a hash value
    assert fn in os.listdir(cache_location)
    with open(os.path.join(cache_location, fn), "rb") as f:
        assert f.read() == new_data


def test_local_filecache_with_new_cache_location_makes_a_new_copy(local_filecache):
    import tempfile

    data, original_file, old_cache_location, old_fs = local_filecache
    new_cache_location = tempfile.mkdtemp()

    with old_fs.open(original_file, "rb") as f:
        assert f.read() == data

    new_fs = fsspec.filesystem(
        "filecache", target_protocol="file", cache_storage=new_cache_location
    )

    with new_fs.open(original_file, "rb") as f:
        assert f.read() == data

    # the file in the location contains the right data
    fn = next(iter(new_fs._metadata.cached_files[-1].values()))[
        "fn"
    ]  # this is a hash value
    assert fn in os.listdir(old_cache_location)
    assert fn in os.listdir(new_cache_location)

    with open(os.path.join(new_cache_location, fn), "rb") as f:
        assert f.read() == data


def test_filecache_multicache():
    import tempfile

    origin = tempfile.mkdtemp()
    cache1 = tempfile.mkdtemp()
    cache2 = tempfile.mkdtemp()
    data = b"test data"
    f1 = os.path.join(origin, "afile")
    f2 = os.path.join(origin, "bfile")
    with open(f1, "wb") as f:
        f.write(data)
    with open(f2, "wb") as f:
        f.write(data * 2)

    # populates first cache
    fs = fsspec.filesystem("filecache", target_protocol="file", cache_storage=cache1)
    assert fs.cat(f1) == data

    assert len(os.listdir(cache1)) == 2  # cache and hashed afile
    assert len(os.listdir(cache2)) == 0  # hasn't been initialized yet

    # populates last cache if file not found in first cache
    fs = fsspec.filesystem(
        "filecache", target_protocol="file", cache_storage=[cache1, cache2]
    )

    assert fs.cat(f1) == data
    assert fs.cat(f2) == data * 2

    assert "cache" in os.listdir(cache1)
    assert "cache" in os.listdir(cache2)

    cache1_contents = [f for f in os.listdir(cache1) if f != "cache"]
    assert len(cache1_contents) == 1

    with open(os.path.join(cache1, cache1_contents[0]), "rb") as f:
        assert f.read() == data

    cache2_contents = [f for f in os.listdir(cache2) if f != "cache"]
    assert len(cache2_contents) == 1

    with open(os.path.join(cache2, cache2_contents[0]), "rb") as f:
        assert f.read() == data * 2


@pytest.mark.parametrize("impl", ["filecache", "simplecache"])
def test_filecache_multicache_with_same_file_different_data_reads_from_first(impl):
    import tempfile

    origin = tempfile.mkdtemp()
    cache1 = tempfile.mkdtemp()
    cache2 = tempfile.mkdtemp()
    data = b"test data"
    f1 = os.path.join(origin, "afile")
    with open(f1, "wb") as f:
        f.write(data)

    # populate first cache
    fs1 = fsspec.filesystem(impl, target_protocol="file", cache_storage=cache1)
    assert fs1.cat(f1) == data

    with open(f1, "wb") as f:
        f.write(data * 2)

    # populate second cache
    fs2 = fsspec.filesystem(impl, target_protocol="file", cache_storage=cache2)

    assert fs2.cat(f1) == data * 2

    # the filenames in each cache are the same, but the data is different
    assert sorted(os.listdir(cache1)) == sorted(os.listdir(cache2))

    fs = fsspec.filesystem(impl, target_protocol="file", cache_storage=[cache1, cache2])

    assert fs.cat(f1) == data


def test_filecache_with_checks():
    origin = tempfile.mkdtemp()
    cache1 = tempfile.mkdtemp()
    data = b"test data"
    f1 = os.path.join(origin, "afile")
    with open(f1, "wb") as f:
        f.write(data)

    # populate first cache
    expiry_time = 100
    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=cache1,
        expiry_time=expiry_time,
    )
    fs2 = fsspec.filesystem(
        "filecache", target_protocol="file", cache_storage=cache1, check_files=True
    )
    assert fs.cat(f1) == data
    assert fs2.cat(f1) == data

    with open(f1, "wb") as f:
        f.write(data * 2)

    assert fs.cat(f1) == data  # does not change
    assert fs2.cat(f1) == data * 2  # changed, since origin changed
    with fs2.open(f1) as f:
        assert f.read() == data * 2  # read also sees new data

    # age the cache details past the expiry, rather than waiting out a short one
    for detail in fs._metadata.cached_files[-1].values():
        detail["time"] -= expiry_time + 1
    assert fs.cat(f1) == data * 2  # changed, since origin changed


@pytest.mark.parametrize("impl", ["filecache", "simplecache", "blockcache", "cached"])
@pytest.mark.parametrize("fs", ["local", "multi"], indirect=["fs"])
def test_filecache_takes_fs_instance(impl, fs):
    origin = tempfile.mkdtemp()
    data = b"test data"
    f1 = os.path.join(origin, "afile")
    with open(f1, "wb") as f:
        f.write(data)

    fs2 = fsspec.filesystem(impl, fs=fs)

    assert fs2.cat(f1) == data


@pytest.mark.parametrize("impl", ["filecache", "simplecache", "blockcache", "cached"])
@pytest.mark.parametrize("fs", ["local", "multi"], indirect=["fs"])
def test_filecache_serialization(impl, fs):
    fs1 = fsspec.filesystem(impl, fs=fs)
    json1 = fs1.to_json()

    assert fs1 is fsspec.AbstractFileSystem.from_json(json1)


def test_add_file_to_cache_after_save(local_filecache):
    (data, original_file, cache_location, fs) = local_filecache

    fs.save_cache()

    fs.cat(original_file)
    assert len(fs._metadata.cached_files[-1]) == 1

    fs.save_cache()

    fs2 = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=cache_location,
        do_not_use_cache_for_this_instance=True,  # cache is masking the issue
    )
    assert len(fs2._metadata.cached_files[-1]) == 1


def test_cached_open_close_read(ftp_writable):
    # Regression test for <https://github.com/fsspec/filesystem_spec/issues/799>
    host, port, user, pw = ftp_writable
    fs = FTPFileSystem(host, port, user, pw)
    with fs.open("/out_block", "wb") as f:
        f.write(b"test" * 4000)
    fs = fsspec.filesystem(
        "cached",
        target_protocol="ftp",
        target_options={"host": host, "port": port, "username": user, "password": pw},
    )
    with fs.open("/out_block", block_size=1024) as f:
        pass
    with fs.open("/out_block", block_size=1024) as f:
        assert f.read(1) == b"t"
    # Regression test for <https://github.com/fsspec/filesystem_spec/issues/845>
    assert fs._metadata.cached_files[-1]["/out_block"]["blocks"] == {0}


@pytest.mark.parametrize("impl", ["filecache", "simplecache"])
@pytest.mark.parametrize("compression", ["gzip", "bz2"])
def test_with_compression(impl, compression):
    data = b"123456789"
    tempdir = tempfile.mkdtemp()
    cachedir = tempfile.mkdtemp()
    fn = os.path.join(tempdir, "data")
    f = compr[compression](open(fn, mode="wb"), mode="w")
    f.write(data)
    f.close()

    with fsspec.open(
        f"{impl}::{fn}",
        "rb",
        compression=compression,
        **{impl: {"same_names": True, "cache_storage": cachedir}},
    ) as f:
        # stores original compressed file, uncompress on read
        assert f.read() == data
        assert "data" in os.listdir(cachedir)
        assert open(os.path.join(cachedir, "data"), "rb").read() != data

    cachedir = tempfile.mkdtemp()

    with fsspec.open(
        f"{impl}::{fn}",
        "rb",
        **{
            impl: {
                "same_names": True,
                "compression": compression,
                "cache_storage": cachedir,
            }
        },
    ) as f:
        # stores uncompressed data
        assert f.read() == data
        assert "data" in os.listdir(cachedir)
        assert open(os.path.join(cachedir, "data"), "rb").read() == data


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
@pytest.mark.parametrize("compression", [None, "gzip", "bz2", "infer"])
@pytest.mark.parametrize("selection", ["single", "list", "glob"])
@pytest.mark.parametrize("warm", [False, True])
def test_cat_with_compression(tmp_path, m, protocol, compression, selection, warm):
    codec = "bz2" if compression == "bz2" else "gzip"
    suffix = "bz2" if codec == "bz2" else "gz"
    paths = [f"/cat-compression/{name}.{suffix}" for name in ("one", "two")]
    expected = {}
    for path in paths:
        data = f"uncompressed contents of {path}".encode()
        with m.open(path, "wb") as raw:
            with compr[codec](raw, mode="wb") as compressed:
                compressed.write(data)
        expected[path] = data if compression else m.cat_file(path)

    options = {
        "fs": m,
        "cache_storage": str(tmp_path),
        "compression": compression,
        "skip_instance_cache": True,
    }
    fs = fsspec.filesystem(protocol, **options)
    if warm:
        for path in paths:
            with fs.open(path, "rb") as f:
                assert f.read() == expected[path]

    if selection == "single":
        assert fs.cat(paths[0]) == expected[paths[0]]
        paths = paths[:1]
    else:
        argument = paths if selection == "list" else f"/cat-compression/*.{suffix}"
        assert fs.cat(argument) == expected

    # cat must populate the same cache representation as open, including after
    # the cache is loaded by another instance.
    reloaded = fsspec.filesystem(protocol, **options)
    for path in paths:
        for cached_fs in (fs, reloaded):
            with cached_fs.open(path, "rb") as f:
                assert f.read() == expected[path]
        cached = fs._check_file(path)
        fn = cached[1] if isinstance(cached, tuple) else cached
        assert pathlib.Path(fn).read_bytes() == expected[path]


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
@pytest.mark.parametrize("compression", ["gzip", "bz2", "infer"])
def test_cat_does_not_poison_compressed_open(tmp_path, m, protocol, compression):
    codec = "bz2" if compression == "bz2" else "gzip"
    path = "/cat-poison.bz2" if codec == "bz2" else "/cat-poison.gz"
    data = b"decompressed cache contents"
    with m.open(path, "wb") as raw:
        with compr[codec](raw, mode="wb") as compressed:
            compressed.write(data)

    options = {"fs": m, "compression": compression, "skip_instance_cache": True}
    control = fsspec.filesystem(
        protocol, cache_storage=str(tmp_path / "open"), **options
    )
    with control.open(path, "rb") as f:
        assert f.read() == data

    fs = fsspec.filesystem(protocol, cache_storage=str(tmp_path / "cat"), **options)
    fs.cat(path)
    with fs.open(path, "rb") as f:
        assert f.read() == data


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_again(protocol):
    fn = "memory://afile"
    with fsspec.open(fn, "wb") as f:
        f.write(b"hello")
    d2 = tempfile.mkdtemp()
    lurl = fsspec.open_local(f"{protocol}::{fn}", **{protocol: {"cache_storage": d2}})
    assert os.path.exists(lurl)
    assert d2 in lurl
    assert open(lurl, "rb").read() == b"hello"

    # remove cache dir
    shutil.rmtree(d2)
    assert not os.path.exists(lurl)

    # gets recreated
    lurl = fsspec.open_local(f"{protocol}::{fn}", **{protocol: {"cache_storage": d2}})
    assert open(lurl, "rb").read() == b"hello"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
@pytest.mark.parametrize("raise_in_context", [False, True])
def test_multi_cache_closes_readers(tmp_path, m, protocol, raise_in_context):
    m.pipe({"/first": b"first", "/second": b"second"})
    open_files = fsspec.open_files(
        [f"{protocol}::memory:///{name}" for name in ["first", "second"]],
        cache_storage=str(tmp_path),
    )

    # Re-entering the context should close both cold- and warm-cache readers.
    for _ in range(2):
        try:
            with open_files as files:
                assert [f.read() for f in files] == [b"first", b"second"]
                assert all(not f.closed for f in files)
                if raise_in_context:
                    raise RuntimeError("consumer failed")
        except RuntimeError as exc:
            assert raise_in_context
            assert str(exc) == "consumer failed"
        else:
            assert not raise_in_context
        try:
            assert all(f.closed for f in files)
        finally:
            # Also release the descriptors when this regression fails.
            for f in files:
                f.close()


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
@pytest.mark.parametrize("warm_cache", [False, True])
@pytest.mark.parametrize("failure", ["codec", "oserror"])
def test_multi_cache_closes_readers_on_entry_failure(
    tmp_path, m, monkeypatch, protocol, warm_cache, failure
):
    m.pipe({"/first": b"first", "/second": b"second"})
    open_files = fsspec.open_files(
        [f"{protocol}::memory:///{name}" for name in ["first", "second"]],
        mode="rt",
        cache_storage=str(tmp_path),
    )
    if warm_cache:
        with open_files as files:
            assert [f.read() for f in files] == ["first", "second"]
    if failure == "codec":
        open_files[1].encoding = "not-a-real-codec"

    opened = []
    real_open = open
    open_error = OSError("second local reader failed")

    def tracking_open(path, mode="r", **kwargs):
        if mode == "rt" and opened and failure == "oserror":
            raise open_error
        f = real_open(path, mode=mode, **kwargs)
        if mode == "rt":
            opened.append(f)
        return f

    with monkeypatch.context() as patch:
        patch.setattr(
            "fsspec.implementations.cached.open", tracking_open, raising=False
        )
        try:
            expected = LookupError if failure == "codec" else OSError
            with pytest.raises(expected) as exc_info:
                with open_files:
                    pytest.fail("the batch context must not be entered")
            if failure == "oserror":
                assert exc_info.value is open_error
            else:
                assert "not-a-real-codec" in str(exc_info.value)
            # Keep the exception/traceback and reader alive to rule out GC cleanup.
            assert len(opened) == 1
            assert opened[0].closed
        finally:
            for f in opened:
                f.close()

    open_files[1].encoding = "utf8"
    with open_files as files:
        assert [f.read() for f in files] == ["first", "second"]
        assert all(not f.closed for f in files)
    assert all(f.closed for f in files)


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
@pytest.mark.parametrize(
    "mode, data, options, expected",
    [
        ("r", "café".encode("utf-16"), {"encoding": "utf-16"}, "café"),
        (
            "rt",
            b"hello\xff",
            {"encoding": "utf-8", "errors": "replace"},
            "hello\ufffd",
        ),
        ("rt", b"a\r\nb\rc\n", {"newline": ""}, "a\r\nb\rc\n"),
        (
            "rb",
            b"hello\xff\r\n",
            {"encoding": "utf-16", "errors": "replace", "newline": ""},
            b"hello\xff\r\n",
        ),
    ],
    ids=["encoding", "errors", "newline", "binary"],
)
def test_multi_cache_read_text_options(
    tmp_path, m, protocol, mode, data, options, expected
):
    m.pipe({"/first": data, "/second": data})
    open_files = fsspec.open_files(
        [f"{protocol}::memory:///{name}" for name in ["first", "second"]],
        mode=mode,
        cache_storage=str(tmp_path),
        **options,
    )

    # Exercise both newly downloaded files and existing cache entries.
    for _ in range(2):
        with open_files as files:
            assert [f.read() for f in files] == [expected, expected]
        assert all(f.closed for f in files)


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_multi_cache(protocol):
    with fsspec.open_files("memory://file*", "wb", num=2) as files:
        for f in files:
            f.write(b"hello")

    d2 = tempfile.mkdtemp()
    lurl = fsspec.open_local(
        f"{protocol}::memory://file*",
        mode="rb",
        **{protocol: {"cache_storage": d2, "same_names": True}},
    )
    assert all(d2 in u for u in lurl)
    assert all(os.path.basename(f) in ["file0", "file1"] for f in lurl)
    assert all(open(u, "rb").read() == b"hello" for u in lurl)

    d2 = tempfile.mkdtemp()
    lurl = fsspec.open_files(
        f"{protocol}::memory://file*",
        mode="rb",
        **{protocol: {"cache_storage": d2, "same_names": True}},
    )
    with lurl as files:
        for f in files:
            assert os.path.basename(f.name) in ["file0", "file1"]
            assert f.read() == b"hello"
    fs = fsspec.filesystem("memory")
    fs.store.clear()
    with lurl as files:
        for f in files:
            assert os.path.basename(f.name) in ["file0", "file1"]
            assert f.read() == b"hello"


@pytest.mark.parametrize(
    "protocol", ["simplecache", "filecache", "blockcache", "cached"]
)
def test_multi_cat(protocol, ftp_writable):
    host, port, user, pw = ftp_writable
    fs = FTPFileSystem(host, port, user, pw)
    for fn in ("/file0", "/file1"):
        with fs.open(fn, "wb") as f:
            f.write(b"hello")

    d2 = tempfile.mkdtemp()
    fs = fsspec.filesystem(protocol, storage=d2, fs=fs)
    assert fs.cat("file*") == {"/file0": b"hello", "/file1": b"hello"}


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_multi_cache_chain(protocol):
    import zipfile

    d = tempfile.mkdtemp()
    fn = os.path.join(d, "test.zip")
    zipfile.ZipFile(fn, mode="w").open("test", "w").write(b"hello")

    with fsspec.open_files(f"zip://test::{protocol}::file://{fn}") as files:
        assert d not in files[0]._fileobj._file.name
        assert files[0].read() == b"hello"

    # special test contains "file:" string
    fn = os.path.join(d, "file.zip")
    zipfile.ZipFile(fn, mode="w").open("file", "w").write(b"hello")
    with fsspec.open_files(f"zip://file::{protocol}::file://{fn}") as files:
        assert d not in files[0]._fileobj._file.name
        assert files[0].read() == b"hello"


@pytest.mark.parametrize(
    "protocol", ["blockcache", "cached", "simplecache", "filecache"]
)
def test_strip(protocol):
    fs = fsspec.filesystem(protocol, target_protocol="memory")
    url1 = "memory://afile"
    assert fs._strip_protocol(url1) == "/afile"
    assert fs._strip_protocol(protocol + "://afile") == "/afile"
    assert fs._strip_protocol(protocol + "::memory://afile") == "/afile"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_cached_write(protocol):
    d = tempfile.mkdtemp()
    ofs = fsspec.open_files(f"{protocol}::file://{d}/*.out", mode="wb", num=2)
    with ofs as files:
        for f in files:
            assert isinstance(f, LocalTempFile)
            f.write(b"data")
            fn = f.name

    assert sorted(os.listdir(d)) == ["0.out", "1.out"]
    assert not os.path.exists(fn)


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_cached_append_text(protocol):
    fn = "memory://afile"
    with fsspec.open(fn, "w") as f:
        f.write("hello")
    with fsspec.open(f"{protocol}::{fn}", mode="a") as f:
        assert isinstance(f.buffer, LocalTempFile)
        f.write("world")
    with fsspec.open(fn, "r") as f:
        assert f.read() == "helloworld"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_cached_append_binary(protocol):
    fn = "memory://afile"
    with fsspec.open(fn, "wb") as f:
        f.write(b"hello")
    with fsspec.open(f"{protocol}::{fn}", mode="ab") as f:
        assert isinstance(f, LocalTempFile)
        f.write(b"world")
    with fsspec.open(fn, "rb") as f:
        assert f.read() == b"helloworld"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
@pytest.mark.parametrize("target_protocol", ["memory", "file"])
@pytest.mark.parametrize("mode", ["ab", "a+b"])
def test_cached_append_missing(tmp_path, protocol, target_protocol, mode):
    # 2026-10-09: Append must create a target even before it has a cache entry.
    target = fsspec.filesystem(target_protocol, skip_instance_cache=True)
    path = str(tmp_path / "new_file")
    fs = fsspec.filesystem(protocol, fs=target, cache_storage=str(tmp_path / "cache"))
    assert not target.exists(path)

    with fs.open(path, mode) as f:
        assert f.tell() == 0
        f.write(b"hello")
        if "+" in mode:
            f.seek(0)
            assert f.read() == b"hello"
    assert target.cat_file(path) == b"hello"

    with fs.open(path, "rb") as f:
        assert f.read() == b"hello"
    with fs.open(path, mode) as f:
        assert f.tell() == 5
        f.write(b"world")
    assert target.cat_file(path) == b"helloworld"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_cached_update_text(protocol):
    fn = "memory://afile"
    with fsspec.open(fn, "w") as f:
        f.write("hello")
    with fsspec.open(f"{protocol}::{fn}", mode="r+") as f:
        assert isinstance(f.buffer, LocalTempFile)
        assert f.read() == "hello"
        f.seek(1)
        f.write("world")
    with fsspec.open(fn, "r") as f:
        assert f.read() == "hworld"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_cached_update_binary(protocol):
    fn = "memory://afile"
    with fsspec.open(fn, "wb") as f:
        f.write(b"hello")
    with fsspec.open(f"{protocol}::{fn}", mode="r+b") as f:
        assert isinstance(f, LocalTempFile)
        assert f.read() == b"hello"
        f.seek(1)
        f.write(b"world")
    with fsspec.open(fn, "rb") as f:
        assert f.read() == b"hworld"


def test_expiry():
    import time

    d = tempfile.mkdtemp()
    fs = fsspec.filesystem("memory")
    fn = "/afile"
    fn0 = "memory://afile"
    data = b"hello"
    with fs.open(fn0, "wb") as f:
        f.write(data)

    fs = fsspec.filesystem(
        "filecache",
        fs=fs,
        cache_storage=d,
        check_files=False,
        expiry_time=0.1,
        same_names=True,
    )

    # get file
    assert fs._check_file(fn0) is False
    assert fs.open(fn0, mode="rb").read() == data
    start_time = fs._metadata.cached_files[-1][fn]["time"]

    # cache time..
    assert fs.last_cache - start_time < 0.19

    # cache should have refreshed
    time.sleep(0.01)

    # file should still be valid... re-read
    assert fs.open(fn0, mode="rb").read() == data
    detail, _ = fs._check_file(fn0)
    assert detail["time"] == start_time

    time.sleep(0.11)
    # file should still be invalid... re-read
    assert fs._check_file(fn0) is False
    assert fs.open(fn0, mode="rb").read() == data
    detail, _ = fs._check_file(fn0)
    assert detail["time"] - start_time > 0.09


@pytest.mark.parametrize("expires_during", ["download", "save", "cache_hit"])
def test_open_uses_selected_file_when_cache_expires(
    tmp_path, monkeypatch, expires_during
):
    from types import SimpleNamespace

    from fsspec.implementations import cache_metadata, cached

    now = 1000.0
    clock = SimpleNamespace(time=lambda: now)
    monkeypatch.setattr(cached, "time", clock)
    monkeypatch.setattr(cache_metadata, "time", clock)
    backend = MemoryFileSystem(skip_instance_cache=True)
    path = "/expires-during-open"
    backend.pipe_file(path, b"first")
    fs = WholeFileCacheFileSystem(
        fs=backend,
        cache_storage=str(tmp_path),
        cache_check=False,
        expiry_time=1,
        skip_instance_cache=True,
    )
    if expires_during == "cache_hit":
        with fs.open(path, "rb") as f:
            assert f.read() == b"first"
        original = WholeFileCacheFileSystem._check_file

        def check_file(self, path):
            nonlocal now
            result = original(self, path)
            now += 2
            return result

        with monkeypatch.context() as patch:
            patch.setattr(WholeFileCacheFileSystem, "_check_file", check_file)
            with fs.open(path, "rb") as f:
                assert f.read() == b"first"
    else:
        # Advance the clock after real I/O, without sleeping or bypassing it.
        target = (
            MemoryFileSystem
            if expires_during == "download"
            else cache_metadata.CacheMetadata
        )
        method = "get_file" if expires_during == "download" else "_save"
        original = getattr(target, method)

        def delayed(self, *args, **kwargs):
            nonlocal now
            result = original(self, *args, **kwargs)
            now += 2
            return result

        with monkeypatch.context() as patch:
            patch.setattr(target, method, delayed)
            with fs.open(path, "rb") as f:
                assert f.read() == b"first"

    # The selected read may finish, but the next open must still refresh expiry.
    backend.pipe_file(path, b"second")
    assert fs._check_file(path) is False
    with fs.open(path, "rb") as f:
        assert f.read() == b"second"


def test_equality(tmpdir):
    """Test sane behaviour for equality and hashing.

    Make sure that different CachingFileSystem only test equal to each other
    when they should, and do not test equal to the filesystem they rely upon.
    Similarly, make sure their hashes differ when they should and are equal
    when they should not.

    Related: GitHub#577, GitHub#578
    """
    from fsspec.implementations.local import LocalFileSystem

    lfs = LocalFileSystem()
    dir1 = f"{tmpdir}/raspberry"
    dir2 = f"{tmpdir}/banana"
    cfs1 = CachingFileSystem(fs=lfs, cache_storage=dir1)
    cfs2 = CachingFileSystem(fs=lfs, cache_storage=dir2)
    cfs3 = CachingFileSystem(fs=lfs, cache_storage=dir2)
    assert cfs1 == cfs1
    assert cfs1 != cfs2
    assert cfs1 != cfs3
    assert cfs2 == cfs3
    assert cfs1 != lfs
    assert cfs2 != lfs
    assert cfs3 != lfs
    assert hash(lfs) != hash(cfs1)
    assert hash(lfs) != hash(cfs2)
    assert hash(lfs) != hash(cfs3)
    assert hash(cfs1) != hash(cfs2)
    assert hash(cfs1) != hash(cfs2)
    assert hash(cfs2) == hash(cfs3)


def test_str():
    """Test that the str representation refers to correct class."""
    from fsspec.implementations.local import LocalFileSystem

    lfs = LocalFileSystem()
    cfs = CachingFileSystem(fs=lfs)
    assert "CachingFileSystem" in str(cfs)


def test_getitems_errors(tmpdir):
    tmpdir = str(tmpdir)
    os.makedirs(os.path.join(tmpdir, "afolder"))
    open(os.path.join(tmpdir, "afile"), "w").write("test")
    open(os.path.join(tmpdir, "afolder", "anotherfile"), "w").write("test2")
    m = fsspec.get_mapper(f"file://{tmpdir}")
    assert m.getitems(["afile", "bfile"], on_error="omit") == {"afile": b"test"}

    # my code
    m2 = fsspec.get_mapper(f"simplecache::file://{tmpdir}")
    assert m2.getitems(["afile"], on_error="omit") == {"afile": b"test"}  # works
    assert m2.getitems(["afile", "bfile"], on_error="omit") == {
        "afile": b"test"
    }  # throws KeyError

    with pytest.raises(KeyError):
        m.getitems(["afile", "bfile"])
    out = m.getitems(["afile", "bfile"], on_error="return")
    assert isinstance(out["bfile"], KeyError)
    m = fsspec.get_mapper(f"file://{tmpdir}", missing_exceptions=())
    assert m.getitems(["afile", "bfile"], on_error="omit") == {"afile": b"test"}
    with pytest.raises(FileNotFoundError):
        m.getitems(["afile", "bfile"])


@pytest.mark.parametrize("temp_cache", [False, True])
def test_cache_dir_auto_deleted(temp_cache, tmpdir):
    import gc

    source = os.path.join(tmpdir, "source")
    afile = os.path.join(source, "afile")
    os.mkdir(source)
    open(afile, "w").write("test")

    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage="TMP" if temp_cache else os.path.join(tmpdir, "cache"),
        skip_instance_cache=True,  # Important to avoid fs itself being cached
    )

    cache_dir = fs.storage[-1]

    # Force cache to be created
    with fs.open(afile, "rb") as f:
        assert f.read(5) == b"test"

    # Confirm cache exists
    local = fsspec.filesystem("file")
    assert local.exists(cache_dir)

    # Delete file system
    del fs
    gc.collect()

    # Ensure cache has been deleted, if it is temporary
    if temp_cache:
        assert not local.exists(cache_dir)
    else:
        assert local.exists(cache_dir)


@pytest.mark.parametrize(
    "protocol", ["filecache", "blockcache", "cached", "simplecache"]
)
def test_cache_size(tmpdir, protocol):
    if win and protocol in {"blockcache", "cached"}:
        pytest.skip("Windows file locking affects blockcache size tests")

    source = os.path.join(tmpdir, "source")
    afile = os.path.join(source, "afile")
    os.mkdir(source)
    open(afile, "w").write("test")

    fs = fsspec.filesystem(protocol, target_protocol="file")
    empty_cache_size = fs.cache_size()

    # Create cache
    with fs.open(afile, "rb") as f:
        assert f.read(5) == b"test"
    single_file_cache_size = fs.cache_size()
    assert single_file_cache_size > empty_cache_size

    # Remove cached file but leave cache metadata file
    fs.pop_from_cache(afile)
    if win and protocol == "filecache":
        assert empty_cache_size < fs.cache_size()
    elif protocol != "simplecache":
        assert empty_cache_size < fs.cache_size() < single_file_cache_size
    else:
        # simplecache never stores metadata
        assert fs.cache_size() == single_file_cache_size

    # Completely remove cache
    fs.clear_cache()
    if protocol != "simplecache":
        assert fs.cache_size() == empty_cache_size
    else:
        # Whole cache directory has been deleted
        assert fs.cache_size() == 0


def test_spurious_directory_issue1410(tmpdir):
    import zipfile

    os.chdir(tmpdir)
    zipfile.ZipFile("dir.zip", mode="w").open("file.txt", "w").write(b"hello")
    fs = WholeFileCacheFileSystem(fs=ZipFileSystem("dir.zip"))

    assert len(os.listdir()) == 1
    with fs.open("/file.txt", "rb"):
        pass

    # There was a bug reported in issue #1410 in which a directory
    # would be created and the next assertion would fail.
    assert len(os.listdir()) == 1
    assert fs._parent("/any/path") == "any"  # correct for ZIP, which has no leading /


def test_write_transaction(tmpdir, m, monkeypatch):
    called = [0]
    orig = m.put

    def patched_put(*args, **kwargs):
        called[0] += 1
        orig(*args, **kwargs)

    monkeypatch.setattr(m, "put", patched_put)
    tmpdir = str(tmpdir)
    fs, _ = fsspec.core.url_to_fs("simplecache::memory://", cache_storage=tmpdir)
    with fs.transaction:
        fs.pipe("myfile", b"1")
        fs.pipe("otherfile", b"2")
        fs.pipe("deep/dir/otherfile", b"3")
        with fs.open("blarh", "wb") as f:
            f.write(b"ff")
        assert not m.find("")

        assert fs.info("otherfile")["size"] == 1
        assert fs.info("deep")["type"] == "directory"
        assert fs.isdir("deep")
        assert fs.ls("deep", detail=False) == ["/deep/dir"]

    assert m.cat("myfile") == b"1"
    assert m.cat("otherfile") == b"2"
    assert called[0] == 1  # copy was done in one go


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("writes", [1, 2])
@pytest.mark.parametrize("mode", ["wb", "ab"])
def test_write_transaction_abort(tmp_path, m, existing, writes, mode):
    fs = fsspec.filesystem("simplecache", fs=m, cache_storage=str(tmp_path))
    path = "/transaction-file"
    if existing:
        m.pipe(path, b"original")
        assert fs.cat(path) == b"original"

    with pytest.raises(RuntimeError, match="abort transaction"):
        with fs.transaction:
            for _ in range(writes):
                with fs.open(path, mode) as f:
                    f.write(b"aborted")
            raise RuntimeError("abort transaction")

    assert not fs._intrans
    assert fs._transaction is None
    assert not list(tmp_path.iterdir())
    fresh = fsspec.filesystem(
        "simplecache", fs=m, cache_storage=str(tmp_path), skip_instance_cache=True
    )
    for reader in (m, fs, fresh):
        if existing:
            assert reader.cat(path) == b"original"
        else:
            with pytest.raises(FileNotFoundError):
                reader.cat_file(path)

    # A rollback must not leave later writes trapped in a dead transaction.
    with fs.open(path, "wb") as f:
        f.write(b"subsequent")
    assert m.cat(path) == b"subsequent"


def test_filecache_write(tmpdir, m):
    fs = fsspec.filesystem(
        "filecache", target_protocol="memory", cache_storage=str(tmpdir)
    )
    fn = "sample_file_in_mem.txt"
    data = "hello world from memory"
    with fs.open(fn, "w") as f:
        assert not m.exists(fn)
        f.write(data)

    assert m.cat(fn) == data.encode()
    assert fs.cat(fn) == data.encode()


def test_simplecache_open_files_write_after_clear_cache(tmp_path, m):
    files = fsspec.open_files(
        ["simplecache::memory://out/a.bin"],
        "wb",
        simplecache={"cache_storage": str(tmp_path / "cache")},
    )
    files.fs.clear_cache()  # removes the cache directory

    with files as handles:
        handles[0].write(b"data")

    assert m.cat("/out/a.bin") == b"data"


def test_cache_protocol_is_preserved():
    fs = fsspec.filesystem("filecache", target_protocol="file")
    assert fs.protocol == "filecache"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_local_temp_file_put_by_list2(protocol, mocker, tmp_path) -> None:
    fs = fsspec.filesystem(protocol, target_protocol="memory")

    spy_put = mocker.spy(fs.fs, "put")
    spy_isdir = mocker.spy(fs.fs, "isdir")

    with fs.open("memory://some/file.txt", mode="wb") as file:
        file.write(b"hello")

    # passed by list
    spy_put.assert_called_once_with([file.name], ["/some/file.txt"])
    # which avoids isdir() check
    spy_isdir.assert_not_called()


def test_simplecache_tokenization_independent_of_path():
    # check that the tokenization is independent of the path
    of0 = fsspec.open("simplecache::memory://foo/bar.txt")
    of1 = fsspec.open("simplecache::memory://baz/qux.txt")
    assert of0.path != of1.path
    assert of0.fs._fs_token_ == of1.fs._fs_token_
    assert of0.fs is of1.fs


def test_simplecache_instance_cache(instance_caches):
    # check that the simplecache instance cache does not grow with every unique path

    assert instance_caches.gather_counts() == {}

    # check that the cache does not grow with multiple paths
    fsspec.open("simplecache::memory://foo/bar.txt")
    fsspec.open("simplecache::memory://bar/baz.txt")
    fsspec.open("simplecache::memory://baz/qux.txt")
    fsspec.open("simplecache::file:///foo/bar.txt")
    fsspec.open("simplecache::memory://bar/baz.txt")
    fsspec.open("simplecache::https://example.com/")

    assert instance_caches.gather_counts() == {
        "simplecache": 3,
        "memory": 1,
        "file": 1,
        "http": 1,
    }


@pytest.mark.parametrize("protocol", ["filecache", "simplecache"])
def test_class_has_cat_file_and_cat_ranges(tmp_path, protocol):
    """Ensure _cat_file and _cat_ranges are available on the class, not just
    instances, so that external code inspecting ``type(fs)`` (e.g.
    universal_pathlib, zarr) can discover these capabilities.

    Regression test for https://github.com/fsspec/filesystem_spec/issues/2009
    """
    fs = fsspec.filesystem(
        protocol, target_protocol="memory", cache_storage=str(tmp_path)
    )
    for attr in ("_cat_file", "_cat_ranges"):
        assert hasattr(fs, attr), f"instance missing {attr}"
        assert hasattr(type(fs), attr), f"class missing {attr}"


class _AsyncMemoryFileSystem(AsyncFileSystemWrapper):
    # unlike http: _strip_protocol is not the identity, and ukey is the default
    protocol = "memory"
    _strip_protocol = MemoryFileSystem._strip_protocol


class _AsyncUkeyFileSystem(_AsyncMemoryFileSystem):
    def __init__(self, **kwargs):  # sync mode on the cache's loop, like s3fs
        super().__init__(asynchronous=False, loop=asyncio.get_running_loop(), **kwargs)

    def ukey(self, path):  # a sync override that re-enters the loop, like s3fs's
        return self.info(path)["size"]


def _async_caching_fs(protocol, cache_dir, cls=_AsyncMemoryFileSystem, **kwargs):
    return fsspec.filesystem(
        protocol,
        fs=cls(fs=fsspec.filesystem("memory")),
        cache_storage=cache_dir,
        skip_instance_cache=True,
        **kwargs,
    )


def _count_downloads(fs):
    downloads = []
    inner_get_file = fs.fs._get_file

    async def counting_get_file(rpath, lpath, **kwargs):
        downloads.append(rpath)
        return await inner_get_file(rpath, lpath, **kwargs)

    fs.fs._get_file = counting_get_file
    return downloads


def test_partial_download_invisible(tmp_path, monkeypatch):
    # #639: a reader must never see a download that is still in flight
    mem = fsspec.filesystem("memory")
    mem.pipe("/afile", b"0123456789")
    fs = fsspec.filesystem(
        "simplecache", fs=mem, cache_storage=str(tmp_path), skip_instance_cache=True
    )
    inflight = threading.Event()

    def slow_get_file(rpath, lpath, **kwargs):
        with open(lpath, "wb") as f:
            f.write(b"01234")
            f.flush()
            inflight.set()
            time.sleep(0.2)
            f.write(b"56789")

    monkeypatch.setattr(mem, "get_file", slow_get_file)
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(fs.cat_file, "/afile")
        assert inflight.wait(5)
        assert fs.cat_file("/afile") == b"0123456789"
        assert first.result() == b"0123456789"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_partial_download_invisible_async(tmp_path, protocol):
    fsspec.filesystem("memory").pipe("/afile", b"0123456789")

    async def run():
        inflight = asyncio.Event()

        async def slow_get_file(rpath, lpath, **kwargs):
            with open(lpath, "wb") as f:  # noqa ASYNC230
                f.write(b"01234")
                f.flush()
                inflight.set()
                await asyncio.sleep(0.05)
                f.write(b"56789")

        fs = _async_caching_fs(protocol, str(tmp_path))
        fs.fs._get_file = slow_get_file
        first = asyncio.create_task(fs._cat_file("memory://afile"))
        await asyncio.wait_for(inflight.wait(), 5)
        assert await fs._cat_file("memory://afile") == b"0123456789"
        assert await first == b"0123456789"

    asyncio.run(run())
    assert not [f for f in os.listdir(tmp_path) if f.endswith(".part")]


def test_failed_download_cleans_up_tempfiles(tmp_path, monkeypatch):
    # a failed download leaves neither a .part file nor the final cache name
    mem = fsspec.filesystem("memory")
    mem.pipe("/afile", b"0123456789")
    fs = fsspec.filesystem(
        "simplecache", fs=mem, cache_storage=str(tmp_path), skip_instance_cache=True
    )

    def boom(rpath, lpath, **kwargs):
        with open(lpath, "wb") as f:
            f.write(b"0123")
        raise OSError("simulated download failure")

    with monkeypatch.context() as m:
        m.setattr(mem, "get_file", boom)
        with pytest.raises(OSError, match="simulated download failure"):
            fs.cat_file("/afile")
    assert os.listdir(tmp_path) == []
    assert fs.cat_file("/afile") == b"0123456789"


@pytest.mark.parametrize("method", ["cat", "cat_file"])
def test_failed_filecache_refresh_is_retried(tmp_path, monkeypatch, method):
    source = tmp_path / "source"
    source.write_bytes(b"old contents")
    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=str(tmp_path / "cache"),
        check_files=True,
        skip_instance_cache=True,
    )
    read = getattr(fs, method)
    assert read(str(source)) == b"old contents"
    source.write_bytes(b"updated source contents")

    def failed_download(rpath, lpath, **kwargs):
        pathlib.Path(lpath).write_bytes(b"partial")
        raise OSError("download failed")

    with monkeypatch.context() as patch:
        patch.setattr(fs.fs, "get_file", failed_download)
        with pytest.raises(OSError, match="download failed"):
            read(str(source))

    assert read(str(source)) == b"updated source contents"


def test_failed_filecache_batch_preparation_is_retried(tmp_path, monkeypatch):
    sources = [tmp_path / name for name in ("a", "b")]
    for source in sources:
        source.write_bytes(b"old contents")
    paths = [str(source) for source in sources]
    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=str(tmp_path / "cache"),
        check_files=True,
        skip_instance_cache=True,
    )
    fs.cat(paths)
    for source in sources:
        source.write_bytes(b"updated source contents")
    ukey = fs.fs.ukey

    def failed_lookup(path):
        if path == fs.fs._strip_protocol(paths[1]):
            raise OSError("metadata lookup failed")
        return ukey(path)

    with monkeypatch.context() as patch:
        patch.setattr(fs.fs, "ukey", failed_lookup)
        with pytest.raises(OSError, match="metadata lookup failed"):
            fs.cat(paths)

    assert fs.cat_file(paths[0]) == b"updated source contents"


def test_simplecache_cat_preserves_destination_hook(tmp_path):
    class NestedCache(SimpleCacheFileSystem):
        def _make_local_details(self, path):
            destination = super()._make_local_details(path)
            pathlib.Path(destination).parent.mkdir(parents=True, exist_ok=True)
            return destination

    source = tmp_path / "source"
    source.write_bytes(b"contents")
    cache = tmp_path / "cache"
    fs = NestedCache(
        target_protocol="file",
        cache_storage=str(cache),
        cache_mapper=lambda path: f"nested/{pathlib.Path(path).name}",
        skip_instance_cache=True,
    )
    assert fs.cat(str(source)) == b"contents"
    assert (cache / "nested" / "source").read_bytes() == b"contents"


def test_tempfile_busy_destination(tmp_path, monkeypatch):
    # windows: os.replace onto a busy destination raises; only a same-size file
    # written since the download started is a redundant concurrent copy
    def busy_replace(src, dst):
        raise PermissionError("destination is open in another process")

    monkeypatch.setattr(os, "replace", busy_replace)
    dst = tmp_path / "x"

    with _tempfile(str(dst)) as tmp:
        dst.write_bytes(b"payload")
        pathlib.Path(tmp).write_bytes(b"payload")
    assert dst.read_bytes() == b"payload"

    dst.write_bytes(b"stale")
    os.utime(dst, (0, 0))
    with pytest.raises(PermissionError), _tempfile(str(dst)) as tmp:
        pathlib.Path(tmp).write_bytes(b"fresh")
    assert dst.read_bytes() == b"stale"

    with pytest.raises(PermissionError), _tempfile(str(dst)) as tmp:
        dst.write_bytes(b"much longer content")
        pathlib.Path(tmp).write_bytes(b"short")

    with pytest.raises(PermissionError), _tempfile(str(tmp_path / "missing")) as tmp:
        pathlib.Path(tmp).write_bytes(b"payload")

    assert os.listdir(tmp_path) == ["x"]


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_async_cache_hits(tmp_path, protocol):
    # filecache's async _cat_file/_cat_ranges recorded no metadata, so every
    # call re-downloaded, within one instance and across instances
    fsspec.filesystem("memory").pipe("/afile", b"0123456789")

    async def run():
        fs = _async_caching_fs(protocol, str(tmp_path))
        downloads = _count_downloads(fs)
        ranges = await fs._cat_ranges(["memory://afile"] * 2, [0, 4], [4, 8])
        assert ranges == [b"0123", b"4567"]
        assert await fs._cat_file("memory://afile") == b"0123456789"
        assert len(downloads) == 1

        # a fresh instance over the same cache_storage must not re-download
        fs2 = _async_caching_fs(protocol, str(tmp_path))
        downloads2 = _count_downloads(fs2)
        assert await fs2._cat_file("memory://afile") == b"0123456789"
        assert downloads2 == []

    asyncio.run(run())


@pytest.mark.parametrize("cls", [_AsyncMemoryFileSystem, _AsyncUkeyFileSystem])
def test_filecache_async_check_files(tmp_path, cls):
    # check_files=True on the async paths: the recorded uid round-trips
    # through the async-safe ukey, and a remote change triggers a re-download
    mem = fsspec.filesystem("memory")
    mem.pipe("/cfile", b"version one")

    async def run():
        fs = _async_caching_fs("filecache", str(tmp_path), cls, check_files=True)
        downloads = _count_downloads(fs)
        assert await fs._cat_file("memory://cfile") == b"version one"
        assert await fs._cat_file("memory://cfile") == b"version one"
        mem.pipe("/cfile", b"version two, longer")
        assert await fs._cat_file("memory://cfile") == b"version two, longer"
        assert len(downloads) == 2

    asyncio.run(run())


def test_filecache_async_cat_ranges_on_error(tmp_path):
    # a missing remote path is reported per-range with on_error="return"
    mem = fsspec.filesystem("memory")
    mem.pipe("/exists", b"0123456789")

    async def run():
        fs = _async_caching_fs("filecache", str(tmp_path))
        returned = await fs._cat_ranges(
            ["memory://exists", "memory://missing"], [0, 0], [4, 4], on_error="return"
        )
        assert returned[0] == b"0123"
        assert isinstance(returned[1], FileNotFoundError)
        assert "missing" in str(returned[1])  # the remote error, not the local copy's
        with pytest.raises(FileNotFoundError, match="/missing"):
            await fs._cat_ranges(
                ["memory://missing", "memory://exists"],
                [0, 0],
                [4, 4],
                on_error="raise",
            )

    asyncio.run(run())


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_whole_file_cache_tail(tmp_path, protocol):
    fsspec.filesystem("memory").pipe("/tail/file", b"0123456789")
    fs = fsspec.filesystem(
        protocol, target_protocol="memory", cache_storage=str(tmp_path)
    )
    assert fs.tail("/tail/file", 3) == b"789"
    # a size at or beyond the file length returns the whole file rather than
    # seeking before the start, which plain local files reject
    assert fs.tail("/tail/file", 10) == b"0123456789"
    assert fs.tail("/tail/file", 20) == b"0123456789"
    assert fs.tail("/tail/file", 0) == b""


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_whole_file_cache_cat_file_negative(tmp_path, protocol):
    # `cat_file` with a negative start/end needs the file length; the plain
    # local file the cache returns has no `.size`, so it must be measured.
    fsspec.filesystem("memory").pipe("/neg/file", b"0123456789")
    fs = fsspec.filesystem(
        protocol, target_protocol="memory", cache_storage=str(tmp_path)
    )
    assert fs.cat_file("/neg/file", start=-3) == b"789"
    assert fs.cat_file("/neg/file", start=-4, end=-1) == b"678"
    assert fs.cat_file("/neg/file", start=2, end=5) == b"234"
    # start=None with a negative end must still read from the beginning
    assert fs.cat_file("/neg/file", start=None, end=-3) == b"0123456"
    assert fs.cat_file("/neg/file", end=-1) == b"012345678"


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_whole_file_cache_read_block(tmp_path, protocol):
    # `read_block` clamps against the file length, which likewise must not
    # rely on a `.size` attribute the plain local file lacks.
    fsspec.filesystem("memory").pipe("/rb/file", b"0123456789")
    fs = fsspec.filesystem(
        protocol, target_protocol="memory", cache_storage=str(tmp_path)
    )
    assert fs.read_block("/rb/file", 2, 4) == b"2345"
    assert fs.read_block("/rb/file", 0, None) == b"0123456789"
    assert fs.read_block("/rb/file", 8, 100) == b"89"


def test_simplecache_cat_ranges_downloads_uncached(tmp_path):
    m = fsspec.filesystem("memory")
    m.pipe({"/cat_ranges/one": b"0123456789", "/cat_ranges/two": b"abcdef"})
    fs = fsspec.filesystem(
        "simplecache", target_protocol="memory", cache_storage=str(tmp_path)
    )
    paths = ["/cat_ranges/one", "/cat_ranges/one", "/cat_ranges/two"]
    out = fs.cat_ranges(paths, [0, 5, 1], [2, 8, 3], on_error="raise")
    assert out == [b"01", b"567", b"bc"]
    assert len(os.listdir(tmp_path)) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["filecache", "simplecache"])
async def test_async_cat_ranges_downloads_uncached(tmp_path, protocol):
    from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper

    m = fsspec.filesystem("memory")
    m.pipe({"/cat_ranges/one": b"0123456789", "/cat_ranges/two": b"abcdef"})
    target = AsyncFileSystemWrapper(m, asynchronous=True)
    fs = fsspec.filesystem(
        protocol,
        fs=target,
        cache_storage=str(tmp_path),
        asynchronous=True,
        skip_instance_cache=True,
    )
    paths = ["/cat_ranges/one", "/cat_ranges/one", "/cat_ranges/two"]
    out = await fs._cat_ranges(paths, [0, 5, 1], [2, 8, 3], on_error="raise")
    assert out == [b"01", b"567", b"bc"]
    # a second call reads the files downloaded by the first one
    assert await fs._cat_ranges(paths[:1], [8], [10]) == [b"89"]


def test_simplecache_cat_ranges_target_get_file_without_on_error(tmp_path):
    class StrictGetFile(fsspec.implementations.memory.MemoryFileSystem):
        # like HTTPFileSystem in http_sync: no **kwargs on get_file
        def get_file(self, rpath, lpath, callback=None, outfile=None):
            with open(lpath, "wb") as f:
                f.write(self.cat_file(rpath))

    target = StrictGetFile(skip_instance_cache=True)
    target.pipe("/cat_ranges/one", b"0123456789")
    fs = fsspec.filesystem(
        "simplecache",
        fs=target,
        cache_storage=str(tmp_path),
        skip_instance_cache=True,
    )
    assert fs.cat_ranges(["/cat_ranges/one"], [0], [3]) == [b"012"]


def _filecache_with_one_entry(tmp_path, **kwargs):
    source = tmp_path / "source"
    source.mkdir()
    f = source / "data"
    f.write_bytes(b"data")
    fs = fsspec.filesystem(
        "filecache",
        target_protocol="file",
        cache_storage=str(tmp_path / "cache"),
        skip_instance_cache=True,
        **kwargs,
    )
    assert fs.cat(str(f)) == b"data"
    path = fs._strip_protocol(str(f))
    assert fs._check_file(path)
    return fs, path


def test_clear_expired_cache_accepts_zero(tmp_path):
    # expiry_time=0 means "older than zero seconds", i.e. drop everything, the
    # same value SimpleCacheFileSystem.clear_expired_cache accepts.
    fs, path = _filecache_with_one_entry(tmp_path)

    fs.clear_expired_cache(0)

    assert not fs._check_file(path)


def test_clear_expired_cache_honours_disabled_expiry(tmp_path):
    # __init__: "expiry_time ... Set to falsy to prevent expiry."
    fs, path = _filecache_with_one_entry(tmp_path, expiry_time=0)

    fs.clear_expired_cache()

    assert fs._check_file(path)


class _CountingCallback(fsspec.callbacks.Callback):
    # records the progress of the downloads that fill the cache (#1623)
    def __init__(self):
        super().__init__()
        self.sizes = []
        self.updates = []

    def set_size(self, size):
        self.sizes.append(size)
        super().set_size(size)

    def relative_update(self, inc=1):
        self.updates.append(inc)
        super().relative_update(inc)


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_callback_reports_download_on_open(tmp_path, m, protocol):
    m.pipe("/afile", b"0123456789")
    callback = _CountingCallback()
    fs = fsspec.filesystem(
        protocol, fs=m, cache_storage=str(tmp_path), callback=callback
    )

    # cache miss: open() downloads the file and the callback sees the bytes
    with fs.open("/afile", "rb") as f:
        assert f.read() == b"0123456789"
    assert callback.sizes == [10]
    assert sum(callback.updates) == 10

    # cache hit: nothing is downloaded, so nothing is reported
    callback.sizes.clear()
    callback.updates.clear()
    with fs.open("/afile", "rb") as f:
        assert f.read() == b"0123456789"
    assert callback.sizes == []
    assert callback.updates == []


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_callback_reports_multi_file_get(tmp_path, m, protocol):
    m.pipe({"/afile": b"aa", "/bfile": b"bbb"})
    callback = _CountingCallback()
    fs = fsspec.filesystem(
        protocol, fs=m, cache_storage=str(tmp_path), callback=callback
    )

    # cat() fills the cache with one get() over both files
    assert fs.cat(["/afile", "/bfile"]) == {"/afile": b"aa", "/bfile": b"bbb"}
    assert callback.sizes == [2]
    assert callback.updates == [1, 1]

    callback.sizes.clear()
    callback.updates.clear()
    assert fs.cat(["/afile", "/bfile"]) == {"/afile": b"aa", "/bfile": b"bbb"}
    assert callback.sizes == []


@pytest.mark.parametrize("protocol", ["simplecache", "filecache"])
def test_callback_reports_download_async(tmp_path, protocol):
    fsspec.filesystem("memory").pipe("/afile", b"0123456789")
    callback = _CountingCallback()

    async def run():
        fs = _async_caching_fs(protocol, str(tmp_path), callback=callback)
        assert await fs._cat_file("memory://afile") == b"0123456789"
        assert callback.sizes == [10]
        assert sum(callback.updates) == 10

        callback.sizes.clear()
        callback.updates.clear()
        assert await fs._cat_file("memory://afile") == b"0123456789"
        assert callback.sizes == []

    asyncio.run(run())


@pytest.mark.parametrize("uploaded", [0, 1])
@pytest.mark.parametrize("cleanup_error", [False, True])
@pytest.mark.parametrize("error_type", [OSError, KeyboardInterrupt])
def test_write_transaction_failed_upload_ends_transaction(
    tmp_path, m, monkeypatch, uploaded, cleanup_error, error_type
):
    fs = fsspec.filesystem("simplecache", fs=m, cache_storage=str(tmp_path))
    original_put = m.put
    error = error_type("controlled upload failure")

    def failed_put(lpaths, rpaths, **kwargs):
        if uploaded:
            original_put(lpaths[:uploaded], rpaths[:uploaded], **kwargs)
        raise error

    if cleanup_error:
        original_discard = LocalTempFile.discard
        discards = []

        def failed_discard(file):
            discards.append(file.path)
            if len(discards) == 1:
                raise OSError("controlled discard failure")
            original_discard(file)

        monkeypatch.setattr(LocalTempFile, "discard", failed_discard)

    monkeypatch.setattr(m, "put", failed_put)
    with pytest.raises(error_type) as raised:
        with fs.transaction as transaction:
            fs.pipe("/first", b"first")
            fs.pipe("/second", b"second")
    assert raised.value is error
    assert not fs._intrans
    assert fs._transaction is None
    assert transaction.fs is None
    assert not transaction.files
    # Cached filesystem instances must also be usable through a later lookup.
    assert fsspec.filesystem("simplecache", fs=m, cache_storage=str(tmp_path)) is fs
    assert not list(tmp_path.iterdir())
    if cleanup_error:
        assert set(discards) == {"/first", "/second"}
    # Bulk transfers are not atomic: do not delete already-uploaded remote files.
    assert m.exists("/first") == bool(uploaded)
    assert not m.exists("/second")
    if uploaded:
        assert m.cat("/first") == b"first"

    monkeypatch.setattr(m, "put", original_put)
    fs.pipe("/after-failure", b"visible")
    assert m.cat("/after-failure") == b"visible"
    with fs.transaction:
        fs.pipe("/next-transaction", b"committed")
    assert m.cat("/next-transaction") == b"committed"


def test_simplecache_pipe_file_create_mode(tmp_path):
    fs = fsspec.filesystem(
        "simplecache", target_protocol="memory", cache_storage=str(tmp_path)
    )
    fs.pipe_file("/pipe_mode/f", b"original")
    with pytest.raises(FileExistsError):
        fs.pipe_file("/pipe_mode/f", b"replaced", mode="create")
    assert fs.cat_file("/pipe_mode/f") == b"original"
    fs.pipe_file("/pipe_mode/f", b"replaced")
    assert fs.cat_file("/pipe_mode/f") == b"replaced"
    fs.pipe_file("/pipe_mode/new", b"x", mode="create")
    assert fs.cat_file("/pipe_mode/new") == b"x"


@pytest.mark.parametrize(
    "codec,suffix", [("gzip", "gz"), ("bz2", "bz2"), ("xz", "xz"), ("zip", "zip")]
)
@pytest.mark.parametrize("infer", [False, True])
@pytest.mark.parametrize("warm", [False, True])
def test_simplecache_compressed_ranges_representation(
    tmp_path, m, codec, suffix, infer, warm
):
    if codec not in compr:
        pytest.skip(f"{codec} is unavailable")
    path = f"/compressed-ranges/data.{suffix}"
    data = b"0123456789abcdefghijklmnopqrstuvwxyz"
    with m.open(path, "wb") as raw:
        with compr[codec](raw, mode="wb") as compressed:
            compressed.write(data)
    options = {
        "fs": m,
        "cache_storage": str(tmp_path),
        "compression": "infer" if infer else codec,
        "skip_instance_cache": True,
    }
    fs = fsspec.filesystem("simplecache", **options)
    if warm:
        with fs.open(path, "rb") as f:
            assert f.read() == data

    assert fs.cat_ranges(
        [path] * 4, [0, 5, -5, 2], [2, 8, None, None], on_error="raise"
    ) == [data[:2], data[5:8], data[-5:], data[2:]]
    assert pathlib.Path(fs._check_file(path)).read_bytes() == data
    assert len(list(tmp_path.iterdir())) == 1

    # A fresh instance must open the range-filled cache without the source.
    m.rm(path)
    reloaded = fsspec.filesystem("simplecache", **options)
    for cached_fs in (fs, reloaded):
        with cached_fs.open(path, "rb") as f:
            assert f.read() == data
        assert cached_fs.cat_ranges([path], 3, 9) == [data[3:9]]


@pytest.mark.parametrize("compression", [None, "infer"])
def test_simplecache_compressed_ranges_raw_control(tmp_path, m, compression):
    path = "/compressed-ranges/data.unknown"
    encoded = gzip.compress(b"do not infer a codec without a known suffix")
    m.pipe(path, encoded)
    options = {
        "fs": m,
        "cache_storage": str(tmp_path),
        "compression": compression,
        "skip_instance_cache": True,
    }
    fs = fsspec.filesystem("simplecache", **options)
    assert fs.cat_ranges([path, path], [0, -5], [8, None]) == [
        encoded[:8],
        encoded[-5:],
    ]
    m.rm(path)
    with fsspec.filesystem("simplecache", **options).open(path, "rb") as f:
        assert f.read() == encoded
    assert len(list(tmp_path.iterdir())) == 1


@pytest.mark.parametrize("on_error", ["return", "raise"])
def test_simplecache_compressed_ranges_decode_failure(tmp_path, m, on_error):
    warm, first, bad = [
        f"/compressed-ranges/{name}.gz" for name in ("warm", "first", "bad")
    ]
    data = b"decoded contents"
    m.pipe({warm: gzip.compress(data), first: gzip.compress(data), bad: b"not gzip"})
    fs = fsspec.filesystem(
        "simplecache",
        fs=m,
        compression="gzip",
        cache_storage=str(tmp_path),
        skip_instance_cache=True,
    )
    with fs.open(warm, "rb") as f:
        assert f.read() == data
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    m.rm(warm)

    # The first cold source decodes before the later member fails. Neither
    # cold cache name may be published, and the existing warm entry survives.
    with pytest.raises((OSError, EOFError)):
        fs.cat_ranges([warm, first, bad], 0, None, on_error=on_error)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before
    assert not fs._check_file(first)
    assert not fs._check_file(bad)
    with fs.open(warm, "rb") as f:
        assert f.read() == data

    m.pipe(bad, gzip.compress(data))
    assert fs.cat_ranges([warm, first, bad], 0, None) == [data] * 3
    assert len(list(tmp_path.iterdir())) == 3
    assert not list(tmp_path.glob("*.part"))


def test_simplecache_compressed_ranges_inner_permission_error(tmp_path, m, monkeypatch):
    data = b"equal-size encoded and decoded representations"
    encoded = bytes(value ^ 0x5A for value in data)

    class Decoder:
        # A registered streaming decoder need not implement a context manager.
        def __init__(self, source, mode):
            assert mode == "rb"
            self.source = source

        def read(self, size):
            return bytes(value ^ 0x5A for value in self.source.read(size))

    monkeypatch.setitem(compr, "test-equal-size", Decoder)
    path = "/compressed-ranges/equal-size.bin"
    m.pipe(path, encoded)
    fs = fsspec.filesystem(
        "simplecache",
        fs=m,
        compression="test-equal-size",
        cache_storage=str(tmp_path),
        skip_instance_cache=True,
    )
    replace = os.replace
    getmtime = os.path.getmtime
    attempts = []

    def coarse_mtime(path):
        return 1234567890.0 if str(path).endswith(".part") else getmtime(path)

    def deny_inner_replace(source, destination):
        if str(destination).endswith(".part"):
            attempts.append(
                (
                    pathlib.Path(source).read_bytes(),
                    pathlib.Path(destination).read_bytes(),
                )
            )
            raise PermissionError("inner decoded replacement denied")
        return replace(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(os.path, "getmtime", coarse_mtime)
        patch.setattr(os, "replace", deny_inner_replace)
        with pytest.raises(PermissionError, match="inner decoded replacement denied"):
            fs.cat_ranges([path], 0, None, on_error="raise")
    assert attempts == [(data, encoded)]
    assert len(data) == len(encoded)
    assert list(tmp_path.iterdir()) == []
    assert not fs._check_file(path)

    assert fs.cat_ranges([path], 0, None, on_error="raise") == [data]
    assert pathlib.Path(fs._check_file(path)).read_bytes() == data
    assert len(list(tmp_path.iterdir())) == 1


@pytest.mark.parametrize("compression", [None, "gzip"])
def test_simplecache_compressed_ranges_outer_concurrent_copy(
    tmp_path, m, monkeypatch, compression
):
    data = b"complete concurrent cache copy"
    encoded = gzip.compress(data)
    expected = encoded if compression is None else data
    path = "/compressed-ranges/concurrent.gz"
    m.pipe(path, encoded)
    fs = fsspec.filesystem(
        "simplecache",
        fs=m,
        compression=compression,
        cache_storage=str(tmp_path),
        skip_instance_cache=True,
    )
    replace = os.replace
    attempts = []

    def concurrent_copy(source, destination):
        if not str(destination).endswith(".part"):
            copied = pathlib.Path(source).read_bytes()
            pathlib.Path(destination).write_bytes(copied)
            attempts.append(copied)
            raise PermissionError("a concurrent complete destination is busy")
        return replace(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(os.path, "getmtime", lambda path: 1234567890.0)
        patch.setattr(os, "replace", concurrent_copy)
        assert fs.cat_ranges([path], 0, None, on_error="raise") == [expected]
    assert attempts == [expected]
    assert pathlib.Path(fs._check_file(path)).read_bytes() == expected
    assert len(list(tmp_path.iterdir())) == 1
    assert not list(tmp_path.glob("*.part"))


@pytest.mark.parametrize("legacy", [False, True])
def test_simplecache_compressed_ranges_callbacks(tmp_path, m, monkeypatch, legacy):
    class RangeCallback(_CountingCallback):
        def __init__(self):
            super().__init__()
            self.children = []

        def child(self, source, destination):
            child = _CountingCallback()
            self.children.append((source, destination, child))
            return child

        def branch(self, source, destination, kwargs):
            kwargs["callback"] = self.child(source, destination)

        def branched(self, source, destination, **kwargs):
            if legacy:
                return super().branched(source, destination, **kwargs)
            return self.child(source, destination)

    paths = ["/compressed-ranges/one.gz", "/compressed-ranges/two.gz"]
    data = [b"first decoded contents", b"second decoded contents"]
    encoded = [gzip.compress(value) for value in data]
    m.pipe(dict(zip(paths, encoded)))
    callback = RangeCallback()
    fs = fsspec.filesystem(
        "simplecache",
        fs=m,
        compression="gzip",
        cache_storage=str(tmp_path),
        callback=callback,
        skip_instance_cache=True,
    )
    get = m.get
    calls = []

    def record_get(rpaths, lpaths, **kwargs):
        calls.append((rpaths, lpaths, kwargs))
        return get(rpaths, lpaths, **kwargs)

    monkeypatch.setattr(m, "get", record_get)
    arguments = ([paths[0], paths[0], paths[1]], [0, 2, 1], [2, 5, 4])
    expected = [data[0][:2], data[0][2:5], data[1][1:4]]
    assert fs.cat_ranges(*arguments, on_error="raise") == expected
    assert len(calls) == 1
    assert calls[0][0] == paths
    assert calls[0][2] == {"callback": callback}
    assert calls[0][2]["callback"] is callback
    assert [destination for _, destination, _ in callback.children] == calls[0][1]
    assert callback.sizes == [2]
    assert callback.updates == [1, 1]
    assert [source for source, _, _ in callback.children] == paths
    for (_, destination, child), value in zip(callback.children, encoded):
        assert destination.endswith(".part")
        assert child.sizes == [len(value)]
        assert sum(child.updates) == len(value)

    calls.clear()
    callback.sizes.clear()
    callback.updates.clear()
    callback.children.clear()
    assert fs.cat_ranges(*arguments, on_error="raise") == expected
    assert calls == []
    assert callback.sizes == []
    assert callback.updates == []
    assert callback.children == []


@pytest.mark.parametrize("operation", ["open", "cat_ranges"])
@pytest.mark.parametrize("after_block", [False, True])
def test_simplecache_compressed_ranges_none_read(
    tmp_path, m, monkeypatch, operation, after_block
):
    decoders = []

    class Decoder:
        def __init__(self, source, mode):
            assert mode == "rb"
            self.encoded = source.read()
            self.reads = 0
            self.none_returns = 0
            self.eof = False
            if self.encoded == b"good":
                blocks = [b"earlier decoded contents", b""]
            else:
                assert self.encoded == b"bad"
                blocks = ([b"partial decoded contents"] if after_block else []) + [
                    None,
                    b"remainder if retried",
                    b"",
                ]
            self.blocks = iter(blocks)
            decoders.append(self)

        def read(self, size):
            self.reads += 1
            block = next(self.blocks, b"")
            if block is None:
                self.none_returns += 1
            elif block == b"":
                self.eof = True
            return block

    monkeypatch.setitem(compr, "test-none-read", Decoder)
    good, bad = "/compressed-ranges/good.bin", "/compressed-ranges/bad.bin"
    m.pipe({good: b"good", bad: b"bad"})
    fs = fsspec.filesystem(
        "simplecache",
        fs=m,
        compression="test-none-read",
        cache_storage=str(tmp_path),
        skip_instance_cache=True,
    )
    paths = [good, bad] if operation == "cat_ranges" else [bad]
    with pytest.raises(TypeError):
        if operation == "cat_ranges":
            fs.cat_ranges(paths, 0, None, on_error="raise")
        else:
            with fs.open(bad, "rb") as f:
                f.read()

    assert [decoder.encoded for decoder in decoders] == [m.cat_file(p) for p in paths]
    if operation == "cat_ranges":
        # An earlier cold member completed decoding, but remains unpublished.
        assert decoders[0].eof
    decoder = decoders[-1]
    assert decoder.none_returns == 1
    assert decoder.reads == (2 if after_block else 1)
    assert not decoder.eof
    assert all(not fs._check_file(path) for path in paths)
    assert list(tmp_path.iterdir()) == []
    assert not list(tmp_path.glob("*.part"))
