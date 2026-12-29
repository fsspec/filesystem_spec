import asyncio
import threading

import pytest

import fsspec
from fsspec.asyn import AsyncFileSystem
from fsspec.registry import register_implementation
from fsspec.spec import AbstractFileSystem


class SyncDummyFS(AbstractFileSystem):
    cachable = True
    async_impl = False
    protocol = "syncdummy"


class AsyncDummyFS(AsyncFileSystem):
    cachable = True
    protocol = "asyncdummy"


@pytest.fixture(autouse=True)
def dummy_fs_setup():
    register_implementation("syncdummy", SyncDummyFS)
    register_implementation("asyncdummy", AsyncDummyFS)
    SyncDummyFS.clear_instance_cache()
    AsyncDummyFS.clear_instance_cache()
    yield
    SyncDummyFS.clear_instance_cache()
    AsyncDummyFS.clear_instance_cache()


def test_async_fs_sync_mode_shares_instance():
    results = {}
    lock = threading.Lock()

    def worker(thread_id):
        with lock:
            fs = fsspec.filesystem("asyncdummy", asynchronous=False)
        results[thread_id] = id(fs)

    t1 = threading.Thread(target=worker, args=(1,))
    t2 = threading.Thread(target=worker, args=(2,))

    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert results[1] == results[2]


def test_async_fs_async_mode_does_not_share():
    results = {}
    lock = threading.Lock()
    barrier = threading.Barrier(2)

    def worker(thread_id):
        barrier.wait()
        with lock:
            fs = fsspec.filesystem("asyncdummy", asynchronous=True)
        results[thread_id] = id(fs)

    t1 = threading.Thread(target=worker, args=(1,))
    t2 = threading.Thread(target=worker, args=(2,))

    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert results[1] != results[2]


def test_async_fs_cache_tracks_live_loops():
    async def get_fs():
        return AsyncDummyFS(asynchronous=True)

    with asyncio.Runner() as first, asyncio.Runner() as second:
        a = first.run(get_fs())
        b = second.run(get_fs())
        assert a is not b
        assert first.run(get_fs()) is a

    c = asyncio.run(get_fs())
    assert c is not a and c is not b
    (cached,) = AsyncDummyFS._cache.values()
    assert cached is c


def test_current_keeps_latest_options_across_loops():
    async def get_fs(name):
        return AsyncDummyFS(asynchronous=True, name=name)

    async def current():
        return AsyncDummyFS.current()

    with asyncio.Runner() as first, asyncio.Runner() as second:
        a = first.run(get_fs("a"))
        b = second.run(get_fs("b"))
        assert first.run(current()) is b
        other = second.run(get_fs("a"))
        assert first.run(current()) is a
        assert second.run(current()) is other
        assert AsyncDummyFS.current() is other


def test_sync_fs_does_not_share():
    results = {}
    lock = threading.Lock()
    barrier = threading.Barrier(2)

    def worker(thread_id):
        barrier.wait()
        with lock:
            fs = fsspec.filesystem("syncdummy")
        results[thread_id] = id(fs)

    t1 = threading.Thread(target=worker, args=(1,))
    t2 = threading.Thread(target=worker, args=(2,))

    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert results[1] != results[2]
