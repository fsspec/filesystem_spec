import pickle
import string
import time
from concurrent.futures import wait
from threading import Event

import pytest

from fsspec.caching import (
    BackgroundBlockCache,
    BlockCache,
    BytesCache,
    FirstChunkCache,
    MMapCache,
    ReadAheadCache,
    caches,
    register_cache,
)
from fsspec.implementations.cached import WholeFileCacheFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.spec import AbstractBufferedFile, AbstractFileSystem


def test_cache_getitem(Cache_imp):
    cacher = Cache_imp(4, letters_fetcher, len(string.ascii_letters))
    assert cacher._fetch(0, 4) == b"abcd"
    assert cacher._fetch(None, 4) == b"abcd"
    assert cacher._fetch(2, 4) == b"cd"
    assert cacher._fetch(0, None) == string.ascii_letters.encode()


@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize(
    "parts",
    [{}, {(0, 10): b"0123456789"}, {(5, 10): b"56789", (0, 5): b"01234"}],
)
def test_known_parts_preserve_input(parts, strict):
    parts = parts.copy()
    expected = parts.copy()
    cache = caches["parts"](None, None, 10, parts, strict=strict)
    assert parts == expected
    assert cache.data is not parts
    if parts:
        assert cache._fetch(0, 10) == b"0123456789"


def test_block_cache_lru():
    # BlockCache is a cache that stores blocks of data and uses LRU to evict
    block_size = 4
    cache = BlockCache(
        block_size, letters_fetcher, len(string.ascii_letters), maxblocks=2
    )
    # miss
    cache._fetch(0, 2)
    assert cache.cache_info().misses == 1
    assert cache.cache_info().currsize == 1
    assert cache.total_requested_bytes == block_size * cache.miss_count
    assert cache.size == 52

    # hit
    cache._fetch(0, 2)
    assert cache.cache_info().misses == 1
    assert cache.cache_info().currsize == 1
    assert cache.total_requested_bytes == block_size * cache.miss_count

    # hit
    cache._fetch(0, 2)
    assert cache.cache_info().misses == 1
    assert cache.cache_info().currsize == 1
    # this works as a counter since all the reads are from the cache
    assert cache.hit_count == 3
    assert cache.miss_count == 1
    # so far only 4 bytes have been read using range requests
    assert cache.total_requested_bytes == block_size * cache.miss_count

    # miss
    cache._fetch(4, 6)
    assert cache.cache_info().misses == 2
    assert cache.cache_info().currsize == 2
    assert cache.total_requested_bytes == block_size * cache.miss_count

    # miss & evict
    cache._fetch(12, 13)
    assert cache.cache_info().misses == 3
    assert cache.cache_info().currsize == 2
    assert cache.hit_count == 5
    assert cache.miss_count == 3
    assert cache.total_requested_bytes == block_size * cache.miss_count


@pytest.mark.parametrize("cache_cls", [BlockCache, BackgroundBlockCache])
@pytest.mark.parametrize("size", [1, 6, 8])
def test_block_cache_final_range(cache_cls, size):
    data = b"abcdefgh"[:size]
    requests = []

    def fetch(start, end):
        assert 0 <= start < end <= len(data)
        requests.append((start, end))
        return data[start:end]

    cache = cache_cls(4, fetch, len(data))
    try:
        assert cache._fetch(0, None) == data
        if cache_cls is BlockCache:
            # a run of missing blocks is fetched in one request
            expected = [(0, size)]
        else:
            expected = [(start, min(start + 4, size)) for start in range(0, size, 4)]
        assert requests == expected
        assert cache.total_requested_bytes == size
        assert cache._fetch(size - 1, size) == data[-1:]
        assert requests == expected
    finally:
        if isinstance(cache, BackgroundBlockCache):
            cache.close()


def test_block_cache_lru_no_redundant_reads():
    block_size = 4
    maxblocks = 2
    cache = BlockCache(
        block_size, letters_fetcher, len(string.ascii_letters), maxblocks=maxblocks
    )
    cache._fetch(0, block_size * (maxblocks + 1))
    assert cache.cache_info().misses == 3


def test_background_block_cache_no_redundant_reads():
    block_size = 4
    maxblocks = 2
    cache = BackgroundBlockCache(
        block_size, letters_fetcher, len(string.ascii_letters), maxblocks=maxblocks
    )
    try:
        # More blocks than the LRU holds: each block is fetched once, not again
        # after being evicted while the earlier ones were prefetched.
        data = cache._fetch(0, block_size * (maxblocks + 1))
        assert data == string.ascii_letters[: block_size * (maxblocks + 1)].encode()
        assert cache.cache_info().misses == maxblocks + 1
    finally:
        cache.close()


def test_background_block_cache_read_ending_on_block_boundary():
    block_size = 4
    cache = BackgroundBlockCache(block_size, letters_fetcher, len(string.ascii_letters))
    try:
        # Only block 0 is needed; block 1 is left to the background prefetch.
        assert cache._fetch(0, block_size) == b"abcd"
        assert cache.cache_info().misses == 1
        assert cache._fetch(block_size, 2 * block_size) == b"efgh"
        assert cache._fetch(2, 2 * block_size) == b"cdefgh"
    finally:
        cache.close()


@pytest.mark.parametrize("length_delta", [-1, 1])
def test_background_block_cache_retries_wrong_size_block(length_delta):
    data = b"ABCDEFGHIJKLMN"
    calls = []

    def fetch(start, end):
        calls.append((start, end))
        if (start, end) == (4, 8) and calls.count((4, 8)) == 1:
            return data[start : end + length_delta]
        return data[start:end]

    with AbstractBufferedFile(
        MemoryFileSystem(),
        "path",
        block_size=4,
        cache_type="background",
        size=len(data),
    ) as f:
        f.cache.fetcher = fetch
        with pytest.raises(OSError, match="offset 4"):
            f.read(len(data))
        assert f.tell() == 0
        assert f.read(len(data)) == data
        assert calls.count((4, 8)) == 2
        assert calls.count((0, 4)) == 1
        assert f.read(1) == b""


@pytest.mark.parametrize("completed", [False, True], ids=["pending", "completed"])
def test_background_block_cache_discards_short_prefetch(completed, monkeypatch):
    data = b"ABCDEFGHIJKL"
    release = Event()
    calls = []

    def fetch(start, end):
        calls.append((start, end))
        if (start, end) == (4, 8) and calls.count((4, 8)) == 1:
            assert release.wait(5)
            return data[start : end - 1]
        return data[start:end]

    with AbstractBufferedFile(
        MemoryFileSystem(),
        "path",
        block_size=4,
        cache_type="background",
        size=len(data),
    ) as f:
        f.cache.fetcher = fetch
        try:
            assert f.read(4) == b"ABCD"
            future = f.cache._fetch_future
            assert future is not None
            if completed:
                release.set()
                assert wait([future], timeout=5).done == {future}
            else:
                assert not future.done()
                result = future.result

                def finish_prefetch():
                    release.set()
                    return result(timeout=5)

                monkeypatch.setattr(future, "result", finish_prefetch)

            # A short block returned by a prefetch must be fetched again.
            f.seek(0)
            assert f.read(len(data)) == data
            assert calls.count((4, 8)) == 2
            assert calls.count((0, 4)) == 1
        finally:
            release.set()


def test_background_block_cache_no_prefetch_past_the_last_block():
    block_size = 4
    letters = string.ascii_letters.encode()
    cache = BackgroundBlockCache(block_size, letters_fetcher, len(letters), maxblocks=4)
    try:
        # reading the last block must not prefetch the block after it: blocks are
        # numbered 0..nblocks-1, so there is no such block to fetch
        assert (
            cache._fetch(len(letters) - block_size, len(letters))
            == letters[-block_size:]
        )
        time.sleep(0.1)

        # a later read joins the prefetch, which is where an entry for a block
        # that does not exist would otherwise land in the LRU
        cache._fetch(0, block_size)
        time.sleep(0.1)

        # the LRU keys are the lru_cache argument tuples; the block number is
        # the first element, the content the value
        cached = {
            key[0]: value for key, value in cache._fetch_block_cached._cache.items()
        }
        assert cached, "no blocks were cached"
        assert all(block < cache.nblocks for block in cached), sorted(cached)
        assert b"" not in cached.values(), sorted(cached)
    finally:
        cache.close()


def test_first_cache():
    """
    FirstChunkCache is a cache that only caches the first chunk of data
    when some of that first block is requested.
    """
    block_size = 5
    cache = FirstChunkCache(block_size, letters_fetcher, len(string.ascii_letters))
    assert cache.cache is None
    assert cache._fetch(12, 15) == letters_fetcher(12, 15)
    assert cache.miss_count == 1
    assert cache.hit_count == 0
    assert cache.cache is None
    total_requested_bytes = 15 - 12
    assert cache.total_requested_bytes == total_requested_bytes

    # because we overlap with the cache range, it will be cached
    assert cache._fetch(3, 10) == letters_fetcher(3, 10)
    assert cache.miss_count == 2
    assert cache.hit_count == 0
    # we'll read the first 5 and then the rest
    total_requested_bytes += block_size + 5
    assert cache.total_requested_bytes == total_requested_bytes

    # partial hit again
    assert cache._fetch(3, 10) == letters_fetcher(3, 10)
    assert cache.miss_count == 2
    assert cache.hit_count == 1
    # we have the first 5 bytes cached
    total_requested_bytes += 10 - 5
    assert cache.total_requested_bytes == total_requested_bytes

    assert cache.cache == letters_fetcher(0, 5)
    assert cache._fetch(0, 4) == letters_fetcher(0, 4)
    assert cache.hit_count == 2
    assert cache.miss_count == 2
    assert cache.total_requested_bytes == 18


def test_readahead_cache():
    """
    ReadAheadCache is a cache that reads ahead of the requested range.
    If the access pattern is not sequential it will be very inefficient.
    """
    block_size = 5
    cache = ReadAheadCache(block_size, letters_fetcher, len(string.ascii_letters))
    assert cache._fetch(12, 15) == letters_fetcher(12, 15)
    assert cache.miss_count == 1
    assert cache.hit_count == 0
    total_requested_bytes = 15 - 12 + block_size
    assert cache.total_requested_bytes == total_requested_bytes

    assert cache._fetch(3, 10) == letters_fetcher(3, 10)
    assert cache.miss_count == 2
    assert cache.hit_count == 0
    assert len(cache.cache) == 12
    total_requested_bytes += (10 - 3) + block_size
    assert cache.total_requested_bytes == total_requested_bytes

    # caache hit again
    assert cache._fetch(3, 10) == letters_fetcher(3, 10)
    assert cache.miss_count == 2
    assert cache.hit_count == 1
    assert len(cache.cache) == 12
    assert cache.total_requested_bytes == total_requested_bytes
    assert cache.cache == letters_fetcher(3, 15)

    # cache miss
    assert cache._fetch(0, 4) == letters_fetcher(0, 4)
    assert cache.hit_count == 1
    assert cache.miss_count == 3
    assert len(cache.cache) == 9
    total_requested_bytes += (4 - 0) + block_size
    assert cache.total_requested_bytes == total_requested_bytes


def test_bytes_cache_range_ending_at_cache_end():
    """
    A range that stops exactly where the cached data stops is already held in
    full, so it must be served without going back to the fetcher.
    """
    block_size = 5
    calls = []

    def counting_fetcher(start, end):
        calls.append((start, end))
        return letters_fetcher(start, end)

    cache = BytesCache(block_size, counting_fetcher, len(string.ascii_letters))

    assert cache._fetch(0, 5) == letters_fetcher(0, 5)
    assert cache.miss_count == 1
    assert cache.hit_count == 0
    # the read ahead leaves the cache holding [0, 10)
    assert calls == [(0, 10)]

    # ends exactly at the end of the cached range: every byte is already here
    assert cache._fetch(5, 10) == letters_fetcher(5, 10)
    assert cache.hit_count == 1
    assert cache.miss_count == 1
    assert calls == [(0, 10)]


def _fetcher(start, end):
    return b"0" * (end - start)


def letters_fetcher(start, end):
    return string.ascii_letters[start:end].encode()


def multi_letters_fetcher(ranges):
    return [string.ascii_letters[start:end].encode() for start, end in ranges]


not_parts_caches = {k: v for k, v in caches.items() if k != "parts"}


@pytest.fixture(params=not_parts_caches.values(), ids=list(not_parts_caches))
def Cache_imp(request):
    return request.param


def test_cache_empty_file(Cache_imp):
    blocksize = 5
    size = 0
    cache = Cache_imp(blocksize, _fetcher, size)
    assert cache._fetch(0, 0) == b""


def test_cache_fetch_past_end_of_file(Cache_imp):
    # Reading past the end of the file returns the available bytes rather than
    # raising: `read(n)` yields at most n bytes. BlockCache/BackgroundBlockCache
    # used to overflow their block count and raise ValueError here.
    blocksize = 5
    size = len(string.ascii_letters)
    cache = Cache_imp(blocksize, letters_fetcher, size)
    assert cache._fetch(0, size + 3 * blocksize) == string.ascii_letters.encode()


def test_cache_pickleable(Cache_imp):
    blocksize = 5
    size = 100
    cache = Cache_imp(blocksize, _fetcher, size)
    cache._fetch(0, 5)  # fill in cache
    payload = pickle.dumps(cache)
    assert cache._fetch(0, 10) == b"0" * 10
    unpickled = pickle.loads(payload)
    assert isinstance(unpickled, Cache_imp)
    assert unpickled.blocksize == blocksize
    assert unpickled.size == size
    assert unpickled._fetch(0, 10) == b"0" * 10


def test_first_cache_without_fetcher():
    c = FirstChunkCache(5, letters_fetcher, 52)
    assert c.cache is None
    assert c._fetch(12, 15) == letters_fetcher(12, 15)
    assert c.cache is None
    assert c._fetch(3, 10) == letters_fetcher(3, 10)
    assert c.cache == letters_fetcher(0, 5)
    c.fetcher = None
    assert c._fetch(1, 4) == letters_fetcher(1, 4)


@pytest.mark.parametrize("payload", [b"payload", b""], ids=["nonempty", "empty"])
@pytest.mark.parametrize("persistent", [False, True])
@pytest.mark.parametrize("close_mode", ["explicit", "context", "exception"])
def test_mmap_closes_with_file(payload, persistent, close_mode, tmp_path):
    fs = MemoryFileSystem()
    path = "/mmap-close-" + tmp_path.name
    fs.pipe_file(path, payload)
    stream = AbstractBufferedFile(
        fs,
        path,
        mode="rb",
        block_size=4,
        cache_type="mmap",
        cache_options={"location": str(tmp_path / "mapped") if persistent else None},
    )
    mapping = stream.cache.cache
    try:
        if close_mode == "explicit":
            assert stream.read() == payload
            stream.close()
        elif close_mode == "context":
            with stream:
                assert stream.read() == payload
        else:
            with pytest.raises(RuntimeError, match="stop"):
                with stream:
                    assert stream.read() == payload
                    raise RuntimeError("stop")
        assert stream.closed
        assert stream.cache is None
        if payload:
            assert mapping.closed
            if persistent:
                assert (tmp_path / "mapped").read_bytes() == payload
        stream.close()
    finally:
        stream.close()
        if payload:
            mapping.close()


def test_mmap_cache(mocker):
    fetcher = mocker.Mock(wraps=letters_fetcher)
    c = MMapCache(5, fetcher, 52)
    assert c._fetch(6, 8) == letters_fetcher(6, 8)
    assert fetcher.call_count == 1
    assert c._fetch(17, 22) == letters_fetcher(17, 22)
    assert fetcher.call_count == 2
    assert c._fetch(1, 38) == letters_fetcher(1, 38)
    assert fetcher.call_count == 5

    multi_fetcher = mocker.Mock(wraps=multi_letters_fetcher)
    m = MMapCache(5, fetcher, size=52, multi_fetcher=multi_fetcher)
    assert m._fetch(6, 8) == letters_fetcher(6, 8)
    assert multi_fetcher.call_count == 1
    assert m._fetch(17, 22) == letters_fetcher(17, 22)
    assert multi_fetcher.call_count == 2
    assert m._fetch(1, 38) == letters_fetcher(1, 38)
    assert multi_fetcher.call_count == 3
    assert fetcher.call_count == 5


@pytest.mark.parametrize("remove_location", [False, True])
def test_mmap_cache_pickle_named_location(tmp_path, remove_location):
    location = tmp_path / "cached"
    cache = MMapCache(5, letters_fetcher, 52, location=str(location))
    assert cache._fetch(6, 8) == letters_fetcher(6, 8)
    payload = pickle.dumps(cache)
    requested = cache.total_requested_bytes
    cache.cache.close()
    if remove_location:
        location.unlink()

    restored = pickle.loads(payload)
    try:
        assert restored._fetch(6, 8) == letters_fetcher(6, 8)
        assert restored.total_requested_bytes == requested + (
            5 if remove_location else 0
        )
    finally:
        restored.cache.close()


def test_mmap_cache_new_named_location_clears_shared_blocks(tmp_path):
    blocks = {1}
    cache = MMapCache(5, letters_fetcher, 52, str(tmp_path / "cached"), blocks)
    try:
        assert cache.blocks is blocks
        assert blocks == set()
        assert cache._fetch(6, 8) == letters_fetcher(6, 8)
        assert blocks == {1}
    finally:
        cache.cache.close()


def test_mmap_cache_http_reader_recreates_location(server, tmp_path):
    import fsspec

    location = tmp_path / "cached"
    fs = fsspec.filesystem(
        "http", headers={"head_ok": "true", "head_give_length": "true"}
    )
    with fs.open(
        server.realfile,
        block_size=5,
        cache_type="mmap",
        cache_options={"location": str(location)},
    ) as reader:
        expected = reader.read(2)
        blocks = reader.cache.blocks
        reader.cache.cache.close()
    location.unlink()

    with fs.open(
        server.realfile,
        block_size=5,
        cache_type="mmap",
        cache_options={"location": str(location), "blocks": blocks},
    ) as reader:
        try:
            assert reader.read(2) == expected
        finally:
            reader.cache.cache.close()


@pytest.mark.parametrize("use_multi_fetcher", [False, True])
@pytest.mark.parametrize(
    "size, start, end, cached_byte, expected_ranges",
    [
        (12, None, 4, None, [(0, 4)]),
        (12, 4, 8, None, [(4, 8)]),
        (8, 0, None, None, [(0, 8)]),
        (8, 0, 8, None, [(0, 8)]),
        (8, 0, 100, None, [(0, 8)]),
        (8, 0, None, 6, [(0, 4)]),
        (8, 0, 8, 6, [(0, 4)]),
        (8, 0, 100, 6, [(0, 4)]),
        (10, 0, None, None, [(0, 10)]),
        (10, 0, 10, None, [(0, 10)]),
        (10, 0, 100, None, [(0, 10)]),
        (10, 0, None, 8, [(0, 8)]),
        (10, 0, 10, 8, [(0, 8)]),
        (10, 0, 100, 8, [(0, 8)]),
        (12, 0, 100, 4, [(0, 4), (8, 12)]),
        (0, None, None, None, []),
        (10, 10, 100, None, []),
        (10, 11, 12, None, []),
        (10, 4, 4, None, []),
    ],
)
def test_mmap_cache_read_bounds(
    use_multi_fetcher, size, start, end, cached_byte, expected_ranges
):
    data = bytes(range(size))
    calls = []

    def fetcher(start, end):
        # Backends must not receive empty or inverted byte ranges at EOF.
        assert 0 <= start < end <= size
        calls.append((start, end))
        return data[start:end]

    def multi_fetcher(ranges):
        return [fetcher(start, end) for start, end in ranges]

    cache = MMapCache(
        4, fetcher, size, multi_fetcher=multi_fetcher if use_multi_fetcher else None
    )
    try:
        expected_blocks = set()
        if cached_byte is not None:
            assert (
                cache._fetch(cached_byte, cached_byte + 1)
                == data[cached_byte : cached_byte + 1]
            )
            expected_blocks.add(cached_byte // 4)
            calls.clear()
        cache._reset_stats()

        assert cache._fetch(start, end) == data[start:end]
        assert calls == expected_ranges
        for range_start, range_end in expected_ranges:
            expected_blocks.update(range(range_start // 4, (range_end - 1) // 4 + 1))
        assert cache.blocks == expected_blocks
        expected_misses = len(expected_blocks) - (cached_byte is not None)
        assert cache.miss_count == expected_misses
        expected_bytes = sum(stop - begin for begin, stop in expected_ranges)
        assert cache.total_requested_bytes == expected_bytes

        # A repeated request must be served entirely from the same cached blocks.
        calls.clear()
        assert cache._fetch(start, end) == data[start:end]
        assert calls == []
        assert cache.miss_count == expected_misses
        assert cache.total_requested_bytes == expected_bytes
    finally:
        if size:
            cache.cache.close()


@pytest.mark.parametrize("size", [8, 10])
@pytest.mark.parametrize("length", [-1, 100])
def test_mmap_cache_buffered_read_to_eof(size, length):
    from fsspec.spec import AbstractBufferedFile

    data = bytes(range(size))

    class TestFile(AbstractBufferedFile):
        def _fetch_range(self, start, end):
            assert 0 <= start < end <= size
            return data[start:end]

    with TestFile(
        None, "test", mode="rb", cache_type="mmap", block_size=4, size=size
    ) as f:
        cache = f.cache
        try:
            f.seek(size - 2)
            assert f.read(1) == data[-2:-1]
            f.seek(0)
            assert f.read(length) == data
            assert f.tell() == size
            assert f.read(1) == b""
        finally:
            cache.cache.close()


@pytest.mark.parametrize("use_multi_fetcher", [False, True])
@pytest.mark.parametrize("failed_start", [0, 8])
@pytest.mark.parametrize("short_read", [False, True])
def test_mmap_cache_retries_failed_ranges(use_multi_fetcher, failed_start, short_read):
    data = b"abcdefghijkl"
    calls = []
    failed = False

    def fetcher(start, end):
        nonlocal failed
        calls.append((start, end))
        if start == failed_start and not failed:
            failed = True
            if short_read:
                return b""
            raise OSError("temporary read failure")
        return data[start:end]

    def multi_fetcher(ranges):
        for start, end in ranges:
            yield fetcher(start, end)

    cache = MMapCache(
        4,
        fetcher,
        len(data),
        multi_fetcher=multi_fetcher if use_multi_fetcher else None,
    )
    try:
        # A cached middle block splits the next read into two missing ranges.
        assert cache._fetch(4, 7) == data[4:7]
        with pytest.raises(IndexError if short_read else OSError):
            cache._fetch(0, 11)

        assert cache.blocks == ({1} if failed_start == 0 else {0, 1})
        calls.clear()
        assert cache._fetch(0, 11) == data[:11]
        assert calls == ([(0, 4), (8, 12)] if failed_start == 0 else [(8, 12)])
        assert cache.blocks == {0, 1, 2}

        calls.clear()
        assert cache._fetch(0, 11) == data[:11]
        assert calls == []
    finally:
        cache.cache.close()


@pytest.mark.parametrize(
    "size_requests",
    [[(0, 30), (0, 35), (51, 52)], [(0, 1), (1, 11), (1, 52)], [(0, 52), (11, 15)]],
)
@pytest.mark.parametrize("blocksize", [1, 10, 52, 100])
def test_cache_basic(Cache_imp, blocksize, size_requests):
    cache = Cache_imp(blocksize, letters_fetcher, len(string.ascii_letters))

    for start, end in size_requests:
        result = cache._fetch(start, end)
        expected = string.ascii_letters[start:end].encode()
        assert result == expected


@pytest.mark.parametrize("strict", [True, False])
def test_known_read_starting_outside_a_part(strict):
    parts = {(0, 10): b"0" * 10, (40, 50): b"3" * 10}
    c = caches["parts"](None, None, 100, parts, strict=strict)

    # a read that starts in the gap has no first byte to return, in either mode
    with pytest.raises(ValueError):
        c._fetch(20, 30)
    with pytest.raises(ValueError):
        c._fetch(35, 45)

    # a read that starts inside a part is unaffected
    assert c._fetch(5, 10) == b"0" * 5


@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize("sort", [True, False])
def test_known(strict, sort):
    parts = {
        (10, 20): b"1" * 10,
        (20, 30): b"2" * 10,
        (0, 10): b"0" * 10,
        (40, 50): b"3" * 10,
    }
    if sort:
        parts = dict(sorted(parts.items()))
    c = caches["parts"](None, None, 100, parts, strict=strict)
    assert c.size == 40
    assert (0, 30) in c.data  # got consolidated
    assert c.nblocks == 2

    assert c._fetch(5, 15) == b"0" * 5 + b"1" * 5
    assert c._fetch(15, 25) == b"1" * 5 + b"2" * 5
    assert c.hit_count
    assert not c.miss_count

    if strict:
        # Over-read will raise error
        with pytest.raises(ValueError):
            c._fetch(25, 35)
        with pytest.raises(ValueError):
            c._fetch(25, 45)
    else:
        assert c._fetch(25, 35) == b"2" * 5 + b"\x00" * 5
        assert c._fetch(25, 45) == b"2" * 5 + b"\x00" * 10 + b"3" * 5
    assert c.miss_count


@pytest.mark.parametrize("strict", [True, False])
def test_known_parts_read_beginning_outside_a_part(strict):
    """
    A read that begins outside every known byte range cannot be served: there
    are no bytes to return and, per the ``strict`` docstring, such a read is
    not zero padded either, so it must raise instead of quietly handing back
    bytes from the wrong offsets.
    """
    parts = {
        (10, 20): b"1" * 10,
        (20, 30): b"2" * 10,
    }
    c = caches["parts"](None, None, 100, parts, strict=strict)
    assert c.data == {(10, 30): b"1" * 10 + b"2" * 10}  # got consolidated

    # these used to be answered with bytes taken from the wrong offsets
    for start, stop in [(5, 15), (5, 25), (9, 11)]:
        hits = c.hit_count
        with pytest.raises(ValueError):
            c._fetch(start, stop)
        assert c.hit_count == hits, "a read that cannot be served is not a hit"

    # a read reaching past the end of the known data still fails
    with pytest.raises(ValueError):
        c._fetch(5, 100)

    # reads that do begin inside a part are unaffected
    assert c._fetch(12, 18) == b"1" * 6
    assert c._fetch(25, 30) == b"2" * 5


def test_background(server, monkeypatch):
    import threading
    import time

    import fsspec

    head = {"head_ok": "true", "head_give_length": "true"}
    urla = server.realfile
    h = fsspec.filesystem("http", headers=head)
    thread_ids = {threading.current_thread().ident}
    f = h.open(urla, block_size=5, cache_type="background")
    orig = f.cache._fetch_block

    def wrapped(*a, **kw):
        thread_ids.add(threading.current_thread().ident)
        return orig(*a, **kw)

    f.cache._fetch_block = wrapped
    assert len(thread_ids) == 1
    f.read(1)
    time.sleep(0.1)  # second block is loading
    assert len(thread_ids) == 2


def test_background_shutdown_on_close():
    import weakref

    from fsspec.spec import AbstractBufferedFile

    data = b"abcdefgh"

    class TestFile(AbstractBufferedFile):
        DEFAULT_BLOCK_SIZE = 4

        def _fetch_range(self, start, end):
            return data[start:end]

    f = TestFile(
        None,
        "test",
        mode="rb",
        cache_type="background",
        size=len(data),
    )
    f.read(1)
    cache = f.cache
    assert isinstance(cache, BackgroundBlockCache)
    cache_ref = weakref.ref(cache)
    executor = cache._thread_executor
    del cache

    f.close()

    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        executor.submit(lambda: None)
    assert cache_ref() is None


def test_register_cache():
    # just test that we have them populated and fail to re-add again unless overload
    with pytest.raises(ValueError):
        register_cache(BlockCache)
    register_cache(BlockCache, clobber=True)


def test_cache_kwargs(mocker):
    # test that kwargs are passed to the underlying filesystem after cache commit

    fs = WholeFileCacheFileSystem(target_protocol="memory")
    fs.touch("test")
    fs.fs.put = mocker.MagicMock()

    with fs.open("test", "wb", overwrite=True) as file_handle:
        file_handle.write(b"foo")

    # We don't care about the first parameter, just retrieve its expected value.
    # It is a random location that cannot be predicted.
    # The important thing is the 'overwrite' kwarg
    fs.fs.put.assert_called_with(fs.fs.put.call_args[0][0], ["/test"], overwrite=True)


def test_adaptive_cache_with_async_fetcher():
    data = string.ascii_letters.encode()

    cache = caches["adaptive"](
        8,
        letters_fetcher,
        len(data),
        # Keep this below the default prefetch minimum so behavior is deterministic
        # and bounded for unit testing.
        concurrency=2,
        max_prefetch_size=64,
    )
    try:
        assert cache._fetch(0, 0) == b""
        assert cache._fetch(0, 5) == data[0:5]
        assert cache._fetch(5, 12) == data[5:12]
        assert cache._fetch(12, 20) == data[12:20]
    finally:
        cache.close()


def test_adaptive_cache_registered():
    assert "adaptive" in caches


def test_adaptive_cache_fallback_when_prefetcher_init_fails(monkeypatch):
    import fsspec.prefetcher as prefetcher_mod

    class FailingPrefetcher:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("prefetch init failed")

    monkeypatch.setattr(prefetcher_mod, "BackgroundPrefetcher", FailingPrefetcher)

    data = string.ascii_letters.encode()
    cache = caches["adaptive"](8, letters_fetcher, len(data))

    # On prefetch setup failure, adaptive must still serve reads through readahead.
    assert cache._fetch(0, 10) == data[0:10]
    assert cache._fetch(10, 17) == data[10:17]
    assert cache._prefetcher is None


def test_adaptive_cache_selected_in_open_flow():
    from fsspec.spec import AbstractBufferedFile

    data = string.ascii_letters.encode()

    class TestFile(AbstractBufferedFile):
        DEFAULT_BLOCK_SIZE = 8

        def _fetch_range(self, start, end):
            return data[start:end]

    with TestFile(None, "afile", mode="rb", cache_type="adaptive", size=len(data)) as f:
        assert f.cache.name == "adaptive"
        assert f.read(12) == data[:12]


def test_adaptive_cache_fallback_without_loop():
    data = string.ascii_letters.encode()
    cache = caches["adaptive"](8, letters_fetcher, len(data))

    assert cache._fetch(0, 10) == data[0:10]
    assert cache._fetch(10, 17) == data[10:17]


def _counting_fetcher(calls):
    def fetcher(start, end):
        calls.append((start, end))
        return string.ascii_letters.encode()[start:end]

    return fetcher


def test_block_cache_coalesces_contiguous_misses():
    calls = []
    cache = BlockCache(
        4, _counting_fetcher(calls), len(string.ascii_letters), maxblocks=32
    )

    # A synchronous fetcher receives one range for eight blocks.
    assert cache._fetch(0, 32) == string.ascii_letters[:32].encode()
    assert calls == [(0, 32)]
    assert cache.cache_info().misses == 8
    assert cache.miss_count == 8
    assert cache.total_requested_bytes == 32


def test_block_cache_only_fetches_the_blocks_it_is_missing():
    calls = []
    cache = BlockCache(
        4, _counting_fetcher(calls), len(string.ascii_letters), maxblocks=32
    )
    cache._fetch(8, 12)  # block 2
    cache._fetch(20, 24)  # block 5
    calls.clear()

    # blocks 0-6, with 2 and 5 already held: only the gaps are fetched
    assert cache._fetch(0, 28) == string.ascii_letters[:28].encode()
    assert calls == [(0, 8), (12, 20), (24, 28)]


def _counting_multi_fetcher(calls):
    def multi_fetcher(ranges):
        calls.append(list(ranges))
        return [string.ascii_letters.encode()[start:end] for start, end in ranges]

    return multi_fetcher


@pytest.mark.parametrize("batched", [False, True])
def test_block_cache_run_is_capped_at_maxblocks(batched):
    calls, multi_calls = [], []
    cache = BlockCache(
        4,
        _counting_fetcher(calls),
        len(string.ascii_letters),
        maxblocks=2,
        multi_fetcher=_counting_multi_fetcher(multi_calls) if batched else None,
    )

    # A run, and a multi_fetcher batch, never spans more blocks than the cache holds.
    assert cache._fetch(0, 24) == string.ascii_letters[:24].encode()
    if batched:
        assert multi_calls == [[(0, 8)], [(8, 16)], [(16, 24)]]
        assert calls == []
    else:
        assert calls == [(0, 8), (8, 16), (16, 24)]
    assert cache.cache_info().misses == 6
    assert cache.miss_count == 6


def test_block_cache_run_stops_at_the_end_of_the_file():
    calls = []
    size = len(string.ascii_letters)
    cache = BlockCache(4, _counting_fetcher(calls), size, maxblocks=32)

    assert cache._fetch(0, size + 100) == string.ascii_letters.encode()
    assert calls == [(0, size)]


def test_block_cache_sends_runs_of_missing_blocks_to_multi_fetcher():
    calls, multi_calls = [], []
    data = string.ascii_letters.encode()
    cache = BlockCache(
        4,
        _counting_fetcher(calls),
        len(data),
        multi_fetcher=_counting_multi_fetcher(multi_calls),
    )
    cache._fetch(8, 12)  # block 2, read on its own
    cache._fetch(20, 24)  # block 5

    # blocks 0-6, with 2 and 5 already held: the three gaps go out in one call
    assert cache._fetch(0, 28) == data[:28]
    assert multi_calls == [[(0, 8), (12, 20), (24, 28)]]
    assert calls == [(8, 12), (20, 24)]  # only the single-block reads above
    assert cache.miss_count == 7
    assert cache.total_requested_bytes == 28


class _RecordingFile(AbstractBufferedFile):
    def __init__(self, *args, **kwargs):
        self.fetches = []
        super().__init__(*args, **kwargs)

    def _fetch_range(self, start, end):
        self.fetches.append((start, end))
        return string.ascii_letters.encode()[start:end]


@pytest.mark.parametrize("batched", [False, True])
@pytest.mark.parametrize("length_delta", [-2, 2])
def test_block_cache_retries_wrong_size_range(batched, length_delta):
    data = b"abcdefghijklmn"
    calls = []

    def fetch(start, end):
        calls.append((start, end))
        if (start, end) == (0, 8) and calls.count((0, 8)) == 1:
            return data[start : end + length_delta]
        return data[start:end]

    options = {}
    if batched:
        options["multi_fetcher"] = lambda ranges: [fetch(s, e) for s, e in ranges]
    with AbstractBufferedFile(
        MemoryFileSystem(),
        "path",
        block_size=4,
        cache_type="blockcache",
        cache_options=options,
        size=len(data),
    ) as f:
        f.cache.fetcher = fetch
        f.seek(8)
        assert f.read(4) == b"ijkl"
        f.seek(0)

        with pytest.raises(OSError, match=f"offset 0.*{8 + length_delta} bytes.*8"):
            f.read(len(data))
        assert f.tell() == 0

        # Retry the failed range without refetching the cached block.
        assert f.read(len(data)) == data
        assert calls.count((0, 8)) == 2
        assert calls.count((8, 12)) == 1
        assert f.read(1) == b""


def test_block_cache_retries_short_single_block():
    data = b"abcdef"
    calls = []

    def fetch(start, end):
        calls.append((start, end))
        return b"e" if len(calls) == 1 else data[start:end]

    with AbstractBufferedFile(
        MemoryFileSystem(),
        "path",
        block_size=4,
        cache_type="blockcache",
        size=len(data),
    ) as f:
        f.cache.fetcher = fetch
        f.seek(4)

        with pytest.raises(OSError, match="offset 4.*1 bytes.*2"):
            f.read(2)
        assert f.tell() == 4
        assert f.read(2) == b"ef"
        assert calls == [(4, 6), (4, 6)]


def test_buffered_file_blockcache_on_async_fs_uses_cat_ranges():
    from fsspec.asyn import AsyncFileSystem

    data = string.ascii_letters.encode()
    cat_file_calls = []

    class RangeAsyncFS(AsyncFileSystem):
        async def _cat_file(self, path, start=None, end=None, **kwargs):
            assert path == "path"
            cat_file_calls.append((start, end))
            return data[start:end]

    fs = RangeAsyncFS(skip_instance_cache=True)
    f = _RecordingFile(
        fs, "path", cache_type="blockcache", block_size=4, size=len(data)
    )
    f.cache._fetch(8, 12)  # block 2, a single block read through _fetch_range
    assert f.fetches == [(8, 12)]

    # blocks 0-4 with 2 held: two runs, sent together through fs.cat_ranges
    assert f.read(20) == data[:20]
    assert sorted(cat_file_calls) == [(0, 8), (12, 20)]
    assert f.fetches == [(8, 12)]


def test_buffered_file_blockcache_on_sync_fs_with_default_cat_ranges():
    data = string.ascii_letters.encode()

    class SyncFS(AbstractFileSystem):
        def cat_file(self, *args, **kwargs):
            raise AssertionError("the default cat_ranges should not be used")

    fs = SyncFS(skip_instance_cache=True)
    f = _RecordingFile(
        fs, "path", cache_type="blockcache", block_size=4, size=len(data)
    )
    assert f.cache.multi_fetcher is None

    # one _fetch_range call on the open file for the whole run of blocks
    assert f.read(16) == data[:16]
    assert f.fetches == [(0, 16)]


def test_buffered_file_blockcache_on_sync_fs_with_own_cat_ranges():
    data = string.ascii_letters.encode()
    cat_ranges_calls = []

    class SyncFS(AbstractFileSystem):
        def cat_ranges(self, paths, starts, ends, on_error="return", **kwargs):
            assert paths == ["path"] * len(starts)
            assert on_error == "raise"
            cat_ranges_calls.append(list(zip(starts, ends)))
            return [data[s:e] for s, e in zip(starts, ends)]

    fs = SyncFS(skip_instance_cache=True)
    f = _RecordingFile(
        fs, "path", cache_type="blockcache", block_size=4, size=len(data)
    )
    assert f.read(16) == data[:16]
    assert cat_ranges_calls == [[(0, 16)]]
    assert f.fetches == []


def test_buffered_file_blockcache_keeps_caller_multi_fetcher():
    data = string.ascii_letters.encode()
    multi_calls = []

    class SyncFS(AbstractFileSystem):
        def cat_ranges(self, *args, **kwargs):
            raise AssertionError("the caller's multi_fetcher should be used")

    fs = SyncFS(skip_instance_cache=True)
    multi_fetcher = _counting_multi_fetcher(multi_calls)
    f = _RecordingFile(
        fs,
        "path",
        cache_type="blockcache",
        block_size=4,
        size=len(data),
        cache_options={"multi_fetcher": multi_fetcher},
    )
    assert f.cache.multi_fetcher is multi_fetcher
    assert f.read(16) == data[:16]
    assert multi_calls == [[(0, 16)]]
    assert f.fetches == []


@pytest.mark.parametrize("size", [0, 3, 8])
@pytest.mark.parametrize("warm", [False, True])
def test_first_cache_eof_does_not_fetch(size, warm):
    data = b"abcdefgh"[:size]
    requests = []

    def fetch(start, end):
        requests.append((start, end))
        return data[start:end]

    cache = FirstChunkCache(4, fetch, size)
    if warm and size:
        assert cache._fetch(0, size) == data
    before = requests.copy()
    counts = (cache.hit_count, cache.miss_count, cache.total_requested_bytes)
    for end in (None, size, size + 1, size + 10):
        assert cache._fetch(size, end) == b""
    assert requests == before
    assert (cache.hit_count, cache.miss_count, cache.total_requested_bytes) == counts


def test_first_cache_buffered_gzip_eof():
    import gzip

    payload = b"example user data\n" * 100
    compressed = gzip.compress(payload)
    fs = MemoryFileSystem()
    fs.pipe("/first-cache-eof.gz", compressed)
    with AbstractBufferedFile(
        fs, "/first-cache-eof.gz", block_size=16, cache_type="first"
    ) as f:
        requests = []
        fetch = f.cache.fetcher

        def tracked_fetch(start, end):
            requests.append((start, end))
            return fetch(start, end)

        f.cache.fetcher = tracked_fetch
        with gzip.GzipFile(fileobj=f) as z:
            assert z.read() == payload
        assert all(start < end for start, end in requests)
        before = requests.copy()
        assert f.read(1) == b""
        assert f.read(10) == b""
        assert requests == before
