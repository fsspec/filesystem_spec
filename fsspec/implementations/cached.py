from __future__ import annotations

import asyncio
import inspect
import logging
import ntpath
import os
import secrets
import tempfile
import time
import unicodedata
import weakref
from collections.abc import Callable
from contextlib import ExitStack, contextmanager, suppress
from hashlib import sha256
from shutil import rmtree
from typing import TYPE_CHECKING, Any, ClassVar

from fsspec import filesystem
from fsspec.asyn import _run_coros_in_chunks
from fsspec.callbacks import DEFAULT_CALLBACK
from fsspec.compression import compr
from fsspec.core import BaseCache, MMapCache
from fsspec.exceptions import BlocksizeMismatchError
from fsspec.implementations.cache_mapper import create_cache_mapper
from fsspec.implementations.cache_metadata import CacheMetadata
from fsspec.implementations.chained import ChainedFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.spec import AbstractBufferedFile, AbstractFileSystem
from fsspec.transaction import Transaction
from fsspec.utils import infer_compression

if TYPE_CHECKING:
    from fsspec.implementations.cache_mapper import AbstractCacheMapper

logger = logging.getLogger("fsspec.cached")


@contextmanager
def _tempfile(lpath):
    # download to a temporary file, renamed into place once complete, so that
    # a partial download is never visible under its final cache name (#639)
    tmp = os.path.join(os.path.dirname(lpath), f"{secrets.token_hex(8)}.part")
    try:
        # stamp the start from the filesystem's clock: windows mtimes can lag time.time()
        open(tmp, "wb").close()
        start = os.path.getmtime(tmp)
        os.remove(tmp)
        yield tmp
        try:
            os.replace(tmp, lpath)
        except PermissionError:
            # windows: destination open elsewhere. A same-size file written
            # since we started is a concurrent copy of the same download.
            if not (
                os.path.isfile(lpath)
                and os.path.getsize(lpath) == os.path.getsize(tmp)
                and os.path.getmtime(lpath) >= start
            ):
                raise
    finally:
        with suppress(OSError):
            os.remove(tmp)


def _atomic_get(fs, rpaths, lpaths, callback=DEFAULT_CALLBACK):
    with ExitStack() as stack:
        fs.get(
            rpaths,
            [stack.enter_context(_tempfile(fn)) for fn in lpaths],
            callback=callback,
        )


def _resolve_cache_parts(base: str, rel: str) -> tuple[str, ...]:
    if os.name == "nt":
        joined = ntpath.realpath(
            ntpath.join(ntpath.abspath(os.path.realpath(base)), rel)
        )
        drive, tail = ntpath.splitdrive(joined)
        return (
            drive.casefold(),
            *[
                s
                for p in tail.split("\\")
                if p and p != "." and (s := p.split(":", 1)[0].rstrip(". ").casefold())
            ],
        )
    resolved = os.path.realpath(os.path.join(base, rel))
    return ("/", *[p for p in resolved.split("/") if p])


def _fold_part(part: str) -> str:
    return unicodedata.normalize("NFD", part).casefold()


def _parts_parent_dir(parts: tuple[str, ...], end: int) -> str:
    if os.name == "nt":
        return ntpath.join(parts[0] + "\\", *parts[1:end])
    return "/" + "/".join(parts[1:end])


class WriteCachedTransaction(Transaction):
    def complete(self, commit=True):
        if not commit:
            return super().complete(commit=False)
        rpaths = [f.path for f in self.files]
        lpaths = [f.fn for f in self.files]
        try:
            self.fs.put(lpaths, rpaths)
        except BaseException:
            # A failed bulk upload may have published some remote files, but the
            # remaining local writes must not keep this filesystem in a dead
            # transaction. The base cleanup discards staged files and always
            # resets transaction state, including when a discard fails.
            try:
                super().complete(commit=False)
            except Exception:
                logger.debug("Discarding failed cached transaction", exc_info=True)
            raise
        self.files.clear()
        self.fs._intrans = False
        self.fs._transaction = None
        self.fs = None  # break cycle


class CachingFileSystem(ChainedFileSystem):
    """Locally caching filesystem, layer over any other FS

    This class implements chunk-wise local storage of remote files, for quick
    access after the initial download. The files are stored in a given
    directory with hashes of URLs for the filenames. If no directory is given,
    a temporary one is used, which should be cleaned up by the OS after the
    process ends. The files themselves are sparse (as implemented in
    :class:`~fsspec.caching.MMapCache`), so only the data which is accessed
    takes up space.

    Restrictions:

    - the block-size must be the same for each access of a given file, unless
      all blocks of the file have already been read
    - caching can only be applied to file-systems which produce files
      derived from fsspec.spec.AbstractBufferedFile.
    """

    protocol: ClassVar[str | tuple[str, ...]] = ("blockcache", "cached")
    _strip_tokenize_options = ("fo",)

    def __init__(
        self,
        target_protocol=None,
        cache_storage="TMP",
        cache_check=10,
        check_files=False,
        expiry_time=604800,
        target_options=None,
        fs=None,
        same_names: bool | None = None,
        compression=None,
        cache_mapper: AbstractCacheMapper | None = None,
        cache_storage_mode=None,
        cache_metadata_name="cache",
        callback=DEFAULT_CALLBACK,
        **kwargs,
    ):
        """

        Parameters
        ----------
        target_protocol: str (optional)
            Target filesystem protocol. Provide either this or ``fs``.
        cache_storage: str or list(str)
            Location to store files. If "TMP", this is a temporary directory,
            and will be cleaned up by the OS when this process ends (or later).
            If a list, each location will be tried in the order given, but
            only the last will be considered writable.
        cache_check: int
            Number of seconds between reload of cache metadata
        check_files: bool
            Whether to explicitly see if the UID of the remote file matches
            the stored one before using. Warning: some file systems such as
            HTTP cannot reliably give a unique hash of the contents of some
            path, so be sure to set this option to False.
        expiry_time: int
            The time in seconds after which a local copy is considered useless.
            Set to falsy to prevent expiry. The default is equivalent to one
            week.
        target_options: dict or None
            Passed to the instantiation of the FS, if fs is None.
        fs: filesystem instance
            The target filesystem to run against. Provide this or ``protocol``.
        same_names: bool (optional)
            By default, target URLs are hashed using a ``HashCacheMapper`` so
            that files from different backends with the same basename do not
            conflict. If this argument is ``true``, a ``BasenameCacheMapper``
            is used instead. Other cache mapper options are available by using
            the ``cache_mapper`` keyword argument. Only one of this and
            ``cache_mapper`` should be specified.
        compression: str (optional)
            To decompress on download. Can be 'infer' (guess from the URL name),
            one of the entries in ``fsspec.compression.compr``, or None for no
            decompression.
        cache_mapper: AbstractCacheMapper (optional)
            The object use to map from original filenames to cached filenames.
            Only one of this and ``same_names`` should be specified.
        cache_storage_mode: int (optional)
            Permission mode used when creating the cache storage directory,
            e.g. ``0o700``. The default of ``None`` leaves the directory at
            the system default (governed by the umask), which is the existing
            behaviour. Pass an octal mode such as ``0o700`` to keep the cache
            directory, and so the cached data files within it, readable by the
            owner only.
        cache_metadata_name: str (optional)
            Name of the file holding the cache metadata inside each cache
            storage directory, "cache" by default. Mapped cache filenames that
            collide with ``cache_metadata_name`` on the cache storage
            filesystem are rejected with ``ValueError``, so choose a different
            name here if ``same_names=True`` or a custom ``cache_mapper`` can
            produce that name.
        callback: fsspec.callbacks.Callback (optional)
            Receives the progress of the downloads made into the cache on a
            cache miss, i.e. the ``get`` operations on the target filesystem
            when ``filecache`` or ``simplecache`` first open, ``cat`` or
            ``cat_ranges`` a file. The block-wise ``blockcache`` fetches
            ranges on demand and does not use it.
        """
        super().__init__(**kwargs)
        if fs is None and target_protocol is None:
            raise ValueError(
                "Please provide filesystem instance(fs) or target_protocol"
            )
        if not (fs is None) ^ (target_protocol is None):
            raise ValueError(
                "Both filesystems (fs) and target_protocol may not be both given."
            )
        if cache_storage == "TMP":
            tempdir = tempfile.mkdtemp()
            storage = [tempdir]
            weakref.finalize(self, self._remove_tempdir, tempdir)
        else:
            if isinstance(cache_storage, str):
                storage = [cache_storage]
            else:
                storage = cache_storage
        self.cache_storage_mode = cache_storage_mode
        self.cache_metadata_name = cache_metadata_name
        self._makedirs(storage[-1])
        self.storage = storage
        self.kwargs = target_options or {}
        self.cache_check = cache_check
        self.check_files = check_files
        self.expiry = expiry_time
        self.compression = compression
        self.callback = callback

        # Size of cache in bytes. If None then the size is unknown and will be
        # recalculated the next time cache_size() is called. On writes to the
        # cache this is reset to None.
        self._cache_size = None
        self._alias_cache: dict[tuple[str, str, str], bool] = {}

        if same_names is not None and cache_mapper is not None:
            raise ValueError(
                "Cannot specify both same_names and cache_mapper in "
                "CachingFileSystem.__init__"
            )
        if cache_mapper is not None:
            self._mapper = cache_mapper
        else:
            self._mapper = create_cache_mapper(
                same_names if same_names is not None else False
            )

        self.target_protocol = (
            target_protocol
            if isinstance(target_protocol, str)
            else (fs.protocol if isinstance(fs.protocol, str) else fs.protocol[0])
        )
        self._metadata = CacheMetadata(self.storage, self.cache_metadata_name)
        self.load_cache()
        self.fs = fs if fs is not None else filesystem(target_protocol, **self.kwargs)

        def _strip_protocol(path):
            # acts as a method, since each instance has a difference target
            return self.fs._strip_protocol(type(self)._strip_protocol(path))

        self._strip_protocol: Callable = _strip_protocol

    @staticmethod
    def _remove_tempdir(tempdir):
        try:
            rmtree(tempdir)
        except Exception:
            pass

    def _makedirs(self, path):
        if self.cache_storage_mode is None:
            os.makedirs(path, exist_ok=True)
        else:
            os.makedirs(path, exist_ok=True, mode=self.cache_storage_mode)

    def _mkcache(self):
        self._makedirs(self.storage[-1])

    def cache_size(self):
        """Return size of cache in bytes.

        If more than one cache directory is in use, only the size of the last
        one (the writable cache directory) is returned.
        """
        if self._cache_size is None:
            cache_dir = self.storage[-1]
            self._cache_size = filesystem("file").du(cache_dir, withdirs=True)
        return self._cache_size

    def load_cache(self):
        """Read set of stored blocks from file"""
        self._metadata.load()
        self._mkcache()
        self.last_cache = time.time()

    def save_cache(self):
        """Save set of stored blocks from file"""
        self._mkcache()
        self._metadata.save()
        self.last_cache = time.time()
        self._cache_size = None

    def _check_cache(self):
        """Reload caches if time elapsed or any disappeared"""
        self._mkcache()
        if not self.cache_check:
            # explicitly told not to bother checking
            return
        timecond = time.time() - self.last_cache > self.cache_check
        existcond = all(os.path.exists(storage) for storage in self.storage)
        if timecond or not existcond:
            self.load_cache()

    def _check_file(self, path):
        """Is path in cache and still valid"""
        path = self._strip_protocol(path)
        self._check_cache()
        return self._metadata.check_file(path, self)

    def clear_cache(self):
        """Remove all files and metadata from the cache

        In the case of multiple cache locations, this clears only the last one,
        which is assumed to be the read/write one.
        """
        rmtree(self.storage[-1])
        self.load_cache()
        self._cache_size = None

    def clear_expired_cache(self, expiry_time=None):
        """Remove all expired files and metadata from the cache

        In the case of multiple cache locations, this clears only the last one,
        which is assumed to be the read/write one.

        Parameters
        ----------
        expiry_time: int
            The time in seconds after which a local copy is considered useless.
            If not defined the default is equivalent to the attribute from the
            file caching instantiation.
        """

        if expiry_time is None:
            if not self.expiry:
                # "Set to falsy to prevent expiry" (see __init__): nothing
                # ever goes stale, so there is nothing to clear.
                return
            expiry_time = self.expiry

        self._check_cache()

        expired_files, writable_cache_empty = self._metadata.clear_expired(expiry_time)
        for fn in expired_files:
            if os.path.exists(fn):
                os.remove(fn)

        if writable_cache_empty:
            rmtree(self.storage[-1])
            self.load_cache()

        self._cache_size = None

    def pop_from_cache(self, path):
        """Remove cached version of given file

        Deletes local copy of the given (remote) path. If it is found in a cache
        location which is not the last, it is assumed to be read-only, and
        raises PermissionError
        """
        path = self._strip_protocol(path)
        fn = self._metadata.pop_file(path)
        if fn is not None:
            os.remove(fn)
        self._cache_size = None

    def _open(
        self,
        path,
        mode="rb",
        block_size=None,
        autocommit=True,
        cache_options=None,
        **kwargs,
    ):
        """Wrap the target _open

        If the whole file exists in the cache, just open it locally and
        return that.

        Otherwise, open the file on the target FS, and make it have a mmap
        cache pointing to the location which we determine, in our cache.
        The ``blocks`` instance is shared, so as the mmap cache instance
        updates, so does the entry in our ``cached_files`` attribute.
        We monkey-patch this file, so that when it closes, we call
        ``close_and_update`` to save the state of the blocks.
        """
        path = self._strip_protocol(path)

        path = self.fs._strip_protocol(path)
        if "r" not in mode:
            return self.fs._open(
                path,
                mode=mode,
                block_size=block_size,
                autocommit=autocommit,
                cache_options=cache_options,
                **kwargs,
            )
        detail = self._check_file(path)
        if detail:
            # file is in cache
            detail, fn = detail
            hash, blocks = detail["fn"], detail["blocks"]
            if blocks is True:
                # stored file is complete
                logger.debug("Opening local copy of %s", path)
                return open(fn, mode)
            # TODO: action where partial file exists in read-only cache
            logger.debug("Opening partially cached copy of %s", path)
        else:
            hash = self._map_path(path)
            fn = os.path.join(self.storage[-1], hash)
            blocks = set()
            detail = {
                "original": path,
                "fn": hash,
                "blocks": blocks,
                "time": time.time(),
                "uid": self.fs.ukey(path),
            }
            self._metadata.update_file(path, detail)
            logger.debug("Creating local sparse file for %s", path)

        # explicitly submitting the size to the open call will avoid extra
        # operations when opening. This is particularly relevant
        # for any file that is read over a network, e.g. S3.
        size = detail.get("size")

        # call target filesystems open
        self._mkcache()
        f = self.fs._open(
            path,
            mode=mode,
            block_size=block_size,
            autocommit=autocommit,
            cache_options=cache_options,
            cache_type="none",
            size=size,
            **kwargs,
        )

        # set size if not already set
        if size is None:
            detail["size"] = f.size
            self._metadata.update_file(path, detail)

        if self.compression:
            comp = (
                infer_compression(path)
                if self.compression == "infer"
                else self.compression
            )
            f = compr[comp](f, mode="rb")
        if "blocksize" in detail:
            if detail["blocksize"] != f.blocksize:
                raise BlocksizeMismatchError(
                    f"Cached file must be reopened with same block"
                    f" size as original (old: {detail['blocksize']},"
                    f" new {f.blocksize})"
                )
        else:
            detail["blocksize"] = f.blocksize

        def _fetch_ranges(ranges):
            return self.fs.cat_ranges(
                [path] * len(ranges),
                [r[0] for r in ranges],
                [r[1] for r in ranges],
                **kwargs,
            )

        multi_fetcher = None if self.compression else _fetch_ranges
        f.cache = MMapCache(
            f.blocksize, f._fetch_range, f.size, fn, blocks, multi_fetcher=multi_fetcher
        )
        close = f.close
        f.close = lambda: self.close_and_update(f, close)
        self.save_cache()
        return f

    def _parent(self, path):
        return self.fs._parent(path)

    def _parts_alias(self, parent_dir: str, a: str, b: str) -> bool:
        pathmod = ntpath if os.name == "nt" else os.path
        pa = pathmod.join(parent_dir, a)
        pb = pathmod.join(parent_dir, b)
        try:
            a_exists = os.path.lexists(pa)
            b_exists = os.path.lexists(pb)
            if a_exists or b_exists:
                return a_exists and b_exists and os.path.samefile(pa, pb)
        except OSError:
            return True
        probe_dir = parent_dir
        while not os.path.isdir(probe_dir):
            next_dir = pathmod.dirname(probe_dir)
            if next_dir == probe_dir:
                break
            probe_dir = next_dir
        key = (probe_dir, a, b)
        if key not in self._alias_cache:
            token = secrets.token_hex(6)
            p1 = pathmod.join(probe_dir, f".fsspec_case_{token}_{a}")
            p2 = pathmod.join(probe_dir, f".fsspec_case_{token}_{b}")
            try:
                with open(p1, "xb"):
                    pass
                self._alias_cache[key] = os.path.lexists(p2) and os.path.samefile(
                    p1, p2
                )
            except OSError:
                self._alias_cache[key] = True
            finally:
                with suppress(OSError):
                    os.remove(p1)
        return self._alias_cache[key]

    def _map_path(self, path: str) -> str:
        mapped = self._mapper(path)
        storage_parts = _resolve_cache_parts(self.storage[-1], "")
        target_parts = _resolve_cache_parts(self.storage[-1], mapped)
        collides = not mapped or (
            len(target_parts) <= len(storage_parts)
            and storage_parts[: len(target_parts)] == target_parts
        )
        if not collides:
            for storage in self.storage:
                meta_parts = _resolve_cache_parts(storage, self.cache_metadata_name)
                prefix_len = min(len(target_parts), len(meta_parts))
                if target_parts[:prefix_len] == meta_parts[:prefix_len]:
                    collides = True
                    break
                if [_fold_part(p) for p in target_parts[:prefix_len]] == [
                    _fold_part(p) for p in meta_parts[:prefix_len]
                ] and all(
                    self._parts_alias(
                        _parts_parent_dir(meta_parts, i),
                        target_parts[i],
                        meta_parts[i],
                    )
                    for i in range(1, prefix_len)
                    if target_parts[i] != meta_parts[i]
                ):
                    collides = True
                    break
        if collides:
            raise ValueError(
                f"Cached filename {mapped!r} for {path!r} collides with "
                f"cache_metadata_name={self.cache_metadata_name!r}; choose a "
                f"different cache_metadata_name or cache_mapper"
            )
        return mapped

    def hash_name(self, path: str, *args: Any) -> str:
        # Kept for backward compatibility with downstream libraries.
        # Ignores extra arguments, previously same_name boolean.
        return self._map_path(path)

    def close_and_update(self, f, close):
        """Called when a file is closing, so store the set of blocks"""
        if f.closed:
            return
        path = self._strip_protocol(f.path)
        self._metadata.on_close_cached_file(f, path)
        try:
            logger.debug("going to save")
            self.save_cache()
            logger.debug("saved")
        except OSError:
            logger.debug("Cache saving failed while closing file")
        except NameError:
            logger.debug("Cache save failed due to interpreter shutdown")
        close()
        f.closed = True

    def ls(self, path, detail=True, **kwargs):
        return self.fs.ls(path, detail, **kwargs)

    def __getattribute__(self, item):
        if item in {
            "load_cache",
            "_get_cached_file_before_open",
            "_open",
            "save_cache",
            "close_and_update",
            "__init__",
            "__getattribute__",
            "__reduce__",
            "_make_local_details",
            "_prepare_local_details",
            "_parts_alias",
            "_map_path",
            "_ukey_async",
            "_check_file_async",
            "_download_async",
            "open",
            "cat",
            "cat_file",
            "_cat_file",
            "cat_ranges",
            "_cat_ranges",
            "_local_paths_for_ranges",
            "get",
            "read_block",
            "tail",
            "head",
            "info",
            "ls",
            "exists",
            "isfile",
            "isdir",
            "_check_file",
            "_check_cache",
            "_makedirs",
            "_mkcache",
            "clear_cache",
            "clear_expired_cache",
            "pop_from_cache",
            "local_file",
            "_paths_from_path",
            "get_mapper",
            "open_many",
            "commit_many",
            "hash_name",
            "__hash__",
            "__eq__",
            "to_json",
            "to_dict",
            "cache_size",
            "pipe_file",
            "pipe",
            "start_transaction",
            "end_transaction",
        }:
            # all the methods defined in this class. Note `open` here, since
            # it calls `_open`, but is actually in superclass
            if hasattr(type(self), item):
                return lambda *args, **kw: getattr(type(self), item).__get__(self)(
                    *args, **kw
                )
            # method is in the whitelist but not defined on this subclass;
            # fall through to delegate to the wrapped filesystem below
        if item in ["__reduce_ex__"]:
            raise AttributeError
        if item in ["transaction"]:
            # property
            return type(self).transaction.__get__(self)
        if item in {"_cache", "transaction_type", "protocol"}:
            # class attributes
            return getattr(type(self), item)
        if item == "__class__":
            return type(self)
        d = object.__getattribute__(self, "__dict__")
        fs = d.get("fs", None)  # fs is not immediately defined
        if item in d:
            return d[item]
        elif fs is not None:
            if item in fs.__dict__:
                # attribute of instance
                return fs.__dict__[item]
            # attributed belonging to the target filesystem
            cls = type(fs)
            m = getattr(cls, item)
            if (inspect.isfunction(m) or inspect.isdatadescriptor(m)) and (
                not hasattr(m, "__self__") or m.__self__ is None
            ):
                # instance method
                return m.__get__(fs, cls)
            return m  # class method or attribute
        else:
            # attributes of the superclass, while target is being set up
            return super().__getattribute__(item)

    def __eq__(self, other):
        """Test for equality."""
        if self is other:
            return True
        if not isinstance(other, type(self)):
            return False
        return (
            self.storage == other.storage
            and self.kwargs == other.kwargs
            and self.cache_check == other.cache_check
            and self.check_files == other.check_files
            and self.expiry == other.expiry
            and self.compression == other.compression
            and self.cache_metadata_name == other.cache_metadata_name
            and self._mapper == other._mapper
            and self.target_protocol == other.target_protocol
        )

    def __hash__(self):
        """Calculate hash."""
        return (
            hash(tuple(self.storage))
            ^ hash(str(self.kwargs))
            ^ hash(self.cache_check)
            ^ hash(self.check_files)
            ^ hash(self.expiry)
            ^ hash(self.compression)
            ^ hash(self.cache_metadata_name)
            ^ hash(self._mapper)
            ^ hash(self.target_protocol)
        )


class WholeFileCacheFileSystem(CachingFileSystem):
    """Caches whole remote files on first access

    This class is intended as a layer over any other file system, and
    will make a local copy of each file accessed, so that all subsequent
    reads are local. This is similar to ``CachingFileSystem``, but without
    the block-wise functionality and so can work even when sparse files
    are not allowed. See its docstring for definition of the init
    arguments.

    The class still needs access to the remote store for listing files,
    and may refresh cached files.
    """

    protocol = "filecache"
    local_file = True

    def open_many(self, open_files, **kwargs):
        paths = [of.path for of in open_files]
        self._mkcache()
        if "r" not in open_files.mode:
            fns = [
                os.path.join(self.storage[-1], self._map_path(path)) for path in paths
            ]
            return [
                LocalTempFile(
                    self.fs,
                    path,
                    mode=open_files.mode,
                    fn=fn,
                    **kwargs,
                )
                for path, fn in zip(paths, fns)
            ]

        if self.compression:
            raise NotImplementedError
        details = [self._check_file(sp) for sp in paths]
        downpath = [p for p, d in zip(paths, details) if not d]
        downfn0 = [
            os.path.join(self.storage[-1], self._map_path(p))
            for p, d in zip(paths, details)
        ]  # keep these path names for opening later
        downfn = [fn for fn, d in zip(downfn0, details) if not d]
        if downpath:
            # skip if all files are already cached and up to date
            _atomic_get(self.fs, downpath, downfn, callback=self.callback)

            # update metadata - only happens when downloads are successful
            newdetail = [
                {
                    "original": path,
                    "fn": self._map_path(path),
                    "blocks": True,
                    "time": time.time(),
                    "uid": self.fs.ukey(path),
                }
                for path in downpath
            ]
            for path, detail in zip(downpath, newdetail):
                self._metadata.update_file(path, detail)
            self.save_cache()

        def firstpart(fn):
            # helper to adapt both whole-file and simple-cache
            return fn[1] if isinstance(fn, tuple) else fn

        files = []
        with ExitStack() as stack:
            for fn0, fn1, of in zip(details, downfn0, open_files):
                text_options = {}
                if "b" not in open_files.mode:
                    text_options = {
                        "encoding": of.encoding,
                        "errors": of.errors,
                        "newline": of.newline,
                    }
                files.append(
                    stack.enter_context(
                        open(
                            firstpart(fn0) if fn0 else fn1,
                            mode=open_files.mode,
                            **text_options,
                        )
                    )
                )
            # All local readers opened: OpenFiles.__exit__ owns their cleanup.
            stack.pop_all()
        return files

    def commit_many(self, open_files):
        self.fs.put([f.fn for f in open_files], [f.path for f in open_files])
        [f.close() for f in open_files]
        for f in open_files:
            # in case autocommit is off, and so close did not already delete
            try:
                os.remove(f.name)
            except FileNotFoundError:
                pass
        self._cache_size = None

    def _make_local_details(self, path, uid=None):
        fn, detail = WholeFileCacheFileSystem._prepare_local_details(self, path, uid)
        self._metadata.update_file(path, detail)
        return fn

    def _prepare_local_details(self, path, uid=None):
        """Build metadata for a download without updating the cache."""
        hash = self._map_path(path)
        fn = os.path.join(self.storage[-1], hash)
        detail = {
            "original": path,
            "fn": hash,
            "blocks": True,
            "time": time.time(),
            "uid": self.fs.ukey(path) if uid is None else uid,
        }
        logger.debug("Copying %s to local cache", path)
        return fn, detail

    async def _ukey_async(self, path):
        # the default ukey calls sync info(), which fails in a running loop;
        # an override may too (s3fs's does), so run it off the loop
        if type(self.fs).ukey is AbstractFileSystem.ukey:
            return sha256(str(await self.fs._info(path)).encode()).hexdigest()
        return await asyncio.to_thread(self.fs.ukey, path)

    async def _check_file_async(self, path):
        # _check_file, with the async-safe ukey for check_files
        self._check_cache()
        detail = self._metadata.check_file(path, None)
        if not detail:
            return False
        detail, fn = detail
        if self.check_files and detail["uid"] != await self._ukey_async(path):
            return False
        if self.expiry and time.time() - detail["time"] > self.expiry:
            return False
        if detail["blocks"] is not True:
            return False  # a partial blockcache entry sharing this directory
        return fn

    async def _download_async(self, path, fn, **kwargs):
        kwargs.setdefault("callback", self.callback)
        with _tempfile(fn) as tmp:
            await self.fs._get_file(path, tmp, **kwargs)
        if not self.compression:
            # a compressed download is left unrecorded, for open() to redo
            self._make_local_details(path, uid=await self._ukey_async(path))

    def cat(
        self,
        path,
        recursive=False,
        on_error="raise",
        callback=DEFAULT_CALLBACK,
        **kwargs,
    ):
        paths = self.expand_path(
            path, recursive=recursive, maxdepth=kwargs.get("maxdepth")
        )
        orig_paths_len = len(paths)
        getpaths = []
        storepaths = []
        details_to_save = {}
        fns = []
        out = {}
        for p in paths.copy():
            try:
                detail = self._check_file(p)
                if not detail:
                    if self.compression:
                        self._get_cached_file_before_open(p)
                        fn = os.path.join(self.storage[-1], self._map_path(p))
                    else:
                        fn, detail = self._prepare_local_details(p)
                        if detail is not None:
                            details_to_save[p] = detail
                        getpaths.append(p)
                        storepaths.append(fn)
                else:
                    detail, fn = detail if isinstance(detail, tuple) else (None, detail)
                fns.append(fn)
            except Exception as e:
                if on_error == "raise":
                    raise
                if on_error == "return":
                    out[p] = e
                paths.remove(p)

        if getpaths:
            _atomic_get(self.fs, getpaths, storepaths, callback=self.callback)
            for p, detail in details_to_save.items():
                self._metadata.update_file(p, detail)
            self.save_cache()

        callback.set_size(len(paths))
        for p, fn in zip(paths, fns):
            with open(fn, "rb") as f:
                out[p] = f.read()
            callback.relative_update(1)
        if (
            isinstance(path, str)
            and orig_paths_len == 1
            and len(paths) == 1
            and recursive is False
        ):
            out = out[paths[0]]
        return out

    def _get_cached_file_before_open(self, path, **kwargs):
        fn, detail = self._prepare_local_details(path)
        # call target filesystems open
        self._mkcache()
        if self.compression:
            with (
                _tempfile(fn) as tmp,
                self.fs._open(path, mode="rb", **kwargs) as f,
                open(tmp, "wb") as f2,
            ):
                if isinstance(f, AbstractBufferedFile):
                    # want no type of caching if just downloading whole thing
                    f.cache = BaseCache(0, f.cache.fetcher, f.size)
                comp = (
                    infer_compression(path)
                    if self.compression == "infer"
                    else self.compression
                )
                f = compr[comp](f, mode="rb")
                data = True
                while data:
                    block = getattr(f, "blocksize", 5 * 2**20)
                    data = f.read(block)
                    f2.write(data)
        else:
            with _tempfile(fn) as tmp:
                self.fs.get_file(path, tmp, callback=self.callback)
        self._metadata.update_file(path, detail)
        self.save_cache()
        return self._metadata.cached_files[-1][path].copy(), fn

    def _open(self, path, mode="rb", **kwargs):
        path = self._strip_protocol(path)
        # For read (or append), (try) download from remote
        if "r" in mode or "a" in mode:
            cached = self._check_file(path)
            if not cached:
                if self.fs.exists(path):
                    cached = self._get_cached_file_before_open(path, **kwargs)
                elif "r" in mode:
                    raise FileNotFoundError(path)

            # Use this open's selected file, even if it expired during download.
            if cached:
                detail, fn = cached
                _, blocks = detail["fn"], detail["blocks"]
                if blocks is True:
                    logger.debug("Opening local copy of %s", path)
                else:
                    raise ValueError(
                        f"Attempt to open partially cached file {path}"
                        f" as a wholly cached file"
                    )

        # Just reading does not need special file handling
        if "r" in mode and "+" not in mode:
            # In order to support downstream filesystems to be able to
            # infer the compression from the original filename, like
            # the `TarFileSystem`, let's extend the `io.BufferedReader`
            # fileobject protocol by adding a dedicated attribute
            # `original`.
            f = open(fn, mode)
            f.original = detail.get("original")
            return f

        hash = self._map_path(path)
        fn = os.path.join(self.storage[-1], hash)
        user_specified_kwargs = {
            k: v
            for k, v in kwargs.items()
            # those kwargs were added by open(), we don't want them
            if k not in ["autocommit", "block_size", "cache_options"]
        }
        return LocalTempFile(self, path, mode=mode, fn=fn, **user_specified_kwargs)

    async def _cat_file(self, path, start=None, end=None, **kwargs):
        logger.debug("async cat_file %s", path)
        path = self._strip_protocol(path)
        sha = self._map_path(path)
        fn = await self._check_file_async(path)

        if not fn:
            fn = os.path.join(self.storage[-1], sha)
            await self._download_async(path, fn, **kwargs)
            self.save_cache()

        with open(fn, "rb") as f:  # noqa ASYNC230
            if start:
                f.seek(start)
            size = -1 if end is None else end - f.tell()
            return f.read(size)

    def _local_paths_for_ranges(self, paths):
        """Cache file for each of paths, and which remote files to download

        A path given more than once is downloaded once, and every occurrence
        reads from the same cache file.
        """
        lpaths = []
        local = {}
        download = []
        rpaths = []
        for p in paths:
            if p not in local:
                detail = self._check_file(p)
                if not detail:
                    fn = os.path.join(self.storage[-1], self._map_path(p))
                    download.append(fn)
                    rpaths.append(p)
                else:
                    # filecache returns (detail, fn), simplecache just fn
                    fn = detail[1] if isinstance(detail, tuple) else detail
                local[p] = fn
            lpaths.append(local[p])
        return lpaths, rpaths, download

    async def _cat_ranges(
        self, paths, starts, ends, max_gap=None, on_error="return", **kwargs
    ):
        logger.debug("async cat ranges %s", paths)
        # _local_paths_for_ranges, but the validity check is a coroutine here
        paths = [self._strip_protocol(p) for p in paths]
        lpaths = []
        local = {}
        need = {}
        errors = {}
        for p in paths:
            if p not in local:
                cached = await self._check_file_async(p)
                if cached:
                    local[p] = cached
                else:
                    try:
                        fn = os.path.join(self.storage[-1], self._map_path(p))
                    except Exception as e:
                        if on_error != "return":
                            raise
                        errors[p] = e
                        local[p] = None
                    else:
                        need[p] = fn
                        local[p] = fn
            lpaths.append(local[p])
        if need:
            # not self.fs._get: each download needs its own temp file
            results = await _run_coros_in_chunks(
                [self._download_async(p, fn, **kwargs) for p, fn in need.items()],
                batch_size=self.fs.batch_size,
                return_exceptions=True,
            )
            errors.update(
                {p: e for p, e in zip(need, results) if isinstance(e, Exception)}
            )
            self.save_cache()
            if errors and on_error != "return":
                raise next(iter(errors.values()))

        out = LocalFileSystem().cat_ranges(
            lpaths, starts, ends, max_gap=max_gap, on_error=on_error, **kwargs
        )
        if on_error == "return":
            # report the download error, not the missing local copy
            out = [errors.get(p, o) for p, o in zip(paths, out)]
        return out


class SimpleCacheFileSystem(WholeFileCacheFileSystem):
    """Caches whole remote files on first access

    This class is intended as a layer over any other file system, and
    will make a local copy of each file accessed, so that all subsequent
    reads are local. This implementation only copies whole files, and
    does not keep any metadata about the download time or file details.
    It is therefore safer to use in multi-threaded/concurrent situations.

    This is the only of the caching filesystems that supports write: you will
    be given a real local open file, and upon close and commit, it will be
    uploaded to the target filesystem; the writability or the target URL is
    not checked until that time.

    """

    protocol = "simplecache"
    local_file = True
    transaction_type = WriteCachedTransaction

    def __init__(self, **kwargs):
        kw = kwargs.copy()
        for key in ["cache_check", "expiry_time", "check_files"]:
            kw[key] = False
        super().__init__(**kw)
        for storage in self.storage:
            if not os.path.exists(storage):
                self._makedirs(storage)

    def _map_path(self, path: str) -> str:
        return self._mapper(path)

    def _check_file(self, path):
        self._check_cache()
        sha = self._map_path(path)
        for storage in self.storage:
            fn = os.path.join(storage, sha)
            if os.path.exists(fn):
                return fn

    def save_cache(self):
        pass

    def _prepare_local_details(self, path, uid=None):
        # Simplecache uses file existence. Preserve the pre-download hook used
        # by subclasses to create directories for custom cache paths.
        return self._make_local_details(path), None

    def load_cache(self):
        pass

    def clear_expired_cache(self, expiry_time=None):
        """Remove cached files older than ``expiry_time`` seconds.

        SimpleCache does not store metadata, so cached file modification times
        are used instead. Only the last (writable) cache location is changed.

        Parameters
        ----------
        expiry_time: int or float
            Maximum age of a cached file in seconds. This must be supplied
            explicitly because SimpleCache has no configured expiry time.
        """
        if expiry_time is None:
            raise ValueError("expiry_time must be provided for simplecache")
        if expiry_time < 0:
            raise ValueError("expiry_time must be non-negative")

        self._mkcache()
        cutoff = time.time() - expiry_time
        with os.scandir(self.storage[-1]) as entries:
            for entry in entries:
                try:
                    if (
                        entry.is_file(follow_symlinks=False)
                        and entry.stat(follow_symlinks=False).st_mtime < cutoff
                    ):
                        os.remove(entry.path)
                except FileNotFoundError:
                    # Another process may be using the same simple cache.
                    pass
        self._cache_size = None

    async def _check_file_async(self, path):
        return self._check_file(path)  # existence-based, no remote I/O

    async def _download_async(self, path, fn, **kwargs):
        # no metadata to record (and no ukey lookup needed)
        kwargs.setdefault("callback", self.callback)
        with _tempfile(fn) as tmp:
            await self.fs._get_file(path, tmp, **kwargs)

    def pipe_file(self, path, value=None, mode="overwrite", **kwargs):
        if mode == "create" and self.exists(path):
            raise FileExistsError(path)
        if self._intrans:
            with self.open(path, "wb") as f:
                f.write(value)
        else:
            super().pipe_file(path, value, mode=mode)

    def ls(self, path, detail=True, **kwargs):
        path = self._strip_protocol(path)
        details = []
        try:
            details = self.fs.ls(
                path, detail=True, **kwargs
            ).copy()  # don't edit original!
        except FileNotFoundError as e:
            ex = e
        else:
            ex = None
        if self._intrans:
            path1 = path.rstrip("/") + "/"
            for f in self.transaction.files:
                if f.path == path:
                    details.append(
                        {"name": path, "size": f.size or f.tell(), "type": "file"}
                    )
                elif f.path.startswith(path1):
                    if f.path.count("/") == path1.count("/"):
                        details.append(
                            {"name": f.path, "size": f.size or f.tell(), "type": "file"}
                        )
                    else:
                        dname = "/".join(f.path.split("/")[: path1.count("/") + 1])
                        details.append({"name": dname, "size": 0, "type": "directory"})
        if ex is not None and not details:
            raise ex
        if detail:
            return details
        return sorted(_["name"] for _ in details)

    def info(self, path, **kwargs):
        path = self._strip_protocol(path)
        if self._intrans:
            f = [_ for _ in self.transaction.files if _.path == path]
            if f:
                size = os.path.getsize(f[0].fn) if f[0].closed else f[0].tell()
                return {"name": path, "size": size, "type": "file"}
            f = any(_.path.startswith(path + "/") for _ in self.transaction.files)
            if f:
                return {"name": path, "size": 0, "type": "directory"}
        return self.fs.info(path, **kwargs)

    def pipe(self, path, value=None, **kwargs):
        if isinstance(path, str):
            self.pipe_file(self._strip_protocol(path), value, **kwargs)
        elif isinstance(path, dict):
            for k, v in path.items():
                self.pipe_file(self._strip_protocol(k), v, **kwargs)
        else:
            raise ValueError("path must be str or dict")

    def cat_ranges(
        self, paths, starts, ends, max_gap=None, on_error="return", **kwargs
    ):
        logger.debug("cat ranges %s", paths)
        lpaths, rpaths, download = self._local_paths_for_ranges(paths)
        if download:
            _atomic_get(self.fs, rpaths, download, callback=self.callback)
        return LocalFileSystem().cat_ranges(
            lpaths, starts, ends, max_gap=max_gap, on_error=on_error, **kwargs
        )

    def _get_cached_file_before_open(self, path, **kwargs):
        sha = self._map_path(path)
        fn = os.path.join(self.storage[-1], sha)
        logger.debug("Copying %s to local cache", path)

        self._mkcache()
        self._cache_size = None

        if self.compression:
            with (
                _tempfile(fn) as tmp,
                self.fs._open(path, mode="rb", **kwargs) as f,
                open(tmp, "wb") as f2,
            ):
                if isinstance(f, AbstractBufferedFile):
                    # want no type of caching if just downloading whole thing
                    f.cache = BaseCache(0, f.cache.fetcher, f.size)
                comp = (
                    infer_compression(path)
                    if self.compression == "infer"
                    else self.compression
                )
                f = compr[comp](f, mode="rb")
                data = True
                while data:
                    block = getattr(f, "blocksize", 5 * 2**20)
                    data = f.read(block)
                    f2.write(data)
        else:
            with _tempfile(fn) as tmp:
                self.fs.get_file(path, tmp, callback=self.callback)

    def _open(self, path, mode="rb", **kwargs):
        path = self._strip_protocol(path)
        sha = self._map_path(path)

        # For read (or append), (try) download from remote
        if "r" in mode or "a" in mode:
            if not self._check_file(path):
                # append does not require an existing file but read does
                if self.fs.exists(path):
                    self._get_cached_file_before_open(path, **kwargs)
                elif "r" in mode:
                    raise FileNotFoundError(path)

        fn = self._check_file(path)
        # Just reading does not need special file handling
        if "r" in mode and "+" not in mode:
            return open(fn, mode)

        fn = os.path.join(self.storage[-1], sha)
        user_specified_kwargs = {
            k: v
            for k, v in kwargs.items()
            if k not in ["autocommit", "block_size", "cache_options"]
        }  # those were added by open()
        return LocalTempFile(
            self,
            path,
            mode=mode,
            autocommit=not self._intrans,
            fn=fn,
            **user_specified_kwargs,
        )


class LocalTempFile:
    """A temporary local file, which will be uploaded on commit"""

    def __init__(self, fs, path, fn, mode="wb", autocommit=True, seek=0, **kwargs):
        self.fn = fn
        self.fh = open(fn, mode)
        self.mode = mode
        if seek:
            self.fh.seek(seek)
        self.path = path
        self.size = None
        self.fs = fs
        self.closed = False
        self.autocommit = autocommit
        self.kwargs = kwargs

    def __reduce__(self):
        # always open in r+b to allow continuing writing at a location
        return (
            LocalTempFile,
            (self.fs, self.path, self.fn, "r+b", self.autocommit, self.tell()),
        )

    def __enter__(self):
        return self.fh

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self):
        # self.size = self.fh.tell()
        if self.closed:
            return
        self.fh.close()
        self.closed = True
        if self.autocommit:
            self.commit()

    def discard(self):
        self.fh.close()
        # Repeated writes in one transaction can share a cache filename.
        with suppress(FileNotFoundError):
            os.remove(self.fn)

    def commit(self):
        # calling put() with list arguments avoids path expansion and additional operations
        # like isdir()
        self.fs.put([self.fn], [self.path], **self.kwargs)
        # we do not delete the local copy, it's still in the cache.

    @property
    def name(self):
        return self.fn

    def __repr__(self) -> str:
        return f"LocalTempFile: {self.path}"

    def __getattr__(self, item):
        return getattr(self.fh, item)
