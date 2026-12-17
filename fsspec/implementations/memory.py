from __future__ import annotations

import logging
from collections import defaultdict
from datetime import UTC, datetime
from errno import ENOTEMPTY
from io import BufferedIOBase, BytesIO, UnsupportedOperation
from pathlib import PurePath, PureWindowsPath
from threading import RLock
from types import GetSetDescriptorType
from typing import Any

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.utils import stringify_path, tokenize

logger = logging.getLogger("fsspec.memoryfs")


class MemoryFileSystem(AbstractFileSystem):
    """A filesystem based on a dict of BytesIO objects

    By default, instances share a global in-memory filesystem. Pass
    ``global_store=False, skip_instance_cache=True`` to create a new instance
    with an independent store instead.

    Opens have independent cursors and modes but share the stored buffer, so
    reads observe subsequent writes and truncation. Transactional append and
    overwrite operations retain their private buffer until commit, which
    publishes a replacement without changing already-open handles. As before,
    closing a memory handle does not invalidate it or the stored data.

    An exported ``getbuffer()`` view, including a read-only view, prevents
    resizing the shared buffer until the view is released. Ordinary overwrite
    via ``open(..., "wb")`` or ``pipe_file`` therefore raises ``BufferError``
    while a view is alive, without replacing the stored buffer. After releasing
    the view, overwrite succeeds and existing readers see the new contents.
    Transactional overwrite can still commit a replacement with an active view;
    that view and already-open handles continue to refer to the old buffer.
    """

    store: dict[str, Any] = {}  # shared by default
    pseudo_dirs = [""]  # shared by default
    protocol = "memory"
    root_marker = "/"

    def __init__(self, *args, global_store=True, **kwargs):
        """Create a memory filesystem.

        Parameters
        ----------
        global_store: bool
            Share files and directories with other default instances. If False,
            each instance starts with an empty, independent store. The normal
            instance cache still applies; pass ``skip_instance_cache=True``
            to create a new instance on every call. Pickling an
            independent filesystem copies its files and directories; pickling a
            global filesystem retains the reference to the global store.
        """
        super().__init__(*args, **kwargs)
        self.global_store = global_store
        if not global_store:
            self.store = {}
            self.pseudo_dirs = [""]

    @property
    def _fs_token(self):
        if self.global_store:
            return super()._fs_token
        return tokenize(super()._fs_token, id(self))

    def __reduce__(self):
        reduced = super().__reduce__()
        if self.global_store:
            return reduced
        factory, (cls, args, kwargs) = reduced
        # Restore into a new instance even when the source is cached.
        kwargs = {**kwargs, "skip_instance_cache": True}
        # Pickle's memo preserves the cycle through each MemoryFile.fs.
        return (
            factory,
            (cls, args, kwargs),
            {"store": self.store, "pseudo_dirs": self.pseudo_dirs},
        )

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, PurePath):
            if isinstance(path, PureWindowsPath):
                return LocalFileSystem._strip_protocol(path)
            else:
                path = stringify_path(path)

        path = path.removeprefix("memory://")
        if "::" in path or "://" in path:
            return path.rstrip("/")
        path = path.lstrip("/").rstrip("/")
        return "/" + path if path else ""

    def find(self, path, maxdepth=None, withdirs=False, detail=False, **kwargs):
        # The base implementation calls ls() once per directory, and each ls()
        # scans the whole store, giving O(n_dirs * n_entries) behaviour
        # for a tree. Since the store is a flat mapping of every path, the same
        # result can be produced with a single pass over it.
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        path = self._strip_protocol(path)
        if path in self.store:
            # path is itself a file
            if not detail:
                return [path]
            filelike = self.store[path]
            return {
                path: {
                    "name": path,
                    "size": filelike.size,
                    "type": "file",
                    "created": filelike.created.timestamp(),
                }
            }

        # Uniform prefix so that the search root "" (the filesystem root) and a
        # nested path are handled the same way; rel depth is rel.count("/") + 1.
        prefix = path + "/" if path else "/"
        out = {}
        dirs = {}

        def add_ancestor_dirs(name):
            # Register every directory implied between ``path`` and ``name`` that
            # is within maxdepth, mirroring how walk() surfaces implied dirs.
            idx = name.rfind("/")
            if maxdepth is not None:
                # Start at the deepest ancestor that can appear in the result.
                limit = name.find("/", len(prefix))
                depth = 1
                while limit >= 0 and depth + 1 <= maxdepth:
                    next_limit = name.find("/", limit + 1)
                    if next_limit < 0:
                        break
                    limit = next_limit
                    depth += 1
                if limit >= 0:
                    idx = min(idx, limit)
            while idx > len(path):
                parent = name[:idx]
                if parent in dirs:
                    break
                rel = parent[len(prefix) :]
                if maxdepth is None or rel.count("/") + 1 <= maxdepth:
                    dirs[parent] = {"name": parent, "size": 0, "type": "directory"}
                idx = parent.rfind("/")

        # `store` may be shared by multiple MemoryFileSystem instances, so iterate a
        # snapshot: a concurrent create/delete would otherwise raise
        # "dictionary changed size during iteration". ls() does the same.
        for name, filelike in tuple(self.store.items()):
            if not name.startswith(prefix):
                continue
            rel = name[len(prefix) :]
            if withdirs:
                add_ancestor_dirs(name)
            if maxdepth is not None and rel.count("/") + 1 > maxdepth:
                continue
            out[name] = {
                "name": name,
                "size": filelike.size,
                "type": "file",
                "created": filelike.created.timestamp(),
            }

        if withdirs:
            # Explicitly-created (possibly empty) directories live in pseudo_dirs.
            for pdir in self.pseudo_dirs:
                if pdir and pdir.startswith(prefix):
                    add_ancestor_dirs(pdir + "/")
            out.update(dirs)
            # Mirror the base find(): include the search root itself when it is
            # a directory (needed for posix glob compliance).
            if path != "" and self.isdir(path):
                out[path] = self.info(path)

        names = sorted(out)
        return {name: out[name] for name in names} if detail else names

    def walk(self, path, maxdepth=None, topdown=True, on_error="omit", **kwargs):
        if _can_index_walk(self):
            yield from _MemoryWalk(self).walk(
                path, maxdepth=maxdepth, topdown=topdown, on_error=on_error, **kwargs
            )
            return
        # Keep custom methods on the public recursive path without a wrapper
        # around super().walk() at every level of a deep tree.
        result = _walk_directory(self, path, maxdepth, on_error, kwargs)
        if result is None:
            return
        path, full_dirs, dirs, files, detail = result
        if topdown:
            # Yield before recursion if walking top down
            yield path, dirs, files

        if maxdepth is not None:
            maxdepth -= 1
            if maxdepth < 1:
                if not topdown:
                    yield path, dirs, files
                return

        for d in dirs:
            yield from self.walk(
                full_dirs[d],
                maxdepth=maxdepth,
                detail=detail,
                topdown=topdown,
                on_error=on_error,
                **kwargs,
            )

        if not topdown:
            # Yield after recursion if walking bottom up
            yield path, dirs, files

    def ls(self, path, detail=True, **kwargs):
        path = self._strip_protocol(path)
        filelike = self.store.get(path)
        if filelike is not None:
            # there is a key with this exact name
            if not detail:
                return [path]
            return [
                {
                    "name": path,
                    "size": filelike.size,
                    "type": "file",
                    "created": filelike.created.timestamp(),
                }
            ]
        paths = set()
        starter = path + "/"
        out = []
        for p2 in tuple(self.store):
            if p2.startswith(starter):
                if "/" not in p2[len(starter) :]:
                    # exact child
                    filelike = self.store.get(p2)
                    if filelike is None:
                        continue  # removed since the keys were snapshotted
                    out.append(
                        {
                            "name": p2,
                            "size": filelike.size,
                            "type": "file",
                            "created": filelike.created.timestamp(),
                        }
                    )
                elif len(p2) > len(starter):
                    # implied child directory
                    ppath = starter + p2[len(starter) :].split("/", 1)[0]
                    if ppath not in paths:
                        out = out or []
                        out.append(
                            {
                                "name": ppath,
                                "size": 0,
                                "type": "directory",
                            }
                        )
                        paths.add(ppath)
        for p2 in self.pseudo_dirs:
            if p2.startswith(starter):
                if "/" not in p2[len(starter) :]:
                    # exact child pdir
                    if p2 not in paths:
                        out.append({"name": p2, "size": 0, "type": "directory"})
                        paths.add(p2)
                else:
                    # directory implied by deeper pdir
                    ppath = starter + p2[len(starter) :].split("/", 1)[0]
                    if ppath not in paths:
                        out.append({"name": ppath, "size": 0, "type": "directory"})
                        paths.add(ppath)
        if not out:
            if path in self.pseudo_dirs:
                # empty dir
                return []
            raise FileNotFoundError(path)
        if detail:
            return out
        return sorted([f["name"] for f in out])

    def mkdir(self, path, create_parents=True, **kwargs):
        path = self._strip_protocol(path)
        if path in self.store or path in self.pseudo_dirs:
            raise FileExistsError(path)
        if self._parent(path).strip("/") and self.isfile(self._parent(path)):
            raise NotADirectoryError(self._parent(path))
        if not create_parents and not self.isdir(self._parent(path)):
            raise FileNotFoundError(self._parent(path))
        if create_parents and self._parent(path).strip("/"):
            try:
                self.mkdir(self._parent(path), create_parents, **kwargs)
            except FileExistsError:
                pass
        if path and path not in self.pseudo_dirs:
            self.pseudo_dirs.append(path)

    def makedirs(self, path, exist_ok=False):
        try:
            self.mkdir(path, create_parents=True)
        except FileExistsError:
            if not exist_ok or self.isfile(path):
                raise

    def pipe_file(self, path, value, mode="overwrite", **kwargs):
        """Set the bytes of given file

        Avoids copies of the data if possible
        """
        mode = "xb" if mode == "create" else "wb"
        self.open(path, mode=mode, data=value)

    def rmdir(self, path):
        path = self._strip_protocol(path)
        if path == "":
            # silently avoid deleting FS root
            return
        if path in self.pseudo_dirs:
            if not self.ls(path):
                self.pseudo_dirs.remove(path)
            else:
                raise OSError(ENOTEMPTY, "Directory not empty", path)
        else:
            raise FileNotFoundError(path)

    def info(self, path, **kwargs):
        logger.debug("info: %s", path)
        path = self._strip_protocol(path)
        if path in self.pseudo_dirs or any(
            p.startswith(path + "/") for p in list(self.store) + self.pseudo_dirs
        ):
            return {
                "name": path,
                "size": 0,
                "type": "directory",
            }
        elif path in self.store:
            filelike = self.store[path]
            return {
                "name": path,
                "size": filelike.size,
                "type": "file",
                "created": filelike.created.timestamp(),
            }
        else:
            raise FileNotFoundError(path)

    def _open(
        self,
        path,
        mode="rb",
        block_size=None,
        autocommit=True,
        cache_options=None,
        **kwargs,
    ):
        if mode in {"rb+", "wb+", "ab+", "xb+"}:
            mode = mode[0] + "+b"
        path = self._strip_protocol(path)
        if "x" in mode and self.exists(path):
            raise FileExistsError
        if path in self.pseudo_dirs or (
            path not in self.store and any(p.startswith(path + "/") for p in self.store)
        ):
            raise IsADirectoryError(path)
        parent = path
        while len(parent) > 1:
            parent = self._parent(parent)
            if self.isfile(parent):
                raise FileExistsError(parent)
        if mode in ["rb", "ab", "r+b", "a+b"]:
            if path in self.store:
                f = self.store[path]
                if self._intrans and "a" in mode:
                    # append to a copy so the store is unchanged until commit
                    f = MemoryFile(self, path, f.getvalue())
                    f.created = self.store[path].created
                return _MemoryFileHandle(f, mode)
            elif "a" in mode:
                # append modes create the file if it does not exist, matching
                # builtin open() and LocalFileSystem
                m = MemoryFile(self, path, kwargs.get("data"))
                if not self._intrans:
                    m.commit()
                return _MemoryFileHandle(m, mode)
            else:
                raise FileNotFoundError(path)
        elif mode in {"wb", "w+b", "xb", "x+b"}:
            if "x" in mode and self.exists(path):
                raise FileExistsError
            if "w" in mode and path in self.store and not self._intrans:
                # Truncate the same buffer so already-open handles see the change.
                m = self.store[path]
                with m._lock:
                    m.truncate(0)
                    if kwargs.get("data"):
                        m.seek(0)
                        m.write(kwargs["data"])
                return _MemoryFileHandle(m, mode)
            m = MemoryFile(self, path, kwargs.get("data"))
            if not self._intrans:
                m.commit()
            return _MemoryFileHandle(m, mode)
        else:
            name = self.__class__.__name__
            raise ValueError(f"unsupported file mode for {name}: {mode!r}")

    def cp_file(self, path1, path2, **kwargs):
        path1 = self._strip_protocol(path1)
        path2 = self._strip_protocol(path2)
        source_is_file = self.isfile(path1)
        if not source_is_file and not self.isdir(path1):
            raise FileNotFoundError(path1)
        parent = path2
        while len(parent) > 1:
            parent = self._parent(parent)
            if self.isfile(parent):
                raise FileExistsError(parent)
        if source_is_file:
            if self.isdir(path2):
                raise IsADirectoryError(path2)
            self.store[path2] = MemoryFile(
                self, path2, self.store[path1].getvalue()
            )  # implicit copy
        else:
            if self.isfile(path2):
                raise FileExistsError(path2)
            if path2 not in self.pseudo_dirs:
                self.pseudo_dirs.append(path2)

    def cat_file(self, path, start=None, end=None, **kwargs):
        logger.debug("cat: %s", path)
        path = self._strip_protocol(path)
        try:
            return bytes(self.store[path].getbuffer()[start:end])
        except KeyError as e:
            raise FileNotFoundError(path) from e

    def _rm(self, path):
        path = self._strip_protocol(path)
        try:
            del self.store[path]
        except KeyError as e:
            raise FileNotFoundError(path) from e

    def modified(self, path):
        path = self._strip_protocol(path)
        try:
            return self.store[path].modified
        except KeyError as e:
            raise FileNotFoundError(path) from e

    def created(self, path):
        path = self._strip_protocol(path)
        try:
            return self.store[path].created
        except KeyError as e:
            raise FileNotFoundError(path) from e

    def isfile(self, path):
        path = self._strip_protocol(path)
        return path in self.store

    def rm(self, path, recursive=False, maxdepth=None):
        if isinstance(path, str):
            path = self._strip_protocol(path)
        else:
            path = [self._strip_protocol(p) for p in path]
        paths = self.expand_path(path, recursive=recursive, maxdepth=maxdepth)
        # A non-recursive expand keeps a literal path whether or not it exists,
        # so record what exists before anything is deleted.
        existed = {p for p in paths if self.exists(p)}
        for p in reversed(paths):
            if self.isfile(p):
                self.rm_file(p)
            elif not self.exists(p):
                # A directory that is not in self.pseudo_dirs only exists while it
                # has files under it, so deleting those files earlier in this loop
                # makes it vanish. That is expected; a path that never existed is
                # not, and raises like rm_file and the other filesystems do.
                if p not in existed:
                    raise FileNotFoundError(p)
                continue
            elif maxdepth is not None and self.ls(p, detail=False):
                # a directory still holding files deeper than maxdepth is kept
                continue
            else:
                self.rmdir(p)


# Capture originals once: comparing to MemoryFileSystem.ls/walk at call time
# would mistake class-level monkeypatches for the standard implementations.
_memory_ls = MemoryFileSystem.ls
_memory_walk = MemoryFileSystem.walk
_memory_strip = MemoryFileSystem.__dict__["_strip_protocol"]
_memory_instance_dict = AbstractFileSystem.__dict__["__dict__"]
MemoryFileSystem.walk.__doc__ = AbstractFileSystem.walk.__doc__


def _standard_container_reads(container, builtin):
    """Allow mutation hooks only when reads still use builtin semantics."""
    cls = type(container)
    if cls is builtin:
        return True
    if type(cls) is not type or not issubclass(cls, builtin):
        return False
    if builtin is dict:
        # get() is a public read in ls(). Inspect its raw MRO entry, never a
        # resolved method: descriptors must retain their original call counts.
        if (
            next(base.__dict__["get"] for base in cls.__mro__ if "get" in base.__dict__)
            is not dict.get
        ):
            return False
        namespace = next(
            (
                base.__dict__["__dict__"]
                for base in cls.__mro__
                if "__dict__" in base.__dict__
            ),
            None,
        )
        if namespace is not None:
            if (
                type(namespace) is not GetSetDescriptorType
                or namespace.__name__ != "__dict__"
                or namespace.__objclass__ not in cls.__mro__
            ):
                return False
            attrs = object.__getattribute__(container, "__dict__")
            if type(attrs) is not dict or "get" in attrs:
                return False
    return (
        type(cls) is type
        and issubclass(cls, builtin)
        and all(
            next(base.__dict__[name] for base in cls.__mro__ if name in base.__dict__)
            is getattr(builtin, name)
            for name in (
                "__iter__",
                "__len__",
                "__contains__",
                "__getitem__",
                "__getattribute__",
            )
        )
        and not any("__missing__" in base.__dict__ for base in cls.__mro__)
    )


def _can_index_walk(fs):
    if type(fs) is not MemoryFileSystem:
        return False
    # Inspect class namespaces without resolving filesystem attributes. Even a
    # descriptor returning an ordinary container must be left to the original
    # ls() call, inside its validation and error-handling boundary.
    namespaces = [
        type.__getattribute__(base, "__dict__")
        for base in type.__getattribute__(MemoryFileSystem, "__mro__")
    ]
    if (
        next(ns["__getattribute__"] for ns in namespaces if "__getattribute__" in ns)
        is not object.__getattribute__
        or any("__getattr__" in ns for ns in namespaces)
        or next((ns["__dict__"] for ns in namespaces if "__dict__" in ns), None)
        is not _memory_instance_dict
    ):
        return False
    for name, builtin in (("store", dict), ("pseudo_dirs", list)):
        value = next((ns[name] for ns in namespaces if name in ns), None)
        if not _standard_container_reads(value, builtin) or any(
            "__get__" in type.__getattribute__(base, "__dict__")
            for base in type.__getattribute__(type(value), "__mro__")
        ):
            return False
    attrs = fs.__dict__
    return (
        type(attrs) is dict
        and namespaces[0].get("ls") is _memory_ls
        and namespaces[0].get("walk") is _memory_walk
        and namespaces[0].get("_strip_protocol") is _memory_strip
        and "ls" not in attrs
        and "walk" not in attrs
        and "_strip_protocol" not in attrs
        and _standard_container_reads(fs.store, dict)
        and _standard_container_reads(fs.pseudo_dirs, list)
    )


class _MemoryWalk:
    """A name index owned by one traversal, never by the filesystem.

    Each indexed listing still compares all ordered paths (O(n_entries)). This
    avoids repeating the Python prefix scans, but is not a linear-time walk.
    Metadata is read only when its parent is listed, just as in ls().
    """

    def __init__(self, fs):
        self.fs = fs
        self.root = None
        self.indexable_root = True
        self.listings = 0
        self.keys = self.pdirs = None
        self.entries = {}

    def walk(self, path, maxdepth=None, topdown=True, on_error="omit", **kwargs):
        fs = self.fs
        if not _can_index_walk(fs):
            yield from fs.walk(
                path, maxdepth=maxdepth, topdown=topdown, on_error=on_error, **kwargs
            )
            return
        # Share directory partitioning with the public fallback, but recurse in
        # this generator so a deep walk still uses one frame per directory.
        result = _walk_directory(fs, path, maxdepth, on_error, kwargs, ls=self.ls)
        if result is None:
            return
        path, full_dirs, dirs, files, detail = result

        if topdown:
            # Yield before recursion if walking top down
            yield path, dirs, files

        if maxdepth is not None:
            maxdepth -= 1
            if maxdepth < 1:
                if not topdown:
                    yield path, dirs, files
                return

        for d in dirs:
            yield from self.walk(
                full_dirs[d],
                maxdepth=maxdepth,
                detail=detail,
                topdown=topdown,
                on_error=on_error,
                **kwargs,
            )

        if not topdown:
            # Yield after recursion if walking bottom up
            yield path, dirs, files

    def ls(self, path, detail=True, **kwargs):
        fs = self.fs
        self.listings += 1
        # Small walks, the first yield, shallow queries and strong pruning should
        # not pay for constructing an index of the whole subtree.
        if self.root is None:
            self.root = path
            # walk() preserves its own stripped path as the yielded label, but
            # ls() strips it again. A non-idempotent root (e.g. two protocols)
            # need not name the subtree that the label suggests.
            self.indexable_root = fs._strip_protocol(path) == path
        if (
            self.listings <= 32
            or not self.indexable_root
            or not _can_index_walk(fs)
            or path in fs.store
        ):
            return fs.ls(path, detail=detail, **kwargs)

        keys, pdirs = tuple(fs.store), tuple(fs.pseudo_dirs)
        if keys != self.keys or pdirs != self.pdirs:
            self._rebuild(keys, pdirs)

        out = []
        for name, kind in self.entries.get(path, ()):
            info = {"name": name, "size": 0, "type": kind}
            if kind == "file":
                filelike = fs.store.get(name)
                if filelike is None:
                    continue  # removed since the ordered keys were snapshotted
                info["size"] = filelike.size
                info["created"] = filelike.created.timestamp()
            out.append(info)
        if not out and path not in pdirs:
            raise FileNotFoundError(path)
        return out if detail else sorted(info["name"] for info in out)

    def _rebuild(self, keys, pdirs):
        entries = defaultdict(list)
        seen = defaultdict(set)
        prefix = self.root + "/"

        def add(name, leaf_type):
            if not name.startswith(prefix):
                return
            parts = name[len(prefix) :].split("/")
            parent = self.root
            for i, part in enumerate(parts):
                child = parent + "/" + part
                kind = leaf_type if i == len(parts) - 1 else "directory"
                if kind == "file" or child not in seen[parent]:
                    entries[parent].append((child, kind))
                    if kind == "directory":
                        seen[parent].add(child)
                parent = child

        # Preserve ls()'s order: store entries first, then explicit directories.
        for name in keys:
            add(name, "file")
        for name in pdirs:
            add(name, "directory")
        self.keys, self.pdirs, self.entries = keys, pdirs, entries


class MemoryFile(BytesIO):
    """A BytesIO which can't close and works as a context manager

    Can initialise with data. Each path should only be active once at any moment.

    No need to provide fs, path if auto-committing (default)
    """

    def __init__(self, fs=None, path=None, data=None):
        logger.debug("open file %s", path)
        self.fs = fs
        self.path = path
        self._lock = RLock()
        self.created = datetime.now(tz=UTC)
        self.modified = datetime.now(tz=UTC)
        if data:
            super().__init__(data)
            self.seek(0)

    @property
    def size(self):
        return self.getbuffer().nbytes

    def write(self, data):
        written = super().write(data)
        if written:
            self.modified = datetime.now(tz=UTC)
        return written

    def writelines(self, lines):
        for line in lines:
            self.write(line)

    def truncate(self, size=None):
        size = super().truncate(size)
        self.modified = datetime.now(tz=UTC)
        return size

    def __getstate__(self):
        data, position, attributes = super().__getstate__()
        attributes = attributes.copy()
        attributes.pop("_lock")
        return data, position, attributes

    def __setstate__(self, state):
        super().__setstate__(state)
        self._lock = RLock()

    def __enter__(self):
        return self

    def close(self):
        pass

    def discard(self):
        pass

    def commit(self):
        self.fs.store[self.path] = self
        self.modified = datetime.now(tz=UTC)


def _walk_directory(fs, path, maxdepth, on_error, kwargs, ls=None):
    """List and partition one directory, following AbstractFileSystem.walk."""
    if maxdepth is not None and maxdepth < 1:
        raise ValueError("maxdepth must be at least 1")

    path = fs._strip_protocol(path)
    full_dirs = {}
    dirs = {}
    files = {}

    detail = kwargs.pop("detail", False)
    try:
        listing = (fs.ls if ls is None else ls)(path, detail=True, **kwargs)
    except (FileNotFoundError, OSError) as e:
        if on_error == "raise":
            raise
        if callable(on_error):
            on_error(e)
        return

    for info in listing:
        # each info name must be at least [path]/part , but here
        # we check also for names like [path]/part/
        pathname = info["name"].rstrip("/")
        name = pathname.rsplit("/", 1)[-1]
        if info["type"] == "directory" and pathname != path:
            # do not include "self" path
            full_dirs[name] = pathname
            dirs[name] = info
        elif pathname == path:
            # file-like with same name as give path
            files[""] = info
        else:
            files[name] = info

    if not detail:
        dirs = list(dirs)
        files = list(files)
    return path, full_dirs, dirs, files, detail


class _MemoryFileHandle(BufferedIOBase):
    """Per-open state over a shared MemoryFile, without copying its contents."""

    def __init__(self, file, mode):
        self._file = file
        self.mode = mode
        self._position = file.size if "a" in mode else 0

    @property
    def fs(self):
        return self._file.fs

    @property
    def path(self):
        return self._file.path

    @property
    def created(self):
        return self._file.created

    @property
    def modified(self):
        return self._file.modified

    @modified.setter
    def modified(self, value):
        self._file.modified = value

    @property
    def size(self):
        return self._file.size

    def readable(self):
        # Preserve MemoryFile's existing readable behavior for writable modes.
        return True

    def writable(self):
        return self.mode != "rb"

    def seekable(self):
        return True

    def tell(self):
        return self._position

    def _call(self, method, *args, **kwargs):
        # Keep positioning and the operation together across concurrent handles.
        with self._file._lock:
            self._file.seek(self._position)
            try:
                return method(*args, **kwargs)
            finally:
                self._position = self._file.tell()

    def seek(self, offset, whence=0):
        return self._call(self._file.seek, offset, whence)

    def read(self, size=-1):
        return self._call(self._file.read, size)

    read1 = read

    def readinto(self, buffer):
        return self._call(self._file.readinto, buffer)

    readinto1 = readinto

    def readline(self, size=-1):
        return self._call(self._file.readline, size)

    def _check_writable(self):
        if not self.writable():
            raise UnsupportedOperation("not writable")

    def write(self, data):
        self._check_writable()
        with self._file._lock:
            if "a" in self.mode:
                self._position = self._file.size
            return self._call(self._file.write, data)

    def writelines(self, lines):
        self._check_writable()
        for line in lines:
            self.write(line)

    def truncate(self, size=None):
        self._check_writable()
        return self._call(self._file.truncate, size)

    def getvalue(self):
        return self._file.getvalue()

    def getbuffer(self):
        """Export a view that prevents resizing until it is released.

        This includes ordinary overwrite through another handle or ``pipe_file``.
        A read-only handle returns a read-only view with the same lifetime rule.
        """
        view = self._file.getbuffer()
        return view if self.writable() else view.toreadonly()

    def close(self):
        pass

    def commit(self):
        self._check_writable()
        self._file.commit()

    def discard(self):
        pass
