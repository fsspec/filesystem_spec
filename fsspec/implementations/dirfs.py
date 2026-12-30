from .. import filesystem
from ..asyn import AsyncFileSystem
from ..spec import AbstractFileSystem
from ..utils import _escapes_root, stringify_path
from .asyn_wrapper import AsyncFileSystemWrapper
from .cached import CachingFileSystem
from .chained import ChainedFileSystem
from .local import LocalFileSystem

# Backends whose paths navigate a real directory tree or a URL hierarchy,
# so ".." is resolved (by the OS, the server or the HTTP client) instead
# of being treated as a literal key. Matched by protocol so that optional
# dependencies of those backends are not imported here.
_RESOLVING_PROTOCOLS = frozenset(
    {
        "dav",
        "davs",
        "dbfs",
        "file",
        "ftp",
        "github",
        "hdfs",
        "http",
        "https",
        "jupyter",
        "local",
        "sftp",
        "smb",
        "ssh",
        "webdav",
        "webhdfs",
    }
)

# Backends whose paths are literal keys into an archive or reference
# table. Their ``fs`` attribute points at storage for the archive or
# reference data, not at a filesystem user paths are forwarded to, so
# they must not be unwrapped when deciding whether ".." resolves.
_LITERAL_PROTOCOLS = frozenset({"libarchive", "reference", "tar", "zip"})


def _protocols(fs):
    protocol = getattr(fs, "protocol", None)
    if isinstance(protocol, str):
        return {protocol}
    try:
        return set(protocol or ())
    except TypeError:
        return set()


def _resolves_dotdot(fs, root=None):
    """Whether ".." in paths handed to ``fs`` navigates a directory tree.

    Local and other path-based backends (FTP, SFTP, SMB, WebHDFS, HTTP,
    ...) resolve ".." against the directory or URL hierarchy above the
    root, so a root on one of them can be escaped. On object stores and
    in archives it is a literal path part. Pass-through wrappers hand
    paths on unchanged, so the filesystem at the bottom of the chain
    decides. ``root`` is the rooted path paths are joined onto; it only
    matters for a dispatching filesystem such as ``GenericFileSystem``,
    which has no wrapped filesystem and instead picks the backend from
    the protocol of the path handed to it, i.e. of the root.
    """
    seen = set()
    while fs is not None and id(fs) not in seen:
        seen.add(id(fs))
        protocols = _protocols(fs)
        if isinstance(fs, LocalFileSystem) or protocols & _RESOLVING_PROTOCOLS:
            return True
        if protocols & _LITERAL_PROTOCOLS:
            return False
        if "generic" in protocols:
            # GenericFileSystem dispatches on the protocol of the path
            # handed to it, which carries the root's protocol. A root
            # without a protocol dispatches to the local filesystem,
            # and an unknown root is treated as resolving, rather than
            # leaving a possible escape open.
            if root and "://" in str(root):
                scheme = str(root).split("://", 1)[0].rsplit("::", 1)[-1]
                return scheme.lower() in _RESOLVING_PROTOCOLS
            return True
        if getattr(fs, "target_protocol", None) in _RESOLVING_PROTOCOLS:
            # e.g. a Dask client filesystem whose target only exists on
            # the workers, so there is no wrapped filesystem to unwrap.
            return True
        if isinstance(fs, AsyncFileSystemWrapper):
            fs = fs.sync_fs
        elif isinstance(fs, DirFileSystem):
            # the inner root carries the protocol a dispatching
            # filesystem below it will see
            if fs.path:
                root = fs.path
            fs = fs.fs
        elif isinstance(fs, CachingFileSystem):
            fs = fs.fs
        else:
            # Other pass-through wrappers (e.g. the Dask worker
            # filesystem) forward paths to the filesystem they wrap.
            inner = getattr(fs, "fs", None)
            fs = inner if isinstance(inner, AbstractFileSystem) else None
    return False


class DirFileSystem(AsyncFileSystem, ChainedFileSystem):
    """Directory prefix filesystem

    The DirFileSystem is a filesystem-wrapper. It assumes every path it is dealing with
    is relative to the `path`. After performing the necessary paths operation it
    delegates everything to the wrapped filesystem.
    """

    protocol = "dir"

    def __init__(
        self,
        path=None,
        fs=None,
        fo=None,
        target_protocol=None,
        target_options=None,
        **storage_options,
    ):
        """
        Parameters
        ----------
        path: str
            Path to the directory.
        fs: AbstractFileSystem
            An instantiated filesystem to wrap.
        target_protocol, target_options:
            if fs is none, construct it from these
        fo: str
            Alternate for path; do not provide both
        """
        super().__init__(**storage_options)
        if fs is None:
            fs = filesystem(protocol=target_protocol, **(target_options or {}))
        path = path or fo

        if self.asynchronous and not fs.async_impl:
            raise ValueError("can't use asynchronous with non-async fs")

        if fs.async_impl and self.asynchronous != fs.asynchronous:
            raise ValueError("both dirfs and fs should be in the same sync/async mode")

        self.path = fs._strip_protocol(path)
        self.fs = fs
        self.async_impl = fs.async_impl
        self._guard_dotdot = _resolves_dotdot(fs, self.path)

    def _join(self, path):
        path = stringify_path(path)
        if isinstance(path, str):
            if not self.path:
                return path
            if not path:
                return self.path
            # a trailing slash requests "copy the contents" in bulk
            # operations (docs/source/copying.rst), so preserve it across the
            # join even though _strip_protocol removes it
            suffix = "/" if path.endswith("/") else ""
            path = self._strip_protocol(path)
            if self._guard_dotdot and _escapes_root(path):
                raise ValueError(
                    f"path {path!r} escapes the {self.path!r} root of the filesystem"
                )
            joined = self.fs.sep.join((self.path, path))
            if suffix and not joined.endswith("/"):
                joined += "/"
            return joined
        if isinstance(path, dict):
            return {self._join(_path): value for _path, value in path.items()}
        return [self._join(_path) for _path in path]

    def _relpath(self, path):
        if isinstance(path, str):
            if not self.path:
                return path
            # We need to account for S3FileSystem returning paths that do not
            # start with a '/'
            if path == self.path or (
                self.path.startswith(self.fs.sep) and path == self.path[1:]
            ):
                return ""
            prefix = self.path + self.fs.sep
            if self.path.startswith(self.fs.sep) and not path.startswith(self.fs.sep):
                prefix = prefix[1:]
            assert path.startswith(prefix)
            return path[len(prefix) :]
        return [self._relpath(_path) for _path in path]

    def _relpath_detail(self, paths):
        out = {}
        for path, info in paths.items():
            path = self._relpath(path)
            info = info.copy()
            info["name"] = path
            out[path] = info
        return out

    # Wrappers below

    @property
    def sep(self):
        return self.fs.sep

    @property
    def local_file(self):
        return getattr(self.fs, "local_file", False)

    async def set_session(self, *args, **kwargs):
        return await self.fs.set_session(*args, **kwargs)

    async def _rm_file(self, path, **kwargs):
        return await self.fs._rm_file(self._join(path), **kwargs)

    def rm_file(self, path, **kwargs):
        return self.fs.rm_file(self._join(path), **kwargs)

    async def _rm(self, path, *args, **kwargs):
        return await self.fs._rm(self._join(path), *args, **kwargs)

    def rm(self, path, *args, **kwargs):
        return self.fs.rm(self._join(path), *args, **kwargs)

    def delete(self, path, recursive=False, maxdepth=None):
        return self.fs.delete(self._join(path), recursive=recursive, maxdepth=maxdepth)

    async def _cp_file(self, path1, path2, **kwargs):
        return await self.fs._cp_file(self._join(path1), self._join(path2), **kwargs)

    def cp_file(self, path1, path2, **kwargs):
        return self.fs.cp_file(self._join(path1), self._join(path2), **kwargs)

    async def _copy(
        self,
        path1,
        path2,
        *args,
        **kwargs,
    ):
        return await self.fs._copy(
            self._join(path1),
            self._join(path2),
            *args,
            **kwargs,
        )

    def copy(self, path1, path2, *args, **kwargs):
        return self.fs.copy(
            self._join(path1),
            self._join(path2),
            *args,
            **kwargs,
        )

    async def _pipe(self, path, *args, **kwargs):
        return await self.fs._pipe(self._join(path), *args, **kwargs)

    def pipe(self, path, *args, **kwargs):
        return self.fs.pipe(self._join(path), *args, **kwargs)

    async def _pipe_file(self, path, *args, **kwargs):
        return await self.fs._pipe_file(self._join(path), *args, **kwargs)

    def pipe_file(self, path, *args, **kwargs):
        return self.fs.pipe_file(self._join(path), *args, **kwargs)

    def write_text(
        self, path, value, encoding=None, errors=None, newline=None, **kwargs
    ):
        return self.fs.write_text(
            self._join(path),
            value,
            encoding=encoding,
            errors=errors,
            newline=newline,
            **kwargs,
        )

    async def _cat_file(self, path, *args, **kwargs):
        return await self.fs._cat_file(self._join(path), *args, **kwargs)

    def cat_file(self, path, *args, **kwargs):
        return self.fs.cat_file(self._join(path), *args, **kwargs)

    async def _cat(self, path, *args, **kwargs):
        ret = await self.fs._cat(
            self._join(path),
            *args,
            **kwargs,
        )

        if isinstance(ret, dict):
            return {self._relpath(key): value for key, value in ret.items()}

        return ret

    def cat(self, path, *args, **kwargs):
        ret = self.fs.cat(
            self._join(path),
            *args,
            **kwargs,
        )

        if isinstance(ret, dict):
            return {self._relpath(key): value for key, value in ret.items()}

        return ret

    async def _cat_ranges(self, paths, starts, ends, *args, **kwargs):
        return await self.fs._cat_ranges(
            self._join(paths), starts, ends, *args, **kwargs
        )

    def cat_ranges(self, paths, starts, ends, *args, **kwargs):
        return self.fs.cat_ranges(self._join(paths), starts, ends, *args, **kwargs)

    async def _put_file(self, lpath, rpath, **kwargs):
        return await self.fs._put_file(lpath, self._join(rpath), **kwargs)

    def put_file(self, lpath, rpath, **kwargs):
        return self.fs.put_file(lpath, self._join(rpath), **kwargs)

    async def _put(
        self,
        lpath,
        rpath,
        *args,
        **kwargs,
    ):
        return await self.fs._put(
            lpath,
            self._join(rpath),
            *args,
            **kwargs,
        )

    def put(self, lpath, rpath, *args, **kwargs):
        return self.fs.put(
            lpath,
            self._join(rpath),
            *args,
            **kwargs,
        )

    async def _get_file(self, rpath, lpath, **kwargs):
        return await self.fs._get_file(self._join(rpath), lpath, **kwargs)

    def get_file(self, rpath, lpath, **kwargs):
        return self.fs.get_file(self._join(rpath), lpath, **kwargs)

    async def _get(self, rpath, *args, **kwargs):
        return await self.fs._get(self._join(rpath), *args, **kwargs)

    def get(self, rpath, *args, **kwargs):
        return self.fs.get(self._join(rpath), *args, **kwargs)

    async def _isfile(self, path):
        return await self.fs._isfile(self._join(path))

    def isfile(self, path):
        return self.fs.isfile(self._join(path))

    async def _isdir(self, path):
        return await self.fs._isdir(self._join(path))

    def isdir(self, path):
        return self.fs.isdir(self._join(path))

    async def _size(self, path):
        return await self.fs._size(self._join(path))

    def size(self, path):
        return self.fs.size(self._join(path))

    async def _sizes(self, paths):
        return await self.fs._sizes(self._join(paths))

    def sizes(self, paths):
        return self.fs.sizes(self._join(paths))

    def invalidate_cache(self, path=None):
        # With no path, clear only what is cached under this directory. An
        # unrooted dirfs joins to "", which means everything on the wrapped fs.
        self.fs.invalidate_cache(self._join(path or "") or None)

    def ukey(self, path):
        return self.fs.ukey(self._join(path))

    def checksum(self, path):
        return self.fs.checksum(self._join(path))

    async def _exists(self, path):
        return await self.fs._exists(self._join(path))

    def exists(self, path):
        return self.fs.exists(self._join(path))

    async def _info(self, path, **kwargs):
        info = await self.fs._info(self._join(path), **kwargs)
        info = info.copy()
        info["name"] = self._relpath(info["name"])
        return info

    def info(self, path, **kwargs):
        info = self.fs.info(self._join(path), **kwargs)
        info = info.copy()
        info["name"] = self._relpath(info["name"])
        return info

    async def _ls(self, path, detail=True, **kwargs):
        ret = (await self.fs._ls(self._join(path), detail=detail, **kwargs)).copy()
        if detail:
            out = []
            for entry in ret:
                entry = entry.copy()
                entry["name"] = self._relpath(entry["name"])
                out.append(entry)
            return out

        return self._relpath(ret)

    def ls(self, path, detail=True, **kwargs):
        ret = self.fs.ls(self._join(path), detail=detail, **kwargs).copy()
        if detail:
            out = []
            for entry in ret:
                entry = entry.copy()
                entry["name"] = self._relpath(entry["name"])
                out.append(entry)
            return out

        return self._relpath(ret)

    def _relpath_walk_entries(self, entries):
        # with detail=True, walk gives dicts keyed by basename whose infos
        # still carry the full name in the wrapped filesystem
        if not isinstance(entries, dict):
            return entries
        # Keep the mapping so callers can prune the wrapped walk in place.
        for name, info in entries.items():
            entries[name] = {**info, "name": self._relpath(info["name"])}
        return entries

    async def _walk(self, path, *args, **kwargs):
        async for root, dirs, files in self.fs._walk(self._join(path), *args, **kwargs):
            yield (
                self._relpath(root),
                self._relpath_walk_entries(dirs),
                self._relpath_walk_entries(files),
            )

    def walk(self, path, *args, **kwargs):
        for root, dirs, files in self.fs.walk(self._join(path), *args, **kwargs):
            yield (
                self._relpath(root),
                self._relpath_walk_entries(dirs),
                self._relpath_walk_entries(files),
            )

    async def _glob(self, path, **kwargs):
        detail = kwargs.get("detail", False)
        ret = await self.fs._glob(self._join(path), **kwargs)
        if detail:
            return self._relpath_detail(ret)
        return self._relpath(ret)

    def glob(self, path, **kwargs):
        detail = kwargs.get("detail", False)
        ret = self.fs.glob(self._join(path), **kwargs)
        if detail:
            return self._relpath_detail(ret)
        return self._relpath(ret)

    async def _du(self, path, *args, **kwargs):
        total = kwargs.get("total", True)
        ret = await self.fs._du(self._join(path), *args, **kwargs)
        if total:
            return ret

        return {self._relpath(path): size for path, size in ret.items()}

    def du(self, path, *args, **kwargs):
        total = kwargs.get("total", True)
        ret = self.fs.du(self._join(path), *args, **kwargs)
        if total:
            return ret

        return {self._relpath(path): size for path, size in ret.items()}

    async def _find(self, path, *args, **kwargs):
        detail = kwargs.get("detail", False)
        ret = await self.fs._find(self._join(path), *args, **kwargs)
        if detail:
            return self._relpath_detail(ret)
        return self._relpath(ret)

    def find(self, path, *args, **kwargs):
        detail = kwargs.get("detail", False)
        ret = self.fs.find(self._join(path), *args, **kwargs)
        if detail:
            return self._relpath_detail(ret)
        return self._relpath(ret)

    async def _expand_path(self, path, *args, **kwargs):
        return self._relpath(
            await self.fs._expand_path(self._join(path), *args, **kwargs)
        )

    def expand_path(self, path, *args, **kwargs):
        return self._relpath(self.fs.expand_path(self._join(path), *args, **kwargs))

    async def _mkdir(self, path, *args, **kwargs):
        return await self.fs._mkdir(self._join(path), *args, **kwargs)

    def mkdir(self, path, *args, **kwargs):
        return self.fs.mkdir(self._join(path), *args, **kwargs)

    async def _makedirs(self, path, *args, **kwargs):
        return await self.fs._makedirs(self._join(path), *args, **kwargs)

    def makedirs(self, path, *args, **kwargs):
        return self.fs.makedirs(self._join(path), *args, **kwargs)

    def rmdir(self, path):
        return self.fs.rmdir(self._join(path))

    def mv(self, path1, path2, **kwargs):
        return self.fs.mv(
            self._join(path1),
            self._join(path2),
            **kwargs,
        )

    def touch(self, path, **kwargs):
        return self.fs.touch(self._join(path), **kwargs)

    def created(self, path):
        return self.fs.created(self._join(path))

    def modified(self, path):
        return self.fs.modified(self._join(path))

    def sign(self, path, *args, **kwargs):
        return self.fs.sign(self._join(path), *args, **kwargs)

    def __repr__(self):
        return f"{self.__class__.__qualname__}(path='{self.path}', fs={self.fs})"

    def open(
        self,
        path,
        *args,
        **kwargs,
    ):
        return self.fs.open(
            self._join(path),
            *args,
            **kwargs,
        )

    async def open_async(
        self,
        path,
        *args,
        **kwargs,
    ):
        return await self.fs.open_async(
            self._join(path),
            *args,
            **kwargs,
        )
