import logging
import tarfile
from dataclasses import dataclass, field
from os import PathLike
from typing import BinaryIO

import fsspec
from fsspec.archive import AbstractArchiveFileSystem
from fsspec.compression import compr
from fsspec.utils import infer_compression

typemap = {b"0": "file", b"5": "directory"}

logger = logging.getLogger("tar")


@dataclass(frozen=True, kw_only=True)
class TarFileSystemOptions:
    fo: str | PathLike | BinaryIO = field(default="", repr=False)
    index_store: str | None = None
    target_options: dict | None = field(default=None, repr=False)
    target_protocol: str | None = None
    compression: str | None = None


class TarFileSystem(AbstractArchiveFileSystem):
    """Compressed Tar archives as a file-system (read-only)

    Supports the following formats:
    tar.gz, tar.bz2, tar.xz
    """

    storage_options_type = TarFileSystemOptions
    root_marker = ""
    protocol = "tar"
    cachable = False

    @classmethod
    def _strip_protocol(cls, path):
        # file paths are always relative to the archive root
        return cls._normalize_path(super()._strip_protocol(path))

    @staticmethod
    def _normalize_path(path):
        # Do not resolve '..': it can be part of a literal archive member name.
        return "/".join(part for part in path.split("/") if part not in ("", "."))

    def ls(self, path, detail=True, **kwargs):
        entries = super().ls(self._strip_protocol(path), detail=detail, **kwargs)
        # An explicit './' member represents the root, not one of its children.
        return [entry for entry in entries if (entry["name"] if detail else entry)]

    def find(self, path, maxdepth=None, withdirs=False, detail=False, **kwargs):
        # Leave custom walking/listing behavior and unusual depth values alone.
        if (
            type(self) is not TarFileSystem
            or kwargs
            or type(withdirs) is not bool
            or type(detail) is not bool
            or (maxdepth is not None and (type(maxdepth) is not int or maxdepth < 1))
        ):
            return super().find(path, maxdepth, withdirs, detail, **kwargs)

        path = self._strip_protocol(path)
        self._get_dirs()
        if path in self.dir_cache and self.dir_cache[path]["type"] != "directory":
            return super().find(path, maxdepth, withdirs, detail)

        prefix = path + "/" if path else ""
        depth = prefix.count("/")
        out = {}
        for name, info in self.dir_cache.items():
            if not name:
                continue
            if name == path:
                if withdirs:
                    out[name] = info
                continue
            if not name.startswith(prefix):
                continue
            if maxdepth is not None and name.count("/") - depth >= maxdepth:
                continue
            # A file can mask a directory with the same name in a TAR archive.
            parent = name.rpartition("/")[0]
            while parent and parent != path:
                if self.dir_cache[parent]["type"] != "directory":
                    return super().find(path, maxdepth, withdirs, detail)
                parent = parent.rpartition("/")[0]
            if withdirs or info["type"] != "directory":
                out[name] = info
        names = sorted(out)
        return {name: out[name] for name in names} if detail else names

    def __init__(
        self,
        fo="",
        index_store=None,
        target_options=None,
        target_protocol=None,
        compression=None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        target_options = target_options or {}

        if isinstance(fo, str):
            self.of = fsspec.open(fo, protocol=target_protocol, **target_options)
            fo = self.of.open()  # keep the reference

        # Try to infer compression.
        if compression is None:
            name = None

            # Try different ways to get hold of the filename. `fo` might either
            # be a `fsspec.LocalFileOpener`, an `io.BufferedReader` or an
            # `fsspec.AbstractFileSystem` instance.
            try:
                # Amended io.BufferedReader or similar.
                # This uses a "protocol extension" where original filenames are
                # propagated to archive-like filesystems in order to let them
                # infer the right compression appropriately.
                if hasattr(fo, "original"):
                    name = fo.original

                # fsspec.LocalFileOpener
                elif hasattr(fo, "path"):
                    name = fo.path

                # io.BufferedReader
                elif hasattr(fo, "name"):
                    name = fo.name

                # fsspec.AbstractFileSystem
                elif hasattr(fo, "info"):
                    name = fo.info()["name"]

            except Exception as ex:
                logger.warning(
                    f"Unable to determine file name, not inferring compression: {ex}"
                )

            if name is not None:
                compression = infer_compression(name)
                logger.info(f"Inferred compression {compression} from file name {name}")

        if compression is not None:
            # TODO: tarfile already implements compression with modes like "'r:gz'",
            #  but then would seek to offset in the file work?
            fo = compr[compression](fo)
            if hasattr(self, "of"):
                self.of.fobjects.append(fo)

        self._fo_ref = fo
        self.fo = fo  # the whole instance is a context
        self.tar = tarfile.TarFile(fileobj=self.fo)
        self.dir_cache = None

        self.index_store = index_store
        self.index = None
        self._index()

    def _index(self):
        # TODO: load and set saved index, if exists
        out = {}
        for ti in self.tar:
            info = ti.get_info()
            info["type"] = typemap.get(info["type"], "file")
            orig_name = info["name"].rstrip("/")
            # Keep the original name for tarfile lookups and link resolution.
            name = self._normalize_path(orig_name)
            info["name"] = name
            if ti.islnk() or ti.issym():
                # extractfile follows links, so report the size of the target
                info["size"] = self._link_target_size(ti)
            out[name] = (info, ti, orig_name)

        self.index = out
        # TODO: save index to self.index_store here, if set

    def _link_target_size(self, ti):
        seen = set()
        while ti.islnk() or ti.issym():
            if ti.name in seen:
                return 0
            seen.add(ti.name)
            try:
                ti = self.tar._find_link_target(ti)
            except KeyError:
                # dangling link; opening it fails as well
                return 0
        return ti.size

    def _get_dirs(self):
        if self.dir_cache is not None:
            return

        # This enables ls to get directories as children as well as files
        self.dir_cache = {
            dirname: {"name": dirname, "size": 0, "type": "directory"}
            for dirname in self._all_dirnames(self.index)
        }
        self.dir_cache.update(
            {info["name"]: info for info, _, _ in self.index.values()}
        )

    def _open(self, path, mode="rb", **kwargs):
        if mode != "rb":
            raise ValueError("Read-only filesystem implementation")
        path = self._normalize_path(path)
        member = self.index.get(path)
        if member is None or member[0]["type"] == "directory":
            raise self._not_a_file(path)
        details, tarinfo, orig_name = member
        if details["type"] != "file":
            raise ValueError("Can only handle regular files")
        try:
            # A name lookup scans tarfile's members in reverse. Reuse the
            # indexed member when it has the exact name tarfile would look up.
            # Keep the name lookup for unusual non-directory names ending in "/".
            out = self.tar.extractfile(
                tarinfo if tarinfo.name == orig_name else orig_name
            )
        except KeyError as exc:
            # tarfile reports a missing link target as KeyError.
            raise FileNotFoundError(path) from exc
        # cat_file needs the size to resolve negative offsets, as zip provides.
        out.size = details["size"]
        return out

    def close(self):
        """Close the archive and any internally opened file objects."""
        try:
            if hasattr(self, "tar"):
                self.tar.close()
        finally:
            if hasattr(self, "of"):
                self.of.close()

    def __del__(self):
        self.close()
