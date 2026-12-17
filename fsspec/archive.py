import operator

from fsspec import AbstractFileSystem
from fsspec.utils import tokenize


class AbstractArchiveFileSystem(AbstractFileSystem):
    """
    A generic superclass for implementing Archive-based filesystems.

    Currently, it is shared amongst
    :class:`~fsspec.implementations.zip.ZipFileSystem`,
    :class:`~fsspec.implementations.libarchive.LibArchiveFileSystem` and
    :class:`~fsspec.implementations.tar.TarFileSystem`.
    """

    def __str__(self):
        return f"<Archive-like object {type(self).__name__} at {id(self)}>"

    __repr__ = __str__

    def ukey(self, path):
        return tokenize(path, self.fo, self.protocol)

    def _not_a_file(self, path):
        """The error for opening ``path``, which is not a file member."""
        return IsADirectoryError(path) if self.isdir(path) else FileNotFoundError(path)

    def _all_dirnames(self, paths):
        """Returns *all* directory names for each path in paths, including intermediate
        ones.

        Parameters
        ----------
        paths: Iterable of path strings
        """
        all_dirnames = set()
        dirnames = {self._parent(path) for path in paths} - {self.root_marker}
        while dirnames:
            all_dirnames.update(dirnames)
            dirnames = (
                {self._parent(path) for path in dirnames}
                - {self.root_marker}
                - all_dirnames
            )
        return all_dirnames

    def info(self, path, **kwargs):
        self._get_dirs()
        path = self._strip_protocol(path)
        if path in {"", "/"}:
            return {"name": "", "type": "directory", "size": 0}
        if path in self.dir_cache:
            return self.dir_cache[path]
        elif path + "/" in self.dir_cache:
            return self.dir_cache[path + "/"]
        else:
            raise FileNotFoundError(path)

    def ls(self, path, detail=True, **kwargs):
        path = self._strip_protocol(path)
        self._get_dirs()
        if not path.startswith("/"):
            # Archive readers replace dir_cache when rebuilding their member
            # metadata (including ZIP writes). Reuse an index only while that
            # exact snapshot remains current.
            if getattr(self, "_listing_source", None) is not self.dir_cache:
                listings = {"": {}}
                for name, info in self.dir_cache.items():
                    name = name.rstrip("/")
                    parent = name.rpartition("/")[0]
                    listings.setdefault(parent, {})[name] = info
                    top = name.split("/", 1)[0]
                    listings[""].setdefault(
                        top, {"name": top, "size": 0, "type": "directory"}
                    )
                self._listings_by_parent = listings
                self._listing_source = self.dir_cache
            paths = self._listings_by_parent.get(path.rstrip("/"), {})
            if not paths and path.strip("/"):
                info = self.info(path)
                if info["type"] != "directory":
                    paths = {info["name"]: info}
            if detail:
                return sorted(paths.values(), key=operator.itemgetter("name"))
            return sorted(paths)

        paths = {}
        for p, f in self.dir_cache.items():
            p = p.rstrip("/")
            if "/" in p:
                root = p.rsplit("/", 1)[0]
            else:
                root = ""
            if root == path.rstrip("/"):
                paths[p] = f
            elif all(
                (a == b)
                for a, b in zip(path.split("/"), [""] + p.strip("/").split("/"))
            ):
                # root directory entry
                ppath = p.rstrip("/").split("/", 1)[0]
                if ppath not in paths:
                    out = {"name": ppath, "size": 0, "type": "directory"}
                    paths[ppath] = out
        if not paths and path.strip("/"):
            # Nothing is listed under ``path``, so it is a file, an empty
            # directory or missing; ``info`` raises FileNotFoundError for the last.
            info = self.info(path)
            if info["type"] != "directory":
                paths[info["name"]] = info
        if detail:
            out = sorted(paths.values(), key=operator.itemgetter("name"))
            return out
        else:
            return sorted(paths)
