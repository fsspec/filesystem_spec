import base64
import io
import re
from dataclasses import dataclass
from urllib.parse import unquote_to_bytes

from fsspec import AbstractFileSystem
from fsspec.utils import stringify_path


@dataclass(frozen=True, kw_only=True)
class DataFileSystemOptions:
    """The data protocol has no backend-specific options."""


class DataFileSystem(AbstractFileSystem):
    """A handy decoder for data-URLs

    Data URLs embed their contents in the URL and cannot be opened for writing.

    Example
    -------
    >>> with fsspec.open("data:,Hello%2C%20World%21") as f:
    ...     print(f.read())
    b"Hello, World!"

    See https://developer.mozilla.org/en-US/docs/Web/HTTP/Basics_of_HTTP/Data_URLs
    """

    storage_options_type = DataFileSystemOptions
    protocol = "data"

    def __init__(self, **kwargs):
        """No parameters for this filesystem"""
        super().__init__(**kwargs)

    @classmethod
    def _strip_protocol(cls, path):
        if isinstance(path, list):
            return [cls._strip_protocol(p) for p in path]
        path = stringify_path(path)
        if path.startswith("data://"):
            path = path[7:]
        elif path.startswith("data:"):
            path = path[5:]
        # Do NOT strip trailing slashes, as they may be meaningful base64 characters
        # or percent-encoded data content
        return path

    def cat_file(self, path, start=None, end=None, **kwargs):
        # Strip the fragment before decoding so an encoded %23 remains data.
        pref, data = path.split("#", 1)[0].split(",", 1)
        if re.search(r"; *base64$", pref.rstrip(" \t\n\r\f"), re.IGNORECASE | re.ASCII):
            return base64.b64decode(unquote_to_bytes(data))[start:end]
        return unquote_to_bytes(data)[start:end]

    def info(self, path, **kwargs):
        path = self._strip_protocol(path)
        pref, name = path.split(",", 1)
        data = self.cat_file(path)
        mime = pref.split(";", 1)[0]
        return {"name": name, "size": len(data), "type": "file", "mimetype": mime}

    def _open(
        self,
        path,
        mode="rb",
        block_size=None,
        autocommit=True,
        cache_options=None,
        **kwargs,
    ):
        if "r" not in mode or "+" in mode:
            raise ValueError("Read only filesystem")
        return io.BytesIO(self.cat_file(path))

    @staticmethod
    def encode(data: bytes, mime: str | None = None):
        """Format the given data into data-URL syntax

        This version always base64 encodes, even when the data is ascii/url-safe.
        """
        return f"data:{mime or ''};base64,{base64.b64encode(data).decode()}"
