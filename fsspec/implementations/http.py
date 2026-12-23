import asyncio
import io
import logging
import random
import re
import weakref
from copy import copy
from urllib.parse import urlparse

import aiohttp
import yarl

from fsspec.asyn import (
    AbstractAsyncStreamedFile,
    AsyncFileSystem,
    _run_coros_in_chunks,
    sync,
    sync_wrapper,
)
from fsspec.callbacks import DEFAULT_CALLBACK
from fsspec.exceptions import FSTimeoutError
from fsspec.spec import AbstractBufferedFile
from fsspec.utils import (
    DEFAULT_BLOCK_SIZE,
    glob_translate,
    isfilelike,
    nullcontext,
    range_response_window,
    response_is_requested_range,
    tokenize,
)

from ..caching import AllBytes

# https://stackoverflow.com/a/15926317/3821154
# The attribute scan must stay linear: it stops at the next "<" or ">" and the
# whitespace before href is a lookbehind rather than a second quantifier, so a
# page cannot make it backtrack cubically (1 KB of whitespace after "<a"
# used to stall ls() for seconds, 10 KB for hours).
ex = re.compile(r"""<(a|A)\s[^<>]*?(?<=\s)(href|HREF)=["'](?P<url>[^"']+)""")
ex2 = re.compile(r"""(?P<url>http[s]?://[-a-zA-Z0-9@:%_+.~#?&/=]+)""")
logger = logging.getLogger("fsspec.http")
_REDIRECT_SAFE_HEADERS = {
    "accept",
    "accept-encoding",
    "accept-language",
    "cache-control",
    "content-encoding",
    "content-language",
    "content-type",
    "if-match",
    "if-modified-since",
    "if-none-match",
    "if-range",
    "if-unmodified-since",
    "range",
    "user-agent",
}


async def _strip_headers_on_cross_origin_redirect(
    session: aiohttp.ClientSession,
    context: object,
    params: aiohttp.TraceRequestRedirectParams,
) -> None:
    """Do not forward custom request headers to a different origin.

    This callback follows the ``TraceConfig.on_request_redirect`` signature
    documented at https://docs.aiohttp.org/en/stable/tracing_reference.html.
    """
    location = params.response.headers.get("Location") or params.response.headers.get(
        "URI"
    )
    if not location:
        return

    redirect_url = params.url.join(yarl.URL(location))
    if params.url.origin() == redirect_url.origin():
        return

    for header in tuple(params.headers):
        if header.lower() not in _REDIRECT_SAFE_HEADERS:
            params.headers.popall(header, None)


_RETRYABLE_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})
# dropped or reset connections, truncated bodies, timeouts
_RETRYABLE_EXCEPTIONS = (
    aiohttp.ClientConnectionError,
    aiohttp.ClientPayloadError,
    asyncio.TimeoutError,
)
_RETRY_MAX_WAIT = 60.0


def _is_retryable(exc, statuses=_RETRYABLE_STATUSES, exceptions=None):
    """Whether a failed HTTP read is worth repeating.

    A response error is retried when its status is in ``statuses``; any
    other error is retried when it is an instance of ``exceptions``. The
    default (None) is ``_RETRYABLE_EXCEPTIONS`` minus SSL failures, which
    are deterministic. Anything else (including the ``FileNotFoundError``/
    ``PermissionError`` a subclass may map 4xx codes to) propagates at once.
    """
    if isinstance(exc, aiohttp.ClientResponseError):
        return exc.status in statuses
    if exceptions is None:
        return isinstance(exc, _RETRYABLE_EXCEPTIONS) and not isinstance(
            exc, aiohttp.ClientSSLError
        )
    return isinstance(exc, exceptions)


def _retry_after(exc):
    """Delta-seconds ``Retry-After`` carried by a response error, else None."""
    headers = getattr(exc, "headers", None)
    if not headers:
        return None
    try:
        return max(0.0, float(headers.get("Retry-After")))
    except (TypeError, ValueError):
        return None


async def _with_retries(attempt, fs, label):
    """Await ``attempt()``, repeating it on transient failures.

    ``attempt`` is a zero-argument coroutine function covering the whole
    request *and* body read, so a connection dropped mid-body counts as a
    failure too. The policy comes from the ``retries``, ``retry_wait``,
    ``retry_statuses`` and ``retry_exceptions`` attributes of ``fs``. A
    ``Retry-After`` header is honoured when present; otherwise the wait
    doubles from ``retry_wait`` on each retry, jittered. Either way the wait
    is capped at ``_RETRY_MAX_WAIT`` seconds. Non-retryable errors and the
    final failure propagate unchanged.
    """
    retries = fs.retries
    for n in range(retries + 1):
        try:
            return await attempt()
        except Exception as exc:
            if n >= retries or not _is_retryable(
                exc, fs.retry_statuses, fs.retry_exceptions
            ):
                raise
            delay = _retry_after(exc)
            if delay is None:
                delay = fs.retry_wait * 2**n * (0.5 + random.random())
            delay = min(_RETRY_MAX_WAIT, delay)
            logger.warning(
                "%s: attempt %d/%d failed (%r); retrying in %.1fs",
                label,
                n + 1,
                retries + 1,
                exc,
                delay,
            )
            await asyncio.sleep(delay)


async def get_client(**kwargs):
    return aiohttp.ClientSession(**kwargs)


class HTTPFileSystem(AsyncFileSystem):
    """
    Simple File-System for fetching data via HTTP(S)

    ``ls()`` is implemented by loading the parent page and doing a regex
    match on the result. If simple_link=True, anything of the form
    "http(s)://server.com/stuff?thing=other"; otherwise only links within
    HTML href tags will be used.

    URLs are passed unfiltered to aiohttp, so all addresses are accessible. Where URLs are
    supplied by a user, the calling application may wish to filter to prevent scanning.

    On cross-origin redirects, custom request headers are removed to avoid
    forwarding credentials such as API keys to another host.
    """

    protocol = ("http", "https")
    sep = "/"

    def __init__(
        self,
        simple_links=True,
        block_size=None,
        same_scheme=True,
        size_policy=None,
        cache_type="bytes",
        cache_options=None,
        asynchronous=False,
        loop=None,
        client_kwargs=None,
        get_client=get_client,
        encoded=False,
        retries=3,
        retry_wait=1.0,
        retry_statuses=None,
        retry_exceptions=None,
        **storage_options,
    ):
        """
        NB: if this is called async, you must await set_client

        Parameters
        ----------
        block_size: int
            Blocks to read bytes; if 0, will default to raw requests file-like
            objects instead of HTTPFile instances
        simple_links: bool
            If True, will consider both HTML <a> tags and anything that looks
            like a URL; if False, will consider only the former.
        same_scheme: True
            When doing ls/glob, if this is True, only consider paths that have
            http/https matching the input URLs.
        size_policy: this argument is deprecated
        client_kwargs: dict
            Passed to aiohttp.ClientSession, see
            https://docs.aiohttp.org/en/stable/client_reference.html
            For example, ``{'auth': aiohttp.BasicAuth('user', 'pass')}``
        get_client: Callable[..., aiohttp.ClientSession]
            A callable, which takes keyword arguments and constructs
            an aiohttp.ClientSession. Its state will be managed by
            the HTTPFileSystem class.
        retries: int
            How many times a transient failure of a read (see below)
            is retried in ``cat_file``, ``HTTPFile`` block reads and the
            ``info`` lookup behind ``open``; 0 disables retries.
        retry_wait: float
            Seconds to wait before the first retry; doubled on each further
            retry, with jitter. A ``Retry-After`` header sent by the server
            takes precedence. Either wait is capped at 60 s.
        retry_statuses: container of int or None
            HTTP status codes of a failed read that are retried; default
            (None) is 408, 425, 429, 500, 502, 503 and 504.
        retry_exceptions: exception class, tuple of classes or None
            Errors other than a response status that are retried; default
            (None) is dropped or reset connections (except SSL failures),
            truncated bodies and timeouts.
        storage_options: key-value
            Any other parameters passed on to requests
        cache_type, cache_options: defaults used in open()
        """
        super().__init__(self, asynchronous=asynchronous, loop=loop, **storage_options)
        self.block_size = block_size if block_size is not None else DEFAULT_BLOCK_SIZE
        self.simple_links = simple_links
        self.same_schema = same_scheme
        self.cache_type = cache_type
        self.cache_options = cache_options
        self.client_kwargs = client_kwargs or {}
        # aiohttp attaches a session's default auth to every request, so it
        # also authenticates the request following a redirect to another
        # origin; keep basic auth out of the session and send it per request.
        # With base_url set, aiohttp already limits the session auth to that
        # origin, which a per-request auth would not be, so leave it alone.
        client_auth = self.client_kwargs.get("auth")
        self._client_auth = (
            client_auth
            if isinstance(client_auth, aiohttp.BasicAuth)
            and not self.client_kwargs.get("base_url")
            else None
        )
        self.get_client = get_client
        self.encoded = encoded
        if retries < 0:
            raise ValueError(f"retries must be >= 0, got {retries!r}")
        if retry_wait < 0:
            raise ValueError(f"retry_wait must be >= 0, got {retry_wait!r}")
        self.retries = retries
        self.retry_wait = retry_wait
        self.retry_statuses = (
            retry_statuses if retry_statuses is not None else _RETRYABLE_STATUSES
        )
        self.retry_exceptions = retry_exceptions
        self.kwargs = storage_options
        self._session = None

        # Clean caching-related parameters from `storage_options`
        # before propagating them as `request_options` through `self.kwargs`.
        # TODO: Maybe rename `self.kwargs` to `self.request_options` to make
        #       it clearer.
        request_options = copy(storage_options)
        self.use_listings_cache = request_options.pop("use_listings_cache", False)
        request_options.pop("listings_expiry_time", None)
        request_options.pop("max_paths", None)
        request_options.pop("skip_instance_cache", None)
        self.kwargs = request_options

    @property
    def fsid(self):
        return "http"

    def encode_url(self, url):
        return yarl.URL(url, encoded=self.encoded)

    @staticmethod
    def close_session(loop, session):
        if loop is not None and loop.is_running():
            try:
                sync(loop, session.close, timeout=0.1)
                return
            except (TimeoutError, FSTimeoutError, NotImplementedError, RuntimeError):
                pass
        connector = getattr(session, "_connector", None)
        if connector is not None:
            # close after loop is dead
            connector._close()

    async def set_session(self):
        if self._session is None:
            client_kwargs = self.client_kwargs.copy()
            trace_config = aiohttp.TraceConfig()
            trace_config.on_request_redirect.append(
                _strip_headers_on_cross_origin_redirect
            )
            trace_configs = list(client_kwargs.get("trace_configs") or ())
            trace_configs.append(trace_config)
            client_kwargs["trace_configs"] = trace_configs
            if self._client_auth is not None:
                # sent with each request instead, see _set_request_auth
                client_kwargs.pop("auth", None)
            self._session = await self.get_client(loop=self.loop, **client_kwargs)
            if not self.asynchronous:
                weakref.finalize(self, self.close_session, self.loop, self._session)
        return self._session

    def _set_request_auth(self, url, kw):
        """Add the ``client_kwargs`` basic auth to one request's arguments.

        aiohttp drops a request's own ``auth`` when a redirect changes origin,
        unlike the session default it re-applies there. Credentials given for
        the call or encoded in the URL still win, and aiohttp rejects ``auth``
        next to either of them. Does nothing when ``base_url`` keeps the
        session auth scoped to one origin already.
        """
        if self._client_auth is None or "auth" in kw:
            return
        parsed = yarl.URL(url)
        if not parsed.user and not parsed.password:
            kw["auth"] = self._client_auth

    @classmethod
    def _strip_protocol(cls, path):
        """For HTTP, we always want to keep the full URL"""
        return path

    @classmethod
    def _parent(cls, path):
        # override, since _strip_protocol is different for URLs
        par = super()._parent(path)
        if len(par) > 7:  # "http://..."
            return par
        return ""

    async def _ls_real(self, url, detail=True, **kwargs):
        # ignoring URL-encoded arguments
        kw = self.kwargs.copy()
        kw.update(kwargs)
        self._set_request_auth(url, kw)
        logger.debug(url)
        session = await self.set_session()
        async with session.get(self.encode_url(url), **kw) as r:
            self._raise_not_found_for_status(r, url)

            if "Content-Type" in r.headers:
                mimetype = r.headers["Content-Type"].partition(";")[0]
            else:
                mimetype = None

            if mimetype in ("text/html", None):
                try:
                    text = await r.text(errors="ignore")
                    if self.simple_links:
                        links = ex2.findall(text) + [u[2] for u in ex.findall(text)]
                    else:
                        links = [u[2] for u in ex.findall(text)]
                except UnicodeDecodeError:
                    links = []  # binary, not HTML
            else:
                links = []

        out = set()
        parts = urlparse(url)
        for l in links:
            if isinstance(l, tuple):
                l = l[1]
            if l.startswith("/") and len(l) > 1:
                # absolute URL on this server
                l = f"{parts.scheme}://{parts.netloc}{l}"
            if l.startswith("http"):
                if self.same_schema and l.startswith(url.rstrip("/") + "/"):
                    out.add(l)
                elif not self.same_schema and l.replace("https", "http").startswith(
                    url.replace("https", "http").rstrip("/") + "/"
                ):
                    # allowed to cross http <-> https
                    out.add(l)
            else:
                if l not in ["..", "../"]:
                    # Ignore FTP-like "parent"
                    out.add("/".join([url.rstrip("/"), l.lstrip("/")]))
        if not out and url.endswith("/"):
            out = await self._ls_real(url.rstrip("/"), detail=False, **kwargs)
        if detail:
            return [
                {
                    "name": u,
                    "size": None,
                    "type": "directory" if u.endswith("/") else "file",
                }
                for u in out
            ]
        else:
            return sorted(out)

    async def _ls(self, url, detail=True, **kwargs):
        if self.use_listings_cache and url in self.dircache:
            out = self.dircache[url]
        else:
            out = await self._ls_real(url, detail=True, **kwargs)
            self.dircache[url] = out
        if detail:
            return out
        return sorted(entry["name"] for entry in out)

    ls = sync_wrapper(_ls)

    def _raise_not_found_for_status(self, response, url):
        """
        Raises FileNotFoundError for 404s, otherwise uses raise_for_status.
        """
        if response.status == 404:
            raise FileNotFoundError(url)
        response.raise_for_status()

    async def _cat_file(self, url, start=None, end=None, **kwargs):
        kw = self.kwargs.copy()
        kw.update(kwargs)
        self._set_request_auth(url, kw)
        logger.debug(url)

        ranged = start is not None or end is not None
        if ranged:
            if start == end or (start is None and end == 0):
                return b""
            headers = kw.pop("headers", {}).copy()

            headers["Range"] = await self._process_limits(url, start, end)
            kw["headers"] = headers
        session = await self.set_session()

        async def _once():
            async with session.get(self.encode_url(url), **kw) as r:
                out = await r.read()
                self._raise_not_found_for_status(r, url)
                # a server that ignores the Range header replies with the whole
                # file, which is not the window the caller asked for
                return (
                    range_response_window(out, r.status, r.headers, start, end)
                    if ranged
                    else out
                )

        return await _with_retries(_once, self, url)

    async def _get_file(
        self, rpath, lpath, chunk_size=5 * 2**20, callback=DEFAULT_CALLBACK, **kwargs
    ):
        kw = self.kwargs.copy()
        kw.update(kwargs)
        self._set_request_auth(rpath, kw)
        logger.debug(rpath)
        session = await self.set_session()
        async with session.get(self.encode_url(rpath), **kw) as r:
            try:
                size = int(r.headers["content-length"])
            except (ValueError, KeyError):
                size = None

            callback.set_size(size)
            self._raise_not_found_for_status(r, rpath)
            if isfilelike(lpath):
                outfile = lpath
            else:
                outfile = open(lpath, "wb")  # noqa: ASYNC230

            try:
                chunk = True
                while chunk:
                    chunk = await r.content.read(chunk_size)
                    outfile.write(chunk)
                    callback.relative_update(len(chunk))
            finally:
                if not isfilelike(lpath):
                    outfile.close()

    async def _put_file(
        self,
        lpath,
        rpath,
        chunk_size=5 * 2**20,
        callback=DEFAULT_CALLBACK,
        method="post",
        mode="overwrite",
        **kwargs,
    ):
        if mode != "overwrite":
            raise NotImplementedError("Exclusive write")

        async def gen_chunks():
            # Support passing arbitrary file-like objects
            # and use them instead of streams.
            if isinstance(lpath, io.IOBase):
                context = nullcontext(lpath)
                use_seek = False  # might not support seeking
            else:
                context = open(lpath, "rb")  # noqa: ASYNC230
                use_seek = True

            with context as f:
                if use_seek:
                    callback.set_size(f.seek(0, 2))
                    f.seek(0)
                else:
                    callback.set_size(getattr(f, "size", None))

                chunk = f.read(chunk_size)
                while chunk:
                    yield chunk
                    callback.relative_update(len(chunk))
                    chunk = f.read(chunk_size)

        kw = self.kwargs.copy()
        kw.update(kwargs)
        self._set_request_auth(rpath, kw)
        session = await self.set_session()

        method = method.lower()
        if method not in ("post", "put"):
            raise ValueError(
                f"method has to be either 'post' or 'put', not: {method!r}"
            )

        meth = getattr(session, method)
        async with meth(self.encode_url(rpath), data=gen_chunks(), **kw) as resp:
            self._raise_not_found_for_status(resp, rpath)

    async def _exists(self, path, strict=False, **kwargs):
        kw = self.kwargs.copy()
        kw.update(kwargs)
        self._set_request_auth(path, kw)
        try:
            logger.debug(path)
            session = await self.set_session()
            r = await session.get(self.encode_url(path), **kw)
            async with r:
                if strict:
                    self._raise_not_found_for_status(r, path)
                return r.status < 400
        except FileNotFoundError:
            return False
        except aiohttp.ClientError:
            if strict:
                raise
            return False

    async def _isfile(self, path, **kwargs):
        return await self._exists(path, **kwargs)

    def _open(
        self,
        path,
        mode="rb",
        block_size=None,
        autocommit=None,  # XXX: This differs from the base class.
        cache_type=None,
        cache_options=None,
        size=None,
        **kwargs,
    ):
        """Make a file-like object

        Parameters
        ----------
        path: str
            Full URL with protocol
        mode: string
            must be "rb"
        block_size: int or None
            Bytes to download in one request; use instance value if None. If
            zero, will return a streaming Requests file-like instance.
        kwargs: key-value
            Any other parameters, passed to requests calls
        """
        if mode != "rb":
            raise NotImplementedError
        block_size = block_size if block_size is not None else self.block_size
        kw = self.kwargs.copy()
        kw["asynchronous"] = self.asynchronous
        kw.update(kwargs)
        self._set_request_auth(path, kw)
        info = {}
        size = size or info.update(self.info(path, **kwargs)) or info["size"]
        session = sync(self.loop, self.set_session)
        if block_size and size and info.get("partial", True):
            return HTTPFile(
                self,
                path,
                session=session,
                block_size=block_size,
                mode=mode,
                size=size,
                cache_type=cache_type or self.cache_type,
                cache_options=cache_options or self.cache_options,
                loop=self.loop,
                **kw,
            )
        else:
            return HTTPStreamFile(
                self,
                path,
                mode=mode,
                loop=self.loop,
                session=session,
                **kw,
            )

    async def open_async(self, path, mode="rb", size=None, **kwargs):
        session = await self.set_session()
        self._set_request_auth(path, kwargs)
        if size is None:
            try:
                size = (await self._info(path, **kwargs))["size"]
            except FileNotFoundError:
                pass
        return AsyncStreamFile(
            self,
            path,
            loop=self.loop,
            session=session,
            size=size,
            **kwargs,
        )

    def ukey(self, url):
        """Unique identifier; assume HTTP files are static, unchanging"""
        return tokenize(url, self.kwargs, self.protocol)

    async def _info(self, url, **kwargs):
        """Get info of URL

        Tries to access location via HEAD, and then GET methods, but does
        not fetch the data.

        It is possible that the server does not supply any size information, in
        which case size will be given as None (and certain operations on the
        corresponding file will not work).
        """
        info = {}
        session = await self.set_session()
        kw = self.kwargs.copy()
        kw.update(kwargs)
        self._set_request_auth(url, kw)

        async def _once():
            # HEAD, then GET if that gave no size or failed for any reason
            # (many servers mishandle HEAD); only a GET failure counts as a
            # failed attempt.
            for policy in ["head", "get"]:
                try:
                    info.update(
                        await _file_info(
                            self.encode_url(url),
                            size_policy=policy,
                            session=session,
                            **kw,
                        )
                    )
                    if info.get("size") is not None:
                        break
                except Exception as exc:
                    if policy == "get":
                        raise
                    logger.debug("", exc_info=exc)

        try:
            await _with_retries(_once, self, url)
        except Exception as exc:
            # If get failed, then raise a FileNotFoundError
            raise FileNotFoundError(url) from exc

        return {"name": url, "size": None, **info, "type": "file"}

    async def _glob(self, path, maxdepth=None, **kwargs):
        """
        Find files by glob-matching.

        This implementation is idntical to the one in AbstractFileSystem,
        but "?" is not considered as a character for globbing, because it is
        so common in URLs, often identifying the "query" part.
        """
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        import re

        ends_with_slash = path.endswith("/")  # _strip_protocol strips trailing slash
        path = self._strip_protocol(path)
        append_slash_to_dirname = ends_with_slash or path.endswith(("/**", "/*"))
        idx_star = path.find("*") if path.find("*") >= 0 else len(path)
        idx_brace = path.find("[") if path.find("[") >= 0 else len(path)

        min_idx = min(idx_star, idx_brace)

        detail = kwargs.pop("detail", False)

        if not has_magic(path):
            if await self._exists(path, **kwargs):
                if not detail:
                    return [path]
                else:
                    return {path: await self._info(path, **kwargs)}
            else:
                if not detail:
                    return []  # glob of non-existent returns empty
                else:
                    return {}
        elif "/" in path[:min_idx]:
            min_idx = path[:min_idx].rindex("/")
            root = path[: min_idx + 1]
            depth = path[min_idx + 1 :].count("/") + 1
        else:
            root = ""
            depth = path[min_idx + 1 :].count("/") + 1

        if "**" in path:
            if maxdepth is not None:
                idx_double_stars = path.find("**")
                depth_double_stars = path[idx_double_stars:].count("/") + 1
                depth = depth - depth_double_stars + maxdepth
            else:
                depth = None

        allpaths = await self._find(
            root, maxdepth=depth, withdirs=True, detail=True, **kwargs
        )

        pattern = glob_translate(path + ("/" if ends_with_slash else ""))
        pattern = re.compile(pattern)

        out = {
            (
                p.rstrip("/")
                if not append_slash_to_dirname
                and info["type"] == "directory"
                and p.endswith("/")
                else p
            ): info
            for p, info in sorted(allpaths.items())
            if pattern.match(p.rstrip("/"))
        }

        if detail:
            return out
        else:
            return list(out)

    async def _isdir(self, path):
        # override, since all URLs are (also) files
        try:
            return bool(await self._ls(path))
        except (FileNotFoundError, ValueError):
            return False

    async def _pipe_file(self, path, value, mode="overwrite", **kwargs):
        """
        Write bytes to a remote file over HTTP.

        Parameters
        ----------
        path : str
            Target URL where the data should be written
        value : bytes
            Data to be written
        mode : str
            Only 'overwrite' is accepted, allowing an unconditional PUT request.
            The server determines PUT behavior, so other modes are rejected
            defensively rather than assuming append or create semantics.
        **kwargs : dict
            Additional parameters to pass to the HTTP request
        """
        if mode != "overwrite":
            raise ValueError(
                "HTTP pipe_file only accepts mode='overwrite'; "
                "PUT behavior is server-dependent, so other modes are "
                "rejected defensively"
            )
        url = self._strip_protocol(path)
        headers = kwargs.pop("headers", {})
        headers["Content-Length"] = str(len(value))

        session = await self.set_session()
        self._set_request_auth(url, kwargs)

        async with session.put(
            self.encode_url(url), data=value, headers=headers, **kwargs
        ) as r:
            r.raise_for_status()


class HTTPFile(AbstractBufferedFile):
    """
    A file-like object pointing to a remote HTTP(S) resource

    Supports only reading, with read-ahead of a predetermined block-size.

    In the case that the server does not supply the filesize, only reading of
    the complete file in one go is supported.

    Parameters
    ----------
    url: str
        Full URL of the remote resource, including the protocol
    session: aiohttp.ClientSession or None
        All calls will be made within this session, to avoid restarting
        connections where the server allows this
    block_size: int or None
        The amount of read-ahead to do, in bytes. Default is 5MB, or the value
        configured for the FileSystem creating this file
    size: None or int
        If given, this is the size of the file in bytes, and we don't attempt
        to call the server to find the value.
    kwargs: all other key-values are passed to requests calls.
    """

    def __init__(
        self,
        fs,
        url,
        session=None,
        block_size=None,
        mode="rb",
        cache_type="bytes",
        cache_options=None,
        size=None,
        loop=None,
        asynchronous=False,
        **kwargs,
    ):
        if mode != "rb":
            raise NotImplementedError("File mode not supported")
        self.asynchronous = asynchronous
        self.loop = loop
        self.url = url
        self.session = session
        self.details = {"name": url, "size": size, "type": "file"}
        if cache_type == "blockcache":
            # by default, blocks come from fs.cat_ranges, which knows nothing of
            # the version this file has been reading
            cache_options = {
                "multi_fetcher": self._fetch_ranges,
                **(cache_options or {}),
            }
        super().__init__(
            fs=fs,
            path=url,
            mode=mode,
            block_size=block_size,
            cache_type=cache_type,
            cache_options=cache_options,
            **kwargs,
        )

    def read(self, length=-1):
        """Read bytes from file

        Parameters
        ----------
        length: int or None
            Read up to this many bytes. If negative or None, read all content to end of
            file. If the server has not supplied the filesize, attempting to
            read only part of the data will raise a ValueError.
        """
        length = -1 if length is None else length
        if (
            (length < 0 and self.loc == 0)  # explicit read all
            # but not when the size is known and fits into a block anyways
            and not (self.size is not None and self.size <= self.blocksize)
        ):
            self._fetch_all()
        if self.size is None:
            if length < 0:
                self._fetch_all()
        else:
            length = min(self.size - self.loc, length)
        return super().read(length)

    async def async_fetch_all(self):
        """Read whole file in one shot, without caching

        This is only called when position is still at zero,
        and read() is called without a byte-count.
        """
        logger.debug(f"Fetch all for {self}")
        if not isinstance(self.cache, AllBytes):
            r = await self.session.get(self.fs.encode_url(self.url), **self.kwargs)
            async with r:
                r.raise_for_status()
                out = await r.read()
                self.cache = AllBytes(
                    size=len(out), fetcher=None, blocksize=None, data=out
                )
                self.size = len(out)

    _fetch_all = sync_wrapper(async_fetch_all)

    # ETag and Last-Modified of the version being read, once known
    _validators = None

    def _check_unchanged(self, headers, remember=False):
        """Raise if a response describes another version than earlier blocks

        A block counts as changed only if none of the validators known from both
        responses match, because servers behind one address may disagree on the
        ETag of the same file.
        """
        found = {
            k: headers[k].removeprefix("W/")
            for k in ("ETag", "Last-Modified")
            if headers.get(k)
        }
        if self._validators is None:
            if remember and found:
                self._validators = found
            return
        shared = self._validators.keys() & found.keys()
        if shared and all(self._validators[k] != found[k] for k in shared):
            raise OSError(
                f"{self.url} changed on the server while it was being read; "
                "open it again to read the new version"
            )

    async def _async_fetch_ranges(self, ranges):
        return await _run_coros_in_chunks(
            [self.async_fetch_range(start, end) for start, end in ranges],
            batch_size=self.fs.batch_size,
            nofiles=True,
        )

    _fetch_ranges = sync_wrapper(_async_fetch_ranges)

    async def async_fetch_range(self, start, end):
        """Download a block of data

        The expectation is that the server returns only the requested bytes,
        with HTTP code 206. If this is not the case, we first check the headers,
        and then stream the output - if the data size is bigger than we
        requested, an exception is raised.
        """
        logger.debug(f"Fetch range for {self}: {start}-{end}")
        kwargs = self.kwargs.copy()
        headers = kwargs.pop("headers", {}).copy()
        headers["Range"] = f"bytes={start}-{end - 1}"
        if not any(k.lower() == "accept-encoding" for k in headers) and not any(
            k.lower() == "accept-encoding" for k in self.session.headers
        ):
            # Match the unencoded size from _file_info unless explicitly overridden.
            headers["Accept-Encoding"] = "identity"
        logger.debug(f"{self.url} : {headers['Range']}")

        async def _once():
            r = await self.session.get(
                self.fs.encode_url(self.url), headers=headers, **kwargs
            )
            async with r:
                if r.status == 416:
                    if self.size is not None and start < self.size:
                        # CloudFront answers 416 (with an HTML error page as
                        # body) to a range inside the file when range requests
                        # follow each other too quickly; treating it as EOF
                        # would silently truncate the read, retrying with
                        # backoff gets the data. See
                        # https://github.com/fsspec/filesystem_spec/issues/1895
                        raise aiohttp.ClientPayloadError(
                            f"{headers['Range']} of {self.url} reported "
                            f"unsatisfiable, but the file has {self.size} bytes"
                        )
                    # range request outside file
                    return b""
                r.raise_for_status()

                # If the server has handled the range request, it should reply
                # with status 206 (partial content). But we'll guess that a
                # suitable Content-Range header or a Content-Length no more
                # than the requested range also mean we have got the desired
                # range.
                response_is_range = response_is_requested_range(
                    r.status, r.headers, start, end
                )

                if response_is_range or start == 0:
                    # blocks of two versions must not be joined into one file
                    self._check_unchanged(r.headers)

                if response_is_range:
                    # partial content, as expected
                    out = await r.read()
                    if self.size is not None:
                        expected = min(end, self.size) - start
                        if len(out) < expected:
                            # short body with consistent headers: a truncated
                            # block would otherwise be served from the cache
                            raise aiohttp.ClientPayloadError(
                                f"{headers['Range']} of {self.url} returned "
                                f"{len(out)} bytes, expected {expected}"
                            )
                elif start > 0:
                    raise ValueError(
                        "The HTTP server doesn't appear to support range "
                        "requests. Only reading this file from the beginning "
                        "is supported. Open with block_size=0 for a streaming "
                        "file interface."
                    )
                else:
                    # Response is not a range, but we want the start of the
                    # file, so we can read the required amount anyway.
                    cl = 0
                    out = []
                    while True:
                        chunk = await r.content.read(2**20)
                        # data size unknown, let's read until we have enough
                        if chunk:
                            out.append(chunk)
                            cl += len(chunk)
                            if cl > end - start:
                                break
                        else:
                            break
                    out = b"".join(out)[: end - start]
                # only now is this block going to be used
                self._check_unchanged(r.headers, remember=True)
                return out

        return await _with_retries(_once, self.fs, f"{self.url} ({headers['Range']})")

    _fetch_range = sync_wrapper(async_fetch_range)


magic_check = re.compile("([*[])")


def has_magic(s):
    match = magic_check.search(s)
    return match is not None


class HTTPStreamFile(AbstractBufferedFile):
    def __init__(self, fs, url, mode="rb", loop=None, session=None, **kwargs):
        self.asynchronous = kwargs.pop("asynchronous", False)
        self.url = url
        self.loop = loop
        self.session = session
        if mode != "rb":
            raise ValueError
        self.details = {"name": url, "size": None}
        super().__init__(fs=fs, path=url, mode=mode, cache_type="none", **kwargs)

        async def cor():
            r = await self.session.get(self.fs.encode_url(url), **kwargs).__aenter__()
            self.fs._raise_not_found_for_status(r, url)
            return r

        self.r = sync(self.loop, cor)
        self.loop = fs.loop
        self.leftover = b""
        self._last_read = b""

    def seek(self, loc, whence=0):
        """Allow delimiter lookahead to rewind at most one block."""
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        if whence == 1:
            loc += self.loc
        elif whence != 0:
            raise ValueError("Cannot seek streaming HTTP file")
        if loc == self.loc:
            return self.loc
        rewind = self.loc - loc
        if 0 < rewind <= len(self._last_read):
            self.leftover = self._last_read[-rewind:] + self.leftover
            self._last_read = self._last_read[:-rewind]
            self.loc = loc
            return self.loc
        raise ValueError("Cannot seek streaming HTTP file")

    async def _read(self, num=-1):
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        num = -1 if num is None else num
        if num < 0:
            out = self.leftover + await self.r.content.read(num)
            self.leftover = b""
        elif len(self.leftover) >= num:
            out, self.leftover = self.leftover[:num], self.leftover[num:]
        else:
            out = self.leftover + await self.r.content.read(num - len(self.leftover))
            self.leftover = b""
        if num:
            # Retain at most one block, even after a large bounded read.
            self._last_read = out[-self.blocksize :] if num > 0 else b""
        self.loc += len(out)
        return out

    read = sync_wrapper(_read)

    def readuntil(self, char=b"\n", blocks=None):
        # The unused delimiter lookahead must fit in the rewind buffer.
        return super().readuntil(char, min(blocks or self.blocksize, self.blocksize))

    async def _close(self):
        self.r.close()

    def close(self):
        asyncio.run_coroutine_threadsafe(self._close(), self.loop)
        self.leftover = self._last_read = b""
        super().close()


class AsyncStreamFile(AbstractAsyncStreamedFile):
    def __init__(
        self, fs, url, mode="rb", loop=None, session=None, size=None, **kwargs
    ):
        self.url = url
        self.session = session
        self.r = None
        if mode != "rb":
            raise ValueError
        self.details = {"name": url, "size": None}
        self.kwargs = kwargs
        super().__init__(fs=fs, path=url, mode=mode, cache_type="none")
        self.size = size

    def seek(self, loc, whence=0):
        if loc == 0 and whence == 1:
            return self.loc
        if loc == self.loc and whence == 0:
            return self.loc
        raise ValueError("Cannot seek streaming HTTP file")

    def seekable(self):
        return False

    async def read(self, num=-1):
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        num = -1 if num is None else num
        if self.r is None:
            r = await self.session.get(
                self.fs.encode_url(self.url), **self.kwargs
            ).__aenter__()
            self.fs._raise_not_found_for_status(r, self.url)
            self.r = r
        out = await self.r.content.read(num)
        self.loc += len(out)
        return out

    async def close(self):
        if self.r is not None:
            self.r.close()
            self.r = None
        await super().close()


async def get_range(session, url, start, end, file=None, **kwargs):
    # explicit get a range when we know it must be safe
    kwargs = kwargs.copy()
    headers = kwargs.pop("headers", {}).copy()
    headers["Range"] = f"bytes={start}-{end - 1}"
    r = await session.get(url, headers=headers, **kwargs)
    r.raise_for_status()
    async with r:
        out = await r.read()
    if file:
        with open(file, "r+b") as f:  # noqa: ASYNC230
            f.seek(start)
            f.write(out)
    else:
        return out


async def _file_info(url, session, size_policy="head", **kwargs):
    """Call HEAD on the server to get details about the file (size/checksum etc.)

    Default operation is to explicitly allow redirects and use encoding
    'identity' (no compression) to get the true size of the target.
    """
    logger.debug("Retrieve file size for %s", url)
    kwargs = kwargs.copy()
    ar = kwargs.pop("allow_redirects", True)
    head = kwargs.get("headers", {}).copy()
    head["Accept-Encoding"] = "identity"
    kwargs["headers"] = head

    info = {}
    if size_policy == "head":
        r = await session.head(url, allow_redirects=ar, **kwargs)
    elif size_policy == "get":
        r = await session.get(url, allow_redirects=ar, **kwargs)
    else:
        raise TypeError(f'size_policy must be "head" or "get", got {size_policy}')
    async with r:
        r.raise_for_status()

        # Some servers may choose to ignore Accept-Encoding and return
        # compressed content, in which case the returned size is unreliable.
        if r.headers.get("Content-Encoding", "") in ["identity", ""]:
            if "Content-Length" in r.headers:
                info["size"] = int(r.headers["Content-Length"])
            elif "Content-Range" in r.headers:
                info["size"] = int(r.headers["Content-Range"].split("/")[1])

        if "Content-Type" in r.headers:
            info["mimetype"] = r.headers["Content-Type"].partition(";")[0]

        if r.headers.get("Accept-Ranges") == "none":
            # Some servers may explicitly discourage partial content requests, but
            # the lack of "Accept-Ranges" does not always indicate they would fail
            info["partial"] = False

        info["url"] = str(r.url)

        for checksum_field in ["ETag", "Content-MD5", "Digest", "Last-Modified"]:
            if r.headers.get(checksum_field):
                info[checksum_field] = r.headers[checksum_field]

    return info


async def _file_size(url, session=None, *args, **kwargs):
    if session is None:
        session = await get_client()
    info = await _file_info(url, session=session, *args, **kwargs)
    return info.get("size")


file_size = sync_wrapper(_file_size)
