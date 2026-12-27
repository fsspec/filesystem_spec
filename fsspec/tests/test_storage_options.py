import inspect
from dataclasses import fields
from typing import get_type_hints

import pytest

import fsspec
from fsspec.registry import known_implementations

# Include the two implementations without a protocol in the default registry.
implementations = {
    entry["class"]
    for entry in known_implementations.values()
    if entry["class"].startswith("fsspec.")
} | {
    "fsspec.implementations.arrow.ArrowFSWrapper",
    "fsspec.implementations.http_sync.HTTPFileSystem",
}


@pytest.mark.parametrize("implementation", sorted(implementations))
def test_options_match_constructor(implementation):
    module, _, name = implementation.rpartition(".")
    cls = getattr(pytest.importorskip(module), name)
    model = cls.storage_options_type
    options = {p.name: p.default for p in inspect.signature(model).parameters.values()}
    assert get_type_hints(model).keys() == options.keys()

    # These two wrappers accept their parent's options via **kwargs.
    constructors = [cls]
    if name in {"InternetArchiveFileSystem", "SimpleCacheFileSystem"}:
        constructors.append(cls.__base__)
    expected = {}
    for constructor in constructors:
        for param in inspect.signature(constructor.__init__).parameters.values():
            if param.name != "self" and param.kind in (
                param.POSITIONAL_OR_KEYWORD,
                param.KEYWORD_ONLY,
            ):
                expected[param.name] = param.default
    if name == "SimpleCacheFileSystem":
        for key in ("expiry_time", "cache_check", "check_files"):
            del expected[key]  # always disabled
    if name in {"SMBFileSystem", "SFTPFileSystem"}:
        expected["temppath"] = "" if name == "SMBFileSystem" else "/tmp"
    assert options == expected


def test_storage_options_type():
    from fsspec.implementations.local import LocalFileSystemOptions

    assert fsspec.AbstractFileSystem.storage_options_type is None
    cls = fsspec.get_filesystem_class("file")
    assert cls.storage_options_type is LocalFileSystemOptions
    assert (
        fsspec.get_filesystem_class("local").storage_options_type
        is LocalFileSystemOptions
    )
    assert [f.name for f in fields(cls.storage_options_type)] == ["auto_mkdir"]
    assert cls.storage_options_type().auto_mkdir is False
    with pytest.raises(TypeError):
        cls.storage_options_type(auto_mkdr=True)


def test_required_and_sensitive_options():
    model = fsspec.get_filesystem_class("ftp").storage_options_type
    with pytest.raises(TypeError):
        model()
    options = model(host="example.org", password="private")
    assert options.port == 21
    assert "private" not in repr(options)


def test_cache_options_belong_to_wrapper(tmp_path):
    cls = fsspec.get_filesystem_class("simplecache")
    fs = cls(target_protocol="memory", cache_storage=str(tmp_path))
    assert fs.storage_options_type is cls.storage_options_type
    assert cls.storage_options_type is not fs.fs.storage_options_type


def test_generated_async_wrapper_options():
    from fsspec.implementations.asyn_wrapper import AsyncFileSystemWrapper

    local = fsspec.get_filesystem_class("file")
    wrapper = AsyncFileSystemWrapper.wrap_class(local)
    assert wrapper.storage_options_type is local.storage_options_type
    fs = wrapper(auto_mkdir=True)
    assert fs.sync_fs.auto_mkdir
    assert not hasattr(fs, "_storage_options_type")
