import base64
import json
import os
import sys
from io import BytesIO

import pytest

import fsspec
import fsspec.implementations.reference
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.reference import (
    LazyReferenceMapper,
    ReferenceFileSystem,
    ReferenceNotReachable,
)
from fsspec.tests.conftest import data, reset_files, server, win  # noqa: F401


def test_simple(server):
    # The dictionary in refs may be dumped with a different separator
    # depending on whether json or ujson is imported
    from fsspec.implementations.reference import json as json_impl

    refs = {
        "a": b"data",
        "b": (server.realfile, 0, 5),
        "c": (server.realfile, 1, 5),
        "d": b"base64:aGVsbG8=",
        "e": {"key": "value"},
    }
    h = fsspec.filesystem("http")
    fs = fsspec.filesystem("reference", fo=refs, fs=h)

    assert fs.cat("a") == b"data"
    assert fs.cat("b") == data[:5]
    assert fs.cat("c") == data[1 : 1 + 5]
    assert fs.cat("d") == b"hello"
    assert fs.cat("e") == json_impl.dumps(refs["e"]).encode("utf-8")
    with fs.open("d", "rt") as f:
        assert f.read(2) == "he"


def test_open(m):
    from fsspec.implementations.reference import json as json_impl

    m.pipe("/data/0", data)
    refs = {
        "a": b"data",
        "b": ["memory://data/0"],
        "c": ("memory://data/0", 0, 5),
        "d": ("memory://data/0", 1, 5),
        "e": b"base64:aGVsbG8=",
        "f": {"key": "value"},
    }
    fs = fsspec.filesystem("reference", fo=refs, fs=m)

    with fs.open("a", "rb") as f:
        assert f.read() == b"data"

    with fs.open("b", "rb") as f:
        assert f.read() == data

    with fs.open("c", "rb") as f:
        assert f.read() == data[:5]
        assert not f.read()

    with fs.open("d", "rb") as f:
        assert f.read() == data[1:6]
        assert not f.read()

    with fs.open("e", "rb") as f:
        assert f.read() == b"hello"

    with fs.open("f", "rb") as f:
        assert f.read() == json_impl.dumps(refs["f"]).encode("utf-8")

    # check partial reads
    with fs.open("c", "rb") as f:
        assert f.read(2) == data[:2]
        f.seek(2, os.SEEK_CUR)
        assert f.read() == data[4:5]

    with fs.open("d", "rb") as f:
        assert f.read(2) == data[1:3]
        f.seek(1, os.SEEK_CUR)
        assert f.read() == data[4:6]


def test_simple_ver1(server):
    # The dictionary in refs may be dumped with a different separator
    # depending on whether json or ujson is imported
    from fsspec.implementations.reference import json as json_impl

    in_data = {
        "version": 1,
        "refs": {
            "a": b"data",
            "b": (server.realfile, 0, 5),
            "c": (server.realfile, 1, 5),
            "d": b"base64:aGVsbG8=",
            "e": {"key": "value"},
        },
    }
    h = fsspec.filesystem("http")
    fs = fsspec.filesystem("reference", fo=in_data, fs=h)

    assert fs.cat("a") == b"data"
    assert fs.cat("b") == data[:5]
    assert fs.cat("c") == data[1 : 1 + 5]
    assert fs.cat("d") == b"hello"
    assert fs.cat("e") == json_impl.dumps(in_data["refs"]["e"]).encode("utf-8")
    with fs.open("d", "rt") as f:
        assert f.read(2) == "he"


def test_target_options(m):
    m.pipe("data/0", b"hello")
    refs = {"a": ["memory://data/0"]}
    fn = "memory://refs.json.gz"
    with fsspec.open(fn, "wt", compression="gzip") as f:
        json.dump(refs, f)

    fs = fsspec.filesystem("reference", fo=fn, target_options={"compression": "gzip"})
    assert fs.cat("a") == b"hello"


def test_ls(server):
    refs = {"a": b"data", "b": (server.realfile, 0, 5), "c/d": (server.realfile, 1, 6)}
    h = fsspec.filesystem("http")
    fs = fsspec.filesystem("reference", fo=refs, fs=h)

    assert fs.ls("", detail=False) == ["a", "b", "c"]
    assert {"name": "c", "type": "directory", "size": 0} in fs.ls("", detail=True)
    assert fs.find("") == ["a", "b", "c/d"]
    assert fs.find("", withdirs=True) == ["a", "b", "c", "c/d"]
    assert fs.find("c", detail=True) == {
        "c/d": {"name": "c/d", "size": 6, "type": "file"}
    }


def test_nested_dirs_ls():
    # issue #1430
    refs = {"a": "A", "B/C/b": "B", "B/C/d": "d", "B/_": "_"}
    fs = fsspec.filesystem("reference", fo=refs)
    assert len(fs.ls("")) == 2
    assert {e["name"] for e in fs.ls("")} == {"a", "B"}
    assert len(fs.ls("B")) == 2
    assert {e["name"] for e in fs.ls("B")} == {"B/C", "B/_"}


def test_info(server):
    refs = {
        "a": b"data",
        "b": (server.realfile, 0, 5),
        "c/d": (server.realfile, 1, 6),
        "e": (server.realfile,),
    }
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    fs = fsspec.filesystem("reference", fo=refs, fs=h)
    assert fs.size("a") == 4
    assert fs.size("b") == 5
    assert fs.size("c/d") == 6
    assert fs.info("e")["size"] == len(data)


def test_size_of_whole_file_reference(m):
    m.pipe("/data/0", data)
    refs = {"a": ["memory://data/0"], "b": ("memory://data/0",), "c": b"data"}
    fs = fsspec.filesystem("reference", fo=refs, fs=m)
    assert fs.size("a") == len(data)
    assert fs.size("b") == len(data)
    assert fs.sizes(["a", "c"]) == [len(data), 4]
    assert fs.du("") == 2 * len(data) + 4


def test_size_of_inline_data_is_the_decoded_length():
    # an inline reference is stored in an encoded form ("base64:" or text),
    # so its size is the length cat() returns, not the length of the encoding
    binary = b"\x00\xff not utf-8 decodable"
    refs = {
        "a": "base64:" + base64.b64encode(binary).decode(),
        "b": b"base64:" + base64.b64encode(binary),
        "c": binary,
        "d": "héllo",
    }
    fs = fsspec.filesystem("reference", fo=refs)
    assert fs.cat("a") == binary
    assert fs.size("a") == len(binary)
    assert fs.sizes(["a", "b", "c"]) == 3 * [len(binary)]
    assert fs.size("d") == len("héllo".encode())
    assert {e["name"]: e["size"] for e in fs.ls("", detail=True)} == {
        "a": len(binary),
        "b": len(binary),
        "c": len(binary),
        "d": len("héllo".encode()),
    }
    assert fs.du("") == 3 * len(binary) + len("héllo".encode())


def test_mutable(server, m):
    refs = {
        "a": b"data",
        "b": (server.realfile, 0, 5),
        "c/d": (server.realfile, 1, 6),
        "e": (server.realfile,),
    }
    h = fsspec.filesystem("http", headers={"give_length": "true", "head_ok": "true"})
    fs = fsspec.filesystem("reference", fo=refs, fs=h)
    fs.rm("a")
    assert not fs.exists("a")

    bin_data = b"bin data"
    fs.pipe("aa", bin_data)
    assert fs.cat("aa") == bin_data

    fs.save_json("memory://refs.json")
    assert m.exists("refs.json")

    fs = fsspec.filesystem("reference", fo="memory://refs.json", remote_protocol="http")
    assert not fs.exists("a")
    assert fs.cat("aa") == bin_data


def test_put_get(tmpdir):
    d1 = f"{tmpdir}/d1"
    os.mkdir(d1)
    with open(f"{d1}/a", "wb") as f:
        f.write(b"1")
    with open(f"{d1}/b", "wb") as f:
        f.write(b"2")
    d2 = f"{tmpdir}/d2"

    fs = fsspec.filesystem("reference", fo={}, remote_protocol="file")
    fs.put(d1, "out", recursive=True)

    fs.get("out", d2, recursive=True)
    assert open(f"{d2}/a", "rb").read() == b"1"
    assert open(f"{d2}/b", "rb").read() == b"2"


def test_put_get_single(tmpdir):
    d1 = f"{tmpdir}/f1"
    d2 = f"{tmpdir}/f2"
    with open(d1, "wb") as f:
        f.write(b"1")

    # skip instance cache since this is the same kwargs as previous test
    fs = fsspec.filesystem(
        "reference", fo={}, remote_protocol="file", skip_instance_cache=True
    )
    fs.put_file(d1, "out")

    fs.get_file("out", d2)
    assert open(d2, "rb").read() == b"1"
    fs.pipe({"hi": b"data"})
    assert fs.cat("hi") == b"data"


@pytest.mark.asyncio
async def test_async_get_file_filelike(tmp_path):
    fs = ReferenceFileSystem({"a": b"data"}, asynchronous=True)
    with BytesIO() as destination:
        await fs._get_file("a", destination)
        assert not destination.closed
        assert destination.getvalue() == b"data"

    path = tmp_path / "downloaded"
    await fs._get_file("a", str(path))
    assert path.read_bytes() == b"data"


def test_defaults(server):
    refs = {"a": b"data", "b": (None, 0, 5)}
    fs = fsspec.filesystem(
        "reference",
        fo=refs,
        target_protocol="http",
        target=server.realfile,
        remote_protocol="http",
    )

    assert fs.cat("a") == b"data"
    assert fs.cat("b") == data[:5]


jdata = """{
    "metadata": {
        ".zattrs": {
            "Conventions": "UGRID-0.9.0"
        },
        ".zgroup": {
            "zarr_format": 2
        },
        "adcirc_mesh/.zarray": {
            "chunks": [
                1
            ],
            "dtype": "<i4",
            "shape": [
                1
            ],
            "zarr_format": 2
        },
        "adcirc_mesh/.zattrs": {
            "_ARRAY_DIMENSIONS": [
                "mesh"
            ],
            "cf_role": "mesh_topology"
        },
        "adcirc_mesh/.zchunkstore": {
            "adcirc_mesh/0": {
                "offset": 8928,
                "size": 4
            },
            "source": {
                "array_name": "/adcirc_mesh",
                "uri": "https://url"
            }
        }
    },
    "zarr_consolidated_format": 1
}
"""


def test_spec1_expand():
    pytest.importorskip("jinja2")
    from fsspec.implementations.reference import json as json_impl

    in_data = {
        "version": 1,
        "templates": {"u": "server.domain/path", "f": "{{c}}"},
        "gen": [
            {
                "key": "gen_key{{i}}",
                "url": "http://{{u}}_{{i}}",
                "offset": "{{(i + 1) * 1000}}",
                "length": "1000",
                "dimensions": {"i": {"stop": 5}},
            },
            {
                "key": "gen_key{{i}}",
                "url": "http://{{u}}_{{i}}",
                "dimensions": {"i": {"start": 5, "stop": 7}},
            },
        ],
        "refs": {
            "key0": "data",
            "key1": ["http://target_url", 10000, 100],
            "key2": ["http://{{u}}", 10000, 100],
            "key3": ["http://{{f(c='text')}}", 10000, 100],
            "key4": ["http://target_url"],
            "key5": {"key": "value"},
        },
    }
    fs = fsspec.filesystem(
        "reference", fo=in_data, target_protocol="http", simple_templates=False
    )
    assert fs.references == {
        "key0": "data",
        "key1": ["http://target_url", 10000, 100],
        "key2": ["http://server.domain/path", 10000, 100],
        "key3": ["http://text", 10000, 100],
        "key4": ["http://target_url"],
        "key5": json_impl.dumps(in_data["refs"]["key5"]),
        "gen_key0": ["http://server.domain/path_0", 1000, 1000],
        "gen_key1": ["http://server.domain/path_1", 2000, 1000],
        "gen_key2": ["http://server.domain/path_2", 3000, 1000],
        "gen_key3": ["http://server.domain/path_3", 4000, 1000],
        "gen_key4": ["http://server.domain/path_4", 5000, 1000],
        "gen_key5": ["http://server.domain/path_5"],
        "gen_key6": ["http://server.domain/path_6"],
    }


def test_spec1_expand_simple():
    pytest.importorskip("jinja2")
    from fsspec.implementations.reference import json as json_impl

    in_data = {
        "version": 1,
        "templates": {"u": "server.domain/path"},
        "refs": {
            "key0": "base64:ZGF0YQ==",
            "key2": ["http://{{u}}", 10000, 100],
            "key4": ["http://target_url"],
            "key5": {"key": "value"},
        },
    }
    fs = fsspec.filesystem("reference", fo=in_data, target_protocol="http")
    assert fs.references["key2"] == ["http://server.domain/path", 10000, 100]
    fs = fsspec.filesystem(
        "reference",
        fo=in_data,
        target_protocol="http",
        template_overrides={"u": "not.org/p"},
    )
    assert fs.references["key2"] == ["http://not.org/p", 10000, 100]
    assert fs.cat("key0") == b"data"
    assert fs.cat("key5") == json_impl.dumps(in_data["refs"]["key5"]).encode("utf-8")


def test_spec1_gen_variants():
    pytest.importorskip("jinja2")
    with pytest.raises(ValueError):
        missing_length_spec = {
            "version": 1,
            "templates": {"u": "server.domain/path"},
            "gen": [
                {
                    "key": "gen_key{{i}}",
                    "url": "http://{{u}}_{{i}}",
                    "offset": "{{(i + 1) * 1000}}",
                    "dimensions": {"i": {"stop": 2}},
                },
            ],
        }
        fsspec.filesystem(
            "reference",
            fo=missing_length_spec,
            simple_templates=False,
            target_protocol="http",
        )

    with pytest.raises(ValueError):
        missing_offset_spec = {
            "version": 1,
            "templates": {"u": "server.domain/path"},
            "gen": [
                {
                    "key": "gen_key{{i}}",
                    "url": "http://{{u}}_{{i}}",
                    "length": "1000",
                    "dimensions": {"i": {"stop": 2}},
                },
            ],
        }
        fsspec.filesystem(
            "reference",
            simple_templates=False,
            fo=missing_offset_spec,
            target_protocol="http",
        )

    url_only_gen_spec = {
        "version": 1,
        "templates": {"u": "server.domain/path"},
        "gen": [
            {
                "key": "gen_key{{i}}",
                "url": "http://{{u}}_{{i}}",
                "dimensions": {"i": {"stop": 2}},
            },
        ],
    }

    fs = fsspec.filesystem(
        "reference",
        simple_templates=False,
        fo=url_only_gen_spec,
        target_protocol="http",
    )
    assert fs.references == {
        "gen_key0": ["http://server.domain/path_0"],
        "gen_key1": ["http://server.domain/path_1"],
    }


def test_empty():
    pytest.importorskip("jinja2")
    fs = fsspec.filesystem("reference", fo={"version": 1}, target_protocol="http")
    assert fs.references == {}


def test_get_sync(tmpdir):
    localfs = LocalFileSystem()

    real = tmpdir / "file"
    real.write_binary(b"0123456789")

    refs = {"a": b"data", "b": (str(real), 0, 5), "c/d": (str(real), 1, 6)}
    fs = fsspec.filesystem("reference", fo=refs, fs=localfs)

    fs.get("a", str(tmpdir / "a"))
    assert (tmpdir / "a").read_binary() == b"data"
    fs.get("b", str(tmpdir / "b"))
    assert (tmpdir / "b").read_binary() == b"01234"
    fs.get("c/d", str(tmpdir / "d"))
    assert (tmpdir / "d").read_binary() == b"123456"
    fs.get("c", str(tmpdir / "c"), recursive=True)
    assert (tmpdir / "c").isdir()
    assert (tmpdir / "c" / "d").read_binary() == b"123456"


@pytest.mark.parametrize(
    ("maxdepth", "expected"),
    [
        (1, {"shallow.txt": b"shallow"}),
        (2, {"shallow.txt": b"shallow", "deep/file.txt": b"deep"}),
        (
            None,
            {
                "shallow.txt": b"shallow",
                "deep/file.txt": b"deep",
                "deep/nested/file.txt": b"nested",
            },
        ),
    ],
)
def test_get_respects_maxdepth(tmp_path, maxdepth, expected):
    refs = {
        "dir/shallow.txt": b"shallow",
        "dir/deep/file.txt": b"deep",
        "dir/deep/nested/file.txt": b"nested",
    }
    fs = ReferenceFileSystem(fo=refs, skip_instance_cache=True)
    dest = tmp_path / "dest"

    fs.get("dir", str(dest), recursive=True, maxdepth=maxdepth)

    actual = {
        path.relative_to(dest).as_posix(): path.read_bytes()
        for path in dest.rglob("*")
        if path.is_file()
    }
    assert actual == expected


def test_get_maxdepth_skips_deeper_remote_references(tmp_path):
    refs = {
        "dir/shallow.txt": b"shallow",
        "dir/deep/file.txt": ("memory://maxdepth-regression-missing", 0, 4),
    }
    fs = ReferenceFileSystem(fo=refs, skip_instance_cache=True)
    dest = tmp_path / "dest"

    fs.get("dir", str(dest), recursive=True, maxdepth=1)

    assert (dest / "shallow.txt").read_bytes() == b"shallow"
    assert not (dest / "deep" / "file.txt").exists()


@pytest.mark.parametrize("maxdepth", [0, -1])
def test_get_rejects_invalid_maxdepth(tmp_path, maxdepth):
    fs = ReferenceFileSystem(
        fo={"dir/shallow.txt": b"shallow"}, skip_instance_cache=True
    )

    with pytest.raises(ValueError, match="maxdepth must be at least 1"):
        fs.get("dir", str(tmp_path / "dest"), recursive=True, maxdepth=maxdepth)


def test_get_does_not_write_above_destination(tmp_path):
    # Reference keys come from the spec, so a key holding ".." must not
    # place the copy above the destination the caller asked for.
    dest = tmp_path / "dest"
    dest.mkdir()
    outside = tmp_path / "escaped.txt"
    outside.write_bytes(b"ORIGINAL")

    refs = {
        "version": 1,
        "refs": {
            "dataset/../escaped.txt": b"ATTACKER",
            "dataset/normal.txt": b"ok",
        },
    }
    fs = fsspec.filesystem("reference", fo=refs, skip_instance_cache=True)
    with pytest.raises(ValueError, match="outside the destination"):
        fs.get("dataset", str(dest) + "/", recursive=True)

    assert outside.read_bytes() == b"ORIGINAL"
    assert not (dest / "normal.txt").exists()


def test_get_keeps_dotdot_inside_destination(tmp_path):
    # ".." that resolves within the destination stays a legitimate name.
    dest = tmp_path / "dest"
    dest.mkdir()
    refs = {
        "plain.txt": b"ok",
        "a/b/../inner.txt": b"inner",
    }
    fs = fsspec.filesystem("reference", fo=refs, skip_instance_cache=True)
    fs.get("", str(dest) + "/", recursive=True)

    assert (dest / "plain.txt").read_bytes() == b"ok"
    assert (dest / "a" / "inner.txt").read_bytes() == b"inner"


def test_get_file_url_destination_containment(tmp_path, monkeypatch):
    dest = tmp_path / "dest"
    dest.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"original")

    seen = []
    orig_check_contained = fsspec.implementations.reference.check_contained

    def recording_check_contained(root, paths):
        seen.append((root, list(paths)))
        return orig_check_contained(root, paths)

    monkeypatch.setattr(
        fsspec.implementations.reference, "check_contained", recording_check_contained
    )

    ok_fs = fsspec.filesystem(
        "reference",
        fo={"version": 1, "refs": {"dataset/normal.txt": b"ok"}},
        skip_instance_cache=True,
    )
    ok_fs.get("dataset", f"file://{dest}/", recursive=True)
    assert len(seen) == 1
    root_arg, path_args = seen[0]
    assert not root_arg.startswith("file://")
    assert all(not p.startswith("file://") for p in path_args)
    assert (dest / "normal.txt").read_bytes() == b"ok"

    path_dest = tmp_path / "path_dest"
    ok_fs.get("dataset", path_dest, recursive=True)
    assert (path_dest / "normal.txt").read_bytes() == b"ok"

    bad_dest = tmp_path / "bad_dest"
    bad_dest.mkdir()
    refs = {
        "version": 1,
        "refs": {
            "dataset/../outside.txt": b"data",
            "dataset/normal.txt": b"ok",
        },
    }
    fs = fsspec.filesystem("reference", fo=refs, skip_instance_cache=True)
    with pytest.raises(ValueError, match="outside the destination"):
        fs.get("dataset", f"file://{bad_dest}/", recursive=True)

    assert outside.read_bytes() == b"original"
    assert not (bad_dest / "normal.txt").exists()


def test_get_rejects_intermediate_escape_glob(tmp_path):
    dest = tmp_path / "outer" / "dest"
    dest.mkdir(parents=True)

    refs = {
        "version": 1,
        "refs": {
            "dataset/a/../../sibling/../dest/ok.txt": b"data",
            "dataset/plain.txt": b"ok",
        },
    }
    fs = fsspec.filesystem("reference", fo=refs, skip_instance_cache=True)
    with pytest.raises(ValueError, match="outside the destination"):
        fs.get("dataset/**/*.txt", f"file://{dest}/")

    assert not (dest.parent / "sibling").exists()
    assert not (dest / "plain.txt").exists()


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Win32 collapses '..' before resolving links",
)
def test_get_file_url_resolves_symlinks_in_containment(tmp_path):
    dest = tmp_path / "outer" / "dest"
    deep = dest / "a" / "b" / "c"
    deep.mkdir(parents=True)
    link = deep / "link"
    try:
        link.symlink_to(dest, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"symlinks unavailable: {exc}")

    refs = {
        "version": 1,
        "refs": {
            "dataset/a/b/c/link/../../outside.txt": b"data",
            "dataset/ok.txt": b"ok",
        },
    }
    fs = fsspec.filesystem("reference", fo=refs, skip_instance_cache=True)
    with pytest.raises(ValueError, match="outside the destination"):
        fs.get("dataset", f"file://{dest}/", recursive=True)

    assert not (tmp_path / "outside.txt").exists()
    assert not (dest / "ok.txt").exists()

    bouncing_refs = {
        "version": 1,
        "refs": {
            "dataset/a/b/c/link/../sibling/../dest/ok.txt": b"data",
            "dataset/ok.txt": b"ok",
        },
    }
    bouncing_fs = fsspec.filesystem(
        "reference", fo=bouncing_refs, skip_instance_cache=True
    )
    with pytest.raises(ValueError, match="outside the destination"):
        bouncing_fs.get("dataset/**/*.txt", f"file://{dest}/")

    assert not (dest.parent / "sibling").exists()
    assert not (dest / "ok.txt").exists()


def test_multi_fs_provided(m, tmpdir):
    localfs = LocalFileSystem()

    real = tmpdir / "file"
    real.write_binary(b"0123456789")

    m.pipe("afile", b"hello")

    # local URLs are file:// by default
    refs = {
        "a": b"data",
        "b": (f"file://{real}", 0, 5),
        "c/d": (f"file://{real}", 1, 6),
        "c/e": ["memory://afile"],
    }

    fs = fsspec.filesystem("reference", fo=refs, fs={"file": localfs, "memory": m})
    assert fs.cat("c/e") == b"hello"
    assert fs.cat(["c/e", "a", "b"]) == {
        "a": b"data",
        "b": b"01234",
        "c/e": b"hello",
    }


def test_multi_fs_created(m, tmpdir):
    real = tmpdir / "file"
    real.write_binary(b"0123456789")

    m.pipe("afile", b"hello")

    # local URLs are file:// by default
    refs = {
        "a": b"data",
        "b": (f"file://{real}", 0, 5),
        "c/d": (f"file://{real}", 1, 6),
        "c/e": ["memory://afile"],
    }

    fs = fsspec.filesystem("reference", fo=refs, fs={"file": {}, "memory": {}})
    assert fs.cat("c/e") == b"hello"
    assert fs.cat(["c/e", "a", "b"]) == {
        "a": b"data",
        "b": b"01234",
        "c/e": b"hello",
    }


def test_missing_nonasync(m):
    zarr = pytest.importorskip("zarr")
    zarray = {
        "chunks": [1],
        "compressor": None,
        "dtype": "<f8",
        "fill_value": "NaN",
        "filters": [],
        "order": "C",
        "shape": [10],
        "zarr_format": 2,
    }
    refs = {".zarray": json.dumps(zarray)}

    a = zarr.open_array(
        "reference://", storage_options={"fo": refs, "remote_protocol": "memory"}
    )
    assert str(a[0]) == "nan"


def test_fss_has_defaults(m):
    fs = fsspec.filesystem("reference", fo={})
    assert None in fs.fss

    fs = fsspec.filesystem("reference", fo={}, remote_protocol="memory")
    assert fs.fss[None].protocol == "memory"
    assert fs.fss["memory"].protocol == "memory"

    fs = fsspec.filesystem("reference", fs=m, fo={})
    # Default behavior here wraps synchronous filesystems to enable the async API
    assert fs.fss[None].sync_fs is m

    fs = fsspec.filesystem("reference", fs={"memory": m}, fo={})
    assert fs.fss["memory"] is m
    assert fs.fss[None].protocol == ("file", "local")

    fs = fsspec.filesystem("reference", fs={None: m}, fo={})
    assert fs.fss[None] is m

    fs = fsspec.filesystem("reference", fo={"key": ["memory://a"]})
    assert fs.fss[None] == fs.fss["memory"]

    fs = fsspec.filesystem("reference", fo={"key": ["memory://a"], "blah": ["path"]})
    assert fs.fss[None] == fs.fss["memory"]


def test_merging(m):
    m.pipe("/a", b"test data")
    other = b"other test data"
    m.pipe("/b", other)
    fs = fsspec.filesystem(
        "reference",
        fo={
            "a": ["memory://a", 1, 1],
            "b": ["memory://a", 2, 1],
            "c": ["memory://b"],
            "d": ["memory://b", 4, 6],
        },
    )
    out = fs.cat(["a", "b", "c", "d"])
    assert out == {"a": b"e", "b": b"s", "c": other, "d": other[4:10]}


def test_cat_file_ranges(m):
    other = b"other test data"
    m.pipe("/b", other)

    fs = fsspec.filesystem(
        "reference",
        fo={
            "c": ["memory://b"],
            "d": ["memory://b", 4, 6],
        },
    )
    assert fs.cat_file("c") == other
    assert fs.cat_file("c", start=1) == other[1:]
    assert fs.cat_file("c", start=-5) == other[-5:]
    assert fs.cat_file("c", 1, -5) == other[1:-5]

    assert fs.cat_file("d") == other[4:10]
    assert fs.cat_file("d", start=1) == other[4:10][1:]
    assert fs.cat_file("d", start=-5) == other[4:10][-5:]
    assert fs.cat_file("d", 1, -3) == other[4:10][1:-3]

    # Offsets beyond either end of the part stay inside it, as with slicing.
    assert fs.cat_file("d", start=2, end=100) == other[4:10][2:100]
    assert fs.cat_file("d", start=-100) == other[4:10][-100:]
    assert fs.cat_file("d", start=100) == other[4:10][100:]
    assert fs.cat_file("d", end=-100) == other[4:10][:-100]


@pytest.mark.parametrize("offset", [None, 2])
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.asyncio
async def test_cat_file_forwards_options(m, mocker, offset, asynchronous):
    content = b"0123456789"
    m.pipe_file("target", content)
    url = "memory://target"
    reference = [url] if offset is None else [url, offset, 5]
    fs = ReferenceFileSystem(
        {"ref": reference}, fs=m, asynchronous=asynchronous, skip_instance_cache=True
    )
    method = "_cat_file" if asynchronous else "cat_file"
    spy = mocker.spy(fs.fss["memory"], method)
    options = {"headers": {"X-Test": "read-options"}}

    if asynchronous:
        result = await fs._cat_file("ref", start=1, end=3, **options)
    else:
        result = fs.cat_file("ref", start=1, end=3, **options)

    start = (offset or 0) + 1
    assert result == content[start : start + 2]
    spy.assert_called_once_with(url, start=start, end=start + 2, **options)


def test_cat_file_http_headers(server):
    http = fsspec.filesystem("http", skip_instance_cache=True)
    fs = ReferenceFileSystem({"ref": [server.realfile]}, fs=http)
    try:
        result = fs.cat_file("ref", headers={"give_path": "true"})
        assert json.loads(result) == {"path": "/index/realfile"}
    finally:
        http.close_session(http.loop, http._session)


@pytest.mark.asyncio
async def test_async_cat_file_ranges():
    fsspec.get_filesystem_class("http").clear_instance_cache()
    fss = fsspec.filesystem("https", asynchronous=True)
    session = await fss.set_session()

    fs = fsspec.filesystem(
        "reference",
        fo={
            "version": 1,
            "refs": {
                "reference_time/0": [
                    "https://noaa-nwm-retro-v2-0-pds.s3.amazonaws.com/full_physics/2017/201704010000.CHRTOUT_DOMAIN1.comp",
                    39783,
                    12,
                ],
            },
        },
        fs={"https": fss},
        remote_protocol="https",
        asynchronous=True,
    )

    assert (
        await fs._cat_file("reference_time/0") == b"x^K0\xa9d\x04\x00\x03\x13\x01\x0f"
    )
    await session.close()


@pytest.mark.parametrize(
    "fo",
    [
        {
            "c": ["memory://b"],
            "d": ["memory://unknown", 4, 6],
        },
        {
            "c": ["memory://b"],
            "d": ["//unknown", 4, 6],
        },
    ],
    ids=["memory protocol", "mixed protocols: memory and unspecified"],
)
def test_cat_missing(m, fo):
    other = b"other test data"
    m.pipe("/b", other)
    fs = fsspec.filesystem(
        "reference",
        fo=fo,
    )
    with pytest.raises(FileNotFoundError):
        fs.cat("notafile")

    with pytest.raises(FileNotFoundError):
        fs.cat(["notone", "nottwo"])

    mapper = fs.get_mapper("")

    with pytest.raises(KeyError):
        mapper["notakey"]

    with pytest.raises(KeyError):
        mapper.getitems(["notone", "nottwo"])

    with pytest.raises(ReferenceNotReachable) as ex:
        fs.cat("d")
    assert ex.value.__cause__
    out = fs.cat("d", on_error="return")
    assert isinstance(out, ReferenceNotReachable)

    with pytest.raises(ReferenceNotReachable) as e:
        mapper["d"]
    assert '"d"' in str(e.value)
    assert "//unknown" in str(e.value)

    with pytest.raises(ReferenceNotReachable):
        mapper.getitems(["c", "d"])

    out = mapper.getitems(["c", "d"], on_error="return")
    assert isinstance(out["d"], ReferenceNotReachable)

    out = fs.cat(["notone", "c", "d"], on_error="return")
    assert isinstance(out["notone"], FileNotFoundError)
    assert out["c"] == other
    assert isinstance(out["d"], ReferenceNotReachable)

    out = mapper.getitems(["c", "d"], on_error="omit")
    assert list(out) == ["c"]


@pytest.mark.parametrize(
    "reference", [["memory://missing"], ["memory://missing", 1, 3]]
)
@pytest.mark.parametrize("path", ["missing", ["missing"]])
def test_cat_omit_unreachable(m, reference, path):
    fs = fsspec.filesystem("reference", fo={"missing": reference})

    assert fs.cat(path, on_error="omit") == {}


def test_cat_omit_unreachable_mixed(m):
    m.pipe("data", b"0123456789")
    fs = fsspec.filesystem(
        "reference",
        fo={
            "inline": b"inline data",
            "whole": ["memory://data"],
            "range": ["memory://data", 1, 3],
            "missing_whole": ["memory://missing"],
            "missing_range": ["memory://missing", 1, 3],
        },
    )

    assert fs.cat([*fs.references, "unknown"], on_error="omit") == {
        "inline": b"inline data",
        "whole": b"0123456789",
        "range": b"123",
    }


def test_df_single(m):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("fastparquet")
    data = b"data0data1data2"
    m.pipe({"data": data})
    df = pd.DataFrame(
        {
            "path": [None, "memory://data", "memory://data"],
            "offset": [0, 0, 4],
            "size": [0, 0, 4],
            "raw": [b"raw", None, None],
        }
    )
    df.to_parquet("memory://stuff/refs.0.parq")
    m.pipe(
        ".zmetadata",
        b"""{
    "metadata": {
        ".zgroup": {
            "zarr_format": 2
        },
        "stuff/.zarray": {
            "chunks": [1],
            "compressor": null,
            "dtype": "i8",
            "filters": null,
            "shape": [3],
            "zarr_format": 2
        }
    },
    "zarr_consolidated_format": 1,
    "record_size": 10
    }
    """,
    )
    fs = ReferenceFileSystem(fo="memory:///", remote_protocol="memory")
    allfiles = fs.find("")
    assert ".zmetadata" in allfiles
    assert ".zgroup" in allfiles
    assert "stuff/2" in allfiles

    assert fs.cat("stuff/0") == b"raw"
    assert fs.cat("stuff/1") == data
    assert fs.cat("stuff/2") == data[4:8]


def test_df_multi(m):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("fastparquet")
    data = b"data0data1data2"
    m.pipe({"data": data})
    df0 = pd.DataFrame(
        {
            "path": [None, "memory://data", "memory://data"],
            "offset": [0, 0, 4],
            "size": [0, 0, 4],
            "raw": [b"raw1", None, None],
        }
    )
    df0.to_parquet("memory://stuff/refs.0.parq")
    df1 = pd.DataFrame(
        {
            "path": [None, "memory://data", "memory://data"],
            "offset": [0, 0, 2],
            "size": [0, 0, 2],
            "raw": [b"raw2", None, None],
        }
    )
    df1.to_parquet("memory://stuff/refs.1.parq")
    m.pipe(
        ".zmetadata",
        b"""{
    "metadata": {
        ".zgroup": {
            "zarr_format": 2
        },
        "stuff/.zarray": {
            "chunks": [1],
            "compressor": null,
            "dtype": "i8",
            "filters": null,
            "shape": [6],
            "zarr_format": 2
        }
    },
    "zarr_consolidated_format": 1,
    "record_size": 3
    }
    """,
    )
    fs = ReferenceFileSystem(
        fo="memory:///", remote_protocol="memory", skip_instance_cache=True
    )
    allfiles = fs.find("")
    assert ".zmetadata" in allfiles
    assert ".zgroup" in allfiles
    assert "stuff/2" in allfiles
    assert "stuff/4" in allfiles

    assert fs.cat("stuff/0") == b"raw1"
    assert fs.cat("stuff/1") == data
    assert fs.cat("stuff/2") == data[4:8]
    assert fs.cat("stuff/3") == b"raw2"
    assert fs.cat("stuff/4") == data
    assert fs.cat("stuff/5") == data[2:4]


def test_mapping_getitems(m):
    m.pipe({"a": b"A", "b": b"B"})

    refs = {
        "a": ["a"],
        "b": ["b"],
    }
    h = fsspec.filesystem("memory")
    fs = fsspec.filesystem("reference", fo=refs, fs=h)
    mapping = fs.get_mapper("")
    assert mapping.getitems(["b", "a"]) == {"a": b"A", "b": b"B"}


def test_cached(m, tmpdir):
    fn = f"{tmpdir}/ref.json"

    m.pipe({"a": b"A", "b": b"B"})
    m.pipe("ref.json", b"""{"a": ["a"], "b": ["b"]}""")

    fs = fsspec.filesystem(
        "reference",
        fo="simplecache::memory://ref.json",
        fs=m,
        target_options={"cache_storage": str(tmpdir), "same_names": True},
    )
    assert fs.cat("a") == b"A"
    assert os.path.exists(fn)

    # truncate original file to show we are loading from the cached version
    m.pipe("ref.json", b"")
    fs = fsspec.filesystem(
        "reference",
        fo="simplecache::memory://ref.json",
        fs=m,
        target_options={"cache_storage": str(tmpdir), "same_names": True},
        skip_instance_cache=True,
    )
    assert fs.cat("a") == b"A"


@pytest.fixture()
def lazy_refs(m):
    zarr = pytest.importorskip("zarr")
    skip_zarr_2()
    l = LazyReferenceMapper.create("memory://refs.parquet", fs=m)
    g = zarr.open(
        "reference://",
        storage_options={"fo": "memory://refs.parquet", "remote_options": "memory"},
        zarr_format=2,
        mode="w",
    )
    g.create_array(name="data", shape=(100,), chunks=(10,), dtype="int64")
    g.store.fs.references.flush()
    return l


def test_append_parquet(lazy_refs, m):
    pytest.importorskip("kerchunk")
    with pytest.raises(KeyError):
        lazy_refs["data/0"]
    lazy_refs["data/0"] = b"data"
    assert lazy_refs["data/0"] == b"data"
    lazy_refs.flush()

    lazy2 = LazyReferenceMapper("memory://refs.parquet", fs=m)
    assert lazy2["data/0"] == b"data"
    with pytest.raises(KeyError):
        lazy_refs["data/1"]
    lazy2["data/1"] = b"Bdata"
    assert lazy2["data/1"] == b"Bdata"
    lazy2.flush()

    lazy2 = LazyReferenceMapper("memory://refs.parquet", fs=m)
    assert lazy2["data/0"] == b"data"
    assert lazy2["data/1"] == b"Bdata"
    lazy2["data/1"] = b"Adata"
    del lazy2["data/0"]
    assert lazy2["data/1"] == b"Adata"
    assert "data/0" not in lazy2
    lazy2.flush()

    lazy2 = LazyReferenceMapper("memory://refs.parquet", fs=m)
    with pytest.raises(KeyError):
        lazy2["data/0"]
    assert lazy2["data/1"] == b"Adata"


def skip_zarr_2():
    import zarr
    from packaging.version import parse

    if parse(zarr.__version__) < parse("3.0"):
        pytest.skip("Zarr 3 required")


@pytest.mark.parametrize("engine", ["fastparquet", "pyarrow"])
def test_deep_parq(m, engine):
    pytest.importorskip("kerchunk")
    zarr = pytest.importorskip("zarr")
    skip_zarr_2()
    kw = {"zarr_format": 2}

    lz = fsspec.implementations.reference.LazyReferenceMapper.create(
        "memory://out.parq",
        fs=m,
        engine=engine,
    )
    g = zarr.open_group(
        "reference://",
        mode="w",
        storage_options={"fo": "memory://out.parq", "remote_protocol": "memory"},
        **kw,
    )

    g2 = g.create_group("instant")
    arr = g2.create_array(name="one", shape=(3,), dtype="int64")
    arr[:] = [1, 2, 3]
    g.store.fs.references.flush()
    lz.flush()

    lz = fsspec.implementations.reference.LazyReferenceMapper(
        "memory://out.parq", fs=m, engine=engine
    )
    g = zarr.open_group(
        "reference://",
        storage_options={"fo": "memory://out.parq", "remote_protocol": "memory"},
        **kw,
    )
    assert g["instant"]["one"][:].tolist() == [1, 2, 3]
    assert sorted(_["name"] for _ in lz.ls("")) == [
        ".zattrs",
        ".zgroup",
        ".zmetadata",
        "instant",
    ]
    assert sorted(_["name"] for _ in lz.ls("instant")) == [
        "instant/.zattrs",
        "instant/.zgroup",
        "instant/one",
    ]

    assert sorted(_["name"] for _ in lz.ls("instant/one")) == [
        "instant/one/.zarray",
        "instant/one/.zattrs",
        "instant/one/0",
    ]


def _sparse_parquet_refs(m, engine):
    """An array of 8 chunks, of which 0, 2 and 3 have a reference"""
    lz = LazyReferenceMapper.create(
        "memory://sparse.parq", fs=m, record_size=4, engine=engine
    )
    zarray = {
        "zarr_format": 2,
        "shape": [16],
        "chunks": [2],
        "dtype": "<i4",
        "compressor": None,
        "filters": None,
        "fill_value": -1,
        "order": "C",
    }
    for group in ["", "group/", "group/empty/"]:
        lz[f"{group}.zgroup"] = b'{"zarr_format": 2}'
    lz["group/x/.zarray"] = json.dumps(zarray).encode()
    lz["group/x/0"] = b"\x00\x00\x00\x00\x01\x00\x00\x00"
    lz["group/x/2"] = ["memory://data", 0, 8]
    lz["group/x/3"] = ["memory://data"]
    return lz


@pytest.mark.parametrize("engine", ["fastparquet", "pyarrow"])
def test_parquet_missing_chunks(m, engine):
    pytest.importorskip("kerchunk")
    pytest.importorskip(engine)
    _sparse_parquet_refs(m, engine).flush()
    lz = LazyReferenceMapper("memory://sparse.parq", fs=m, engine=engine)

    # chunk 1 is a null in the first partition, there is no second partition
    for chunk in ["group/x/1", "group/x/4"]:
        assert chunk not in lz
        with pytest.raises(KeyError):
            lz[chunk]


def test_parquet_missing_chunks_zarr(m):
    pytest.importorskip("kerchunk")
    zarr = pytest.importorskip("zarr")
    skip_zarr_2()
    pytest.importorskip("fastparquet")
    _sparse_parquet_refs(m, "fastparquet").flush()
    m.pipe("/data", b"\x02\x00\x00\x00\x03\x00\x00\x00")
    g = zarr.open_group(
        "reference://",
        storage_options={"fo": "memory://sparse.parq", "remote_protocol": "memory"},
        zarr_format=2,
        mode="r",
    )
    expected = [0, 1, -1, -1, 2, 3, 2, 3] + [-1] * 8
    assert g["group/x"][:].tolist() == expected


@pytest.mark.parametrize("engine", ["fastparquet", "pyarrow"])
@pytest.mark.parametrize("saved", [True, False])
def test_parquet_ls(m, engine, saved):
    pytest.importorskip("kerchunk")
    pytest.importorskip(engine)
    lz = _sparse_parquet_refs(m, engine)
    if saved:
        lz.flush()
        lz = LazyReferenceMapper("memory://sparse.parq", fs=m, engine=engine)

    expected = {
        "": [".zgroup", ".zmetadata", "group"],
        "group": ["group/.zgroup", "group/empty", "group/x"],
        "group/empty": ["group/empty/.zgroup"],
        "group/x": ["group/x/.zarray", "group/x/0", "group/x/2", "group/x/3"],
    }
    for path, names in expected.items():
        assert lz.ls(path, detail=False) == names
        assert [info["name"] for info in lz.ls(path)] == names
    # the size of a whole file is not known here
    assert [info["size"] for info in lz.ls("group/x")][1:] == [8, 8, None]
    with pytest.raises(KeyError):
        lz.ls("group/unknown")

    # changes which are not saved yet are listed too
    del lz["group/x/0"]
    lz["group/x/5"] = b"base64:AAECAw=="
    infos = lz.ls("group/x")
    assert [info["name"] for info in infos][1:] == [
        "group/x/2",
        "group/x/3",
        "group/x/5",
    ]
    assert infos[-1]["size"] == 4


def test_parquet_get_recursive(m, tmpdir):
    pytest.importorskip("kerchunk")
    _sparse_parquet_refs(m, "pyarrow").flush()
    m.pipe("/data", b"01234567")
    lz = LazyReferenceMapper("memory://sparse.parq", fs=m, engine="pyarrow")
    fs = fsspec.filesystem("reference", fo=lz, remote_protocol="memory")
    out = str(tmpdir / "out")
    fs.get("group", out, recursive=True)
    found = {name.removeprefix(out) for name in LocalFileSystem().find(out)}
    assert found == {
        "/.zgroup",
        "/empty/.zgroup",
        "/x/.zarray",
        "/x/0",
        "/x/2",
        "/x/3",
    }


def test_parquet_no_data(m):
    zarr = pytest.importorskip("zarr")
    skip_zarr_2()
    fsspec.implementations.reference.LazyReferenceMapper.create(
        "memory://out.parq", fs=m
    )
    g = zarr.open_group(
        "reference://",
        storage_options={
            "fo": "memory://out.parq",
            "fs": m,
            "remote_protocol": "memory",
        },
        zarr_format=2,
        mode="w",
    )
    arr = g.create_array(
        name="one",
        dtype="int32",
        shape=(10,),
        chunks=(5,),
        compressor=None,
        fill_value=1,
    )
    g.store.fs.references.flush()

    assert (arr[:] == 1).all()


def test_parquet_no_references(m):
    zarr = pytest.importorskip("zarr")
    skip_zarr_2()
    lz = fsspec.implementations.reference.LazyReferenceMapper.create(
        "memory://out.parq", fs=m
    )

    g = zarr.open_group(
        "reference://",
        storage_options={
            "fo": "memory://out.parq",
            "fs": m,
            "remote_protocol": "memory",
        },
        zarr_format=2,
        mode="w",
    )
    arr = g.create_array(
        name="one",
        dtype="int32",
        shape=(),
        chunks=(),
        compressor=None,
        fill_value=1,
    )
    lz.flush()

    assert arr[...].tolist() == 1  #  scalar, equal to fill value


def test_no_default_jinja_execution():
    pytest.importorskip("jinja2")
    manifest = {
        "version": 1,
        "templates": {},
        "refs": {},
        "gen": [
            {"key": "{{ 1 / 0 }}", "url": "file:///dev/null", "dimensions": {"i": [0]}}
        ],
    }

    # no error - not evaluated
    fsspec.filesystem("reference", fo=manifest)

    with pytest.raises(ZeroDivisionError):
        fsspec.filesystem("reference", fo=manifest, simple_templates=False)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("path", ["", "data", "data/a", "missing"])
def test_find_details_multiple_parents(warm, path):
    fs = ReferenceFileSystem(
        {
            "root": b"root",
            "data/b": ["memory://remote", 3, 7],
            "data/a": b"base64:YWJj",
            "data/nested/c": b"c",
            "other/d": ["memory://whole"],
        }
    )
    if warm:
        fs.ls("")
    expected = {
        "root": {"name": "root", "type": "file", "size": 4},
        "data/b": {"name": "data/b", "type": "file", "size": 7},
        "data/a": {"name": "data/a", "type": "file", "size": 3},
        "data/nested/c": {"name": "data/nested/c", "type": "file", "size": 1},
        "other/d": {"name": "other/d", "type": "file", "size": None},
    }
    expected = {key: expected[key] for key in sorted(expected) if key.startswith(path)}
    result = fs.find(path, detail=True)
    assert result == expected
    assert list(result) == list(expected)
    assert fs.find(path) == list(expected)


def test_find_details_uses_cached_records_and_rebuilds(m):
    fs = ReferenceFileSystem({"data/a": b"a", "other/b": b"b"}, fs=m)
    entry = fs.ls("data")[0]
    entry["custom_metadata"] = "cached"
    assert fs.find("data", detail=True)["data/a"] is entry
    fs.pipe_file("data/c", b"ccc")
    fs.dircache.clear()
    assert fs.find("data", detail=True) == {
        "data/a": {"name": "data/a", "type": "file", "size": 1},
        "data/c": {"name": "data/c", "type": "file", "size": 3},
    }
    fs.rm_file("data/a")
    fs.dircache.clear()
    assert list(fs.find("data", detail=True)) == ["data/c"]


def test_find_details_scans_each_selected_parent_once():
    count = 2048
    fs = ReferenceFileSystem({f"data/{i:04}": b"x" for i in range(count)})
    fs.ls("")
    visited = 0

    class CountedListing(list):
        def __iter__(self):
            nonlocal visited
            for entry in super().__iter__():
                visited += 1
                yield entry

    fs.dircache["data"] = CountedListing(fs.dircache["data"])
    result = fs.find("data", detail=True)
    assert len(result) == count
    assert all(info["size"] == 1 and info["type"] == "file" for info in result.values())
    assert visited <= 2 * count


def test_find_details_does_not_scan_unrelated_parent():
    fs = ReferenceFileSystem({"data/a": b"a", "other/b": b"b"})
    fs.ls("")

    class UnrelatedListing(list):
        def __iter__(self):
            raise AssertionError("unrelated directory scanned")

    fs.dircache["other"] = UnrelatedListing(fs.dircache["other"])
    assert fs.find("data", detail=True) == {
        "data/a": {"name": "data/a", "type": "file", "size": 1}
    }


@pytest.mark.parametrize("warm", [False, True])
def test_find_details_trailing_slash_reference(warm):
    fs = ReferenceFileSystem({"a/b": b"a", "d/": b"d"})
    if warm:
        fs.ls("")
    assert fs.find("", detail=True) == {
        "a/b": {"name": "a/b", "type": "file", "size": 1},
        "d/": {"name": "d/", "type": "file", "size": 1},
    }


def test_find_details_stale_parent_preserves_missing_file_error():
    fs = ReferenceFileSystem({"data/a": b"a"})
    fs.ls("")
    fs.pipe_file("data/b", b"b")
    with pytest.raises(FileNotFoundError, match="data/b"):
        fs.find("", detail=True)
