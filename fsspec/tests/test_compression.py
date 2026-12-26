import io
import pathlib
import sys

import pytest

import fsspec.core
from fsspec.compression import compr, register_compression
from fsspec.utils import compressions, infer_compression


def test_infer_custom_compression():
    """Inferred compression gets values from fsspec.compression.compr."""
    assert infer_compression("fn.zip") == "zip"
    assert infer_compression("fn.gz") == "gzip"
    assert infer_compression("fn.unknown") is None
    assert infer_compression("fn.test_custom") is None
    assert infer_compression("fn.tst") is None

    register_compression("test_custom", lambda f, **kwargs: f, "tst")

    try:
        assert infer_compression("fn.zip") == "zip"
        assert infer_compression("fn.gz") == "gzip"
        assert infer_compression("fn.unknown") is None
        assert infer_compression("fn.test_custom") is None
        assert infer_compression("fn.tst") == "test_custom"

        # Duplicate registration in name or extension raises a value error.
        with pytest.raises(ValueError):
            register_compression("test_custom", lambda f, **kwargs: f, "tst")

        with pytest.raises(ValueError):
            register_compression("test_conflicting", lambda f, **kwargs: f, "tst")
        assert "test_conflicting" not in compr

        # ...but can be forced.
        register_compression(
            "test_conflicting", lambda f, **kwargs: f, "tst", force=True
        )
        assert infer_compression("fn.zip") == "zip"
        assert infer_compression("fn.gz") == "gzip"
        assert infer_compression("fn.unknown") is None
        assert infer_compression("fn.test_custom") is None
        assert infer_compression("fn.tst") == "test_conflicting"

    finally:
        del compr["test_custom"]
        del compr["test_conflicting"]
        del compressions["tst"]


def test_infer_uppercase_compression():
    assert infer_compression("fn.ZIP") == "zip"
    assert infer_compression("fn.GZ") == "gzip"
    assert infer_compression("fn.UNKNOWN") is None
    assert infer_compression("fn.TEST_UPPERCASE") is None
    assert infer_compression("fn.TEST") is None


def test_lzma_compression_name():
    pytest.importorskip("lzma")
    assert infer_compression("fn.xz") == "xz"
    assert infer_compression("fn.lzma") == "lzma"


def test_lz4_compression(tmpdir):
    """Infer lz4 compression for .lz4 files if lz4 is available."""
    tmp_path = pathlib.Path(str(tmpdir))

    lz4 = pytest.importorskip("lz4")

    tmp_path.mkdir(exist_ok=True)

    tdat = "foobar" * 100

    with fsspec.core.open(
        str(tmp_path / "out.lz4"), mode="wt", compression="infer"
    ) as outfile:
        outfile.write(tdat)

    compressed = (tmp_path / "out.lz4").open("rb").read()
    assert lz4.frame.decompress(compressed).decode() == tdat

    with fsspec.core.open(
        str(tmp_path / "out.lz4"), mode="rt", compression="infer"
    ) as infile:
        assert infile.read() == tdat

    with fsspec.core.open(
        str(tmp_path / "out.lz4"), mode="rt", compression="lz4"
    ) as infile:
        assert infile.read() == tdat


@pytest.mark.parametrize("extension", ["zst", "zstd"])
def test_zstd_compression(tmpdir, extension):
    """Infer zstd compression for both extensions if a backend is available."""
    tmp_path = pathlib.Path(str(tmpdir))

    try:
        if sys.version_info >= (3, 14):
            from compression import zstd
        else:
            from backports import zstd
    except ImportError:
        zstd = pytest.importorskip("zstandard")

    tmp_path.mkdir(exist_ok=True)

    tdat = "foobar" * 100

    assert infer_compression(f"out.{extension}") == "zstd"

    with fsspec.core.open(
        str(tmp_path / f"out.{extension}"), mode="wt", compression="infer"
    ) as outfile:
        outfile.write(tdat)

    compressed = (tmp_path / f"out.{extension}").open("rb").read()
    assert zstd.ZstdDecompressor().decompress(compressed, len(tdat)).decode() == tdat

    with fsspec.core.open(
        str(tmp_path / f"out.{extension}"), mode="rt", compression="infer"
    ) as infile:
        assert infile.read() == tdat

    with fsspec.core.open(
        str(tmp_path / f"out.{extension}"), mode="rt", compression="zstd"
    ) as infile:
        assert infile.read() == tdat

    # fails in https://github.com/fsspec/filesystem_spec/issues/725
    infile = fsspec.core.open(
        str(tmp_path / f"out.{extension}"), mode="rb", compression="infer"
    ).open()

    infile.close()


def test_snappy_compression(tmpdir):
    """No registered compression for snappy, but can be specified."""
    tmp_path = pathlib.Path(str(tmpdir))

    snappy = pytest.importorskip("snappy")

    tmp_path.mkdir(exist_ok=True)

    tdat = "foobar" * 100

    # Snappy isn't inferred.
    with fsspec.core.open(
        str(tmp_path / "out.snappy"), mode="wt", compression="infer"
    ) as outfile:
        outfile.write(tdat)
    assert (tmp_path / "out.snappy").open("rb").read().decode() == tdat

    # but can be specified.
    with fsspec.core.open(
        str(tmp_path / "out.snappy"), mode="wt", compression="snappy"
    ) as outfile:
        outfile.write(tdat)

    compressed = (tmp_path / "out.snappy").open("rb").read()
    assert snappy.StreamDecompressor().decompress(compressed).decode() == tdat

    with fsspec.core.open(
        str(tmp_path / "out.snappy"), mode="rb", compression="infer"
    ) as infile:
        assert infile.read() == compressed

    with fsspec.core.open(
        str(tmp_path / "out.snappy"), mode="rt", compression="snappy"
    ) as infile:
        assert infile.read() == tdat


def test_snappy_read_more_than_a_gigabyte():
    """The size of the contents is only known at the end of the stream"""
    snappy = pytest.importorskip("snappy")
    codec = snappy.StreamCompressor()
    first, other = codec.compress(bytes(2**16)), codec.compress(bytes(2**16))
    n_chunks = 2**14 + 1  # 1 GiB, and one more chunk

    total = 0
    with compr["snappy"](io.BytesIO(first + other * (n_chunks - 1)), "rb") as f:
        while data := f.read(2**24):
            total += len(data)
        assert f.tell() == total
    assert total == n_chunks * 2**16


@pytest.mark.parametrize("block_size", [16, None])
def test_snappy_read_lines(block_size):
    snappy = pytest.importorskip("snappy")
    lines = [b"%d\n" % i * (i % 5 + 1) for i in range(100)]
    lines = b"".join(lines).splitlines(keepends=True) + [b"no newline"]
    codec = snappy.StreamCompressor()
    # chunks do not end where the lines end
    contents = b"".join(lines)
    compressed = b"".join(
        codec.compress(contents[i : i + 7]) for i in range(0, len(contents), 7)
    )

    def snappy_file():
        return compr["snappy"](io.BytesIO(compressed), "rb", block_size=block_size)

    with snappy_file() as f:
        assert list(f) == lines
        assert f.readline() == b""
    with snappy_file() as f:
        assert f.readline() == lines[0]
        assert f.tell() == len(lines[0])
        assert f.read(3) == contents[2:5]
        assert f.readuntil(b"7\n7") == contents[5 : contents.index(b"7\n7") + 3]
        assert f.read() == contents[contents.index(b"7\n7") + 3 :]
    with pytest.raises(ValueError, match="closed"):
        f.readline()
    with pytest.raises(ValueError, match="not in read mode"):
        compr["snappy"](io.BytesIO(), "wb").readline()
