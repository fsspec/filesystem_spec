import pytest

from fsspec import filesystem


@pytest.fixture(params=["file", "memory", "simplecache"])
def transaction_fs(request, tmp_path):
    fs = filesystem(
        request.param,
        skip_instance_cache=True,
        **(
            {"target_protocol": "file", "cache_storage": str(tmp_path / "cache")}
            if request.param == "simplecache"
            else {}
        ),
    )
    committed = fs.fs if request.param == "simplecache" else fs
    yield fs, committed
    if request.param == "memory" and fs.exists(str(tmp_path)):
        fs.rm(str(tmp_path), recursive=True)


def write(fs, path, data):
    with fs.open(str(path), "wb") as f:
        f.write(data)


def test_nested_contexts_commit_at_outer_exit(transaction_fs, tmp_path):
    fs, committed = transaction_fs
    before, inner, after = (tmp_path / name for name in ("before", "inner", "after"))

    with fs.transaction as outer:
        write(fs, before, b"before")
        with fs.transaction as nested:
            assert nested is outer
            write(fs, inner, b"inner")
        write(fs, after, b"after")
        assert not any(committed.exists(str(path)) for path in (before, inner, after))

    for path in (before, inner, after):
        assert committed.cat_file(str(path)) == path.name.encode()


@pytest.mark.parametrize("catch_inner_error", [True, False])
def test_nested_exception_discards_all_writes(
    transaction_fs, tmp_path, catch_inner_error
):
    fs, committed = transaction_fs
    before, inner, after = (tmp_path / name for name in ("before", "inner", "after"))
    write(fs, before, b"original")

    def stage_writes():
        with fs.transaction:
            write(fs, before, b"replacement")
            try:
                with fs.transaction:
                    write(fs, inner, b"inner")
                    raise ValueError("nested write failed")
            except ValueError:
                if not catch_inner_error:
                    raise
                write(fs, after, b"after")

    if catch_inner_error:
        with pytest.raises(RuntimeError, match="rolled back.*nested transaction"):
            stage_writes()
    else:
        with pytest.raises(ValueError, match="nested write failed"):
            stage_writes()

    assert committed.cat_file(str(before)) == b"original"
    assert not committed.exists(str(inner))
    assert not committed.exists(str(after))
    with fs.transaction:
        write(fs, after, b"retry")
    assert committed.cat_file(str(after)) == b"retry"


def test_outer_exception_discards_successful_inner_writes(transaction_fs, tmp_path):
    fs, committed = transaction_fs
    inner = str(tmp_path / "inner")
    with pytest.raises(ValueError, match="outer write failed"), fs.transaction:
        with fs.transaction:
            write(fs, inner, b"inner")
        raise ValueError("outer write failed")
    assert not committed.exists(inner)


def test_manual_method_cannot_interrupt_context(transaction_fs, tmp_path):
    fs, committed = transaction_fs
    path = str(tmp_path / "file")
    with fs.transaction:
        write(fs, path, b"outer")
        with pytest.raises(RuntimeError, match="already active"):
            fs.start_transaction()
        with pytest.raises(RuntimeError, match="inside its context"):
            fs.end_transaction()
        assert not committed.exists(path)
    assert committed.cat_file(path) == b"outer"


def test_context_cannot_interrupt_manual_transaction(transaction_fs, tmp_path):
    fs, committed = transaction_fs
    path = str(tmp_path / "file")
    fs.start_transaction()
    write(fs, path, b"manual")
    with pytest.raises(RuntimeError, match="manually started"), fs.transaction:
        pytest.fail("nested context entered a manually started transaction")
    assert not committed.exists(path)
    fs.end_transaction()
    assert committed.cat_file(path) == b"manual"
