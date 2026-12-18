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


@pytest.mark.parametrize("enter_nested", ["context", "manual", "direct"])
def test_rejected_nested_start_preserves_outer_writes(
    transaction_fs, tmp_path, enter_nested
):
    fs, committed = transaction_fs
    before, after = (tmp_path / name for name in ("before", "after"))

    with fs.transaction:
        write(fs, before, b"before")
        with pytest.raises(RuntimeError, match="already active"):
            if enter_nested == "context":
                with fs.transaction:
                    pytest.fail("entered a nested transaction")
            elif enter_nested == "manual":
                fs.start_transaction()
            else:
                fs.transaction.start()
        write(fs, after, b"after")
        assert not committed.exists(str(before))
        assert not committed.exists(str(after))

    assert committed.cat_file(str(before)) == b"before"
    assert committed.cat_file(str(after)) == b"after"


def test_uncaught_nested_start_discards_outer_writes(transaction_fs, tmp_path):
    fs, committed = transaction_fs
    path = str(tmp_path / "file")

    with pytest.raises(RuntimeError, match="already active"), fs.transaction:
        write(fs, path, b"discarded")
        with fs.transaction:
            pytest.fail("entered a nested transaction")

    assert not committed.exists(path)
    with fs.transaction:
        write(fs, path, b"retry")
    assert committed.cat_file(path) == b"retry"


def test_context_cannot_interrupt_manual_transaction(transaction_fs, tmp_path):
    fs, committed = transaction_fs
    path = str(tmp_path / "file")
    fs.start_transaction()
    write(fs, path, b"manual")

    with pytest.raises(RuntimeError, match="already active"):
        with fs.transaction:
            pytest.fail("entered a nested transaction")

    assert not committed.exists(path)
    fs.end_transaction()
    assert committed.cat_file(path) == b"manual"
