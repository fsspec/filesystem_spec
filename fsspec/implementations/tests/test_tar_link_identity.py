import tarfile
from io import BytesIO

import pytest

from fsspec.implementations.tar import TarFileSystem


@pytest.mark.parametrize("compression", ["", "gz", "bz2", "xz"])
@pytest.mark.parametrize("link_count", [0, 1, 2, 3])
def test_repeated_hard_link_names(tmp_path, compression, link_count):
    path = tmp_path / ("links.tar" + ("." + compression if compression else ""))
    payload = b"original payload"
    with tarfile.open(path, "w:" + compression) as archive:
        member = tarfile.TarInfo("dir/same")
        member.size = len(payload)
        archive.addfile(member, BytesIO(payload))
        for name in ["dir/same"] * link_count + ["alias"]:
            member = tarfile.TarInfo(name)
            member.type = tarfile.LNKTYPE
            member.linkname = "dir/same"
            archive.addfile(member)

    # Hard links resolve against earlier members, even with the same name.
    with tarfile.open(path) as archive:
        expected = {
            name: archive.extractfile(name).read() for name in ["dir/same", "alias"]
        }
    assert expected == {"dir/same": payload, "alias": payload}

    fs = TarFileSystem(str(path))
    try:
        for name, content in expected.items():
            assert fs.size(name) == len(content)
            assert fs.info(name)["size"] == len(content)
            assert fs.cat_file(name) == content
            assert fs.cat_file(name, start=-3) == content[-3:]
            assert fs.cat_file(name, start=1, end=-1) == content[1:-1]
            assert fs.read_block(name, 1, 3) == content[1:4]
    finally:
        fs.close()


@pytest.mark.parametrize("links", [[("a", "a")], [("a", "b"), ("b", "a")]])
def test_symbolic_link_cycles_keep_zero_size(tmp_path, links):
    path = tmp_path / "cycle.tar"
    with tarfile.open(path, "w") as archive:
        for name, target in links:
            member = tarfile.TarInfo(name)
            member.type = tarfile.SYMTYPE
            member.linkname = target
            archive.addfile(member)
    fs = TarFileSystem(str(path))
    try:
        for name, _ in links:
            assert fs.size(name) == 0
    finally:
        fs.close()
