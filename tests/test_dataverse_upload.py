import csv
import hashlib
import importlib.util
import io
import json
import tarfile
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "dataverse_upload.py"
spec = importlib.util.spec_from_file_location("dataverse_upload", SCRIPT)
dv = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dv)

FIELDS = ["ccn", "state", "mrf_url", "s3_key", "status", "bytes", "gz_bytes", "sha256",
          "http_status", "content_type", "finished_at", "error"]


def manifest(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=FIELDS, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    out.seek(0)
    return out


def row(ccn, state, size, status="uploaded", key=None):
    return {"ccn": ccn, "state": state, "status": status, "gz_bytes": str(size),
            "s3_key": key if key is not None else f"mrf/{state}/{ccn}/{size}.csv.gz",
            "mrf_url": f"https://example.org/{ccn}.csv", "bytes": "999", "sha256": "abc"}


def names(tars):
    return [t["name"] for t in tars]


# ---- planning ----

@pytest.mark.parametrize("sizes", [[0], [1], [511, 512, 513], [100_000, 7]])
def test_tar_size_matches_a_real_tar(sizes):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for n, size in enumerate(sizes):
            info = tarfile.TarInfo(f"MA/220001/file{n}.csv.gz")
            info.size = size
            tar.addfile(info, io.BytesIO(b"x" * size))

    assert dv.tar_size(sizes) == len(buffer.getvalue())


def test_manifest_lists_each_file_once_and_keeps_failed_rows():
    rows = list(dv.read_manifest(manifest([
        row("220001", "MA", 100),
        row("220001", "MA", 100),                    # same key listed twice
        row("220002", "MA", 200, status="copied"),
        row("220004", "MA", 0, status="failed", key=""),
    ])).values())

    assert sorted(r["ccn"] for r in rows) == ["220001", "220002", "220004"]
    assert sorted(r["ccn"] for r in rows if dv.is_ready(r)) == ["220001", "220002"]


def test_later_manifests_win(tmp_path):
    first, second = tmp_path / "a.csv", tmp_path / "b.csv"
    first.write_text(manifest([row("220001", "MA", 0, status="failed", key="")]).getvalue())
    second.write_text(manifest([row("220001", "MA", 0, status="failed", key=""),
                                row("390001", "PA", 50)]).getvalue())

    rows = dv.load_manifests([str(first), str(second)])
    assert sorted(r["state"] for r in rows) == ["MA", "PA"]


def test_small_state_is_one_tar():
    tars = dv.plan_tars([row("220001", "MA", 100), row("220001", "MA", 50),
                         row("220002", "MA", 200)])

    assert names(tars) == ["MA.tar"]
    assert len(tars[0]["members"]) == 3


def test_parts_never_exceed_the_cap():
    tars = dv.plan_tars([row(f"0500{n:02d}", "CA", 700_000_000) for n in range(8)])

    assert names(tars) == ["CA-1.tar", "CA-2.tar", "CA-3.tar"]     # 3 + 3 + 2 files
    assert all(t["bytes"] <= dv.PART_LIMIT - dv.PART_ROOM for t in tars)


def test_hospitals_stay_whole_when_they_fit():
    limit = dv.tar_size([60_000]) + dv.PART_ROOM
    rows = [row("050001", "CA", 30_000), row("050001", "CA", 20_000, key="mrf/CA/050001/b.gz"),
            row("050002", "CA", 30_000), row("050003", "CA", 10_000)]
    tars = dv.plan_tars(rows, limit=limit)

    assert names(tars) == ["CA-1.tar", "CA-2.tar"]
    assert {m["row"]["ccn"] for m in tars[0]["members"]} == {"050001"}


def test_a_hospital_bigger_than_a_part_is_spread_out():
    limit = dv.tar_size([500_000]) + dv.PART_ROOM
    rows = [row("050001", "CA", 400_000, key=f"mrf/CA/050001/{n}.gz") for n in range(3)]
    tars = dv.plan_tars(rows, limit=limit)

    assert names(tars) == ["CA-1.tar", "CA-2.tar", "CA-3.tar"]
    assert all(len(t["members"]) == 1 for t in tars)


def test_a_file_bigger_than_a_part_is_split_into_pieces():
    limit = 3 * dv.TAR_RECORD * 10 + dv.PART_ROOM
    tars = dv.plan_tars([row("050001", "CA", 1_000_000)], limit=limit)
    members = [m for t in tars for m in t["members"]]

    assert len(tars) > 1
    assert members[0]["name"] == "CA/050001/1000000.csv.gz.part001"
    assert members[-1]["piece"] == f"{len(members)}/{len(members)}"
    assert sum(m["size"] for m in members) == 1_000_000
    assert [m["start"] for m in members] == sorted(m["start"] for m in members)
    assert all(t["bytes"] <= limit for t in tars)


def test_dry_run_prints_the_plan(tmp_path, capsys, monkeypatch):
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([row("220001", "MA", 100), row("050001", "CA", 200),
                              row("220002", "MA", 0, status="failed", key="")]).getvalue())
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path),
                                     "--dry-run", "--state", "ma"])
    dv.main()

    out = capsys.readouterr().out
    assert "MA.tar" in out and "CA" not in out
    assert "1 tar files" in out
    assert "1 manifest rows have no file in S3" in out


def test_manifest_needs_dry_run_or_run(tmp_path, monkeypatch):
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([row("220001", "MA", 100)]).getvalue())
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path)])

    with pytest.raises(SystemExit, match="--dry-run"):
        dv.main()


# ---- building tars (fake S3) ----

class FakeS3:
    def __init__(self, objects):
        self.objects = objects

    def download_fileobj(self, bucket, key, fileobj):
        fileobj.write(self.objects[key])

    def get_object(self, Bucket, Key, Range=None):
        data = self.objects[Key]
        if Range:
            start, end = map(int, Range.split("=")[1].split("-"))
            data = data[start:end + 1]
        return {"Body": io.BytesIO(data)}


def snapshot(*hospitals):
    objects, rows = {}, []
    for ccn, state, data in hospitals:
        r = row(ccn, state, len(data), key=f"mrf/{state}/{ccn}/prices.csv.gz")
        objects[r["s3_key"]] = data
        rows.append(r)
    return FakeS3(objects), rows


def test_build_tar_holds_each_file_and_a_part_manifest(tmp_path):
    s3, rows = snapshot(("220001", "MA", b"aaa"), ("220002", "MA", b"bbbb"))
    tars = dv.plan_tars(rows)
    path = tmp_path / "MA.tar"
    size, md5, sha, records = dv.build_tar(s3, "bucket", tars[0], path)

    assert size == path.stat().st_size and md5 == dv.md5_of(path)
    assert sha == dv.sha256_of(path)
    with tarfile.open(path) as tar:
        assert tar.getnames() == ["MA/220001/prices.csv.gz", "MA/220002/prices.csv.gz",
                                  "MA/MA.manifest.csv"]
        assert tar.extractfile("MA/220002/prices.csv.gz").read() == b"bbbb"
        listing = list(csv.DictReader(io.StringIO(
            tar.extractfile("MA/MA.manifest.csv").read().decode())))
    assert [r["ccn"] for r in listing] == ["220001", "220002"]
    assert records[1]["member_sha256"] == hashlib.sha256(b"bbbb").hexdigest()


def test_tars_are_deterministic(tmp_path):
    s3, rows = snapshot(("220001", "MA", b"aaa"), ("220002", "MA", b"bbbb"))
    tars = dv.plan_tars(rows)
    first = dv.build_tar(s3, "bucket", tars[0], tmp_path / "a.tar", mtime=1_700_000_000)
    second = dv.build_tar(s3, "bucket", tars[0], tmp_path / "b.tar", mtime=1_700_000_000)

    assert first[1] == second[1]
    with tarfile.open(tmp_path / "a.tar") as tar:
        member = tar.getmembers()[0]
    assert (member.uid, member.gid, member.uname, member.gname, member.mode,
            member.mtime) == (0, 0, "", "", 0o644, 1_700_000_000)


def test_split_pieces_join_back_with_cat(tmp_path):
    data = bytes(range(256)) * 400                  # 102,400 bytes
    s3, rows = snapshot(("050001", "CA", data))
    limit = 3 * dv.TAR_RECORD * 3 + dv.PART_ROOM
    tars = dv.plan_tars(rows, limit=limit)
    whole = {}
    joined = b""
    for n, plan in enumerate(tars):
        dv.build_tar(s3, "bucket", plan, tmp_path / f"{n}.tar", whole_sha=whole)
        with tarfile.open(tmp_path / f"{n}.tar") as tar:
            for m in tar.getmembers():
                if ".part" in m.name:
                    joined += tar.extractfile(m).read()

    assert joined == data
    assert whole["mrf/CA/050001/prices.csv.gz"].hexdigest() == hashlib.sha256(data).hexdigest()


class ParallelS3(FakeS3):
    """Writes the last chunk first, like boto3's threaded download_fileobj."""

    def download_fileobj(self, bucket, key, fileobj):
        data, half = self.objects[key], len(self.objects[key]) // 2
        fileobj.seek(half)
        fileobj.write(data[half:])
        fileobj.seek(0)
        fileobj.write(data[:half])          # position now ends mid-file


def test_out_of_order_downloads_are_measured_by_their_real_size(tmp_path):
    s3, rows = snapshot(("220001", "MA", b"0123456789" * 1000))
    s3 = ParallelS3(s3.objects)
    tars = dv.plan_tars(rows)
    dv.build_tar(s3, "bucket", tars[0], tmp_path / "MA.tar")

    with tarfile.open(tmp_path / "MA.tar") as tar:
        assert tar.extractfile("MA/220001/prices.csv.gz").read() == b"0123456789" * 1000


def test_build_tar_stops_when_s3_size_differs_from_the_manifest(tmp_path):
    s3, rows = snapshot(("220001", "MA", b"aaa"))
    rows[0]["gz_bytes"] = "10"
    tars = dv.plan_tars(rows)

    with pytest.raises(ValueError, match="manifest says 10"):
        dv.build_tar(s3, "bucket", tars[0], tmp_path / "MA.tar")


# ---- uploading (fake Dataverse) ----

class FakeDataverse:
    """Answers the Dataverse calls the script makes."""

    def __init__(self, existing=None, corrupt=False, timeout_once=False):
        self.files = dict(existing or {})
        self.uploads = []
        self.corrupt = corrupt
        self.timeout_once = timeout_once
        self.next_id = 100

    def __call__(self, method, path, token, **kw):
        if method == "GET" and "/versions/:draft/files" in path:
            return [{"dataFile": info} for info in self.files.values()]
        if method == "POST" and ("/add?" in path or "/replace" in path):
            name, f, _ = kw["files"]["file"]
            data = f.read()
            meta = json.loads(kw["data"]["jsonData"])
            self.uploads.append((name, data, meta, "replace" in path))
            if self.corrupt:
                data = data[:-1]
            self.next_id += 1
            self.files[name] = {"id": self.next_id, "filename": name, "filesize": len(data),
                                "checksum": {"type": "MD5",
                                             "value": hashlib.md5(data).hexdigest()}}
            if self.timeout_once:
                self.timeout_once = False
                raise TimeoutError("read timed out")
            return {}
        raise AssertionError(f"unexpected call {method} {path}")


def upload(tmp_path, monkeypatch, fake, rows, s3, **kw):
    monkeypatch.setattr(dv, "dv", fake)
    tars = dv.plan_tars(rows)
    dv.upload_snapshot(tars, rows, s3=s3, bucket="bucket", token="t", pid="doi:x",
                       workdir=str(tmp_path), snapshot="2026-12-31", names={}, **kw)


def test_upload_sends_tar_manifest_checksums_and_readme(tmp_path, monkeypatch):
    s3, rows = snapshot(("220001", "MA", b"aaa"), ("220002", "MA", b"bb"))
    rows.append(row("220003", "MA", 0, status="failed", key=""))
    rows[-1].update(error="HTTP 403", http_status="403")
    fake = FakeDataverse()
    upload(tmp_path, monkeypatch, fake, rows, s3)

    assert [u[0] for u in fake.uploads] == ["MA.tar", "MA.manifest.csv", "MA.sha256",
                                           "README.md"]
    assert all(u[2]["tabIngest"] == "false" for u in fake.uploads)
    state = list(csv.DictReader(io.StringIO(fake.uploads[1][1].decode())))
    assert [r["ccn"] for r in state] == ["220001", "220002", "220003"]
    assert state[0]["tar_part"] == "MA.tar"
    assert state[0]["member"] == "MA/220001/prices.csv.gz"
    assert state[0]["gz_sha256"] == hashlib.sha256(b"aaa").hexdigest()
    assert state[2]["error"] == "HTTP 403" and state[2]["tar_part"] == ""
    sums = fake.uploads[2][1].decode().split()
    assert sums[1] == "MA.tar" and sums[0] == hashlib.sha256(fake.uploads[0][1]).hexdigest()
    assert list(tmp_path.iterdir()) == []          # built files are cleaned up


def test_rerun_skips_files_that_match(tmp_path, monkeypatch):
    s3, rows = snapshot(("220001", "MA", b"aaa"))
    fake = FakeDataverse()
    upload(tmp_path, monkeypatch, fake, rows, s3)
    sent = len(fake.uploads)
    upload(tmp_path, monkeypatch, fake, rows, s3)

    assert sent == 4 and len(fake.uploads) == 4      # nothing sent the second time


def test_a_different_tar_with_the_same_name_stops_the_run(tmp_path, monkeypatch):
    s3, rows = snapshot(("220001", "MA", b"aaa"))
    fake = FakeDataverse(existing={"MA.tar": {"id": 1, "filename": "MA.tar", "filesize": 5,
                                              "checksum": {"value": "nope"}}})
    with pytest.raises(SystemExit, match="different file with this name"):
        upload(tmp_path, monkeypatch, fake, rows, s3)


def test_changed_manifest_replaces_the_old_one(tmp_path, monkeypatch):
    s3, rows = snapshot(("220001", "MA", b"aaa"))
    fake = FakeDataverse(existing={"MA.manifest.csv": {"id": 7, "filename": "MA.manifest.csv",
                                                       "filesize": 3,
                                                       "checksum": {"value": "old"}}})
    upload(tmp_path, monkeypatch, fake, rows, s3)

    assert ("MA.manifest.csv", True) in [(u[0], u[3]) for u in fake.uploads]


def test_upload_stops_when_the_file_does_not_match(tmp_path, monkeypatch):
    s3, rows = snapshot(("220001", "MA", b"aaa"))
    with pytest.raises(SystemExit, match="does not match"):
        upload(tmp_path, monkeypatch, FakeDataverse(corrupt=True), rows, s3)


def test_a_timeout_is_checked_against_the_draft(tmp_path, monkeypatch):
    s3, rows = snapshot(("220001", "MA", b"aaa"))
    fake = FakeDataverse(timeout_once=True)
    upload(tmp_path, monkeypatch, fake, rows, s3)

    assert [u[0] for u in fake.uploads] == ["MA.tar", "MA.manifest.csv", "MA.sha256",
                                           "README.md"]


def test_load_manifest_from_s3():
    _, rows = snapshot(("220001", "MA", b"aaa"))
    s3 = FakeS3({"mrf/manifests/MA.csv": manifest(rows).getvalue().encode()})

    loaded = dv.load_manifests(["s3://bucket/mrf/manifests/MA.csv"], s3)
    assert [r["ccn"] for r in loaded] == ["220001"]


def test_run_needs_a_token(tmp_path, monkeypatch):
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([row("220001", "MA", 100)]).getvalue())
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path), "--run",
                                     "--snapshot-date", "2026-12-31"])
    monkeypatch.delenv("DATAVERSE_API_TOKEN", raising=False)
    monkeypatch.setitem(__import__("sys").modules, "boto3",
                        type("boto3", (), {"client": staticmethod(lambda *a, **k: None)}))

    with pytest.raises(SystemExit, match="DATAVERSE_API_TOKEN"):
        dv.main()


def test_server_and_collection_options(tmp_path, monkeypatch):
    calls = []

    def fake_dv(method, path, token, **kw):
        calls.append((dv.SERVER, path))
        return {"persistentId": "doi:10.70122/FK2/TEST"}

    s3, rows = snapshot(("220001", "MA", b"aaa"))
    path = tmp_path / "manifest.csv"
    path.write_text(manifest(rows).getvalue())
    monkeypatch.setattr(dv, "dv", fake_dv)
    monkeypatch.setattr(dv, "upload_snapshot", lambda *a, **k: None)
    monkeypatch.setenv("DATAVERSE_API_TOKEN", "t")
    monkeypatch.setitem(__import__("sys").modules, "boto3",
                        type("boto3", (), {"client": staticmethod(lambda *a, **k: s3)}))
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path), "--run",
                                     "--server", "https://demo.dataverse.org/",
                                     "--collection", "hpt-test", "--contact-email", "a@b.c",
                                     "--snapshot-date", "2026-12-31"])
    try:
        dv.main()
    finally:
        dv.SERVER, dv.COLLECTION = "https://dataverse.harvard.edu", "hospital-price-transparency"

    assert calls[0] == ("https://demo.dataverse.org", "/api/dataverses/hpt-test/datasets")


def test_run_needs_a_snapshot_date(tmp_path, monkeypatch):
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([row("220001", "MA", 100)]).getvalue())
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path), "--run"])

    with pytest.raises(SystemExit, match="--snapshot-date"):
        dv.main()


def test_part_bytes_option_makes_smaller_parts(tmp_path, capsys, monkeypatch):
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([row(f"2200{n:02d}", "MA", 30_000_000) for n in range(4)]).getvalue())
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path),
                                     "--dry-run", "--part-bytes", "70000000"])
    dv.main()

    out = capsys.readouterr().out
    assert "MA-1.tar" in out and "MA-2.tar" in out and "2 tar files" in out