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

def manifest(rows):
    out = io.StringIO()
    fields = ["ccn", "state", "s3_key", "status", "gz_bytes"]
    writer = csv.DictWriter(out, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)
    out.seek(0)
    return out

def row(ccn, state, size, status="uploaded", key=None):
    return {"ccn": ccn, "state": state, "status": status, "gz_bytes": str(size),
            "s3_key": key if key is not None else f"mrf/{state}/{ccn}/{size}.gz"}

@pytest.mark.parametrize("sizes", [[0], [1], [511,512,513], [100_000, 7]])
def test_tar_size_matches_a_real_tar(sizes):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for n, size in enumerate(sizes):
            info = tarfile.TarInfo(f"MA/220001/file{n}.csv.gz")
            info.size = size
            tar.addfile(info, io.BytesIO(b"x" * size))

    assert dv.tar_size(sizes) == len(buffer.getvalue())

def test_manifest_keeps_only_files_in_s3_once_each():
    rows = dv.read_manifest(manifest([
        row("220001", "MA", 100),
        row("220001", "MA", 100),
        row("220002", "MA", 200, status="copied"),
        row("220003", "MA", 300, status="skipped"),
        row("220004", "MA", 0, status="failed", key=""),
    ]))

    assert sorted(r["ccn"] for r in rows) == ["220001", "220002", "220003"]

def test_small_state_is_one_tar():
    rows = [row("220001", "MA", 100), row("220001", "MA", 50), row("220002", "MA", 200)]
    tars, too_big = dv.plan_tars(rows)

    assert [t["name"] for t in tars] == ["MA.tar"]
    assert len(tars[0]["rows"]) == 3
    assert too_big == []

def test_large_state_is_split_and_hospitals_stay_together():
    limit = dv.tar_size([60_000])
    rows = [row("050001", "CA", 30_000), row("050001", "CA", 20_000, key="mrf/CA/050001/b.gz"),
            row("050002", "CA", 30_000), row("050003", "CA", 10_000)]
    tars, too_big = dv.plan_tars(rows, limit=limit)

    assert [t["name"] for t in tars] == ["CA-1.tar", "CA-2.tar"]
    assert {r["ccn"] for r in tars[0]["rows"]} == {"050001"}
    assert all(t["bytes"] <= limit for t in tars)
    assert too_big == []


def test_hospital_bigger_than_the_limit_is_flagged():
    limit = dv.tar_size([10_000])
    tars, too_big = dv.plan_tars([row("050001", "CA", 50_000), row("050002", "CA", 100)],
                                 limit=limit)

    assert [r["ccn"] for t in tars for r in t["rows"]] == ["050002"]
    assert too_big == [("CA", "050001", 50_000)]


def test_dry_run_prints_the_plan(tmp_path, capsys, monkeypatch):
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([row("220001", "MA", 100), row("050001", "CA", 200)]).getvalue())
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path),
                                     "--dry-run", "--state", "MA"])
    dv.main()

    out = capsys.readouterr().out
    assert "MA.tar" in out and "CA" not in out
    assert "1 tar files" in out

# ---- Building tars and uploading (fake S3 and a fake Dataverse) ----

class FakeS3:
    def __init__(self, objects):
        self.objects = objects

    def download_fileobj(self, bucket, key, fileobj):
        fileobj.write(self.objects[key])

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[Key])}


class FakeDataverse:
    """Answers the three Dataverse calls the script makes."""

    def __init__(self, existing=(), corrupt=False):
        self.files = {name: {"filename": name, "filesize": 1} for name in existing}
        self.uploads = []
        self.corrupt = corrupt

    def __call__(self, method, path, token, **kw):
        if method == "GET" and "/versions/:draft/files" in path:
            return [{"dataFile": info} for info in self.files.values()]
        if method == "POST" and "/add?" in path:
            name, f, _ = kw["files"]["file"]
            data = f.read()
            self.uploads.append((name, data, json.loads(kw["data"]["jsonData"])))
            if self.corrupt:
                data = data[:-1]
            self.files[name] = {"filename": name, "filesize": len(data),
                                "checksum": {"type": "MD5",
                                             "value": hashlib.md5(data).hexdigest()}}
            return {}
        raise AssertionError(f"unexpected call {method} {path}")


def s3_row(ccn, state, data, name="prices.csv.gz"):
    key = f"mrf/{state}/{ccn}/{name}"
    return key, {"ccn": ccn, "state": state, "s3_key": key, "status": "uploaded",
                 "gz_bytes": str(len(data)), "mrf_url": f"https://example.org/{ccn}.csv",
                 "bytes": "999", "sha256": "abc"}


def snapshot(*hospitals):
    objects, rows = {}, []
    for ccn, state, data in hospitals:
        key, row = s3_row(ccn, state, data)
        objects[key] = data
        rows.append(row)
    return FakeS3(objects), rows


def test_build_tar_holds_each_file_and_a_manifest(tmp_path):
    s3, rows = snapshot(("220001", "MA", b"aaa"), ("220002", "MA", b"bbbb"))
    tars, _ = dv.plan_tars(rows)
    path = tmp_path / "MA.tar"
    size, md5 = dv.build_tar(s3, "bucket", tars[0], path)

    assert size == path.stat().st_size and md5 == dv.md5_of(path)
    with tarfile.open(path) as tar:
        assert tar.getnames() == ["MA/220001/prices.csv.gz", "MA/220002/prices.csv.gz",
                                  "MA/manifest.csv"]
        assert tar.extractfile("MA/220002/prices.csv.gz").read() == b"bbbb"
        listing = list(csv.DictReader(io.StringIO(
            tar.extractfile("MA/manifest.csv").read().decode())))
    assert [r["ccn"] for r in listing] == ["220001", "220002"]
    assert listing[0]["mrf_url"] == "https://example.org/220001.csv"


def test_build_tar_stops_when_s3_size_differs_from_the_manifest(tmp_path):
    s3, rows = snapshot(("220001", "MA", b"aaa"))
    rows[0]["gz_bytes"] = "10"
    tars, _ = dv.plan_tars(rows)

    with pytest.raises(ValueError, match="manifest says 10"):
        dv.build_tar(s3, "bucket", tars[0], tmp_path / "MA.tar")


def test_upload_snapshot_uploads_new_tars_and_skips_existing(tmp_path, monkeypatch):
    s3, rows = snapshot(("220001", "MA", b"aaa"), ("050001", "CA", b"cc"))
    fake = FakeDataverse(existing=["CA.tar"])
    monkeypatch.setattr(dv, "dv", fake)
    tars, _ = dv.plan_tars(rows)

    dv.upload_snapshot(tars, s3=s3, bucket="bucket", token="t", pid="doi:x",
                       workdir=str(tmp_path))

    assert [name for name, _, _ in fake.uploads] == ["MA.tar"]
    assert "1 hospitals in MA" in fake.uploads[0][2]["description"]
    assert list(tmp_path.iterdir()) == []          # the built tar is removed


def test_upload_snapshot_stops_when_the_upload_does_not_match(tmp_path, monkeypatch):
    s3, rows = snapshot(("220001", "MA", b"aaa"))
    monkeypatch.setattr(dv, "dv", FakeDataverse(corrupt=True))
    tars, _ = dv.plan_tars(rows)

    with pytest.raises(SystemExit, match="does not match"):
        dv.upload_snapshot(tars, s3=s3, bucket="bucket", token="t", pid="doi:x",
                           workdir=str(tmp_path))


def test_load_manifest_from_s3():
    _, rows = snapshot(("220001", "MA", b"aaa"))
    text = manifest([{k: r[k] for k in ("ccn", "state", "s3_key", "status", "gz_bytes")}
                     for r in rows]).getvalue()
    s3 = FakeS3({"mrf/manifest.csv": text.encode()})

    loaded = dv.load_manifest("s3://bucket/mrf/manifest.csv", s3)
    assert [r["ccn"] for r in loaded] == ["220001"]


def test_manifest_needs_dry_run_or_run(tmp_path, monkeypatch):
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([row("220001", "MA", 100)]).getvalue())
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path)])

    with pytest.raises(SystemExit, match="--dry-run"):
        dv.main()


def test_run_needs_a_token(tmp_path, monkeypatch):
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([row("220001", "MA", 100)]).getvalue())
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path), "--run"])
    monkeypatch.delenv("DATAVERSE_API_TOKEN", raising=False)
    monkeypatch.setitem(__import__("sys").modules, "boto3",
                        type("boto3", (), {"client": staticmethod(lambda *a, **k: None)}))

    with pytest.raises(SystemExit, match="DATAVERSE_API_TOKEN"):
        dv.main()

def test_server_and_collection_options(tmp_path, monkeypatch):
    calls = []

    def fake_dv(method, path, token, **kw):
        calls.append((dv.SERVER, path))
        if "/api/dataverses/" in path:
            return {"persistentId": "doi:10.70122/FK2/TEST"}
        if method == "GET":
            return []
        return {}

    s3, rows = snapshot(("220001", "MA", b"aaa"))
    path = tmp_path / "manifest.csv"
    path.write_text(manifest([{k: r[k] for k in ("ccn", "state", "s3_key", "status", "gz_bytes")}
                              for r in rows]).getvalue())
    monkeypatch.setattr(dv, "dv", fake_dv)
    monkeypatch.setenv("DATAVERSE_API_TOKEN", "t")
    monkeypatch.setitem(__import__("sys").modules, "boto3",
                        type("boto3", (), {"client": staticmethod(lambda *a, **k: s3)}))
    monkeypatch.setattr("sys.argv", ["dataverse_upload.py", "--manifest", str(path), "--run",
                                     "--server", "https://demo.dataverse.org/",
                                     "--collection", "hpt-test", "--contact-email", "a@b.c"])
    monkeypatch.setattr(dv, "upload_snapshot", lambda *a, **k: None)
    try:
        dv.main()
    finally:
        dv.SERVER, dv.COLLECTION = "https://dataverse.harvard.edu", "hospital-price-transparency"

    assert calls[0] == ("https://demo.dataverse.org", "/api/dataverses/hpt-test/datasets")