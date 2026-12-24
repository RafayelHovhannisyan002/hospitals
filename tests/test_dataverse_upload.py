import csv
import importlib.util
import io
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