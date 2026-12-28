#!/usr/bin/env python3
"""Copy the price files from the project's S3 bucket to Harvard Dataverse.

Planning the snapshot (no Dataverse access needed):
  python3 scripts/dataverse_upload.py --dry-run \
      --manifest s3://hospital-price-transparency-uploads/mrf/manifest.csv --state MA

  Reads the S3 downloader's manifests (mrf/manifest.csv and mrf/manifests/<STATE>.csv,
  from hpthub s3-download) and prints the .tar files the snapshot will upload: one per
  state, split into parts (CA-1.tar, CA-2.tar) of at most 2,200,000,000 bytes. Each
  hospital's files stay in one part when they fit; a single gzipped file that is still
  too big is split into numbered byte pieces (name.gz.part001, ...) that join back with
  cat. Give --manifest more than once to combine states.

Uploading the snapshot to a DRAFT dataset:
  python3 scripts/dataverse_upload.py --run --snapshot-date 2027-01-03 \
      --contact-email you@example.org \
      --manifest s3://hospital-price-transparency-uploads/mrf/manifest.csv --state MA
  python3 scripts/dataverse_upload.py --run --snapshot-date 2027-01-03 \
      --dataset-pid doi:10.7910/DVN/XXXX \
      --manifest s3://hospital-price-transparency-uploads/mrf/manifests/PA.csv

  To test on another Dataverse server first, e.g. the demo server:
  python3 scripts/dataverse_upload.py --run --snapshot-date 2027-01-03 \
      --contact-email you@example.org \
      --server https://demo.dataverse.org --collection hpt-test \
      --manifest s3://hospital-price-transparency-uploads/mrf/manifest.csv --state MA

  For each state it uploads:
    <STATE>.tar (or <STATE>-1.tar, ...)  the gzipped price files, <STATE>/<CCN>/<file>.gz,
                                         plus a manifest of the part's own files
    <STATE>.manifest.csv                 every manifest row for the state, failed and
                                         blocked links included, with each file's tar
                                         part, member path and SHA-256
    <STATE>.sha256                       SHA-256 of each tar part (sha256sum -c format)
    README.md                            layout, data dictionary, how to verify and rejoin

  Tars are deterministic (fixed order, snapshot date as mtime, uid/gid 0, mode 644), so
  rebuilding gives the same bytes. A file already in the draft with the same name, size
  and MD5 is skipped, so a run can be restarted; a tar with the same name but different
  bytes stops the run. After a timeout the draft is listed again before giving up.
  Without --dataset-pid a new draft dataset is created; pass its DOI on later runs to
  add more states to the same draft. Nothing is ever published.

Single-file test (the original test from #133):
  Downloads one object (--s3-key) from the bucket, creates a DRAFT dataset
  "Upload test (delete me)" (or reuses --dataset-pid), adds the file and checks its
  size. With --cleanup it deletes the draft afterwards.

  python3 scripts/dataverse_upload.py --s3-key dataverse-test/test.csv \
      --contact-email you@example.org --cleanup

Needs:
  DATAVERSE_API_TOKEN   from the Dataverse server (your name > API Token), with
                        permission to add datasets to the collection.
  AWS credentials       any key that can read the bucket (environment variables or a
                        profile).
  pip install boto3 requests
"""
import argparse
import csv
import datetime
import hashlib
import io
import json
import os
import sys
import tarfile
import tempfile

SERVER = "https://dataverse.harvard.edu"
COLLECTION = "hospital-price-transparency"
BUCKET = "hospital-price-transparency-uploads"
REGION = "us-east-1"
HUB = "https://moqri-lab.org/hospitals/"
REGISTRY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data",
                        "registry", "hospitals.csv")


# ---- Snapshot planning: which files go into which state .tar ----

DATAVERSE_FILE_LIMIT = 2_500_000_000   # Dataverse limit per uploaded file
PART_LIMIT = 2_200_000_000             # our cap per tar part (2.5 GB may mean GB or GiB)
PART_ROOM = 2_000_000                  # room in each part for its own manifest
TAR_BLOCK = 512
TAR_RECORD = 20 * TAR_BLOCK
READY = {"uploaded", "copied", "skipped"}   # manifest rows whose file is in S3


def tar_size(sizes):
    """Exact size of an uncompressed .tar holding files of these sizes."""
    total = 0
    for size in sizes:
        total += TAR_BLOCK + -(-size // TAR_BLOCK) * TAR_BLOCK  # header + padded data
    total += 2 * TAR_BLOCK                                        # end-of-archive blocks
    return -(-total // TAR_RECORD) * TAR_RECORD                   # tar pads to 10 KB records


def row_id(row):
    return row.get("s3_key") or f"{row.get('ccn', '')}|{row.get('mrf_url', '')}"


def read_manifest(lines):
    """All rows of an S3 manifest, keyed so the same file is listed once."""
    return {row_id(row): row for row in csv.DictReader(lines)}


def is_ready(row):
    return row.get("status") in READY and bool(row.get("s3_key")) and bool(row.get("gz_bytes"))


def load_manifests(sources, s3=None):
    """Rows from local files or s3://bucket/key manifests, later sources winning."""
    rows = {}
    for source in sources:
        if source.startswith("s3://"):
            bucket, key = source[len("s3://"):].split("/", 1)
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
            rows.update(read_manifest(io.StringIO(body)))
        else:
            with open(source, newline="", encoding="utf-8") as f:
                rows.update(read_manifest(f))
    return list(rows.values())


def members_for(row, piece_bytes):
    """Tar members for one file: the whole .gz, or numbered pieces if it is too big."""
    size = int(row["gz_bytes"])
    name = f"{row['state']}/{row['ccn']}/{row['s3_key'].rsplit('/', 1)[-1]}"
    if size <= piece_bytes:
        return [{"row": row, "name": name, "start": 0, "end": size, "size": size,
                 "piece": ""}]
    count = -(-size // piece_bytes)
    return [{"row": row, "name": f"{name}.part{n:03d}", "start": start,
             "end": min(start + piece_bytes, size), "size": min(piece_bytes, size - start),
             "piece": f"{n}/{count}"}
            for n, start in enumerate(range(0, size, piece_bytes), 1)]


def plan_tars(rows, limit=PART_LIMIT, states=None):
    """Group the files in S3 into tar parts per state, each at most `limit` bytes.

    Order is state, CCN, S3 key. A hospital's files stay in one part when they fit;
    a hospital bigger than a part is spread over consecutive parts, and a single file
    bigger than a part is split into byte pieces. Returns a list of
    {"name", "state", "members", "bytes"}.
    """
    room = limit - PART_ROOM
    piece_bytes = room - 4 * TAR_RECORD
    by_state = {}
    for row in rows:
        if not is_ready(row) or (states and row["state"] not in states):
            continue
        by_state.setdefault(row["state"], {}).setdefault(row["ccn"], []).append(row)

    tars = []
    for state in sorted(by_state):
        parts = [[]]

        def fits(members):
            return tar_size([m["size"] for m in parts[-1] + members]) <= room

        for ccn in sorted(by_state[state]):
            hospital = [m for r in sorted(by_state[state][ccn], key=lambda r: r["s3_key"])
                        for m in members_for(r, piece_bytes)]
            if not fits(hospital) and parts[-1]:
                parts.append([])
            if fits(hospital):
                parts[-1].extend(hospital)
                continue
            for member in hospital:                    # bigger than a part: spread it out
                if not fits([member]):
                    parts.append([])
                parts[-1].append(member)

        parts = [p for p in parts if p]
        for n, part in enumerate(parts, 1):
            name = f"{state}.tar" if len(parts) == 1 else f"{state}-{n}.tar"
            tars.append({"name": name, "state": state, "members": part,
                         "bytes": tar_size([m["size"] for m in part])})
    return tars


def print_plan(tars, rows=(), states=None):
    total = 0
    for t in tars:
        hospitals = len({m["row"]["ccn"] for m in t["members"]})
        files = len({m["row"]["s3_key"] for m in t["members"]})
        pieces = sum(1 for m in t["members"] if m["piece"])
        extra = f", {pieces} pieces of split files" if pieces else ""
        print(f"{t['name']:<12} {hospitals:>4} hospitals {files:>5} files "
              f"{t['bytes'] / 1e9:>7.2f} GB{extra}")
        total += t["bytes"]
    print(f"{len(tars)} tar files, {total / 1e9:.2f} GB in total")
    left_out = [r for r in rows if not is_ready(r) and (not states or r.get("state") in states)]
    if left_out:
        print(f"{len(left_out)} manifest rows have no file in S3 (failed or blocked); "
              f"they are listed in the state manifests")


# ---- Building a state .tar from S3 ----

PART_MANIFEST_FIELDS = ["ccn", "state", "member", "piece", "member_bytes", "member_sha256",
                        "mrf_url", "bytes", "sha256", "gz_bytes"]


def md5_of(path):
    digest = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def tar_info(name, size, mtime):
    info = tarfile.TarInfo(name)
    info.size, info.mtime, info.mode = size, mtime, 0o644
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info


def fetch_member(s3, bucket, member, out):
    """Write one member's bytes from S3 to `out` and check its size."""
    key = member["row"]["s3_key"]
    if member["piece"]:
        body = s3.get_object(Bucket=bucket, Key=key,
                             Range=f"bytes={member['start']}-{member['end'] - 1}")["Body"]
        for chunk in iter(lambda: body.read(1024 * 1024), b""):
            out.write(chunk)
    else:
        s3.download_fileobj(bucket, key, out)   # writes chunks in parallel, out of order
    size = out.seek(0, io.SEEK_END)
    if size != member["size"]:
        raise ValueError(f"{key}: S3 gave {size:,} bytes, the manifest says "
                         f"{member['size']:,}")


def build_tar(s3, bucket, plan, path, mtime=0, whole_sha=None):
    """Write one planned .tar from S3, deterministically.

    Returns (size, MD5, SHA-256, member records). `whole_sha` collects a running
    SHA-256 of each split file's whole .gz across its pieces, by S3 key.
    """
    whole_sha = {} if whole_sha is None else whole_sha
    records = []
    with tarfile.open(path, "w", format=tarfile.PAX_FORMAT) as tar:
        for member in plan["members"]:
            row = member["row"]
            with tempfile.TemporaryFile() as tmp:
                fetch_member(s3, bucket, member, tmp)
                tmp.seek(0)
                digest = hashlib.sha256()
                for chunk in iter(lambda: tmp.read(1024 * 1024), b""):
                    digest.update(chunk)
                    if member["piece"]:
                        whole_sha.setdefault(row["s3_key"], hashlib.sha256()).update(chunk)
                tmp.seek(0)
                tar.addfile(tar_info(member["name"], member["size"], mtime), tmp)
            records.append({"ccn": row["ccn"], "state": row["state"],
                            "member": member["name"], "piece": member["piece"],
                            "member_bytes": member["size"],
                            "member_sha256": digest.hexdigest(),
                            "mrf_url": row.get("mrf_url", ""), "bytes": row.get("bytes", ""),
                            "sha256": row.get("sha256", ""), "gz_bytes": row["gz_bytes"]})

        listing = io.StringIO()
        writer = csv.DictWriter(listing, fieldnames=PART_MANIFEST_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)
        data = listing.getvalue().encode("utf-8")
        name = f"{plan['state']}/{plan['name'][:-len('.tar')]}.manifest.csv"
        tar.addfile(tar_info(name, len(data), mtime), io.BytesIO(data))

    size = os.path.getsize(path)
    if size > DATAVERSE_FILE_LIMIT:
        raise ValueError(f"{plan['name']} is {size:,} bytes, over the Dataverse limit")
    return size, md5_of(path), sha256_of(path), records


# ---- Files that sit next to the tars ----

STATE_MANIFEST_FIELDS = [
    "snapshot", "state", "ccn", "hospital_name", "mrf_url", "status", "http_status",
    "error", "fetched_at", "content_type", "bytes", "sha256", "gz_bytes", "gz_sha256",
    "tar_part", "member", "piece", "member_bytes", "member_sha256", "s3_key",
    "match_status", "match_score", "catalog_commit",
]


def hospital_names(path=REGISTRY):
    try:
        with open(path, newline="", encoding="utf-8") as f:
            return {r["ccn"]: r["name"] for r in csv.DictReader(f)}
    except OSError:
        return {}


def state_manifest_rows(state, rows, records, whole_sha, snapshot, names):
    """One row per tar member, plus one per manifest row with no file in S3."""
    by_key = {}
    for rec in records:
        by_key.setdefault(rec["s3_key"], []).append(rec)
    out = []
    for row in sorted((r for r in rows if r.get("state") == state),
                      key=lambda r: (r.get("ccn", ""), row_id(r))):
        base = {"snapshot": snapshot, "state": state, "ccn": row.get("ccn", ""),
                "hospital_name": names.get(row.get("ccn", ""), ""),
                "mrf_url": row.get("mrf_url", ""), "status": row.get("status", ""),
                "http_status": row.get("http_status", ""), "error": row.get("error", ""),
                "fetched_at": row.get("finished_at", ""),
                "content_type": row.get("content_type", ""), "bytes": row.get("bytes", ""),
                "sha256": row.get("sha256", ""), "gz_bytes": row.get("gz_bytes", ""),
                "s3_key": row.get("s3_key", ""), "match_status": row.get("match_status", ""),
                "match_score": row.get("match_score", ""),
                "catalog_commit": row.get("catalog_commit", "")}
        recs = by_key.get(row.get("s3_key"), []) if is_ready(row) else []
        if not recs:
            out.append(base)
            continue
        for rec in recs:
            gz_sha = (whole_sha[row["s3_key"]] if rec["piece"] else rec["member_sha256"])
            out.append({**base, "gz_sha256": gz_sha, "tar_part": rec["tar_part"],
                        "member": rec["member"], "piece": rec["piece"],
                        "member_bytes": rec["member_bytes"],
                        "member_sha256": rec["member_sha256"]})
    return out


def write_csv(path, fields, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def readme_text(snapshot):
    fields = "\n".join(f"- `{name}`: {text}" for name, text in [
        ("snapshot", "date of this snapshot"),
        ("state", "two-letter state or territory"),
        ("ccn", "CMS Certification Number of the hospital"),
        ("hospital_name", "hospital name from the Hub's registry"),
        ("mrf_url", "link to the price file in the Hub catalog"),
        ("status", "uploaded, copied or skipped: the file is here; failed: it could not "
                   "be downloaded (see error and http_status)"),
        ("http_status", "HTTP status of the download"),
        ("error", "why a download failed, e.g. HTTP 403, HTTP 429 or a bot check"),
        ("fetched_at", "when the file was downloaded (UTC)"),
        ("content_type", "Content-Type the hospital's server sent"),
        ("bytes, sha256", "size and SHA-256 of the original price file"),
        ("gz_bytes, gz_sha256", "size and SHA-256 of the gzipped file"),
        ("tar_part", "the .tar that holds the file"),
        ("member", "path of the file inside the .tar"),
        ("piece", "n/total when a big file is split into pieces, else empty"),
        ("member_bytes, member_sha256", "size and SHA-256 of this member (the piece)"),
        ("s3_key", "where the file was kept in S3 before upload"),
        ("match_status, match_score", "how the Hub matched the file to the hospital"),
        ("catalog_commit", "commit of the Hub catalog the download used"),
    ])
    return f"""# US hospital price transparency files, snapshot {snapshot}

Machine-readable price files that US hospitals publish under the CMS price
transparency rule (45 CFR 180), downloaded from the links in the Hospital Price
Transparency Hub catalog ({HUB}).

## Layout

- `<STATE>.tar`, or `<STATE>-1.tar`, `<STATE>-2.tar`, ... for big states: each holds
  `<STATE>/<CCN>/<file>.gz`, one gzipped price file per link, plus
  `<STATE>/<part>.manifest.csv` listing that part's files.
- `<STATE>.manifest.csv`: every link for the state, including links that failed or
  were blocked, with the tar part and path of each file.
- `<STATE>.sha256`: SHA-256 of each tar part.

Extract with `tar -xf MA.tar`, then `gunzip` the files you need. The tars are not
compressed; each file inside is gzipped on its own.

## Checking the files

    sha256sum -c MA.sha256

The `gz_sha256` and `sha256` columns in the state manifest check each file before
and after `gunzip`.

## Big files split into pieces

A gzipped file over the per-file limit is stored as `name.gz.part001`,
`name.gz.part002`, ... (the `piece` column says n/total). Join them in order:

    cat name.gz.part* > name.gz

and check the result against `gz_sha256`.

## Columns of the state manifests

{fields}

## Known limits

This is a first snapshot. Some hospitals are matched to the wrong file or have no
working link; known problems are tracked in the Hub's GitHub issues and are fixed in
later snapshots. Sizes in the Hub catalog can be lower than the real files.
"""


# ---- Dataverse API ----

def dv(method, path, token, **kw):
    import requests
    r = requests.request(method, SERVER + path,
                         headers={"X-Dataverse-key": token}, timeout=300, **kw)
    try:
        body = r.json()
    except ValueError:
        body = {"raw": r.text[:500]}
    if r.status_code >= 300 or body.get("status") == "ERROR":
        sys.exit(f"Dataverse {method} {path} failed ({r.status_code}): "
                 f"{json.dumps(body)[:800]}")
    return body["data"] if "data" in body else body


def create_draft(token, contact_email, author, title="Upload test (delete me)",
                 description="Draft created by scripts/dataverse_upload.py to test "
                             "copying a file from S3. Not for publication."):
    field = lambda name, value, multiple=False, cls="primitive": {
        "typeName": name, "multiple": multiple, "typeClass": cls, "value": value}
    meta = {"datasetVersion": {"metadataBlocks": {"citation": {"fields": [
        field("title", title),
        field("author", [{"authorName": field("authorName", author)}],
              True, "compound"),
        field("datasetContact", [{
            "datasetContactName": field("datasetContactName", author),
            "datasetContactEmail": field("datasetContactEmail", contact_email),
        }], True, "compound"),
        field("dsDescription", [{"dsDescriptionValue": field(
            "dsDescriptionValue", description)}], True, "compound"),
        field("subject", ["Medicine, Health and Life Sciences"], True,
              "controlledVocabulary"),
    ]}}}}
    data = dv("POST", f"/api/dataverses/{COLLECTION}/datasets", token,
              json=meta)
    return data["persistentId"]


def draft_files(token, pid):
    """Files in the draft dataset, by file name."""
    files = dv("GET", f"/api/datasets/:persistentId/versions/:draft/files"
               f"?persistentId={pid}", token)
    return {x["dataFile"]["filename"]: x["dataFile"] for x in files}


def matches(info, size, md5):
    checksum = (info or {}).get("checksum") or {}
    return info is not None and info.get("filesize") == size and checksum.get("value") == md5


def send_file(token, pid, path, name, description, mime, replace_id=None):
    """Add (or replace) one file in the draft. Tabular ingest is off, so CSVs stay as is."""
    meta = {"description": description, "restrict": "false", "tabIngest": "false"}
    if replace_id:
        meta["forceReplace"] = "true"
        endpoint = f"/api/files/{replace_id}/replace"
    else:
        endpoint = f"/api/datasets/:persistentId/add?persistentId={pid}"
    with open(path, "rb") as f:
        dv("POST", endpoint, token, files={"file": (name, f, mime)},
           data={"jsonData": json.dumps(meta)})


def put_file(token, pid, existing, path, name, description, mime, replace=False):
    """Make the draft hold this exact file; returns "skipped", "uploaded" or "replaced"."""
    size, md5 = os.path.getsize(path), md5_of(path)
    info = existing.get(name)
    if matches(info, size, md5):
        return "skipped"
    if info is not None and not replace:
        sys.exit(f"{name}: the draft already has a different file with this name. "
                 f"Check it, delete it from the draft, and run again.")
    try:
        send_file(token, pid, path, name, description, mime,
                  replace_id=info["id"] if info is not None else None)
    except Exception:                            # e.g. a timeout: did it arrive anyway?
        existing.update(draft_files(token, pid))
        if not matches(existing.get(name), size, md5):
            raise
        return "uploaded"
    existing.update(draft_files(token, pid))
    if not matches(existing.get(name), size, md5):
        sys.exit(f"{name}: the uploaded file does not match (size or MD5). "
                 f"Delete it from the draft and run again.")
    return "replaced" if info is not None else "uploaded"


def snapshot_mtime(snapshot):
    day = datetime.date.fromisoformat(snapshot)
    return int(datetime.datetime(day.year, day.month, day.day,
                                 tzinfo=datetime.timezone.utc).timestamp())


def upload_snapshot(tars, rows, *, s3, bucket, token, pid, workdir, snapshot, names=None):
    """Build and upload each state's tars, then its manifest, checksums and the README."""
    names = hospital_names() if names is None else names
    existing = draft_files(token, pid)
    mtime = snapshot_mtime(snapshot)
    by_state = {}
    for plan in tars:
        by_state.setdefault(plan["state"], []).append(plan)

    for state, plans in by_state.items():
        records, sums, whole_sha = [], [], {}
        for plan in plans:
            path = os.path.join(workdir, plan["name"])
            size, md5, sha, recs = build_tar(s3, bucket, plan, path, mtime, whole_sha)
            hospitals = len({r["ccn"] for r in recs})
            description = (f"Price files for {hospitals} hospitals in {state}, each "
                           f"gzipped (snapshot {snapshot}). {state}.manifest.csv lists "
                           f"each file's CCN, source URL and SHA-256.")
            result = put_file(token, pid, existing, path, plan["name"], description,
                              "application/x-tar")
            os.remove(path)
            print(f"{plan['name']}: {result}, {size:,} bytes, size and MD5 checked")
            records += [{**r, "tar_part": plan["name"], "s3_key": m["row"]["s3_key"]}
                        for r, m in zip(recs, plan["members"])]
            sums.append(f"{sha}  {plan['name']}")

        whole = {key: h.hexdigest() for key, h in whole_sha.items()}
        manifest = os.path.join(workdir, f"{state}.manifest.csv")
        write_csv(manifest, STATE_MANIFEST_FIELDS,
                  state_manifest_rows(state, rows, records, whole, snapshot, names))
        checks = os.path.join(workdir, f"{state}.sha256")
        with open(checks, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(sums) + "\n")
        for path, mime, text in [
                (manifest, "text/csv", f"Every price-file link for {state}, with status, "
                                       f"tar part, member path and SHA-256."),
                (checks, "text/plain", f"SHA-256 of the {state} tar parts.")]:
            result = put_file(token, pid, existing, path, os.path.basename(path), text,
                              mime, replace=True)
            print(f"{os.path.basename(path)}: {result}")
            os.remove(path)

    readme = os.path.join(workdir, "README.md")
    with open(readme, "w", encoding="utf-8", newline="\n") as f:
        f.write(readme_text(snapshot))
    result = put_file(token, pid, existing, readme, "README.md",
                      "How the snapshot is organized.", "text/markdown", replace=True)
    os.remove(readme)
    print(f"README.md: {result}")


def snapshot_description(date):
    return (f"Machine-readable price files published by US hospitals under the "
            f"CMS price transparency rule (45 CFR 180), downloaded from the links "
            f"in the Hospital Price Transparency Hub catalog ({HUB}) on {date}. "
            f"One .tar per state (big states in parts), each file gzipped, with a "
            f"manifest per state listing each file's CCN, source URL and SHA-256. "
            f"See README.md.")


# ---- Command line ----

def main():
    global SERVER, COLLECTION
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--manifest", action="append",
                    help="S3 downloader manifest: a local copy, or s3://BUCKET/mrf/manifest.csv "
                         "or s3://BUCKET/mrf/manifests/<STATE>.csv; repeat to combine")
    ap.add_argument("--dry-run", action="store_true",
                    help="print the .tar plan without uploading anything")
    ap.add_argument("--run", action="store_true",
                    help="build the tars and upload them to a draft dataset")
    ap.add_argument("--snapshot-date",
                    help="snapshot date (YYYY-MM-DD), needed with --run: dataset title, "
                         "manifests and tar mtimes; use the same date on every run")
    ap.add_argument("--workdir", help="folder for building tars (default: a temp folder)")
    ap.add_argument("--part-bytes", type=int, default=PART_LIMIT,
                    help=f"largest tar part in bytes (default and maximum: {PART_LIMIT:,}); "
                         f"lower it for servers with a smaller upload limit, e.g. the demo")
    ap.add_argument("--state", nargs="+", help="only these states, e.g. MA")
    ap.add_argument("--server", default=SERVER,
                    help=f"Dataverse server (default: {SERVER})")
    ap.add_argument("--collection", default=COLLECTION,
                    help=f"collection (dataverse) to create datasets in (default: {COLLECTION})")
    ap.add_argument("--s3-key",
                    help="single-file test: object in the bucket to copy")
    ap.add_argument("--dataset-pid", help="existing draft dataset to add to")
    ap.add_argument("--contact-email", help="needed when creating a dataset")
    ap.add_argument("--author", default="Hospital Price Transparency Hub")
    ap.add_argument("--cleanup", action="store_true",
                    help="single-file test: delete the draft dataset afterwards")
    a = ap.parse_args()

    SERVER, COLLECTION = a.server.rstrip("/"), a.collection
    states = {s.upper() for s in a.state} if a.state else None

    if a.manifest:
        if a.dry_run == a.run:
            sys.exit("With --manifest, choose --dry-run (plan only) or --run (upload).")
        if a.run and not a.snapshot_date:
            sys.exit("--run needs --snapshot-date YYYY-MM-DD (the same on every run, so "
                     "rebuilt tars match the ones already uploaded).")
        if a.snapshot_date:
            datetime.date.fromisoformat(a.snapshot_date)
        s3 = None
        if any(m.startswith("s3://") for m in a.manifest) or a.run:
            import boto3
            s3 = boto3.client("s3", region_name=REGION)
        if not 10 * PART_ROOM < a.part_bytes <= PART_LIMIT:
            sys.exit(f"--part-bytes must be between {10 * PART_ROOM:,} and {PART_LIMIT:,}.")
        rows = load_manifests(a.manifest, s3)
        tars = plan_tars(rows, limit=a.part_bytes, states=states)
        print_plan(tars, rows, states)
        if a.dry_run:
            return
        if not tars:
            sys.exit("Nothing to upload.")

        token = os.environ.get("DATAVERSE_API_TOKEN")
        if not token:
            sys.exit("Set DATAVERSE_API_TOKEN first.")
        if not a.dataset_pid and not a.contact_email:
            sys.exit("--contact-email is needed to create the snapshot dataset.")
        pid = a.dataset_pid or create_draft(
            token, a.contact_email, a.author,
            title=f"US hospital price transparency files, snapshot {a.snapshot_date}",
            description=snapshot_description(a.snapshot_date))
        print(f"Draft dataset: {pid}")

        with tempfile.TemporaryDirectory(dir=a.workdir) as workdir:
            upload_snapshot(tars, rows, s3=s3, bucket=BUCKET, token=token, pid=pid,
                            workdir=workdir, snapshot=a.snapshot_date)
        print(f"View: {SERVER}/dataset.xhtml?persistentId={pid}&version=DRAFT")
        print("Nothing was published. The draft stays private until it is reviewed.")
        return

    if not a.s3_key:
        sys.exit("Give --manifest (snapshot) or --s3-key (single-file test).")
    single_file_test(a)


def single_file_test(a):
    """The original test from #133: copy one S3 object into a draft and check it."""
    import boto3
    token = os.environ.get("DATAVERSE_API_TOKEN")
    if not token:
        sys.exit("Set DATAVERSE_API_TOKEN first.")
    if not a.dataset_pid and not a.contact_email:
        sys.exit("--contact-email is needed to create the test dataset.")

    me = dv("GET", "/api/users/:me", token)
    print(f"Dataverse user: {me.get('identifier')}")

    s3 = boto3.client("s3", region_name=REGION)
    key = a.s3_key

    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, os.path.basename(key))
        s3.download_file(BUCKET, key, local)
        size = os.path.getsize(local)
        print(f"Downloaded s3://{BUCKET}/{key} ({size:,} bytes)")

        pid = a.dataset_pid or create_draft(token, a.contact_email, a.author)
        print(f"Draft dataset: {pid}")

        with open(local, "rb") as f:
            dv("POST", f"/api/datasets/:persistentId/add?persistentId={pid}",
               token,
               files={"file": (os.path.basename(key), f)},
               data={"jsonData": json.dumps({
                   "description": f"Copied from s3://{BUCKET}/{key}",
                   "restrict": "false"})})

    files = dv("GET", f"/api/datasets/:persistentId/versions/:draft/files"
               f"?persistentId={pid}", token)
    names = [(x["dataFile"]["filename"], x["dataFile"].get("filesize"))
             for x in files]
    print("Files in draft:", names)
    ok = any(n == os.path.basename(key) and s == size for n, s in names)
    print("CHECK:", "OK, file is in the draft with the same size" if ok
          else "file not found with the expected size")
    print(f"View: {SERVER}/dataset.xhtml?persistentId={pid}&version=DRAFT")

    if a.cleanup:
        dv("DELETE", f"/api/datasets/:persistentId/versions/:draft"
           f"?persistentId={pid}", token)
        print(f"Deleted draft {pid}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()