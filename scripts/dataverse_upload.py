#!/usr/bin/env python3
"""Copy the price files from the project's S3 bucket to Harvard Dataverse.

Planning the snapshot (no credentials needed):
  python3 scripts/dataverse_upload.py --manifest manifest.csv --dry-run
  python3 scripts/dataverse_upload.py --manifest manifest.csv --dry-run --state MA

  Reads the S3 downloader's manifest (mrf/manifest.csv, from hpthub s3-download)
  and prints the .tar files the snapshot will upload: one per state, split into
  parts (CA-1.tar, CA-2.tar) when a state is over Dataverse's 2.5 GB limit, with
  each hospital's files kept in one part.

Single-file test (the original test from #133):

Collection: https://dataverse.harvard.edu/dataverse/hospital-price-transparency
Bucket:     s3://hospital-price-transparency-uploads (us-east-1)

What it does:
  1. Downloads one object (--s3-key) from the bucket. Put the test file in
     S3 first, e.g. under dataverse-test/; this script does not upload to S3.
  2. Checks the Dataverse token and prints the signed-in user.
  3. Creates a DRAFT dataset "Upload test (delete me)" in the collection, or
     reuses one given with --dataset-pid.
  4. Adds the file to the draft and lists the draft's files to confirm.
  5. With --cleanup: deletes the draft dataset (the S3 object is left alone).

It never publishes anything. Drafts are visible only to collection admins and
can be deleted.

Needs:
  DATAVERSE_API_TOKEN   from https://dataverse.harvard.edu (your name >
                        API Token), with permission to add datasets here.
  AWS credentials       any key that can read the bucket (for example one of
                        the hpt-uploader keys, or AWS CloudShell).
  pip install boto3 requests

Examples:
  python3 scripts/dataverse_upload.py --s3-key dataverse-test/test.csv \
      --contact-email you@example.org
  python3 scripts/dataverse_upload.py --s3-key dataverse-test/test.csv \
      --contact-email you@example.org --cleanup
  python3 scripts/dataverse_upload.py --s3-key dataverse-test/test.csv \
      --dataset-pid doi:10.7910/DVN/XXXX
"""
import argparse
import csv
import json
import os
import sys
import tempfile


SERVER = "https://dataverse.harvard.edu"
COLLECTION = "hospital-price-transparency"
BUCKET = "hospital-price-transparency-uploads"
REGION = "us-east-1"

DATAVERSE_FILE_LIMIT = 2_500_000_000
TAR_BLOCK = 512
READY = {"uploaded", "copied", "skipped"}


def tar_size(sizes):
    """Exact size of an uncompressed .tar holding files of these sizes."""
    total = 0
    for size in sizes:
        total += TAR_BLOCK + -(-size // TAR_BLOCK) * TAR_BLOCK
    total += 2 * TAR_BLOCK
    return -(-total // (20 * TAR_BLOCK)) * (20 * TAR_BLOCK)


def read_manifest(lines):
    """Rows of the S3 manifest whose file is in S3, one per S3 key."""
    rows = {}
    for row in csv.DictReader(lines):
        if row.get("status") in READY and row.get("s3_key") and row.get("gz_bytes"):
            rows[row["s3_key"]] = row
    return list(rows.values())


def plan_tars(rows, limit=DATAVERSE_FILE_LIMIT, states=None):
    """Group files into one .tar per state, split into parts under the limit.

    A hospital's files always stay in the same part. Returns a list of
    {"name", "state", "rows", "bytes"} plus a list of hospitals that are
    too big for any part on their own.
    """
    by_state = {}
    for row in rows:
        if states and row["state"] not in states:
            continue
        by_state.setdefault(row["state"], {}).setdefault(row["ccn"], []).append(row)

    tars, too_big = [], []
    for state in sorted(by_state):
        parts = [[]]
        for ccn in sorted(by_state[state]):
            files = sorted(by_state[state][ccn], key=lambda r: r["s3_key"])
            sizes = [int(r["gz_bytes"]) for r in files]
            if tar_size(sizes) > limit:
                too_big.append((state, ccn, sum(sizes)))
                continue
            current = [int(r["gz_bytes"]) for r in parts[-1]]
            if parts[-1] and tar_size(current + sizes) > limit:
                parts.append([])
            parts[-1].extend(files)

        parts = [p for p in parts if p]
        for n, part in enumerate(parts, 1):
            name = f"{state}.tar" if len(parts) == 1 else f"{state}-{n}.tar"
            tars.append({"name": name, "state": state, "rows": part,
                         "bytes": tar_size([int(r["gz_bytes"]) for r in part])})
    return tars, too_big


def print_plan(tars, too_big):
    total = 0
    for t in tars:
        hospitals = len({r["ccn"] for r in t["rows"]})
        print(f"{t['name']:<12} {hospitals:>4} hospitals {len(t['rows']):>5} files "
              f"{t['bytes'] / 1e9:>7.2f} GB")
        total += t["bytes"]
    print(f"{len(tars)} tar files, {total / 1e9:.2f} GB in total")
    for state, ccn, size in too_big:
        print(f"TOO BIG for one upload: {state} {ccn} ({size / 1e9:.2f} GB gzipped)")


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


def create_draft(token, contact_email, author):
    field = lambda name, value, multiple=False, cls="primitive": {
        "typeName": name, "multiple": multiple, "typeClass": cls, "value": value}
    meta = {"datasetVersion": {"metadataBlocks": {"citation": {"fields": [
        field("title", "Upload test (delete me)"),
        field("author", [{"authorName": field("authorName", author)}],
              True, "compound"),
        field("datasetContact", [{
            "datasetContactName": field("datasetContactName", author),
            "datasetContactEmail": field("datasetContactEmail", contact_email),
        }], True, "compound"),
        field("dsDescription", [{"dsDescriptionValue": field(
            "dsDescriptionValue",
            "Draft created by scripts/dataverse_upload.py to test "
            "copying a file from S3. Not for publication.")}], True, "compound"),
        field("subject", ["Medicine, Health and Life Sciences"], True,
              "controlledVocabulary"),
    ]}}}}
    data = dv("POST", f"/api/dataverses/{COLLECTION}/datasets", token,
              json=meta)
    return data["persistentId"]


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--manifest",
                    help="S3 downloader manifest (a local copy of mrf/manifest.csv)")
    ap.add_argument("--dry-run", action="store_true",
                    help="print the .tar plan without connecting to S3 or Dataverse")
    ap.add_argument("--state", nargs="+", help="only these states, e.g. MA")
    ap.add_argument("--s3-key",
                    help="object in the bucket to copy, e.g. dataverse-test/test.csv")
    ap.add_argument("--dataset-pid", help="existing draft dataset to add to")
    ap.add_argument("--contact-email", help="needed when creating a dataset")
    ap.add_argument("--author", default="Hospital Price Transparency Hub")
    ap.add_argument("--cleanup", action="store_true",
                    help="delete the draft dataset afterwards")
    a = ap.parse_args()

    if a.manifest:
        if not a.dry_run:
            sys.exit("Only --dry-run is supported with --manifest so far.")
        with open(a.manifest, newline="", encoding="utf-8") as f:
            rows = read_manifest(f)
        print_plan(*plan_tars(rows, states=a.state))
        return

    if not a.s3_key:
        sys.exit("Give --manifest (snapshot plan) or --s3-key (single-file test).")

    token = os.environ.get("DATAVERSE_API_TOKEN")
    if not token:
        sys.exit("Set DATAVERSE_API_TOKEN first.")
    if not a.dataset_pid and not a.contact_email:
        sys.exit("--contact-email is needed to create the test dataset.")

    me = dv("GET", "/api/users/:me", token)
    print(f"Dataverse user: {me.get('identifier')}")

    import boto3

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