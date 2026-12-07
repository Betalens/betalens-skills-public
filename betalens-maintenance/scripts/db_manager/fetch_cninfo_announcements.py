"""Archive official announcement searches and explicitly selected PDFs.

This read-only evidence collector does not infer events or publish database
rows. Use the archived PDFs to review a listing-pause repair's exact boundaries.
All responses and documents belong in an external audit directory.
"""
from __future__ import annotations

from argparse import ArgumentParser
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import json

import requests


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def fetch(args):
    root = args.audit_dir
    root.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0", "Referer": "https://www.cninfo.com.cn/"})
    identity = session.post(
        "https://www.cninfo.com.cn/new/information/topSearch/query",
        data={"keyWord": args.code, "maxNum": 10}, timeout=30,
    )
    identity.raise_for_status()
    matches = [row for row in identity.json() if row.get("code") == args.code]
    if len(matches) != 1:
        raise ValueError("Announcement security identity is not unique")
    save(root / (args.code + "_identity.json"), identity.json())
    org = matches[0]["orgId"]
    results = {}
    for keyword in args.keyword:
        seen = set()
        complete = False
        for page in range(1, 101):
            query = dict(stock=args.code + "," + org, tabName="fulltext", column="szse",
                         pageSize=30, pageNum=page, searchkey=keyword,
                         seDate=args.start + "~" + args.end, sortName="time", sortType="asc",
                         isHLtitle="false")
            response = session.post("https://www.cninfo.com.cn/new/hisAnnouncement/query",
                                    data=query, timeout=30)
            response.raise_for_status()
            payload = response.json()
            save(root / "searches" / f"{args.code}_{keyword}_{page}.json",
                 {"request": query, "downloaded_at": datetime.now(timezone.utc).isoformat(),
                  "response_sha256": sha256(response.content).hexdigest(), "response": payload})
            rows = payload.get("announcements") or []
            if not rows:
                if payload.get("hasMore"):
                    raise ValueError("Empty announcement page claims more results")
                complete = True
                break
            for row in rows:
                if row.get("secCode") != args.code or row.get("orgId") != org:
                    raise ValueError("Announcement response has an unexpected security")
                key = str(row["announcementId"])
                if key in seen:
                    raise ValueError("Announcement pagination repeated a document")
                seen.add(key)
                results[key] = row
        if not complete:
            raise ValueError("Announcement search exceeded the page limit")
    index = root / (args.code + "_index.json")
    if index.exists():
        previous = json.loads(index.read_text())
        results = {**{str(row["announcementId"]): row for row in previous}, **results}
    save(index, list(results.values()))
    for key in args.download_id:
        row = results[key]
        adjunct = row["adjunctUrl"]
        if not adjunct.startswith("finalpage/") or not adjunct.lower().endswith(".pdf"):
            raise ValueError("Document is not an official CNINFO PDF")
        url = "https://static.cninfo.com.cn/" + adjunct
        response = session.get(url, timeout=30)
        response.raise_for_status()
        if not response.content.startswith(b"%PDF-"):
            raise ValueError("Official document response is not a PDF")
        path = root / "announcements" / (args.code + "_" + key + ".pdf")
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and path.read_bytes() != response.content:
            raise ValueError("Archived PDF content changed")
        path.write_bytes(response.content)
        save(path.with_suffix(".json"), dict(source_url=url, document_sha256=sha256(response.content).hexdigest(),
             downloaded_at=datetime.now(timezone.utc).isoformat(), announcement=row))
        print("PDF", path.name, sha256(response.content).hexdigest(), flush=True)
    for key, row in results.items():
        print(key, row["announcementTitle"], row["adjunctUrl"], flush=True)


if __name__ == "__main__":
    parser = ArgumentParser(__doc__)
    parser.add_argument("--code", required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--keyword", action="append", required=True)
    parser.add_argument("--audit-dir", type=Path, required=True)
    parser.add_argument("--download-id", action="append", default=[])
    fetch(parser.parse_args())
