"""Refresh the country IP ranges the API uses for its region check.

Downloads the free DB-IP "IP to Country Lite" database (CC BY 4.0, https://db-ip.com, updated
monthly) and keeps only the ranges of the given countries, so the image carries a small file.

    python scripts/update_geoip.py            # NL, this month's database
    python scripts/update_geoip.py NL BE      # several countries
"""
import csv
import datetime as dt
import gzip
import io
import sys
import urllib.request
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "services" / "api" / "data"


def main(countries: list[str]) -> None:
    today = dt.date.today()
    for month in (today, (today.replace(day=1) - dt.timedelta(days=1))):  # new month may not be out yet
        url = f"https://download.db-ip.com/free/dbip-country-lite-{month:%Y-%m}.csv.gz"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "web-qa-stream geoip updater"})
            raw = urllib.request.urlopen(req, timeout=60).read()
            break
        except Exception as e:
            print(f"{url}: {e}")
    else:
        sys.exit("no database downloaded")
    rows = csv.reader(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(raw)), encoding="utf-8"))
    keep: dict[str, list[tuple[str, str]]] = {c: [] for c in countries}
    for start, end, cc in rows:
        if cc in keep:
            keep[cc].append((start, end))
    OUT.mkdir(parents=True, exist_ok=True)
    for cc, ranges in keep.items():
        path = OUT / f"geo-{cc.lower()}.csv.gz"
        with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
            f.write(f"# {cc} ranges from {url} (DB-IP, CC BY 4.0)\n")
            csv.writer(f).writerows(ranges)
        print(f"{cc}: {len(ranges)} ranges -> {path} ({path.stat().st_size // 1024} kB)")


if __name__ == "__main__":
    main([c.upper() for c in sys.argv[1:]] or ["NL"])
