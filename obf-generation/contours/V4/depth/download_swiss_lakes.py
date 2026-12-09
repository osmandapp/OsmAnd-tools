#!/usr/bin/env python3
"""Download the swisstopo swissBATHY3D ESRI ASCII grids (resumable, size-checked).

    download_swiss_lakes.py -o DIR [-j JOBS] [--lakes ID...] [--dry-run]

The target layout is DIR/asc/<lake>/*.asc, as expected by build_depth_swiss_lakes.sh.
Each lake is one zip from the STAC item ch.swisstopo.swissbathy3d; the item gives the current
asset URL, and the known 2056_5728 URL is a fallback when the STAC API is unavailable. The zip is
removed after it has been unpacked, so a rerun only downloads a lake whose asc/<lake> is missing.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

STAC_ITEM = "https://data.geo.admin.ch/api/stac/v0.9/collections/ch.swisstopo.swissbathy3d/items/"
DIRECT = "https://data.geo.admin.ch/ch.swisstopo.swissbathy3d/swissbathy3d_{lake}/swissbathy3d_{lake}_2056_5728.esriasciigrid.zip"
UA = "OsmAnd-depth-maps/1.0 (lake depth areas build)"
LAKES = """
aegerisee baldeggersee bielersee bodensee brienzersee hallwilersee lacdejoux lacleman
lacneuchatel lagomaggiore lungernsee murtensee rotsee sarnersee sempachersee silsersee
silvaplanersee thunersee vierwaldstaettersee walensee zuerichsee zugersee
""".split()


def asset_url(lake):
    """The current esriasciigrid.zip asset from the lake's STAC item."""
    req = urllib.request.Request(STAC_ITEM + "swissbathy3d_" + lake, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            item = json.load(r)
        for key, value in item.get("assets", {}).items():
            href = value.get("href", "")
            if key.endswith(".esriasciigrid.zip") or href.endswith(".esriasciigrid.zip"):
                return href
        raise ValueError("no esriasciigrid.zip asset")
    except Exception as exc:
        print("%s: STAC item unavailable (%s), using the known URL" % (lake, exc), flush=True)
        return DIRECT.format(lake=lake)


def remote_size(url):
    out = subprocess.run(
        ["curl", "-sIL", "--connect-timeout", "10", "--max-time", "120", url],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, check=False)
    code = 0
    length = 0
    for line in out.stdout.splitlines():
        low = line.lower()
        if low.startswith("http/"):
            parts = line.split()
            if len(parts) >= 2:
                code = int(parts[1]) if parts[1].isdigit() else 0
        elif low.startswith("content-length:"):
            value = line.split(":", 1)[1].strip()
            if value.isdigit():
                length = int(value)
    return length if code == 200 else 0


def local_size(path):
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def fetch(url, path):
    total = remote_size(url)
    if total <= 0:
        raise RuntimeError("cannot get the size of %s" % url)
    if local_size(path) == total:
        return
    part = path + ".part"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    for _ in range(50):
        have = local_size(part)
        if have == total:
            os.replace(part, path)
            return
        if have > total:
            os.remove(part)
            have = 0
        cmd = ["curl", "-fsSL", "--retry", "5", "--retry-delay", "5", "-o", part]
        if have:
            cmd += ["-C", "-"]
        cmd.append(url)
        subprocess.run(cmd, check=False)
        if local_size(part) < total:
            time.sleep(5)
    raise RuntimeError("incomplete download after retries: %s" % url)


def has_asc(directory):
    try:
        return any(name.endswith(".asc") for name in os.listdir(directory))
    except OSError:
        return False


def install(zip_path, target):
    tmp = target + ".tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    os.makedirs(tmp)
    try:
        subprocess.run(["unzip", "-ojq", zip_path, "-d", tmp], check=True)
        if not has_asc(tmp):
            raise RuntimeError("no .asc files in %s" % zip_path)
        shutil.rmtree(target, ignore_errors=True)
        os.replace(tmp, target)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def one(lake, out, dry_run):
    target = os.path.join(out, "asc", lake)
    if has_asc(target):
        return "%s: ok" % lake
    if dry_run:
        return "%s: %s" % (lake, DIRECT.format(lake=lake))
    url = asset_url(lake)
    zips = os.path.join(out, "zips")
    os.makedirs(zips, exist_ok=True)
    zip_path = os.path.join(zips, lake + ".esriasciigrid.zip")
    fetch(url, zip_path)
    install(zip_path, target)
    os.remove(zip_path)
    return "%s: unpacked %d .asc" % (lake, len([n for n in os.listdir(target) if n.endswith(".asc")]))


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-o", "--out", default=".", help="target directory, default .")
    ap.add_argument("-j", "--jobs", type=int, default=4, help="lakes downloaded at a time, default 4")
    ap.add_argument("--lakes", default=os.environ.get("LAKES", ""),
                    help="space-separated subset (default: all 22 lakes)")
    ap.add_argument("--dry-run", action="store_true", help="print the asset URLs and exit")
    args = ap.parse_args()

    lakes = args.lakes.split() or LAKES
    limit = int(os.environ.get("DEPTH_CPU_LIMIT") or os.cpu_count() or 1)
    jobs = max(1, min(args.jobs, limit))
    failed = 0
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        futures = {pool.submit(one, lake, args.out, args.dry_run): lake for lake in lakes}
        for future in as_completed(futures):
            lake = futures[future]
            try:
                print(future.result(), flush=True)
            except Exception as exc:
                failed += 1
                print("%s: FAILED: %s" % (lake, exc), file=sys.stderr, flush=True)
    if failed:
        print("%d lake(s) failed" % failed, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
