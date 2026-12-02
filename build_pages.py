"""Materialize the public v4 snapshot from its verified assets."""
import concurrent.futures
import gzip
import hashlib
import json
import re
import time
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen

ORIGIN = "https://frame-studies-ray.yangherui-yhr.chatgpt.site/"
PV_MEDIA = "https://frame-pv-assets.yangherui-yhr.chatgpt.site/"
ROOT = Path(__file__).resolve().parent
OUTPUT = ROOT / "site"


def materialize(group):
    source_hash, entries = group
    url = ORIGIN + quote(entries[0][0])
    for attempt in range(4):
        try:
            with urlopen(Request(url), timeout=40) as response:
                original = response.read()
            if hashlib.sha256(original).hexdigest() != source_hash:
                raise ValueError(f"Published source differs from v4: {url}")
            break
        except OSError:
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)
    for relative, expected in entries:
        path = OUTPUT / relative
        path.parent.mkdir(exist_ok=True, parents=True)
        data = original
        if expected != source_hash:
            text = original.decode("utf-8")
            text = re.sub(r"""((?:src=|href=|"(?:video|mediaUrl)"\s*:\s*)["'])(?:\.\./|\./|/)*01_Video/""", r"\g<1>" + ORIGIN + "01_Video/", text)
            if relative.startswith("guoman-pv/"):
                text = re.sub(r"""(["'`(])(?:\.\./|\./)*(media|evidence)/""", r"\g<1>" + PV_MEDIA + r"\2/", text)
            data = text.encode("utf-8")
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError(f"Pages content mismatch: {relative}")
        path.write_bytes(data)


if __name__ == "__main__":
    with gzip.open(ROOT / "v4-manifest.json.gz", "rt", encoding="utf-8") as handle:
        groups = json.load(handle)
    OUTPUT.mkdir(exist_ok=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        for count, _ in enumerate(pool.map(materialize, groups.items()), 1):
            if count % 250 == 0:
                print(f"Verified {count} of {len(groups)} unique files", flush=True)
    (OUTPUT / ".nojekyll").touch()
