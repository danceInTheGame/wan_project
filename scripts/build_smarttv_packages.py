#!/usr/bin/env python3
"""Genere le manifeste de mise a jour, le catalogue Smart TV et les paquets webOS/Tizen/Web."""

from __future__ import annotations

import hashlib
import io
import json
import shutil
import sys
import tarfile
import time
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "android" / "app" / "src" / "main" / "python"))
import witv_extract as wx  # noqa: E402


def _make_ar_archive(members: list[tuple[str, bytes]], out_path: Path) -> None:
    """Ecrit une archive GNU ar standard (.ipk webOS / Debian)."""
    mtime = int(time.time())
    chunks = [b"!<arch>\n"]
    for name, data in members:
        header = (
            f"{name:<16}"
            f"{mtime:<12}"
            f"{0:<6}"
            f"{0:<6}"
            f"{'100644':<8}"
            f"{len(data):<10}"
            f"`\n"
        ).encode("ascii")
        assert len(header) == 60
        chunks.append(header)
        chunks.append(data)
        if len(data) % 2 == 1:
            chunks.append(b"\n")
    out_path.write_bytes(b"".join(chunks))


def _tar_gz_bytes(files: list[tuple[str, bytes, int]]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for arcname, data, mode in files:
            info = tarfile.TarInfo(name=arcname)
            info.size = len(data)
            info.mode = mode
            info.mtime = int(time.time())
            tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def main() -> None:
    # 1. Met a jour updates/channels_tvgarden.json et updates/manifest.json
    hub = wx.StreamHub(timeout=5.0, verify=False)
    ordered = [
        c
        for c in hub.list_channels(provider="wan")
        if c.provider == "tvgarden" and c.stream_urls
    ]

    updates_dir = ROOT / "updates"
    updates_dir.mkdir(parents=True, exist_ok=True)
    tvg_payload = {
        "count": len(ordered),
        "channels": [
            {
                "n": idx,
                "id": c.id,
                "name": c.name,
                "cc": c.country or "",
                "u": c.stream_urls[0],
                "alt": c.stream_urls[1:] if len(c.stream_urls) > 1 else [],
            }
            for idx, c in enumerate(ordered, 1)
        ],
    }
    ch_bytes = json.dumps(
        tvg_payload, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    (updates_dir / "channels_tvgarden.json").write_bytes(ch_bytes)

    py_bytes = (ROOT / "android" / "app" / "src" / "main" / "python" / "witv_extract.py").read_bytes()
    manifest = {
        "app_version": "1.0.1+2",
        "python_sha256": hashlib.sha256(py_bytes).hexdigest(),
        "python_url": "https://raw.githubusercontent.com/danceInTheGame/wan_project/main/android/app/src/main/python/witv_extract.py",
        "channels_count": len(ordered),
        "channels_sha256": hashlib.sha256(ch_bytes).hexdigest(),
        "channels_url": "https://raw.githubusercontent.com/danceInTheGame/wan_project/main/updates/channels_tvgarden.json",
    }
    (updates_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    # 2. Rassemble les fichiers Web TV
    out_dir = ROOT / "build" / "smart_tv"
    out_dir.mkdir(parents=True, exist_ok=True)
    web_dir = ROOT / "smart_tv" / "web_tv"
    icon_bytes = (ROOT / "assets" / "wan_icon.png").read_bytes()
    web_files: dict[str, bytes] = {
        "index.html": (web_dir / "index.html").read_bytes(),
        "styles.css": (web_dir / "styles.css").read_bytes(),
        "app.js": (web_dir / "app.js").read_bytes(),
        "channels_tvgarden.json": ch_bytes,
        "icon.png": icon_bytes,
    }

    # 3. Paquet universel Web TV (.zip)
    web_zip = out_dir / "wan-smarttv-web.zip"
    with zipfile.ZipFile(web_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in web_files.items():
            zf.writestr(name, data)

    # 4. Paquet Samsung Tizen (.wgt)
    tizen_wgt = out_dir / "wan-tizen-tv.wgt"
    tizen_cfg = (ROOT / "smart_tv" / "tizen" / "config.xml").read_bytes()
    with zipfile.ZipFile(tizen_wgt, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("config.xml", tizen_cfg)
        for name, data in web_files.items():
            zf.writestr(name, data)

    # 5. Paquet LG webOS (.ipk)
    webos_ipk = out_dir / "wan-webos-tv.ipk"
    appinfo = (ROOT / "smart_tv" / "webos" / "appinfo.json").read_bytes()
    webos_files = dict(web_files)
    webos_files["appinfo.json"] = appinfo
    webos_files["largeIcon.png"] = icon_bytes

    app_prefix = "usr/palm/applications/com.witv.wan"
    data_tar = _tar_gz_bytes(
        [(f"{app_prefix}/{name}", data, 0o644) for name, data in webos_files.items()]
    )
    control_txt = (
        "Package: com.witv.wan\n"
        "Version: 1.0.1\n"
        "Section: misc\n"
        "Priority: optional\n"
        "Architecture: all\n"
        "Maintainer: Wan <contactdanceinthegame.com>\n"
        "Description: Wan Smart TV pour LG webOS\n"
        f"Installed-Size: {sum(len(v) for v in webos_files.values()) // 1024}\n"
    ).encode("utf-8")
    control_tar = _tar_gz_bytes([("./control", control_txt, 0o644)])
    _make_ar_archive(
        [
            ("debian-binary", b"2.0\n"),
            ("control.tar.gz", control_tar),
            ("data.tar.gz", data_tar),
        ],
        webos_ipk,
    )

    for p in (web_zip, tizen_wgt, webos_ipk):
        sha = hashlib.sha256(p.read_bytes()).hexdigest()
        print(f"Built {p.name}: {p.stat().st_size} bytes (sha256={sha})")


if __name__ == "__main__":
    main()
