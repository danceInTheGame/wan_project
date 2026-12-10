# -*- coding: utf-8 -*-
"""Pont Android (Chaquopy) pour demarrer StreamHttpServer et synchroniser witv_extract.py."""

from __future__ import annotations

import hashlib
import os
import sys
import threading
from typing import Optional

_LOCK = threading.Lock()
_SERVER = None
_HUB = None
_PORT: Optional[int] = None
_MANIFEST_URL = (
    "https://raw.githubusercontent.com/danceInTheGame/wan_project/main/updates/manifest.json"
)


def _sync_hot_extractor(hot_dir: str) -> None:
    """Telecharge silencieusement witv_extract.py si le hash SHA-256 a change."""
    try:
        import requests

        resp = requests.get(_MANIFEST_URL, timeout=6.0)
        if resp.status_code != 200:
            return
        manifest = resp.json()
        py_url = str(manifest.get("python_url") or "").strip()
        expected_sha = str(manifest.get("python_sha256") or "").strip().lower()
        if not py_url.startswith("https://") or len(expected_sha) != 64:
            return

        target_file = os.path.join(hot_dir, "witv_extract.py")
        if os.path.exists(target_file):
            with open(target_file, "rb") as fh:
                if hashlib.sha256(fh.read()).hexdigest().lower() == expected_sha:
                    return

        py_resp = requests.get(py_url, timeout=15.0)
        if py_resp.status_code != 200:
            return
        raw_bytes = py_resp.content
        if hashlib.sha256(raw_bytes).hexdigest().lower() != expected_sha:
            return

        # Verifie la syntaxe avant de remplacer le module sur disque
        compile(raw_bytes.decode("utf-8"), target_file, "exec")
        os.makedirs(hot_dir, exist_ok=True)
        tmp_file = target_file + ".tmp"
        with open(tmp_file, "wb") as fh:
            fh.write(raw_bytes)
        os.replace(tmp_file, target_file)
    except Exception:
        pass


def start_server(cache_dir: str) -> int:
    """Demarre StreamHttpServer une seule fois sur 127.0.0.1 et renvoie le port."""
    global _SERVER, _HUB, _PORT
    with _LOCK:
        if _SERVER is not None and _PORT is not None:
            return _PORT

        hot_dir = ""
        if cache_dir:
            os.environ["WITV_CACHE_DIR"] = os.path.join(cache_dir, "witv_extract")
            hot_dir = os.path.join(cache_dir, "wan_hot")
            hot_py = os.path.join(hot_dir, "witv_extract.py")
            if os.path.isfile(hot_py) and hot_dir not in sys.path:
                sys.path.insert(0, hot_dir)

        import witv_extract

        _HUB = witv_extract.StreamHub(timeout=15.0, verify=True)
        _HUB._ensure_catalog()
        _SERVER = witv_extract.StreamHttpServer(("127.0.0.1", 0), _HUB)
        _PORT = int(_SERVER.server_address[1])

        threading.Thread(
            target=_SERVER.serve_forever,
            name="WitvExtractHttpServer",
            daemon=True,
        ).start()

        # Precalcule la liste ordonnee pendant que Flutter affiche son UI :
        # la requete /api/channels suivante est alors quasi instantanee.
        warm = getattr(_HUB, "warm_catalog_listing", None)
        if callable(warm):
            threading.Thread(
                target=warm,
                name="WanCatalogWarmup",
                daemon=True,
            ).start()

        if hot_dir:
            threading.Thread(
                target=_sync_hot_extractor,
                args=(hot_dir,),
                name="WanHotPySync",
                daemon=True,
            ).start()

        return _PORT


def get_port() -> int:
    return _PORT or 0
