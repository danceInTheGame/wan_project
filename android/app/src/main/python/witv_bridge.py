# -*- coding: utf-8 -*-
"""Pont Android (Chaquopy) pour demarrer le serveur HTTP/HLS de witv_extract."""

from __future__ import annotations

import os
import threading
from typing import Optional

_LOCK = threading.Lock()
_SERVER = None
_HUB = None
_PORT: Optional[int] = None


def start_server(cache_dir: str) -> int:
    """Demarre StreamHttpServer une seule fois sur 127.0.0.1 et renvoie le port."""
    global _SERVER, _HUB, _PORT
    with _LOCK:
        if _SERVER is not None and _PORT is not None:
            return _PORT

        if cache_dir:
            os.environ["WITV_CACHE_DIR"] = os.path.join(cache_dir, "witv_extract")

        import witv_extract

        _HUB = witv_extract.StreamHub(timeout=15.0, verify=True)
        _HUB._ensure_catalog()
        _SERVER = witv_extract.StreamHttpServer(("127.0.0.1", 0), _HUB)
        _PORT = int(_SERVER.server_address[1])

        thread = threading.Thread(
            target=_SERVER.serve_forever,
            name="WitvExtractHttpServer",
            daemon=True,
        )
        thread.start()
        return _PORT


def get_port() -> int:
    return _PORT or 0
