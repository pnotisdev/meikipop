# src/ocr/providers/mida_mangaocr/models.py
import logging
import os
import urllib.request
from pathlib import Path

logger = logging.getLogger(__name__)

REPO_BASE = "https://huggingface.co/l0wgear/manga-ocr-2025-onnx/resolve/main"
MODEL_DIR = Path.home() / ".cache" / "meikipop" / "models" / "manga_ocr_onnx"

FILES = (
    "encoder_model.onnx",
    "decoder_model.onnx",
    "vocab.txt",
)


def _download_file(filename: str) -> Path:
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    target = MODEL_DIR / filename
    if target.is_file() and target.stat().st_size > 0:
        return target

    url = f"{REPO_BASE}/{filename}"
    part = MODEL_DIR / f"{filename}.part"
    logger.info(f"Downloading {filename} from {url} -> {target} ...")
    req = urllib.request.Request(url, headers={"User-Agent": "meikipop"})
    with urllib.request.urlopen(req, timeout=120) as resp, open(part, "wb") as out:
        total = int(resp.headers.get("Content-Length") or 0)
        downloaded = 0
        last_pct = -10
        while True:
            chunk = resp.read(1024 * 256)
            if not chunk:
                break
            out.write(chunk)
            downloaded += len(chunk)
            if total > 0:
                pct = int(downloaded * 100 / total)
                if pct >= last_pct + 20:
                    last_pct = pct
                    logger.info(f"Downloading {filename}: {pct}% ({downloaded // (1024 * 1024)}/{total // (1024 * 1024)} MB)")
    os.replace(part, target)
    logger.info(f"Finished downloading {filename}")
    return target


def ensure_manga_ocr_models():
    """Ensures encoder_model.onnx, decoder_model.onnx, and vocab.txt exist locally."""
    return tuple(_download_file(name) for name in FILES)
