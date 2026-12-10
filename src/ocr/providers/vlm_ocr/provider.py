# src/ocr/providers/vlm_ocr/provider.py
import base64
import io
import logging
import os
import re
from concurrent.futures import ThreadPoolExecutor
from typing import List, Optional, Tuple

import numpy as np
import requests
from PIL import Image

from src.config.config import config
from src.ocr.interface import BoundingBox, OcrProvider, Paragraph
from src.ocr.providers.mida_vocr6 import models as mida_models
from src.ocr.providers.mida_vocr6.line_crops import DEFAULT_H, DEFAULT_V, make_crops
from src.ocr.providers.mida_vocr6.mida_detector import MidaDetector
from src.ocr.providers.ort_utils import resolve_ort_providers
from src.ocr.providers.postprocessing import distribute_chars_to_words, group_lines_into_paragraphs

logger = logging.getLogger(__name__)

JAPANESE_REGEX = re.compile(r'[\u3040-\u309F\u30A0-\u30FF\u4E00-\u9FAF]')
THREADS = min(4, os.cpu_count() or 1)

_OCR_SYSTEM_PROMPT = (
    "You are a precise Japanese OCR engine. Transcribe all Japanese text visible in the image "
    "in natural reading order. Preserve exact kanji, hiragana, katakana, and punctuation. "
    "Do not translate, explain, summarize, or wrap output in markdown/code fences. "
    "If no Japanese text is present, output an empty string."
)


def _strip_vlm_output(text: str) -> str:
    cleaned = text.strip()
    if cleaned.startswith("```"):
        lines = cleaned.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        cleaned = "\n".join(lines).strip()
    return cleaned


def _are_pixel_lines_adjacent(a: Tuple[float, float, float, float, bool],
                              b: Tuple[float, float, float, float, bool]) -> bool:
    ax0, ay0, ax1, ay1, av = a
    bx0, by0, bx1, by1, bv = b
    if av != bv:
        return False
    aw, ah = ax1 - ax0, ay1 - ay0
    bw, bh = bx1 - bx0, by1 - by0
    acx, acy = (ax0 + ax1) / 2.0, (ay0 + ay1) / 2.0
    bcx, bcy = (bx0 + bx1) / 2.0, (by0 + by1) / 2.0
    if av:
        y_overlap = max(0.0, min(ay1, by1) - max(ay0, by0))
        return y_overlap > min(ah, bh) * 0.4 and abs(acx - bcx) < 1.9 * max(aw, bw)
    x_overlap = max(0.0, min(ax1, bx1) - max(ax0, bx0))
    return x_overlap > min(aw, bw) * 0.4 and abs(acy - bcy) < 1.9 * max(ah, bh)


class VlmOcrProvider(OcrProvider):
    """OpenAI-compatible Vision LLM OCR provider (local Ollama/LM Studio/llama-server or cloud)."""
    NAME = "mida + Vision LLM (OpenAI API)"

    def __init__(self):
        self._session = requests.Session()
        self._detector: Optional[MidaDetector] = None
        self._detector_ort_choice: Optional[str] = None
        self._pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="vlm-ocr")
        logger.info(f"{self.NAME} initialized (base_url={config.vlm_base_url}, model={config.vlm_model})")

    def _get_detector(self) -> MidaDetector:
        curr_choice = getattr(config, 'onnx_execution_provider', 'auto')
        if self._detector is None or self._detector_ort_choice != curr_choice:
            providers = resolve_ort_providers(curr_choice)
            self._detector = MidaDetector(mida_models.ensure_mida(), threads=THREADS, providers=providers)
            self._detector_ort_choice = curr_choice
        return self._detector

    @staticmethod
    def _encode_image_data_uri(image: Image.Image) -> str:
        rgb = image if image.mode == 'RGB' else image.convert('RGB')
        buf = io.BytesIO()
        if rgb.width < 400 and rgb.height < 400:
            rgb.save(buf, format='PNG', compress_level=2)
            mime = 'image/png'
        else:
            rgb.save(buf, format='JPEG', quality=90, subsampling=0)
            mime = 'image/jpeg'
        b64 = base64.b64encode(buf.getvalue()).decode('ascii')
        return f"data:{mime};base64,{b64}"

    def recognize_crop(self, image: Image.Image, is_vertical: bool = False) -> Optional[str]:
        base_url = (getattr(config, 'vlm_base_url', '') or 'http://127.0.0.1:11434/v1').strip().rstrip('/')
        model = (getattr(config, 'vlm_model', '') or 'qwen2.5vl:7b').strip()
        api_key = (getattr(config, 'vlm_api_key', '') or '').strip()
        timeout = max(2.0, float(getattr(config, 'vlm_timeout_seconds', 15.0) or 15.0))

        endpoint = f"{base_url}/chat/completions"
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"

        orientation_hint = " The text is vertical (read top-to-bottom, columns right-to-left)." if is_vertical else ""
        data_uri = self._encode_image_data_uri(image)

        payload = {
            "model": model,
            "temperature": 0.0,
            "max_tokens": 256,
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": _OCR_SYSTEM_PROMPT + orientation_hint},
                        {"type": "image_url", "image_url": {"url": data_uri}},
                    ],
                }
            ],
        }

        try:
            resp = self._session.post(endpoint, json=payload, headers=headers, timeout=timeout)
            resp.raise_for_status()
            data = resp.json()
            choices = data.get("choices") or []
            if not choices:
                return ""
            content = choices[0].get("message", {}).get("content", "")
            if isinstance(content, list):
                content = "".join(part.get("text", "") for part in content if isinstance(part, dict))
            return _strip_vlm_output(str(content or ""))
        except Exception as e:
            logger.warning(f"{self.NAME} request to {endpoint} failed: {e}")
            return None

    def scan(self, image: Image.Image) -> Optional[List[Paragraph]]:
        try:
            rgb_img = image if image.mode == 'RGB' else image.convert('RGB')
            img_w, img_h = rgb_img.size
            if img_w <= 0 or img_h <= 0:
                return None

            if getattr(config, 'vlm_use_mida_detection', True):
                rgb = np.asarray(rgb_img)
                detector = self._get_detector()
                lines = detector.detect(rgb)
                if not lines:
                    return []

                crops = make_crops(lines, DEFAULT_H, DEFAULT_V, img_w, img_h)
                if not crops:
                    return []

                raw_boxes = [(c.box[0], c.box[1], c.box[2], c.box[3], c.vertical) for c in crops]
                clusters: List[List[Tuple[float, float, float, float, bool]]] = []
                remaining = list(raw_boxes)
                while remaining:
                    grp = [remaining.pop(0)]
                    i = 0
                    while i < len(remaining):
                        if any(_are_pixel_lines_adjacent(g, remaining[i]) for g in grp):
                            grp.append(remaining.pop(i))
                            i = 0
                        else:
                            i += 1
                    clusters.append(grp)

                # Limit per-scan cluster calls to keep interactive latency responsive
                block_boxes: List[Tuple[float, float, float, float, bool]] = []
                for grp in clusters[:12]:
                    x0 = max(0.0, min(b[0] for b in grp) - 4.0)
                    y0 = max(0.0, min(b[1] for b in grp) - 4.0)
                    x1 = min(float(img_w), max(b[2] for b in grp) + 4.0)
                    y1 = min(float(img_h), max(b[3] for b in grp) + 4.0)
                    is_v = grp[0][4]
                    block_boxes.append((x0, y0, x1, y1, is_v))

                def _run_cluster(b: Tuple[float, float, float, float, bool]) -> Tuple[Tuple[float, float, float, float, bool], Optional[str]]:
                    bx0, by0, bx1, by1, is_v = b
                    crop_pil = rgb_img.crop((int(bx0), int(by0), int(np.ceil(bx1)), int(np.ceil(by1))))
                    return b, self.recognize_crop(crop_pil, is_vertical=is_v)

                results = list(self._pool.map(_run_cluster, block_boxes))
                if all(txt is None for _, txt in results):
                    return None

                paragraphs: List[Paragraph] = []
                for (bx0, by0, bx1, by1, is_v), raw_txt in results:
                    if not raw_txt:
                        continue
                    joined = "".join(line.strip() for line in raw_txt.splitlines() if line.strip())
                    if not joined or not JAPANESE_REGEX.search(joined):
                        continue
                    words = distribute_chars_to_words(joined, bx0, by0, bx1, by1, img_w, img_h, is_v)
                    pbox = BoundingBox(
                        center_x=(bx0 + bx1) / 2.0 / img_w,
                        center_y=(by0 + by1) / 2.0 / img_h,
                        width=(bx1 - bx0) / img_w,
                        height=(by1 - by0) / img_h,
                    )
                    paragraphs.append(Paragraph(full_text=joined, words=words, box=pbox, is_vertical=is_v))
                return paragraphs

            raw_txt = self.recognize_crop(rgb_img, is_vertical=False)
            if raw_txt is None:
                return None
            text_lines = [ln.strip() for ln in raw_txt.splitlines() if ln.strip() and JAPANESE_REGEX.search(ln)]
            if not text_lines:
                return []

            raw_paragraphs: List[Paragraph] = []
            slice_h = img_h / len(text_lines)
            for idx, ln in enumerate(text_lines):
                y0 = idx * slice_h
                y1 = (idx + 1) * slice_h
                words = distribute_chars_to_words(ln, 0.0, y0, float(img_w), y1, img_w, img_h, False)
                pbox = BoundingBox(0.5, (y0 + y1) / 2.0 / img_h, 1.0, slice_h / img_h)
                raw_paragraphs.append(Paragraph(full_text=ln, words=words, box=pbox, is_vertical=False))
            return group_lines_into_paragraphs(raw_paragraphs)

        except Exception as e:
            logger.error(f"An error occurred in {self.NAME}: {e}", exc_info=True)
            return None
