# src/ocr/providers/mida_mangaocr/provider.py
"""mida v2 line detection + manga-ocr-2025 ONNX recognition (pure onnxruntime, no PyTorch)."""
import logging
import math
import os
import re
from typing import List, Optional

import numpy as np
from PIL import Image

from src.ocr.interface import BoundingBox, OcrProvider, Paragraph
from src.ocr.providers.mida_vocr6 import models as mida_models
from src.ocr.providers.mida_vocr6.line_crops import DEFAULT_H, DEFAULT_V, make_crops
from src.ocr.providers.mida_vocr6.mida_detector import MidaDetector
from src.ocr.providers.ort_utils import resolve_ort_providers
from src.ocr.providers.postprocessing import distribute_chars_to_words, group_lines_into_paragraphs
from .models import ensure_manga_ocr_models
from .recognizer import MangaOcrOnnxRecognizer

logger = logging.getLogger(__name__)

JAPANESE_REGEX = re.compile(r'[\u3040-\u309F\u30A0-\u30FF\u4E00-\u9FAF]')
THREADS = min(4, os.cpu_count() or 1)


class MidaMangaOcrProvider(OcrProvider):
    NAME = "mida + manga-ocr (ONNX)"

    def __init__(self):
        logger.info(f"initializing {self.NAME} provider...")
        providers = resolve_ort_providers()
        self.detector = MidaDetector(mida_models.ensure_mida(), threads=THREADS, providers=providers)
        enc_p, dec_p, vocab_p = ensure_manga_ocr_models()
        self.recognizer = MangaOcrOnnxRecognizer(enc_p, dec_p, vocab_p, providers=providers, threads=THREADS)
        logger.info(f"{self.NAME} initialized cleanly")

    def recognize_crop(self, image: Image.Image, is_vertical: bool = False) -> Optional[str]:
        try:
            # manga-ocr handles both unrotated vertical and horizontal crops natively
            return self.recognizer.recognize(image)
        except Exception as e:
            logger.warning(f"{self.NAME} recognize_crop failed: {e}")
            return None

    def scan(self, image: Image.Image) -> Optional[List[Paragraph]]:
        try:
            rgb_img = image if image.mode == "RGB" else image.convert("RGB")
            img_w, img_h = rgb_img.size
            if img_w <= 0 or img_h <= 0:
                return None

            rgb = np.asarray(rgb_img)
            lines = self.detector.detect(rgb)
            crops = make_crops(lines, DEFAULT_H, DEFAULT_V, img_w, img_h)

            raw_paragraphs: List[Paragraph] = []
            for lc in crops:
                bx0, by0, bx1, by1 = lc.box
                x0 = max(0, int(math.floor(bx0)) - 2)
                y0 = max(0, int(math.floor(by0)) - 2)
                x1 = min(img_w, int(math.ceil(bx1)) + 2)
                y1 = min(img_h, int(math.ceil(by1)) + 2)
                if x1 <= x0 or y1 <= y0:
                    continue

                # Crop directly without rotating vertical text (manga-ocr natively reads both)
                crop_pil = Image.fromarray(rgb[y0:y1, x0:x1])
                text = self.recognizer.recognize(crop_pil)
                if not text or not JAPANESE_REGEX.search(text):
                    continue

                words = distribute_chars_to_words(text, bx0, by0, bx1, by1, img_w, img_h, lc.vertical)
                pbox = BoundingBox(
                    center_x=(bx0 + bx1) / 2.0 / img_w,
                    center_y=(by0 + by1) / 2.0 / img_h,
                    width=(bx1 - bx0) / img_w,
                    height=(by1 - by0) / img_h,
                )
                raw_paragraphs.append(Paragraph(full_text=text, words=words, box=pbox, is_vertical=lc.vertical))

            return group_lines_into_paragraphs(raw_paragraphs)
        except Exception as e:
            logger.error(f"An error occurred in {self.NAME}: {e}", exc_info=True)
            return None
