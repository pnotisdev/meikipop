# src/ocr/providers/mida_vocr6/provider.py
"""mida v2 line detection + VOCR6 recognition, fully local on the CPU. Horizontal lines are read by
VOCR6.2-L; vertical columns are rotated anticlockwise and read by VOCR6-V.
"""
import logging
import os
import re
from concurrent.futures import ThreadPoolExecutor
from typing import List, Optional

import numpy as np
import onnxruntime as ort
from PIL import Image

from src.ocr.interface import BoundingBox, OcrProvider, Paragraph, Word
from src.ocr.providers.ort_utils import resolve_ort_providers
from src.ocr.providers.postprocessing import group_lines_into_paragraphs
from . import models
from . import vocr_onnx as V
from .line_crops import DEFAULT_H, DEFAULT_V, LineCrop, cell_boxes, crop_image, make_crops
from .mida_detector import MidaDetector

logger = logging.getLogger(__name__)

JAPANESE_REGEX = re.compile(r'[\u3040-\u309F\u30A0-\u30FF\u4E00-\u9FAF]')

THREADS = min(4, os.cpu_count() or 1)


class MidaVocr6Provider(OcrProvider):
    NAME = "mida + VOCR6 (local)"

    def __init__(self):
        logger.info(f"initializing {self.NAME} provider...")
        providers = resolve_ort_providers()
        self.detector = MidaDetector(models.ensure_mida(), threads=THREADS, providers=providers)
        self.recognizer = V.Recognizer(models.ensure_vocr(), self._rec_options(), cal=V.CHARBOX_CAL, providers=providers)
        self.v_recognizer = V.Recognizer(models.ensure_vocr_v(), self._rec_options(), providers=providers)
        self._pool = ThreadPoolExecutor(max_workers=THREADS, thread_name_prefix="vocr-line")
        active = self.detector.sess.get_providers()[0]
        logger.info(f"{self.NAME} initialized with {THREADS} threads on {active}")

    @staticmethod
    def _rec_options():
        so = ort.SessionOptions()
        so.intra_op_num_threads = so.inter_op_num_threads = 1
        so.log_severity_level = 3
        so.add_session_config_entry("session.intra_op.allow_spinning", "0")
        return so

    def scan(self, image: Image.Image) -> Optional[List[Paragraph]]:
        try:
            rgb = np.asarray(image if image.mode == "RGB" else image.convert("RGB"))
            H, W = rgb.shape[:2]
            if W == 0 or H == 0:
                logger.error("invalid image dimensions received.")
                return None

            lines = self.detector.detect(rgb)
            crops = make_crops(lines, DEFAULT_H, DEFAULT_V, W, H)
            paragraphs = [p for p in self._pool.map(lambda crop: self._read_line(rgb, crop), crops) if p is not None]
            return group_lines_into_paragraphs(paragraphs)

        except Exception as e:
            logger.error(f"an error occurred in {self.NAME}: {e}", exc_info=True)
            return None

    def _read_line(self, rgb: np.ndarray, crop: LineCrop) -> Optional[Paragraph]:
        try:
            grey = V.grey_of(crop_image(rgb, crop))
            rec = self.v_recognizer if crop.vertical else self.recognizer
            chars = rec.read(grey, invert=V.line_dark(grey))
        except Exception as e:
            logger.warning(f"could not read the line at {crop.box}: {e}")
            return None

        words = [Word(text=c.text, separator="", box=_norm(*box, W=rgb.shape[1], H=rgb.shape[0]))
                 for c, box in zip(chars, cell_boxes(crop, [(c.x0, c.x1) for c in chars]))]
        full_text = "".join(c.text for c in chars)
        if not JAPANESE_REGEX.search(full_text):
            return None
        x0, y0, x1, y1 = crop.box
        return Paragraph(full_text=full_text, words=words, box=_norm(x0, y0, x1, y1, rgb.shape[1], rgb.shape[0]),
                         is_vertical=crop.vertical)


def _norm(x0: float, y0: float, x1: float, y1: float, W: int, H: int) -> BoundingBox:
    """A pixel box as a normalized meikipop BoundingBox (center and size, 0.0 to 1.0)."""
    return BoundingBox(center_x=(x0 + x1) / 2 / W, center_y=(y0 + y1) / 2 / H, width=(x1 - x0) / W,
                       height=(y1 - y0) / H)
