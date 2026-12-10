# src/ocr/providers/oneocr/provider.py
import ctypes
import glob
import logging
import os
import re
import shutil
import threading
import winreg
from ctypes import POINTER, Structure, byref, c_char_p, c_float, c_int32, c_int64, c_ubyte
from pathlib import Path
from typing import List, Optional, Tuple

import numpy as np
from PIL import Image

from src.ocr.interface import BoundingBox, OcrProvider, Paragraph, Word
from src.ocr.providers.postprocessing import group_lines_into_paragraphs

logger = logging.getLogger(__name__)

JAPANESE_REGEX = re.compile(r'[\u3040-\u309F\u30A0-\u30FF\u4E00-\u9FAF]')
MODEL_KEY = b'kj)TGtrK>f]b[Piow.gU+nC@s""""""4'
REQUIRED_FILES = ('oneocr.dll', 'oneocr.onemodel', 'onnxruntime.dll')


class ImageStructure(Structure):
    _fields_ = [
        ('type', c_int32),
        ('width', c_int32),
        ('height', c_int32),
        ('_reserved', c_int32),
        ('step_size', c_int64),
        ('data_ptr', POINTER(c_ubyte)),
    ]


class OneOcrBoundingBox(Structure):
    _fields_ = [
        ('x1', c_float),
        ('y1', c_float),
        ('x2', c_float),
        ('y2', c_float),
        ('x3', c_float),
        ('y3', c_float),
        ('x4', c_float),
        ('y4', c_float),
    ]


def _get_cache_dir() -> Path:
    return Path.home() / '.cache' / 'meikipop' / 'models' / 'oneocr'


def _find_snipping_tool_dir() -> Optional[Path]:
    key_path = r'Software\Classes\Local Settings\Software\Microsoft\Windows\CurrentVersion\AppModel\Repository\Packages'
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, key_path) as k:
            idx = 0
            while True:
                try:
                    sub = winreg.EnumKey(k, idx)
                    idx += 1
                    if sub.startswith('Microsoft.ScreenSketch_'):
                        with winreg.OpenKey(k, sub) as sk:
                            root, _ = winreg.QueryValueEx(sk, 'PackageRootFolder')
                            candidate = Path(root) / 'SnippingTool'
                            if all((candidate / f).is_file() for f in REQUIRED_FILES):
                                return candidate
                except OSError:
                    break
    except OSError:
        pass

    for root in glob.glob(r'C:\Program Files\WindowsApps\Microsoft.ScreenSketch_*\SnippingTool'):
        candidate = Path(root)
        if all((candidate / f).is_file() for f in REQUIRED_FILES):
            return candidate
    return None


def _ensure_cached_oneocr_files() -> Path:
    cache_dir = _get_cache_dir()
    if all((cache_dir / f).is_file() for f in REQUIRED_FILES):
        return cache_dir

    src_dir = _find_snipping_tool_dir()
    if src_dir is None:
        raise RuntimeError(
            "Windows 11 Snipping Tool OneOCR files (oneocr.dll, oneocr.onemodel, onnxruntime.dll) "
            "could not be found on this system."
        )

    cache_dir.mkdir(parents=True, exist_ok=True)
    for fname in REQUIRED_FILES:
        src_file = src_dir / fname
        dst_file = cache_dir / fname
        if not dst_file.is_file() or dst_file.stat().st_size != src_file.stat().st_size:
            tmp_file = cache_dir / f'{fname}.part'
            with open(src_file, 'rb') as sf, open(tmp_file, 'wb') as df:
                shutil.copyfileobj(sf, df, length=1024 * 1024)
            os.replace(tmp_file, dst_file)
    logger.info(f"Copied OneOCR runtime files to {cache_dir}")
    return cache_dir


class OneOcrProvider(OcrProvider):
    """Windows 11 local OneOCR engine backed by Snipping Tool's oneocr.dll."""
    NAME = "OneOCR (Windows 11 local)"

    def __init__(self):
        self._lock = threading.Lock()
        self._dll = None
        self._dll_dir_handle = None
        self._init_options = c_int64(0)
        self._pipeline = c_int64(0)
        self._process_options = c_int64(0)
        self._init_engine()

    def _init_engine(self):
        cache_dir = _ensure_cached_oneocr_files()
        dll_path = cache_dir / 'oneocr.dll'
        model_path = cache_dir / 'oneocr.onemodel'

        self._dll_dir_handle = os.add_dll_directory(str(cache_dir))
        dll = ctypes.WinDLL(str(dll_path))
        self._dll = dll

        dll.CreateOcrInitOptions.argtypes = [POINTER(c_int64)]
        dll.CreateOcrInitOptions.restype = c_int64

        dll.OcrInitOptionsSetUseModelDelayLoad.argtypes = [c_int64, c_ubyte]
        dll.OcrInitOptionsSetUseModelDelayLoad.restype = c_int64

        dll.CreateOcrPipeline.argtypes = [c_char_p, c_char_p, c_int64, POINTER(c_int64)]
        dll.CreateOcrPipeline.restype = c_int64

        dll.CreateOcrProcessOptions.argtypes = [POINTER(c_int64)]
        dll.CreateOcrProcessOptions.restype = c_int64

        dll.OcrProcessOptionsSetMaxRecognitionLineCount.argtypes = [c_int64, c_int64]
        dll.OcrProcessOptionsSetMaxRecognitionLineCount.restype = c_int64

        dll.RunOcrPipeline.argtypes = [c_int64, POINTER(ImageStructure), c_int64, POINTER(c_int64)]
        dll.RunOcrPipeline.restype = c_int64

        dll.GetOcrLineCount.argtypes = [c_int64, POINTER(c_int64)]
        dll.GetOcrLineCount.restype = c_int64

        dll.GetOcrLine.argtypes = [c_int64, c_int64, POINTER(c_int64)]
        dll.GetOcrLine.restype = c_int64

        dll.GetOcrLineContent.argtypes = [c_int64, POINTER(c_char_p)]
        dll.GetOcrLineContent.restype = c_int64

        dll.GetOcrLineBoundingBox.argtypes = [c_int64, POINTER(POINTER(OneOcrBoundingBox))]
        dll.GetOcrLineBoundingBox.restype = c_int64

        dll.GetOcrLineWordCount.argtypes = [c_int64, POINTER(c_int64)]
        dll.GetOcrLineWordCount.restype = c_int64

        get_word_fn = getattr(dll, 'GetOcrWord', None) or getattr(dll, 'GetOcrLineWord')
        get_word_fn.argtypes = [c_int64, c_int64, POINTER(c_int64)]
        get_word_fn.restype = c_int64
        self._get_word_fn = get_word_fn

        dll.GetOcrWordContent.argtypes = [c_int64, POINTER(c_char_p)]
        dll.GetOcrWordContent.restype = c_int64

        dll.GetOcrWordBoundingBox.argtypes = [c_int64, POINTER(POINTER(OneOcrBoundingBox))]
        dll.GetOcrWordBoundingBox.restype = c_int64

        dll.ReleaseOcrResult.argtypes = [c_int64]
        dll.ReleaseOcrResult.restype = None

        dll.ReleaseOcrInitOptions.argtypes = [c_int64]
        dll.ReleaseOcrInitOptions.restype = None

        dll.ReleaseOcrPipeline.argtypes = [c_int64]
        dll.ReleaseOcrPipeline.restype = None

        dll.ReleaseOcrProcessOptions.argtypes = [c_int64]
        dll.ReleaseOcrProcessOptions.restype = None

        res = dll.CreateOcrInitOptions(byref(self._init_options))
        if res != 0:
            raise RuntimeError(f"CreateOcrInitOptions failed with code {res}")

        res = dll.OcrInitOptionsSetUseModelDelayLoad(self._init_options, c_ubyte(0))
        if res != 0:
            raise RuntimeError(f"OcrInitOptionsSetUseModelDelayLoad failed with code {res}")

        res = dll.CreateOcrPipeline(
            str(model_path).encode('utf-8'),
            MODEL_KEY,
            self._init_options,
            byref(self._pipeline),
        )
        if res != 0:
            raise RuntimeError(f"CreateOcrPipeline failed with code {res}")

        res = dll.CreateOcrProcessOptions(byref(self._process_options))
        if res != 0:
            raise RuntimeError(f"CreateOcrProcessOptions failed with code {res}")

        res = dll.OcrProcessOptionsSetMaxRecognitionLineCount(self._process_options, c_int64(1000))
        if res != 0:
            raise RuntimeError(f"OcrProcessOptionsSetMaxRecognitionLineCount failed with code {res}")

        logger.info(f"{self.NAME} initialized successfully from {cache_dir}")

    def __del__(self):
        dll = getattr(self, '_dll', None)
        if dll is not None:
            for attr, fn_name in (
                ('_process_options', 'ReleaseOcrProcessOptions'),
                ('_pipeline', 'ReleaseOcrPipeline'),
                ('_init_options', 'ReleaseOcrInitOptions'),
            ):
                handle = getattr(self, attr, None)
                if handle and handle.value:
                    try:
                        getattr(dll, fn_name)(handle)
                        handle.value = 0
                    except Exception:
                        pass
        handle = getattr(self, '_dll_dir_handle', None)
        if handle is not None:
            try:
                handle.close()
            except Exception:
                pass
            self._dll_dir_handle = None

    @staticmethod
    def _quad_to_norm_and_px(quad: OneOcrBoundingBox, img_w: int, img_h: int) -> Tuple[BoundingBox, float, float]:
        xs = (quad.x1, quad.x2, quad.x3, quad.x4)
        ys = (quad.y1, quad.y2, quad.y3, quad.y4)
        min_x = max(0.0, min(xs))
        max_x = min(float(img_w), max(xs))
        min_y = max(0.0, min(ys))
        max_y = min(float(img_h), max(ys))
        px_w = max(0.0, max_x - min_x)
        px_h = max(0.0, max_y - min_y)
        bbox = BoundingBox(
            center_x=((min_x + max_x) / 2.0) / img_w,
            center_y=((min_y + max_y) / 2.0) / img_h,
            width=px_w / img_w,
            height=px_h / img_h,
        )
        return bbox, px_w, px_h

    def scan(self, image: Image.Image) -> Optional[List[Paragraph]]:
        try:
            rgba = image if image.mode == 'RGBA' else image.convert('RGBA')
            img_w, img_h = rgba.size
            if img_w <= 0 or img_h <= 0:
                return None

            arr = np.asarray(rgba)
            bgra = np.ascontiguousarray(arr[:, :, [2, 1, 0, 3]], dtype=np.uint8)
            img_struct = ImageStructure(
                type=3,
                width=img_w,
                height=img_h,
                _reserved=0,
                step_size=img_w * 4,
                data_ptr=bgra.ctypes.data_as(POINTER(c_ubyte)),
            )

            dll = self._dll
            ocr_result = c_int64(0)
            lines: List[Paragraph] = []

            with self._lock:
                res = dll.RunOcrPipeline(self._pipeline, byref(img_struct), self._process_options, byref(ocr_result))
                if res != 0:
                    logger.error(f"{self.NAME} RunOcrPipeline failed with code {res}")
                    return None
                try:
                    line_count = c_int64(0)
                    dll.GetOcrLineCount(ocr_result, byref(line_count))

                    for i in range(line_count.value):
                        line_handle = c_int64(0)
                        if dll.GetOcrLine(ocr_result, c_int64(i), byref(line_handle)) != 0 or not line_handle.value:
                            continue

                        line_text_ptr = c_char_p()
                        dll.GetOcrLineContent(line_handle, byref(line_text_ptr))
                        raw_text = line_text_ptr.value.decode('utf-8', errors='replace').strip() if line_text_ptr.value else ''
                        if not raw_text or not JAPANESE_REGEX.search(raw_text):
                            continue

                        line_box_ptr = POINTER(OneOcrBoundingBox)()
                        dll.GetOcrLineBoundingBox(line_handle, byref(line_box_ptr))
                        if not line_box_ptr:
                            continue
                        line_bbox, line_px_w, line_px_h = self._quad_to_norm_and_px(line_box_ptr.contents, img_w, img_h)
                        is_vertical = line_px_w * 1.5 < line_px_h

                        word_count = c_int64(0)
                        dll.GetOcrLineWordCount(line_handle, byref(word_count))
                        words: List[Word] = []
                        word_texts: List[str] = []
                        for j in range(word_count.value):
                            word_handle = c_int64(0)
                            if self._get_word_fn(line_handle, c_int64(j), byref(word_handle)) != 0 or not word_handle.value:
                                continue
                            word_text_ptr = c_char_p()
                            dll.GetOcrWordContent(word_handle, byref(word_text_ptr))
                            w_text = word_text_ptr.value.decode('utf-8', errors='replace').strip() if word_text_ptr.value else ''
                            if not w_text:
                                continue
                            word_box_ptr = POINTER(OneOcrBoundingBox)()
                            dll.GetOcrWordBoundingBox(word_handle, byref(word_box_ptr))
                            if not word_box_ptr:
                                continue
                            w_bbox, _, _ = self._quad_to_norm_and_px(word_box_ptr.contents, img_w, img_h)
                            words.append(Word(text=w_text, separator='', box=w_bbox))
                            word_texts.append(w_text)

                        full_text = ''.join(word_texts) if words else raw_text
                        if not words:
                            words = [Word(text=full_text, separator='', box=line_bbox)]

                        lines.append(Paragraph(
                            full_text=full_text,
                            words=words,
                            box=line_bbox,
                            is_vertical=is_vertical,
                        ))
                finally:
                    if ocr_result.value:
                        dll.ReleaseOcrResult(ocr_result)

            return group_lines_into_paragraphs(lines)
        except Exception as e:
            logger.error(f"An error occurred in {self.NAME}: {e}", exc_info=True)
            return None

    def recognize_crop(self, image: Image.Image, is_vertical: bool = False) -> Optional[str]:
        paragraphs = self.scan(image)
        if paragraphs is None:
            return None
        return ''.join(p.full_text for p in paragraphs if p.full_text)
