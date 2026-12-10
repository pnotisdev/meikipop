# src/ocr/providers/oneocr/__init__.py
import sys

if not sys.platform.startswith('win'):
    raise ImportError("OneOCR is only available on Windows 11")

from .provider import OneOcrProvider

__all__ = ['OneOcrProvider']
