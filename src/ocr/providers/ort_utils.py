# src/ocr/providers/ort_utils.py
import logging
from typing import List, Optional

import onnxruntime as ort

from src.config.config import config

logger = logging.getLogger(__name__)

ORT_PROVIDER_CHOICES = ['auto', 'cpu', 'cuda', 'directml']


def resolve_ort_providers(configured: Optional[str] = None) -> List[str]:
    """Resolves the ordered list of ONNX Runtime execution providers from config.

    'auto' selects CUDA if available and falls back to CPU (avoiding DirectML on
    integrated GPUs where single-frame latency is typically worse than CPU).
    """
    choice = (configured if configured is not None else getattr(config, 'onnx_execution_provider', 'auto')).strip().lower()
    avail = ort.get_available_providers()

    if choice == 'cpu':
        return ['CPUExecutionProvider'] if 'CPUExecutionProvider' in avail else avail

    if choice == 'cuda':
        if 'CUDAExecutionProvider' in avail:
            return ['CUDAExecutionProvider', 'CPUExecutionProvider']
        logger.warning("ONNX execution provider 'cuda' requested, but CUDAExecutionProvider is unavailable. Falling back to CPU.")
        return ['CPUExecutionProvider'] if 'CPUExecutionProvider' in avail else avail

    if choice == 'directml':
        if 'DmlExecutionProvider' in avail:
            return ['DmlExecutionProvider', 'CPUExecutionProvider']
        logger.warning("ONNX execution provider 'directml' requested, but DmlExecutionProvider is unavailable. Falling back to CPU.")
        return ['CPUExecutionProvider'] if 'CPUExecutionProvider' in avail else avail

    if choice != 'auto':
        logger.warning(f"Unknown onnx_execution_provider '{choice}', using 'auto'.")

    if 'CUDAExecutionProvider' in avail:
        return ['CUDAExecutionProvider', 'CPUExecutionProvider']
    return ['CPUExecutionProvider'] if 'CPUExecutionProvider' in avail else avail
