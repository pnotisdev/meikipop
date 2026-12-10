# src/ocr/providers/mida_mangaocr/recognizer.py
import logging
import os
import re
import threading
from pathlib import Path
from typing import List, Optional

import numpy as np
import onnxruntime as ort
from PIL import Image

logger = logging.getLogger(__name__)

BOS_TOKEN_ID = 2
EOS_TOKEN_ID = 3
PAD_TOKEN_ID = 0
SPECIAL_MAX_ID = 4


class MangaOcrOnnxRecognizer:
    """Pure ONNX Runtime inference for manga-ocr-2025-onnx (no torch/transformers)."""

    def __init__(self, encoder_path: Path, decoder_path: Path, vocab_path: Path,
                 providers: Optional[List[str]] = None, threads: Optional[int] = None):
        n_threads = threads or min(4, os.cpu_count() or 1)
        so = ort.SessionOptions()
        so.intra_op_num_threads = max(1, n_threads)
        so.inter_op_num_threads = 1
        so.log_severity_level = 3
        so.add_session_config_entry("session.intra_op.allow_spinning", "0")
        so.add_session_config_entry("session.inter_op.allow_spinning", "0")

        eps = providers or ["CPUExecutionProvider"]
        self.encoder = ort.InferenceSession(str(encoder_path), so, providers=eps)
        self.decoder = ort.InferenceSession(str(decoder_path), so, providers=eps)

        self.enc_in_name = self.encoder.get_inputs()[0].name
        self.enc_out_name = self.encoder.get_outputs()[0].name
        self.dec_input_names = {inp.name for inp in self.decoder.get_inputs()}
        self.dec_out_name = self.decoder.get_outputs()[0].name

        self.vocab: List[str] = vocab_path.read_text(encoding="utf-8").splitlines()
        self._lock = threading.Lock()
        logger.info(f"MangaOcrOnnxRecognizer loaded on {self.encoder.get_providers()[0]}")

    @staticmethod
    def preprocess(image: Image.Image) -> np.ndarray:
        img = image.convert("L").convert("RGB").resize((224, 224), Image.Resampling.BILINEAR)
        arr = (np.asarray(img, dtype=np.float32) / 255.0 - 0.5) / 0.5
        return np.ascontiguousarray(arr.transpose(2, 0, 1)[None])

    def _decode_ids(self, token_ids: List[int]) -> str:
        parts = []
        for tid in token_ids:
            if tid <= SPECIAL_MAX_ID or tid >= len(self.vocab):
                continue
            tok = self.vocab[tid]
            if tok.startswith("##"):
                tok = tok[2:]
            parts.append(tok)
        text = "".join(parts)
        text = re.sub(r"\s+", "", text)
        text = text.replace("...", "…")
        return text

    def recognize(self, image: Image.Image, max_length: int = 80) -> str:
        pixel_values = self.preprocess(image)
        with self._lock:
            enc_hidden = self.encoder.run([self.enc_out_name], {self.enc_in_name: pixel_values})[0]
            enc_mask = np.ones((1, enc_hidden.shape[1]), dtype=np.int64) if "encoder_attention_mask" in self.dec_input_names else None

            token_ids: List[int] = [BOS_TOKEN_ID]
            repeat_count = 0
            last_token = -1

            for _ in range(max_length):
                feeds = {
                    "input_ids": np.asarray([token_ids], dtype=np.int64),
                    "encoder_hidden_states": enc_hidden,
                }
                if enc_mask is not None:
                    feeds["encoder_attention_mask"] = enc_mask

                logits = self.decoder.run([self.dec_out_name], feeds)[0]
                next_id = int(np.argmax(logits[0, -1]))
                if next_id in (EOS_TOKEN_ID, PAD_TOKEN_ID):
                    break

                if next_id == last_token:
                    repeat_count += 1
                    if repeat_count > 8:
                        break
                else:
                    last_token = next_id
                    repeat_count = 1

                token_ids.append(next_id)

        return self._decode_ids(token_ids)
