# src/ocr/hit_scan.py
from collections import OrderedDict
import logging
import math
import threading
from typing import List, Optional

from PIL import Image

from src.config.config import config
from src.gui.magpie_manager import magpie_manager
from src.ocr.interface import BoundingBox, Paragraph, OcrResultBundle
from src.ocr.providers.postprocessing import distribute_chars_to_words

logger = logging.getLogger(__name__)  # Get the logger


class HitScanner(threading.Thread):
    def __init__(self, shared_state, input_loop, screen_manager, ocr_processor=None):
        super().__init__(daemon=True, name="HitScanner")
        self.shared_state = shared_state
        self.input_loop = input_loop
        self.screen_manager = screen_manager
        self.ocr_processor = ocr_processor
        self._refined_cache = OrderedDict()
        self._two_pass_lock = threading.Lock()
        self._two_pass_timer: Optional[threading.Timer] = None
        self._two_pass_seq = 0

    def run(self):
        logger.debug("HitScanner thread started.")
        while self.shared_state.running:
            try:
                ocr_result = self.shared_state.hit_scan_queue.get()
                if not self.shared_state.running: break
                logger.debug("HitScanner: Triggered")
                hit_scan_result = self.hit_scan(ocr_result)
                self.shared_state.lookup_queue.put(hit_scan_result)
            except:
                logger.exception("An unexpected error occurred in the hit scan loop. Continuing...")
        with self._two_pass_lock:
            if self._two_pass_timer is not None:
                self._two_pass_timer.cancel()
        logger.debug("HitScanner thread stopped.")

    @staticmethod
    def _para_cache_key(bundle_id: int, box: BoundingBox):
        return (bundle_id, round(box.center_x, 5), round(box.center_y, 5), round(box.width, 5), round(box.height, 5))

    @staticmethod
    def _extract_furigana_hint(para: Paragraph, words: List, target_idx: int) -> Optional[str]:
        if not para.furigana_hints or not words:
            return None
        span_boxes = [w.box for w in words[target_idx:min(len(words), target_idx + 5)]]
        if para.is_vertical:
            span_lo = min(b.center_y - b.height / 2.0 for b in span_boxes)
            span_hi = max(b.center_y + b.height / 2.0 for b in span_boxes)
            anchor = words[target_idx].box.center_y
            best_hint = None
            best_dist = float('inf')
            for hb, htext in para.furigana_hints:
                h_lo = hb.center_y - hb.height / 2.0
                h_hi = hb.center_y + hb.height / 2.0
                if min(span_hi, h_hi) > max(span_lo, h_lo):
                    dist = abs(hb.center_y - anchor)
                    if dist < best_dist:
                        best_dist = dist
                        best_hint = htext
            return best_hint
        else:
            span_lo = min(b.center_x - b.width / 2.0 for b in span_boxes)
            span_hi = max(b.center_x + b.width / 2.0 for b in span_boxes)
            anchor = words[target_idx].box.center_x
            best_hint = None
            best_dist = float('inf')
            for hb, htext in para.furigana_hints:
                h_lo = hb.center_x - hb.width / 2.0
                h_hi = hb.center_x + hb.width / 2.0
                if min(span_hi, h_hi) > max(span_lo, h_lo):
                    dist = abs(hb.center_x - anchor)
                    if dist < best_dist:
                        best_dist = dist
                        best_hint = htext
            return best_hint

    def _schedule_two_pass(self, bundle_id: int, para: Paragraph, scan_geometry: tuple, raw_screenshot):
        delay_s = max(0.05, config.two_pass_delay_ms / 1000.0)
        with self._two_pass_lock:
            self._two_pass_seq += 1
            seq = self._two_pass_seq
            if self._two_pass_timer is not None:
                self._two_pass_timer.cancel()
            timer = threading.Timer(
                delay_s,
                self._run_two_pass,
                args=(seq, bundle_id, para, scan_geometry, raw_screenshot),
            )
            timer.daemon = True
            self._two_pass_timer = timer
            timer.start()

    def _cancel_two_pass(self):
        with self._two_pass_lock:
            self._two_pass_seq += 1
            if self._two_pass_timer is not None:
                self._two_pass_timer.cancel()
                self._two_pass_timer = None

    @staticmethod
    def _raw_to_pil(raw_screenshot) -> Optional[Image.Image]:
        if isinstance(raw_screenshot, Image.Image):
            return raw_screenshot if raw_screenshot.mode == "RGB" else raw_screenshot.convert("RGB")
        if hasattr(raw_screenshot, "bgra") and hasattr(raw_screenshot, "size"):
            return Image.frombytes("RGB", raw_screenshot.size, raw_screenshot.bgra, "raw", "BGRX")
        return None

    def _run_two_pass(self, seq: int, bundle_id: int, para: Paragraph, scan_geometry: tuple, raw_screenshot):
        if not self.shared_state.running or not self.ocr_processor:
            return
        with self._two_pass_lock:
            if seq != self._two_pass_seq:
                return
        try:
            pil_img = self._raw_to_pil(raw_screenshot)
            if pil_img is None:
                return
            img_w, img_h = pil_img.size
            if img_w <= 0 or img_h <= 0:
                return

            pad = 12
            b = para.box
            x0 = max(0, int(math.floor((b.center_x - b.width / 2.0) * img_w)) - pad)
            y0 = max(0, int(math.floor((b.center_y - b.height / 2.0) * img_h)) - pad)
            x1 = min(img_w, int(math.ceil((b.center_x + b.width / 2.0) * img_w)) + pad)
            y1 = min(img_h, int(math.ceil((b.center_y + b.height / 2.0) * img_h)) + pad)
            if x1 <= x0 or y1 <= y0:
                return

            crop = pil_img.crop((x0, y0, x1, y1))
            if config.upscale_small_regions and crop.width < 480 and crop.height < 240:
                crop = crop.resize((crop.width * 2, crop.height * 2), Image.Resampling.LANCZOS)

            backend = self.ocr_processor.get_precision_backend()
            if backend is None:
                return

            if hasattr(backend, "recognize_crop"):
                refined_text = backend.recognize_crop(crop, is_vertical=para.is_vertical)
            else:
                res = backend.scan(crop)
                refined_text = "".join(p.full_text for p in res) if res else None

            if not refined_text:
                return
            refined_text = "".join(line.strip() for line in refined_text.splitlines() if line.strip())
            if not refined_text or refined_text == para.full_text:
                return

            pb_x0 = (b.center_x - b.width / 2.0) * img_w
            pb_y0 = (b.center_y - b.height / 2.0) * img_h
            pb_x1 = (b.center_x + b.width / 2.0) * img_w
            pb_y1 = (b.center_y + b.height / 2.0) * img_h
            words = distribute_chars_to_words(refined_text, pb_x0, pb_y0, pb_x1, pb_y1, img_w, img_h, para.is_vertical)
            refined_para = Paragraph(
                full_text=refined_text,
                words=words,
                box=para.box,
                is_vertical=para.is_vertical,
                furigana_hints=para.furigana_hints,
            )

            cache_key = self._para_cache_key(bundle_id, para.box)
            with self._two_pass_lock:
                self._refined_cache[cache_key] = refined_para
                self._refined_cache.move_to_end(cache_key)
                if len(self._refined_cache) > 32:
                    self._refined_cache.popitem(last=False)
                still_current = (seq == self._two_pass_seq)

            if still_current:
                self.shared_state.hit_scan_queue.trigger()
        except Exception as e:
            logger.debug(f"Two-pass refinement failed: {e}")

    def hit_scan(self, ocr_result):
        if isinstance(ocr_result, OcrResultBundle):
            paragraphs = ocr_result.paragraphs
            scan_geometry = ocr_result.scan_geometry
            raw_screenshot = ocr_result.raw_screenshot
            bundle_id = ocr_result.bundle_id
        else:
            paragraphs = ocr_result
            scan_geometry = self.screen_manager.get_scan_geometry()
            raw_screenshot = self.screen_manager.last_screenshot
            bundle_id = 0

        if not paragraphs or scan_geometry[2] <= 0 or scan_geometry[3] <= 0:
            self._cancel_two_pass()
            return None

        mouse_x, mouse_y = magpie_manager.transform_raw_to_visual(self.input_loop.get_mouse_pos(), 1)
        mouse_off_x, mouse_off_y, img_w, img_h = scan_geometry
        relative_x = mouse_x - mouse_off_x
        relative_y = mouse_y - mouse_off_y
        norm_x, norm_y = relative_x / img_w, relative_y / img_h

        def is_in_box(point, box):
            if not box: return False
            px, py = point
            half_w, half_h = box.width / 2, box.height / 2
            return (box.center_x - half_w <= px <= box.center_x + half_w) and \
                (box.center_y - half_h <= py <= box.center_y + half_h)

        def is_in_box_ex(point, box_before, box, box_after, is_vertical_flag):
            if not box: return False
            left = box.center_x - box.width / 2
            right = box.center_x + box.width / 2
            top = box.center_y - box.height / 2
            bottom = box.center_y + box.height / 2
            if not is_vertical_flag and box_before: left = min(left, box_before.center_x + box_before.width / 2)
            if not is_vertical_flag and box_after: right = max(right, box_after.center_x - box_after.width / 2)
            if is_vertical_flag and box_before: top = min(top, box_before.center_y + box_before.height / 2)
            if is_vertical_flag and box_after: bottom = max(bottom, box_after.center_y - box_after.height / 2)
            px, py = point
            return (left <= px <= right) and (top <= py <= bottom)

        hit_scan_result = None
        lookup_string = None
        context_text = None
        furigana_hint = None
        matched_para = None

        for orig_para in paragraphs:
            if not is_in_box((norm_x, norm_y), orig_para.box):
                continue

            para_key = self._para_cache_key(bundle_id, orig_para.box)
            with self._two_pass_lock:
                refined = self._refined_cache.get(para_key)
                if refined is not None:
                    self._refined_cache.move_to_end(para_key)
            para = refined if refined is not None else orig_para

            target_word = None
            target_idx = -1
            words = list(para.words)

            for i, word in enumerate(words):
                box_before = words[i - 1].box if i > 0 else None
                box_after = words[i + 1].box if i < len(words) - 1 else None
                if is_in_box_ex((norm_x, norm_y), box_before, word.box, box_after, para.is_vertical):
                    target_word = word
                    target_idx = i
                    break

            if not target_word:
                continue

            char_offset = 0

            if para.is_vertical:
                if target_word.box.height > 0:
                    top_edge = target_word.box.center_y - (target_word.box.height / 2)
                    relative_y_in_box = norm_y - top_edge
                    char_percent = max(0.0, min(relative_y_in_box / target_word.box.height, 1.0))
                    char_offset = int(char_percent * len(target_word.text))
            else:  # Horizontal
                if target_word.box.width > 0:
                    left_edge = target_word.box.center_x - (target_word.box.width / 2)
                    relative_x_in_box = norm_x - left_edge
                    char_percent = max(0.0, min(relative_x_in_box / target_word.box.width, 1.0))
                    char_offset = int(char_percent * len(target_word.text))

            char_offset = min(char_offset, len(target_word.text) - 1)

            word_start_index = 0
            for word in para.words:
                if word is target_word:
                    break
                word_start_index += len(word.text)

            final_char_index = word_start_index + char_offset
            full_text = para.full_text

            if final_char_index >= len(full_text):
                continue

            character = full_text[final_char_index]
            lookup_string = full_text[final_char_index:]
            context_text = full_text
            furigana_hint = self._extract_furigana_hint(para, words, target_idx)
            matched_para = para
            hit_scan_result = (full_text, final_char_index, character,
                               lookup_string, para.box)  # Pass the box directly

            if (
                refined is None
                and config.two_pass_enabled
                and config.two_pass_provider
                and self.ocr_processor is not None
                and self.ocr_processor.ocr_backend is not None
                and config.two_pass_provider != self.ocr_processor.ocr_backend.NAME
                and raw_screenshot is not None
            ):
                self._schedule_two_pass(bundle_id, orig_para, scan_geometry, raw_screenshot)
            break

        if hit_scan_result:
            text, char_pos, char, lookup_string, context_box = hit_scan_result

            return {
                "lookup_string": lookup_string,
                "context_text": context_text,
                "screenshot": raw_screenshot,
                "context_box": context_box,
                "scan_geometry": scan_geometry,
                "furigana_hint": furigana_hint,
                "paragraph": matched_para,
                "bundle_id": bundle_id,
            }

        self._cancel_two_pass()
        return None
