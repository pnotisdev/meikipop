# src/ocr/ocr.py
import importlib
import inspect
import logging
import sys
import threading
import time
from pathlib import Path
from typing import Dict, Type, Optional

from PIL import Image, ImageFilter, ImageOps

from src.config.config import config
from src.ocr.interface import BoundingBox, CaptureFrame, OcrProvider, OcrResultBundle, Paragraph, Word
from src.ocr.providers.glensv2 import GoogleLensOcrV2

logger = logging.getLogger(__name__)  # Get the logger

class OcrProcessor(threading.Thread):
    # Cap on the backoff applied after consecutive OCR failures in auto-scan mode,
    # so a struggling network backend doesn't get hammered at full speed.
    MAX_FAILURE_BACKOFF_SECONDS = 5.0
    _bundle_counter = 0
    _last_full_paragraphs = None
    _last_full_geometry = None
    _last_full_provider = None

    def __init__(self, shared_state, screen_manager):
        super().__init__(daemon=True, name="OcrProcessor")
        self.shared_state = shared_state
        self.screen_manager = screen_manager
        self.ocr_backend: Optional[OcrProvider] = None
        self._consecutive_failures = 0
        self._bundle_counter = 0
        self._last_full_paragraphs = None
        self._last_full_geometry = None
        self._last_full_provider = None
        self._precision_lock = threading.Lock()
        self._precision_backend: Optional[OcrProvider] = None
        self._precision_backend_name: Optional[str] = None
        self._precision_ort_choice: Optional[str] = None

        self.available_providers = self._discover_providers()
        if not self.available_providers:
            logger.critical("No OCR providers found! The application cannot continue.")
            sys.exit(1)

        self._load_provider_from_config()

    @staticmethod
    def _enhance_for_ocr(image: Image.Image) -> Image.Image:
        rgb = image if image.mode == "RGB" else image.convert("RGB")
        contrasted = ImageOps.autocontrast(rgb, cutoff=0.5)
        return contrasted.filter(ImageFilter.UnsharpMask(radius=1.0, percent=120, threshold=3))

    @staticmethod
    def _prepare_scan_image(image: Image.Image) -> Image.Image:
        out = image
        if (
            config.upscale_small_regions
            and out.width < 480
            and out.height < 240
        ):
            out = out.resize((out.width * 2, out.height * 2), Image.Resampling.LANCZOS)
        if config.ocr_enhance_contrast:
            out = OcrProcessor._enhance_for_ocr(out)
        return out

    @staticmethod
    def _remap_box_from_crop(box: BoundingBox, dirty_rect: tuple, full_w: int, full_h: int) -> BoundingBox:
        x0, y0, x1, y1 = dirty_rect
        crop_w = x1 - x0
        crop_h = y1 - y0
        return BoundingBox(
            center_x=(x0 + box.center_x * crop_w) / full_w,
            center_y=(y0 + box.center_y * crop_h) / full_h,
            width=(box.width * crop_w) / full_w,
            height=(box.height * crop_h) / full_h,
        )

    @staticmethod
    def _remap_paragraph_from_crop(para: Paragraph, dirty_rect: tuple, full_w: int, full_h: int) -> Paragraph:
        remapped_words = [
            Word(
                text=w.text,
                separator=w.separator,
                box=OcrProcessor._remap_box_from_crop(w.box, dirty_rect, full_w, full_h),
            )
            for w in para.words
        ]
        remapped_hints = tuple(
            (OcrProcessor._remap_box_from_crop(hb, dirty_rect, full_w, full_h), ht)
            for hb, ht in para.furigana_hints
        )
        return Paragraph(
            full_text=para.full_text,
            words=remapped_words,
            box=OcrProcessor._remap_box_from_crop(para.box, dirty_rect, full_w, full_h),
            is_vertical=para.is_vertical,
            furigana_hints=remapped_hints,
        )

    @staticmethod
    def _boxes_intersect(a: BoundingBox, b: BoundingBox) -> bool:
        return (
            abs(a.center_x - b.center_x) * 2.0 < (a.width + b.width)
            and abs(a.center_y - b.center_y) * 2.0 < (a.height + b.height)
        )

    def _run_scan_with_incremental_tiles(self, screenshot: Image.Image, scan_geometry, dirty_rect):
        backend_name = self.ocr_backend.NAME if self.ocr_backend else ""
        can_incremental = (
            dirty_rect is not None
            and scan_geometry is not None
            and self._last_full_paragraphs is not None
            and self._last_full_geometry == scan_geometry
            and self._last_full_provider == backend_name
        )
        if can_incremental:
            x0, y0, x1, y1 = dirty_rect
            sub_img = self._prepare_scan_image(screenshot.crop((x0, y0, x1, y1)))
            sub_result = self.ocr_backend.scan(sub_img)
            if sub_result is None:
                return None
            full_w, full_h = screenshot.size
            norm_dirty = BoundingBox(
                center_x=((x0 + x1) / 2.0) / full_w,
                center_y=((y0 + y1) / 2.0) / full_h,
                width=(x1 - x0) / full_w,
                height=(y1 - y0) / full_h,
            )
            kept = [p for p in self._last_full_paragraphs if not self._boxes_intersect(p.box, norm_dirty)]
            remapped = [self._remap_paragraph_from_crop(p, dirty_rect, full_w, full_h) for p in sub_result]
            merged = kept + remapped
            self._last_full_paragraphs = merged
            return merged

        prepared = self._prepare_scan_image(screenshot)
        ocr_result = self.ocr_backend.scan(prepared)
        if ocr_result is not None:
            self._last_full_paragraphs = ocr_result
            self._last_full_geometry = scan_geometry
            self._last_full_provider = backend_name
        return ocr_result

    def run(self):
        logger.debug("OCR thread started.")
        while self.shared_state.running:
            try:
                item = self.shared_state.ocr_queue.get()
                if not self.shared_state.running: break

                logger.debug("OCR: Triggered!")

                if isinstance(item, CaptureFrame):
                    screenshot = item.image
                    scan_geometry = item.scan_geometry
                    raw_screenshot = item.raw_screenshot
                    dirty_rect = item.dirty_rect
                else:
                    screenshot = item
                    scan_geometry = None
                    raw_screenshot = None
                    dirty_rect = None

                start_time = time.perf_counter()
                ocr_result = self._run_scan_with_incremental_tiles(screenshot, scan_geometry, dirty_rect)
                elapsed = time.perf_counter() - start_time

                if ocr_result is None:
                    # None means the scan itself failed (network hiccup, timeout,
                    # exception, etc.) - NOT "no text found" (that's an empty list).
                    # Don't forward this downstream: doing so would blank out the
                    # popup and hit-scan cache even though the last-known text is
                    # still perfectly valid and still on screen. Just leave
                    # hit_scan_queue holding its last good value so hovering keeps
                    # working off the last successful scan until the next one lands.
                    self._consecutive_failures += 1
                    logger.warning(
                        f"{self.ocr_backend.NAME} scan failed after {elapsed:.3f}s "
                        f"({self._consecutive_failures} in a row). Keeping last known text.")
                    if config.auto_scan_mode:
                        backoff = min(self._consecutive_failures * 0.5, self.MAX_FAILURE_BACKOFF_SECONDS)
                        time.sleep(backoff)
                else:
                    self._consecutive_failures = 0
                    self._bundle_counter += 1
                    logger.info(
                        f"{self.ocr_backend.NAME} found {len(ocr_result)} paragraphs in {elapsed:.3f}s.")
                    if scan_geometry is not None:
                        self.shared_state.hit_scan_queue.put(
                            OcrResultBundle(
                                paragraphs=ocr_result,
                                scan_geometry=scan_geometry,
                                raw_screenshot=raw_screenshot,
                                bundle_id=self._bundle_counter,
                            )
                        )
                    else:
                        self.shared_state.hit_scan_queue.put(ocr_result)
            except:
                logger.exception("An unexpected error occurred in the ocr loop. Continuing...")
            finally:
                if config.auto_scan_mode:
                    self.shared_state.screenshot_trigger_event.set()
        logger.debug("OCR thread stopped.")

    def reload_current_provider(self) -> bool:
        """Re-instantiates the current OCR provider (e.g. after changing ONNX execution provider)."""
        if not self.ocr_backend:
            return False
        name = self.ocr_backend.NAME
        provider_class = self.available_providers.get(name)
        if not provider_class:
            return False
        try:
            self.ocr_backend = provider_class()
            self._last_full_paragraphs = None
            with self._precision_lock:
                self._precision_backend = None
            return True
        except Exception as e:
            logger.error(f"Failed to reload provider '{name}': {e}", exc_info=True)
            return False

    def get_precision_backend(self) -> Optional[OcrProvider]:
        """Thread-safe lazy loader for Two-Pass precision OCR backend."""
        target_name = (config.two_pass_provider or '').strip()
        if not target_name or target_name not in self.available_providers:
            return None
        ort_choice = config.onnx_execution_provider
        with self._precision_lock:
            if (
                self._precision_backend is None
                or self._precision_backend_name != target_name
                or self._precision_ort_choice != ort_choice
            ):
                try:
                    self._precision_backend = self.available_providers[target_name]()
                    self._precision_backend_name = target_name
                    self._precision_ort_choice = ort_choice
                except Exception as e:
                    logger.error(f"Failed to instantiate two-pass precision provider '{target_name}': {e}")
                    self._precision_backend = None
                    return None
            return self._precision_backend

    # todo combine methods?
    def switch_provider(self, provider_name: str) -> bool:
        if self.ocr_backend and provider_name == self.ocr_backend.NAME:
            return True

        if provider_name in self.available_providers:
            logger.info(f"Switching OCR provider to '{provider_name}'...")
            provider_class = self.available_providers[provider_name]
            try:
                self.ocr_backend = provider_class()
                self._consecutive_failures = 0
                self._last_full_paragraphs = None
                logger.info(f"Successfully switched OCR provider to '{self.ocr_backend.NAME}'")
                config.ocr_provider = self.ocr_backend.NAME
                config.save()
                if config.auto_scan_mode:
                    self.shared_state.hit_scan_queue.put(None)
                    self.screen_manager.force_screenshot_trigger()
                    self.shared_state.screenshot_trigger_event.set()
                return True
            except Exception as e:
                logger.error(f"Failed to instantiate provider '{provider_name}': {e}", exc_info=True)
                if self.ocr_backend:
                    logger.info(f"Reverting to previous provider '{self.ocr_backend.NAME}'.")
                    config.ocr_provider = self.ocr_backend.NAME
                    config.save()
                return False
        else:
            logger.error(f"Attempted to switch to an unknown provider: '{provider_name}'")
            return False

    def _load_provider_from_config(self):
        configured_provider_name = config.ocr_provider
        default_provider_name = GoogleLensOcrV2.NAME

        provider_to_load_name = configured_provider_name

        if configured_provider_name not in self.available_providers:
            logger.warning(
                f"Configured OCR provider '{configured_provider_name}' not found. "
                f"Falling back to default provider '{default_provider_name}'."
            )
            provider_to_load_name = default_provider_name

        if provider_to_load_name not in self.available_providers:
            fallback_provider_name = list(self.available_providers.keys())[0]
            logger.warning(
                f"Default OCR provider '{provider_to_load_name}' not found. "
                f"Falling back to first available provider: '{fallback_provider_name}'."
            )
            provider_to_load_name = fallback_provider_name

        config.ocr_provider = provider_to_load_name

        provider_class = self.available_providers[provider_to_load_name]
        try:
            self.ocr_backend = provider_class()
            logger.info(f"Initialized OCR with '{self.ocr_backend.NAME}' provider.")
        except Exception as e:
            logger.critical(f"Failed to instantiate provider '{provider_to_load_name}' on startup: {e}", exc_info=True)
            if provider_to_load_name != default_provider_name and self.switch_provider(default_provider_name):
                return
            self.ocr_backend = None
            sys.exit(1)

    def _discover_providers(self) -> Dict[str, Type[OcrProvider]]:
        providers: Dict[str, Type[OcrProvider]] = {}
        providers_path = (
            Path(sys._MEIPASS) / "src" / "ocr" / "providers"
            if getattr(sys, 'frozen', False)
            else Path(__file__).parent / "providers"
        )

        logger.debug(f"Scanning for providers in: {providers_path}")
        for subdir in providers_path.iterdir():
            if subdir.is_dir() and (subdir / "__init__.py").exists():
                provider_name = subdir.name
                try:
                    module_name = f"src.ocr.providers.{provider_name}"
                    provider_module = importlib.import_module(module_name)
                    logger.debug(f"Found potential provider package: '{provider_name}'")

                    for _, obj_class in inspect.getmembers(provider_module, inspect.isclass):
                        if issubclass(obj_class,
                                      OcrProvider) and obj_class is not OcrProvider and not inspect.isabstract(
                            obj_class):
                            providers[obj_class.NAME] = obj_class
                            logger.debug(f" -> Discovered provider: '{obj_class.NAME}'")

                except Exception as e:
                    logger.warning(f"Could not import or inspect provider '{provider_name}': {e}")
        return providers
