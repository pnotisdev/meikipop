# src/screenshot/screenmanager.py
import logging
import threading
import time

import mss
import numpy as np
from PIL import Image

from src.config.config import config
from src.gui.magpie_manager import magpie_manager
from src.gui.region_selector import RegionSelector
from src.ocr.interface import CaptureFrame

logger = logging.getLogger(__name__) # Get the logger

# todo doesnt work when monitors change
class ScreenManager(threading.Thread):
    def __init__(self, shared_state, input_loop):
        super().__init__(daemon=True, name="ScreenManager")
        self.shared_state = shared_state
        self.monitor = None
        self.last_ocr_put_time = 0.0
        self.last_screenshot = None
        self.last_mouse_pos = None
        self._active_crop_monitor = None
        self._last_capture_monitor = None
        self._last_frame_thumb = None
        self._pending_thumb = None
        self._pending_since = 0.0
        self._stable_since = 0.0
        self.input_loop = input_loop
        # A single mss instance is reused for the life of this thread instead of being
        # recreated on every screenshot - mss's own docs recommend one instance per
        # thread since construction re-initializes the OS capture backend (GDI/DXGI
        # on Windows) each time, which is wasted work at the 5-20Hz this loop runs at.
        self._sct = None
        if config.scan_region == "region":
            self.set_scan_region()
        else:
            try:
                screen_idx = int(config.scan_region)
                self.set_scan_screen(screen_idx)
            except (ValueError, IndexError):
                logger.warning(f"Invalid screen '{config.scan_region}' in config, defaulting to screen 1.")
                self.set_scan_screen(1)

    def run(self):
        logger.debug("Screenshot thread started.")
        while self.shared_state.running:
            try:
                if config.auto_scan_mode and not config.is_enabled:
                    logger.debug(f"paused while auto mode")
                    self._sleep_and_handle_loop_exit(1)
                    continue
                self.shared_state.screenshot_trigger_event.wait()
                self.shared_state.screenshot_trigger_event.clear()
                if not self.shared_state.running: break
                logger.debug("Screenshot: Triggered!")

                seconds_since_last_ocr = time.perf_counter() - self.last_ocr_put_time
                min_interval = max(config.auto_scan_interval_seconds, 0.05)
                if config.auto_scan_mode and seconds_since_last_ocr < min_interval:
                    logger.debug(
                        f"...{seconds_since_last_ocr:.2f}s since last ocr, sleeping for another {min_interval - seconds_since_last_ocr:.2f}s")
                    self._sleep_and_handle_loop_exit(min_interval - seconds_since_last_ocr)
                    continue

                # prevent ocr runs without mouse movements for auto-on-mouse-move mode
                if config.auto_scan_mode and config.auto_scan_on_mouse_move and self.last_mouse_pos == self.input_loop.get_mouse_pos():
                    continue
                self.last_mouse_pos = self.input_loop.get_mouse_pos()

                capture_monitor = self._compute_capture_monitor()

                logger.debug("screenmanager acquiring lock...")
                with self.shared_state.screen_lock:
                    logger.debug("...successfully acquired lock by screenmanager")
                    start_time = time.perf_counter()
                    screenshot = self.take_screenshot(capture_monitor)
                logger.debug("...successfully released lock by screenmanager")
                processing_duration = time.perf_counter() - start_time
                logger.debug(f"Screenshot {screenshot.size} complete in {processing_duration:.2f}s")

                curr_thumb = self._make_frame_thumb(screenshot)
                same_monitor = (capture_monitor == self._last_capture_monitor)
                if same_monitor and self._frames_similar(self._last_frame_thumb, curr_thumb):
                    logger.debug(f"Screen content didnt change... skipping ocr")
                    self._pending_thumb = None
                    self._sleep_and_handle_loop_exit(0.2) # Increased sleep time to reduce CPU usage
                    continue

                if config.auto_scan_mode and config.frame_stability_ms > 0:
                    stability_s = config.frame_stability_ms / 1000.0
                    max_wait_s = max(1.0, stability_s * 4.0)
                    now = time.perf_counter()
                    if self._pending_thumb is None or not self._frames_similar(self._pending_thumb, curr_thumb):
                        if self._pending_thumb is None:
                            self._pending_since = now
                        self._pending_thumb = curr_thumb
                        self._stable_since = now
                        if (now - self._pending_since) < max_wait_s:
                            self._sleep_and_handle_loop_exit(min(0.05, max(0.02, stability_s / 3.0)))
                            continue
                    elif (now - self._stable_since) < stability_s and (now - self._pending_since) < max_wait_s:
                        self._sleep_and_handle_loop_exit(min(0.05, max(0.01, stability_s - (now - self._stable_since))))
                        continue

                dirty_rect = None
                if (
                    config.incremental_tile_ocr
                    and same_monitor
                    and self._last_frame_thumb is not None
                ):
                    dirty_rect = self._compute_dirty_rect(
                        self._last_frame_thumb,
                        curr_thumb,
                        capture_monitor["width"],
                        capture_monitor["height"],
                    )

                self._pending_thumb = None
                self.last_screenshot = screenshot
                self._last_capture_monitor = dict(capture_monitor)
                self._last_frame_thumb = curr_thumb
                self.last_mouse_pos = self.input_loop.get_mouse_pos()
                img = Image.frombytes("RGB", screenshot.size, screenshot.bgra, "raw", "BGRX")
                scan_geometry = (
                    capture_monitor["left"],
                    capture_monitor["top"],
                    capture_monitor["width"],
                    capture_monitor["height"],
                )
                self.shared_state.ocr_queue.put(
                    CaptureFrame(
                        image=img,
                        scan_geometry=scan_geometry,
                        raw_screenshot=screenshot,
                        dirty_rect=dirty_rect,
                    )
                )
                self.last_ocr_put_time = time.perf_counter()
            except:
                logger.exception("An unexpected error occurred in the screenshot loop. Continuing...")
                self._sleep_and_handle_loop_exit(1)
        if self._sct is not None:
            self._sct.close()
        logger.debug("Screenshot thread stopped.")

    def _compute_capture_monitor(self) -> dict:
        if not config.cursor_crop_enabled or self.monitor is None:
            self._active_crop_monitor = None
            return self.monitor

        mon = self.monitor
        cw = min(max(160, config.cursor_crop_width), mon["width"])
        ch = min(max(120, config.cursor_crop_height), mon["height"])
        if cw >= mon["width"] and ch >= mon["height"]:
            self._active_crop_monitor = None
            return mon

        mx, my = magpie_manager.transform_raw_to_visual(self.input_loop.get_mouse_pos(), 1)

        if self._active_crop_monitor is not None:
            c = self._active_crop_monitor
            within_mon = (
                c["width"] == cw
                and c["height"] == ch
                and c["left"] >= mon["left"]
                and c["top"] >= mon["top"]
                and c["left"] + cw <= mon["left"] + mon["width"]
                and c["top"] + ch <= mon["top"] + mon["height"]
            )
            if within_mon:
                margin_x = int(cw * 0.20)
                margin_y = int(ch * 0.20)
                x_ok = (
                    (c["left"] + margin_x <= mx <= c["left"] + cw - margin_x)
                    or (mon["left"] <= mx < c["left"] + margin_x and c["left"] == mon["left"])
                    or (c["left"] + cw - margin_x < mx <= mon["left"] + mon["width"] and c["left"] + cw == mon["left"] + mon["width"])
                )
                y_ok = (
                    (c["top"] + margin_y <= my <= c["top"] + ch - margin_y)
                    or (mon["top"] <= my < c["top"] + margin_y and c["top"] == mon["top"])
                    or (c["top"] + ch - margin_y < my <= mon["top"] + mon["height"] and c["top"] + ch == mon["top"] + mon["height"])
                )
                if x_ok and y_ok:
                    return self._active_crop_monitor

        left = max(mon["left"], min(mx - cw // 2, mon["left"] + mon["width"] - cw))
        top = max(mon["top"], min(my - ch // 2, mon["top"] + mon["height"] - ch))
        self._active_crop_monitor = {"left": int(left), "top": int(top), "width": int(cw), "height": int(ch)}
        return self._active_crop_monitor

    def take_screenshot(self, monitor=None):
        target = monitor or self.monitor
        if target is None:
            raise RuntimeError("No scan region configured. Please set a scan region before taking a screenshot.")
        # Lazily created on first use so it's always initialized from this thread
        # (this method only ever runs on the ScreenManager thread itself).
        if self._sct is None:
            self._sct = mss.mss()
        return self._sct.grab(target)

    def set_scan_region(self):
        scan_rect = RegionSelector.get_region()
        if scan_rect:
            logger.info(f"Set scan area to region {scan_rect}")
            self.monitor = {"top": scan_rect.y(), "left": scan_rect.x(), "width": scan_rect.width(),
                            "height": scan_rect.height()}
            self._active_crop_monitor = None
            self._last_capture_monitor = None
            self._last_frame_thumb = None
            self._pending_thumb = None
            return True
        else:
            logger.info("Region selection cancelled.")
            return False

    def set_scan_screen(self, screen_index):
        logger.info(f"Set scan area to screen {screen_index}")
        with mss.mss() as sct:
            if screen_index < len(sct.monitors):
                logger.info(f"Set scan area to screen {screen_index}")
                self.monitor = sct.monitors[screen_index]
                self._active_crop_monitor = None
                self._last_capture_monitor = None
                self._last_frame_thumb = None
                self._pending_thumb = None
            else:
                logger.error(f"Cannot set scan screen: index {screen_index} is out of bounds.")

    def get_scan_geometry(self):
        m = self._last_capture_monitor or self.monitor
        if not m:
            return 0, 0, 0, 0
        return m["left"], m["top"], m["width"], m["height"]

    def force_screenshot_trigger(self):
        self.last_screenshot = None
        self.last_mouse_pos = None
        self._active_crop_monitor = None
        self._last_capture_monitor = None
        self._last_frame_thumb = None
        self._pending_thumb = None
        self._pending_since = 0.0
        self._stable_since = 0.0

    @staticmethod
    def _make_frame_thumb(screenshot) -> np.ndarray:
        arr = np.frombuffer(screenshot.bgra, dtype=np.uint8).reshape(screenshot.height, screenshot.width, 4)
        stride = max(2, min(8, min(screenshot.width, screenshot.height) // 120))
        return arr[::stride, ::stride, :3].copy()

    @staticmethod
    def _frames_similar(prev_thumb: np.ndarray, curr_thumb: np.ndarray) -> bool:
        if prev_thumb is None or prev_thumb.shape != curr_thumb.shape:
            return False
        if np.array_equal(prev_thumb, curr_thumb):
            return True
        diff = np.abs(curr_thumb.astype(np.int16) - prev_thumb.astype(np.int16))
        return bool(diff.mean() < 1.5 and (diff.max(axis=2) > 15).mean() < 0.003)

    @staticmethod
    def _compute_dirty_rect(prev_thumb: np.ndarray, curr_thumb: np.ndarray,
                            width: int, height: int, grid: int = 4):
        """Returns a padded pixel bounding rect (x0, y0, x1, y1) if only a local patch changed, else None."""
        if prev_thumb is None or curr_thumb is None or prev_thumb.shape != curr_thumb.shape:
            return None
        th, tw = curr_thumb.shape[:2]
        if th < grid or tw < grid or width <= 0 or height <= 0:
            return None

        changed = np.abs(curr_thumb.astype(np.int16) - prev_thumb.astype(np.int16)).max(axis=2) > 15
        dirty_tiles = []
        for gy in range(grid):
            ty0 = (gy * th) // grid
            ty1 = ((gy + 1) * th) // grid
            for gx in range(grid):
                tx0 = (gx * tw) // grid
                tx1 = ((gx + 1) * tw) // grid
                if changed[ty0:ty1, tx0:tx1].mean() > 0.004:
                    dirty_tiles.append((gx, gy))

        if not dirty_tiles or len(dirty_tiles) > 6:
            return None

        min_gx = min(gx for gx, _ in dirty_tiles)
        max_gx = max(gx for gx, _ in dirty_tiles)
        min_gy = min(gy for _, gy in dirty_tiles)
        max_gy = max(gy for _, gy in dirty_tiles)

        tile_w = width / grid
        tile_h = height / grid
        pad_x = max(16, int(tile_w // 4))
        pad_y = max(16, int(tile_h // 4))

        x0 = max(0, int(min_gx * tile_w) - pad_x)
        y0 = max(0, int(min_gy * tile_h) - pad_y)
        x1 = min(width, int((max_gx + 1) * tile_w) + pad_x)
        y1 = min(height, int((max_gy + 1) * tile_h) + pad_y)
        if x1 <= x0 or y1 <= y0:
            return None
        if (x1 - x0) * (y1 - y0) >= width * height * 0.65:
            return None
        return (x0, y0, x1, y1)

    def _sleep_and_handle_loop_exit(self, interval):
        if config.auto_scan_mode:
            time.sleep(interval)
            self.shared_state.screenshot_trigger_event.set()
        else:
            self.shared_state.hit_scan_queue.trigger()

    @staticmethod
    def get_screens():
        with mss.mss() as sct:
            return sct.monitors