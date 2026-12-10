# src/gui/input.py
import ctypes
import logging
import sys
import threading
import time

from pynput import mouse

from src.config.config import config, IS_LINUX, IS_MACOS

if IS_LINUX:
    from Xlib import display as xlib_display
    from Xlib.error import XError
    from Xlib import XK
elif IS_MACOS:
    import Quartz
    from AppKit import NSEvent


logger = logging.getLogger(__name__)

# Shared across all callers (including the static get_mouse_pos helper) so we don't
# pay for a fresh pynput Controller - and its underlying OS handles - on every single
# hit-scan/mouse-move check.
_shared_mouse_controller = mouse.Controller()

class LinuxX11KeyboardController:
    def __init__(self, hotkey_str):
        self.hotkey_str = hotkey_str.lower()
        try:
            self.display = xlib_display.Display()
            self._setup_keycodes()
        except (XError, Exception) as e:
            logger.critical("Could not connect to X server. Is DISPLAY environment variable set? Error: %s", e)
            logger.critical("Meikipop cannot run without a graphical session.")
            sys.exit(1)

    def _setup_keycodes(self):
        self.keycodes_to_check = set()
        modifier_map = {
            'shift': ['Shift_L', 'Shift_R'],
            'ctrl': ['Control_L', 'Control_R'],
            'alt': ['Alt_L', 'Alt_R']
        }
        target_keysyms = modifier_map.get(self.hotkey_str)
        if not target_keysyms:
            logger.critical(f"Unsupported hotkey '{self.hotkey_str}' for Linux/X11. Use 'shift', 'ctrl', or 'alt'.")
            sys.exit(1)
        for keysym_str in target_keysyms:
            keysym = XK.string_to_keysym(keysym_str)
            if keysym:
                keycode = self.display.keysym_to_keycode(keysym)
                if keycode:
                    self.keycodes_to_check.add(keycode)
        if not self.keycodes_to_check:
            logger.critical(f"Could not find keycodes for hotkey '{self.hotkey_str}'.")
            sys.exit(1)
    def is_hotkey_pressed(self) -> bool:
        try:
            key_map = self.display.query_keymap()
            for keycode in self.keycodes_to_check:
                if (key_map[keycode // 8] >> (keycode % 8)) & 1:
                    return True
            return False
        except XError:
            return False

    def is_key_pressed(self, key_str: str) -> bool:
        # Basic implementation for Linux - might need expansion for combos
        # For now, just return False to avoid crashes if called
        return False

_WIN_VK_MAP = {
    'shift': (0xA0, 0xA1, 0x10),
    'ctrl': (0xA2, 0xA3, 0x11),
    'control': (0xA2, 0xA3, 0x11),
    'alt': (0xA4, 0xA5, 0x12),
    'menu': (0xA4, 0xA5, 0x12),
    'win': (0x5B, 0x5C),
    'windows': (0x5B, 0x5C),
    'space': (0x20,),
    'tab': (0x09,),
    'enter': (0x0D,),
    'esc': (0x1B,),
    'escape': (0x1B,),
}
for _ch in 'abcdefghijklmnopqrstuvwxyz':
    _WIN_VK_MAP[_ch] = (ord(_ch.upper()),)
for _ch in '0123456789':
    _WIN_VK_MAP[_ch] = (ord(_ch),)
for _fn in range(1, 13):
    _WIN_VK_MAP[f'f{_fn}'] = (0x6F + _fn,)


class WindowsKeyboardController:
    def __init__(self, hotkey_str):
        self.hotkey_str = hotkey_str.lower()
        self._user32 = ctypes.windll.user32

    def _is_combo_pressed(self, key_str: str) -> bool:
        tokens = [t.strip().lower() for t in key_str.split('+') if t.strip()]
        if not tokens:
            return False

        token_vks = []
        for tok in tokens:
            vks = _WIN_VK_MAP.get(tok)
            if vks is None:
                import keyboard
                return keyboard.is_pressed(key_str)
            token_vks.append(vks)

        return all(
            any(bool(self._user32.GetAsyncKeyState(vk) & 0x8000) for vk in vks)
            for vks in token_vks
        )

    def is_hotkey_pressed(self) -> bool:
        try:
            return self._is_combo_pressed(self.hotkey_str)
        except Exception:
            return False

    def is_key_pressed(self, key_str: str) -> bool:
        try:
            return self._is_combo_pressed(key_str)
        except Exception:
            return False

class MacOSKeyboardController:
    def __init__(self, hotkey_str):
        self.hotkey_str = hotkey_str.lower()
        self._setup_keycodes()

    def _setup_keycodes(self):
        # Map common hotkey strings to macOS key codes
        key_mapping = {
            'shift': [56, 60],  # Left and Right Shift
            'ctrl': [59, 62],   # Left and Right Control
            'alt': [58, 61],    # Left and Right Option/Alt
            'cmd': [55, 54],    # Left and Right Command
        }
        self.keycodes_to_check = key_mapping.get(self.hotkey_str, [])
        if not self.keycodes_to_check:
            logger.critical(f"Unsupported hotkey '{self.hotkey_str}' for macOS. Use 'shift', 'ctrl', 'alt', or 'cmd'.")
            sys.exit(1)

    def is_hotkey_pressed(self) -> bool:
        try:
            # Get current modifier flags
            flags = NSEvent.modifierFlags()

            # Check if any of our target keys are pressed
            if self.hotkey_str == 'shift':
                return bool(flags & (1 << 17) or flags & (1 << 18))  # NSShiftKeyMask
            elif self.hotkey_str == 'ctrl':
                return bool(flags & (1 << 12))  # NSControlKeyMask
            elif self.hotkey_str == 'alt':
                return bool(flags & (1 << 19))  # NSAlternateKeyMask
            elif self.hotkey_str == 'cmd':
                return bool(flags & (1 << 20))  # NSCommandKeyMask
            return False
        except Exception as e:
            logger.warning(f"Error checking hotkey state: {e}")
            return False

    def is_key_pressed(self, key_str: str) -> bool:
        # Basic implementation for macOS
        return False

class InputLoop(threading.Thread):
    def __init__(self, shared_state):
        super().__init__(daemon=True, name="InputLoop")
        self.shared_state = shared_state
        self.mouse_controller = _shared_mouse_controller

        self.hotkey_str = config.hotkey.lower()
        if IS_LINUX:
            self.keyboard_controller = LinuxX11KeyboardController(self.hotkey_str)
        elif IS_MACOS:
            self.keyboard_controller = MacOSKeyboardController(self.hotkey_str)
        else: # IS_WINDOWS
            self.keyboard_controller = WindowsKeyboardController(self.hotkey_str)

        self.started_auto_mode = False

    def run(self):
        logger.debug("Input thread started.")
        last_mouse_pos = (0, 0)
        hotkey_was_pressed = False

        while self.shared_state.running:
            if not config.is_enabled:
                time.sleep(0.1)
                continue
            try:
                current_mouse_pos = self.mouse_controller.position
                try:
                    hotkey_is_pressed = self.keyboard_controller.is_hotkey_pressed()
                except Exception:
                    hotkey_is_pressed = False

                # trigger screenshots + ocr in manual mode
                if hotkey_is_pressed and not hotkey_was_pressed and not config.auto_scan_mode:
                    logger.info(f"Input: Hotkey '{config.hotkey}' pressed. Triggering screenshot.")
                    self.shared_state.screenshot_trigger_event.set()

                # trigger initial screenshots + ocr in auto mode
                if not self.started_auto_mode and config.auto_scan_mode:
                    self.shared_state.screenshot_trigger_event.set()
                self.started_auto_mode = config.auto_scan_mode

                # trigger screenshots + ocr in auto-on-mouse-move mode
                if config.auto_scan_mode and config.auto_scan_on_mouse_move and current_mouse_pos != last_mouse_pos:
                    self.shared_state.screenshot_trigger_event.set()

                # trigger hit_scans + lookups
                if current_mouse_pos != last_mouse_pos:
                    self.shared_state.hit_scan_queue.trigger()

                if hotkey_was_pressed and not hotkey_is_pressed:
                    logger.info(f"Input: Hotkey '{config.hotkey}' released.")

                last_mouse_pos = current_mouse_pos
                hotkey_was_pressed = hotkey_is_pressed
                self.hotkey_is_pressed = hotkey_is_pressed
            except:
                logger.exception("An unexpected error occurred in the input loop. Continuing...")
            finally:
                time.sleep(0.03) # 30Hz polling is enough
        logger.debug("Input thread stopped.")

    def is_virtual_hotkey_down(self):
        return self.keyboard_controller.is_hotkey_pressed() or (
                config.auto_scan_mode and config.auto_scan_mode_lookups_without_hotkey)

    def is_key_pressed(self, key_str: str) -> bool:
        return self.keyboard_controller.is_key_pressed(key_str)

    def reapply_settings(self):
        logger.debug(f"InputLoop: Re-applying settings. New hotkey: '{config.hotkey}'.")
        self.hotkey_str = config.hotkey.lower()
        if IS_LINUX:
            self.keyboard_controller = LinuxX11KeyboardController(self.hotkey_str)
        elif IS_MACOS:
            self.keyboard_controller = MacOSKeyboardController(self.hotkey_str)
        else: # IS_WINDOWS
            self.keyboard_controller = WindowsKeyboardController(self.hotkey_str)

    @staticmethod
    def get_mouse_pos():
        pos = _shared_mouse_controller.position
        # Convert floats to integers for QPoint compatibility
        return (int(pos[0]), int(pos[1]))
