# src/gui/popup.py
import logging
import os
import threading
import time
import datetime
import hashlib
import html as html_lib
import re
from collections import OrderedDict
from typing import List, Optional

from PyQt6.QtCore import QTimer, QPoint, QSize, QUrl
from PyQt6.QtCore import Qt
from PyQt6.QtGui import QColor, QCursor, QFont, QFontMetrics, QFontInfo
from PyQt6.QtWidgets import QWidget, QVBoxLayout, QLabel, QFrame, QApplication
from PyQt6.QtMultimedia import QMediaPlayer, QAudioOutput
import urllib.parse

from src.config.config import config, MAX_DICT_ENTRIES, IS_MACOS
from src.dictionary.lookup import DictionaryEntry
from src.gui.magpie_manager import magpie_manager
from src.gui.region_selector import RegionSelector

# macOS-specific imports for focus management
if IS_MACOS:
    try:
        import Quartz
    except ImportError:
        Quartz = None

logger = logging.getLogger(__name__)

_CIRCLED_DIGITS = ["⓪", "①", "②", "③", "④", "⑤", "⑥", "⑦", "⑧", "⑨", "⑩", "⑪", "⑫", "⑬", "⑭", "⑮", "⑯", "⑰", "⑱", "⑲", "⑳"]


def _format_pitch_accent(position: int) -> str:
    """Formats a pitch-accent downstep position as a circled number (standard J-J dictionary notation)."""
    if 0 <= position < len(_CIRCLED_DIGITS):
        return _CIRCLED_DIGITS[position]
    return f"({position})"


def _blend_hex(fg_hex: str, bg_hex: str, fg_weight: float) -> str:
    """Blends foreground and background hex colors into a theme-adaptive muted tone."""
    fg = QColor(fg_hex)
    bg = QColor(bg_hex)
    if not fg.isValid() or not bg.isValid():
        return fg_hex
    w = max(0.0, min(1.0, fg_weight))
    r = round(fg.red() * w + bg.red() * (1.0 - w))
    g = round(fg.green() * w + bg.green() * (1.0 - w))
    b = round(fg.blue() * w + bg.blue() * (1.0 - w))
    return f"#{r:02x}{g:02x}{b:02x}"


def _extract_frequency_parts(frequency_tags) -> tuple[str, list[str]]:
    """Splits primary numeric 'Freq: N' label from auxiliary frequency tags."""
    primary_freq = ""
    extra_tags = []
    for tag in sorted(list(frequency_tags or [])):
        if tag.startswith("Freq:") and not primary_freq:
            val = tag[5:].strip()
            if val:
                primary_freq = f"freq {val}"
        else:
            extra_tags.append(tag)
    return primary_freq, extra_tags


class Popup(QWidget):
    def __init__(self, shared_state, input_loop):
        super().__init__()
        self._latest_data = None
        self._latest_context = None
        self._last_latest_data = None
        self._last_latest_context = None
        self._data_lock = threading.Lock()
        self._previous_active_window_on_mac = None
        
        self.anki_shortcut_was_pressed = False
        self.copy_shortcut_was_pressed = False
        self.deepl_shortcut_was_pressed = False
        self.jisho_shortcut_was_pressed = False
        self.audio_shortcut_was_pressed = False
        self.last_manual_crop_rect = None  # remember last user crop so Alt+A can reuse it

        self.shared_state = shared_state
        self.input_loop = input_loop
        self.lookup = None  # set externally by main.py once the Lookup thread exists; provides dictionary.audio_map

        self.is_visible = False
        self.timer = QTimer(self)
        self.timer.timeout.connect(self.process_latest_data_loop)
        self.timer.start(16)

        self._last_moved_pos = None
        self._anki_client = None
        self._anki_client_url = None
        self._anki_model_fields_cache = {}
        self._anki_presence_cache = OrderedDict()
        self._anki_unreachable_until = 0.0
        self._pending_presence_key = None
        self._presence_debounce_timer = QTimer(self)
        self._presence_debounce_timer.setSingleShot(True)
        self._presence_debounce_timer.timeout.connect(self._trigger_debounced_presence_check)
        self._presence_visible = False

        self.is_calibrated = False
        self.header_chars_per_line = 50
        self.def_chars_per_line = 50
        self._last_content_height = 0
        self._last_popup_width = 0

        self.setWindowFlags(
            Qt.WindowType.FramelessWindowHint |
            Qt.WindowType.WindowStaysOnTopHint |
            Qt.WindowType.Tool
        )
        self.setAttribute(Qt.WidgetAttribute.WA_TranslucentBackground)
        self.setStyleSheet("background: transparent;")

        main_layout = QVBoxLayout(self)
        main_layout.setContentsMargins(0, 0, 0, 0)

        self.frame = QFrame()
        self._apply_frame_stylesheet()
        main_layout.addWidget(self.frame)

        self.content_layout = QVBoxLayout(self.frame)
        self.content_layout.setContentsMargins(14, 11, 14, 12)
        self.content_layout.setSpacing(6)

        self.display_label = QLabel()
        self.display_label.setWordWrap(True)
        self.display_label.setTextFormat(Qt.TextFormat.RichText)
        self.display_label.linkActivated.connect(self.handle_link_click)
        self.content_layout.addWidget(self.display_label)

        self.status_label = QLabel()
        self.status_label.setWordWrap(True)
        self.status_label.setTextFormat(Qt.TextFormat.PlainText)
        self.status_label.setStyleSheet("color: #D9B26F; font-size: 11px;")
        self.status_label.hide()
        self.content_layout.addWidget(self.status_label)

        self.presence_label = QLabel()
        self.presence_label.setWordWrap(True)
        self.presence_label.setTextFormat(Qt.TextFormat.PlainText)
        self.presence_label.setStyleSheet("color: #7E889B; font-size: 11px;")
        self.presence_label.hide()
        self.content_layout.addWidget(self.presence_label)

        self._last_presence_key = None

        # Audio player setup
        self.player = QMediaPlayer()
        self.audio_output = QAudioOutput()
        self.player.setAudioOutput(self.audio_output)
        self.audio_output.setVolume(1.0)

        self.hide()

    def handle_link_click(self, url):
        if url == "anki":
            self.add_to_anki(manual_crop=True)
        elif url == "copy":
            self.copy_to_clipboard()
        elif url == "deepl":
            self.open_deepl()
        elif url == "jisho":
            self.open_jisho()
        elif url == "audio":
            self.play_audio()

    def add_to_anki(self, manual_crop=True):
        logger.info(f"Add to Anki clicked (manual_crop={manual_crop})")

        latest_data, latest_context = self.get_latest_data()
        if not latest_context:
            logger.warning("No context available for Anki")
            return
        if not latest_data:
            logger.warning("No entries available for Anki")
            return

        # Duplicate guard before any UI interaction (per-word, not per-sentence)
        entry = latest_data[0]
        dedup_key = (entry.written_form or entry.reading or "").strip()
        dedup_tag = None

        if dedup_key:
            anki = self._get_anki_client()
            existing_notes, dedup_tag = self._find_anki_notes_for_key(dedup_key, anki=anki)
            if existing_notes:
                msg = f"Already in Anki: {dedup_key}"
                self._show_status_message(msg)
                return
        
        if manual_crop:
            # Give the popup time to actually disappear on screen before the
            # region-selector overlay appears, without freezing the UI thread for
            # it (a blocking time.sleep here used to stall the whole Qt event loop -
            # including this widget's own 10ms update timer - for 200ms on every
            # single Anki add).
            self.hide_popup()
            QTimer.singleShot(200, lambda: self._launch_manual_crop_for_anki(latest_context, latest_data, dedup_tag))
            return

        # Reuse last manual crop if user selects then presses Alt+A
        logger.info("Spawning Anki add thread")
        threading.Thread(target=self._add_to_anki_thread,
                          args=(self.last_manual_crop_rect, latest_context, latest_data, dedup_tag)).start()

    def _launch_manual_crop_for_anki(self, latest_context, latest_data, dedup_tag):
        logger.info("Launching region selector for manual crop")
        crop_rect = RegionSelector.get_region()
        logger.info(f"Region selector result: {crop_rect}")
        if not crop_rect:
            logger.info("Manual crop cancelled")
            return
        self.last_manual_crop_rect = crop_rect

        logger.info("Spawning Anki add thread")
        threading.Thread(target=self._add_to_anki_thread,
                          args=(crop_rect, latest_context, latest_data, dedup_tag)).start()

    def _show_status_message(self, message: str, duration_ms: int = 2000):
        self.status_label.setText(message)
        self.status_label.show()
        self._refresh_popup_size()

        def clear_message():
            self.status_label.clear()
            self.status_label.hide()
            self._refresh_popup_size()

        if duration_ms > 0:
            QTimer.singleShot(duration_ms, clear_message)

    def _set_presence_label(self, text: str = "", color: str = "#7E889B", visible: bool = True):
        if not visible:
            if not self._presence_visible:
                return
            self.presence_label.clear()
            self.presence_label.hide()
            self._presence_visible = False
            self._refresh_popup_size()
            return
        self.presence_label.setStyleSheet(f"color: {color}; font-size: 11px;")
        self.presence_label.setText(text)
        self.presence_label.show()
        self._presence_visible = True
        self._refresh_popup_size()

    def _get_anki_client(self):
        from src.utils.anki import AnkiConnect
        if self._anki_client is None or self._anki_client_url != config.anki_url:
            self._anki_client = AnkiConnect(config.anki_url)
            self._anki_client_url = config.anki_url
        return self._anki_client

    def _get_cached_model_fields(self, anki, model_name: str) -> List[str]:
        cache_key = (anki.url, model_name)
        now = time.monotonic()
        cached = self._anki_model_fields_cache.get(cache_key)
        if cached and (now - cached[0]) < 60.0:
            return cached[1]
        fields = anki.get_model_field_names(model_name)
        if fields is not None:
            self._anki_model_fields_cache[cache_key] = (now, fields)
            return fields
        return []

    def _dedup_tag_for_key(self, dedup_key: str) -> Optional[str]:
        if not dedup_key:
            return None
        dedup_hash = hashlib.sha1(dedup_key.encode("utf-8")).hexdigest()[:12]
        return f"mp_word_{dedup_hash}"

    def _find_anki_notes_for_key(self, dedup_key: str, anki=None, model_fields: Optional[List[str]] = None):
        """Find notes matching this word/read with tag or front/reading fields in a single combined query."""
        if not dedup_key:
            return [], None

        if not anki:
            anki = self._get_anki_client()

        dedup_tag = self._dedup_tag_for_key(dedup_key)
        clauses = []

        if dedup_tag:
            clauses.append(f'tag:{dedup_tag}')

        try:
            if model_fields is None:
                model_fields = self._get_cached_model_fields(anki, config.anki_model_name)
        except Exception as e:
            logger.debug(f"Model field lookup failed: {e}")
            model_fields = []

        safe_term = dedup_key.replace('"', '\\"')
        word_fields = [
            f for f in model_fields
            if f.lower() in ["front", "word", "expression", "vocab", "kanji", "kana", "reading",
                              "furigana", "expressionreading", "selectiontext"]
        ]
        # Also include the explicitly configured expression field if set
        if config.anki_field_expression:
            explicit = next((f for f in model_fields if f.lower() == config.anki_field_expression.lower()), None)
            if explicit and explicit not in word_fields:
                word_fields.append(explicit)
        for field_name in word_fields:
            clauses.append(f'{field_name}:"{safe_term}"')

        if not clauses:
            return [], dedup_tag

        combined_clause = clauses[0] if len(clauses) == 1 else f"({' OR '.join(clauses)})"
        query = f'deck:"{config.anki_deck_name}" {combined_clause}'

        try:
            found = anki.find_notes(query)
            if found is None:
                return None, dedup_tag
            return list(dict.fromkeys(found)), dedup_tag
        except Exception as e:
            logger.debug(f"Anki query failed for '{query}': {e}")
            return None, dedup_tag

    def _trigger_debounced_presence_check(self):
        dedup_key = self._pending_presence_key
        if not dedup_key or not config.anki_show_hover_status or not self.is_visible:
            return
        if time.monotonic() < self._anki_unreachable_until:
            return
        threading.Thread(target=self._check_anki_presence, args=(dedup_key,), daemon=True).start()

    def _check_anki_presence(self, dedup_key: str):
        try:
            if time.monotonic() < self._anki_unreachable_until:
                return
            anki = self._get_anki_client()
            existing_notes, _ = self._find_anki_notes_for_key(dedup_key, anki=anki)
            if existing_notes is None:
                self._anki_unreachable_until = time.monotonic() + 10.0
                return

            is_present = bool(existing_notes)
            cache_key = (config.anki_deck_name, config.anki_model_name, dedup_key)
            self._anki_presence_cache[cache_key] = (time.monotonic(), is_present)
            self._anki_presence_cache.move_to_end(cache_key)
            if len(self._anki_presence_cache) > 512:
                self._anki_presence_cache.popitem(last=False)

            def update_label():
                if dedup_key != self._last_presence_key:
                    return  # stale
                if is_present:
                    self._set_presence_label(text="Anki · already in deck", color="#7EC699", visible=True)
                else:
                    self._set_presence_label(text="Anki · new", color="#7E889B", visible=True)

            QTimer.singleShot(0, update_label)
        except Exception as e:
            logger.debug(f"Presence check failed: {e}")

    def open_jisho(self):
        latest_data, latest_context = self.get_latest_data()
        term = None

        if latest_data:
            entry = latest_data[0]
            term = (entry.written_form or entry.reading or "").strip()

        if not term and latest_context:
            term = (latest_context.get("context_text", "") or "").strip()

        if not term:
            logger.debug("Jisho lookup skipped: no term available")
            return

        import webbrowser
        import urllib.parse

        encoded_term = urllib.parse.quote(term)
        url = f"https://jisho.org/search/{encoded_term}"
        webbrowser.open(url)

    def _resolve_local_audio(self, word: str, reading: str) -> Optional[str]:
        """Looks up a local/embedded audio source (from an imported Yomitan audio dictionary) for word+reading.
        Returns a local file path, a direct URL, or None if nothing is available offline."""
        lookup = getattr(self, 'lookup', None)
        dictionary = getattr(lookup, 'dictionary', None)
        audio_map = getattr(dictionary, 'audio_map', None)
        if not audio_map:
            return None

        for key in ((word, reading), (word, ""), ("", reading)):
            sources = audio_map.get(key)
            if sources:
                return sources[0]
        return None

    def play_audio(self):
        latest_data, _ = self.get_latest_data()
        if not latest_data:
            return

        entry = latest_data[0]
        word = entry.written_form or ""
        reading = entry.reading or ""
        
        if not word and not reading:
            return

        local_audio = self._resolve_local_audio(word, reading)
        if local_audio:
            logger.info(f"Playing local/embedded audio: {local_audio}")
            if os.path.isfile(local_audio):
                self.player.setSource(QUrl.fromLocalFile(local_audio))
            else:
                self.player.setSource(QUrl(local_audio))
            self.player.play()
            return

        safe_word = urllib.parse.quote(word)
        safe_reading = urllib.parse.quote(reading)
        
        url_str = f"https://assets.languagepod101.com/dictionary/japanese/audiomp3.php?kanji={safe_word}&kana={safe_reading}"
        logger.info(f"Playing audio from: {url_str}")
        
        self.player.setSource(QUrl(url_str))
        self.player.play()

    def open_deepl(self):
        if not self._latest_context:
            return
        
        import webbrowser
        import urllib.parse
        
        text = self._latest_context.get("context_text", "")
        if not text:
            return
            
        encoded_text = urllib.parse.quote(text)
        url = f"https://www.deepl.com/translator#ja/en/{encoded_text}"
        webbrowser.open(url)

    def _add_to_anki_thread(self, manual_crop_rect=None, context=None, entries=None, dedup_tag=None):
        from src.utils.anki import AnkiConnect
        import base64
        from io import BytesIO
        
        anki = AnkiConnect(config.anki_url)
        deck_name = config.anki_deck_name
        model_name = config.anki_model_name
        if not anki.is_connected():
            logger.error("Anki is not connected")
            return
        logger.info("Anki add thread started")

        # Fallback to latest if not passed (should not happen)
        context = context or self._latest_context
        entries = entries or self._latest_data
        if not entries:
            logger.warning("Anki add thread: no entries")
            return
        
        entry = entries[0] # Use the first entry
        
        # Prepare data
        word = entry.written_form or ""
        reading = entry.reading or ""
        meanings = []
        for sense in entry.senses:
            meanings.append("; ".join(sense.get('glosses', [])))
        meaning_str = "<br>".join(meanings)
        
        sentence = context.get("context_text", "") or ""
        safe_word = word or reading or sentence
        screenshot = context.get("screenshot")
        context_box = context.get("context_box")
        scan_geometry = context.get("scan_geometry") # (x, y, w, h)
        
        logger.debug(f"Anki Context Box: {context_box}")
        logger.debug(f"Manual crop passed in: {manual_crop_rect}; last saved: {self.last_manual_crop_rect}")
        logger.debug(f"Context text: {sentence}")

        screenshot_filename = f"meikipop_{int(time.time())}.png"
        screenshot_field = ""
        
        if screenshot:
            from PIL import Image
            # Convert mss screenshot to PIL Image
            img = Image.frombytes("RGB", screenshot.size, screenshot.bgra, "raw", "BGRX")
            
            # Crop logic
            crop_coords = None # (left, top, right, bottom) relative to image
            if manual_crop_rect is None and self.last_manual_crop_rect:
                manual_crop_rect = self.last_manual_crop_rect
            
            if manual_crop_rect and scan_geometry:
                # Manual crop
                # manual_crop_rect is QRect in absolute screen coords
                # scan_geometry is (off_x, off_y, w, h)
                
                off_x, off_y, scan_w, scan_h = scan_geometry
                
                # Calculate relative coordinates
                rel_x = manual_crop_rect.x() - off_x
                rel_y = manual_crop_rect.y() - off_y
                rel_w = manual_crop_rect.width()
                rel_h = manual_crop_rect.height()
                
                # Ensure within bounds
                left = max(0, rel_x)
                top = max(0, rel_y)
                right = min(img.width, rel_x + rel_w)
                bottom = min(img.height, rel_y + rel_h)
                
                if right > left and bottom > top:
                    crop_coords = (left, top, right, bottom)
                    logger.debug(f"Manual Crop: {crop_coords}")
                else:
                    logger.warning("Manual crop outside of scan area")

            elif context_box:
                # Auto smart crop
                width, height = img.size
                logger.debug(f"Original Image Size: {width}x{height}")
                
                # Calculate coordinates from normalized box
                c_x = context_box.center_x * width
                c_y = context_box.center_y * height
                b_w = context_box.width * width
                b_h = context_box.height * height
                
                left = c_x - (b_w / 2)
                top = c_y - (b_h / 2)
                right = c_x + (b_w / 2)
                bottom = c_y + (b_h / 2)
                
                logger.debug(f"Calculated Crop: {left}, {top}, {right}, {bottom}")
                
                # Add padding (e.g., 50px or 10% of dimension)
                padding_x = 50
                padding_y = 50
                
                left = max(0, int(left - padding_x))
                top = max(0, int(top - padding_y))
                right = min(width, int(right + padding_x))
                bottom = min(height, int(bottom + padding_y))
                
                logger.debug(f"Padded Crop: {left}, {top}, {right}, {bottom}")
                
                if right > left and bottom > top:
                    crop_coords = (left, top, right, bottom)

            if crop_coords:
                img = img.crop(crop_coords)
                logger.debug("Image cropped successfully")
            else:
                logger.debug("No crop applied; using full screenshot")
            
            buffered = BytesIO()
            img.save(buffered, format="PNG")
            img_str = base64.b64encode(buffered.getvalue()).decode()
            anki.store_media_file(screenshot_filename, img_str)
            screenshot_field = f'<img src="{screenshot_filename}">'

        # Check if we need to create the Meikipop model
        if model_name == "Meikipop Card":
            available_models = anki.get_model_names()
            if available_models and model_name not in available_models:
                logger.info(f"Creating new Anki model: {model_name}")
                
                # Define model structure
                in_order_fields = [
                    "Kana",
                    "Sentence",
                    "Picture",
                    "Meaning",
                    "Meaning Japanese",
                    "Pitch",
                    "Reading",
                    "WordAudio",
                ]
                
                css = """
/* Base card styling */
.card {
  font-family: "Hiragino Sans", "Yu Gothic", "Meiryo", "MS PGothic", arial, sans-serif;
  color: #ffffff;
  text-align: center;
  padding: 0;
  margin: 0;
  height: 100vh;
  width: 100vw;
  display: flex;
  flex-direction: column;
  justify-content: center;
  overflow: hidden;
  position: fixed;
  top: 0;
  left: 0;
}

* {
  background: #1a1a1a;
}

html {
  background: #1a1a1a;
  min-height: 100vh;
}

body {
  background: #1a1a1a;
  margin: 0;
  padding: 0;
  overflow: hidden;
}

/* Front card specific */
.card-front {
  display: flex;
  flex-direction: column;
  justify-content: center;
  align-items: center;
  height: 100vh;
  padding: 20px;
}

/* Back card specific */
.card-back {
  display: flex;
  flex-direction: column;
  justify-content: center;
  align-items: center;
  height: 100vh;
  padding: 20px;
}

/* Japanese text (main word/phrase) */
.japanese-text {
  font-size: 52px;
  font-weight: 300;
  letter-spacing: 4px;
  margin-bottom: 12px;
  line-height: 1.3;
  color: #ffffff;
}

/* Context/sentence text below main word */
.context-text {
  font-size: 17px;
  color: #a0a0a0;
  margin-bottom: 8px;
  max-width: 700px;
}

/* Sentence on back */
.sentence-text {
  font-size: 19px;
  color: #b8b8b8;
  margin: 8px 0 15px 0;
  line-height: 1.4;
}

/* Image container */
.image-container {
  max-width: 90%;
  max-height: 35vh;
  margin: 15px auto;
  border-radius: 6px;
  overflow: hidden;
  box-shadow: 0 8px 24px rgba(0, 0, 0, 0.5);
}

.image-container img,
img {
  width: 100%;
  height: auto;
  max-height: 35vh;
  display: block;
  object-fit: contain;
}

/* Divider line */
.divider {
  width: 60%;
  height: 1px;
  background: linear-gradient(90deg, transparent, #444, transparent);
  margin: 12px auto;
}

/* Meaning text */
.meaning-text {
  font-size: 18px;
  color: #d0d0d0;
  margin: 10px 0;
  line-height: 1.5;
}

.meaning.japanese {
  font-size: 20px;
  color: #b0b0b0;
  margin: 8px 0;
  font-weight: 300;
}

/* Pitch accent */
.accent-graph {
  font-size: 90%;
  transform: scaleX(1);
  margin: 8px 0;
  opacity: 0.85;
}

.reading {
  font-size: 18px;
  color: #b0b0b0;
  margin: 6px 0;
}

/* Furigana styling - hidden by default, shown on hover */
ruby rt {
  font-size: 0.5em;
  color: #999;
  opacity: 0;
  transition: opacity 0.3s ease;
}

ruby:hover rt {
  opacity: 1;
}

/* Alternative: hide furigana on mobile tap/touch */
@media (hover: none) {
  ruby rt {
    opacity: 0;
  }
  
  ruby:active rt {
    opacity: 1;
  }
}
"""
                
                front_template = """
<div class="card-front">
  <div class="japanese-text">{{furigana:Kana}}</div>
  <!--{{#Sentence}}
  <div class="context-text">{{Sentence}}</div>
  {{/Sentence}}-->
</div>
"""
                
                back_template = """
<div class="card-back">
  <div class="japanese-text">{{furigana:Kana}}</div>
  {{#Sentence}}
  <div class="sentence-text">{{Sentence}}</div>
  {{/Sentence}}
  
    {{#Picture}}
    <div class="image-container">
        {{Picture}}
    </div>
    {{/Picture}}

    {{#WordAudio}}
    <div class="meaning-text">[sound:{{WordAudio}}]</div>
    {{/WordAudio}}
  
  <div class="divider"></div>
  
  <div class="meaning-text">{{Meaning}}</div>
  
  {{#Meaning Japanese}}
  <div class="meaning japanese">{{Meaning Japanese}}</div>
  {{/Meaning Japanese}}
  
  {{#Pitch}}
  <div class="accent-graph">{{Pitch}}</div>
  <div class="reading">{{Reading}}</div>
  {{/Pitch}}
</div>
"""
                
                card_templates = [{
                    "Name": "Card 1",
                    "Front": front_template,
                    "Back": back_template
                }]
                
                result = anki.create_model(model_name, in_order_fields, css, card_templates)
                if result and result.get('error'):
                    logger.error(f"Failed to create model: {result.get('error')}")
                    return
                self._anki_model_fields_cache.pop((anki.url, model_name), None)
                logger.info(f"Created model: {result}")

        # Get model fields
        model_fields = anki.get_model_field_names(model_name)
        if not model_fields:
            logger.error(f"Could not get fields for model: {model_name}")
            return

        logger.info(f"Model '{model_name}' fields: {model_fields}")

        fields = {}

        # Helper: resolve a configured field name to an actual model field (case-insensitive)
        def resolve_field(configured_name, heuristic_names):
            """Return the model field matching configured_name (if set), else first heuristic match."""
            if configured_name:
                match = next((f for f in model_fields if f.lower() == configured_name.lower()), None)
                if match:
                    return match
                logger.warning(f"Configured Anki field '{configured_name}' not found in model '{model_name}'. Falling back to heuristics.")
            return next((f for f in model_fields if f.lower() in heuristic_names), None)

        # 1. Identify target fields — config overrides take priority, heuristics as fallback
        target_word = resolve_field(
            config.anki_field_expression,
            ["front", "word", "expression", "vocab", "kanji", "selectiontext"]
        )
        target_reading = resolve_field(
            config.anki_field_reading,
            ["reading", "kana", "furigana", "expressionreading"]
        )
        target_meaning = resolve_field(
            config.anki_field_glossary,
            ["meaning", "glossary", "definition", "english", "maindefinition"]
        )
        target_sentence = resolve_field(
            config.anki_field_sentence,
            ["sentence", "context", "example"]
        )
        target_picture = resolve_field(
            config.anki_field_picture,
            ["picture", "image", "screenshot", "definitionpicture"]
        )
        target_audio = resolve_field(
            config.anki_field_audio,
            ["audio", "wordaudio", "sound", "expressionaudio"]
        )
        target_sentence_audio = resolve_field(
            config.anki_field_sentence_audio,
            ["sentenceaudio", "audio-media"]
        )
        target_frequency = resolve_field(
            config.anki_field_frequency,
            ["frequency", "freqsort", "freq", "freqrank"]
        )
        target_pitch = resolve_field(
            config.anki_field_pitch,
            ["pitch", "pitchaccent", "accent", "accentgraph"]
        )
        target_back = next((f for f in model_fields if f.lower() == "back"), None)

        # Decide where to drop audio. Prefer dedicated audio field, otherwise fall back to an existing field so Anki can inject the sound tag.
        fallback_audio_field = target_audio or target_back or target_word or target_reading or (model_fields[0] if model_fields else None)
        audio_payload = None
        if fallback_audio_field and (word or reading):
            import urllib.parse

            local_audio = self._resolve_local_audio(word, reading)
            audio_filename = f"meikipop-audio-{datetime.datetime.now().strftime('%Y-%m-%d-%H-%M-%S')}.mp3"

            if local_audio and os.path.isfile(local_audio):
                audio_filename = f"meikipop-audio-{datetime.datetime.now().strftime('%Y-%m-%d-%H-%M-%S')}{os.path.splitext(local_audio)[1]}"
                audio_entry = {
                    "path": local_audio,
                    "filename": audio_filename,
                    "fields": [fallback_audio_field],
                }
                logger.info(f"Using local dictionary audio: {local_audio}")
            else:
                audio_url = local_audio if local_audio else None
                if not audio_url:
                    safe_word = urllib.parse.quote(word or reading)
                    safe_reading = urllib.parse.quote(reading or word)
                    audio_url = f"https://assets.languagepod101.com/dictionary/japanese/audiomp3.php?kanji={safe_word}&kana={safe_reading}"
                audio_entry = {
                    "url": audio_url,
                    "filename": audio_filename,
                    "skipHash": "7e2c2f954ef6051373ba916f000168dc",
                    "fields": [fallback_audio_field],
                }
            # If there is a separate sentence-audio field, attach audio there too
            # (sentence audio from a live source isn't available, but we leave the field
            # wired so AnkiConnect can inject it alongside the word audio)
            audio_payload = [audio_entry]
            if not target_audio:
                logger.info(f"No dedicated audio field on model; injecting audio into '{fallback_audio_field}'.")
        elif target_audio:
            logger.debug("Audio field present but no word/reading to fetch audio for.")
        else:
            logger.debug("No audio field found on model and no fallback available; skipping audio attach.")

        # Extract frequency value from entry tags (e.g. "Freq: 1234" -> "1234")
        freq_value = ""
        if entry.frequency_tags:
            import re as _re
            for ftag in sorted(entry.frequency_tags):
                m = _re.search(r'[\d,]+', ftag)
                if m:
                    freq_value = m.group(0).replace(',', '')
                    break
            if not freq_value:
                freq_value = next(iter(sorted(entry.frequency_tags)), "")

        # 2. Populate fields
        if target_word:
            fields[target_word] = word or reading or sentence
        
        if target_reading:
            # Special handling for "Kana" field in Meikipop Card which expects Word[Reading] for furigana
            if model_name == "Meikipop Card":
                 if word and reading:
                     fields[target_reading] = f"{word}[{reading}]"
                 elif word:
                     fields[target_reading] = word
                 elif reading:
                     fields[target_reading] = reading
                 else:
                     fields[target_reading] = sentence or safe_word or "(empty)"
            else:
                 fields[target_reading] = reading or word or sentence
            
        if target_meaning:
            fields[target_meaning] = meaning_str
            
        if target_sentence:
            fields[target_sentence] = sentence
            
        if target_picture:
            fields[target_picture] = screenshot_field

        if target_frequency and freq_value:
            fields[target_frequency] = freq_value

        if target_pitch and entry.pitch_accents:
            fields[target_pitch] = ", ".join(str(p) for p in entry.pitch_accents)

        # sentence_audio: capture a rolling clip of real system/loopback audio (if enabled) so the
        # actual line-read from the game/video is attached, instead of just a synthesized word reading.
        sentence_audio_field_value = ""
        if target_sentence_audio and config.enable_sentence_audio_capture:
            try:
                from src.utils.audio_recorder import audio_recorder
                clip_bytes = audio_recorder.get_clip_wav_bytes(config.sentence_audio_duration_seconds)
                if clip_bytes:
                    sentence_audio_filename = f"meikipop-sentence-audio-{datetime.datetime.now().strftime('%Y-%m-%d-%H-%M-%S')}.wav"
                    anki.store_media_file(sentence_audio_filename, base64.b64encode(clip_bytes).decode())
                    sentence_audio_field_value = f"[sound:{sentence_audio_filename}]"
                    logger.info(f"Captured {config.sentence_audio_duration_seconds}s of sentence audio -> {sentence_audio_filename}")
                else:
                    logger.debug("No sentence audio available (buffer empty or capture unsupported on this platform).")
            except Exception as e:
                logger.warning(f"Failed to capture sentence audio: {e}")
        # This prevents AnkiConnect from rejecting the note due to a missing required field.
        if target_sentence_audio:
            fields[target_sentence_audio] = sentence_audio_field_value

        # 3. Handle "Back" field (catch-all for Basic cards)
        if target_back:
            # If we have specific fields for meaning/sentence/picture, we might not want to duplicate them in Back,
            # UNLESS it's a Basic card where Back is the only place for them.
            # If we found target_meaning, target_sentence, OR target_picture, we assume it's a specialized card.
            # If we ONLY found target_word and target_back (like Basic Card), we dump everything in Back.
            
            is_basic_style = not (target_meaning or target_sentence or target_picture)
            
            if is_basic_style:
                content = []
                if reading: content.append(reading)
                if meaning_str: content.append(meaning_str)
                if sentence: content.append(f"<br>{sentence}")
                if screenshot_field: content.append(f"<br>{screenshot_field}")
                fields[target_back] = "<br>".join(content)

        if not fields:
            # Fallback: avoid empty note error by stuffing primary field
            fallback_field = model_fields[0]
            fields[fallback_field] = word or reading or meaning_str or sentence or "(empty)"
            logger.warning(f"No target fields matched; falling back to {fallback_field}")

        preview = {k: (v[:80] + "…" if isinstance(v, str) and len(v) > 80 else v) for k, v in fields.items()}
        logger.info(f"Adding Anki note to deck='{deck_name}', model='{model_name}', fields={preview}")

        tags = ["meikipop"]
        if dedup_tag:
            tags.append(dedup_tag)

        result = anki.add_note(deck_name, model_name, fields, audio=audio_payload, tags=tags)
        if result:
            logger.info(f"Added note: {result}")
            dedup_key = (word or reading or "").strip()
            if dedup_key:
                cache_key = (deck_name, model_name, dedup_key)
                self._anki_presence_cache[cache_key] = (time.monotonic(), True)
                self._anki_presence_cache.move_to_end(cache_key)
                self._anki_unreachable_until = 0.0
        else:
            logger.error(f"Failed to add note. Fields were: {preview}")
            QTimer.singleShot(0, lambda: self._show_status_message("Anki says duplicate or add failed"))

    def copy_to_clipboard(self):
        logger.info("Copy to clipboard clicked")
        if not self._latest_context:
            return
        
        text = self._latest_context.get("context_text", "")
        QApplication.clipboard().setText(text)

    def _build_theme_palette(self) -> dict:
        c_bg = config.color_background
        c_fg = config.color_foreground
        return {
            "bg": c_bg,
            "fg": c_fg,
            "word": config.color_highlight_word,
            "read": config.color_highlight_reading,
            "muted": _blend_hex(c_fg, c_bg, 0.64),
            "subtle": _blend_hex(c_fg, c_bg, 0.42),
            "divider": _blend_hex(c_fg, c_bg, 0.16),
        }

    def _apply_frame_stylesheet(self):
        bg_color = QColor(config.color_background)
        r, g, b = bg_color.red(), bg_color.green(), bg_color.blue()
        a = config.background_opacity
        font_rule = f'font-family: "{config.font_family}";' if config.font_family else ""
        self.frame.setStyleSheet(f"""
            QFrame {{
                background-color: rgba({r}, {g}, {b}, {a});
                color: {config.color_foreground};
                border-radius: {config.border_radius}px;
                border: {config.border_width}px solid {config.border_color};
            }}
            QLabel {{
                background-color: transparent;
                border: none;
                {font_rule}
            }}
        """)
        palette = self._build_theme_palette()
        if hasattr(self, 'status_label'):
            self.status_label.setStyleSheet("color: #D9B26F; font-size: 11px;")
        if hasattr(self, 'presence_label'):
            self.presence_label.setStyleSheet(f"color: {palette['muted']}; font-size: 11px;")

    def _calibrate_empirically(self):
        logger.debug("--- Calibrating Font Metrics Empirically (One-Time) ---")

        # Log font info
        actual_font = self.display_label.font()
        font_info = QFontInfo(actual_font)
        logger.debug(f"[FONT DEBUG] Requested font family: '{config.font_family}' (or default)")
        logger.debug(f"[FONT DEBUG]   -> Actual resolved font family: '{font_info.family()}'")
        logger.debug(f"[FONT DEBUG]   -> Actual style name: '{font_info.styleName()}'")
        logger.debug(f"[FONT DEBUG]   -> Actual point size: {font_info.pointSize()}")
        logger.debug(f"[FONT DEBUG]   -> Actual pixel size: {font_info.pixelSize()}")
        logger.debug(f"[FONT DEBUG]   -> Is it bold? {font_info.bold()}")

        margins = self.content_layout.contentsMargins()
        border_width = getattr(config, 'border_width', 1)
        horizontal_padding = margins.left() + margins.right() + (border_width * 2)

        screen = QApplication.primaryScreen()
        # Use configured max width or fallback to screen percentage
        max_width_setting = getattr(config, 'max_popup_width', 500)
        self.max_content_width = max_width_setting - horizontal_padding

        header_font = QFont(config.font_family)
        header_font.setPixelSize(config.font_size_header)
        header_metrics = QFontMetrics(header_font)
        self.header_chars_per_line = self._find_chars_for_width(header_metrics, "Header")

        def_font = QFont(config.font_family)
        def_font.setPixelSize(config.font_size_definitions)
        def_metrics = QFontMetrics(def_font)
        self.def_chars_per_line = self._find_chars_for_width(def_metrics, "Definition")

        logger.debug(f"[CALIBRATE] Max content width: {self.max_content_width}px")
        logger.debug(f"[CALIBRATE] Empirically found {self.header_chars_per_line} header chars/line")
        logger.debug(f"[CALIBRATE] Empirically found {self.def_chars_per_line} definition chars/line")
        self.is_calibrated = True

    def _find_chars_for_width(self, metrics: QFontMetrics, name: str) -> int:
        low = 1
        high = 500
        best_fit = 1

        while low <= high:
            mid = (low + high) // 2
            if mid == 0: break

            test_string = 'x' * mid
            current_width = metrics.horizontalAdvance(test_string)

            if current_width <= self.max_content_width:
                best_fit = mid
                low = mid + 1
            else:
                high = mid - 1

        return best_fit if best_fit > 0 else 50

    def set_latest_data(self, data, context=None):
        with self._data_lock:
            self._latest_data = data
            self._latest_context = context

    def get_latest_data(self):
        with self._data_lock:
            return self._latest_data, self._latest_context

    def process_latest_data_loop(self):
        if not self.is_calibrated:
            self._calibrate_empirically()

        latest_data, latest_context = self.get_latest_data()
        if latest_data and latest_data != self._last_latest_data:
            # update popup content
            self._update_popup_content(latest_data)
        self._last_latest_data = latest_data
        self._last_latest_context = latest_context

        if latest_data and self.input_loop.is_virtual_hotkey_down() and config.is_enabled:
            self.show_popup()

            # Gate all 5 Alt+* shortcut checks behind a single 'alt' check
            if self.input_loop.is_key_pressed('alt'):
                anki_pressed = self.input_loop.is_key_pressed('alt+a')
                if anki_pressed and not self.anki_shortcut_was_pressed:
                    self.add_to_anki(manual_crop=True)
                self.anki_shortcut_was_pressed = anki_pressed

                copy_pressed = self.input_loop.is_key_pressed('alt+c')
                if copy_pressed and not self.copy_shortcut_was_pressed:
                    self.copy_to_clipboard()
                self.copy_shortcut_was_pressed = copy_pressed

                jisho_pressed = self.input_loop.is_key_pressed('alt+j')
                if jisho_pressed and not self.jisho_shortcut_was_pressed:
                    self.open_jisho()
                self.jisho_shortcut_was_pressed = jisho_pressed

                deepl_pressed = self.input_loop.is_key_pressed('alt+d')
                if deepl_pressed and not self.deepl_shortcut_was_pressed:
                    self.open_deepl()
                self.deepl_shortcut_was_pressed = deepl_pressed

                audio_pressed = self.input_loop.is_key_pressed('alt+p')
                if audio_pressed and not self.audio_shortcut_was_pressed:
                    self.play_audio()
                self.audio_shortcut_was_pressed = audio_pressed
            else:
                self.anki_shortcut_was_pressed = False
                self.copy_shortcut_was_pressed = False
                self.jisho_shortcut_was_pressed = False
                self.deepl_shortcut_was_pressed = False
                self.audio_shortcut_was_pressed = False
        else:
            self.hide_popup()

        # Optional Anki presence indicator on hover
        if config.anki_show_hover_status and latest_data and self.is_visible:
            entry = latest_data[0]
            presence_key = (entry.written_form or entry.reading or "").strip()
            if presence_key and presence_key != self._last_presence_key:
                self._last_presence_key = presence_key
                cache_key = (config.anki_deck_name, config.anki_model_name, presence_key)
                cached = self._anki_presence_cache.get(cache_key)
                if cached and (time.monotonic() - cached[0]) < 120.0:
                    self._anki_presence_cache.move_to_end(cache_key)
                    if cached[1]:
                        self._set_presence_label(text="Anki · already in deck", color="#7EC699", visible=True)
                    else:
                        self._set_presence_label(text="Anki · new", color="#7E889B", visible=True)
                else:
                    self._pending_presence_key = presence_key
                    self._presence_debounce_timer.start(120)
            elif not presence_key:
                self._last_presence_key = None
                self._pending_presence_key = None
                if self._presence_debounce_timer.isActive():
                    self._presence_debounce_timer.stop()
                self._set_presence_label(visible=False)
        else:
            self._last_presence_key = None
            self._pending_presence_key = None
            if self._presence_debounce_timer.isActive():
                self._presence_debounce_timer.stop()
            self._set_presence_label(visible=False)

        if self.is_visible:
            mouse_pos = QCursor.pos()
            if mouse_pos != self._last_moved_pos:
                self._last_moved_pos = mouse_pos
                self.move_to(mouse_pos.x(), mouse_pos.y())

    def _generate_entry_html(self, entry: DictionaryEntry, index: int, palette: Optional[dict] = None) -> tuple[str, float]:
        palette = palette or self._build_theme_palette()
        c_word = palette["word"]
        c_read = palette["read"]
        c_fg = palette["fg"]
        c_muted = palette["muted"]
        c_subtle = palette["subtle"]

        fs_head = config.font_size_header
        fs_def = config.font_size_definitions

        safe_written = html_lib.escape(entry.written_form or "")
        safe_reading = html_lib.escape(entry.reading or "")
        safe_matched = html_lib.escape(entry.matched_text or "")

        freq_label, extra_freq_tags = (
            _extract_frequency_parts(entry.frequency_tags)
            if config.show_frequency else ("", [])
        )
        pitch_str = (
            "".join(_format_pitch_accent(p) for p in entry.pitch_accents)
            if config.show_pitch_accent and entry.pitch_accents else ""
        )

        # --- Secondary entries: condensed, single-column scan lines ---
        if index > 0:
            sec_fs = max(11, fs_def - 1)
            sec_meta_fs = max(10, fs_def - 2)
            head_parts = [f'<span style="font-weight:600; color:{c_fg};">{safe_written}</span>']
            if safe_reading:
                head_parts.append(f'<span style="color:{c_read};">{safe_reading}</span>')
            if pitch_str:
                head_parts.append(f'<span style="color:{c_subtle}; font-size:{sec_meta_fs}px;">{pitch_str}</span>')
            if freq_label:
                head_parts.append(f'<span style="color:{c_subtle}; font-size:{sec_meta_fs}px;">· {html_lib.escape(freq_label)}</span>')

            sense_snippets = []
            for sense in entry.senses[:3]:
                gloss_list = sense.get('glosses', [])
                if not gloss_list:
                    continue
                joined = "; ".join(gloss_list)
                # Flatten block/line breaks in structured HTML glosses so secondary rows stay compact
                if "<" in joined:
                    joined = re.sub(r'<[^>]+>', ' ', joined)
                    joined = re.sub(r'\s+', ' ', joined).strip()
                sense_snippets.append(joined)

            gloss_summary = " · ".join(sense_snippets)
            if len(gloss_summary) > 130:
                gloss_summary = gloss_summary[:127].rstrip() + "…"

            line_html = (
                f'<div style="font-size:{sec_fs}px; line-height:1.35; margin: 1px 0;">'
                f'{"&nbsp;".join(head_parts)}'
                f'<span style="color:{c_subtle};">&nbsp;—&nbsp;</span>'
                f'<span style="color:{c_muted};">{gloss_summary}</span>'
                f'</div>'
            )
            plain_len = len(entry.written_form or "") + len(entry.reading or "") + len(gloss_summary) + 6
            return line_html, plain_len / max(1, self.def_chars_per_line)

        # --- Primary entry: clear typographic hierarchy ---
        read_fs = max(11, fs_head - 2)
        meta_fs = max(10, fs_def - 2)

        left_header = f'<span style="font-size:{fs_head}px; font-weight:600; color:{c_word};">{safe_written}</span>'
        if safe_reading:
            left_header += f'&nbsp;&nbsp;<span style="font-size:{read_fs}px; color:{c_read};">{safe_reading}</span>'
        if pitch_str:
            left_header += f'&nbsp;&nbsp;<span style="font-size:{max(10, fs_head - 3)}px; color:{c_muted};">{pitch_str}</span>'

        right_header = ""
        if freq_label:
            right_header = f'<td align="right" valign="baseline" style="font-size:{meta_fs}px; color:{c_muted}; white-space:nowrap;">{html_lib.escape(freq_label)}</td>'

        header_html = (
            f'<table width="100%" cellpadding="0" cellspacing="0" style="margin-bottom: 2px;">'
            f'<tr><td valign="baseline">{left_header}</td>{right_header}</tr>'
            f'</table>'
        )

        # Quiet metadata sub-line (inflected surface, deconjugation, tags, extra frequency labels)
        meta_parts = []
        if safe_matched and entry.matched_text != entry.written_form:
            meta_parts.append(f'<span style="color:{c_muted};">{safe_matched} → {safe_written}</span>')

        if entry.deconjugation_process and config.show_deconjugation:
            filtered_process = [p for p in entry.deconjugation_process if p and not (p.startswith('(') and p.endswith(')'))]
            if filtered_process:
                deconj_str = ", ".join(filtered_process)
            else:
                deconj_str = " ← ".join(p for p in entry.deconjugation_process if p)
            if deconj_str:
                meta_parts.append(html_lib.escape(deconj_str))

        if config.show_tags and entry.tags:
            meta_parts.extend(html_lib.escape(tag) for tag in sorted(list(entry.tags)))

        if extra_freq_tags:
            meta_parts.extend(html_lib.escape(tag) for tag in extra_freq_tags)

        tags_html = ""
        if meta_parts:
            tags_html = (
                f'<div style="margin-bottom: 5px; font-size:{meta_fs}px; color:{c_subtle};">'
                f'{" &nbsp;·&nbsp; ".join(meta_parts)}'
                f'</div>'
            )

        # --- Definitions ---
        defs_html = f'<div style="font-size:{fs_def}px; color:{c_fg}; line-height:1.38;">'
        def_text_parts_calc = []
        multi_sense = len(entry.senses) > 1

        if config.compact_mode:
            def_parts = []
            for idx, sense in enumerate(entry.senses):
                glosses = "; ".join(sense.get('glosses', []))
                pos_str = ""
                if config.show_pos and sense.get('pos'):
                    pos_str = f'<span style="color:{c_muted}; font-size:{meta_fs}px;">({html_lib.escape(", ".join(sense["pos"]))})</span> '
                num_str = f'<span style="color:{c_subtle};">{idx + 1}.</span> ' if multi_sense else ""
                entry_str = f'{num_str}{pos_str}{glosses}'
                def_parts.append(entry_str)
                def_text_parts_calc.append(entry_str)
            defs_html += f' <span style="color:{c_subtle};">·</span> '.join(def_parts)
        else:
            for idx, sense in enumerate(entry.senses):
                glosses = "; ".join(sense.get('glosses', []))
                pos_str = ""
                if config.show_pos and sense.get('pos'):
                    pos_str = f'<span style="color:{c_muted}; font-size:{meta_fs}px;">({html_lib.escape(", ".join(sense["pos"]))})</span> '
                num_str = f'<span style="color:{c_subtle};">{idx + 1}.</span> ' if multi_sense else ""
                entry_str = f'<div style="margin-top: 2px; margin-bottom: 3px;">{num_str}{pos_str}{glosses}</div>'
                defs_html += entry_str
                def_text_parts_calc.append(glosses)

        defs_html += "</div>"
        full_html = f"{header_html}{tags_html}{defs_html}"

        header_len = len(entry.written_form or "") + len(entry.reading or "") + (len(freq_label) + 4 if freq_label else 4)
        max_ratio = header_len / max(1, self.header_chars_per_line)

        for text in def_text_parts_calc:
            clean_text = re.sub(r'<[^>]+>', '', text) if "<" in text else text
            max_ratio = max(max_ratio, len(clean_text) / max(1, self.def_chars_per_line))

        return full_html, max_ratio

    def _build_action_bar_html(self, palette: dict, match_count: int) -> str:
        c_muted = palette["muted"]
        c_subtle = palette["subtle"]
        c_divider = palette["divider"]
        actions = [
            ("audio", "Audio", "P"),
            ("anki", "Anki", "A"),
            ("copy", "Copy", "C"),
            ("jisho", "Jisho", "J"),
            ("deepl", "DeepL", "D"),
        ]
        links_html = "&nbsp;&nbsp;&nbsp;".join(
            f'<a href="{href}" style="color:{c_muted}; text-decoration:none;">{label} '
            f'<span style="color:{c_subtle};">Alt+{key}</span></a>'
            for href, label, key in actions
        )
        right_cell = ""
        if match_count > 1:
            right_cell = f'<td align="right" style="color:{c_subtle}; white-space:nowrap;">{match_count} matches</td>'

        return (
            f'<table width="100%" cellpadding="0" cellspacing="0" style="font-size: 10px;">'
            f'<tr><td>{links_html}</td>{right_cell}</tr>'
            f'</table>'
            f'<hr size="1" style="background-color:{c_divider}; border:none; margin-top: 5px; margin-bottom: 7px;" />'
        )

    def _update_popup_content(self, entries: Optional[List[DictionaryEntry]]):
        if not self.is_calibrated or not entries:
            return

        entries_to_show = entries[:min(len(entries), MAX_DICT_ENTRIES)]
        palette = self._build_theme_palette()
        c_divider = palette["divider"]

        divider_html = f'<hr size="1" style="background-color:{c_divider}; border:none; margin-top: 7px; margin-bottom: 6px;" />'

        all_html_parts = []
        if getattr(config, 'show_action_bar', True):
            all_html_parts.append(self._build_action_bar_html(palette, len(entries_to_show)))

        max_ratio = 0.0
        for i, entry in enumerate(entries_to_show):
            html, ratio = self._generate_entry_html(entry, i, palette=palette)
            if i > 0:
                all_html_parts.append(divider_html)
            all_html_parts.append(html)
            max_ratio = max(max_ratio, ratio)

        full_html = "".join(all_html_parts)
        min_width = 360 if getattr(config, 'show_action_bar', True) else 280
        optimal_content_width = max(self.max_content_width * min(1.0, max_ratio), min_width)

        self.display_label.setText(full_html)
        final_height = self.display_label.heightForWidth(int(optimal_content_width))

        margins = self.content_layout.contentsMargins()
        border_width = getattr(config, 'border_width', 1)
        horizontal_padding = margins.left() + margins.right() + (border_width * 2)

        max_width_setting = getattr(config, 'max_popup_width', 500)
        self._last_content_height = final_height
        self._last_popup_width = min(int(optimal_content_width) + horizontal_padding, max_width_setting)

        self._refresh_popup_size()
        self._last_moved_pos = None

    def _refresh_popup_size(self):
        if not self._last_popup_width:
            return
        margins = self.content_layout.contentsMargins()
        border_width = getattr(config, 'border_width', 1)
        vertical_padding = margins.top() + margins.bottom() + (border_width * 2)

        extra_labels_height = 0
        if self.status_label.isVisible():
            extra_labels_height += self.status_label.sizeHint().height() + self.content_layout.spacing()
        if self.presence_label.isVisible():
            extra_labels_height += self.presence_label.sizeHint().height() + self.content_layout.spacing()

        max_height_setting = getattr(config, 'max_popup_height', 400)
        final_height_val = min(self._last_content_height + vertical_padding + extra_labels_height, max_height_setting)
        self.setFixedSize(QSize(self._last_popup_width, int(final_height_val)))

    def move_to(self, x, y):
        cursor_point = QPoint(x, y)
        screen = QApplication.screenAt(cursor_point) or QApplication.primaryScreen()
        screen_geo = screen.geometry()
        popup_size = self.size()
        offset = 15

        ratio = screen.devicePixelRatio()
        x, y = magpie_manager.transform_raw_to_visual((int(x), int(y)), ratio)

        # --- Positioning logic based on mode ---
        mode = config.popup_position_mode

        if mode == 'visual_novel_mode':
            # --- Vertical Position (VN Mode) ---
            screen_height = screen_geo.height()
            cursor_y_in_screen = y - screen_geo.top()
            is_below = True
            if cursor_y_in_screen > (2 * screen_height / 3):  # Lower third
                is_below = False  # Place above
            elif cursor_y_in_screen < (screen_height / 3):  # Upper third
                is_below = True  # Place below
            else:  # Middle third
                is_below = cursor_y_in_screen < (screen_height / 2)
            final_y = (y + offset) if is_below else (y - popup_size.height() - offset)

            # Vertical Push
            if final_y < screen_geo.top(): final_y = screen_geo.top()
            if final_y + popup_size.height() > screen_geo.bottom():
                final_y = screen_geo.bottom() - popup_size.height()

            # --- Horizontal Position (VN Mode) ---
            screen_width = screen_geo.width()
            cursor_x_in_screen = x - screen_geo.left()
            # Define anchor points for interpolation
            pos_right = x + offset
            pos_center = x - popup_size.width() / 2.0
            pos_left = x - popup_size.width() - offset

            # Interpolate smoothly between right, center, and left alignment
            if cursor_x_in_screen < screen_width / 2.0:
                ratio = cursor_x_in_screen / (screen_width / 2.0)
                final_x = pos_right * (1 - ratio) + pos_center * ratio
            else:
                ratio = (cursor_x_in_screen - (screen_width / 2.0)) / (screen_width / 2.0)
                final_x = pos_center * (1 - ratio) + pos_left * ratio

        elif mode == 'flip_horizontally':
            # X: Flip, Y: Push
            preferred_x = x + offset
            final_x = preferred_x if preferred_x + popup_size.width() <= screen_geo.right() else x - popup_size.width() - offset

            final_y = y + offset
            if final_y + popup_size.height() > screen_geo.bottom(): final_y = screen_geo.bottom() - popup_size.height()
            if final_y < screen_geo.top(): final_y = screen_geo.top()

        elif mode == 'flip_vertically':
            # X: Push, Y: Flip
            final_x = x + offset
            if final_x + popup_size.width() > screen_geo.right(): final_x = screen_geo.right() - popup_size.width()
            if final_x < screen_geo.left(): final_x = screen_geo.left()

            preferred_y = y + offset
            final_y = preferred_y if preferred_y + popup_size.height() <= screen_geo.bottom() else y - popup_size.height() - offset

        else:  # 'flip_both'
            # X: Flip
            preferred_x = x + offset
            final_x = preferred_x if preferred_x + popup_size.width() <= screen_geo.right() else x - popup_size.width() - offset

            # Y: Flip
            preferred_y = y + offset
            final_y = preferred_y if preferred_y + popup_size.height() <= screen_geo.bottom() else y - popup_size.height() - offset

        # Final clamp to ensure the popup is always fully visible.
        # This acts as a safeguard against any edge cases.
        final_x = max(screen_geo.left(), min(final_x, screen_geo.right() - popup_size.width()))
        final_y = max(screen_geo.top(), min(final_y, screen_geo.bottom() - popup_size.height()))

        self.move(int(final_x), int(final_y))

    def hide_popup(self):
        # logger.debug(f"hide_popup triggered while visibility:{self.is_visible}")
        if not self.is_visible:
            return
        self.hide()
        self.is_visible = False
        QTimer.singleShot(50, lambda: self._release_lock_safely())  # prevent popup from being screenshotted
        self._restore_focus_on_mac()

    def _release_lock_safely(self):
        logger.debug("hide_popup releasing lock...")
        self.shared_state.screen_lock.release()
        logger.debug("...successfully released lock by hide_popup")

    def show_popup(self):
        # logger.debug(f"show_popup triggered while visibility:{self.is_visible}")
        if self.is_visible:
            return
        logger.debug("show_popup acquiring lock...")
        self.shared_state.screen_lock.acquire()
        logger.debug("...successfully acquired lock by show_popup")

        self._store_active_window_on_mac()
        self.show()
        if IS_MACOS:
            self.raise_()

        self.is_visible = True
        self._last_moved_pos = None

    def reapply_settings(self):
        logger.debug("Popup: Re-applying settings and triggering font recalibration.")
        self._apply_frame_stylesheet()
        # By setting is_calibrated to False, the main loop will automatically
        # run _calibrate_empirically() again with the new font settings.
        self.is_calibrated = False

    def _store_active_window_on_mac(self):
        """Store the currently active window for focus restoration (macOS only)."""
        if not IS_MACOS or not Quartz:
            return

        try:
            # Get the currently active application
            active_app = Quartz.NSWorkspace.sharedWorkspace().frontmostApplication()
            if active_app:
                # Store the application reference instead of trying to get the window
                # We'll use the application to restore focus later
                self._previous_active_window_on_mac = active_app
        except Exception as e:
            logger.warning(f"Failed to store active window: {e}")
            self._previous_active_window_on_mac = None

    def _restore_focus_on_mac(self):
        """Restore focus to the previously active application (macOS only)."""
        if not IS_MACOS or not Quartz or not self._previous_active_window_on_mac:
            return

        try:
            # Activate the previously active application
            self._previous_active_window_on_mac.activateWithOptions_(Quartz.NSApplicationActivateAllWindows)
        except Exception as e:
            logger.warning(f"Failed to restore focus: {e}")
        finally:
            # Clear the stored application reference
            self._previous_active_window_on_mac = None
