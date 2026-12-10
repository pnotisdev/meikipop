# src/gui/settings_dialog.py
import os
import sys
from PyQt6.QtCore import Qt
from PyQt6.QtGui import QColor, QIcon
from PyQt6.QtWidgets import (QWidget, QDialog, QFormLayout, QComboBox,
                             QSpinBox, QCheckBox, QPushButton, QColorDialog, QVBoxLayout, QHBoxLayout,
                             QGroupBox, QDialogButtonBox, QLabel, QSlider, QLineEdit, QDoubleSpinBox,
                             QApplication, QTabWidget, QScrollArea, QFrame)

from src.config.config import config, APP_NAME, IS_WINDOWS
from src.gui.input import InputLoop
from src.gui.popup import Popup
from src.ocr.ocr import OcrProcessor
from src.ocr.providers.ort_utils import ORT_PROVIDER_CHOICES

THEMES = {
    "Slate Minimal": {
        "color_background": "#181A20", "color_foreground": "#E6E9EF",
        "color_highlight_word": "#F5F7FA", "color_highlight_reading": "#8FB3D9",
        "background_opacity": 242,
        "border_color": "#2A2E39", "border_radius": 10, "border_width": 1
    },
    "Paper Minimal": {
        "color_background": "#FAF9F6", "color_foreground": "#1E2028",
        "color_highlight_word": "#111318", "color_highlight_reading": "#4A6B82",
        "background_opacity": 248,
        "border_color": "#DEDBD2", "border_radius": 10, "border_width": 1
    },
    "Nazeka": {
        "color_background": "#2E2E2E", "color_foreground": "#F0F0F0",
        "color_highlight_word": "#88D8FF", "color_highlight_reading": "#90EE90",
        "background_opacity": 245,
        "border_color": "#555555", "border_radius": 8, "border_width": 1
    },
    "Celestial Indigo": {
        "color_background": "#281E50", "color_foreground": "#EAEFF5",
        "color_highlight_word": "#D4C58A", "color_highlight_reading": "#B5A2D4",
        "background_opacity": 245,
        "border_color": "#555555", "border_radius": 8, "border_width": 1
    },
    "Neutral Slate": {
        "color_background": "#5D5C5B", "color_foreground": "#EFEBE8",
        "color_highlight_word": "#A3B8A3", "color_highlight_reading": "#A3B8A3",
        "background_opacity": 245,
        "border_color": "#555555", "border_radius": 8, "border_width": 1
    },
    "Academic": {
        "color_background": "#FDFBF7", "color_foreground": "#212121",
        "color_highlight_word": "#8C2121", "color_highlight_reading": "#005A9C",
        "background_opacity": 245,
        "border_color": "#CCCCCC", "border_radius": 4, "border_width": 1
    },
    "Dark Mode": {
        "color_background": "#121212", "color_foreground": "#E0E0E0",
        "color_highlight_word": "#BB86FC", "color_highlight_reading": "#03DAC6",
        "background_opacity": 250,
        "border_color": "#333333", "border_radius": 8, "border_width": 1
    },
    "Custom": {}
}

_SETTINGS_STYLESHEET = """
QDialog {
    background-color: #14161C;
    color: #E6E9EF;
}
QWidget {
    color: #E6E9EF;
    font-size: 13px;
}
QTabWidget::pane {
    border: none;
    border-top: 1px solid #252934;
    background: transparent;
}
QTabBar::tab {
    background: transparent;
    color: #8A93A6;
    padding: 8px 11px;
    margin-right: 2px;
    border: none;
    border-bottom: 2px solid transparent;
    font-weight: 500;
}
QTabBar::tab:hover {
    color: #D2D7E2;
}
QTabBar::tab:selected {
    color: #F5F7FA;
    border-bottom: 2px solid #8FB3D9;
}
QScrollArea, QScrollArea > QWidget > QWidget {
    background: transparent;
    border: none;
}
QGroupBox {
    background-color: #1A1D25;
    border: 1px solid #262A36;
    border-radius: 8px;
    margin-top: 18px;
    padding: 14px 12px 12px 12px;
    font-weight: 600;
    color: #D5DAE4;
}
QGroupBox::title {
    subcontrol-origin: margin;
    subcontrol-position: top left;
    left: 10px;
    padding: 0 6px;
    color: #9AA3B5;
    font-size: 12px;
    font-weight: 600;
}
QLabel {
    background: transparent;
    color: #C8CEDB;
}
QLineEdit, QComboBox, QSpinBox, QDoubleSpinBox {
    background-color: #14161C;
    border: 1px solid #2C3140;
    border-radius: 6px;
    padding: 5px 8px;
    color: #E6E9EF;
    min-height: 20px;
}
QLineEdit:focus, QComboBox:focus, QSpinBox:focus, QDoubleSpinBox:focus {
    border: 1px solid #8FB3D9;
}
QComboBox::drop-down {
    border: none;
    width: 22px;
}
QComboBox QAbstractItemView {
    background-color: #1A1D25;
    border: 1px solid #2C3140;
    selection-background-color: #2A3242;
    color: #E6E9EF;
}
QCheckBox {
    spacing: 8px;
    color: #D2D7E2;
}
QCheckBox::indicator {
    width: 16px;
    height: 16px;
    border-radius: 4px;
    border: 1px solid #3A4154;
    background-color: #14161C;
}
QCheckBox::indicator:checked {
    background-color: #8FB3D9;
    border: 1px solid #8FB3D9;
}
QSlider::groove:horizontal {
    height: 4px;
    background: #2A2E3A;
    border-radius: 2px;
}
QSlider::handle:horizontal {
    background: #8FB3D9;
    width: 14px;
    height: 14px;
    margin: -5px 0;
    border-radius: 7px;
}
QPushButton {
    background-color: #222631;
    border: 1px solid #313748;
    border-radius: 6px;
    padding: 6px 14px;
    color: #E6E9EF;
}
QPushButton:hover {
    background-color: #2B303E;
    border-color: #414960;
}
QPushButton#primaryButton {
    background-color: #8FB3D9;
    border: 1px solid #8FB3D9;
    color: #111318;
    font-weight: 600;
}
QPushButton#primaryButton:hover {
    background-color: #A2C2E4;
}
QScrollBar:vertical {
    background: transparent;
    width: 8px;
    margin: 2px;
}
QScrollBar::handle:vertical {
    background: #2E3444;
    border-radius: 4px;
    min-height: 24px;
}
QScrollBar::add-line:vertical, QScrollBar::sub-line:vertical {
    height: 0px;
}
"""


def _wrap_in_scroll_area(widget: QWidget) -> QScrollArea:
    scroll = QScrollArea()
    scroll.setWidgetResizable(True)
    scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
    scroll.setFrameShape(QFrame.Shape.NoFrame)
    scroll.setWidget(widget)
    return scroll


def _resolve_icon_path() -> str:
    base = getattr(sys, "_MEIPASS", os.path.abspath("."))
    candidate = os.path.join(base, "src", "resources", "icon.ico")
    if os.path.exists(candidate):
        return candidate
    return "icon.ico"


class SettingsDialog(QDialog):
    def __init__(self, ocr_processor: OcrProcessor, popup_window: Popup, input_loop: InputLoop, tray_icon, lookup, parent=None):
        super().__init__(parent)
        self.ocr_processor = ocr_processor
        self.popup_window = popup_window
        self.input_loop = input_loop
        self.tray_icon = tray_icon
        self.lookup = lookup

        self.setWindowTitle(f"{APP_NAME} Settings")
        self.setWindowIcon(QIcon(_resolve_icon_path()))
        self.setStyleSheet(_SETTINGS_STYLESHEET)
        self.setMinimumWidth(600)
        self.resize(640, 640)

        main_layout = QVBoxLayout(self)
        main_layout.setContentsMargins(16, 12, 16, 14)
        main_layout.setSpacing(12)
        tabs = QTabWidget()
        tabs.tabBar().setExpanding(False)
        main_layout.addWidget(tabs)

        # --- Tab 1: General & Capture ---
        tab_general = QWidget()
        tab_general_layout = QVBoxLayout(tab_general)

        general_group = QGroupBox("General & Capture")
        general_layout = QFormLayout()
        self.hotkey_combo = QComboBox()
        self.hotkey_combo.addItems(['shift', 'ctrl', 'alt'])
        self.hotkey_combo.setCurrentText(config.hotkey)
        general_layout.addRow("Hotkey:", self.hotkey_combo)

        self.ocr_provider_combo = QComboBox()
        self.ocr_provider_combo.addItems(self.ocr_processor.available_providers.keys())
        self.ocr_provider_combo.setCurrentText(config.ocr_provider)
        general_layout.addRow("OCR Provider:", self.ocr_provider_combo)

        self.quality_combo = QComboBox()
        self.quality_combo.addItems(['fast', 'balanced', 'quality'])
        self.quality_combo.setCurrentText(config.quality_mode)
        self.quality_combo.setToolTip("Google Lens only: trades upload size/speed for image quality.")
        general_layout.addRow("Quality Mode:", self.quality_combo)

        self.meikiocr_det_spin = QDoubleSpinBox()
        self.meikiocr_det_spin.setRange(0.05, 0.95)
        self.meikiocr_det_spin.setDecimals(2)
        self.meikiocr_det_spin.setSingleStep(0.05)
        self.meikiocr_det_spin.setValue(config.meikiocr_det_threshold)
        self.meikiocr_det_spin.setToolTip(
            "meikiocr only: minimum confidence to accept a detected text box.\n"
            "Lower catches more (but fainter/smaller) text; higher rejects more false positives.")
        general_layout.addRow("meikiocr Detection Threshold:", self.meikiocr_det_spin)

        self.meikiocr_rec_spin = QDoubleSpinBox()
        self.meikiocr_rec_spin.setRange(0.05, 0.95)
        self.meikiocr_rec_spin.setDecimals(2)
        self.meikiocr_rec_spin.setSingleStep(0.05)
        self.meikiocr_rec_spin.setValue(config.meikiocr_rec_threshold)
        self.meikiocr_rec_spin.setToolTip(
            "meikiocr only: minimum confidence to accept a recognized character.\n"
            "The default (0.1) is quite permissive; raise it if you're seeing garbled/wrong\n"
            "characters, lower it if legitimate text is being dropped.")
        general_layout.addRow("meikiocr Recognition Threshold:", self.meikiocr_rec_spin)

        self.max_lookup_spin = QSpinBox()
        self.max_lookup_spin.setRange(5, 100)
        self.max_lookup_spin.setValue(config.max_lookup_length)
        general_layout.addRow("Max Lookup Length:", self.max_lookup_spin)

        self.auto_scan_check = QCheckBox()
        self.auto_scan_check.setChecked(config.auto_scan_mode)
        general_layout.addRow("Auto Scan Mode:", self.auto_scan_check)

        self.auto_scan_interval_spin = QDoubleSpinBox()
        self.auto_scan_interval_spin.setRange(0.0, 60.0)
        self.auto_scan_interval_spin.setDecimals(1)
        self.auto_scan_interval_spin.setSingleStep(0.1)
        self.auto_scan_interval_spin.setValue(config.auto_scan_interval_seconds)
        self.auto_scan_interval_spin.setSuffix(" s")
        general_layout.addRow("Auto Scan Interval:", self.auto_scan_interval_spin)

        self.auto_scan_on_mouse_move_check = QCheckBox()
        self.auto_scan_on_mouse_move_check.setChecked(config.auto_scan_on_mouse_move)
        self.auto_scan_on_mouse_move_check.setToolTip("Auto Scan Mode only: only trigger OCR when the mouse cursor moves.")
        general_layout.addRow("Only Scan on Mouse Move:", self.auto_scan_on_mouse_move_check)

        self.auto_scan_no_hotkey_check = QCheckBox()
        self.auto_scan_no_hotkey_check.setChecked(config.auto_scan_mode_lookups_without_hotkey)
        general_layout.addRow("Lookups without Hotkey (in Auto Scan):", self.auto_scan_no_hotkey_check)

        self.cursor_crop_check = QCheckBox()
        self.cursor_crop_check.setChecked(config.cursor_crop_enabled)
        self.cursor_crop_check.setToolTip(
            "When scanning a full screen or large area, capture a smaller window centered around\n"
            "the mouse cursor (with a deadzone to avoid jitter). Improves small-kanji OCR and speed."
        )
        general_layout.addRow("Cursor-Centered Crop:", self.cursor_crop_check)

        crop_size_widget = QWidget()
        crop_size_layout = QHBoxLayout(crop_size_widget)
        crop_size_layout.setContentsMargins(0, 0, 0, 0)
        self.cursor_crop_w_spin = QSpinBox()
        self.cursor_crop_w_spin.setRange(320, 1920)
        self.cursor_crop_w_spin.setSingleStep(32)
        self.cursor_crop_w_spin.setValue(config.cursor_crop_width)
        self.cursor_crop_h_spin = QSpinBox()
        self.cursor_crop_h_spin.setRange(240, 1080)
        self.cursor_crop_h_spin.setSingleStep(32)
        self.cursor_crop_h_spin.setValue(config.cursor_crop_height)
        crop_size_layout.addWidget(self.cursor_crop_w_spin)
        crop_size_layout.addWidget(QLabel("×"))
        crop_size_layout.addWidget(self.cursor_crop_h_spin)
        general_layout.addRow("  Crop Size (W × H):", crop_size_widget)

        self.upscale_small_check = QCheckBox()
        self.upscale_small_check.setChecked(config.upscale_small_regions)
        self.upscale_small_check.setToolTip(
            "2× Lanczos-upscale small capture regions (<480×240 px) before OCR.\n"
            "Helps with tiny pixel/VN/game fonts."
        )
        general_layout.addRow("Upscale Small Regions (2x):", self.upscale_small_check)

        if IS_WINDOWS:
            self.magpie_check = QCheckBox()
            self.magpie_check.setChecked(config.magpie_compatibility)
            self.magpie_check.setToolTip("Enable transformations for compatibility with Magpie game scaler.")
            general_layout.addRow("Magpie Compatibility:", self.magpie_check)

        self.sentence_audio_check = QCheckBox()
        self.sentence_audio_check.setChecked(config.enable_sentence_audio_capture)
        self.sentence_audio_check.setToolTip("Continuously records system/loopback audio so a real clip of the last N seconds can be attached to Anki cards (Alt+A), instead of just a synthesized word reading. Requires the optional 'soundcard' package.")
        general_layout.addRow("Sentence Audio Capture:", self.sentence_audio_check)

        self.sentence_audio_duration_spin = QDoubleSpinBox()
        self.sentence_audio_duration_spin.setRange(1.0, 30.0)
        self.sentence_audio_duration_spin.setDecimals(1)
        self.sentence_audio_duration_spin.setSingleStep(0.5)
        self.sentence_audio_duration_spin.setValue(config.sentence_audio_duration_seconds)
        self.sentence_audio_duration_spin.setSuffix(" s")
        general_layout.addRow("  Clip Duration:", self.sentence_audio_duration_spin)

        general_group.setLayout(general_layout)
        tab_general_layout.addWidget(general_group)
        tab_general_layout.addStretch()
        tabs.addTab(_wrap_in_scroll_area(tab_general), "General && Capture")

        # --- Tab 2: Advanced OCR & Models ---
        tab_advanced = QWidget()
        tab_advanced_layout = QVBoxLayout(tab_advanced)

        perf_group = QGroupBox("Performance & Preprocessing")
        perf_layout = QFormLayout()
        self.ort_provider_combo = QComboBox()
        self.ort_provider_combo.addItems(ORT_PROVIDER_CHOICES)
        self.ort_provider_combo.setCurrentText(
            config.onnx_execution_provider if config.onnx_execution_provider in ORT_PROVIDER_CHOICES else 'auto'
        )
        self.ort_provider_combo.setToolTip(
            "'auto' uses CUDA if an NVIDIA GPU + onnxruntime-gpu is present, else CPU (fastest on integrated GPUs).\n"
            "Select 'directml' to test GPU execution on AMD/Intel Windows GPUs, or 'cpu' to force CPU."
        )
        perf_layout.addRow("ONNX Execution Provider:", self.ort_provider_combo)

        self.frame_stability_spin = QSpinBox()
        self.frame_stability_spin.setRange(0, 1500)
        self.frame_stability_spin.setSingleStep(50)
        self.frame_stability_spin.setSuffix(" ms")
        self.frame_stability_spin.setValue(config.frame_stability_ms)
        self.frame_stability_spin.setToolTip(
            "Auto Scan Mode only: wait until consecutive frames stop animating for this duration before running OCR.\n"
            "Helps with typewriter text and fade-in effects (0 ms = disabled)."
        )
        perf_layout.addRow("Frame Stability Debounce:", self.frame_stability_spin)

        self.enhance_contrast_check = QCheckBox()
        self.enhance_contrast_check.setChecked(config.ocr_enhance_contrast)
        self.enhance_contrast_check.setToolTip("Apply mild autocontrast + unsharp mask before OCR (helps faint/blurry text boxes).")
        perf_layout.addRow("Enhance Contrast / Sharpen:", self.enhance_contrast_check)

        self.incremental_tile_check = QCheckBox()
        self.incremental_tile_check.setChecked(config.incremental_tile_ocr)
        self.incremental_tile_check.setToolTip("Only re-OCR the changed patch of the screen when most of the capture is static.")
        perf_layout.addRow("Incremental Dirty-Tile OCR:", self.incremental_tile_check)
        perf_group.setLayout(perf_layout)
        tab_advanced_layout.addWidget(perf_group)

        twopass_group = QGroupBox("Two-Pass Precision OCR")
        twopass_layout = QFormLayout()
        self.two_pass_check = QCheckBox()
        self.two_pass_check.setChecked(config.two_pass_enabled)
        self.two_pass_check.setToolTip(
            "After hovering on a paragraph for the settle delay, re-read just that tight crop using\n"
            "a stronger precision backend (e.g., manga-ocr ONNX or a Vision LLM) without slowing initial scan."
        )
        twopass_layout.addRow("Enable Two-Pass Hover Refinement:", self.two_pass_check)

        self.two_pass_provider_combo = QComboBox()
        self.two_pass_provider_combo.addItem("")
        self.two_pass_provider_combo.addItems(self.ocr_processor.available_providers.keys())
        self.two_pass_provider_combo.setCurrentText(config.two_pass_provider)
        twopass_layout.addRow("Precision Provider:", self.two_pass_provider_combo)

        self.two_pass_delay_spin = QSpinBox()
        self.two_pass_delay_spin.setRange(50, 2000)
        self.two_pass_delay_spin.setSingleStep(50)
        self.two_pass_delay_spin.setSuffix(" ms")
        self.two_pass_delay_spin.setValue(config.two_pass_delay_ms)
        twopass_layout.addRow("Hover Settle Delay:", self.two_pass_delay_spin)
        twopass_group.setLayout(twopass_layout)
        tab_advanced_layout.addWidget(twopass_group)

        vlm_group = QGroupBox("Vision LLM (OpenAI-Compatible API)")
        vlm_layout = QFormLayout()
        self.vlm_base_url_edit = QLineEdit(config.vlm_base_url)
        self.vlm_base_url_edit.setPlaceholderText("http://127.0.0.1:11434/v1")
        vlm_layout.addRow("Base URL:", self.vlm_base_url_edit)

        self.vlm_model_edit = QLineEdit(config.vlm_model)
        self.vlm_model_edit.setPlaceholderText("qwen2.5vl:7b / PaddleOCR-VL-For-Manga")
        vlm_layout.addRow("Model:", self.vlm_model_edit)

        self.vlm_api_key_edit = QLineEdit(config.vlm_api_key)
        self.vlm_api_key_edit.setEchoMode(QLineEdit.EchoMode.Password)
        self.vlm_api_key_edit.setPlaceholderText("Optional for local servers")
        vlm_layout.addRow("API Key:", self.vlm_api_key_edit)

        self.vlm_timeout_spin = QDoubleSpinBox()
        self.vlm_timeout_spin.setRange(2.0, 120.0)
        self.vlm_timeout_spin.setDecimals(1)
        self.vlm_timeout_spin.setSingleStep(1.0)
        self.vlm_timeout_spin.setSuffix(" s")
        self.vlm_timeout_spin.setValue(config.vlm_timeout_seconds)
        vlm_layout.addRow("Timeout:", self.vlm_timeout_spin)

        self.vlm_use_mida_check = QCheckBox()
        self.vlm_use_mida_check.setChecked(config.vlm_use_mida_detection)
        self.vlm_use_mida_check.setToolTip("Use MIDA box detection before sending dialogue block crops to the VLM (recommended).")
        vlm_layout.addRow("Use MIDA Box Detection:", self.vlm_use_mida_check)
        vlm_group.setLayout(vlm_layout)
        tab_advanced_layout.addWidget(vlm_group)
        tab_advanced_layout.addStretch()
        tabs.addTab(_wrap_in_scroll_area(tab_advanced), "Advanced OCR && Models")

        # --- Tab 3: Appearance & Popup ---
        tab_appearance = QWidget()
        tab_appearance_layout = QVBoxLayout(tab_appearance)

        theme_group = QGroupBox("Popup Appearance")
        theme_layout = QFormLayout()
        self.theme_combo = QComboBox()
        self.theme_combo.addItems(THEMES.keys())
        self.theme_combo.setCurrentText(config.theme_name if config.theme_name in THEMES else "Custom")
        self.theme_combo.currentTextChanged.connect(self._apply_theme)
        theme_layout.addRow("Theme:", self.theme_combo)

        self.opacity_slider_container = QWidget()
        opacity_layout = QHBoxLayout(self.opacity_slider_container)
        opacity_layout.setContentsMargins(0, 0, 0, 0)
        self.opacity_slider = QSlider(Qt.Orientation.Horizontal)
        self.opacity_slider.setRange(50, 255)
        self.opacity_slider.setValue(config.background_opacity)
        self.opacity_label = QLabel(f"{config.background_opacity}")
        self.opacity_label.setMinimumWidth(30)
        self.opacity_slider.valueChanged.connect(lambda val: self.opacity_label.setText(str(val)))
        self.opacity_slider.valueChanged.connect(self._mark_as_custom)
        opacity_layout.addWidget(self.opacity_slider)
        opacity_layout.addWidget(self.opacity_label)
        theme_layout.addRow("Background Opacity:", self.opacity_slider_container)

        theme_layout.addRow(QLabel("Customize Colors:"))
        self.color_widgets = {}
        color_settings_map = {"Background": "color_background", "Foreground": "color_foreground",
                              "Highlight Word": "color_highlight_word", "Highlight Reading": "color_highlight_reading",
                              "Border": "border_color"}
        for name, key in color_settings_map.items():
            btn = QPushButton(getattr(config, key))
            btn.clicked.connect(lambda _, k=key, b=btn: self.pick_color(k, b))
            self.color_widgets[key] = btn
            theme_layout.addRow(f"  {name}:", btn)

        theme_layout.addRow(QLabel("Customize Layout:"))
        self.border_radius_spin = QSpinBox()
        self.border_radius_spin.setRange(0, 50)
        self.border_radius_spin.setValue(config.border_radius)
        self.border_radius_spin.valueChanged.connect(self._mark_as_custom)
        theme_layout.addRow("  Border Radius:", self.border_radius_spin)

        self.border_width_spin = QSpinBox()
        self.border_width_spin.setRange(0, 10)
        self.border_width_spin.setValue(config.border_width)
        self.border_width_spin.valueChanged.connect(self._mark_as_custom)
        theme_layout.addRow("  Border Width:", self.border_width_spin)

        self.popup_position_combo = QComboBox()
        self.popup_position_combo.addItems(["Flip Both", "Flip Vertically", "Flip Horizontally", "Visual Novel Mode"])
        self.popup_mode_map = {
            "Flip Both": "flip_both",
            "Flip Vertically": "flip_vertically",
            "Flip Horizontally": "flip_horizontally",
            "Visual Novel Mode": "visual_novel_mode"
        }
        current_friendly_name = next(
            (k for k, v in self.popup_mode_map.items() if v == config.popup_position_mode), "Flip Vertically"
        )
        self.popup_position_combo.setCurrentText(current_friendly_name)
        theme_layout.addRow("  Popup Position Mode:", self.popup_position_combo)

        self.font_family_edit = QLineEdit(config.font_family)
        theme_layout.addRow("  Font Family:", self.font_family_edit)
        self.font_size_header_spin = QSpinBox()
        self.font_size_header_spin.setRange(8, 72)
        self.font_size_header_spin.setValue(config.font_size_header)
        theme_layout.addRow("  Font Size (Header):", self.font_size_header_spin)
        self.font_size_def_spin = QSpinBox()
        self.font_size_def_spin.setRange(8, 72)
        self.font_size_def_spin.setValue(config.font_size_definitions)
        theme_layout.addRow("  Font Size (Definitions):", self.font_size_def_spin)
        self.compact_check = QCheckBox()
        self.compact_check.setChecked(config.compact_mode)
        theme_layout.addRow("  Compact Mode:", self.compact_check)
        self.show_action_bar_check = QCheckBox()
        self.show_action_bar_check.setChecked(config.show_action_bar)
        self.show_action_bar_check.setToolTip("Show the top shortcut bar (Audio, Anki, Copy, Jisho, DeepL) inside the popup.")
        theme_layout.addRow("  Show Action Bar:", self.show_action_bar_check)
        self.show_deconjugation = QCheckBox()
        self.show_deconjugation.setChecked(config.show_deconjugation)
        theme_layout.addRow("  Show Deconjugation:", self.show_deconjugation)
        self.show_pos_check = QCheckBox()
        self.show_pos_check.setChecked(config.show_pos)
        theme_layout.addRow("  Show Part of Speech:", self.show_pos_check)
        self.show_tags_check = QCheckBox()
        self.show_tags_check.setChecked(config.show_tags)
        theme_layout.addRow("  Show Tags:", self.show_tags_check)
        self.show_frequency_check = QCheckBox()
        self.show_frequency_check.setChecked(config.show_frequency)
        theme_layout.addRow("  Show Frequency:", self.show_frequency_check)
        self.show_pitch_accent_check = QCheckBox()
        self.show_pitch_accent_check.setChecked(config.show_pitch_accent)
        self.show_pitch_accent_check.setToolTip("Requires a pitch-accent Yomitan dictionary (e.g. Kanjium) in user_dictionaries.")
        theme_layout.addRow("  Show Pitch Accent:", self.show_pitch_accent_check)
        self.anki_hover_status_check = QCheckBox()
        self.anki_hover_status_check.setChecked(config.anki_show_hover_status)
        self.anki_hover_status_check.setToolTip("Show a small indicator when hovering if the word is already in your Anki deck.")
        theme_layout.addRow("  Show Anki Hover Status:", self.anki_hover_status_check)
        theme_group.setLayout(theme_layout)
        tab_appearance_layout.addWidget(theme_group)

        size_group = QGroupBox("Popup Size")
        size_layout = QFormLayout()
        self.max_width_spin = QSpinBox()
        self.max_width_spin.setRange(200, 2000)
        self.max_width_spin.setValue(config.max_popup_width)
        size_layout.addRow("Max Width:", self.max_width_spin)

        self.max_height_spin = QSpinBox()
        self.max_height_spin.setRange(200, 2000)
        self.max_height_spin.setValue(config.max_popup_height)
        size_layout.addRow("Max Height:", self.max_height_spin)
        size_group.setLayout(size_layout)
        tab_appearance_layout.addWidget(size_group)
        tab_appearance_layout.addStretch()
        tabs.addTab(_wrap_in_scroll_area(tab_appearance), "Appearance && Popup")

        # --- Tab 4: Dictionaries & Bridge ---
        tab_dicts = QWidget()
        tab_dicts_layout = QVBoxLayout(tab_dicts)

        dict_group = QGroupBox("Dictionaries (Requires Restart)")
        dict_layout = QVBoxLayout()
        self.enable_jmdict_check = QCheckBox("Enable JMDict (Built-in)")
        self.enable_jmdict_check.setChecked(config.enable_jmdict)
        dict_layout.addWidget(self.enable_jmdict_check)

        dict_layout.addWidget(QLabel("User Dictionaries:"))
        self.dict_checkboxes = {}
        dict_dir = config.extra_dictionaries_dir
        if os.path.exists(dict_dir):
            files = [f for f in os.listdir(dict_dir) if f.lower().endswith('.zip')]
            if not files:
                dict_layout.addWidget(QLabel("No dictionaries found in user_dictionaries."))
            else:
                for f in files:
                    chk = QCheckBox(f)
                    if config.enabled_dictionaries is None or f in config.enabled_dictionaries:
                        chk.setChecked(True)
                    self.dict_checkboxes[f] = chk
                    dict_layout.addWidget(chk)
        else:
            dict_layout.addWidget(QLabel(f"Directory not found: {dict_dir}"))
        dict_group.setLayout(dict_layout)
        tab_dicts_layout.addWidget(dict_group)

        bridge_group = QGroupBox("Mining Bridge (Browser Extension)")
        bridge_layout = QFormLayout()
        self.bridge_enabled_check = QCheckBox()
        self.bridge_enabled_check.setChecked(config.bridge_enabled)
        self.bridge_enabled_check.setToolTip("Opens a loopback-only (127.0.0.1) HTTP server so the companion browser extension can submit mined subtitle text, video frames and audio clips.")
        bridge_layout.addRow("Enabled:", self.bridge_enabled_check)
        self.bridge_port_spin = QSpinBox()
        self.bridge_port_spin.setRange(1024, 65535)
        self.bridge_port_spin.setValue(config.bridge_port)
        bridge_layout.addRow("Port:", self.bridge_port_spin)
        copy_token_btn = QPushButton("Copy Pairing Token")
        copy_token_btn.setToolTip("Copies the port + pairing token as JSON. Paste it into the browser extension's options page.")
        copy_token_btn.clicked.connect(self._copy_bridge_pairing_info)
        bridge_layout.addRow("", copy_token_btn)
        bridge_group.setLayout(bridge_layout)
        tab_dicts_layout.addWidget(bridge_group)
        tab_dicts_layout.addStretch()
        tabs.addTab(_wrap_in_scroll_area(tab_dicts), "Dictionaries && Bridge")

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Save | QDialogButtonBox.StandardButton.Cancel)
        save_btn = buttons.button(QDialogButtonBox.StandardButton.Save)
        if save_btn:
            save_btn.setObjectName("primaryButton")
        buttons.accepted.connect(self.save_and_accept)
        buttons.rejected.connect(self.reject)
        main_layout.addWidget(buttons)
        self._update_color_buttons()

    def _mark_as_custom(self):
        if self.theme_combo.currentText() != "Custom":
            self.theme_combo.setCurrentText("Custom")

    def _apply_theme(self, theme_name):
        if theme_name in THEMES and theme_name != "Custom":
            theme_data = THEMES[theme_name]
            for key, value in theme_data.items():
                setattr(config, key, value)
            self._update_color_buttons()
            self.opacity_slider.setValue(config.background_opacity)
            self.border_radius_spin.setValue(config.border_radius)
            self.border_width_spin.setValue(config.border_width)

    def _update_color_buttons(self):
        for key, btn in self.color_widgets.items():
            color_hex = getattr(config, key)
            btn.setText(color_hex.upper())
            q_color = QColor(color_hex)
            text_color = "#14161C" if q_color.lightness() > 127 else "#F0F2F6"
            btn.setStyleSheet(
                f"background-color: {color_hex}; color: {text_color}; "
                f"border: 1px solid #353B4B; border-radius: 6px; padding: 4px 12px; font-weight: 500;"
            )

    def pick_color(self, key, btn):
        color = QColorDialog.getColor(QColor(getattr(config, key)), self)
        if color.isValid():
            setattr(config, key, color.name())
            self._update_color_buttons()
            self._mark_as_custom()

    def _copy_bridge_pairing_info(self):
        import json
        pairing = json.dumps({"port": self.bridge_port_spin.value(), "token": config.bridge_token})
        QApplication.clipboard().setText(pairing)

    def save_and_accept(self):
        prev_provider = config.ocr_provider
        prev_ort_provider = config.onnx_execution_provider

        config.hotkey = self.hotkey_combo.currentText()
        config.quality_mode = self.quality_combo.currentText()
        config.meikiocr_det_threshold = self.meikiocr_det_spin.value()
        config.meikiocr_rec_threshold = self.meikiocr_rec_spin.value()
        config.max_lookup_length = self.max_lookup_spin.value()
        config.auto_scan_mode = self.auto_scan_check.isChecked()
        config.auto_scan_interval_seconds = self.auto_scan_interval_spin.value()
        config.auto_scan_on_mouse_move = self.auto_scan_on_mouse_move_check.isChecked()
        config.auto_scan_mode_lookups_without_hotkey = self.auto_scan_no_hotkey_check.isChecked()
        config.cursor_crop_enabled = self.cursor_crop_check.isChecked()
        config.cursor_crop_width = self.cursor_crop_w_spin.value()
        config.cursor_crop_height = self.cursor_crop_h_spin.value()
        config.upscale_small_regions = self.upscale_small_check.isChecked()
        if IS_WINDOWS:
            config.magpie_compatibility = self.magpie_check.isChecked()

        config.onnx_execution_provider = self.ort_provider_combo.currentText()
        config.frame_stability_ms = self.frame_stability_spin.value()
        config.ocr_enhance_contrast = self.enhance_contrast_check.isChecked()
        config.incremental_tile_ocr = self.incremental_tile_check.isChecked()
        config.two_pass_enabled = self.two_pass_check.isChecked()
        config.two_pass_provider = self.two_pass_provider_combo.currentText()
        config.two_pass_delay_ms = self.two_pass_delay_spin.value()

        config.vlm_base_url = self.vlm_base_url_edit.text().strip() or 'http://127.0.0.1:11434/v1'
        config.vlm_model = self.vlm_model_edit.text().strip() or 'qwen2.5vl:7b'
        config.vlm_api_key = self.vlm_api_key_edit.text().strip()
        config.vlm_timeout_seconds = self.vlm_timeout_spin.value()
        config.vlm_use_mida_detection = self.vlm_use_mida_check.isChecked()

        config.enable_sentence_audio_capture = self.sentence_audio_check.isChecked()
        config.sentence_audio_duration_seconds = self.sentence_audio_duration_spin.value()

        config.bridge_enabled = self.bridge_enabled_check.isChecked()
        config.bridge_port = self.bridge_port_spin.value()

        config.enable_jmdict = self.enable_jmdict_check.isChecked()
        config.max_popup_width = self.max_width_spin.value()
        config.max_popup_height = self.max_height_spin.value()

        enabled_dicts = []
        for filename, chk in self.dict_checkboxes.items():
            if chk.isChecked():
                enabled_dicts.append(filename)
        config.enabled_dictionaries = enabled_dicts

        config.compact_mode = self.compact_check.isChecked()
        config.show_action_bar = self.show_action_bar_check.isChecked()
        config.show_deconjugation = self.show_deconjugation.isChecked()
        config.show_pos = self.show_pos_check.isChecked()
        config.show_tags = self.show_tags_check.isChecked()
        config.show_frequency = self.show_frequency_check.isChecked()
        config.show_pitch_accent = self.show_pitch_accent_check.isChecked()
        config.anki_show_hover_status = self.anki_hover_status_check.isChecked()
        selected_friendly_name = self.popup_position_combo.currentText()
        config.popup_position_mode = self.popup_mode_map.get(selected_friendly_name, "flip_vertically")
        config.theme_name = self.theme_combo.currentText()
        config.background_opacity = self.opacity_slider.value()
        config.border_radius = self.border_radius_spin.value()
        config.border_width = self.border_width_spin.value()
        config.font_family = self.font_family_edit.text()
        config.font_size_header = self.font_size_header_spin.value()
        config.font_size_definitions = self.font_size_def_spin.value()

        selected_provider = self.ocr_provider_combo.currentText()
        if selected_provider != prev_provider:
            self.ocr_processor.switch_provider(selected_provider)
        elif config.onnx_execution_provider != prev_ort_provider:
            self.ocr_processor.reload_current_provider()

        config.save()

        from src.utils.audio_recorder import audio_recorder
        if config.enable_sentence_audio_capture:
            audio_recorder.start_capturing()
        else:
            audio_recorder.stop_capturing()

        from src.webbridge.server import start_bridge, stop_bridge
        stop_bridge()  # always restart so a changed port takes effect
        if config.bridge_enabled:
            start_bridge(self.lookup)

        # Tell the live components to re-apply settings
        self.input_loop.reapply_settings()
        self.popup_window.reapply_settings()
        self.tray_icon.reapply_settings()
        self.ocr_processor.screen_manager.force_screenshot_trigger()
        self.ocr_processor.shared_state.screenshot_trigger_event.set()

        self.lookup.reload_dictionaries()

        self.accept()
