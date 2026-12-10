<div align="center">

<img src="docs/banner.png" alt="meikipop — universal japanese ocr popup dictionary" width="100%" />

<br />
<br />

*point at any Japanese word on your screen to look it up and mine it to Anki.*

`Windows` · `Linux` · `macOS`

[Preview](#preview) · [OCR Engines](#ocr-engines) · [Quick Start](#quick-start) · [Shortcuts](#shortcuts) · [Dictionaries](#dictionaries) · [Anki & Bridge](#anki--browser-bridge)

</div>

<br />

## Preview

<p align="center">
  <img src="docs/preview.png" alt="meikipop Slate Minimal popup dictionary over Japanese text" width="100%" />
</p>

## What is this?

`meikipop` is a lightweight Japanese OCR popup dictionary. Hold a hotkey (or use Auto Scan Mode) and hover over Japanese text anywhere on your screen — visual novels, games, manga, websites, or hardcoded video subtitles — to view readings, definitions, pitch accent, frequency, and send cards straight to Anki.

This fork builds on [rtr46/meikipop](https://github.com/rtr46/meikipop) with a `Slate Minimal` dark UI, Anki-first mining workflows, faster SQLite dictionary/deconjugator internals, accuracy enhancements, and tiered local + Vision LLM OCR backends.

## Highlights

- **Minimal UI & Themes** — ships with `Slate Minimal` (default) and `Paper Minimal`, customizable colors/typography, 60Hz hookless cursor tracking, and a toggleable action bar.
- **Tiered OCR Backends** — choose between ultra-fast CPU engines (~16 ms), Windows 11 native OCR, ONNX `manga-ocr`, local/cloud Vision LLMs, or Google Lens.
- **Two-Pass Precision Hover** — optionally pair a fast primary engine for instant box detection with a high-accuracy precision backend (`manga-ocr` or Vision LLM) that re-reads only the hovered crop after hover settle.
- **Smart Readability** — cursor-centered ROI cropping with deadzone hysteresis, 2× small-region upscaling, furigana-assisted reading disambiguation, OCR homoglyph fallbacks, frame-stability debounce, and optional incremental dirty-tile OCR.
- **Fast Dictionaries** — built-in JMDict SQLite plus Yomitan `.zip` dictionaries (monolingual/bilingual, frequency, pitch accent, embedded audio) automatically sharded into `.cache.db` SQLite files.
- **Anki-First Mining** — instant region-cropped screenshots, context sentences, word audio, optional loopback sentence-audio capture, duplicate protection, and hover deck status checks.

## OCR Engines

Select your preferred provider from **Settings → General & Capture** or the system tray menu:

| Provider | Where it runs | Best for | Notes |
|---|---|---|---|
| `mida + VOCR6 (local)` | Local CPU / ONNX | General reading, VNs, subtitles | Ultra-fast (~16 ms CPU), supports horizontal & vertical text |
| `OneOCR (Windows 11 local)` | Local Windows 11 | Clean text & mixed layouts | Uses built-in Windows 11 Snipping Tool runtime offline |
| `Chrome Screen AI (local)` | Local CPU | General Japanese pages & UI | Ported local Chromium Screen AI library |
| `meikiocr (local)` | Local CPU / GPU | Video games & pixel fonts | Lightweight ONNX game-text recognizer |
| `mida + manga-ocr (ONNX)` | Local CPU / GPU | Stylized manga & vertical bubbles | Pure ONNX Runtime (`l0wgear/manga-ocr-2025-onnx`, no PyTorch) |
| `mida + Vision LLM (OpenAI API)` | Local server / Cloud | Hard manga, handwritten / stylized fonts | Works with Ollama, LM Studio, `llama-server`, or OpenAI-compatible APIs |
| `Google Lens` | Cloud | Zero-setup fallback | Supports `fast`, `balanced`, and `quality` image encoding |
| `owocr` | Local / External | Advanced multi-engine setups | Connects to an external `owocr` server |

> [!TIP]
> Under **Settings → Advanced OCR & Models**, you can also configure **ONNX Execution Provider** (`auto` / `cpu` / `cuda` / `directml`), **Frame Stability Debounce**, **Enhance Contrast / Sharpen**, and **Two-Pass Hover Refinement**.

## Quick Start

### Option A: Windows Release

1. Download the latest release or build `dist/meikipop.exe` with PyInstaller (`pyinstaller meikipop.win.x64.spec`).
2. Keep `jmdict_enhanced.db` alongside the executable (built on first setup or from source).
3. Run `meikipop.exe`, select your scan area or screen, and point at Japanese text while holding **Shift**.

### Option B: Run from Source

1. **Clone & install dependencies** (Python 3.10+; `.bat` scripts automatically use `.venv` if present):
   ```bash
   git clone https://github.com/pnotisdev/meikipop.git
   cd meikipop
   pip install -r requirements.txt
   ```
   On Windows you can simply double-click `meikipop.install.bat`.
2. **Build the built-in JMDict dictionary**:
   ```bash
   python -m scripts.build_dictionary
   ```
   *(or double-click `build_dictionary.bat` on Windows)*
3. **Run meikipop**:
   ```bash
   python -m src.main
   ```
   *(or double-click `meikipop.run.bat` on Windows)*

## Shortcuts

| Shortcut / Action | Behavior |
|---|---|
| Hold **`Shift`** *(or `Ctrl` / `Alt`)* | Show lookup popup for hovered Japanese text (optional in Auto Scan Mode) |
| **`Alt+P`** | Play pronunciation audio |
| **`Alt+A`** | Region-select screenshot and add card to Anki |
| **`Alt+C`** | Copy the full recognized sentence/context |
| **`Alt+J`** | Open hovered word on Jisho |
| **`Alt+D`** | Open context sentence in DeepL |
| **Right-click Tray Icon** | Open Settings, switch OCR Provider, change Scan Mode / Area, Pause |

## Dictionaries

meikipop includes JMDict out of the box and supports any standard **Yomitan / Yomichan `.zip` dictionary** (monolingual J-J, bilingual J-E, frequency dicts, pitch accent dicts like Kanjium, and audio dicts).

1. Place your `.zip` archives directly inside the `user_dictionaries/` folder (**do not unzip them**).
2. Enable or disable them in **Settings → Dictionaries & Bridge**.
3. On first load, meikipop indexes each archive into a fast `.cache.db` SQLite shard so subsequent launches take fractions of a second without loading large dictionaries into RAM.

## Anki & Browser Bridge

<details>
<summary><strong>AnkiConnect Setup (Desktop Mining)</strong></summary>

1. Install the [AnkiConnect](https://ankiweb.net/shared/info/2055492159) add-on (`2055492159`) in Anki and keep Anki open.
2. meikipop automatically creates a `"Meikipop Card"` note type on first use, or maps fields automatically/manually via `[Anki]` settings in `config.ini` (`field_expression`, `field_reading`, `field_glossary`, `field_sentence`, `field_audio`, `field_sentence_audio`, `field_picture`, `field_frequency`, `field_pitch`).
3. Enable **Show Anki Hover Status** under Appearance settings to see whether a hovered word is already in your deck, and enable **Sentence Audio Capture** under General settings to attach real OS loopback audio clips to cards.

</details>

<details>
<summary><strong>Browser Mining Bridge (Experimental Chrome / Firefox Extension)</strong></summary>

For YouTube and HTML5 `<video>` sites, meikipop includes a local mining bridge (`Settings → Dictionaries & Bridge`) paired with unpacked browser extensions in `browser_extension/chrome/` and `browser_extension/firefox/` to capture DOM subtitles, video frames, and audio clips directly into Anki without OCR. See [browser_extension/README.md](browser_extension/README.md) for setup details.

</details>

<details>
<summary><strong>Configuration & Custom OCR Providers</strong></summary>

- All settings are stored in `config.ini` and editable from the 4-tab Settings window (`General & Capture`, `Advanced OCR & Models`, `Appearance & Popup`, `Dictionaries & Bridge`).
- Want to add your own OCR backend? See [docs/CUSTOM_OCR_PROVIDER.md](docs/CUSTOM_OCR_PROVIDER.md).

</details>

## License & Credits

Licensed under the **GNU General Public License v3.0** — see [LICENSE](LICENSE).

- Upstream project: [rtr46/meikipop](https://github.com/rtr46/meikipop)
- Local OCR & model work: [vita-vn-ocr](https://github.com/rtr46/meikipop) (`mida` + `VOCR6`), [l0wgear/manga-ocr-2025-onnx](https://huggingface.co/l0wgear/manga-ocr-2025-onnx)
