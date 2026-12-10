# src/dictionary/lookup.py
import logging
import re
import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Set, Dict, Tuple, List

from src.config.config import config, MAX_DICT_ENTRIES
from src.dictionary.customdict import Dictionary
from src.dictionary.deconjugator import Deconjugator, Form

KANJI_REGEX = re.compile(r'[\u4e00-\u9faf]')
KATAKANA_CHAR_REGEX = re.compile(r'[\u30A0-\u30FF\u30FC]')
KANJI_OR_HIRA_REGEX = re.compile(r'[\u3040-\u309F\u4E00-\u9FAF]')
KANA_CHAR_REGEX = re.compile(r'[\u3040-\u30FF]')

_OCR_PIPE_CHARS = {'|', '｜', '丨'}
_KATA_FROM_KANJI = {
    '力': 'カ',
    '口': 'ロ',
    '夕': 'タ',
    '二': 'ニ',
    '八': 'ハ',
    '工': 'エ',
}
_KANJI_OR_HIRA_FROM_KATA = {
    'ロ': '口',
    'カ': '力',
    'タ': '夕',
    'ニ': '二',
    'ハ': '八',
    'エ': '工',
    'ベ': 'べ',
    'ペ': 'ぺ',
    'ヘ': 'へ',
}
_SINGLE_HOMOGLYPH_SWAP = {
    'ー': '一', '一': 'ー',
    'ロ': '口', '口': 'ロ',
    '力': 'カ', 'カ': '力',
    '夕': 'タ', 'タ': '夕',
    '二': 'ニ', 'ニ': '二',
    '八': 'ハ', 'ハ': '八',
    '工': 'エ', 'エ': '工',
    'ト': '卜', '卜': 'ト',
    'チ': '千', '千': 'チ',
    '|': 'ー', '｜': 'ー', '丨': 'ー',
}

JAPANESE_SEPARATORS = {"、", "。", "「", "」", "｛", "｝", "（", "）", "【", "】", "『", "』", "〈", "〉", "《", "》", "：", "・", "／",
                       "…", "︙", "‥", "︰", "＋", "＝", "－", "÷", "？", "！", "．", "～", "―", "!", "?"}

_COMMON_FOLLOW_TOKENS = {
    'は', 'が', 'を', 'に', 'で', 'と', 'の', 'へ', 'も', 'か', 'な', 'ね', 'よ', 'ぞ', 'わ', 'さ',
    'て', 'た', 'だ', 'し', 'ば', 'や', 'から', 'まで', 'けど', 'ので', 'のに', 'です', 'ます', 'ない',
    'する', 'した',
}


@dataclass
class DictionaryEntry:
    id: int
    written_form: str
    reading: str
    senses: list
    tags: Set[str]
    frequency_tags: Set[str]
    deconjugation_process: tuple
    priority: float = 0.0
    matched_text: str = ""
    pitch_accents: List[int] = field(default_factory=list)


logger = logging.getLogger(__name__)

class Lookup(threading.Thread):
    def __init__(self, shared_state, popup_window):
        super().__init__(daemon=True, name="Lookup")
        self.shared_state = shared_state
        self.popup_window = popup_window
        self.last_hit_result = None

        self.dictionary = Dictionary()
        self.lookup_cache = OrderedDict()
        # Guards lookup_cache since lookup() can now also be called from the mining-bridge's
        # asyncio thread (POST /lookup), concurrently with this class's own run() loop.
        self._cache_lock = threading.Lock()

        if not self.dictionary.load_dictionary('jmdict_enhanced.pkl'):
            raise RuntimeError("Failed to load dictionary.")
        
        # Load extra dictionaries (Yomichan/Yomitan)
        if config.extra_dictionaries_dir:
            self.dictionary.import_yomichan_directory(config.extra_dictionaries_dir)

        self.deconjugator = Deconjugator(self.dictionary.deconjugator_rules)

        self.CACHE_SIZE = 500

    def reload_dictionaries(self):
        """Reloads the dictionary from disk/cache."""
        logger.info("Reloading dictionaries...")
        
        # Create a new dictionary instance
        new_dictionary = Dictionary()
        
        # Load base dictionary
        if not new_dictionary.load_dictionary('jmdict_enhanced.pkl'):
            logger.error("Failed to reload base dictionary. Aborting reload.")
            return
        
        # Load extra dictionaries
        if config.extra_dictionaries_dir:
            new_dictionary.import_yomichan_directory(config.extra_dictionaries_dir)
            
        # Swap
        old_dictionary = self.dictionary
        self.dictionary = new_dictionary
        self.deconjugator = Deconjugator(self.dictionary.deconjugator_rules)
        with self._cache_lock:
            self.lookup_cache.clear()
        old_dictionary.close()
        
        logger.info("Dictionaries reloaded successfully.")

    def run(self):
        logger.debug("Lookup thread started.")
        while self.shared_state.running:
            try:
                hit_result = self.shared_state.lookup_queue.get()
                if not self.shared_state.running: break
                logger.debug("Lookup: Triggered")

                # hit_result is now a dict or None
                # Extract lookup_string for comparison
                current_lookup_string = hit_result["lookup_string"] if hit_result else None
                last_lookup_string = self.last_hit_result["lookup_string"] if self.last_hit_result else None
                current_furigana_hint = hit_result.get("furigana_hint") if hit_result else None
                last_furigana_hint = self.last_hit_result.get("furigana_hint") if self.last_hit_result else None

                # skip lookup if both lookup_string and furigana_hint didnt change
                if current_lookup_string == last_lookup_string and current_furigana_hint == last_furigana_hint:
                    continue
                self.last_hit_result = hit_result

                lookup_result = (
                    self.lookup(current_lookup_string, furigana_hint=current_furigana_hint)
                    if current_lookup_string else None
                )
                self.popup_window.set_latest_data(lookup_result, hit_result)
            except:
                logger.exception("An unexpected error occurred in the lookup loop. Continuing...")
        logger.debug("Lookup thread stopped.")

    def lookup(self, lookup_string, furigana_hint: str = None):
        if not lookup_string:
            return []
        logger.info(f"Looking up: {lookup_string}")  # keep at info level so people know whats up

        cleaned_lookup_string = lookup_string.strip()
        for i, char in enumerate(cleaned_lookup_string):
            if char in JAPANESE_SEPARATORS:
                cleaned_lookup_string = cleaned_lookup_string[:i]
                break

        truncated_lookup = cleaned_lookup_string[:config.max_lookup_length]
        hint_key = furigana_hint.strip() if furigana_hint else ""
        cache_key = (truncated_lookup, hint_key)

        with self._cache_lock:
            if cache_key in self.lookup_cache:
                self.lookup_cache.move_to_end(cache_key)
                return self.lookup_cache[cache_key]

        logger.trace(f"--- STARTING LOOKUP FOR: '{truncated_lookup}' ---")
        effective_lookup = truncated_lookup
        all_found_entries = self._search_entries(truncated_lookup)
        best_len = self._max_match_len(all_found_entries)

        if truncated_lookup:
            normalized = self._normalize_ocr_homoglyphs_contextual(truncated_lookup)
            if normalized != truncated_lookup:
                logger.trace(f"  [OCR Fallback Stage A] '{truncated_lookup}' -> '{normalized}'")
                norm_entries = self._search_entries(normalized)
                norm_len = self._max_match_len(norm_entries)
                if norm_len > best_len:
                    all_found_entries = norm_entries
                    effective_lookup = normalized
                    best_len = norm_len

        if best_len <= 1 and len(truncated_lookup) >= 2:
            for variant in self._generate_single_homoglyph_variants(truncated_lookup):
                if variant.startswith('ー'):
                    continue
                logger.trace(f"  [OCR Fallback Stage B] trying '{variant}'")
                variant_entries = self._search_entries(variant)
                variant_len = self._max_match_len(variant_entries)
                if variant_len >= 2 and variant_len > best_len:
                    all_found_entries = variant_entries
                    effective_lookup = variant
                    break

        results = self._format_and_sort_results(
            list(all_found_entries.values()),
            effective_lookup,
            furigana_hint=hint_key,
        )

        with self._cache_lock:
            self.lookup_cache[cache_key] = results[:MAX_DICT_ENTRIES]
            if len(self.lookup_cache) > self.CACHE_SIZE:
                self.lookup_cache.popitem(last=False)

        return results[:MAX_DICT_ENTRIES]

    @staticmethod
    def _max_match_len(entries_map: Dict[int, Tuple[dict, Form, int, str]]) -> int:
        return max((v[2] for v in entries_map.values()), default=0)

    def _search_entries(self, text: str) -> Dict[int, Tuple[dict, Form, int, str]]:
        all_found_entries: Dict[int, Tuple[dict, Form, int, str]] = {}
        found_primary_match = False
        is_all_kana_query = self._is_kana_only(text)
        extra_kana_steps_remaining = 1

        for i in range(len(text), 0, -1):
            prefix = text[:i]
            if not prefix: continue

            logger.trace(f"  [Lookup] Checking prefix: '{prefix}'")
            deconjugated_forms = set(self.deconjugator.deconjugate(prefix))
            hira_prefix = self._kata_to_hira(prefix)
            if hira_prefix != prefix:
                deconjugated_forms.update(self.deconjugator.deconjugate(hira_prefix))
            deconjugated_forms.add(Form(text=prefix))

            if len(deconjugated_forms) > 1:
                deconjugated_forms_text = {f.text for f in deconjugated_forms}
                logger.trace(f"    [Decon] for '{prefix}' returned: {deconjugated_forms_text}")

            current_prefix_results = []

            for form in deconjugated_forms:
                matched_variant = ""
                entry_indices = self._get_raw_indices(form.text)
                if entry_indices:
                    matched_variant = form.text
                if not entry_indices:
                    kata_text = self._hira_to_kata(form.text)
                    if kata_text != form.text:
                        entry_indices = self._get_raw_indices(kata_text)
                        if entry_indices:
                            matched_variant = kata_text
                if not entry_indices:
                    hira_text = self._kata_to_hira(form.text)
                    if hira_text != form.text:
                        entry_indices = self._get_raw_indices(hira_text)
                        if entry_indices:
                            matched_variant = hira_text

                if not entry_indices:
                    continue

                # Batch-fetch all candidate entries for this form in one round-trip
                # instead of one SQLite query per index across the filtering passes below.
                entries_by_index = self.dictionary.get_entries_batch(entry_indices)

                # After getting potential entries, filter them based on Part of Speech tags
                validated_indices = []
                for index in entry_indices:
                    entry = entries_by_index[index]

                    # If the form has no tags, it's a direct match, always valid.
                    if not form.tags:
                        validated_indices.append(index)
                        continue

                    # If the form has tags, the entry must contain that tag as a part of speech.
                    required_pos = form.tags[-1]
                    all_pos_for_entry = {pos for sense in entry['senses'] for pos in sense['pos']}
                    if required_pos in all_pos_for_entry:
                        validated_indices.append(index)
                    else:
                        logger.trace(
                            f"      - Pruning Entry ID {entry['id']} ('{entry['kebs'][0] if entry['kebs'] else entry['rebs'][0]}'). Deconj required POS '{required_pos}', but entry only has {all_pos_for_entry}")

                entry_indices = validated_indices

                # strict_alternatives logic
                if found_primary_match and self._is_kana_only(prefix):
                    filtered_indices = []
                    logger.trace(f"    [Filter ACTIVE] for prefix '{prefix}'")
                    for index in entry_indices:
                        entry = entries_by_index[index]
                        misc_tags = self._get_misc_tags(entry)

                        passes_filter = not entry['kebs'] or 'uk' in misc_tags or 'ek' in misc_tags
                        written_form_for_log = entry['kebs'][0] if entry['kebs'] else entry['rebs'][0]
                        logger.trace(f"      - Checking Entry ID {entry['id']} ('{written_form_for_log}')")
                        logger.trace(f"        - Has Kanji ('kebs'): {bool(entry['kebs'])}")
                        logger.trace(f"        - Misc Tags: {misc_tags}")
                        logger.trace(f"        - Filter Result: {'PASS' if passes_filter else 'BLOCK'}")

                        if passes_filter:
                            filtered_indices.append(index)
                    entry_indices = filtered_indices

                for index in set(entry_indices):
                    current_prefix_results.append((entries_by_index[index], form, len(prefix), matched_variant))

            if current_prefix_results:
                if not found_primary_match:
                    logger.trace(f"  [Lookup] Found primary match with prefix: '{prefix}'")
                    found_primary_match = True

                for entry, form, match_len, matched_variant in current_prefix_results:
                    if entry['id'] not in all_found_entries:
                        all_found_entries[entry['id']] = (entry, form, match_len, matched_variant)

                # Stop on the longest non-obscure match (prevents clutter like "空" when "空気" matches),
                # but continue to shorter fallbacks if every hit here is archaic/obscure/rare,
                # or for all-kana inputs lacking a plausible following word/particle (1 extra step).
                only_obscure = all(
                    self._all_senses_have_tag(entry, {'obs', 'rare', 'obsc'})
                    for entry, _, _, _ in current_prefix_results
                )
                if not only_obscure:
                    if is_all_kana_query and extra_kana_steps_remaining > 0 and i < len(text) and not self._has_plausible_continuation(text[i:]):
                        extra_kana_steps_remaining -= 1
                        continue
                    break

        return all_found_entries

    def _has_plausible_continuation(self, remainder: str) -> bool:
        """Checks whether `remainder` begins with a common particle/auxiliary or known dictionary stem."""
        if not remainder:
            return True
        if remainder[:2] in _COMMON_FOLLOW_TOKENS or remainder[:1] in _COMMON_FOLLOW_TOKENS:
            return True
        for k in (3, 2):
            if len(remainder) >= k and self._get_raw_indices(remainder[:k]):
                return True
        return False

    def _normalize_ocr_homoglyphs_contextual(self, text: str) -> str:
        """Normalize common Japanese OCR lookalike errors using neighboring character script context."""
        chars = list(text)
        n = len(chars)
        out = list(chars)

        for idx, ch in enumerate(chars):
            prev_ch = chars[idx - 1] if idx > 0 else ""
            next_ch = chars[idx + 1] if idx + 1 < n else ""

            if ch in _OCR_PIPE_CHARS:
                if idx > 0 and KANA_CHAR_REGEX.match(prev_ch):
                    out[idx] = 'ー'
                continue

            if ch == '一':
                if idx > 0 and KATAKANA_CHAR_REGEX.match(prev_ch):
                    out[idx] = 'ー'
                continue

            adj_kata = bool(KATAKANA_CHAR_REGEX.match(prev_ch) or KATAKANA_CHAR_REGEX.match(next_ch))
            adj_kanji_hira = bool(KANJI_OR_HIRA_REGEX.match(prev_ch) or KANJI_OR_HIRA_REGEX.match(next_ch))
            surrounded_kata = bool(KATAKANA_CHAR_REGEX.match(prev_ch) and KATAKANA_CHAR_REGEX.match(next_ch))

            if ch in _KATA_FROM_KANJI and adj_kata and not adj_kanji_hira:
                out[idx] = _KATA_FROM_KANJI[ch]
            elif ch in _KANJI_OR_HIRA_FROM_KATA and adj_kanji_hira and not surrounded_kata:
                out[idx] = _KANJI_OR_HIRA_FROM_KATA[ch]

        return "".join(out)

    def _generate_single_homoglyph_variants(self, text: str, max_pos: int = 8):
        """Yields single-character OCR homoglyph swaps within the leading `max_pos` characters."""
        limit = min(len(text), max_pos)
        for idx in range(limit):
            replacement = _SINGLE_HOMOGLYPH_SWAP.get(text[idx])
            if replacement:
                yield text[:idx] + replacement + text[idx + 1:]

    def _is_kana_only(self, text: str) -> bool:
        return not KANJI_REGEX.search(text)

    def _get_misc_tags(self, entry: dict) -> Set[str]:
        tags = set()
        for sense in entry.get('raw_sense', []):
            for misc in sense.get('misc', []):
                tags.add(misc.strip('&;'))
        return tags

    def _get_frequency_tags(self, entry: dict) -> Set[str]:
        tags = set()
        for k_ele in entry.get('raw_k_ele', []):
            for pri in k_ele.get('pri', []):
                tags.add(pri)
        for r_ele in entry.get('raw_r_ele', []):
            for pri in r_ele.get('pri', []):
                tags.add(pri)
        return tags

    def _prefers_kana(self, misc_tags: Set[str]) -> bool:
        return 'uk' in misc_tags or 'ek' in misc_tags

    def _prefers_kanji(self, misc_tags: Set[str]) -> bool:
        return 'uK' in misc_tags or 'eK' in misc_tags

    def _is_irregular(self, entry: dict, reading: str, spelling: str) -> bool:
        for r_ele in entry.get('raw_r_ele', []):
            if r_ele['reb'] == reading:
                for info in r_ele.get('inf', []):
                    if info.strip('&;') in {'ik', 'ok', 'io'}: return True
        for k_ele in entry.get('raw_k_ele', []):
            if k_ele['keb'] == spelling:
                for info in k_ele.get('inf', []):
                    if info.strip('&;') in {'iK', 'oK'}: return True
        return False

    def _has_priority(self, entry: dict) -> bool:
        if any(k.get('pri') for k in entry.get('raw_k_ele', [])): return True
        if any(r.get('pri') for r in entry.get('raw_r_ele', [])): return True
        return False

    def _all_senses_have_tag(self, entry: dict, tags_to_check: Set[str]) -> bool:
        senses = entry.get('raw_sense', [])
        if not senses: return False
        for sense in senses:
            sense_misc = {m.strip('&;') for m in sense.get('misc', [])}
            if not sense_misc.intersection(tags_to_check):
                return False
        return True

    def _format_and_sort_results(self, entries_with_forms: list, original_lookup: str, furigana_hint: str = "") -> List[DictionaryEntry]:
        merged_entries: Dict[Tuple[str, str], Dict] = {}
        for entry_data, form, match_len, matched_variant in entries_with_forms:
            matched_reading = ""
            primary_keb = ""
            if self._is_kana_only(matched_variant):
                matched_reading = matched_variant
                for k in entry_data['raw_k_ele']:
                    restrs = k.get('restr', [])
                    if not restrs or matched_reading in restrs:
                        primary_keb = k['keb']
                        break
                if not primary_keb and entry_data['kebs']:
                    primary_keb = entry_data['kebs'][0]
            else:
                primary_keb = matched_variant
                valid_readings = [
                    r['reb']
                    for r in entry_data['raw_r_ele']
                    if not r.get('restr') or primary_keb in r.get('restr')
                ]
                if valid_readings:
                    if furigana_hint:
                        hint_hira = self._kata_to_hira(furigana_hint.strip())
                        matched_reading = next(
                            (rb for rb in valid_readings if self._kata_to_hira(rb) == hint_hira),
                            "",
                        )
                        if not matched_reading and len(hint_hira) >= 2:
                            matched_reading = next(
                                (
                                    rb for rb in valid_readings
                                    if self._kata_to_hira(rb).startswith(hint_hira)
                                    or hint_hira.startswith(self._kata_to_hira(rb))
                                ),
                                "",
                            )
                        if not matched_reading and len(hint_hira) == 1:
                            matched_reading = next(
                                (rb for rb in valid_readings if self._kata_to_hira(rb).startswith(hint_hira)),
                                "",
                            )
                    if not matched_reading:
                        matched_reading = valid_readings[0]
                if not matched_reading and entry_data['rebs']:
                    matched_reading = entry_data['rebs'][0]

            written_form = primary_keb if primary_keb else matched_reading
            reading_to_display = matched_reading if primary_keb else ""

            priority = self._calculate_priority(entry_data, form, match_len, original_lookup, written_form,
                                                matched_reading, furigana_hint=furigana_hint)

            merge_key = (written_form, reading_to_display)
            
            # Inject frequency data
            extra_freq_tags = set()
            freq_info = self.dictionary.frequency_map.get(merge_key)
            if freq_info:
                if isinstance(freq_info, dict):
                    val = freq_info.get('displayValue') or freq_info.get('value')
                    if val:
                        extra_freq_tags.add(f"Freq: {val}")
                else:
                    extra_freq_tags.add(f"Freq: {freq_info}")

            if merge_key not in merged_entries:
                merged_entries[merge_key] = {
                    "id": entry_data['id'],
                    "written_form": written_form,
                    "reading": reading_to_display, "senses": list(entry_data['senses']),
                    "tags": self._get_misc_tags(entry_data),
                    "frequency_tags": self._get_frequency_tags(entry_data) | extra_freq_tags,
                    "deconjugation_process": form.process,
                    "priority": priority,
                    "match_len": match_len,
                    "matched_text": original_lookup[:match_len] if match_len else "",
                    "pitch_accents": list(self.dictionary.pitch_map.get(merge_key, []))
                }
            else:
                current_entry = merged_entries[merge_key]
                current_entry['senses'].extend(entry_data['senses'])
                current_entry['tags'].update(self._get_misc_tags(entry_data))
                current_entry['frequency_tags'].update(self._get_frequency_tags(entry_data))
                current_entry['frequency_tags'].update(extra_freq_tags)
                if priority > current_entry['priority']:
                    current_entry['priority'] = priority
                    current_entry['id'] = entry_data['id']
                    current_entry['deconjugation_process'] = form.process
                    current_entry['matched_text'] = original_lookup[:match_len] if match_len else ""

        final_results_as_dicts = list(merged_entries.values())
        final_results_as_dicts.sort(key=lambda x: (x['match_len'], x['priority']), reverse=True)
        final_results = []
        for val in final_results_as_dicts:
            del val['match_len']
            final_results.append(DictionaryEntry(**val))
        return final_results

    def _calculate_priority(self, entry_data, form, match_len, original_lookup, written_form, reading, furigana_hint: str = "") -> float:
        is_original_lookup_kana = self._is_kana_only(original_lookup)
        priority = float(entry_data['id']) / -10000000.0
        priority += match_len

        is_kana_only_entry = not entry_data['kebs']
        is_exact_match = len(form.process) == 0
        if is_original_lookup_kana and is_kana_only_entry and is_exact_match:
            priority += 100

        misc_tags = self._get_misc_tags(entry_data)
        if is_original_lookup_kana:
            if self._prefers_kana(misc_tags): priority += 10
            if self._prefers_kanji(misc_tags): priority -= 12
            if match_len < len(original_lookup) and self._has_plausible_continuation(original_lookup[match_len:]):
                priority += 4.0
        else:
            if self._prefers_kana(misc_tags): priority -= 10
            if self._prefers_kanji(misc_tags): priority += 12
            if furigana_hint and reading:
                hint_hira = self._kata_to_hira(furigana_hint.strip())
                reading_hira = self._kata_to_hira(reading)
                if hint_hira:
                    if reading_hira == hint_hira:
                        priority += 60.0
                    elif len(hint_hira) >= 2 and (reading_hira.startswith(hint_hira) or hint_hira.startswith(reading_hira)):
                        priority += 35.0
                    elif len(hint_hira) == 1 and reading_hira.startswith(hint_hira):
                        priority += 20.0

        if self._is_irregular(entry_data, reading, written_form):
            priority -= 50
        if self._has_priority(entry_data):
            priority += 30
        if self._all_senses_have_tag(entry_data, {'obs', 'rare', 'obsc'}):
            priority -= 5
        if len(entry_data['senses']) >= 3:
            priority += 3

        bonus = 0
        bonus_reading = self.dictionary.priority_map.get(("", reading), 0)
        bonus_written = self.dictionary.priority_map.get((written_form, reading), 0) if written_form else 0
        bonus = max(bonus_reading, bonus_written)

        priority += bonus
        priority -= len(form.process)
        return priority

    def _hira_to_kata(self, text: str) -> str:
        """Converts Hiragana to Katakana."""
        res = []
        for char in text:
            code = ord(char)
            if 0x3041 <= code <= 0x3096:
                res.append(chr(code + 0x60))
            else:
                res.append(char)
        return "".join(res)

    def _kata_to_hira(self, text: str) -> str:
        """Converts Katakana to Hiragana."""
        res = []
        for char in text:
            code = ord(char)
            if 0x30A1 <= code <= 0x30F6:
                res.append(chr(code - 0x60))
            elif code == 0x30FD:  # ヽ -> ゝ
                res.append(chr(0x309D))
            elif code == 0x30FE:  # ヾ -> ゞ
                res.append(chr(0x309E))
            else:
                res.append(char)
        return "".join(res)

    def _get_raw_indices(self, text: str) -> List[int]:
        """Helper to get raw dictionary indices for a string without processing."""
        if self._is_kana_only(text):
            return self.dictionary.lookup_kana.get(text, [])
        else:
            return self.dictionary.lookup_kan.get(text, [])
