# customdict.py
import hashlib
import json
import logging
import pickle
import threading
import time
import os
import sqlite3
import zipfile
import concurrent.futures
from bisect import bisect_right
from collections import defaultdict, OrderedDict
from typing import List, Any

from src.config.config import IS_WINDOWS, config
from src.dictionary.yomichan import parse_yomichan_zip, parse_yomichan_dir

logger = logging.getLogger(__name__) # Get the logger

class CompactEntry:
    __slots__ = ('id', 'kebs', 'rebs', 'senses', 'raw_k_ele', 'raw_r_ele', 'raw_sense')
    def __init__(self, id, kebs, rebs, senses, raw_k_ele, raw_r_ele, raw_sense):
        self.id = id
        self.kebs = kebs
        self.rebs = rebs
        self.senses = senses
        self.raw_k_ele = raw_k_ele
        self.raw_r_ele = raw_r_ele
        self.raw_sense = raw_sense
    
    def __getitem__(self, key):
        return getattr(self, key)
        
    def get(self, key, default=None):
        return getattr(self, key, default)

    def __setitem__(self, key, value):
        setattr(self, key, value)

# Sentinel distinguishing "looked up and confirmed absent from the DB" from "not yet
# cached", so a cached miss can still honor whatever `default` a given call passes in
# (SqliteLookupMap.get mirrors dict.get's per-call default arg) instead of baking in
# whatever the first caller happened to ask for.
_NOT_FOUND = object()


def _configure_readonly_sqlite(conn: sqlite3.Connection) -> None:
    """Apply read-only performance PRAGMAs to a dictionary SQLite connection."""
    conn.execute("PRAGMA query_only = ON")
    conn.execute("PRAGMA temp_store = MEMORY")
    conn.execute("PRAGMA cache_size = -16000")
    conn.execute("PRAGMA mmap_size = 67108864")


class SqliteEntryList:
    def __init__(self, conn: sqlite3.Connection, lock: threading.RLock = None):
        self.conn = conn
        self._lock = lock or threading.RLock()
        with self._lock:
            self.cursor = conn.cursor()
            # Cache the length
            self.cursor.execute("SELECT COUNT(*) FROM entries")
            self._len = self.cursor.fetchone()[0]
        # Entries are immutable for the lifetime of this connection (a dictionary
        # reload builds a brand new Dictionary/connection from scratch), so a bounded
        # LRU is safe here and avoids a cursor+SELECT+unpickle round trip on every
        # access - lookup.py alone fetches the same index twice per candidate, and
        # every new word hovered during normal reading is a cache miss further up in
        # Lookup's own result cache, so this is the common path, not the rare one.
        self._cache = OrderedDict()
        self._cache_max = 8192

    def __len__(self):
        return self._len

    def __getitem__(self, index):
        if index < 0 or index >= self._len:
            raise IndexError("list index out of range")

        with self._lock:
            if index in self._cache:
                self._cache.move_to_end(index)
                return self._cache[index]

            # Fetch blob
            cursor = self.conn.cursor()
            cursor.execute("SELECT data FROM entries WHERE id = ?", (index,))
            row = cursor.fetchone()
            if row:
                entry = pickle.loads(row[0])
                self._cache[index] = entry
                if len(self._cache) > self._cache_max:
                    self._cache.popitem(last=False)
                return entry
        raise IndexError(f"Entry {index} not found in DB")

    def __iter__(self):
        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute("SELECT data FROM entries ORDER BY id")
            while True:
                rows = cursor.fetchmany(1000)
                if not rows:
                    break
                for row in rows:
                    yield pickle.loads(row[0])

    def get_many(self, indices) -> dict:
        """Batch-fetch entries by id, honoring and populating the bounded LRU cache."""
        result = {}
        unique_indices = list(dict.fromkeys(indices))  # de-dup, preserve order
        if not unique_indices:
            return result

        with self._lock:
            missing = []
            for idx in unique_indices:
                if idx in self._cache:
                    self._cache.move_to_end(idx)
                    result[idx] = self._cache[idx]
                else:
                    missing.append(idx)

            if missing:
                cursor = self.conn.cursor()
                CHUNK = 500  # stay under SQLite's default host-parameter limit
                for start in range(0, len(missing), CHUNK):
                    chunk = missing[start:start + CHUNK]
                    placeholders = ",".join("?" for _ in chunk)
                    cursor.execute(f"SELECT id, data FROM entries WHERE id IN ({placeholders})", chunk)
                    for entry_id, data in cursor.fetchall():
                        entry = pickle.loads(data)
                        result[entry_id] = entry
                        self._cache[entry_id] = entry
                        if len(self._cache) > self._cache_max:
                            self._cache.popitem(last=False)
        return result


class SqliteLookupMap:
    def __init__(self, conn: sqlite3.Connection, table_name: str, lock: threading.RLock = None):
        self.conn = conn
        self.table_name = table_name
        self._lock = lock or threading.RLock()
        # Same reasoning as SqliteEntryList: content is immutable for this
        # connection's lifetime, and misses are worth caching too since the
        # lookup algorithm tries many candidate prefixes/forms that don't exist.
        self._cache = OrderedDict()
        self._cache_max = 4096

    def get(self, key: str, default=None):
        with self._lock:
            if key in self._cache:
                self._cache.move_to_end(key)
                cached = self._cache[key]
                return default if cached is _NOT_FOUND else cached

            cursor = self.conn.cursor()
            cursor.execute(f"SELECT entry_ids FROM {self.table_name} WHERE text = ?", (key,))
            row = cursor.fetchone()
            result = pickle.loads(row[0]) if row else _NOT_FOUND

            self._cache[key] = result
            if len(self._cache) > self._cache_max:
                self._cache.popitem(last=False)
            return default if result is _NOT_FOUND else result


class MultiSourceEntryList:
    """Combines multiple SQLite entry shards and in-memory lists under one indexable sequence."""
    def __init__(self, initial_sqlite: 'SqliteEntryList' = None, extra: list = None):
        self._segments: list[tuple[int, int, Any]] = []
        self._offsets: list[int] = []
        self._total_len = 0
        if initial_sqlite is not None:
            self.add_shard(initial_sqlite)
        if extra:
            self.add_shard(extra)

    def add_shard(self, source) -> int:
        length = len(source)
        offset = self._total_len
        if length > 0:
            self._segments.append((offset, length, source))
            self._offsets.append(offset)
            self._total_len += length
        return offset

    def __len__(self):
        return self._total_len

    def _locate(self, index: int):
        if index < 0 or index >= self._total_len:
            raise IndexError("list index out of range")
        seg_idx = bisect_right(self._offsets, index) - 1
        offset, length, source = self._segments[seg_idx]
        return offset, source

    def __getitem__(self, index):
        offset, source = self._locate(index)
        return source[index - offset]

    def __iter__(self):
        for _offset, _length, source in self._segments:
            yield from source

    def get_many(self, indices) -> dict:
        """Batch-fetch entries by global index across SQLite shards and in-memory lists."""
        result = {}
        by_segment: dict[int, list[int]] = {}
        for idx in dict.fromkeys(indices):
            if idx < 0 or idx >= self._total_len:
                continue
            seg_idx = bisect_right(self._offsets, idx) - 1
            by_segment.setdefault(seg_idx, []).append(idx)

        for seg_idx, global_ids in by_segment.items():
            offset, _length, source = self._segments[seg_idx]
            if isinstance(source, SqliteEntryList):
                local_ids = [gid - offset for gid in global_ids]
                fetched = source.get_many(local_ids)
                for lid, entry in fetched.items():
                    result[offset + lid] = entry
            else:
                for gid in global_ids:
                    result[gid] = source[gid - offset]
        return result


class MultiSourceLookupMap:
    """Merges results from multiple SqliteLookupMap shards and an in-memory dict overlay."""
    def __init__(self, initial_sqlite: 'SqliteLookupMap' = None, extra: dict = None):
        self._sqlite_shards: list[tuple[int, SqliteLookupMap]] = []
        self._extra = extra if extra is not None else {}
        if initial_sqlite is not None:
            self.add_sqlite_shard(0, initial_sqlite)

    def add_sqlite_shard(self, offset: int, sqlite_map: 'SqliteLookupMap'):
        self._sqlite_shards.append((offset, sqlite_map))

    def get(self, key: str, default=None):
        combined = []
        for offset, shard in self._sqlite_shards:
            ids = shard.get(key)
            if ids:
                if offset == 0:
                    combined.extend(ids)
                else:
                    combined.extend(eid + offset for eid in ids)
        extra_ids = self._extra.get(key)
        if extra_ids:
            combined.extend(extra_ids)
        return combined if combined else default


MergedEntryList = MultiSourceEntryList
MergedLookupMap = MultiSourceLookupMap


class Dictionary:
    def __init__(self):
        self.entries = []
        self.lookup_kan = defaultdict(list)
        self.lookup_kana = defaultdict(list)
        self.deconjugator_rules = []
        self.priority_map = {}
        self.frequency_map = {}
        self._is_loaded = False
        # User-dict entries appended after the base dict (used when base is SQLite-backed)
        self._extra_entries: list = []
        self._extra_lookup_kan: dict = defaultdict(list)
        self._extra_lookup_kana: dict = defaultdict(list)
        self._sqlite_mode: bool = False
        self._connections: list[sqlite3.Connection] = []
        self.pitch_map = {}
        self.audio_map = {}

    def close(self):
        """Close all open SQLite dictionary connections."""
        for conn in self._connections:
            try:
                conn.close()
            except Exception:
                pass
        self._connections.clear()
        self.conn = None

    def _ensure_multi_source_mode(self):
        """Ensure entries and lookup maps use MultiSource wrappers so SQLite shards can attach."""
        if isinstance(self.entries, MultiSourceEntryList):
            return
        old_entries = self.entries
        old_kan = self.lookup_kan
        old_kana = self.lookup_kana
        self.entries = MultiSourceEntryList()
        if old_entries:
            self.entries.add_shard(old_entries)
        for k, ids in old_kan.items():
            self._extra_lookup_kan[k].extend(ids)
        for k, ids in old_kana.items():
            self._extra_lookup_kana[k].extend(ids)
        self.lookup_kan = MultiSourceLookupMap(extra=self._extra_lookup_kan)
        self.lookup_kana = MultiSourceLookupMap(extra=self._extra_lookup_kana)
        self._sqlite_mode = True

    def get_entries_batch(self, indices) -> dict:
        """Batch-fetch entries by index. Avoids one SQLite round-trip per index when in SQLite mode."""
        if hasattr(self.entries, 'get_many'):
            return self.entries.get_many(indices)
        return {i: self.entries[i] for i in dict.fromkeys(indices)}

    def import_jmdict_json(self, json_paths: list[str]):
        all_jmdict_entries = []
        for path in sorted(json_paths):
            with open(path, 'r', encoding='utf-8') as f:
                all_jmdict_entries.extend(json.load(f))
        for entry_data in all_jmdict_entries:
            kebs = [k['keb'] for k in entry_data.get('k_ele', [])]
            rebs = [r['reb'] for r in entry_data.get('r_ele', [])]
            senses_processed = []
            last_pos = []
            for sense in entry_data.get('sense', []):
                glosses = [g for g in sense.get('gloss', [])]
                pos = sense.get('pos', last_pos)
                last_pos = pos
                if glosses:
                    senses_processed.append({'glosses': glosses, 'pos': [p.strip('&;') for p in pos]})
            if not (kebs or rebs) or not senses_processed:
                continue
            entry = CompactEntry(entry_data['seq'], kebs, rebs, senses_processed, entry_data.get('k_ele', []), entry_data.get('r_ele', []), entry_data.get('sense', []))
            self.entries.append(entry)
            entry_index = len(self.entries) - 1
            for keb in kebs:
                self.lookup_kan[keb].append(entry_index)
            for reb in rebs:
                self.lookup_kana[reb].append(entry_index)

    def import_deconjugator(self, json_path: str):
        with open(json_path, 'r', encoding='utf-8') as f:
            rules = json.load(f)
            self.deconjugator_rules = [r for r in rules if isinstance(r, dict)]

    def import_priority(self, json_path: str):
        with open(json_path, 'r', encoding='utf-8') as f:
            priority_data = json.load(f)
            for item in priority_data:
                key = (item[0], item[1])
                self.priority_map[key] = item[2]

    def import_yomichan_directory(self, directory_path: str):
        """Imports all Yomichan/Yomitan dictionaries (.zip or folder) from a directory."""
        if not os.path.exists(directory_path):
            logger.warning(f"Yomichan dictionary directory not found: {directory_path}")
            return

        logger.info(f"Scanning for Yomichan dictionaries in: {directory_path}")
        
        # Find zip files
        available_zips = [f for f in os.listdir(directory_path) if f.lower().endswith('.zip')]
        
        # Find directories that look like dictionaries (have index.json)
        available_dirs = []
        for f in os.listdir(directory_path):
            full_path = os.path.join(directory_path, f)
            if os.path.isdir(full_path) and os.path.exists(os.path.join(full_path, 'index.json')):
                available_dirs.append(f)

        all_available = available_zips + available_dirs
        
        if config.enabled_dictionaries is None:
            # Default: load all
            files_to_load = all_available
        else:
            # Load only enabled ones
            files_to_load = [f for f in all_available if f in config.enabled_dictionaries]

        with concurrent.futures.ThreadPoolExecutor() as executor:
            futures = []
            for filename in files_to_load:
                full_path = os.path.join(directory_path, filename)
                if os.path.isdir(full_path):
                    futures.append(executor.submit(self._load_yomichan_folder_entries, full_path))
                elif self._is_cedict_zip(full_path):
                    futures.append(executor.submit(self._load_cedict_zip_entries, full_path))
                else:
                    futures.append(executor.submit(self._load_yomichan_zip_entries, full_path))
            
            for future in concurrent.futures.as_completed(futures):
                try:
                    result = future.result()
                    if result:
                        kind = result[0]
                        if kind == "sqlite":
                            _, db_path, source_name = result
                            self._add_sqlite_shard(db_path, source_name)
                        else:
                            entries, source_name = result
                            self._add_entries(entries, source_name)
                except Exception as e:
                    logger.error(f"Error loading dictionary: {e}")

    def import_yomichan_zip(self, zip_path: str):
        """Imports a single Yomichan/Yomitan dictionary ZIP."""
        result = self._load_yomichan_zip_entries(zip_path)
        if result:
            if result[0] == "sqlite":
                self._add_sqlite_shard(result[1], result[2])
            else:
                self._add_entries(*result)

    def import_yomichan_folder(self, dir_path: str):
        """Imports a single Yomichan/Yomitan dictionary directory."""
        result = self._load_yomichan_folder_entries(dir_path)
        if result:
            if result[0] == "sqlite":
                self._add_sqlite_shard(result[1], result[2])
            else:
                self._add_entries(*result)

    def _is_cedict_zip(self, zip_path: str) -> bool:
        """Returns True if the ZIP is a CC-CEDICT file (contains a .u8 data file)."""
        try:
            with zipfile.ZipFile(zip_path, 'r') as zf:
                return any(name.endswith('.u8') for name in zf.namelist())
        except Exception:
            return False

    def _load_cedict_zip_entries(self, zip_path: str):
        cache_path = zip_path + ".cache.pkl"
        cached = self._load_entries_from_cache(zip_path, cache_path)
        if cached:
            return cached, os.path.basename(zip_path) + " (Cached)"

        result = self._parse_cedict_zip(zip_path)
        if result:
            self._save_to_cache(result, cache_path)
            return result, os.path.basename(zip_path)
        return None

    def _parse_cedict_zip(self, zip_path: str):
        """
        Parses a CC-CEDICT ZIP file and returns (entries_list, frequency_map).
        CC-CEDICT line format:  Traditional Simplified [pin1 yin1] /def1/def2/
        Both traditional and simplified forms are indexed in lookup_kan so that
        either script triggers a popup hit.
        """
        entries = []
        try:
            with zipfile.ZipFile(zip_path, 'r') as zf:
                u8_files = [n for n in zf.namelist() if n.endswith('.u8')]
                if not u8_files:
                    return None
                with zf.open(u8_files[0]) as f:
                    for raw_line in f:
                        line = raw_line.decode('utf-8', errors='replace').strip()
                        if not line or line.startswith('#'):
                            continue
                        bracket_start = line.find('[')
                        bracket_end = line.find(']')
                        if bracket_start < 0 or bracket_end < 0:
                            continue
                        heading = line[:bracket_start].strip().split()
                        if len(heading) < 2:
                            continue
                        traditional = heading[0]
                        simplified = heading[1]
                        pinyin = line[bracket_start + 1:bracket_end].strip()
                        defs_part = line[bracket_end + 1:].strip()
                        if not defs_part.startswith('/') or not defs_part.endswith('/'):
                            continue
                        definitions = [d.strip() for d in defs_part[1:-1].split('/') if d.strip()]
                        if not definitions:
                            continue

                        entry_id = int(hashlib.sha256(
                            f"{traditional}:{simplified}:{pinyin}".encode('utf-8')
                        ).hexdigest()[:8], 16)

                        # Index both traditional and simplified so either triggers a lookup
                        kebs = [traditional]
                        if simplified != traditional:
                            kebs.append(simplified)
                        rebs = [pinyin] if pinyin else []

                        entries.append({
                            'id': entry_id,
                            'kebs': kebs,
                            'rebs': rebs,
                            'senses': [{'glosses': definitions, 'pos': []}],
                            'raw_k_ele': [{'keb': k, 'pri': []} for k in kebs],
                            'raw_r_ele': [{'reb': r, 'restr': [], 'pri': []} for r in rebs],
                            'raw_sense': [{'misc': [], 'pos': [], 'gloss': definitions}],
                            'source': 'CC-CEDICT',
                        })
            logger.info(f"Parsed {len(entries)} entries from CC-CEDICT: {os.path.basename(zip_path)}")
            return entries, {}
        except Exception as e:
            logger.error(f"Failed to parse CC-CEDICT zip {zip_path}: {e}", exc_info=True)
            return None

    def _is_db_cache_fresh(self, source_path: str, db_path: str) -> bool:
        if not os.path.exists(db_path):
            return False
        try:
            return self._get_latest_mtime(source_path) <= os.path.getmtime(db_path)
        except OSError:
            return False

    def _write_yomichan_sqlite_cache(self, data: tuple, db_path: str) -> bool:
        """Persist parsed Yomichan dict data to an SQLite shard for low-RAM, instant startup."""
        tmp_path = db_path + ".tmp"
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
            new_entries, frequency_map, pitch_map, audio_map = self._normalize_dict_data(data)

            compact_entries = []
            lookup_kan = defaultdict(list)
            lookup_kana = defaultdict(list)
            for i, entry in enumerate(new_entries):
                if isinstance(entry, dict):
                    ce = CompactEntry(
                        entry['id'], entry['kebs'], entry['rebs'], entry['senses'],
                        entry.get('raw_k_ele', []), entry.get('raw_r_ele', []), entry.get('raw_sense', [])
                    )
                else:
                    ce = entry
                compact_entries.append(ce)
                for keb in ce.kebs:
                    lookup_kan[keb].append(i)
                for reb in ce.rebs:
                    lookup_kana[reb].append(i)

            logger.info(f"Building SQLite cache: {db_path}...")
            conn = sqlite3.connect(tmp_path)
            try:
                cursor = conn.cursor()
                cursor.execute("PRAGMA journal_mode = OFF")
                cursor.execute("PRAGMA synchronous = OFF")
                cursor.execute("CREATE TABLE entries (id INTEGER PRIMARY KEY, data BLOB)")
                cursor.execute("CREATE TABLE lookup_kan (text TEXT PRIMARY KEY, entry_ids BLOB)")
                cursor.execute("CREATE TABLE lookup_kana (text TEXT PRIMARY KEY, entry_ids BLOB)")
                cursor.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value BLOB)")

                cursor.execute("BEGIN TRANSACTION")
                cursor.executemany(
                    "INSERT INTO entries (id, data) VALUES (?, ?)",
                    ((i, pickle.dumps(ce, protocol=pickle.HIGHEST_PROTOCOL)) for i, ce in enumerate(compact_entries)),
                )
                cursor.executemany(
                    "INSERT INTO lookup_kan (text, entry_ids) VALUES (?, ?)",
                    ((text, pickle.dumps(ids, protocol=pickle.HIGHEST_PROTOCOL)) for text, ids in lookup_kan.items()),
                )
                cursor.executemany(
                    "INSERT INTO lookup_kana (text, entry_ids) VALUES (?, ?)",
                    ((text, pickle.dumps(ids, protocol=pickle.HIGHEST_PROTOCOL)) for text, ids in lookup_kana.items()),
                )
                meta_data = {
                    'frequency_map': frequency_map or {},
                    'pitch_map': pitch_map or {},
                    'audio_map': audio_map or {},
                    'entry_count': len(compact_entries),
                }
                for k, v in meta_data.items():
                    cursor.execute(
                        "INSERT INTO meta (key, value) VALUES (?, ?)",
                        (k, pickle.dumps(v, protocol=pickle.HIGHEST_PROTOCOL)),
                    )
                conn.commit()
            finally:
                conn.close()

            os.replace(tmp_path, db_path)
            return True
        except Exception as e:
            logger.warning(f"Failed to build SQLite cache {db_path}: {e}")
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass
            return False

    def _add_sqlite_shard(self, db_path: str, source_name: str):
        """Attach an SQLite user-dictionary shard to this Dictionary without loading all entries into RAM."""
        try:
            conn = sqlite3.connect(db_path, check_same_thread=False)
            _configure_readonly_sqlite(conn)
            self._connections.append(conn)
            lock = threading.RLock()

            self._ensure_multi_source_mode()
            sqlite_entries = SqliteEntryList(conn, lock=lock)
            offset = self.entries.add_shard(sqlite_entries)
            if len(sqlite_entries) > 0:
                self.lookup_kan.add_sqlite_shard(offset, SqliteLookupMap(conn, "lookup_kan", lock=lock))
                self.lookup_kana.add_sqlite_shard(offset, SqliteLookupMap(conn, "lookup_kana", lock=lock))

            cursor = conn.cursor()
            cursor.execute("SELECT key, value FROM meta")
            meta = {row[0]: pickle.loads(row[1]) for row in cursor.fetchall()}

            frequency_map = meta.get('frequency_map', {})
            pitch_map = meta.get('pitch_map', {})
            audio_map = meta.get('audio_map', {})

            if frequency_map:
                self.frequency_map.update(frequency_map)
            if pitch_map:
                self.pitch_map.update(pitch_map)
            if audio_map:
                for key, sources in audio_map.items():
                    self.audio_map.setdefault(key, []).extend(sources)

            logger.info(
                f"Imported {len(sqlite_entries)} entries, {len(frequency_map)} frequency items, "
                f"{len(pitch_map)} pitch items, and {len(audio_map)} audio items from {source_name}"
            )
        except Exception as e:
            logger.error(f"Failed to attach SQLite shard {db_path}: {e}", exc_info=True)

    def _load_yomichan_zip_entries(self, zip_path: str):
        db_cache_path = zip_path + ".cache.db"
        if self._is_db_cache_fresh(zip_path, db_cache_path):
            return ("sqlite", db_cache_path, os.path.basename(zip_path) + " (SQLite Cache)")

        pkl_cache_path = zip_path + ".cache.pkl"
        cached = self._load_entries_from_cache(zip_path, pkl_cache_path)
        if cached:
            if self._write_yomichan_sqlite_cache(cached, db_cache_path):
                return ("sqlite", db_cache_path, os.path.basename(zip_path) + " (Converted to SQLite)")
            return cached, os.path.basename(zip_path) + " (Cached)"

        result = parse_yomichan_zip(zip_path)
        if result and (result[0] or result[1]):
            if self._write_yomichan_sqlite_cache(result, db_cache_path):
                return ("sqlite", db_cache_path, os.path.basename(zip_path))
            self._save_to_cache(result, pkl_cache_path)
            return result, os.path.basename(zip_path)
        return None

    def _load_yomichan_folder_entries(self, dir_path: str):
        db_cache_path = os.path.join(dir_path, "dictionary.cache.db")
        if self._is_db_cache_fresh(dir_path, db_cache_path):
            return ("sqlite", db_cache_path, os.path.basename(dir_path) + " (SQLite Cache)")

        pkl_cache_path = os.path.join(dir_path, "dictionary.cache.pkl")
        cached = self._load_entries_from_cache(dir_path, pkl_cache_path)
        if cached:
            if self._write_yomichan_sqlite_cache(cached, db_cache_path):
                return ("sqlite", db_cache_path, os.path.basename(dir_path) + " (Converted to SQLite)")
            return cached, os.path.basename(dir_path) + " (Cached)"

        result = parse_yomichan_dir(dir_path)
        if result and (result[0] or result[1]):
            if self._write_yomichan_sqlite_cache(result, db_cache_path):
                return ("sqlite", db_cache_path, os.path.basename(dir_path))
            self._save_to_cache(result, pkl_cache_path)
            return result, os.path.basename(dir_path)
        return None

    def _get_latest_mtime(self, path: str) -> float:
        """Returns the newest modification time of path itself, or of any file within it if it's a directory."""
        if os.path.isfile(path):
            return os.path.getmtime(path)
        latest = os.path.getmtime(path)
        for root, _dirs, files in os.walk(path):
            for f in files:
                try:
                    latest = max(latest, os.path.getmtime(os.path.join(root, f)))
                except OSError:
                    continue
        return latest

    def _load_entries_from_cache(self, source_path: str, cache_path: str) -> tuple | None:
        """Attempts to load entries from cache. Returns entries if successful, else None."""
        if not os.path.exists(cache_path):
            return None
        
        try:
            # Check modification times (recurses into directories so edited term banks invalidate the cache)
            source_mtime = self._get_latest_mtime(source_path)
            cache_mtime = os.path.getmtime(cache_path)
            
            if source_mtime > cache_mtime:
                logger.info(f"Cache outdated for {source_path}")
                return None

            logger.info(f"Loading cache from {cache_path}")
            with open(cache_path, 'rb') as f:
                data = pickle.load(f)
            
            if isinstance(data, list):
                return data, {}
            
            return data
        except Exception as e:
            logger.warning(f"Failed to load cache {cache_path}: {e}")
            return None

    def _load_from_cache(self, source_path: str, cache_path: str) -> bool:
        # Deprecated, kept for compatibility if needed, but internal usage replaced
        entries = self._load_entries_from_cache(source_path, cache_path)
        if entries:
            self._add_entries(entries, os.path.basename(source_path) + " (Cached)")
            return True
        return False

    def _save_to_cache(self, data: tuple, cache_path: str):
        """Saves entries to cache."""
        try:
            logger.info(f"Saving cache to {cache_path}")
            with open(cache_path, 'wb') as f:
                pickle.dump(data, f)
        except Exception as e:
            logger.error(f"Failed to save cache {cache_path}: {e}")

    def _normalize_dict_data(self, data):
        """Normalizes (entries[, frequency_map[, pitch_map[, audio_map]]]) tuples/lists from any dict source/cache version."""
        if isinstance(data, list):
            return data, {}, {}, {}
        if len(data) >= 4:
            return data[0], data[1], data[2], data[3]
        if len(data) == 3:
            return data[0], data[1], data[2], {}
        return data[0], data[1], {}, {}

    def _add_entries(self, data: tuple, source_name: str):
        """Helper to add entries to the dictionary and update lookups."""
        new_entries, frequency_map, pitch_map, audio_map = self._normalize_dict_data(data)

        sqlite_mode = self._sqlite_mode

        # Convert dict entries to CompactEntry if needed
        compact_entries = []
        for entry in new_entries:
            if isinstance(entry, dict):
                compact_entries.append(CompactEntry(
                    entry['id'], entry['kebs'], entry['rebs'], entry['senses'],
                    entry.get('raw_k_ele', []), entry.get('raw_r_ele', []), entry.get('raw_sense', [])
                ))
            else:
                compact_entries.append(entry)

        if sqlite_mode:
            # Base dict / shards live in SQLite (read-only). Extra entries go into a list shard.
            start_index = self.entries.add_shard(compact_entries)
            self._extra_entries.extend(compact_entries)
            for i, entry in enumerate(compact_entries):
                real_index = start_index + i
                for keb in entry.kebs:
                    self._extra_lookup_kan[keb].append(real_index)
                for reb in entry.rebs:
                    self._extra_lookup_kana[reb].append(real_index)
        else:
            start_index = len(self.entries)
            self.entries.extend(compact_entries)
            for i, entry in enumerate(compact_entries):
                real_index = start_index + i
                for keb in entry.kebs:
                    self.lookup_kan[keb].append(real_index)
                for reb in entry.rebs:
                    self.lookup_kana[reb].append(real_index)

        if frequency_map:
            self.frequency_map.update(frequency_map)

        if pitch_map:
            self.pitch_map.update(pitch_map)

        if audio_map:
            for key, sources in audio_map.items():
                self.audio_map.setdefault(key, []).extend(sources)

        logger.info(f"Imported {len(new_entries)} entries, {len(frequency_map)} frequency items, {len(pitch_map)} pitch items, and {len(audio_map)} audio items from {source_name}")

    def save_dictionary(self, file_path: str):
        data_to_save = {'entries': self.entries, 'lookup_kan': self.lookup_kan, 'lookup_kana': self.lookup_kana, 'deconjugator_rules': self.deconjugator_rules, 'priority_map': self.priority_map, 'frequency_map': self.frequency_map}
        with open(file_path, 'wb') as f:
            pickle.dump(data_to_save, f, protocol=pickle.HIGHEST_PROTOCOL)

    def convert_to_sqlite(self, db_path: str):
        """Converts the currently loaded in-memory dictionary to an SQLite database."""
        if os.path.exists(db_path):
            try:
                os.remove(db_path)
            except OSError:
                logger.warning(f"Could not remove existing DB {db_path}, trying to overwrite.")
            
        logger.info(f"Converting dictionary to SQLite: {db_path}...")
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
        
        # Create tables
        cursor.execute("CREATE TABLE entries (id INTEGER PRIMARY KEY, data BLOB)")
        cursor.execute("CREATE TABLE lookup_kan (text TEXT PRIMARY KEY, entry_ids BLOB)")
        cursor.execute("CREATE TABLE lookup_kana (text TEXT PRIMARY KEY, entry_ids BLOB)")
        cursor.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value BLOB)")
        
        # Insert entries
        logger.info("Inserting entries...")
        cursor.execute("BEGIN TRANSACTION")
        for i, entry in enumerate(self.entries):
            cursor.execute("INSERT INTO entries (id, data) VALUES (?, ?)", (i, pickle.dumps(entry, protocol=pickle.HIGHEST_PROTOCOL)))
        
        # Insert lookups
        logger.info("Inserting lookups...")
        for text, ids in self.lookup_kan.items():
            cursor.execute("INSERT INTO lookup_kan (text, entry_ids) VALUES (?, ?)", (text, pickle.dumps(ids, protocol=pickle.HIGHEST_PROTOCOL)))
            
        for text, ids in self.lookup_kana.items():
            cursor.execute("INSERT INTO lookup_kana (text, entry_ids) VALUES (?, ?)", (text, pickle.dumps(ids, protocol=pickle.HIGHEST_PROTOCOL)))
            
        # Insert meta
        meta_data = {
            'deconjugator_rules': self.deconjugator_rules,
            'priority_map': self.priority_map,
            'frequency_map': self.frequency_map
        }
        for k, v in meta_data.items():
            cursor.execute("INSERT INTO meta (key, value) VALUES (?, ?)", (k, pickle.dumps(v, protocol=pickle.HIGHEST_PROTOCOL)))
            
        conn.commit()
        conn.close()
        logger.info("SQLite conversion complete.")

    def load_dictionary(self, file_path: str) -> bool:
        if self._is_loaded:
            return True
            
        # Check for SQLite DB first
        db_path = file_path.replace('.pkl', '.db')
        if os.path.exists(db_path):
            return self.load_dictionary_sqlite(db_path)
            
        logger.info("Loading dictionary from file...")
        start_time = time.perf_counter()
        try:
            with open(file_path, 'rb') as f:
                data = pickle.load(f)
            
            if config.enable_jmdict:
                self.entries = data['entries']
                # Convert to CompactEntry if loaded from old pickle
                if self.entries and isinstance(self.entries[0], dict):
                    logger.info("Converting dictionary entries to compact format...")
                    new_entries = []
                    for e in self.entries:
                        new_entries.append(CompactEntry(
                            e['id'], e['kebs'], e['rebs'], e['senses'],
                            e.get('raw_k_ele', []), e.get('raw_r_ele', []), e.get('raw_sense', [])
                        ))
                    self.entries = new_entries
                    logger.info("Conversion complete.")

                self.lookup_kan = data['lookup_kan']
                self.lookup_kana = data['lookup_kana']
                
                # Auto-convert to SQLite for next time
                try:
                    self.deconjugator_rules = data['deconjugator_rules']
                    self.priority_map = data['priority_map']
                    self.frequency_map = data.get('frequency_map', {})
                    self.convert_to_sqlite(db_path)
                    logger.info("Automatically converted dictionary to SQLite for future performance.")
                except Exception as e:
                    logger.error(f"Failed to auto-convert to SQLite: {e}")
                    
            else:
                logger.info("JMDict disabled in settings. Skipping JMDict entries.")
                self.entries = []
                self.lookup_kan = defaultdict(list)
                self.lookup_kana = defaultdict(list)

            self.deconjugator_rules = data['deconjugator_rules']
            self.priority_map = data['priority_map']
            self.frequency_map = data.get('frequency_map', {})
            self._is_loaded = True
            duration = time.perf_counter() - start_time
            logger.info(f"Dictionary loaded in {duration:.2f} seconds.")
            return True
        except FileNotFoundError:
            script_extension = "bat" if IS_WINDOWS else "sh"
            logger.error(
                f"ERROR: Dictionary file '{file_path}' not found. Add the file or try running the build.dictonary.{script_extension} script in the repo.")
            return False
        except Exception as e:
            logger.error(f"ERROR: Failed to load dictionary from {file_path}: {e}")
            return False

    def load_dictionary_sqlite(self, db_path: str) -> bool:
        logger.info(f"Loading dictionary from SQLite DB: {db_path}")
        start_time = time.perf_counter()
        try:
            # We need to keep the connection open
            self.conn = sqlite3.connect(db_path, check_same_thread=False)
            _configure_readonly_sqlite(self.conn)
            self._connections.append(self.conn)
            lock = threading.RLock()

            self.entries = MultiSourceEntryList()
            self.lookup_kan = MultiSourceLookupMap(extra=self._extra_lookup_kan)
            self.lookup_kana = MultiSourceLookupMap(extra=self._extra_lookup_kana)
            self._sqlite_mode = True

            if config.enable_jmdict:
                sqlite_entries = SqliteEntryList(self.conn, lock=lock)
                offset = self.entries.add_shard(sqlite_entries)
                self.lookup_kan.add_sqlite_shard(offset, SqliteLookupMap(self.conn, "lookup_kan", lock=lock))
                self.lookup_kana.add_sqlite_shard(offset, SqliteLookupMap(self.conn, "lookup_kana", lock=lock))
                
            # Load meta
            cursor = self.conn.cursor()
            cursor.execute("SELECT key, value FROM meta")
            meta = {row[0]: pickle.loads(row[1]) for row in cursor.fetchall()}
            
            self.deconjugator_rules = meta.get('deconjugator_rules', [])
            self.priority_map = meta.get('priority_map', {})
            self.frequency_map = meta.get('frequency_map', {})
            
            self._is_loaded = True
            duration = time.perf_counter() - start_time
            logger.info(f"SQLite Dictionary loaded in {duration:.2f} seconds.")
            return True
        except Exception as e:
            logger.error(f"Failed to load SQLite dictionary: {e}")
            return False
