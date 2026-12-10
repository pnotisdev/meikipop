# deconjugator.py
from collections import defaultdict
from dataclasses import dataclass, field
from functools import lru_cache
from typing import FrozenSet, Set

@dataclass(frozen=True)
class Form:
    text: str
    process: tuple = field(default_factory=tuple)
    tags: tuple = field(default_factory=tuple)

    def __repr__(self):
        return f"Form(text='{self.text}', process={self.process}, tags={self.tags})"


_STARTER_RULE_TYPES = frozenset(('stdrule', 'rewriterule', 'onlyfinalrule', 'contextrule'))


class Deconjugator:
    def __init__(self, rules: list[dict]):
        self.rules = [r for r in rules if isinstance(r, dict)]
        # Pre-compiled buckets:
        #   subrule = (is_rewrite, con_end, con_len, dec_end, dec_tag, detail)
        self._starter_by_char: dict[str, list[tuple]] = defaultdict(list)
        self._starter_empty: list[tuple] = []
        self._chained_by_tag_char: dict[tuple, list[tuple]] = defaultdict(list)
        self._chained_by_tag_empty: dict[object, list[tuple]] = defaultdict(list)
        self._compile_rules()

    def _compile_rules(self) -> None:
        for rule in self.rules:
            rule_type = rule.get('type')
            if not rule_type or rule_type == 'substitution':
                continue
            if 'dec_end' not in rule or 'con_end' not in rule:
                continue

            dec_ends = rule['dec_end'] if isinstance(rule['dec_end'], list) else [rule['dec_end']]
            con_ends = rule['con_end'] if isinstance(rule['con_end'], list) else [rule['con_end']]

            con_tags_raw = rule.get('con_tag')
            dec_tags_raw = rule.get('dec_tag')
            con_tags = [con_tags_raw] if con_tags_raw and not isinstance(con_tags_raw, list) else con_tags_raw
            dec_tags = [dec_tags_raw] if dec_tags_raw and not isinstance(dec_tags_raw, list) else dec_tags_raw

            max_len = 1
            list_source = next((lst for lst in (dec_ends, con_ends, dec_tags, con_tags) if isinstance(lst, list)), None)
            if list_source:
                max_len = len(list_source)

            is_rewrite = (rule_type == 'rewriterule')
            is_starter = (rule_type in _STARTER_RULE_TYPES)
            is_chained = (rule_type != 'onlyfinalrule')
            detail = rule.get('detail', '')

            for i in range(max_len):
                con_end = con_ends[i % len(con_ends)] if con_ends else ""
                con_tag = con_tags[i % len(con_tags)] if con_tags else None
                dec_end = dec_ends[i % len(dec_ends)] if dec_ends else ""
                dec_tag = dec_tags[i % len(dec_tags)] if dec_tags else None

                compiled = (is_rewrite, con_end, len(con_end), dec_end, dec_tag, detail)

                if is_starter:
                    if con_end:
                        self._starter_by_char[con_end[-1]].append(compiled)
                    else:
                        self._starter_empty.append(compiled)

                if is_chained:
                    if con_end:
                        self._chained_by_tag_char[(con_tag, con_end[-1])].append(compiled)
                    else:
                        self._chained_by_tag_empty[con_tag].append(compiled)

    @lru_cache(maxsize=2048)
    def deconjugate(self, text: str) -> FrozenSet[Form]:
        clean_text = text.strip()
        if not clean_text:
            return frozenset()

        processed: Set[Form] = set()
        novel: Set[Form] = {Form(text=clean_text)}

        iteration = 0
        while novel:
            iteration += 1
            if iteration > 15:
                break

            new_novel: Set[Form] = set()
            for form in novel:
                ftext = form.text
                last_char = ftext[-1] if ftext else ""
                ftags = form.tags

                if not ftags:
                    candidates = (
                        self._starter_by_char.get(last_char, ()),
                        self._starter_empty,
                    )
                    base_tags = None
                else:
                    top_tag = ftags[-1]
                    candidates = (
                        self._chained_by_tag_char.get((top_tag, last_char), ()),
                        self._chained_by_tag_empty.get(top_tag, ()),
                    )
                    base_tags = ftags[:-1]

                for bucket in candidates:
                    for is_rewrite, con_end, con_len, dec_end, dec_tag, detail in bucket:
                        if con_len and not ftext.endswith(con_end):
                            continue
                        if is_rewrite and ftext != con_end:
                            continue

                        new_text = ftext[:-con_len] + dec_end if con_len else ftext + dec_end
                        new_process = form.process + (detail,)
                        if base_tags is not None:
                            new_tags = base_tags + (dec_tag,) if dec_tag is not None else base_tags
                        else:
                            new_tags = (dec_tag,) if dec_tag is not None else ()

                        f = Form(text=new_text, process=new_process, tags=new_tags)
                        if f not in processed and f not in novel and f not in new_novel:
                            new_novel.add(f)

            processed.update(novel)
            novel = new_novel

        processed.add(Form(text=clean_text))
        return frozenset(processed)