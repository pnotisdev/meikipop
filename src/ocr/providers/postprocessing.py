# src/ocr/providers/postprocessing.py
import logging
import re
from typing import Dict, List, Optional, Tuple

from src.ocr.interface import Paragraph, Word, BoundingBox

logger = logging.getLogger(__name__)

FURIGANA_VERTICAL_WIDTH_THRESHOLD = 0.72
FURIGANA_HORIZONTAL_HEIGHT_THRESHOLD = 0.72
KANA_ONLY_REGEX = re.compile(r'^[\u3040-\u309F\u30A0-\u30FF\u30FC\u30FB\u309D\u309E\u30FD\u30FE\s]+$')


def distribute_chars_to_words(text: str, bx0: float, by0: float, bx1: float, by1: float,
                              img_w: int, img_h: int, is_vertical: bool) -> List[Word]:
    """Splits a recognized line string into evenly spaced character Words inside a pixel box."""
    n = max(1, len(text))
    bw = max(1e-6, (bx1 - bx0) / img_w)
    bh = max(1e-6, (by1 - by0) / img_h)
    cx = (bx0 + bx1) / 2.0 / img_w
    cy = (by0 + by1) / 2.0 / img_h
    words: List[Word] = []
    if is_vertical:
        step = bh / n
        top = by0 / img_h
        for i, ch in enumerate(text):
            words.append(Word(
                text=ch,
                separator="",
                box=BoundingBox(center_x=cx, center_y=top + (i + 0.5) * step, width=bw, height=step),
            ))
    else:
        step = bw / n
        left = bx0 / img_w
        for i, ch in enumerate(text):
            words.append(Word(
                text=ch,
                separator="",
                box=BoundingBox(center_x=left + (i + 0.5) * step, center_y=cy, width=step, height=bh),
            ))
    return words


def _merge_bounding_boxes(boxes: List[BoundingBox]) -> BoundingBox:
    """Creates a single BoundingBox that encompasses all provided boxes."""
    if not boxes:
        return BoundingBox(0, 0, 0, 0)

    min_x = min(b.center_x - b.width / 2 for b in boxes)
    max_x = max(b.center_x + b.width / 2 for b in boxes)
    min_y = min(b.center_y - b.height / 2 for b in boxes)
    max_y = max(b.center_y + b.height / 2 for b in boxes)

    width = max_x - min_x
    height = max_y - min_y
    center_x = min_x + width / 2
    center_y = min_y + height / 2

    return BoundingBox(center_x, center_y, width, height)


def _are_lines_adjacent(line1: Paragraph, line2: Paragraph) -> bool:
    """
    Determines if two lines are close enough to be considered part of the same paragraph.
    This uses heuristics to be tolerant of small OCR inaccuracies.
    """
    b1, b2 = line1.box, line2.box
    is_vertical = line1.is_vertical

    if is_vertical:
        # For vertical text (read R->L), lines should have significant y-overlap
        # and be close on the x-axis.
        y_overlap = max(0,
                        min(b1.center_y + b1.height / 2, b2.center_y + b2.height / 2) - max(b1.center_y - b1.height / 2,
                                                                                            b2.center_y - b2.height / 2))
        has_enough_overlap = y_overlap > (min(b1.height, b2.height) * 0.5)

        # Check horizontal distance between line centers. Allow up to 1.9x the width of a line for spacing.
        horizontal_distance_ok = abs(b1.center_x - b2.center_x) < 1.9 * max(b1.width, b2.width)
        return has_enough_overlap and horizontal_distance_ok
    else:
        # For horizontal text (read T->B), lines should have significant x-overlap
        # and be close on the y-axis.
        x_overlap = max(0, min(b1.center_x + b1.width / 2, b2.center_x + b2.width / 2) - max(b1.center_x - b1.width / 2,
                                                                                             b2.center_x - b2.width / 2))
        has_enough_overlap = x_overlap > (min(b1.width, b2.width) * 0.5)

        # Check vertical distance. Allow up to 1.9x the height for line spacing.
        vertical_distance_ok = abs(b1.center_y - b2.center_y) < 1.9 * max(b1.height, b2.height)
        return has_enough_overlap and vertical_distance_ok


def _merge_lines_into_paragraph(
    lines: List[Paragraph],
    furigana_by_host: Optional[Dict[int, List[Paragraph]]] = None,
) -> Paragraph:
    """Merges a list of single-line Paragraphs into one cohesive Paragraph."""
    if not lines:
        return None

    is_vertical = lines[0].is_vertical

    if is_vertical:
        # Vertical text is read right-to-left
        lines.sort(key=lambda p: p.box.center_x, reverse=True)
    else:
        # Horizontal text is read top-to-bottom
        lines.sort(key=lambda p: p.box.center_y)

    all_words: List[Word] = []
    full_text_parts: List[str] = []
    all_boxes: List[BoundingBox] = []
    furigana_hints: List[Tuple[BoundingBox, str]] = []

    for line in lines:
        all_words.extend(line.words)
        full_text_parts.append(line.full_text)
        all_boxes.append(line.box)
        if furigana_by_host:
            for furi in furigana_by_host.get(id(line), ()):
                furi_text = furi.full_text.strip()
                if furi_text:
                    furigana_hints.append((furi.box, furi_text))
        if line.furigana_hints:
            furigana_hints.extend(line.furigana_hints)

    full_text = "".join(full_text_parts)
    merged_box = _merge_bounding_boxes(all_boxes)

    return Paragraph(
        full_text=full_text,
        words=all_words,
        box=merged_box,
        is_vertical=is_vertical,
        furigana_hints=tuple(furigana_hints),
    )


def _is_furigana_of(cand: Paragraph, host: Paragraph) -> bool:
    """Returns True if `cand` is a small furigana annotation adjacent to `host`."""
    if cand is host or cand.is_vertical != host.is_vertical:
        return False

    cb, hb = cand.box, host.box
    if cand.is_vertical:
        if cb.width >= hb.width * FURIGANA_VERTICAL_WIDTH_THRESHOLD:
            return False
        if cb.height > hb.height * 1.15:
            return False
        y_overlap = max(
            0.0,
            min(cb.center_y + cb.height / 2, hb.center_y + hb.height / 2)
            - max(cb.center_y - cb.height / 2, hb.center_y - hb.height / 2),
        )
        if y_overlap < min(cb.height, hb.height) * 0.3:
            return False
        right_gap = (cb.center_x - cb.width / 2) - (hb.center_x + hb.width / 2)
        left_gap = (hb.center_x - hb.width / 2) - (cb.center_x + cb.width / 2)
        return (
            (-0.25 * hb.width <= right_gap <= 0.85 * hb.width)
            or (-0.25 * hb.width <= left_gap <= 0.85 * hb.width)
        )
    else:
        if cb.height >= hb.height * FURIGANA_HORIZONTAL_HEIGHT_THRESHOLD:
            return False
        if cb.width > hb.width * 1.15:
            return False
        x_overlap = max(
            0.0,
            min(cb.center_x + cb.width / 2, hb.center_x + hb.width / 2)
            - max(cb.center_x - cb.width / 2, hb.center_x - hb.width / 2),
        )
        if x_overlap < min(cb.width, hb.width) * 0.3:
            return False
        above_gap = (hb.center_y - hb.height / 2) - (cb.center_y + cb.height / 2)
        below_gap = (cb.center_y - cb.height / 2) - (hb.center_y + hb.height / 2)
        return (
            (-0.25 * hb.height <= above_gap <= 0.85 * hb.height)
            or (-0.25 * hb.height <= below_gap <= 0.85 * hb.height)
        )


def _classify_lines_with_furigana(
        lines: List[Paragraph]
) -> Tuple[List[Paragraph], List[Paragraph], Dict[int, List[Paragraph]]]:
    """Separates main lines from furigana and pairs each furigana line with its closest host line."""
    main_lines: List[Paragraph] = []
    furigana_lines: List[Paragraph] = []
    furigana_by_host: Dict[int, List[Paragraph]] = {}

    for line in lines:
        text = line.full_text.strip()
        hosts = [other for other in lines if _is_furigana_of(line, other)] if (text and KANA_ONLY_REGEX.match(text)) else []
        if hosts:
            furigana_lines.append(line)
            closest_host = min(
                hosts,
                key=lambda h: (h.box.center_x - line.box.center_x) ** 2 + (h.box.center_y - line.box.center_y) ** 2,
            )
            furigana_by_host.setdefault(id(closest_host), []).append(line)
        else:
            main_lines.append(line)

    return main_lines, furigana_lines, furigana_by_host


def _classify_lines_by_size(
        lines: List[Paragraph]
) -> Tuple[List[Paragraph], List[Paragraph]]:
    """
    Separates lines into main text and furigana using local kana-aware neighbor checks.

    A line is classified as furigana only when its text is kana-only and it sits
    adjacent to a noticeably larger line of the same orientation. This avoids
    skewing when a screen has large titles or many furigana lines.

    Returns:
        A tuple containing two lists: (main_lines, furigana_lines).
    """
    main_lines, furigana_lines, _ = _classify_lines_with_furigana(lines)
    return main_lines, furigana_lines


def group_lines_into_paragraphs(lines: List[Paragraph]) -> List[Paragraph]:
    """
    Takes a flat list of single-line Paragraphs and groups them into
    multi-line Paragraphs based on proximity and orientation.

    This version includes a preprocessing step to identify and separate
    furigana, which is then excluded from the main paragraph grouping logic,
    while attaching adjacent furigana hints onto host paragraphs for lookup disambiguation.
    """
    if not lines:
        return []

    # Classify lines into main text and furigana
    main_lines, furigana_lines, furigana_by_host = _classify_lines_with_furigana(lines)
    logger.debug(f"Identified and separated {len(furigana_lines)} furigana lines.")

    # Separate main lines by orientation for processing
    vertical_lines = [p for p in main_lines if p.is_vertical]
    horizontal_lines = [p for p in main_lines if not p.is_vertical]

    processed_paragraphs = []

    for line_set in [vertical_lines, horizontal_lines]:
        while line_set:
            current_group = [line_set.pop(0)]
            i = 0
            while i < len(line_set):
                line_to_check = line_set[i]
                is_adjacent_to_group = any(
                    _are_lines_adjacent(grouped_line, line_to_check) for grouped_line in current_group)

                if is_adjacent_to_group:
                    current_group.append(line_set.pop(i))
                    # Restart check from the beginning since the group has grown
                    i = 0
                else:
                    i += 1

            merged_para = _merge_lines_into_paragraph(current_group, furigana_by_host=furigana_by_host)
            if merged_para:
                processed_paragraphs.append(merged_para)

    # Add the isolated furigana lines back as their own separate paragraphs
    final_paragraphs = processed_paragraphs + furigana_lines

    logger.debug(f"Regrouped {len(lines)} raw OCR lines into {len(final_paragraphs)} paragraphs.")
    return final_paragraphs
