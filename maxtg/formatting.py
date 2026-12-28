"""Safe Markdown formatter for MAX messages.

Unlike the default pymax formatter, this implementation:
1. NEVER strips or formats underscores, asterisks, or other markers inside URLs (https://, http://, ftp://).
   This preserves invite links, user profile links (e.g. max.ru/u/... with base64 underscores), query params, etc.
2. Respects CommonMark intra-word underscore rules: underscores inside identifiers (e.g. user_name, chat_id)
   are never treated as italics delimiters and are preserved verbatim.
3. Correctly measures UTF-16 code units (surrogate pairs for emojis/BMP_MAX) for MAX entity offsets and lengths.
4. Supports all standard MAX elements:
   - ```code``` -> CODE
   - `code` -> MONOSPACED
   - **bold** -> STRONG
   - __underline__ -> UNDERLINE
   - ~~strike~~ -> STRIKETHROUGH
   - *italic* or _italic_ -> EMPHASIZED
   - [label](url) -> LINK
   - # Header -> HEADING
   - > Quote -> QUOTE
"""

from __future__ import annotations

import re
from typing import Any

from pymax.types.domain.element import Element, ElementAttributes


BMP_MAX = 0xFFFF


def code_units_len(text: str) -> int:
    """Number of UTF-16 code units in text (surrogate pairs count as 2)."""
    return len(text.encode("utf-16-le")) // 2


def is_word_char(ch: str | None) -> bool:
    """Check if character is alphanumeric or underscore (part of a word/identifier)."""
    if not ch:
        return False
    return ch.isalnum() or ch == "_"


def extract_url(text: str, start: int) -> tuple[str, int] | None:
    """Extract a bare URL starting at text[start], trimming trailing punctuation.
    Returns (url, end_index) or None."""
    if not (text.startswith("http://", start) or text.startswith("https://", start) or text.startswith("ftp://", start)):
        return None

    end = start
    while end < len(text) and text[end] not in " \t\r\n<>\"'":
        end += 1

    # Trim trailing punctuation that usually belongs to the surrounding sentence
    while end > start and text[end - 1] in ".,;:!?":
        end -= 1

    # Balance parentheses: if URL ends with ')' but doesn't have matching '(', trim it
    while end > start and text[end - 1] == ")" and text[start:end].count("(") < text[start:end].count(")"):
        end -= 1

    url = text[start:end]
    if len(url) <= 8:  # e.g. just "http://"
        return None

    return url, end


class Formatter:
    BMP_MAX = BMP_MAX

    MARKERS = {
        "```": "CODE",
        "**": "STRONG",
        "__": "UNDERLINE",
        "~~": "STRIKETHROUGH",
        "`": "MONOSPACED",
        "_": "EMPHASIZED",
        "*": "EMPHASIZED",
    }

    MARKER_ORDER = ["```", "**", "__", "~~", "`", "_", "*"]

    @staticmethod
    def _code_units_len(text: str) -> int:
        return code_units_len(text)

    @staticmethod
    def _parse_link(text: str, i: int, clean_pos: int) -> tuple[str, str, int] | None:
        if not text.startswith("[", i):
            return None

        label_end = text.find("]", i + 1)
        if label_end == -1:
            return None

        if label_end + 1 >= len(text) or text[label_end + 1] != "(":
            return None

        url_start = label_end + 2
        url_end = text.find(")", url_start)
        if url_end == -1:
            return None

        label = text[i + 1 : label_end]
        url = text[url_start:url_end]

        if not label or not url:
            return None

        return label, url, url_end + 1

    @classmethod
    def format_markdown(cls, text: str) -> tuple[str, list[Element]]:
        if not text:
            return "", []

        clean_text = ""
        entities: list[Element] = []

        i = 0
        clean_pos = 0
        active: dict[str, int] = {}
        line_start = True
        line_block: tuple[str, int] | None = None

        while i < len(text):
            # 1. BARE URL: Never format anything inside URLs (preserve _, *, etc.)
            url_match = extract_url(text, i)
            if url_match is not None:
                url_str, next_i = url_match
                clean_text += url_str
                clean_pos += code_units_len(url_str)
                i = next_i
                line_start = False
                continue

            # 2. LINK: [label](url)
            parsed_link = cls._parse_link(text, i, clean_pos)
            if parsed_link is not None:
                label, url, next_i = parsed_link
                start = clean_pos
                utf16_label_len = code_units_len(label)
                clean_text += label
                clean_pos += utf16_label_len
                entities.append(
                    Element(
                        type="LINK",
                        from_=start,
                        length=utf16_label_len,
                        attributes=ElementAttributes(url=url),
                    )
                )
                i = next_i
                line_start = False
                continue

            # 3. HEADING: # Title (supports inline **bold**, __underline__, etc. inside the heading)
            if line_start and text[i] == "#":
                start_i = i
                while i < len(text) and text[i] == "#":
                    i += 1
                if i < len(text) and text[i] == " ":
                    i += 1
                    line_block = ("HEADING", clean_pos)
                    line_start = False
                    continue
                i = start_i

            # 4. QUOTE: > text (supports inline **bold**, __underline__, etc. inside the quote)
            if line_start and text[i] == ">":
                i += 1
                if i < len(text) and text[i] == " ":
                    i += 1
                line_block = ("QUOTE", clean_pos)
                line_start = False
                continue

            # 5. INLINE & BLOCK MARKERS: ```, **, __, ~~, `, _, *
            handled = False
            for marker in cls.MARKER_ORDER:
                if not text.startswith(marker, i):
                    continue

                marker_len = len(marker)
                left_char = text[i - 1] if i > 0 else None
                right_char = text[i + marker_len] if i + marker_len < len(text) else None

                # Special rule for underscore markers (_ and __):
                # Must not open or close inside words (intra-word delimiter rules)
                if marker in ("_", "__"):
                    if marker not in active:
                        # Cannot OPEN if left char is a word character or right char is whitespace/empty
                        if is_word_char(left_char) or not right_char or right_char.isspace():
                            continue
                    else:
                        # Cannot CLOSE if left char is whitespace or right char is a word character
                        if (not left_char or left_char.isspace()) or is_word_char(right_char):
                            continue

                if marker not in active:
                    # OPENING MARKER
                    if marker == "```":
                        closing_index = text.find(marker, i + marker_len)
                        if closing_index == -1 or closing_index == i + marker_len:
                            clean_text += marker
                            clean_pos += marker_len
                            i += marker_len
                            handled = True
                            break

                        active[marker] = clean_pos
                        i += marker_len
                        line_end = text.find("\n", i)
                        if line_end != -1 and line_end < closing_index:
                            i = line_end + 1
                        handled = True
                        break

                    # Look ahead for a closing marker on the same line
                    end_of_line = text.find("\n", i + marker_len)
                    closing_index = text.find(
                        marker,
                        i + marker_len,
                        None if end_of_line == -1 else end_of_line,
                    )
                    if closing_index == -1 or closing_index == i + marker_len:
                        clean_text += marker
                        clean_pos += marker_len
                        i += marker_len
                        handled = True
                        break

                    # For _ and __, verify the closing delimiter is valid (not followed by word char)
                    if marker in ("_", "__"):
                        close_left = text[closing_index - 1] if closing_index > 0 else None
                        close_right = text[closing_index + marker_len] if closing_index + marker_len < len(text) else None
                        if (not close_left or close_left.isspace()) or is_word_char(close_right):
                            # Closing delimiter would be invalid; treat as plain text
                            clean_text += marker
                            clean_pos += marker_len
                            i += marker_len
                            handled = True
                            break

                    active[marker] = clean_pos
                    i += marker_len
                    handled = True
                    break

                # CLOSING MARKER
                start = active[marker]
                length = clean_pos - start
                if length > 0:
                    entities.append(
                        Element(
                            type=cls.MARKERS[marker],
                            from_=start,
                            length=length,
                        )
                    )
                del active[marker]
                i += marker_len
                handled = True
                break

            if handled:
                line_start = False
                continue

            # Plain character
            ch = text[i]
            if ch == "\n" and line_block is not None:
                b_type, b_start = line_block
                b_len = clean_pos - b_start
                if b_len > 0:
                    entities.append(Element(type=b_type, from_=b_start, length=b_len))
                line_block = None
            clean_text += ch
            line_start = ch == "\n"
            i += 1
            clean_pos += 2 if ord(ch) > BMP_MAX else 1

        if line_block is not None:
            b_type, b_start = line_block
            b_len = clean_pos - b_start
            if b_len > 0:
                entities.append(Element(type=b_type, from_=b_start, length=b_len))

        # Any unclosed markers: their content is already in clean_text
        return clean_text, entities
