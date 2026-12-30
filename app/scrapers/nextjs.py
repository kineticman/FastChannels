"""Reading the data a Next.js page carries in its script tags."""
from __future__ import annotations

import json

_PUSH = 'self.__next_f.push([1,'


def flight_data(html: str) -> str:
    """The page's flight payload: every self.__next_f.push([1,"..."]) string,
    unescaped and joined. Pushes that don't hold a valid string are skipped.

    The JSON decoder reads each string in place. Don't match them with a regex
    like "((?:[^"\\\\]|\\\\.)*)": Python's re keeps state for every character the
    group matches, which took 2 GB on Red Bull TV's 16 MB page (#137).
    """
    decoder = json.JSONDecoder()
    chunks = []
    at = html.find(_PUSH + '"')
    while at >= 0:
        at += len(_PUSH)
        try:
            chunk, at = decoder.raw_decode(html, at)
            chunks.append(chunk)
        except ValueError:
            pass
        at = html.find(_PUSH + '"', at)
    return ''.join(chunks)
