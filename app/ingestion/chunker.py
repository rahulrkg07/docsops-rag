"""Structure-aware chunking.

Why not fixed-size windows? Engineering docs are hierarchical (Runbook > Mitigation > Step 3).
Splitting on headings first keeps each chunk on one topic, and carrying the heading path into
the chunk ("contextual chunk header") lets both BM25 and the embedder see *where* a paragraph
lives, which noticeably improves recall for short paragraphs like "Restart the service."
"""

import hashlib
import re
from dataclasses import dataclass

_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*\S)\s*$")
_TOKEN_RE = re.compile(r"\w+|[^\w\s]")


def count_tokens(text: str) -> int:
    """Cheap, tokenizer-free approximation (words + punctuation). Good enough for budgeting."""
    return len(_TOKEN_RE.findall(text))


@dataclass(frozen=True)
class Chunk:
    ordinal: int
    heading_path: str
    content: str
    token_count: int

    @property
    def content_hash(self) -> str:
        return hashlib.sha256(f"{self.heading_path}\n{self.content}".encode()).hexdigest()

    @property
    def embedding_text(self) -> str:
        return f"{self.heading_path}\n\n{self.content}" if self.heading_path else self.content


def _sections(text: str) -> list[tuple[str, str]]:
    """Split markdown into (heading_path, body) sections, tracking the heading stack."""
    stack: list[tuple[int, str]] = []
    sections: list[tuple[str, str]] = []
    buf: list[str] = []
    in_code = False

    def flush():
        body = "\n".join(buf).strip()
        if body:
            sections.append((" > ".join(h for _, h in stack), body))
        buf.clear()

    for line in text.split("\n"):
        if line.strip().startswith("```"):
            in_code = not in_code
        m = None if in_code else _HEADING_RE.match(line)
        if m:
            flush()
            level, title = len(m.group(1)), m.group(2)
            while stack and stack[-1][0] >= level:
                stack.pop()
            stack.append((level, title))
        else:
            buf.append(line)
    flush()
    return sections


def _paragraphs(body: str) -> list[str]:
    """Paragraphs, but never split inside a fenced code block."""
    paras, buf, in_code = [], [], False
    for line in body.split("\n"):
        if line.strip().startswith("```"):
            in_code = not in_code
        if not line.strip() and not in_code:
            if buf:
                paras.append("\n".join(buf))
                buf = []
        else:
            buf.append(line)
    if buf:
        paras.append("\n".join(buf))
    return paras


def _split_long(para: str, max_tokens: int) -> list[str]:
    """Last resort for a single paragraph over budget: split on sentences, then hard-wrap."""
    if count_tokens(para) <= max_tokens:
        return [para]
    sentences = re.split(r"(?<=[.!?])\s+", para)
    out, cur = [], ""
    for s in sentences:
        cand = f"{cur} {s}".strip()
        if count_tokens(cand) <= max_tokens:
            cur = cand
            continue
        if cur:
            out.append(cur)
        if count_tokens(s) <= max_tokens:
            cur = s
        else:  # one enormous "sentence" (minified log line, table row...)
            words = s.split()
            step = max(1, int(max_tokens * 0.7))
            out.extend(" ".join(words[i : i + step]) for i in range(0, len(words), step))
            cur = ""
    if cur:
        out.append(cur)
    return out


def chunk_text(text: str, max_tokens: int = 300, overlap_tokens: int = 50) -> list[Chunk]:
    chunks: list[Chunk] = []
    for heading_path, body in _sections(text):
        pieces: list[str] = []
        for p in _paragraphs(body):
            pieces.extend(_split_long(p, max_tokens))

        window: list[str] = []
        window_tokens = 0
        for piece in pieces:
            t = count_tokens(piece)
            if window and window_tokens + t > max_tokens:
                chunks.append(_make(len(chunks), heading_path, window))
                # Carry trailing paragraphs forward as overlap so answers spanning a
                # boundary are still retrievable from one chunk.
                carry, carry_tokens = [], 0
                for prev in reversed(window):
                    pt = count_tokens(prev)
                    if carry_tokens + pt > overlap_tokens:
                        break
                    carry.insert(0, prev)
                    carry_tokens += pt
                if carry_tokens + t > max_tokens:  # overlap must never break the budget
                    carry, carry_tokens = [], 0
                window, window_tokens = carry, carry_tokens
            window.append(piece)
            window_tokens += t
        if window:
            chunks.append(_make(len(chunks), heading_path, window))
    return chunks


def _make(ordinal: int, heading_path: str, parts: list[str]) -> Chunk:
    content = "\n\n".join(parts)
    return Chunk(ordinal, heading_path, content, count_tokens(content))
