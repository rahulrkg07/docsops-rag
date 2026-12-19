"""Turn uploaded bytes into plain text (markdown structure preserved where possible)."""

import io
import re
from html.parser import HTMLParser


class UnsupportedFileType(ValueError):
    pass


class _HTMLToText(HTMLParser):
    """Keeps headings as markdown `#` lines so the chunker can still see document structure."""

    _HEADINGS = {"h1": 1, "h2": 2, "h3": 3, "h4": 4}
    _SKIP = {"script", "style", "nav", "footer"}
    _BLOCK = {"p", "div", "li", "br", "tr", "pre", "section", "article"}

    def __init__(self) -> None:
        super().__init__()
        self.parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag, attrs):
        if tag in self._SKIP:
            self._skip_depth += 1
        elif tag in self._HEADINGS:
            self.parts.append("\n\n" + "#" * self._HEADINGS[tag] + " ")
        elif tag in self._BLOCK:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in self._SKIP and self._skip_depth:
            self._skip_depth -= 1
        elif tag in self._HEADINGS or tag in self._BLOCK:
            self.parts.append("\n")

    def handle_data(self, data):
        if not self._skip_depth:
            self.parts.append(data)


def parse_bytes(filename: str, data: bytes) -> str:
    name = filename.lower()
    if name.endswith((".md", ".markdown", ".txt", ".rst", ".log")):
        text = data.decode("utf-8", errors="replace")
    elif name.endswith((".html", ".htm")):
        p = _HTMLToText()
        p.feed(data.decode("utf-8", errors="replace"))
        text = "".join(p.parts)
    elif name.endswith(".pdf"):
        from pypdf import PdfReader

        reader = PdfReader(io.BytesIO(data))
        text = "\n\n".join(page.extract_text() or "" for page in reader.pages)
    else:
        raise UnsupportedFileType(f"Unsupported file type: {filename}")
    return normalize_text(text)


def normalize_text(text: str) -> str:
    text = text.replace("\r\n", "\n").replace("\x00", "")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def guess_title(filename: str, text: str) -> str:
    m = re.search(r"^#\s+(.+)$", text, flags=re.MULTILINE)
    if m:
        return m.group(1).strip()[:200]
    return filename.rsplit("/", 1)[-1][:200]
