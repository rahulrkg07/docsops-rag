from app.ingestion.chunker import chunk_text, count_tokens
from app.ingestion.parsers import guess_title, parse_bytes

DOC = """# Runbook

Intro paragraph.

## Diagnosis

Check the pool.

### Deep dive

Look at metrics.

## Mitigation

Scale out.
"""


def test_heading_paths_follow_hierarchy():
    chunks = chunk_text(DOC, max_tokens=200)
    paths = [c.heading_path for c in chunks]
    assert paths == [
        "Runbook",
        "Runbook > Diagnosis",
        "Runbook > Diagnosis > Deep dive",
        "Runbook > Mitigation",  # popping back up the stack works
    ]


def test_chunks_respect_token_budget_and_overlap():
    paras = "\n\n".join(f"Paragraph number {i} talks about topic {i} in detail." for i in range(60))
    chunks = chunk_text(f"# Big\n\n{paras}", max_tokens=60, overlap_tokens=15)
    assert len(chunks) > 5
    assert all(c.token_count <= 60 for c in chunks)
    # consecutive chunks share trailing/leading paragraphs (overlap)
    first_last_para = chunks[0].content.split("\n\n")[-1]
    assert chunks[1].content.startswith(first_last_para)


def test_code_blocks_are_not_split_and_hash_comments_are_not_headings():
    doc = "# Ops\n\n```bash\n# not a heading\nkubectl get pods\n\nkubectl logs x\n```\n"
    chunks = chunk_text(doc, max_tokens=200)
    assert len(chunks) == 1
    assert chunks[0].heading_path == "Ops"
    assert "# not a heading" in chunks[0].content and "kubectl logs x" in chunks[0].content


def test_giant_paragraph_is_hard_split():
    chunks = chunk_text("word " * 1000, max_tokens=100)
    assert all(c.token_count <= 100 for c in chunks)
    assert sum(c.token_count for c in chunks) >= 1000


def test_content_hash_is_stable_and_sensitive():
    a = chunk_text(DOC)
    b = chunk_text(DOC)
    c = chunk_text(DOC.replace("Scale out.", "Scale up."))
    assert [x.content_hash for x in a] == [x.content_hash for x in b]
    assert a[-1].content_hash != c[-1].content_hash
    assert a[0].content_hash == c[0].content_hash  # unrelated sections unchanged


def test_embedding_text_includes_heading_context():
    c = chunk_text(DOC)[-1]
    assert c.embedding_text.startswith("Runbook > Mitigation")


def test_count_tokens():
    assert count_tokens("kubectl -n edge logs") == 5


def test_html_parser_keeps_headings():
    html = b"<html><script>x()</script><h1>Title</h1><p>Hello</p><h2>Sub</h2><p>World</p></html>"
    text = parse_bytes("page.html", html)
    assert "# Title" in text and "## Sub" in text and "x()" not in text
    assert guess_title("page.html", text) == "Title"
