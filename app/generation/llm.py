"""LLM providers behind one interface, so the RAG core never imports a vendor SDK directly."""

import re
from collections.abc import AsyncIterator
from typing import Protocol

from app.config import Settings
from app.generation.prompts import SYSTEM_PROMPT, build_user_prompt
from app.observability import LLM_TOKENS, log
from app.retrieval.search import RetrievedChunk


class LLMRefusal(RuntimeError):
    pass


class LLM(Protocol):
    name: str

    def stream_answer(self, question: str, chunks: list[RetrievedChunk]) -> AsyncIterator[str]: ...

    async def complete(self, system: str, user: str, max_tokens: int = 2048) -> str: ...


class ClaudeLLM:
    """Anthropic Claude via the official SDK, streaming.

    * Streaming keeps time-to-first-token low for the UI and avoids HTTP timeouts.
    * Opus 5.5 always uses adaptive thinking; `effort` is the cost/latency/quality knob.
      "medium" suits grounded Q&A (the answer is mostly in the context).
    * Server-side refusal fallback is enabled: if the model declines on policy grounds, the
      API re-runs the request on a fallback model inside the same call.
    """

    name = "claude"
    _BETAS = ["server-side-fallback-2026-07-01"]

    def __init__(self, settings: Settings):
        import anthropic

        # Credentials: ANTHROPIC_API_KEY, or a profile from `ant auth login`.
        self._client = anthropic.AsyncAnthropic()
        self.s = settings

    async def stream_answer(self, question, chunks):
        async with self._client.beta.messages.stream(
            model=self.s.llm_model,
            max_tokens=self.s.llm_max_tokens,
            system=SYSTEM_PROMPT,
            messages=[{"role": "user", "content": build_user_prompt(question, chunks)}],
            output_config={"effort": self.s.llm_effort},
            betas=self._BETAS,
            fallbacks="default",
        ) as stream:
            async for text in stream.text_stream:
                yield text
            final = await stream.get_final_message()
        self._record(final)

    async def complete(self, system, user, max_tokens=2048):
        async with self._client.beta.messages.stream(
            model=self.s.llm_model,
            max_tokens=max_tokens,
            system=system,
            messages=[{"role": "user", "content": user}],
            output_config={"effort": "low"},
            betas=self._BETAS,
            fallbacks="default",
        ) as stream:
            final = await stream.get_final_message()
        self._record(final)
        return "".join(b.text for b in final.content if b.type == "text")

    def _record(self, final) -> None:
        LLM_TOKENS.labels("input").inc(final.usage.input_tokens)
        LLM_TOKENS.labels("output").inc(final.usage.output_tokens)
        if final.stop_reason == "refusal":
            category = getattr(final.stop_details, "category", None)
            raise LLMRefusal(f"model declined to answer (category={category})")
        if final.stop_reason == "max_tokens":
            log.warning("answer truncated at max_tokens=%s", self.s.llm_max_tokens)


_SENT = re.compile(r"(?<=[.!?])\s+|\n+")
_WORD = re.compile(r"[a-z0-9_]+")
_STOP = set(
    "a an the is are was were be to of and or in on for with how do i what why when "
    "which who does can should my our we you it this that".split()
)


class ExtractiveLLM:
    """Offline, zero-cost provider: picks the sentences that best overlap the question and
    cites them. It's no substitute for an LLM, but it makes the whole pipeline runnable in
    CI, in demos without an API key, and in load tests that shouldn't spend money."""

    name = "extractive"

    async def stream_answer(self, question, chunks):
        q = {w for w in _WORD.findall(question.lower()) if w not in _STOP}
        scored = []
        for idx, c in enumerate(chunks, 1):
            for pos, sent in enumerate(_SENT.split(c.content)):
                words = set(_WORD.findall(sent.lower()))
                overlap = len(q & words)
                if overlap and len(sent) > 20:
                    # prefer higher-ranked chunks and earlier sentences on ties
                    scored.append((overlap, -idx, -pos, sent.strip(), idx))
        if not scored:
            yield "I couldn't find this in the indexed documentation."
            return
        top = sorted(scored, reverse=True)[:3]
        for _, _, _, sent, idx in top:
            yield f"{sent} [{idx}]\n"

    async def complete(self, system, user, max_tokens=2048):
        raise NotImplementedError("extractive provider can't act as a judge")


def build_llm(settings: Settings) -> LLM:
    if settings.llm_provider == "extractive":
        return ExtractiveLLM()
    return ClaudeLLM(settings)
