import asyncio
import json
import math
import os
from dataclasses import dataclass
from typing import Any, AsyncIterator, Dict, Optional


class PreTokenErr(Exception):
    def __init__(self, code: str, message: str, input_tokens: int = 0) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.input_tokens = input_tokens


class MidStreamErr(Exception):
    def __init__(self, code: str, message: str, input_tokens: int = 0, output_tokens: int = 0) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.input_tokens = input_tokens
        self.output_tokens = output_tokens


@dataclass
class StreamChunk:
    delta_text: str
    done: bool = False
    input_tokens: int = 0
    output_tokens: int = 0


def count_out_tokens(text: str) -> int:
    if not text:
        return 0
    return max(1, int(math.ceil(len(text) / 2.5)))


def estimate_tokens(text: str) -> int:
    return max(8, int(len(text) / 2.5) + 4)


class BaseAdapter:
    async def stream_generate(
        self,
        node: Dict[str, Any],
        prompt: str,
        task_type: str,
        max_tokens: int,
        ttft_timeout_ms: int,
        forced_fault: Optional[str] = None,
        extra_hold_ms: int = 0,
    ) -> AsyncIterator[StreamChunk]:
        raise NotImplementedError


class SimAdapter(BaseAdapter):
    async def stream_generate(
        self,
        node: Dict[str, Any],
        prompt: str,
        task_type: str,
        max_tokens: int,
        ttft_timeout_ms: int,
        forced_fault: Optional[str] = None,
        extra_hold_ms: int = 0,
    ) -> AsyncIterator[StreamChunk]:
        in_tokens = estimate_tokens(prompt)
        fault = forced_fault
        if fault is None:
            if node.get("inject_503"):
                fault = "error_503"
            elif node.get("inject_ttft_timeout"):
                fault = "ttft_timeout"
            elif node.get("inject_midstream_drop"):
                fault = "midstream_drop"

        if fault == "error_503":
            await asyncio.sleep(0.012)
            raise PreTokenErr("error_503", f"Upstream node {node['node_id']} returned HTTP 503", in_tokens)

        if fault == "ttft_timeout":
            await asyncio.sleep((ttft_timeout_ms + 30) / 1000.0)
            raise PreTokenErr("ttft_timeout", f"Upstream node {node['node_id']} TTFT exceeded {ttft_timeout_ms}ms", in_tokens)

        base_ttft = max(5, int(node.get("base_ttft_ms", 25)))
        if base_ttft > ttft_timeout_ms:
            await asyncio.sleep(ttft_timeout_ms / 1000.0)
            raise PreTokenErr("ttft_timeout", f"TTFT {base_ttft}ms > budget {ttft_timeout_ms}ms", in_tokens)

        await asyncio.sleep(base_ttft / 1000.0)

        if task_type == "danmaku_audit":
            is_risky = any(kw in prompt for kw in ["刷屏", "辱骂", "外挂", "广告", "违禁"])
            label = "BLOCK" if is_risky else "PASS"
            payload = json.dumps(
                {"label": label, "risk_score": 0.92 if is_risky else 0.06, "node": node["node_id"]},
                ensure_ascii=False,
            )
        else:
            title_hint = prompt[:20].replace("\n", " ")
            payload = json.dumps(
                {"summary": f"核心看点总结：{title_hint}", "tags": ["技术科普", "高效梳理"], "node": node["node_id"]},
                ensure_ascii=False,
            )

        max_chars = max(1, int(max_tokens * 2.5))
        out_text = payload[:max_chars]
        if len(out_text) <= 3:
            chunks = [out_text]
        else:
            step = max(1, len(out_text) // 3)
            chunks = [out_text[:step], out_text[step:step * 2], out_text[step * 2:]]
        chunks = [c for c in chunks if c]

        emitted_text = ""
        emitted_tokens = 0
        per_chunk_s = max(0.004, int(node.get("per_token_ms", 2)) / 1000.0)

        for idx, piece in enumerate(chunks):
            emitted_text += piece
            emitted_tokens = min(max_tokens, count_out_tokens(emitted_text))
            yield StreamChunk(delta_text=piece, done=False, input_tokens=in_tokens, output_tokens=emitted_tokens)
            if idx == 0 and fault == "midstream_drop":
                await asyncio.sleep(0.01)
                raise MidStreamErr(
                    "midstream_drop",
                    f"Stream disconnected mid-response on node {node['node_id']} after first content chunk",
                    input_tokens=in_tokens,
                    output_tokens=emitted_tokens,
                )
            if extra_hold_ms > 0 and idx == 0:
                await asyncio.sleep(extra_hold_ms / 1000.0)
            else:
                await asyncio.sleep(per_chunk_s)

        yield StreamChunk(delta_text="", done=True, input_tokens=in_tokens, output_tokens=emitted_tokens)


class RealAdapter(BaseAdapter):
    ENV_MAP = {
        "openai": ("OPENAI_API_KEY", "https://api.openai.com/v1/responses"),
        "gemini": ("GEMINI_API_KEY", "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:streamGenerateContent"),
        "minimax": ("MINIMAX_API_KEY", "https://api.minimax.chat/v1/text/chatcompletion_v2"),
    }

    async def stream_generate(
        self,
        node: Dict[str, Any],
        prompt: str,
        task_type: str,
        max_tokens: int,
        ttft_timeout_ms: int,
        forced_fault: Optional[str] = None,
        extra_hold_ms: int = 0,
    ) -> AsyncIterator[StreamChunk]:
        ptype = node.get("provider_type", "openai")
        env_var, endpoint = self.ENV_MAP.get(ptype, ("OPENAI_API_KEY", ""))
        api_key = os.environ.get(env_var, "")
        if not api_key:
            raise PreTokenErr(
                "missing_api_key",
                f"Real provider '{ptype}' requires env var {env_var} (endpoint: {endpoint})",
                estimate_tokens(prompt),
            )
        raise PreTokenErr(
            "real_provider_disabled_in_offline_demo",
            f"Adapter ready for {ptype} ({endpoint}); switch node to simulated for offline deterministic demo",
            estimate_tokens(prompt),
        )
