"""
Standard Pipeline v1.5.1 — Multi-language translation chain with LLM humanization.

Pipeline (4 steps):
  Step 1: Input (EN) → Chinese — DeepSeek humanization rewrite
  Step 2: Chinese → Japanese — DeepSeek humanization rewrite (with history)
  Step 3: Japanese → Finnish — Google Translate (first translation hop)
  Step 4: Finnish → Target (EN) — Niutrans (second translation hop)

This chain was selected after empirical testing against AI detectors on
50+ sample texts. See `examples/showcase/` for input/output traces of all
4 intermediate steps on 5 real samples.
"""

import time
import click
import toml

from .llm_client import resolve_llm_config
from .translators import niutrans_translate
from .llm_rewriter import llm_rewrite


def run_standard_pipeline(text: str, config: dict, target_lang: str = "en") -> dict:
    """Run the Standard humanization pipeline.

    Args:
        text: Input text to humanize.
        config: Configuration dict loaded from config.toml.
        target_lang: Target language code for final output (default: "en").

    Returns:
        dict with keys:
            - 'result': final humanized text
            - 'steps': list of {step, engine, direction, output, length}
            - 'processing_time_ms': total elapsed time in milliseconds
    """
    llm = resolve_llm_config(config)
    niutrans_key = config["api_keys"]["niutrans_api_key"]
    intermediate_lang = config.get("pipeline", {}).get("intermediate_lang", "fi")
    engine_name = llm["display_name"]

    steps = []
    start = time.time()

    # Step 1: LLM — Input (EN) → Chinese humanization rewrite
    step1 = llm_rewrite(
        text=text,
        target_language="中文",
        api_key=llm["api_key"],
        base_url=llm["base_url"],
        model=llm["model"],
        history=None,
        temperature=llm["temperature"],
        extra_headers=llm["extra_headers"],
    )
    steps.append({
        "step": 1, "engine": engine_name,
        "direction": "Input → Chinese (中文改写)",
        "output": step1, "length": len(step1),
    })

    # Step 2: LLM — Chinese → Japanese (carries step 1 as history)
    step2 = llm_rewrite(
        text=step1,
        target_language="日语",
        api_key=llm["api_key"],
        base_url=llm["base_url"],
        model=llm["model"],
        history={"input": text, "output": step1},
        temperature=llm["temperature"],
        extra_headers=llm["extra_headers"],
    )
    steps.append({
        "step": 2, "engine": engine_name,
        "direction": "Chinese → Japanese (日语改写)",
        "output": step2, "length": len(step2),
    })

    # Step 3: LLM 翻译 Japanese → intermediate_lang（替代 Google Translate，避免国内断网）
    # 原 Step3 代码（Google Translate，国内无法连接，已弃用）:
    # step3 = google_translate(step2, source="ja", target=intermediate_lang)
    step3 = llm_rewrite(
        text=step2,
        target_language="Finnish",   # intermediate_lang = "fi" 对应 Finnish
        api_key=llm["api_key"],
        base_url=llm["base_url"],
        model=llm["model"],
        history=None,
        temperature=0.3,             # 翻译任务用低温度
        extra_headers=llm["extra_headers"],
    )
    steps.append({
        "step": 3, "engine": engine_name,
        "direction": f"Japanese → {intermediate_lang.upper()} (LLM翻译，替代Google)",
        "output": step3, "length": len(step3),
    })

    # Step 4: Niutrans — intermediate language → target (second translation hop)
    if not niutrans_key:
        # 降级：用 Google Translate 做 Finnish→English
        from deep_translator import GoogleTranslator
        step4 = GoogleTranslator(source=intermediate_lang,
                                 target=target_lang).translate(step3)
        engine_name_step4 = "Google(降级)"
    else:
        step4 = niutrans_translate(
            step3,
            source=intermediate_lang,
            target=_lang_code_to_niutrans(target_lang),
            api_key=niutrans_key,
        )
        engine_name_step4 = "Niutrans"

    steps.append({
        "step": 4, "engine": engine_name_step4,
        "direction": f"{intermediate_lang.upper()} → {target_lang.upper()} (二轮翻译)",
        "output": step4, "length": len(step4),
    })

    elapsed_ms = int((time.time() - start) * 1000)

    return {
        "result": step4,
        "steps": steps,
        "processing_time_ms": elapsed_ms,
    }


def _lang_code_to_niutrans(code: str) -> str:
    """Map common language codes to Niutrans format."""
    mapping = {
        "en": "en", "zh": "zh", "ja": "ja", "ko": "ko",
        "fr": "fr", "de": "de", "es": "es", "pt": "pt",
        "ru": "ru", "ar": "ar", "it": "it", "nl": "nl",
        "fi": "fi",
    }
    return mapping.get(code, code)


@click.command()
@click.option("--input", "input_text", required=True, help="Input text or path to text file")
@click.option("--target", default="en", help="Target language code (default: en)")
@click.option("--config", default="config/config.toml", help="Config file path")
@click.option("--output", default=None, help="Output file path")
@click.option("--verbose", is_flag=True, help="Show step-by-step progress")
def main(input_text, target, config, output, verbose):
    """Run the Standard humanization pipeline."""
    import os

    if os.path.isfile(input_text):
        with open(input_text, "r", encoding="utf-8") as f:
            input_text = f.read()

    cfg = toml.load(config)
    result = run_standard_pipeline(input_text, cfg, target_lang=target)

    if verbose:
        click.echo("\n--- Pipeline Steps ---")
        for s in result["steps"]:
            click.echo(f"  Step {s['step']}: {s['engine']} | {s['direction']} | {s['length']} chars")
        click.echo(f"  Total: {result['processing_time_ms']}ms\n")

    if output:
        with open(output, "w", encoding="utf-8") as f:
            f.write(result["result"])
        click.echo(f"Written to {output}")
    else:
        click.echo(result["result"])


if __name__ == "__main__":
    main()
