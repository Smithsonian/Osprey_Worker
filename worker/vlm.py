"""Visual review of preview JPEGs with a vision-language model served by Ollama.

The review is advisory and kept apart from the file checks: results go to the
dashboard through the `vlm_review` update property (verdict, issues, model),
not `filechecks`, so they never affect folder stats, error badges, or QC.

Nothing here fails a folder. Ollama being unreachable, a missing model, or a
bad reply for one image are logged and leave that file without a result. The
dashboard rejecting results stops the review and is reported to the caller as
False, which callers log rather than treat as a folder failure.
"""

import base64
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

from worker.api_flush import flush_api_queue


ISSUE_TYPES = [
    "out_of_focus", "motion_blur", "cropped_object", "missing_color_target",
    "missing_scale_bar", "glare", "over_exposed", "under_exposed", "color_cast",
    "foreign_object", "wrong_orientation", "blank_or_wrong_frame", "other",
]

RESPONSE_SCHEMA = {
    "type": "object",
    "properties": {
        "verdict": {"type": "string", "enum": ["ok", "review"]},
        "issues": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "type": {"type": "string", "enum": ISSUE_TYPES},
                    "severity": {"type": "string", "enum": ["minor", "major"]},
                    "description": {"type": "string"},
                },
                "required": ["type", "severity", "description"],
            },
        },
    },
    "required": ["verdict", "issues"],
}

DEFAULT_PROMPT = """You are checking images from a museum mass-digitization project for capture problems.
Look at the image and report only problems you can actually see:
- out_of_focus / motion_blur: the object is not sharp
- cropped_object: part of the object is cut off by the image edge
- missing_color_target / missing_scale_bar: the color target or scale bar is absent or unreadable
- glare: reflections or hot spots hide part of the object
- over_exposed / under_exposed: highlights or shadows are clipped so detail is lost
- color_cast: a strong overall tint
- foreign_object: hands, fingers, tools, or debris in the frame that are not part of the object
- wrong_orientation: the image is rotated or mirrored
- blank_or_wrong_frame: the frame is empty, black, a test shot, or shows something other than a specimen or object
- other: any other clear capture problem

Use severity "major" when the problem makes the image unusable, "minor" otherwise.
Set verdict to "review" if there is any issue, "ok" if there are none. Do not invent problems.
Answer only with JSON matching the requested schema."""

# Stop the folder's VLM step after this many consecutive per-image failures
# (server down, model unloaded and failing to reload, ...), instead of waiting
# out a timeout on every remaining file.
MAX_CONSECUTIVE_FAILURES = 5

_thread_local = threading.local()


class _NoRetry(Exception):
    """A request error that retrying won't fix (4xx: bad model name, unsupported option)."""


def _session(settings):
    s = getattr(_thread_local, 'session', None)
    if s is None:
        s = requests.Session()
        headers = getattr(settings, 'ollama_headers', None) or {}
        s.headers.update(headers)
        _thread_local.session = s
    return s


def _base_url(settings):
    return (getattr(settings, 'ollama_url', '') or '').rstrip('/')


def _model_names_match(wanted, available):
    """Ollama lists 'qwen3-vl:8b'; a setting of 'qwen3-vl' means 'qwen3-vl:latest'."""
    if ':' not in wanted:
        wanted = f"{wanted}:latest"
    return wanted == available


def load_prompt(settings, logger):
    """Return the prompt text: vlm_prompt_file if set and readable, else the default."""
    path = getattr(settings, 'vlm_prompt_file', None)
    if not path:
        return DEFAULT_PROMPT
    try:
        with open(path, encoding='utf-8') as f:
            text = f.read().strip()
    except OSError as e:
        logger.warning(f"vlm: cannot read vlm_prompt_file {path} ({e}); using default prompt")
        return DEFAULT_PROMPT
    if not text:
        logger.warning(f"vlm: vlm_prompt_file {path} is empty; using default prompt")
        return DEFAULT_PROMPT
    return text


def check_ollama(settings, logger):
    """True when the Ollama server answers and has settings.vlm_model pulled."""
    base = _base_url(settings)
    model = getattr(settings, 'vlm_model', '')
    if not base:
        logger.warning("vlm: ollama_url is not set; skipping VLM review")
        return False
    if not model:
        logger.warning("vlm: vlm_model is not set; skipping VLM review")
        return False
    try:
        r = _session(settings).get(f"{base}/api/tags", timeout=(5, 30))
        r.raise_for_status()
        models = [m.get('name', '') for m in r.json().get('models', [])]
    except (requests.RequestException, ValueError) as e:
        logger.warning(f"vlm: Ollama at {base} is not reachable ({e}); skipping VLM review")
        return False
    if not any(_model_names_match(model, m) for m in models):
        logger.warning(f"vlm: model {model} is not pulled on {base}; skipping VLM review")
        return False
    return True


def warm_up(settings, logger):
    """Load the model before the first image so loading time doesn't hit its timeout."""
    base = _base_url(settings)
    payload = {
        'model': settings.vlm_model,
        'prompt': '',
        'keep_alive': getattr(settings, 'vlm_keep_alive', '30m'),
    }
    start = time.monotonic()
    try:
        r = _session(settings).post(f"{base}/api/generate", json=payload, timeout=(5, 300))
        r.raise_for_status()
    except requests.RequestException as e:
        logger.warning(f"vlm: model warm-up failed ({e}); continuing")
        return
    logger.info(f"vlm: model {settings.vlm_model} ready ({time.monotonic() - start:.1f}s)")


def _parse_reply(content):
    """Turn the model's JSON reply into (verdict, issues_json)."""
    data = json.loads(content)
    verdict = data.get('verdict')
    issues = data.get('issues') or []
    if verdict not in ('ok', 'review') or not isinstance(issues, list):
        raise ValueError(f"unexpected reply shape: {content[:200]}")
    # A model saying "ok" while listing issues is treated as needing review.
    needs_review = verdict == 'review' or len(issues) > 0
    return ('review' if needs_review else 'ok'), json.dumps(issues, ensure_ascii=False)


def vlm_check_image(settings, image_path, prompt, retries=1):
    """
    Send one preview JPEG to Ollama.
    Returns (verdict, issues_json); verdict is 'ok' or 'review'.
    Raises on failure after retries.
    """
    with open(image_path, 'rb') as f:
        image_b64 = base64.b64encode(f.read()).decode('ascii')

    payload = {
        'model': settings.vlm_model,
        'messages': [{'role': 'user', 'content': prompt, 'images': [image_b64]}],
        'stream': False,
        'format': RESPONSE_SCHEMA,
        'options': {'temperature': 0},
        'keep_alive': getattr(settings, 'vlm_keep_alive', '30m'),
    }
    think = getattr(settings, 'vlm_think', False)
    if think is not None:
        payload['think'] = think

    url = f"{_base_url(settings)}/api/chat"
    timeout = (5, getattr(settings, 'vlm_timeout', 120))
    last_error = None
    for attempt in range(retries + 1):
        try:
            r = _session(settings).post(url, json=payload, timeout=timeout)
            if r.status_code >= 500:
                raise requests.HTTPError(f"HTTP {r.status_code}: {r.text[:200]}")
            if r.status_code != 200:
                raise _NoRetry(f"HTTP {r.status_code}: {r.text[:200]}")
            content = r.json()['message']['content']
            return _parse_reply(content)
        except _NoRetry as e:
            last_error = e
            break
        except (requests.RequestException, ValueError, KeyError, TypeError) as e:
            last_error = e
            if attempt < retries:
                time.sleep(2 * (attempt + 1))
    raise RuntimeError(str(last_error))


def run_vlm_folder(settings, items, logger, on_batch, batch_size=50, progress=None):
    """
    Review preview images and hand results to on_batch in groups.

    items: list of (file_id, preview_jpg_path).
    on_batch: callable(list of (file_id, verdict, issues_json)) -> bool;
              a False return stops the step and is returned to the caller.
    progress: optional callable(message) for console/main-log progress lines.
    Returns False only when on_batch failed, True otherwise (including when
    Ollama is unavailable and the step was skipped).
    """
    log = progress or logger.info
    if not items:
        return True

    todo = []
    for file_id, path in items:
        if os.path.isfile(path):
            todo.append((file_id, path))
        else:
            logger.warning(f"vlm: preview missing for file_id {file_id} ({path}); skipping")
    if not todo:
        return True

    if not check_ollama(settings, logger):
        return True
    warm_up(settings, logger)
    prompt = load_prompt(settings, logger)

    workers = max(1, int(getattr(settings, 'vlm_workers', 2)))
    total = len(todo)
    log(f"VLM review of {total} previews with {settings.vlm_model} ({workers} parallel)")

    pending = []
    done = 0
    flagged = 0
    failed = 0
    consecutive_failures = 0
    stopped_early = False

    def _flush():
        nonlocal pending
        if not pending:
            return True
        batch, pending = pending, []
        return on_batch(batch)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        # Submit lazily, keeping at most 2x workers in flight, so stopping
        # early doesn't leave hundreds of queued requests behind.
        it = iter(todo)
        in_flight = {}

        def _submit_next():
            try:
                file_id, path = next(it)
            except StopIteration:
                return False
            fut = executor.submit(vlm_check_image, settings, path, prompt)
            in_flight[fut] = file_id
            return True

        for _ in range(workers * 2):
            if not _submit_next():
                break

        while in_flight:
            fut = next(as_completed(list(in_flight)))
            file_id = in_flight.pop(fut)
            done += 1
            try:
                verdict, issues_json = fut.result()
            except Exception as e:
                failed += 1
                consecutive_failures += 1
                logger.warning(f"vlm: file_id {file_id} failed: {e}")
            else:
                consecutive_failures = 0
                flagged += verdict == 'review'
                pending.append((file_id, verdict, issues_json))

            if done == 1 or done == total or done % 10 == 0:
                log(f"VLM reviewed {done}/{total} ({flagged} flagged, {failed} failed)")

            if len(pending) >= batch_size and not _flush():
                for f in in_flight:
                    f.cancel()
                return False

            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                logger.error(
                    f"vlm: {consecutive_failures} consecutive failures; stopping VLM review "
                    f"for this folder ({total - done} files not reviewed)"
                )
                stopped_early = True
                for f in in_flight:
                    f.cancel()
                break

            _submit_next()

    if not _flush():
        return False
    log(
        f"VLM review {'stopped' if stopped_early else 'complete'}: "
        f"{done - failed} reviewed, {flagged} flagged, {failed} failed"
    )
    return True


def review_folder(settings, folder_id, folder_info, transcription, logger, progress=None):
    """
    Review every file of a registered folder from its 800 px previews and
    send the results to the dashboard as `vlm_review` updates.

    folder_info: the dashboard's /folders/{folder_id} response (uses 'files').
    Returns False when the dashboard rejected results, True otherwise.
    """
    # Imported here so this module loads without the settings module in place.
    from worker.previews import resolve_preview_base

    preview_base = resolve_preview_base(folder_id, settings.jpg_previews, transcription)
    items = [
        (f['file_id'], os.path.join(preview_base, '800', f"{f['file_id']}.jpg"))
        for f in folder_info.get('files', [])
    ]
    api_workers = getattr(settings, 'api_workers', 8)

    def _report(batch):
        api_queue = [
            {'kind': 'update', 'log_res': False, 'payload': {
                'type': 'file',
                'property': 'vlm_review',
                'file_id': file_id,
                'folder_id': folder_id,
                'api_key': settings.api_key,
                'value': verdict,
                'issues': issues_json,
                'model': settings.vlm_model,
            }}
            for file_id, verdict, issues_json in batch
        ]
        ok = flush_api_queue(api_queue, settings, logger, api_workers)
        if not ok:
            logger.error(
                "vlm: dashboard rejected vlm_review results; stopping the review. "
                "Check that the dashboard supports the vlm_review update property."
            )
        return ok

    return run_vlm_folder(settings, items, logger, _report, progress=progress)
