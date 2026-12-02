"""
Startup validation of settings.py.

Each entry script calls check_settings() right after loading settings and
before anything else runs. Every problem found is printed (not just the
first) and the script exits with status 1, so a misconfigured settings file
never starts a run.

- Settings in `required` must be present and valid; for these, paths must
  also exist on this machine.
- Any other known setting is optional (the code falls back to a default when
  it is missing) but, when present, must still have a valid type and value.
- Unknown lowercase names are reported as warnings, to catch typos.

This module must not import anything that reads sys.modules['settings'].
"""
import os
import sys
import types
from urllib.parse import urlparse


# ---------------------------------------------------------------------------
# Value checks: each returns an error message, or None when the value is valid
# ---------------------------------------------------------------------------
def _is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def _is_number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _bool(v):
    return None if isinstance(v, bool) else "must be True or False"


def _nonempty_str(v):
    if not isinstance(v, str) or not v.strip():
        return "must be a non-empty string"
    return None


def _alias(v):
    if _nonempty_str(v):
        return _nonempty_str(v)
    if any(c.isspace() for c in v) or "/" in v:
        return "must not contain spaces or '/' (it is used in API URLs)"
    return None


def _http_url(v):
    if _nonempty_str(v):
        return _nonempty_str(v)
    parsed = urlparse(v)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return "must be an http:// or https:// URL"
    if v.endswith("/"):
        return "must not end with '/'"
    return None


def _path(v):
    if _nonempty_str(v):
        return _nonempty_str(v)
    if len(v) > 1 and v.endswith("/"):
        return "must not end with '/'"
    return None


def _extension(v):
    if not isinstance(v, str) or not v.startswith(".") or len(v) < 2:
        return "must be a file extension starting with '.', e.g. '.tif'"
    return None


def _optional_extension(v):
    return None if v is None else _extension(v)


def _int_min(minimum):
    def check(v):
        if not _is_int(v) or v < minimum:
            return f"must be an integer >= {minimum}"
        return None
    return check


def _optional_int_min(minimum):
    inner = _int_min(minimum)
    return lambda v: None if v is None else inner(v)


def _free_ratio(v):
    if v is None:
        return None
    if not _is_number(v) or not 0 <= v < 1:
        return "must be None or a number from 0 up to (not including) 1, e.g. 0.1 for 10%"
    return None


def _str_list(v):
    if not isinstance(v, list) or not all(isinstance(i, str) and i for i in v):
        return "must be a list of non-empty strings"
    return None


def _str_dict(v):
    if not isinstance(v, dict) or not all(
        isinstance(k, str) and isinstance(val, str) for k, val in v.items()
    ):
        return "must be a dict of string keys and string values"
    return None


def _positive_number(v):
    if not _is_number(v) or v <= 0:
        return "must be a number > 0"
    return None


def _optional_bool(v):
    return None if v is None or isinstance(v, bool) else "must be True, False or None"


def _optional_file(v):
    if v is None:
        return None
    if _nonempty_str(v):
        return "must be None or a path to a file"
    if not os.path.isfile(v):
        return f"file not found: {v}"
    return None


# ---------------------------------------------------------------------------
# Filesystem checks, only applied to required settings
# ---------------------------------------------------------------------------
def _dir_exists(v):
    if not os.path.isdir(v):
        return f"directory not found: {v}"
    return None


def _dir_writable(v):
    if not os.path.isdir(v):
        return f"directory not found: {v}"
    if not os.access(v, os.W_OK | os.X_OK):
        return f"directory is not writable: {v}"
    return None


# name: (value check, filesystem check or None)
SPEC = {
    "project_alias": (_alias, None),
    "project_datastorage": (_path, _dir_exists),
    "md5_required": (_bool, None),
    "md5_file": (_nonempty_str, None),
    "tmp_folder": (_path, _dir_writable),
    "main_files": (_extension, None),
    "raw_files": (_extension, None),
    "data_files": (_optional_extension, None),
    "api_url": (_http_url, None),
    "api_key": (_nonempty_str, None),
    "num_workers": (_int_min(1), None),
    "api_workers": (_int_min(1), None),
    "zoom_workers": (_int_min(0), None),
    "sequence_split": (_nonempty_str, None),
    "sequence": (_str_list, None),
    "jhove": (_nonempty_str, None),
    "exiftool": (_nonempty_str, None),
    "identify_path": (_nonempty_str, None),
    "jpg_previews": (_path, _dir_exists),
    "jpg_previews_free": (_free_ratio, None),
    "magick_limit": (_optional_int_min(1), None),
    "previews_local": (_bool, None),
    "tar_previews": (_bool, None),
    "regenerate_previews": (_bool, None),
    "deepzoom_previews": (_bool, None),
    "preview_staging": (_bool, None),
    "fullsize_jpg": (_bool, None),
    "profile_timing": (_bool, None),
    "vlm_review": (_bool, None),
    "ollama_url": (_http_url, None),
    "ollama_headers": (_str_dict, None),
    "vlm_model": (_nonempty_str, None),
    "vlm_workers": (_int_min(1), None),
    "vlm_timeout": (_positive_number, None),
    "vlm_keep_alive": (_nonempty_str, None),
    "vlm_think": (_optional_bool, None),
    "vlm_prompt_file": (_optional_file, None),
    "uuid_ids": (_bool, None),
}

# Settings the VLM review needs (vlm_review.py, or osprey_worker.py with vlm_review=True)
VLM_REQUIRED = ("ollama_url", "vlm_model")

# Settings left empty in the template that are optional when not required
_EMPTY_MEANS_UNSET = {"ollama_url"}


def validate_settings(settings, required):
    """Return (errors, warnings) lists for the loaded settings module."""
    errors = []
    warnings = []
    required = set(required)

    unknown = required - SPEC.keys()
    if unknown:
        raise ValueError(f"check_settings: no rule for required setting(s) {sorted(unknown)}")

    for name, (check, fs_check) in SPEC.items():
        if not hasattr(settings, name):
            if name in required:
                errors.append(f"settings.{name} is missing")
            continue
        value = getattr(settings, name)
        if name not in required and name in _EMPTY_MEANS_UNSET and value == "":
            continue
        problem = check(value)
        if problem is None and fs_check is not None and name in required:
            problem = fs_check(value)
        if problem is not None:
            errors.append(f"settings.{name} = {value!r}: {problem}")

    for name, value in vars(settings).items():
        if name.startswith("_") or not name.islower() or name in SPEC:
            continue
        if isinstance(value, types.ModuleType) or callable(value):
            continue
        warnings.append(f"settings.{name} is not a known setting (typo?)")

    return errors, warnings


def check_settings(settings, required, require_vlm=False):
    """Validate settings and exit with status 1 if anything is wrong."""
    required = set(required)
    if require_vlm:
        required.update(VLM_REQUIRED)
    errors, warnings = validate_settings(settings, required)
    source = getattr(settings, "__file__", "settings.py")
    for w in warnings:
        print(f"Warning: {w} ({source})", file=sys.stderr)
    if errors:
        print(f"Fatal: invalid settings in {source}:", file=sys.stderr)
        for e in errors:
            print(f"  - {e}", file=sys.stderr)
        sys.exit(1)
