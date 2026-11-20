#!/usr/bin/env python3
#
# Osprey script
# https://github.com/Smithsonian/Osprey_worker
#
# Run only the VLM visual review for one folder that is already registered in
# the dashboard and has its 800 px previews. No other checks run, the source
# files are not read, and folder status and stats are left alone. Results go
# to the dashboard as `vlm_review` updates. Runs whether or not
# settings.vlm_review is True, since running this script is the opt-in.
#
############################################
# Import modules
############################################
import argparse
import importlib.util
import os
import sys

from worker.version import __version__ as ver


def _load_settings(settings_path):
    """Load settings module from file path into sys.modules['settings']."""
    if not settings_path:
        settings_path = os.path.join(os.getcwd(), "settings.py")
    if not os.path.isfile(settings_path):
        print(f"Fatal: settings file not found: {settings_path}", file=sys.stderr)
        sys.exit(1)
    spec = importlib.util.spec_from_file_location("settings", settings_path)
    if spec is None or spec.loader is None:
        print(f"Fatal: cannot load settings from {settings_path}", file=sys.stderr)
        sys.exit(1)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    sys.modules["settings"] = mod
    return mod


def _parse_args():
    parser = argparse.ArgumentParser(
        description="Osprey Worker — run only the VLM visual review for one folder"
    )
    parser.add_argument("--version", action="version", version=f"osprey-worker {ver}")
    parser.add_argument(
        "--settings",
        default=os.environ.get("OSPREY_SETTINGS"),
        help="Path to settings.py (default: $OSPREY_SETTINGS or ./settings.py)",
    )
    parser.add_argument(
        "folder",
        help="Dashboard folder name, or a path whose last component is the folder name",
    )
    return parser.parse_args()


_args = _parse_args()
settings = _load_settings(_args.settings)

_required = {
    "project_alias": getattr(settings, "project_alias", ""),
    "api_url": getattr(settings, "api_url", ""),
    "api_key": getattr(settings, "api_key", ""),
    "jpg_previews": getattr(settings, "jpg_previews", ""),
    "ollama_url": getattr(settings, "ollama_url", ""),
    "vlm_model": getattr(settings, "vlm_model", ""),
}
for _name, _value in _required.items():
    if not _value:
        print(f"Fatal: settings.{_name} is not configured", file=sys.stderr)
        sys.exit(1)

# Import helper functions (after settings is in sys.modules)
from worker.utils import compress_log
from worker.api import send_request
from worker.vlm import check_ollama, review_folder

import logutil

############################################
# Logging
############################################
log_folder = "logs"
logger = logutil.setup_main_logger(f"{settings.project_alias}_vlm", None, log_folder)
logger.info(f"osprey-worker {ver} — vlm_review")


def _progress(message):
    logger.info(message)
    print(message)


############################################
# Main
############################################
def main():
    folder_name = os.path.basename(os.path.normpath(_args.folder))

    default_payload = {"api_key": settings.api_key}
    project_info = send_request(
        f"{settings.api_url}/projects/{settings.project_alias}", default_payload, logger, log_res=False
    )
    if project_info is None:
        return False

    folder_id = None
    for folder in project_info.get("folders", []):
        if folder["folder"] == folder_name:
            folder_id = folder["folder_id"]
            break
    if folder_id is None:
        logger.error(f"Folder '{folder_name}' is not registered in the dashboard yet")
        print(f"Folder '{folder_name}' is not registered in the dashboard yet", file=sys.stderr)
        return False

    folder_info = send_request(
        f"{settings.api_url}/folders/{folder_id}", default_payload, logger, log_res=False
    )
    if folder_info is None:
        return False
    if not folder_info.get("files"):
        _progress(f"Folder '{folder_name}' has no files in the dashboard; nothing to review")
        return True

    if not check_ollama(settings, logger):
        print(f"Ollama at {settings.ollama_url} is not usable with model {settings.vlm_model}; "
              "see the log for details", file=sys.stderr)
        return False

    _progress(f"VLM review of folder '{folder_name}' (folder_id {folder_id})")
    return review_folder(
        settings, folder_id, folder_info, project_info["transcription"], logger,
        progress=_progress,
    )


############################################
# Main loop
############################################
if __name__ == "__main__":
    try:
        success = main()
    except KeyboardInterrupt:
        print("\nInterrupted, compressing logs...")
        success = False
    finally:
        compress_log()
    sys.exit(0 if success else 1)
