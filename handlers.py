# handlers.py
import asyncio
import contextlib
import html
import json
import logging
import math
import os
import re
import shutil
import time
from datetime import UTC, datetime
from types import SimpleNamespace

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, Message, Update
from telegram.error import BadRequest
from telegram.ext import ContextTypes, ConversationHandler

# The archive part-size preference: one place that reads, validates and explains
# how a packed ZIP is split before delivery (see the Create Archive handlers and
# utils/archive_split.py).
from utils import archive_split

# A sent .zip (Telegram Desktop zips a dragged folder and sends it "as a file")
# is expanded into the media it holds, which then join the batch as local files
# (see EnhancedMediaHandler.handle_archive_document).
from utils.archive_input import expand_archive, is_archive

# The settings panel's page list, its triggers and the one label per compress
# quality live in utils.callbacks, next to the rest of the keyboard vocabulary.
from utils.callbacks import (
    BULK_EXTRACT_BITRATE_KEY,
    BULK_PRESET_LABELS,
    COMPRESS_QUALITY_KEY,
    OPTIMIZE_PRESET_KEY,
    SETTINGS_PAGE_COUNT,
    SLIDESHOW_SECONDS_KEY,
    compress_quality_label,
    settings_page_number,
)

# The tag arguments every MP3 command carries, from the one module that owns
# them (utils/ffmpeg_runner.py), so a bitrate change here and a split in
# ``tasks.conversion_tasks`` cannot drift apart on what a delivered file keeps.
try:
    from utils.ffmpeg_runner import MP3_METADATA_ARGS
except Exception:  # pragma: no cover - the module is always present in-tree
    MP3_METADATA_ARGS = ("-map_metadata", "0", "-id3v2_version", "3")

from utils.i18n import t
from utils.media_time import format_clock, segment_seconds_for_parts
from utils.time_utils import utc_iso
from utils.url_validation import _validate_url_safe

# Try to import from local modules
try:
    from media_converter import ExtendedMediaConverter
except ImportError:
    ExtendedMediaConverter = None

try:
    import uuid

    from utils.job_queue import enqueue_job
    from utils.keyboard_utils import REORDER_PER_PAGE, MediaMenuBuilder
except ImportError:
    MediaMenuBuilder = None
    REORDER_PER_PAGE = 5
    try:
        enqueue_job
    except NameError:
        enqueue_job = None
    try:
        uuid
    except NameError:
        uuid = None

try:
    from utils import file_utils
    from utils.file_utils import AsyncFileLock, detect_filename, filename_from_url, sanitize_filename
except ImportError:
    file_utils = None
    AsyncFileLock = None
    sanitize_filename = None

    def filename_from_url(url: str, default_ext: str = ".mp4", fallback_stem: str = "media") -> str:
        """Fallback used only when utils.file_utils cannot be imported."""
        return f"{fallback_stem}{default_ext}"


# Import config module if available (some code references `config.<NAME>`)
try:
    import config
except Exception:
    import os as _cfg_os

    class _FallbackConfig:
        """Minimal config with absolute paths when config.py import fails."""

        ROOT_DIR = _cfg_os.path.dirname(_cfg_os.path.abspath(__file__))
        STORAGE_PATH = _cfg_os.getenv("STORAGE_PATH", _cfg_os.path.join(ROOT_DIR, "storage"))
        INPUT_PATH = _cfg_os.path.join(STORAGE_PATH, "input")
        OUTPUT_PATH = _cfg_os.path.join(STORAGE_PATH, "output")
        TEMP_PATH = _cfg_os.path.join(STORAGE_PATH, "temp")
        THUMBNAIL_PATH = _cfg_os.path.join(STORAGE_PATH, "thumbnails")
        FFMPEG_PATH = _cfg_os.getenv("FFMPEG_PATH", "ffmpeg")
        MAX_FILE_SIZE = 4 * 1024**3
        STORAGE_BACKEND = "local"
        BOT_API_MAX_MB = 50
        BOT_API_MAX_BYTES = BOT_API_MAX_MB * 1024 * 1024
        ARCHIVE_SPLIT_MAX_MB = int(_cfg_os.getenv("ARCHIVE_SPLIT_MAX_MB", "2000"))
        ARCHIVE_SPLIT_MAX_BYTES = ARCHIVE_SPLIT_MAX_MB * 1024 * 1024
        ENABLE_USERBOT = _cfg_os.getenv("ENABLE_USERBOT", "").lower() in ("1", "true", "yes")
        ENABLE_LINK_SEND = _cfg_os.getenv("ENABLE_LINK_SEND", "").lower() in ("1", "true", "yes")
        RELAY_CHAT_ID = _cfg_os.getenv("RELAY_CHAT_ID", "")

        @staticmethod
        def get_storage_backend_name() -> str:
            return (_cfg_os.getenv("STORAGE_BACKEND") or "local").lower()

    config = _FallbackConfig()

# Import ACL helper
try:
    from config import MAX_FILE_SIZE, is_user_allowed

    try:
        from utils.bigfile_pipeline import BigFilePipeline

        _bigfile_pipeline = BigFilePipeline()
    except Exception:
        _bigfile_pipeline = None
except Exception:

    def is_user_allowed(_):
        return True

    MAX_FILE_SIZE = 4 * 1024**3

# Optional user settings helper
try:
    from utils import user_settings

    try:
        from utils.cache import get_cache
    except Exception:
        get_cache = None
except Exception:
    user_settings = None

logger = logging.getLogger(__name__)

# Registry for cancel-download flags: key="chat_id:msg_id" -> [bool]
# Used by _try_userbot_download() progress callback and the cancel_dl: callback handler.
_download_cancel_flags: dict[str, list] = {}

# Registry for a running batch forward's stop flag: key="<chat_id>:<run token>" ->
# [bool]. Same shape as the download flags above, and for the same reason: a
# forward is a loop in *this* process (see forward_batch), not a job in a worker,
# so stopping it is a flag its own loop reads. The key carries the run's own token
# rather than just the chat, so two forwards started one after the other can never
# stop each other.
_batch_forward_cancel_flags: dict[str, list] = {}

# How often the apply's message is refreshed with the stage of the file it is
# currently working on. Above the single-file watcher's 2s floor (which exists to
# stay clear of Telegram's edit rate) and coarse enough that a long conversion is
# not a stream of edits.
_BATCH_MEMBER_POLL_SECONDS = 3.0

# Job statuses that mean the worker is done with a file, one way or another.
# Anything else - including a status this build has never heard of - keeps the
# stage watcher polling, so an unfamiliar state is never mistaken for an ending.
_TERMINAL_JOB_STATUSES = frozenset({"done", "completed", "error", "failed", "cancelled", "canceled"})


# How long a watcher keeps trying to write a *terminal* status the flood gate
# swallowed before it gives up. The watcher is a detached task, not a handler, so
# waiting is safe - but it is still bounded, because a day-long penalty must not
# pin a task for a message nobody is watching any more.
_FLOOD_TERMINAL_MAX_WAIT_SECONDS = float(os.getenv("TELEGRAM_FLOOD_TERMINAL_MAX_WAIT_SECONDS", "3600"))
# How long a progress watcher keeps polling after ``ffmpeg:job:<id>`` stops
# existing. The hash is deliberately kept until the watcher reads the terminal
# status, so an empty read means it is never coming back.
_WATCH_JOB_MISSING_MAX_SECONDS = float(os.getenv("WATCH_JOB_MISSING_MAX_SECONDS", "600"))


class _EditUnchanged:
    """Returned by ``safe_edit`` when the message already showed that exact text.

    Telegram answers a repeated edit with a 400, and the edit has effectively
    succeeded: the message is showing what the caller wanted. Saying so (instead
    of reporting the same ``None`` as a dropped edit) is what lets a progress
    watcher tell "nothing to do" from "that write never happened".
    """

    __slots__ = ()

    def __bool__(self) -> bool:
        return True

    def __repr__(self) -> str:
        return "<edit: message already showed this text>"


EDIT_UNCHANGED = _EditUnchanged()


def _edit_target_ids(query, progress_msg=None) -> tuple[int | None, int | None]:
    """Return (chat_id, message_id) of the message a progress edit renders onto.

    Progress watchers can be started from a callback query or handed an explicit
    message; either way the pair identifies the one message they share, which is
    what the edit coalescer and the flood gate key on.
    """
    for source in (progress_msg, getattr(query, "message", None)):
        if source is None:
            continue
        chat_id = getattr(getattr(source, "chat", None), "id", None)
        if chat_id is None:
            chat_id = getattr(source, "chat_id", None)
        message_id = getattr(source, "message_id", None)
        if chat_id is not None and message_id is not None:
            return chat_id, message_id
    return None, None


def _extract_large_file_source(current_file: dict | None) -> tuple[int | None, int | None]:
    """Return (chat_id, message_id) for the source message used by the big-file pipeline.

    The bot stores this metadata in several shapes depending on the incoming file type:
    - current_file["chat_id"] / current_file["msg_id"] for regular messages
    - current_file["forward"]["chat_id"] / current_file["forward"]["message_id"]
      when the incoming file was forwarded
    """
    if not current_file:
        return None, None

    try:
        forward = current_file.get("forward") or {}
        forward_chat = forward.get("chat_id")
        forward_msg = forward.get("message_id")
        if forward_chat and forward_msg:
            return forward_chat, forward_msg
    except Exception:
        logger.debug("handlers: in _extract_large_file_source()")

    chat_id = current_file.get("chat_id") or current_file.get("forward_chat_id")
    message_id = current_file.get("msg_id") or current_file.get("message_id") or current_file.get("forward_message_id")
    return chat_id, message_id


def _parse_time_to_seconds(tstr: str) -> float:
    """Parse time strings like HH:MM:SS(.ms), MM:SS(.ms) or plain seconds -> seconds (float).

    Delegates to the shared parser (utils/media_time.py), which is what the
    splitter reads too, so one time typed in two places cannot mean two things.
    """
    from utils.media_time import parse_time_to_seconds

    return parse_time_to_seconds(tstr)


#: Extensions that are audio even when Telegram labels the upload a video.
_AUDIO_SPLIT_EXTS = (".mp3", ".m4a", ".aac", ".flac", ".ogg", ".opus", ".wav", ".wma")


def _parse_split_request(text: str) -> tuple[str, float, float | None]:
    """Read the splitter's answer: a part length, a part count, or one range.

    Returns ``("length", seconds, None)``, ``("parts", count, None)`` or
    ``("range", start, end)``. Raises ``ValueError`` for anything else, so the
    caller can ask again instead of handing ffmpeg a number it made up.
    """
    raw = str(text or "").strip()
    if not raw:
        raise ValueError("The split request was empty")

    # A range cut - "00:10-00:20" - is what the button always accepted, and it is
    # the single-part form of the same question.
    if raw.count("-") == 1:
        left, right = (part.strip() for part in raw.split("-", 1))
        if left and right:
            try:
                start = _parse_time_to_seconds(left)
                end = _parse_time_to_seconds(right)
            except ValueError:
                start = end = None
            if start is not None and end is not None:
                if end <= start:
                    raise ValueError("The end of the range has to come after its start")
                return "range", start, end

    # A bare integer is a *part count*: the prompt asks for it in those words, and
    # a length of a few seconds is written "4s".
    if raw.isdigit() and ":" not in raw:
        count = int(raw)
        if count < 2:
            raise ValueError("A split needs at least 2 parts")
        return "parts", float(count), None

    seconds = _parse_time_to_seconds(raw)
    if seconds <= 0:
        raise ValueError("The part length has to be more than zero")
    return "length", seconds, None


# Fallback bitrate for every video -> MP3 extraction when the user has not
# picked one explicitly. Mirrors utils.callbacks.MP3_DEFAULT_BITRATE.
_DEFAULT_AUDIO_BITRATE = "128k"

# Accepted bitrate range. Anything outside it (or non-numeric) falls back to
# the default so a user-supplied string can never reach the ffmpeg command line.
_AUDIO_BITRATE_MIN_KBPS = 32
_AUDIO_BITRATE_MAX_KBPS = 320

# Video delivery format, mirroring utils.callbacks.UPLOAD_MODE_*. "video" sends
# playable media (Telegram shows a preview), "file" sends a document.
_UPLOAD_MODE_VIDEO = "video"
_UPLOAD_MODE_FILE = "file"
_UPLOAD_MODES = (_UPLOAD_MODE_VIDEO, _UPLOAD_MODE_FILE)

# A bulk apply holds the collected list until it finishes, so pressing Apply
# again while the first run is still going would process every file twice. The
# guard is time-bounded so a crashed apply can never lock a user out of their own
# batch until it expires.
_BULK_APPLY_GUARD_SECONDS = 12 * 3600

#: How long a claimed in-process action stays claimed without being released. The
#: release is explicit and immediate; this window only covers a run that died
#: mid-way (an OOM on a long fade), so nobody is locked out of a button by a crash.
_INLINE_OP_GUARD_SECONDS = float(os.getenv("INLINE_OP_GUARD_SECONDS", "1800"))

#: In-process actions where a second press races the first over a single output
#: path. ``trigger -> guard key``; the key groups the triggers that run the same
#: job, so the three fade buttons and the two trims are one action each. Every one
#: of these encodes into a fixed path (``{id}_faded``, ``{id}_trimmed``, ...) and
#: removes it after sending, so overlapping runs delete each other's file.
_INLINE_OP_GUARD_KEYS = {
    "trim_video": "trim",
    "trim_audio": "trim",
    "fade_in": "fade",
    "fade_out": "fade",
    "fade_both": "fade",
    "normalize_audio": "normalize",
    "merge_audios_start": "merge_audios",
    "merge_av_menu": "merge_audio_video",
}

#: Picked values of an action that is itself one job (``bitrate_320``).
_INLINE_OP_GUARD_PREFIXES = {"bitrate_": "bitrate", "vbitrate_": "bitrate"}

#: Opened-by-a-value triggers: they only reveal a picker, so nothing is claimed.
_INLINE_OP_PICKERS = frozenset({"bitrate_menu", "bitrate_custom"})


def _inline_op_key(data: str) -> str | None:
    """The in-process action ``data`` starts, when it is one of the racing ones."""
    if not isinstance(data, str):
        return None
    if data in _INLINE_OP_GUARD_KEYS:
        return _INLINE_OP_GUARD_KEYS[data]
    if data in _INLINE_OP_PICKERS:
        return None
    for prefix, key in _INLINE_OP_GUARD_PREFIXES.items():
        if data.startswith(prefix):
            return key
    return None


# The pipeline dedup key holds the job ingesting a media, or this placeholder
# while the request that is ingesting it has no job id yet. The placeholder
# carries its own start time so a claim whose ingest died (a cancelled batch, a
# restarted process, an exception before the job existed) can be recognised as
# dead instead of being read as "someone else is handling it" until its TTL runs
# out - which is how a media came to be silently never downloaded at all.
_DEDUP_PENDING_PREFIX = "pending"
_DEDUP_PLACEHOLDER_TTL_SECONDS = 1800
# How long a second request waits for the request that is ingesting the same
# media to produce a job id before it concludes the claim is dead and takes over.
_DEDUP_PENDING_WAIT_SECONDS = float(os.environ.get("DEDUP_PENDING_WAIT_SECONDS", "20"))
_DEDUP_PENDING_POLL_SECONDS = 2.0


def _dedup_placeholder(now: float | None = None) -> str:
    """The claim a request writes before it has a job to put there."""
    return f"{_DEDUP_PENDING_PREFIX}:{int(now if now is not None else time.time())}"


def _dedup_placeholder_is_stale(value: str | None) -> bool:
    """Whether a placeholder has outlived the ingest that wrote it.

    A claim that never became a job id means the ingest behind it is gone: no
    media was downloaded and no job will ever be queued for it, so the key has
    to stop holding the media hostage. Unparseable values are *not* called stale:
    an unknown shape is treated as a live claim, and only the bounded wait in
    :meth:`_dedup_wait_for_owner` can conclude otherwise.
    """
    text = str(value or "")
    if not text.startswith(f"{_DEDUP_PENDING_PREFIX}:"):
        return False
    try:
        started = float(text.split(":", 1)[1])
    except (TypeError, ValueError):
        return False
    return (time.time() - started) > _DEDUP_PLACEHOLDER_TTL_SECONDS


# How long a bulk apply waits for one job to reach a terminal state before it
# gives up and says so. Generous - a 900 MB conversion legitimately takes hours -
# but not infinite: an unresponsive worker used to hang the whole apply silently,
# which the user experiences as a batch frozen forever with no explanation.
_BULK_JOB_WAIT_SECONDS = float(os.environ.get("BULK_JOB_WAIT_SECONDS", str(6 * 3600)))

# How long the apply waits for ONE file to become available locally before it
# gives up on that file and moves to the next.
#
# Every wait in the fetch path is bounded on its own (the Pyrogram download has
# PIPELINE_DOWNLOAD_TIMEOUT_SECONDS, the pipeline's cancel watch polls), but this
# is the backstop that makes the loop itself unable to hang: a fetch that outlives
# this is abandoned, reported per-file, and the batch carries on instead of
# sitting on file 7 of 30 forever with the remaining files never queued. It is
# deliberately longer than the download timeout, so a slow-but-working download
# is never cut short by it. It bounds the *fetch* only: the conversion job a
# pipeline fetch queues is waited out by _await_bulk_pipeline_job, outside this
# bound, under _BULK_JOB_WAIT_SECONDS like every other job the apply queues.
_BULK_FETCH_TIMEOUT_SECONDS = float(os.environ.get("BULK_FETCH_TIMEOUT_SECONDS", str(45 * 60)))

# How long reading a persisted session from MongoDB may take before it is given
# up on. The caller is a button press, so the bound keeps an unreachable Mongo
# from holding a whole callback - the per-user JSON file is checked first and
# carries the same session.
_SESSION_LOAD_TIMEOUT_SECONDS = 2.0


# ── Bulk mode ────────────────────────────────────────────────────────────────
# Each toggle maps to the same encoding the matching single-file action uses, so
# bulk results look like the ones produced from the per-file menus.
#
# Compress quality and the Optimize preset are user picks (the bulk menu's quality
# row), stored per user as `bulk_crf` / `bulk_optimize_preset`. The values below
# are only the fallbacks used until the user changes them; keep the choices in
# sync with utils.callbacks.BULK_CRF_* and BULK_PRESET_*.

# Compress quality: libx264 CRF, lower is better quality. Mirrors
# utils.callbacks.BULK_CRF_DEFAULT.
_BULK_COMPRESS_CRF_DEFAULT = 28
_BULK_COMPRESS_CRF_MIN = 18
_BULK_COMPRESS_CRF_MAX = 51
_BULK_COMPRESS_AUDIO_ARGS = ["-c:a", "aac", "-b:a", "128k"]

# Optimize presets, mirroring the preset_map in `optimize_video()`:
# preset -> (encoder preset, crf, audio bitrate). The keys must match
# utils.callbacks.BULK_PRESET_CHOICES.
_BULK_OPTIMIZE_PRESETS: dict[str, tuple[str, int, str]] = {
    "web": ("slow", 23, "128k"),
    "mobile": ("medium", 28, "96k"),
    "tv": ("slow", 20, "192k"),
    "storage": ("veryfast", 35, "64k"),
}
_BULK_OPTIMIZE_DEFAULT = "web"

# Extract Audio bitrate, mirroring utils.callbacks.BULK_BITRATE_DEFAULT.
# Validated through `_sanitize_audio_bitrate` so the pick can never reach the
# ffmpeg command line as free text.
_BULK_EXTRACT_BITRATE_DEFAULT = _DEFAULT_AUDIO_BITRATE

# Convert to MP4 — see convert_video_format(). Values are (video_args, audio_args);
# audio args are replaced by -an when the Remove Audio toggle is also on.
# Explicit ``-preset veryfast -crf 23``: libx264's default preset is ``medium``,
# which encoded the same source several times slower and peaked higher in RAM on
# the memory-constrained host (a large convert then bounced off the worker's
# memory ceiling or the job's runtime cap and never reached delivery). This
# matches the runner's own default, so a Convert encode and a job with no args
# finish the same way.
_BULK_CONVERT_ARGS: tuple[list[str], list[str]] = (
    ["-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-movflags", "+faststart"],
    ["-c:a", "aac", "-b:a", "128k"],
)

# Precedence when several video toggles are on: only one encode pass is possible.
_BULK_VIDEO_PRECEDENCE = ("bulk_compress", "bulk_optimize", "bulk_convert_mp4")

_BULK_ACTION_LABELS = {
    "bulk_convert_mp4": "Convert to MP4",
    "bulk_compress": "Compress",
    "bulk_extract_audio": "Extract Audio",
    "bulk_remove_audio": "Remove Audio",
    "bulk_rename": "Rename",
    "bulk_optimize": "Optimize",
}

# Cap on the files auto-collected for the next "Apply Bulk" so a long-lived
# session cannot grow without bound. Oldest entries are dropped first.
_BULK_LIST_LIMIT = 30

# How many per-file result lines the Apply summary lists before truncating.
_BULK_SUMMARY_MAX_LINES = 20

# Seconds each queued photo is shown in a generated slideshow. The value in
# utils.callbacks.BULK_SLIDESHOW_DEFAULT is the menu default; these bounds keep a
# stored pick inside a sane range so it can never reach ffmpeg as free text.
_BULK_SLIDESHOW_SECONDS = 3.0
_BULK_SLIDESHOW_MIN = 0.5
_BULK_SLIDESHOW_MAX = 30.0

# Longest filename shown in the per-file Apply summary before it is elided.
_BULK_NAME_MAX = 32

# How often 📤 Forward Batch may edit its one progress line. A batch of media the
# bot already holds goes through its entries in well under a second each, so an
# edit per file would be a flood of its own; the line still always lands on the
# summary, which is edited in unconditionally.
_BATCH_FORWARD_EDIT_SECONDS = 1.0

# Image extensions: a photo sent uncompressed arrives as a document, and these
# are the ones ffmpeg can read back out of the slideshow pipeline.
_IMAGE_EXTS = (".jpg", ".jpeg", ".png", ".webp", ".bmp")

# Video/audio extensions, mirroring the converter's own lists. Used only to infer
# a batch entry's kind when the entry arrives without one - the merge list stores
# bare path strings - so an inferred file is guarded *and* grouped as what it is.
_VIDEO_EXTS = (".mp4", ".avi", ".mov", ".mkv", ".flv", ".wmv", ".m4v", ".3gp", ".webm")
_VIDEO_MERGE_MAX_COUNT = 2
_VIDEO_MERGE_MAX_BYTES = 500 * 1024 * 1024
_AUDIO_EXTS = (".mp3", ".wav", ".aac", ".flac", ".ogg", ".m4a", ".wma", ".opus")

# "Video Only" extraction: keep the first video stream, drop audio/subtitles.
# Re-encoding to H.264 makes the result playable regardless of the source codec.
_EXTRACT_VIDEO_FFMPEG_ARGS = [
    "-map",
    "0:v:0",
    "-c:v",
    "libx264",
    "-preset",
    "veryfast",
    "-crf",
    "23",
    "-an",
    "-movflags",
    "+faststart",
]

# "Remove Audio": drop every audio stream and copy the video stream as-is, so the
# picture is untouched and no re-encode runs. Shared by the button and the
# big-file pipeline so a large source is stripped with the same recipe.
_REMOVE_AUDIO_FFMPEG_ARGS = ["-an", "-c:v", "copy"]


def _sanitize_audio_bitrate(value, default: str = _DEFAULT_AUDIO_BITRATE) -> str:
    """Normalize a user-supplied audio bitrate to a safe ``"<kbps>k"`` string."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        value = f"{int(value)}k"
    text = str(value or "").strip().lower()
    if text.endswith("k"):
        text = text[:-1].strip()
    if text.endswith("kbps"):
        text = text[:-4].strip()
    if not text.isdigit():
        return default
    kbps = int(text)
    if not _AUDIO_BITRATE_MIN_KBPS <= kbps <= _AUDIO_BITRATE_MAX_KBPS:
        return default
    return f"{kbps}k"


def _short_reason(reason: str | None, limit: int = 180) -> str:
    """The last useful line of an ffmpeg failure, for a message to the user.

    ffmpeg puts its verdict on the last line of stderr (``Output file #0 does not
    contain any stream``), after however many ``Input #0``/``Stream mapping``
    lines came first - so the last non-empty line is the one worth showing, and
    the rest would only be noise in a chat. Returns ``""`` when there is nothing
    to say, which leaves the caller's own wording untouched.
    """
    lines = [line.strip() for line in str(reason or "").splitlines() if line.strip()]
    if not lines:
        return ""
    text = lines[-1]
    return f" ({text[:limit]})" if text else ""


async def _source_has_audio(path: str | None, current_file: dict | None = None) -> bool:
    """Whether the loaded media carries an audio stream for an audio-only encode.

    Asked before such an encode so a file with no audio track (a video-only video,
    or a download that is not the media it claims to be) is answered with what is
    actually wrong, instead of ffmpeg's exit code being flattened into a generic
    "failed". The ingest's own probe verdict answers it for free whenever the
    session has one - which matters, because counting an mp3's streams means
    scanning the whole file - and only a media that was never probed is read here.
    "Unknown" is always answered as *yes*: the encode is the authority, and a probe
    that cannot run must never be what blocks one.
    """
    stored = (current_file or {}).get("_source_metadata") or (current_file or {}).get("source_metadata")
    meta = stored if isinstance(stored, dict) else {}
    if not meta:
        if not path or not os.path.exists(path):
            return False
        try:
            from utils.ffmpeg_runner import probe_media

            meta = await probe_media(path) or {}
        except Exception:
            return True
    if not meta:
        return True
    try:
        return int(meta.get("audio_streams") or 0) > 0
    except (TypeError, ValueError):
        return True


def _declare_pipeline_conversion(
    current_file: dict,
    *,
    ffmpeg_args: list | None,
    output_ext: str | None,
    conversion_type: str,
    caption: str | None = None,
    remux_to: str | None = None,
    extra: dict | None = None,
) -> None:
    """Tell the big-file pipeline what this action produces, before the fetch.

    A pipeline job is handed its ffmpeg arguments at ingest time, so this
    declaration is what lets a source past the Bot API download ceiling be
    fetched and converted in one step. It also has to be *this* action's
    declaration: the session survives from one button to the next, so a stale
    one left by the previous conversion would otherwise be what the next large
    file is fetched and processed for.
    """
    current_file["_pipeline_ffmpeg_args"] = list(ffmpeg_args) if ffmpeg_args else None
    current_file["_pipeline_output_ext"] = output_ext
    current_file["_pipeline_conversion_type"] = conversion_type
    current_file["_pipeline_caption"] = caption
    if remux_to:
        current_file["_pipeline_remux_to"] = remux_to
    else:
        current_file.pop("_pipeline_remux_to", None)
    # Fields a job shape needs at run time (trim's start/end, fade's in/out).
    if extra:
        current_file["_pipeline_extra"] = dict(extra)
    else:
        current_file.pop("_pipeline_extra", None)


#: Conversions whose work is job fields rather than ffmpeg arguments. Their
#: fields (``_pipeline_extra``) are handed to ingest, and only for these types:
#: a leftover from an earlier trim must never rename a later compression.
_PIPELINE_FIELD_CONVERSIONS = frozenset({"trim", "fade"})

#: Video-container targets the converter always hands to a worker job.
#: ``convert_video_format`` fetches the source, enqueues the conversion and
#: watches that job's own progress, so the inline elapsed-time heartbeat must
#: not also run for these callbacks (see
#: ``EnhancedMediaHandler._callback_needs_inline_progress``). Audio targets are
#: deliberately absent: a small audio file is encoded inline and has no job.
_QUEUED_VIDEO_FORMAT_TARGETS = frozenset({"mp4", "mkv", "avi", "mov", "webm", "flv", "m4v"})


def _has_pipeline_declaration(current_file: dict) -> bool:
    """Whether this fetch has been told what to produce.

    Either half counts: an encode declares its ffmpeg arguments, while the job
    shapes whose work is fields rather than arguments (extract_streams, trim,
    fade) declare only their conversion type. A source is not put through the
    pipeline on a guess - the job it is queued for has to be the caller's.
    """
    return bool(current_file.get("_pipeline_ffmpeg_args")) or bool(current_file.get("_pipeline_conversion_type"))


def _clear_pipeline_conversion(current_file: dict) -> None:
    """Drop a conversion declaration this action cannot honour.

    Screenshots, analysis, subtitle reads, splits, merges and archive work are
    not single-input ffmpeg conversions, so the pipeline cannot run them. The
    declaration inherited from the last conversion must not be what fetches
    their source: it would queue that old conversion instead of leaving the
    handler with the file it actually needs.
    """
    for key in (
        "_pipeline_ffmpeg_args",
        "_pipeline_output_ext",
        "_pipeline_conversion_type",
        "_pipeline_caption",
        "_pipeline_remux_to",
        "_pipeline_extra",
    ):
        current_file.pop(key, None)


async def _already_at_bitrate(
    current_file: dict | None,
    target: str,
    *,
    user_id=None,
    target_codec: str = "mp3",
    target_format: str | None = None,
) -> int | None:
    """Compare → validate → already exists: the bitrate the file already has.

    Returns the source's own bitrate when the request asks for the one it
    already carries, and ``None`` for every other outcome. The work - and the
    reasoning behind calling a *fetch* the expensive part of a bitrate change -
    lives in ``utils.audio_bitrate_gate``; this is the import guard that keeps a
    missing or broken gate from ever failing a conversion the user asked for.

    Every keyword the gate takes has to be accepted here and passed on. The
    guard answers "not already" for *any* failure - including a call this wrapper
    cannot make - so an argument that is dropped on the way through, or one it
    does not name, silently disables the check instead of raising.
    """
    try:
        from utils.audio_bitrate_gate import already_at_bitrate

        return await already_at_bitrate(
            current_file,
            target,
            user_id=user_id,
            target_codec=target_codec,
            target_format=target_format,
        )
    except Exception:
        logger.debug("handlers: the already-at-bitrate check could not run")
        return None


def _already_at_bitrate_text(target: str) -> str:
    """The one line a file that already carries the request gets.

    Named after the bitrate rather than the button, because what the user needs
    to know is *why* nothing happened: the file is already what they asked for.
    """
    return f"ℹ️ Already {target} — nothing to re-encode."


async def _probe_downloaded_source(current_file: dict | None, path: str | None) -> dict:
    """Record a freshly downloaded media's own ffprobe verdict on the file.

    Every caption and every set of player tags this bot delivers is built from
    ``_source_metadata`` - and only the object-storage ingest path used to write
    it. The paths that land a media on *local disk* (a Bot API download, a
    userbot fallback, a reused local copy) left the field unset, so a media
    fetched that way arrived with a title taken from its filename and no
    performer at all: Telegram's player showed ``Module 02`` where the file
    carried a real title, artist and album artist, and a split's parts lost them
    the same way. Probing here costs one ffprobe per downloaded media and makes
    every delivery site read the same thing, because they all read this field.

    Never raises and never overwrites a verdict that is already there: a probe
    that cannot run leaves the caller with exactly what it had before.
    """
    if current_file is None or not path or not os.path.exists(path):
        return {}
    if current_file.get("_source_metadata"):
        return dict(current_file.get("_source_metadata") or {})
    try:
        from utils.ffmpeg_runner import probe_media

        meta = await probe_media(path) or {}
    except Exception:
        logger.debug("handlers: could not probe the downloaded source %s", path)
        return {}
    if meta:
        current_file["_source_metadata"] = dict(meta)
    return meta


def _merge_cached_source_meta(current_file: dict | None, entry: dict | None) -> None:
    """Carry a media-cache descriptor's probe verdict onto the file it answers.

    A media answered from the cache is the same media, and the caption and the
    player tags are built from exactly this verdict - which is why the descriptor
    keeps a copy of it. Without the merge a *repeat* describes itself worse than
    its first request did: the title and performer vanish and the filename takes
    their place. Fields already on the file win, so a verdict gathered from the
    bytes in hand is never overwritten by a stored one.
    """
    cached = (entry or {}).get("source_meta")
    if current_file is None or not isinstance(cached, dict) or not cached:
        return
    merged = dict(current_file.get("_source_metadata") or {})
    for key, value in cached.items():
        merged.setdefault(key, value)
    current_file["_source_metadata"] = merged


def _video_delivery_name(current_file: dict | None, output_path: str | None) -> str:
    """The name a converted video is delivered under.

    The Bot API names an uploaded video after the part it is handed, which here
    is a storage/output path such as ``<file id>_video_only.mp4`` - a name the
    user never chose. The media's own name is the one they recognise, keeping
    whatever extension the conversion actually produced.
    """
    info = current_file or {}
    stem = os.path.splitext(os.path.basename(str(info.get("name") or "")))[0]
    ext = os.path.splitext(str(output_path or ""))[1]
    if not stem:
        return os.path.basename(str(output_path or "")) or "video.mp4"
    return f"{stem}{ext or '.mp4'}"


def _source_metadata_ffmpeg_args(current_file: dict | None, *, include_chapters: bool = True) -> list[str]:
    """Explicitly retain source metadata and, when supported, source chapters."""
    args = ["-map_metadata", "0"]
    if include_chapters:
        args.extend(["-map_chapters", "0"])
    title, performer = _source_media_tags(current_file)
    if title:
        args.extend(["-metadata", f"title={title}"])
    if performer:
        args.extend(["-metadata", f"artist={performer}"])
    return args


def _source_media_tags(current_file: dict | None) -> tuple[str, str]:
    """The title and performer the media itself carries: ``(title, performer)``.

    Both come from the ingest's own ffprobe verdict (``_source_metadata``), which
    is the metadata every caption in this bot is already built from. Reading them
    in one place is what makes an audio delivered by *any* button arrive in
    Telegram's player with the title and performer the file actually has, instead
    of a filename stem and an empty artist.
    """
    metadata = {}
    if current_file:
        metadata = current_file.get("_source_metadata") or current_file.get("source_metadata") or {}

    def _first(*candidates):
        for candidate in candidates:
            value = metadata.get(candidate)
            if value is None:
                continue
            value = str(value).strip()
            if value:
                return value
        return ""

    return (
        _first("title", "source_title"),
        _first("performer", "artist", "artists", "album_artist", "author"),
    )


def _audio_tag_kwargs(current_file: dict | None, delivery_name: str | None, duration: int | None = None) -> dict:
    """The ``title``/``performer``/``duration`` an audio delivery carries.

    The media's own tags come first - that is the metadata preserved across the
    buttons - and the delivered name only fills in a title when the file carries
    none, which keeps untagged files behaving exactly as before.

    *duration* is the length of the **file being sent** (the caller's own probe,
    see :func:`_audio_delivery_duration`), and it is stated to Telegram because
    Telegram will not derive it: for anything longer than a short clip the server
    falls back to a container-derived duration it then omits, and the client
    renders ``00:00`` with a progress bar that never moves. A caller with no
    duration to give states none, and the send is exactly what it was.
    """
    title, performer = _source_media_tags(current_file)
    if not title:
        title = os.path.splitext(os.path.basename(str(delivery_name or "")))[0]
    kwargs: dict[str, str | int] = {}
    if title:
        kwargs["title"] = title
    if performer:
        kwargs["performer"] = performer
    if duration:
        kwargs["duration"] = int(duration)
    return kwargs


async def _audio_delivery_duration(file_path: str | None) -> int | None:
    """How long the file about to be sent is, or ``None`` when it cannot be read.

    Telegram only reads a clip's length out of the container for short recordings;
    a longer one is delivered with duration 0 unless the sender states it, which
    is what turns a long split part into ``00:00`` in the player with a bar that
    never advances - the length is in the file, and the server is not the one that
    reads it.

    The file's own header answers this, so the *output* is probed rather than the
    source: a part's length is what the cut produced, and a keyframe cut cannot
    promise the length that was asked for. Best-effort by design - ``None`` states
    no duration, so a probe that cannot read a file never costs the delivery it
    was measuring.
    """
    if not file_path:
        return None
    try:
        from utils.userbot_uploader import probe_audio_metadata

        meta = await probe_audio_metadata(file_path)
    except Exception:
        logger.debug("handlers: could not probe the duration of an audio delivery")
        return None
    try:
        duration = int((meta or {}).get("duration") or 0)
    except (TypeError, ValueError):
        return None
    return duration if duration > 0 else None


def _safe_media_stem(name: str | None, fallback: str = "media", limit: int = 80) -> str:
    """The media's own name reduced to something safe to put in a path.

    Used where output files are named after the media (a split's parts): it drops
    directories, separators and the characters a filesystem or ffmpeg's own
    ``%03d`` pattern would read as syntax, so the delivered name is the user's
    name and never a path.
    """
    raw = str(name or "").replace("\\", "/")
    stem = os.path.splitext(os.path.basename(raw))[0]
    cleaned = "".join(ch for ch in stem if ch.isprintable() and ch not in '%:/\\*?"<>|')
    cleaned = " ".join(cleaned.split()).strip(". ")
    return cleaned[:limit] or fallback


def _split_part_name(current_file: dict | None, part_path: str, index: int, total: int) -> str:
    """The name one split part is delivered under.

    The parts are named by the splitter itself (``Concert.001.mp4``, ...), so this
    keeps that name - and only falls back to a numbered name built from the media
    when the part somehow has none.
    """
    name = os.path.basename(str(part_path or ""))
    if name:
        return name
    stem = _safe_media_stem((current_file or {}).get("name"))
    ext = os.path.splitext(str(part_path or ""))[1] or ".mp4"
    return f"{stem}.{index:03d}{ext}"


def _audio_delivery_name(name: str | None, fallback_id=None, extension: str = ".mp3") -> str:
    """Build the filename used when delivering an extracted audio file.

    The original media name is preserved (only the extension is swapped) so the
    user receives ``My Video.mp3`` instead of an opaque storage key.
    """
    stem = os.path.basename((name or "").strip())
    stem = os.path.splitext(stem)[0]
    if not stem:
        stem = f"audio_{fallback_id}" if fallback_id else "audio"
    return f"{stem}{extension}"


def _document_delivery_name(current_file: dict | None, path: str | None, default_ext: str = ".mp4") -> str:
    """The name a document delivery uses: the media's own name, same extension.

    The Bot API names an uploaded document after the file it is handed, which here
    is an output path such as ``<file id>_optimized.mp4`` or a temp name - neither
    of which the user ever chose.
    """
    ext = os.path.splitext(str(path or ""))[1] or default_ext
    stem = _safe_media_stem((current_file or {}).get("name"), fallback="")
    if stem:
        return f"{stem}{ext}"
    return os.path.basename(str(path or "")) or f"media{ext}"


#: How large an uploaded subtitle file may be. A text track of a few megabytes
#: covers hours of dialogue; anything past this is not a subtitle file and ffmpeg
#: would only choke on it.
_MAX_SUBTITLE_BYTES = 10 * 1024 * 1024


def _validate_subtitle_file(path: str, ext: str) -> tuple[bool, str]:
    """Check that ``path`` really holds a usable subtitle file for ``ext``.

    Telegram hands over a document's extension, and an extension is a claim rather
    than a fact: a renamed video, an empty file and a stray note all arrive as
    ``.srt`` and all make ffmpeg fail *after* the download. This reads what was
    actually downloaded - size, decoding, and the structural marker each format
    must carry - so the user is told what is wrong instead of getting a generic
    merge failure. Returns ``(ok, reason)``.
    """
    try:
        size = os.path.getsize(path)
    except OSError:
        return False, "the file could not be read"
    if size <= 0:
        return False, "the file is empty"
    if size > _MAX_SUBTITLE_BYTES:
        return False, f"the file is too large for a subtitle ({size // (1024 * 1024)} MB)"

    try:
        with open(path, "rb") as fh:
            raw = fh.read(_MAX_SUBTITLE_BYTES)
    except OSError:
        return False, "the file could not be read"

    text = raw.decode("utf-8-sig", errors="ignore")
    if not text.strip():
        return False, "the file has no readable text"

    if ext == ".vtt":
        ok = text.lstrip().startswith("WEBVTT")
    elif ext in (".ass", ".ssa"):
        ok = "[Script Info]" in text or "Dialogue:" in text
    else:  # .srt
        ok = "-->" in text
    if not ok:
        return False, f"the file is not a valid {ext.lstrip('.').upper()} subtitle"
    return True, ""


def _redelivery_name(current_file: dict | None, kind: str, local_path: str | None = None) -> str:
    """The name a re-sent copy of the media carries.

    A cover re-forward and a captioned re-send both hand Telegram the media
    again, and neither should rename it: the media's own name and extension are
    used, and the local path only fills in what the name does not carry (a
    download's extension, or a nameless media's basename).
    """
    info = current_file or {}
    own = os.path.basename(str(info.get("name") or ""))
    stem, own_ext = os.path.splitext(own)
    ext = own_ext or os.path.splitext(str(local_path or ""))[1]

    if kind == "audio":
        return _audio_delivery_name(info.get("name"), info.get("id"), extension=ext or ".mp3")
    if kind == "video":
        _stem = stem or _safe_media_stem(info.get("name"), fallback="")
        if _stem:
            return f"{_stem}{ext or '.mp4'}"
        return os.path.basename(str(local_path or "")) or "video.mp4"
    return _document_delivery_name(info, local_path, default_ext=ext or ".bin")


def _caption_prompt_text(current_file: dict | None) -> str:
    """The Caption Editor's prompt, showing the current caption in a code block.

    The caption a delivery already carries is the best starting point, so it is
    shown *exactly* - in the monospace block Telegram copies on tap - rather than
    described, and the one-line reset is stated where the answer is typed: a
    caption set by mistake has to be undoable from the prompt that set it.
    """
    current = _metadata_caption(current_file)
    return (
        "💬 <b>Caption Editor</b>\n\n"
        "Send the caption this media should be delivered with. Current caption:\n"
        f"<code>{html.escape(current)}</code>\n\n"
        "The file is re-sent with the new caption, and every later delivery of it "
        "carries the same words.\n"
        "Send <code>-</code> to go back to the media's own caption."
    )


def _rename_prompt_text(current_file: dict | None) -> str:
    """The renamer's prompt, showing the media's current name in a code block.

    The name the reply replaces is usually close to what the user wants, so it is
    shown *exactly* - in the monospace block Telegram copies on tap - rather than
    described, so it can be pasted back and only the part that should change is
    edited. The block carries the name only: the extension a delivery uses comes
    from the output this action produces, not from what is typed here.
    """
    info = current_file or {}
    raw = str(info.get("name") or info.get("path") or "").replace("\\", "/")
    name = os.path.basename(raw) or "media"
    return (
        "✏️ <b>Media Renamer</b>\n\n"
        "Send the new filename. Current name:\n"
        f"<code>{html.escape(name)}</code>\n\n"
        "Renaming changes the name only — the format stays whatever this action produces."
    )


def _probe_int(value, default: int = 0) -> int:
    """Coerce a value ffprobe reported, which is a string whenever it exists.

    ffprobe prints every number as text and omits the key entirely when the file
    does not carry it. The media-info panel did ``format['size'] // 1024 // 1024``
    on that raw value, so opening it on any normal file raised
    ``unsupported operand type(s) for //: 'str' and 'int'`` and the panel answered
    "Failed to analyze media." instead of the information it had already read.
    """
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _probe_float(value, default: float = 0.0) -> float:
    """The float twin of :func:`_probe_int` (durations arrive as text too)."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _metadata_caption(current_file: dict | None, fallback: str | None = None) -> str:
    """Build the caption a delivery carries from the captured source metadata.

    A caption the user set with the Caption Editor comes first: it is what they
    asked to see on this media, and *every* delivery in this bot builds its
    caption here, so one stored value carries it to the split parts, the bulk
    apply and the worker's own sends alike. The edit is stored under
    ``current_file["caption"]`` by the editor, which is the only writer of it.

    Without one, the media's own title/performer tags are preferred, otherwise
    the original media filename stem, then the supplied fallback string.
    """
    info = current_file or {}

    _override = str(info.get("caption") or "").strip()
    if _override:
        return _override

    title, performer = _source_media_tags(info)
    # A tag (or the name below) can itself be a machine token - a file id or a
    # hash a source stamped onto the media. It is not words to caption a
    # delivery with, so it is treated as absent and the next source is used.
    if _is_opaque_caption(title):
        title = ""
    if _is_opaque_caption(performer):
        performer = ""

    if title and performer:
        return f"{title} — {performer}"
    if title:
        return title
    if performer:
        return performer

    if fallback:
        return fallback

    name = info.get("name") or info.get("original_filename") or info.get("output_filename") or ""
    stem = os.path.splitext(os.path.basename(str(name)))[0].strip()
    if stem and not _is_opaque_caption(stem):
        return stem

    return "media"


def _message_caption(message) -> str:
    """The caption (or text) an incoming message carried, as a plain string.

    Recorded at ingest so a media's *own* words survive a re-send that has to move
    bytes: the copy route can keep them for free by not sending a caption, but an
    upload can only carry the words the bot wrote down when it first read the
    message. Empty when the message had none.
    """
    return str(getattr(message, "caption", None) or getattr(message, "text", None) or "")


#: A caption this long, with no spaces and nothing but token characters, is
#: machine output rather than words a person wrote - a Telegram file reference,
#: a storage/job hash, a base64 blob. Some sources caption a file with its own
#: reference; forwarding must not present that as the media's caption.
_OPAQUE_CAPTION_MIN = 32
# ``\w`` is Unicode-aware: a base64/hash-like token written in Arabic, Persian
# or Cyrillic letters is still a machine token, not a caption.
_OPAQUE_CAPTION_CHARS = re.compile(r"^[\w\-=+/]+$", re.UNICODE)


def _is_opaque_caption(text: str | None) -> bool:
    """Whether *text* is one opaque machine token rather than a caption.

    A forward carries the words the media arrived with, and some sources caption
    a file with its own reference - a Telegram file id, a hex hash, a base64
    blob. Those are not captions and must not be shown as one.

    The test is deliberately narrow: a single word, at least
    :data:`_OPAQUE_CAPTION_MIN` characters, no whitespace, nothing but token
    characters, and carrying both a letter and a digit (so a long ordinary word
    is never mistaken for a token). A URL (it has dots and slashes), a title, a
    sentence and an emoji caption all fail it and are left alone.
    """
    if not text:
        return False
    token = str(text).strip().strip(" :")
    if len(token) < _OPAQUE_CAPTION_MIN:
        return False
    if any(ch.isspace() for ch in token):
        return False
    if not _OPAQUE_CAPTION_CHARS.match(token):
        return False
    return any(ch.isdigit() for ch in token) and any(ch.isalpha() for ch in token)


def _original_caption(current_file: dict | None) -> str | None:
    """The caption the media itself arrived with - or ``None`` when it had none.

    What the 📤 forwarders send with: the media as it is, never a caption the bot
    built from the file's tags or its own name (which is a filename at best, and an
    object-storage key at worst - neither of which the media ever carried).
    ``None`` is a meaningful value here, not a missing one: it is what the copy
    route omits so Telegram preserves the source's caption, and what the byte
    routes pass to send the media bare rather than guessed-at.

    A recording that is one opaque machine token (:func:`_is_opaque_caption`) -
    a source that captioned the file with its own reference or hash - is dropped
    too: it is not words the media carried, so the forward sends the media bare
    instead of stamping a random hash under it.
    """
    text = str((current_file or {}).get("original_caption") or "").strip()
    if _is_opaque_caption(text):
        return None
    return text or None


def _session_lists_defaulted(data) -> dict | None:
    """A persisted session with the list fields every caller indexes present.

    One normalizer for both stores (the JSON file and MongoDB), because a session
    that came from one of them missing ``merge_list`` used to be a ``KeyError``
    waiting in whichever menu read it next.
    """
    if not isinstance(data, dict):
        return None
    data.setdefault("merge_list", [])
    data.setdefault("bulk_list", [])
    data.setdefault("video_merge_selection", [])
    data.setdefault("audio_merge_selection", [])
    return data


def _bulk_rename_filename(filename: str | None, settings: dict | None) -> tuple[str, bool]:
    """Rename ``filename`` using the user's prefix/suffix settings.

    Returns ``(new_name, changed)``. The extension is always preserved.

    Applying this to a name that already carries the prefix and suffix leaves it
    as it is. Every file is registered under a name the ingest has *already*
    renamed (see ``handle_video``/``handle_audio``/``handle_document``), so a
    batch rename that did not recognise its own work added them a second time -
    ``[Bot] [Bot] song_s.mp3`` for a file that only ever had one of each.
    """
    name = os.path.basename(filename or "")
    stem, ext = os.path.splitext(name)
    if not stem:
        return name, False

    settings = settings or {}
    prefix = str(settings.get("prefix") or "")
    suffix = str(settings.get("suffix") or "")

    # Take off what is already there before putting it back, so the answer is the
    # same whether this is applied once or twice.
    new_stem = stem.strip() or stem
    if prefix and new_stem.startswith(prefix):
        new_stem = new_stem[len(prefix) :]
    if suffix and new_stem.endswith(suffix):
        new_stem = new_stem[: -len(suffix)]
    new_stem = new_stem.strip() or stem

    renamed = f"{prefix}{new_stem}{suffix}".strip() or new_stem
    new_name = f"{renamed}{ext}"
    return new_name, new_name != name


def _parse_bulk_crf(value) -> int | None:
    """Parse a user-supplied bulk CRF, returning ``None`` when out of range.

    Separate from the sanitizer so the text-input path can tell "invalid" apart
    from "unset", which the sanitizer deliberately collapses into the default.
    """
    if isinstance(value, bool):
        return None
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    if _BULK_COMPRESS_CRF_MIN <= number <= _BULK_COMPRESS_CRF_MAX:
        return number
    return None


def _sanitize_bulk_crf(value, default: int = _BULK_COMPRESS_CRF_DEFAULT) -> int:
    """Coerce a stored bulk CRF to a valid libx264 value.

    Anything unusable (missing, non-numeric, out of range) falls back to the
    default so a stale setting can never reach the ffmpeg command line.
    """
    parsed = _parse_bulk_crf(value)
    return default if parsed is None else parsed


def _sanitize_bulk_preset(value, default: str = _BULK_OPTIMIZE_DEFAULT) -> str:
    """Coerce a stored bulk optimize preset to a known preset name."""
    name = str(value or "").strip().lower()
    return name if name in _BULK_OPTIMIZE_PRESETS else default


def _sanitize_bulk_extract_bitrate(value, default: str = _BULK_EXTRACT_BITRATE_DEFAULT) -> str:
    """Coerce a stored bulk Extract Audio bitrate to a safe ``"<kbps>k"`` string.

    Shares the single-file sanitizer, so the accepted range and the normalising
    of ``128`` / ``128kbps`` / `` 128K `` are identical to the MP3 picker.
    """
    return _sanitize_audio_bitrate(value, default=default)


def _sanitize_bulk_slideshow_seconds(value, default: float = _BULK_SLIDESHOW_SECONDS) -> float:
    """Coerce a stored slideshow seconds-per-photo value into the valid range.

    Anything unusable (missing, non-numeric, out of range) falls back to the
    default so a stale setting can never reach the ffmpeg command line.
    """
    if isinstance(value, bool):
        return default
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return default
    if not (_BULK_SLIDESHOW_MIN <= seconds <= _BULK_SLIDESHOW_MAX):
        return default
    return seconds


def _bulk_video_recipe(key: str, settings: dict | None = None) -> tuple[list[str], list[str]]:
    """Video and audio args for one video toggle, honoring the quality picks.

    Returns ``(video_args, audio_args)``; the caller replaces the audio args with
    ``-an`` when Remove Audio is also on.
    """
    settings = settings or {}

    if key == "bulk_compress":
        crf = _sanitize_bulk_crf(settings.get("bulk_crf"))
        return (
            ["-c:v", "libx264", "-preset", "medium", "-crf", str(crf), "-movflags", "+faststart"],
            list(_BULK_COMPRESS_AUDIO_ARGS),
        )

    if key == "bulk_optimize":
        preset = _sanitize_bulk_preset(settings.get("bulk_optimize_preset"))
        encoder, crf, bitrate = _BULK_OPTIMIZE_PRESETS[preset]
        return (
            ["-c:v", "libx264", "-preset", encoder, "-crf", str(crf), "-movflags", "+faststart"],
            ["-c:a", "aac", "-b:a", bitrate],
        )

    return list(_BULK_CONVERT_ARGS[0]), list(_BULK_CONVERT_ARGS[1])


def _bulk_quality_label(plan: dict) -> str:
    """Describe the encoding quality a plan will use, for the Apply summary."""
    if "bulk_compress" in plan.get("applied", []):
        return f"CRF {plan.get('crf')}"
    if "bulk_optimize" in plan.get("applied", []):
        preset = plan.get("optimize_preset") or _BULK_OPTIMIZE_DEFAULT
        return f"Optimize preset: {preset}"
    if "bulk_extract_audio" in plan.get("applied", []):
        return f"MP3 {plan.get('extract_bitrate') or _BULK_EXTRACT_BITRATE_DEFAULT}"
    return ""


def _resolve_bulk_plan(settings: dict | None) -> dict:
    """Resolve the bulk toggles into the single ffmpeg pass applied to each file.

    A worker job is one ffmpeg invocation, so contradictory toggles cannot all
    run. Extraction wins over video work (it discards video anyway), Compress
    wins over Optimize over Convert, and Remove Audio / Rename act as
    modifiers. Dropped toggles are reported in ``ignored`` so the user is told
    instead of silently getting something else.

    Compress uses the user's ``bulk_crf`` and Optimize the user's
    ``bulk_optimize_preset`` (both defaulted and validated here).

    Returns a dict with ``ffmpeg_args``, ``output_ext``, ``convert_type``,
    ``applied``, ``ignored``, ``rename``, ``crf`` and ``optimize_preset``.
    """
    settings = settings or {}

    extract_audio = bool(settings.get("bulk_extract_audio"))
    remove_audio = bool(settings.get("bulk_remove_audio"))
    rename = bool(settings.get("bulk_rename"))
    video_keys = [key for key in _BULK_VIDEO_PRECEDENCE if settings.get(key)]

    crf = _sanitize_bulk_crf(settings.get("bulk_crf"))
    optimize_preset = _sanitize_bulk_preset(settings.get("bulk_optimize_preset"))
    extract_bitrate = _sanitize_bulk_extract_bitrate(settings.get("bulk_extract_bitrate"))

    # Set only for an actual Convert-to-MP4 plan: the worker probes the source
    # and remuxes (stream copy) when its codecs already fit, else re-encodes.
    # Compress/Optimize must always re-encode, so they leave this unset.
    remux_to: str | None = None

    ignored: list[str] = []
    if extract_audio:
        # ``MP3_METADATA_ARGS``: a batch extraction has to keep the media's own
        # tags for the same reason a single-file one does.
        ffmpeg_args = [*MP3_METADATA_ARGS, "-vn", "-acodec", "libmp3lame", "-ab", extract_bitrate]
        output_ext, convert_type = ".mp3", "extract_audio"
        applied = ["bulk_extract_audio"]
        # Video work and audio removal are meaningless once the audio is the
        # only thing being delivered.
        ignored = list(video_keys) + (["bulk_remove_audio"] if remove_audio else [])
    elif video_keys:
        chosen = video_keys[0]
        video_args, audio_args = _bulk_video_recipe(chosen, settings)
        applied = [chosen]
        ignored = list(video_keys[1:])
        if chosen == "bulk_convert_mp4":
            remux_to = "mp4"
        if remove_audio:
            ffmpeg_args = list(video_args) + ["-an"]
            applied.append("bulk_remove_audio")
        else:
            ffmpeg_args = list(video_args) + list(audio_args)
        output_ext, convert_type = ".mp4", "ffmpeg"
    elif remove_audio:
        # Stream copy keeps this lossless and fast.
        ffmpeg_args = ["-an", "-c:v", "copy"]
        output_ext, convert_type = ".mp4", "ffmpeg"
        applied = ["bulk_remove_audio"]
    else:
        # Nothing selected: keep the historic default (MP4 conversion).
        video_args, audio_args = _bulk_video_recipe("bulk_convert_mp4", settings)
        ffmpeg_args = list(video_args) + list(audio_args)
        output_ext, convert_type = ".mp4", "ffmpeg"
        applied = ["bulk_convert_mp4"]
        remux_to = "mp4"

    if rename:
        applied.append("bulk_rename")

    return {
        "ffmpeg_args": ffmpeg_args,
        "output_ext": output_ext,
        "convert_type": convert_type,
        "remux_to": remux_to,
        "applied": applied,
        "ignored": ignored,
        "rename": rename,
        "crf": crf,
        "optimize_preset": optimize_preset,
        "extract_bitrate": extract_bitrate,
    }


_BULK_PHOTO_ACTIONS = ("bulk_convert_mp4", "bulk_compress", "bulk_optimize")


def _bulk_photo_supported(plan: dict | None) -> bool:
    """Whether an image input can run this resolved plan.

    A photo has no audio or video stream, so only an actual video encode
    (Convert / Compress / Optimize) can produce something from it. Extract
    Audio (MP3 out) and remove-audio-only (a ``-c:v copy`` stream copy) cannot.
    """
    plan = plan or {}
    if plan.get("output_ext") != ".mp4":
        return False
    applied = plan.get("applied") or []
    return any(key in applied for key in _BULK_PHOTO_ACTIONS)


def _bulk_audio_supported(plan: dict | None) -> bool:
    """Whether an audio input can run this resolved plan.

    Extract Audio is the one plan with audio to work with: it re-encodes the
    file's own stream to MP3. Every other plan is a *video* encode - Convert,
    Compress and Optimize write a video stream, and Remove Audio would take the
    only stream the file has - so an audio file in one of those is skipped and
    reported instead of being queued to produce a video-less MP4 or nothing at
    all.

    The mirror of :func:`_bulk_photo_supported`, for the same reason: one batch
    can hold both kinds, and what a plan can produce is a property of the plan,
    not of the file it happens to be handed.
    """
    plan = plan or {}
    return plan.get("output_ext") == ".mp3"


def _read_bulk_settings(user_id, session: dict | None) -> dict:
    """Read the bulk settings the same way Apply does (settings store, else session).

    Reading and writing through one pair keeps the menu, the toggles, the quality
    pickers and Apply from ever looking at different stores.
    """
    try:
        if user_settings:
            return user_settings.get_user_settings(user_id) or {}
        return (session or {}).get("bulk_settings") or {}
    except Exception:
        logger.exception("Failed to read bulk settings for %s", user_id)
        return {}


def _bulk_item_key(item: dict) -> object:
    """Stable identity for a collected bulk file (Telegram file id preferred)."""
    return item.get("id") or item.get("file_unique_id") or item.get("path")


def _bulk_entry_key(entry) -> str | None:
    """Identity for one collected entry, as a string, for resume bookkeeping.

    Survives a restart, because it is the Telegram file id rather than anything
    process-local: that is what lets the next Apply tell which files an
    interrupted run had already finished.
    """
    try:
        if isinstance(entry, dict):
            key = _bulk_item_key(entry)
            return str(key) if key else None
        text = str(entry or "").strip()
        return text or None
    except Exception:
        return None


# Tokens a release appends to a subtitle's name to say which track it is:
# ``clip.en.srt``, ``clip.en.forced.srt``. They are dropped so the loose name
# still pairs with ``clip.mp4``; the exact name is always tried first.
_SUBTITLE_LANG_TOKENS = frozenset(
    {
        "en",
        "eng",
        "english",
        "ar",
        "ara",
        "arabic",
        "fr",
        "fre",
        "fra",
        "french",
        "es",
        "spa",
        "spanish",
        "de",
        "ger",
        "deu",
        "german",
        "it",
        "ita",
        "italian",
        "ru",
        "rus",
        "russian",
        "tr",
        "tur",
        "turkish",
        "pt",
        "por",
        "portuguese",
        "nl",
        "dut",
        "nld",
        "dutch",
        "pl",
        "pol",
        "polish",
        "sv",
        "swe",
        "swedish",
        "ja",
        "jpn",
        "japanese",
        "ko",
        "kor",
        "korean",
        "zh",
        "chi",
        "zho",
        "chinese",
        "hi",
        "hin",
        "hindi",
        "fa",
        "per",
        "fas",
        "persian",
        "ur",
        "urd",
        "urdu",
        "he",
        "heb",
        "hebrew",
        "forced",
        "sdh",
        "cc",
        "full",
    }
)


def _subtitle_name_keys(name) -> tuple[str, str]:
    """Two comparable keys for a media or subtitle name: exact, and loose.

    A batch usually arrives as ``clip.mp4`` beside ``clip.srt``, and sometimes as
    ``clip.en.srt``; both describe the same clip, so the loose key drops a
    trailing language/flag token. The exact key is tried first, so a batch that
    does spell the language out still pairs precisely and ``clip.en`` never pairs
    with ``clip.fr`` before ``clip.en`` has been considered.

    Deliberately preserved: the ``(1)``/``(2)`` copy marker. A user's two
    exports of the same title differ only by that marker, and collapsing it would
    make both videos match the first subtitle.
    """
    stem = os.path.splitext(os.path.basename(str(name or "")))[0].strip().lower()
    stem = re.sub(r"\s+", " ", stem)
    if not stem:
        return "", ""
    parts = stem.split(".")
    loose = list(parts)
    while len(loose) > 1 and loose[-1].strip() in _SUBTITLE_LANG_TOKENS:
        loose.pop()
    return stem, ".".join(loose)


def _bulk_display_name(file_info: dict | None) -> str:
    """Short, human label for one batch entry in the per-file Apply summary."""
    info = file_info or {}
    name = info.get("name") or os.path.basename(str(info.get("path") or "")) or str(info.get("id") or "file")
    name = str(name)
    if len(name) > _BULK_NAME_MAX:
        stem, ext = os.path.splitext(name)
        keep = max(1, _BULK_NAME_MAX - len(ext) - 1)
        name = f"{stem[:keep]}…{ext}" if ext else f"{name[: _BULK_NAME_MAX - 1]}…"
    return name


def _batch_stop_markup(batch_id):
    """The one button a running apply needs, or None when there is no batch."""
    if not batch_id:
        return None
    try:
        return InlineKeyboardMarkup([[InlineKeyboardButton("⏹️ Stop batch", callback_data=f"batch_cancel:{batch_id}")]])
    except Exception:
        return None


def _batch_forward_stop_markup(run_key):
    """The one button a running batch forward needs, or None when there is no run."""
    if not run_key:
        return None
    try:
        return InlineKeyboardMarkup(
            [[InlineKeyboardButton("⏹️ Stop forward", callback_data=f"batch_forward_cancel:{run_key}")]]
        )
    except Exception:
        return None


# A job status/message pair as the stage it represents in the chat. Keyed off the
# worker's own vocabulary (see workers/ffmpeg_worker.py and run_ffmpeg) so the
# apply never has to know which worker is running the file.
def _batch_member_stage(info: dict | None) -> tuple[str, str]:
    """``(emoji, stage)`` for one member, from its job hash."""
    data = info or {}
    status = str(data.get("status") or "queued").strip().lower()
    message = str(data.get("message") or "").strip()
    progress = str(data.get("progress") or "0").strip()
    low = f"{status} {message}".lower()
    if status in ("done", "completed"):
        return "✅", "delivered"
    if status in ("error", "failed"):
        return "❌", message or "failed"
    if status in ("cancelled", "canceled"):
        return "⏹️", "stopped"
    if "upload" in low or "sending" in low:
        return "📤", f"Sending to Telegram — {progress}%"
    if "encod" in low:
        return "🎬", f"Encoding — {progress}%"
    if "waiting" in low:
        return "⏳", message or "waiting for the worker"
    if "fetch" in low or "download" in low or "storag" in low:
        # A resumed transfer says where it picked up, so a line that opens at
        # 62% reads as a resume rather than as a bar that was already there.
        origin = ""
        if "resuming from" in low:
            origin = message.rsplit("resuming from", 1)[1].strip().split("%", 1)[0].strip()
        if progress not in ("", "0", "0.0"):
            if origin:
                return "⬇️", f"Fetching source from storage — {progress}% (resumed from {origin}%)"
            return "⬇️", f"Fetching source from storage — {progress}%"
        if origin:
            return "⬇️", f"Fetching source from storage — resuming from {origin}%"
        return "⬇️", "Fetching source from storage"
    if status == "queued":
        return "⏳", "queued"
    return "🔄", message or status


def _batch_member_text(batch_id, index, total, name, info: dict | None = None) -> str:
    """The apply's whole message while one file is being fetched, coded and sent.

    One apply shows one message. The pipeline's download progress, the worker's
    queueing, its encode percentage and the delivery all render here, so a 29-file
    batch adds no per-file messages to the chat: the result the worker delivers is
    the only new message a member produces.
    """
    emoji, stage = _batch_member_stage(info)
    head = f"▶️ Batch `{batch_id}`\n" if batch_id else ""
    try:
        label = f"File {int(index)} of {int(total)} — {name}" if index and total else str(name or "")
    except (TypeError, ValueError):
        label = str(name or "")
    body = f"{label}\n{emoji} {stage}" if label else f"{emoji} {stage}"
    return f"{head}{body}\nConversions run one file at a time — each result arrives as its job finishes."


def _bulk_batch_lines(entries, limit: int = 12) -> list[str]:
    """Numbered ``name · type`` lines describing the queued batch.

    Names are HTML-escaped because the menu is rendered with ``parse_mode=HTML``
    and a filename is user-supplied text.
    """
    lines = []
    for index, entry in enumerate(list(entries or [])[:limit], start=1):
        item = _normalize_bulk_item(entry)
        if item is None:
            continue
        kind = str(item.get("type") or "file")
        lines.append(f"{index}. {html.escape(_bulk_display_name(item))} · {html.escape(kind)}")
    remaining = max(0, len(entries or []) - limit)
    if remaining:
        lines.append(f"… +{remaining} more")
    return lines


def _bulk_slideshow_music(entries):
    """The first queued audio entry — used as the slideshow's background music."""
    for entry in entries or []:
        item = _normalize_bulk_item(entry)
        if item is not None and item.get("type") == "audio":
            return item
    return None


def _archive_selection(entries) -> list[dict]:
    """The batched files an archive will hold, normalized and de-duplicated.

    Create Archive reads what *this batch* staged - the same source Apply Bulk
    reads - and normalizes each entry the same way, so the summary the user
    confirms and the files the worker packs cannot disagree about what goes in.

    It used to pack every ``{user_id}_*`` file sitting in the output directory
    instead, which is whatever the account happened to produce, not what the
    user was working on.
    """
    selection: list[dict] = []
    for item in entries or []:
        entry = _normalize_bulk_item(item)
        if entry is not None and entry not in selection:
            selection.append(entry)
    return selection


def _archive_total_bytes(selection) -> int:
    """Sum of the member sizes that are known, so the total is a floor.

    A member whose size was never stated (a bare path, or an entry Telegram gave
    no ``file_size`` for) is left out rather than guessed at, so the summary
    never claims a number it cannot back.
    """
    total = 0
    for entry in selection or []:
        try:
            size = int((entry or {}).get("size") or 0)
        except (TypeError, ValueError):
            size = 0
        if size > 0:
            total += size
    return total


def _archive_size_label(total_bytes) -> str:
    """``1536`` -> ``"1.5 KB"``; a zero/unknown total reads ``"unknown"``."""
    try:
        value = float(total_bytes or 0)
    except (TypeError, ValueError):
        return "unknown"
    if value <= 0:
        return "unknown"
    for unit, factor in (("GB", 1024**3), ("MB", 1024**2), ("KB", 1024)):
        if value >= factor:
            return f"{value / factor:.1f} {unit}"
    return f"{int(value)} B"


def _sanitize_archive_name(raw: object) -> str:
    """A safe archive *stem* from what the user typed, or "" when unusable.

    The name becomes a delivered filename, so it is reduced to one path segment
    of plain characters: a separator, an extension or a control character the
    user typed is dropped rather than allowed to shape a path or double the
    ``.zip`` the delivery adds. Empty means the caller asks again.
    """
    text = str(raw or "").strip().replace("\\", "/")
    # Split the path by hand rather than with ``os.path.basename``: on Windows a
    # ":" reads as a drive separator, so the same typed name would lose a
    # different prefix there than it does on the Linux host that serves it.
    stem = text.rsplit("/", 1)[-1]
    if stem.lower().endswith(".zip"):
        stem = stem[:-4]
    cleaned = "".join(ch for ch in stem if ch.isprintable() and ch not in '%:/\\*?"<>|')
    cleaned = " ".join(cleaned.split()).strip("._ ")
    return cleaned[:80]


def _archive_default_name(selection) -> str:
    """The name offered when the user does not type one: the first file's stem.

    The archive used to be named this way unconditionally; keeping it as the
    default preserves the old behaviour for anyone who wants it, while asking
    once gives everyone else a name of their own.
    """
    if not selection:
        return "media_archive"
    stem = os.path.splitext(_bulk_display_name(selection[0]))[0]
    return f"{stem or 'media'}_archive"


def _archive_name_prompt_text(selection, default_name: str, part_value=None, *, cap_bytes=0) -> str:
    """The prompt that asks for the archive's name, before the summary.

    It also states the current part-size setting, because how the archive will be
    split is part of deciding its name - and the 📐 button beside it opens the
    picker for that setting without leaving the flow.
    """
    lines = _bulk_batch_lines(selection)
    total_bytes = _archive_total_bytes(selection)
    total = _archive_size_label(total_bytes)
    parts = archive_split.estimate_parts(part_value, total_bytes, cap_bytes)
    part_line = f"Part size: <b>{archive_split.label(part_value)}</b>"
    if parts and parts > 1:
        part_line += f" — about {parts} volumes"
    return (
        "📦 <b>Create Archive</b>\n\n"
        f"Ready to pack <b>{len(selection)}</b> file(s) from this batch:\n"
        + "\n".join(lines)
        + f"\n\nTotal size: {total}\n"
        + part_line
        + "\n\n"
        "Send a name for the archive (letters, numbers, spaces). For example:\n"
        f"<code>{html.escape(default_name)}</code>\n\n"
        "Or press <b>✅ Use default name</b> below."
    )


def _archive_summary_text(selection, name: str, part_value=None, *, cap_bytes=0) -> str:
    """The summary the user confirms, for a batch, its name and the part size.

    The part line comes from the user's setting (``archive_part``), so what the
    summary promises about volumes is what the worker's split will actually do.
    """
    lines = _bulk_batch_lines(selection)
    total_bytes = _archive_total_bytes(selection)
    total = _archive_size_label(total_bytes)
    parts = archive_split.estimate_parts(part_value, total_bytes, cap_bytes)
    part_line = f"Parts: <b>{archive_split.label(part_value)}</b>"
    if parts and parts > 1:
        part_line += f" — about {parts} volumes"
    return (
        "📦 <b>Create Archive</b>\n\n"
        f"Name: <b>{html.escape(name)}.zip</b>\n" + part_line + "\n"
        f"Ready to pack <b>{len(selection)}</b> file(s) from this batch:\n"
        + "\n".join(lines)
        + f"\n\nTotal size: {total}\n"
        "Files are packed one at a time, so memory stays flat no matter how large "
        "the archive gets.\n"
        "A split archive is delivered as .001/.002 parts — download every part and "
        "open the first.\n"
        "Packing clears the batch.\n"
        "Change the part size with 📐 below (or in /usersettings → Batch).\n\n"
        "Pack these into a ZIP?"
    )


def _bulk_type_for_name(name) -> str | None:
    """The batch type a filename's extension implies, or None when unknown.

    A merge-list entry can arrive with no ``type`` at all, and every combination
    decision in the batch reads one: the photo guard, the audio guard, and the
    extract-audio gate. An entry without a kind is not guarded, so an audio file
    under Extract Audio was fetched and re-encoded even when it already carried
    the bitrate asked for, and a photo never joined the slideshow.
    """
    ext = os.path.splitext(str(name or ""))[1].lower()
    if ext in _IMAGE_EXTS:
        return "photo"
    if ext in _VIDEO_EXTS:
        return "video"
    if ext in _AUDIO_EXTS:
        return "audio"
    return None


def _normalize_bulk_item(item):
    """Coerce a bulk/merge list entry to the file-dict shape Apply expects.

    Entries reach the list two ways: auto-collected sends and album photos store
    dicts, while the merge menu's "Add File" button stores a bare path string -
    and an older session's dict may carry no ``type``. A kind is inferred from
    the name and written *in place* when one is missing, so the guards and the
    slideshow grouping see the file for what it is. In place rather than a copy:
    the apply consumes the slideshow's inputs by object identity (``id(f)``), so
    a copy would leave the same file in the loop *and* in the slideshow.
    """
    if isinstance(item, dict):
        if not item.get("type"):
            inferred = _bulk_type_for_name(item.get("name") or item.get("path"))
            if inferred:
                item["type"] = inferred
        return item
    if isinstance(item, str) and item:
        name = os.path.basename(item)
        entry = {"path": item, "id": name, "name": name}
        inferred = _bulk_type_for_name(name)
        if inferred:
            entry["type"] = inferred
        return entry
    return None


def _bulk_failure_reason(exc: BaseException) -> str:
    """Condense a bulk fetch failure into the few words the user needs.

    The per-file summary used to say only "could not fetch" for every outcome,
    which hid whether the file was too large for the Bot API, whether the
    userbot or relay fallback failed, or whether Telegram throttled us. Those
    have completely different fixes, so the reason belongs in the message the
    user already reads.
    """
    text = str(exc or "").strip()
    lowered = text.lower()
    if "too big" in lowered or "exceeds" in lowered:
        return "too large for the Bot API"
    if "cancel" in lowered:
        return "stopped"
    if "relay" in lowered:
        return "relay group failed"
    if "userbot" in lowered:
        return "userbot download failed"
    if "flood" in lowered or "too many requests" in lowered or "retryafter" in lowered:
        return "Telegram rate limit"
    if "timeout" in lowered or "timed out" in lowered:
        return "timed out"
    return (text[:60] or "download failed").replace("\n", " ")


def _register_bulk_file(session: dict | None, file_info: dict | None) -> bool:
    """Auto-collect a just-sent file for the next bulk Apply.

    Idempotent per file id and capped at ``_BULK_LIST_LIMIT`` so re-sending the
    same file does not process it twice. Returns True when newly collected.
    """
    if session is None or not isinstance(file_info, dict):
        return False
    try:
        queue = session.setdefault("bulk_list", [])
        key = _bulk_item_key(file_info)
        if not key:
            return False
        for item in queue:
            if isinstance(item, dict) and _bulk_item_key(item) == key:
                return False
        if len(queue) >= _BULK_LIST_LIMIT:
            # The cap is a hard limit on one apply, and silently dropping the
            # oldest file is the sort of thing a user only discovers by counting.
            # Name what was dropped; the bulk menu warns about the cap as well.
            _dropped = queue.pop(0)
            logger.warning(
                "bulk: batch is full (%d files); dropped the oldest entry %s",
                _BULK_LIST_LIMIT,
                _bulk_display_name(_dropped) if isinstance(_dropped, dict) else _dropped,
            )
        queue.append(file_info)
        return True
    except Exception:
        logger.exception("Failed to register file for bulk processing")
        return False


def _user_audio_bitrate(user_id) -> str:
    """The audio bitrate the user set in /usersettings, or the 128k default.

    Read from the settings store rather than the current file: the preference
    tells a conversion what quality to use when nothing was picked for the file
    itself, which is the whole point of the setting.
    """
    try:
        if user_settings:
            return _sanitize_audio_bitrate(user_settings.get_user_setting(user_id, "audio_bitrate"))
    except Exception:
        logger.debug("handlers: could not read the audio bitrate preference for %s", user_id)
    return _DEFAULT_AUDIO_BITRATE


def _format_picker_prompt(title: str, media_type: str, current_file: dict | None, user_id) -> str:
    """The text above the format picker, naming the constant the button works under.

    An audio target is encoded at the bitrate the settings menu chose (or the
    file's own pick), so the picker states it: the button listens to
    /usersettings, and the user can see which value is in force before choosing a
    target. The video picker has no such constant and reads as it always did.
    """
    text = f"🔄 **{title}**\nSelect target format:"
    if media_type == "audio":
        text += (
            f"\n🎚️ Audio bitrate: **{_effective_audio_bitrate(current_file, user_id)}**"
            f" ({_audio_bitrate_source(current_file)})"
        )
    return text


def _effective_audio_bitrate(
    current_file: dict | None,
    user_id,
    *,
    override=None,
    default: str = _DEFAULT_AUDIO_BITRATE,
) -> str:
    """The bitrate an audio conversion runs with, the settings menu first.

    One resolver every audio entry point names, so no button carries an idea of
    its own about the quality: the file's own pick when the user made one,
    otherwise the value /usersettings stores (``_user_audio_bitrate``), otherwise
    the shared default. The menus and the encoders both read it, which is what
    keeps the number a picker marks and the number ffmpeg is given the *same* one
    - a 64k chosen in the settings menu reaches the audio converter, Video To
    Audio, Normalize and Adjust Bitrate alike.
    """
    return _sanitize_audio_bitrate(
        override or (current_file or {}).get("audio_bitrate") or _user_audio_bitrate(user_id),
        default=default,
    )


def _audio_bitrate_source(current_file: dict | None) -> str:
    """Where the bitrate a menu is about to state came from.

    A value that is only on *this file* is a different thing from the preference
    the user set in /usersettings, so the menus say which one is in force instead
    of attributing a per-file pick to the settings panel.
    """
    if _sanitize_audio_bitrate((current_file or {}).get("audio_bitrate"), default=""):
        return "set for this file"
    return "from /usersettings"


def _remember_audio_bitrate(update, bitrate: str) -> bool:
    """Store a chosen bitrate as the user's audio-bitrate setting.

    A bitrate picked anywhere - the audio bitrate picker, its Custom prompt, the
    video -> MP3 quality picker - is a *setting* the converters fall back to, not a
    one-shot argument: it is kept so the next conversion without a quality of its
    own uses it, and so every picker can show it back (a custom value has no preset
    button to mark, so it is read back on the Custom row as ``✅ Custom: 64k``).

    Returns True when it was stored. Never raises: a settings store that is down
    must not fail the conversion the user actually asked for.
    """
    user_id = getattr(getattr(update, "effective_user", None), "id", None)
    value = _sanitize_audio_bitrate(bitrate, default="")
    if not user_id or not value or not user_settings:
        return False
    try:
        user_settings.set_user_setting(user_id, "audio_bitrate", value)
        return True
    except Exception:
        logger.debug("handlers: could not store the audio bitrate preference for %s", user_id)
        return False


def _user_compress_crf(user_id) -> int:
    """The compress quality the user set in /usersettings, or the default CRF.

    Stored under the same key the bulk picker writes (``COMPRESS_QUALITY_KEY``),
    because the panel and the bulk menu are two views of one preference - so this
    is the value the next bulk Compress uses when nothing else was picked.
    """
    try:
        if user_settings:
            return _sanitize_bulk_crf(user_settings.get_user_setting(user_id, COMPRESS_QUALITY_KEY))
    except Exception:
        logger.debug("handlers: could not read the compress quality preference for %s", user_id)
    return _BULK_COMPRESS_CRF_DEFAULT


def _user_optimize_preset(user_id) -> str:
    """The optimize preset the user set in /usersettings, or the default one."""
    try:
        if user_settings:
            return _sanitize_bulk_preset(user_settings.get_user_setting(user_id, OPTIMIZE_PRESET_KEY))
    except Exception:
        logger.debug("handlers: could not read the optimize preset preference for %s", user_id)
    return _BULK_OPTIMIZE_DEFAULT


def _user_slideshow_seconds(user_id) -> float:
    """The slideshow length the user set in /usersettings, or the default.

    Same key the bulk picker writes (``SLIDESHOW_SECONDS_KEY``): the panel and
    the bulk menu are two views of one preference.
    """
    try:
        if user_settings:
            return _sanitize_bulk_slideshow_seconds(user_settings.get_user_setting(user_id, SLIDESHOW_SECONDS_KEY))
    except Exception:
        logger.debug("handlers: could not read the slideshow preference for %s", user_id)
    return _BULK_SLIDESHOW_SECONDS


def _user_bulk_extract_bitrate(user_id) -> str:
    """The batch extraction bitrate the user set in /usersettings, or the default."""
    try:
        if user_settings:
            return _sanitize_bulk_extract_bitrate(user_settings.get_user_setting(user_id, BULK_EXTRACT_BITRATE_KEY))
    except Exception:
        logger.debug("handlers: could not read the batch extract bitrate preference for %s", user_id)
    return _BULK_EXTRACT_BITRATE_DEFAULT


def _user_archive_part(user_id) -> str:
    """The archive part-size preference the user set, normalized to a stored value.

    Read at each Create Archive so the panel's choice and the packed ZIP's split
    are the same setting, and a value an older build wrote cannot reach the
    splitter as something it does not understand.
    """
    try:
        if user_settings:
            return archive_split.normalize(user_settings.get_user_setting(user_id, "archive_part"))
    except Exception:
        logger.debug("handlers: could not read the archive part-size preference for %s", user_id)
    return archive_split.DEFAULT_VALUE


def _user_upload_mode(user_id) -> str:
    """How the user wants videos delivered: playable media or a document."""
    try:
        if user_settings:
            mode = str(user_settings.get_user_setting(user_id, "upload_mode") or "").strip().lower()
            if mode in _UPLOAD_MODES:
                return mode
    except Exception:
        logger.debug("handlers: could not read the upload mode preference for %s", user_id)
    return _UPLOAD_MODE_VIDEO


def _write_bulk_setting(user_id, session: dict | None, key: str, value) -> None:
    """Persist one bulk setting next to the toggles (settings store or session)."""
    try:
        if user_settings:
            user_settings.set_user_setting(user_id, key, value)
        elif session is not None:
            session.setdefault("bulk_settings", {})[key] = value
    except Exception:
        logger.exception("Failed to persist bulk setting %s", key)


def _format_seconds_to_hhmmss(sec: float) -> str:
    h = int(sec // 3600)
    m = int((sec % 3600) // 60)
    s = sec % 60
    # keep millisecond precision when present
    if abs(s - int(s)) > 0:
        return f"{h:02d}:{m:02d}:{s:06.3f}"
    else:
        return f"{h:02d}:{m:02d}:{int(s):02d}"


# Optional ffmpeg-python binding (best-effort)
try:
    import ffmpeg
except Exception:
    ffmpeg = None

# Probe helper for durations
try:
    from utils.ffmpeg_runner import probe_duration
except Exception:
    probe_duration = None

# Optional MongoDB model (best-effort import)
try:
    from models import MediaConversionModel
except Exception:
    MediaConversionModel = None

# Conversation states
SELECT_TIME, SELECT_RESOLUTION, SELECT_BITRATE, MERGE_FILES, CUSTOM_INPUT = range(5)


class EnhancedMediaHandler:
    # A class-level default so an instance that never ran ``__init__`` (a stub in a
    # test, a restored object) still has somewhere to keep its session writes.
    _session_writes: set = set()

    def __init__(self, max_concurrent_conversions: int = 5):
        if ExtendedMediaConverter is None:
            raise ImportError("ExtendedMediaConverter not available")
        self.converter = ExtendedMediaConverter()
        self.user_sessions: dict[int, dict] = {}
        self.session_timeouts: dict[int, asyncio.TimerHandle] = {}
        self.db_model = None  # Optional MongoDB model
        self._session_timeout_seconds = 3600  # 1 hour inactivity timeout

        # Concurrency limiter for conversions
        self.conversion_semaphore = asyncio.Semaphore(max_concurrent_conversions)
        self._max_conversions = max_concurrent_conversions
        self.active_conversions: dict[int, str] = {}  # user_id -> task_name
        self._active_conversion_count: dict[int, int] = {}  # user_id -> running count
        # Telemetry for malformed callbacks
        self.bad_callback_counts: dict[str, int] = {}
        # In-flight background session writes, kept referenced until they finish.
        self._session_writes = set()

        # Ensure session persistence directory exists for multi-worker setups
        self._session_store_dir = os.path.join(os.path.dirname(__file__), "storage", "temp_sessions")
        try:
            os.makedirs(self._session_store_dir, exist_ok=True)
        except Exception:
            # Best-effort; continue if cannot create
            logger.debug("Could not create session store dir: %s", self._session_store_dir)

        # Redis cache for media analysis, user preferences, and file metadata
        self._cache = None
        try:
            if get_cache is not None:
                # asyncio is already imported at module level
                loop = None
                with contextlib.suppress(RuntimeError):
                    loop = asyncio.get_running_loop()
                if loop and loop.is_running():
                    asyncio.ensure_future(self._init_cache())
        except Exception:
            logger.debug("handlers: Redis cache for media analysis, user preferences, and file metadata")

    async def _cleanup_session(self, user_id: int):
        """Cleanup user session asynchronously.

        With concurrent_updates, a handler may still be using this session
        when the inactivity timer fires.  We reschedule if the user has an
        active conversion — the conversion's own timeout handles the real
        cleanup.
        """
        if user_id not in self.user_sessions:
            return

        # A conversion is still running for this user — don't tear down the
        # session out from under it.
        if user_id in self.active_conversions:
            try:
                loop = asyncio.get_running_loop()
                handle = loop.call_later(
                    self._session_timeout_seconds,
                    lambda: asyncio.create_task(self._cleanup_session(user_id)),
                )
                self.session_timeouts[user_id] = handle
            except RuntimeError:
                pass
            return

        session = self.user_sessions[user_id]

        try:
            # Clean temp files
            if "current_file" in session:
                temp_path = session["current_file"].get("path")
                if temp_path and os.path.exists(temp_path):
                    try:
                        os.remove(temp_path)
                        logger.info(f"Cleaned up temp file: {temp_path}")
                    except Exception as e:
                        logger.error(f"Failed to cleanup {temp_path}: {e}")

            # Clean merge list files (entries may be paths, not dicts)
            if "merge_list" in session:
                for file_info in session["merge_list"]:
                    temp_path = file_info.get("path") if isinstance(file_info, dict) else file_info
                    if temp_path and os.path.exists(temp_path):
                        with contextlib.suppress(OSError):
                            os.remove(temp_path)

            # Clean auto-collected bulk files
            if "bulk_list" in session:
                for file_info in session["bulk_list"]:
                    temp_path = file_info.get("path") if isinstance(file_info, dict) else file_info
                    if temp_path and os.path.exists(temp_path):
                        with contextlib.suppress(OSError):
                            os.remove(temp_path)
        finally:
            # Remove session
            if user_id in self.user_sessions:
                del self.user_sessions[user_id]
            if user_id in self.session_timeouts:
                del self.session_timeouts[user_id]

            logger.info(f"Cleaned up session for user {user_id}")

    def _schedule_session_cleanup(self, user_id: int):
        """Schedule automatic cleanup for session."""
        # Cancel existing timer
        if user_id in self.session_timeouts:
            self.session_timeouts[user_id].cancel()

        # Schedule new cleanup
        try:
            loop = asyncio.get_running_loop()
            handle = loop.call_later(
                self._session_timeout_seconds,
                lambda: asyncio.create_task(self._cleanup_session(user_id)),
            )
            self.session_timeouts[user_id] = handle
        except RuntimeError:
            logger.error("Failed to schedule session cleanup - no event loop")

    async def _finalize_media_group(self, user_id: int, media_group_id: str):
        """Called after a short delay to finalize a media_group (album) and add
        its items to the user's merge_list with a single confirmation message.
        """
        try:
            session = self.user_sessions.get(user_id)
            if not session:
                return
            groups = session.setdefault("media_groups", {})
            items = groups.pop(media_group_id, [])
            if not items:
                return

            # Ensure merge_list exists
            if "merge_list" not in session:
                session["merge_list"] = []
            for it in items:
                session["merge_list"].append(it)

            # Persist session
            try:
                self._persist_session(user_id)
            except Exception:
                logger.debug("Could not persist session after finalizing media group")

            # Send a confirmation to the user via direct chat if available
            # We can't access the Update here; best-effort: log the result
            logger.info("Finalized media_group %s for user %s: %d items", media_group_id, user_id, len(items))
        except Exception:
            logger.exception("Failed to finalize media_group %s for user %s", media_group_id, user_id)

    async def _buffer_album_item(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        user_id: int,
        kind: str,
    ) -> bool:
        """Collect an album (media group) item instead of showing a per-file menu.

        Telegram delivers an album as one update per item, so without this a
        10-video album produced ten "registered - choose an action" menus. The
        item is already in the bulk batch (the caller registers every sent file),
        so this only counts it and schedules the album's single announcement.

        Returns True when the item belongs to an album and the caller should skip
        the per-file menu.
        """
        message = getattr(update, "message", None)
        media_group_id = getattr(message, "media_group_id", None)
        if not media_group_id:
            return False

        entry = session.setdefault("album_batch", {}).setdefault(
            media_group_id, {"count": 0, "kinds": set(), "chat_id": None, "bot": None}
        )
        entry["count"] += 1
        entry["kinds"].add(kind)
        entry["chat_id"] = getattr(getattr(message, "chat", None), "id", None) or entry["chat_id"]
        entry["bot"] = getattr(context, "bot", None) or entry["bot"]

        timers = session.setdefault("album_batch_timers", {})
        if media_group_id not in timers:
            try:
                loop = asyncio.get_running_loop()
                timers[media_group_id] = loop.call_later(
                    1.5,
                    lambda: asyncio.create_task(self._flush_album_batch(user_id, media_group_id)),
                )
            except RuntimeError:
                await self._flush_album_batch(user_id, media_group_id)
        return True

    async def _flush_album_batch(self, user_id: int, media_group_id: str):
        """Announce an album once, after Telegram has delivered every item."""
        session = self.user_sessions.get(user_id)
        if not session:
            return
        (session.get("album_batch_timers") or {}).pop(media_group_id, None)
        entry = (session.get("album_batch") or {}).pop(media_group_id, None)
        if not entry or not entry.get("count"):
            return

        try:
            self._persist_session(user_id)
        except Exception:
            logger.debug("Could not persist session after an album batch")

        bot = entry.get("bot")
        chat_id = entry.get("chat_id")
        if bot is None or chat_id is None:
            logger.debug("album batch: no bot/chat to announce %s", media_group_id)
            return

        queued = len(session.get("bulk_list") or [])
        kinds = ", ".join(sorted(entry.get("kinds") or []))
        text = (
            f"➕ Added {entry['count']} {kinds or 'file'} from the album to the batch.\n"
            f"📦 Batch size: {queued}\n"
            "Open /bulkmenu and press ▶️ Apply Bulk when you are ready."
        )
        try:
            await bot.send_message(chat_id=chat_id, text=text)
        except Exception:
            logger.debug("album batch: could not announce %s", media_group_id)

    async def _watch_job_progress(
        self,
        query,
        job_id: str,
        poll_interval: float = 1.0,
        progress_msg=None,
        bot=None,
    ):
        """Background task: poll Redis job hash for progress and update the progress message.

        Args:
            query: A CallbackQuery to edit (required for Cancel button reply_markup).
            job_id: The job ID to poll.
            poll_interval: Seconds between polls.
            progress_msg: Optional Message object to edit instead of the query's message.
                          When provided, the query is still used for the Cancel button reply_markup
                          but the main progress text is edited on progress_msg instead.
        """
        try:
            try:
                from utils.job_queue import get_redis
            except Exception:
                get_redis = None

            if not get_redis:
                logger.debug("_watch_job_progress disabled: get_redis not available")
                return

            try:
                r = await get_redis()
            except Exception as e:
                logger.debug("_watch_job_progress could not connect to redis: %s", e)
                return
            last_text = None
            _hash_missing_since = None  # set while ffmpeg:job:<id> reads back empty

            # ── T14: Subscribe to Redis pub/sub for instant progress updates ──
            #    Falls back to polling when pub/sub is unavailable.
            _pubsub_conn = None
            _pubsub_obj = None
            try:
                _pubsub_conn = await get_redis()
                _pubsub_obj = _pubsub_conn.pubsub()
                await _pubsub_obj.subscribe(f"ffmpeg:progress:{job_id}")
                logger.debug("_watch_job_progress: subscribed to ffmpeg:progress:%s", job_id)
            except Exception:
                _pubsub_obj = None
                logger.debug("_watch_job_progress: pubsub unavailable for %s, using polling", job_id)

            _last_edit_time = [0.0]
            _min_edit_interval = 2.0  # Minimum seconds between Telegram edits
            _terminal_pending_since = None  # set once a terminal status is being retried

            # Several watchers (this one per job, the batch member watcher, the
            # big-file pipeline) can render onto the same message. The coalescer
            # keeps them from stacking their edits into Telegram's per-chat limit;
            # the gate stops us calling at all while a flood window is open.
            from utils.rate_limiter import telegram_edit_coalescer, telegram_flood_gate

            _edit_chat_id, _edit_message_id = _edit_target_ids(query, progress_msg)
            _flood_scope = telegram_flood_gate.scope_for_chat(_edit_chat_id)

            async def _edit(text, force: bool = False, **kwargs) -> bool:
                """Edit either progress_msg or the callback query message.

                Throttled to avoid hitting Telegram's429 rate limit.
                Handles RetryAfter (429), BadRequest, and network errors.

                ``force`` bypasses the pacing so a terminal status always lands.

                Returns True when the message is showing ``text`` afterwards - a
                dropped edit has to be distinguishable, because a terminal status
                nobody wrote is the difference between a finished job and a
                progress bar frozen at 40%.
                """
                from telegram.error import RetryAfter as _RetryAfter

                if telegram_edit_coalescer.should_skip(
                    _edit_chat_id, _edit_message_id, text, _min_edit_interval, force=force
                ):
                    # Either this message was just edited, or it already shows this
                    # text; only the second one means nothing is left to do.
                    return telegram_edit_coalescer.shows(_edit_chat_id, _edit_message_id, text)
                if await telegram_flood_gate.should_drop_inline(_flood_scope):
                    return False  # Telegram has stopped accepting writes to this chat

                now = time.time()
                if not force and (now - _last_edit_time[0]) < _min_edit_interval:
                    return False  # Skip this edit to avoid429
                _last_edit_time[0] = now
                if progress_msg:
                    try:
                        await progress_msg.edit_text(text, **kwargs)
                        telegram_edit_coalescer.record(_edit_chat_id, _edit_message_id, text)
                        return True
                    except _RetryAfter as e:
                        _left = await telegram_flood_gate.note(getattr(e, "retry_after", None) or 5, _flood_scope)
                        logger.warning("_edit:429 on progress_msg, window=%.0fs", _left)
                        if _left <= telegram_flood_gate.inline_max:
                            await asyncio.sleep(_left + 0.5)
                        _last_edit_time[0] = time.time()  # reset throttle after wait
                        return False
                    except BadRequest:
                        # "Message is not modified" and friends: the text is there.
                        return True
                    except Exception:
                        logger.debug("_edit: progress_msg edit failed")
                        return False
                else:
                    _result = await self.safe_edit(query, text, **kwargs)
                    if _result is not None:
                        telegram_edit_coalescer.record(_edit_chat_id, _edit_message_id, text)
                        return True
                    return False

            while True:
                try:
                    # T14: Try pubsub first for near-instant wake-up; fall back to polling sleep
                    if _pubsub_obj is not None:
                        try:
                            _ps_msg = await _pubsub_obj.get_message(
                                ignore_subscribe_messages=True, timeout=poll_interval
                            )
                            # If a pubsub message arrives, poll the hash for fresh data immediately
                            # (the message itself is just a progress update; the hash has full state)
                            if _ps_msg and _ps_msg.get("data"):
                                pass  # Fall through to hgetall below
                        except Exception:
                            pass
                    else:
                        await asyncio.sleep(poll_interval)

                    data = await r.hgetall(f"ffmpeg:job:{job_id}")
                    # hgetall returns bytes keys/values when using aioredis
                    if not data:
                        # The hash is the only thing this watcher reads, so once it
                        # is gone there is nothing left to render and polling it
                        # forever just holds a Redis connection per user. That is
                        # reachable now that a deferred delivery keeps a job
                        # ``processing`` for hours: the hash can expire underneath
                        # the watcher, and it must give up rather than spin.
                        if _hash_missing_since is None:
                            _hash_missing_since = time.time()
                        elif (time.time() - _hash_missing_since) > _WATCH_JOB_MISSING_MAX_SECONDS:
                            logger.debug(
                                "_watch_job_progress: job %s hash is gone; stopping the watcher",
                                job_id,
                            )
                            break
                        await asyncio.sleep(poll_interval)
                        continue
                    _hash_missing_since = None
                    # decode
                    info = {
                        k.decode() if isinstance(k, bytes) else k: v.decode() if isinstance(v, bytes) else v
                        for k, v in data.items()
                    }
                    status = info.get("status")
                    progress = info.get("progress")
                    message = info.get("message") or ""
                    batch_id = info.get("batch_id")

                    # Phase-aware emoji prefix based on the message content
                    _emoji = "🔄"
                    _msg_lower = (message or "").lower()
                    if "upload" in _msg_lower or "sending" in _msg_lower:
                        _emoji = "📤"
                    elif "convert" in _msg_lower or "process" in _msg_lower or "ffmpeg" in _msg_lower:
                        _emoji = "🎬"
                    elif "done" in _msg_lower or "delivered" in _msg_lower:
                        _emoji = "✅"
                    elif "error" in _msg_lower or "fail" in _msg_lower:
                        _emoji = "❌"
                    elif "cancel" in _msg_lower or _msg_lower == "cancelled":
                        _emoji = "⏹️"
                    batch_line = f"\nBatch: `{batch_id}` (use /cancelbatch to stop)" if batch_id else ""
                    text = f"{_emoji} Job {job_id} — {status or 'processing'}\nProgress: {progress or '0'}%\n{message}{batch_line}"
                    # Build an inline keyboard with Cancel and an optional Progress (web) link
                    status_url = None
                    try:
                        web_base = os.environ.get("WEB_UPLOAD_URL") or os.environ.get("WEBAPP_URL")
                        if web_base:
                            # strip common upload suffixes if present
                            for suf in ("/upload", "/upload/", "/flask/upload", "/flask/upload/"):
                                if web_base.endswith(suf):
                                    web_base = web_base[: -len(suf)]
                                    break
                            web_base = web_base.rstrip("/")
                            # The Web UI can attach to an existing job when it
                            # receives that job's capability. The job id alone
                            # is not a credential.
                            from urllib.parse import urlencode

                            from utils.job_access import JOB_CAPABILITY_PARAM, issue_job_token

                            _capability = await issue_job_token(job_id)
                            if _capability:
                                status_url = (
                                    f"{web_base}/?{urlencode({'track': job_id, JOB_CAPABILITY_PARAM: _capability})}"
                                )
                    except Exception:
                        logger.exception("_watch_job_progress could not create Web UI link for job %s", job_id)
                        status_url = None

                    if status_url:
                        kb = InlineKeyboardMarkup(
                            [
                                [
                                    InlineKeyboardButton("📊 Progress", url=status_url),
                                    InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}"),
                                ]
                            ]
                        )
                    else:
                        kb = InlineKeyboardMarkup(
                            [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]]
                        )
                    _terminal = status in ("done", "error", "cancelled")
                    # Only claim the text once the message really shows it: a dropped
                    # edit that advanced last_text would never be retried, and the
                    # user would keep the stale one.
                    if text != last_text and await _edit(text, force=_terminal, reply_markup=kb):
                        last_text = text

                    if _terminal:
                        if last_text == text:
                            break
                        # The terminal status was swallowed (a flood window is
                        # open on this chat). Keep polling so it lands when the
                        # window closes, bounded so a day-long penalty cannot pin
                        # this task forever.
                        if _terminal_pending_since is None:
                            _terminal_pending_since = time.time()
                        elif (time.time() - _terminal_pending_since) > _FLOOD_TERMINAL_MAX_WAIT_SECONDS:
                            logger.warning(
                                "Job %s finished but its final message could not be written "
                                "(Telegram flood control on this chat); leaving the last one",
                                job_id,
                            )
                            break

                except Exception:
                    logger.debug("Error polling job hash for %s", job_id)
                await asyncio.sleep(poll_interval)

            # final fetch for output or error
            try:
                data = await r.hgetall(f"ffmpeg:job:{job_id}")
                info = (
                    {
                        k.decode() if isinstance(k, bytes) else k: v.decode() if isinstance(v, bytes) else v
                        for k, v in data.items()
                    }
                    if data
                    else {}
                )
                status = info.get("status")
                output = info.get("output")
                if status == "done" and output:
                    display_output = output
                    try:
                        # Only generate and display a presigned URL if explicit link delivery is enabled.
                        send_link = config.ENABLE_LINK_SEND
                        if send_link and not (str(output).startswith("http://") or str(output).startswith("https://")):
                            try:
                                from utils.storage import get_storage_backend

                                backend = await get_storage_backend()
                            except Exception:
                                backend = None
                            if backend is not None:
                                try:
                                    presigned = await backend.generate_presigned_get(output)
                                    if presigned:
                                        display_output = presigned
                                except Exception:
                                    logger.debug("handlers: operation failed")

                    except Exception:
                        logger.debug("handlers: operation failed")

                    # ── Build a rich result message with video metadata ──
                    _result_parts = ["✅ **Conversion complete!**"]

                    # Try to extract metadata from the Redis job hash first
                    _in_bytes = info.get("in_bytes")
                    _out_bytes = info.get("out_bytes")

                    if _in_bytes:
                        try:
                            _in_mb = int(_in_bytes) / (1024 * 1024)
                            _result_parts.append(f"📥 Input: `{_in_mb:.1f} MB`")
                        except (ValueError, TypeError):
                            pass
                    if _out_bytes:
                        try:
                            _out_mb = int(_out_bytes) / (1024 * 1024)
                            _result_parts.append(f"📤 Output: `{_out_mb:.1f} MB`")
                            # Show size ratio if both sizes are available
                            if _in_bytes:
                                try:
                                    _ratio = int(_out_bytes) / max(int(_in_bytes), 1)
                                    _result_parts.append(f"📊 Ratio: `{_ratio:.2f}x`")
                                except (ValueError, TypeError, ZeroDivisionError):
                                    pass
                        except (ValueError, TypeError):
                            pass

                    # ── T10/T15: Use Redis-stored output metadata (avoids re-running ffprobe) ──
                    _redis_dur = info.get("output_duration")
                    _redis_w = info.get("output_width")
                    _redis_h = info.get("output_height")
                    _redis_vcodec = info.get("output_video_codec")
                    _redis_acodec = info.get("output_audio_codec")
                    _redis_vbitrate = info.get("output_video_bitrate")
                    _redis_fps = info.get("output_fps")

                    _has_redis_meta = bool(_redis_dur and _redis_w and _redis_h)

                    if _has_redis_meta:
                        # Use Redis-stored metadata (no subprocess needed)
                        if _redis_w and _redis_h:
                            _result_parts.append(f"🖥️ Resolution: `{_redis_w}×{_redis_h}`")
                        if _redis_dur:
                            try:
                                _dur_str = _format_seconds_to_hhmmss(float(_redis_dur))
                                _result_parts.append(f"⏱️ Duration: `{_dur_str}`")
                            except (ValueError, TypeError):
                                pass
                        if _redis_vcodec:
                            _result_parts.append(f"🎞️ Video: `{_redis_vcodec}`")
                        if _redis_acodec:
                            _result_parts.append(f"🔊 Audio: `{_redis_acodec}`")
                        if _redis_fps:
                            _result_parts.append(f"⚡ FPS: `{_redis_fps}`")
                        if _redis_vbitrate:
                            try:
                                _vbit_mbps = int(_redis_vbitrate) / 1_000_000
                                _result_parts.append(f"📊 Bitrate: `{_vbit_mbps:.1f} Mbps`")
                            except (ValueError, TypeError):
                                pass
                    else:
                        # ── Fallback: ffprobe the output file for rich metadata ──
                        # Only probe if output is a local path (not a URL)
                        if not str(display_output).startswith("http") and os.path.exists(str(output)):
                            try:
                                import json as _rj
                                import subprocess as _rsp

                                _ffprobe_bin = getattr(config, "FFMPEG_PATH", "ffmpeg").replace("ffmpeg", "ffprobe")

                                def _probe_output():
                                    return _rsp.run(  # noqa: S603  # nosec B603  # literal ffprobe argv list
                                        [
                                            _ffprobe_bin,
                                            "-v",
                                            "quiet",
                                            "-print_format",
                                            "json",
                                            "-show_streams",
                                            "-show_format",
                                            str(output),
                                        ],
                                        capture_output=True,
                                        timeout=15,
                                    )

                                _rp = await asyncio.to_thread(_probe_output)
                                if _rp.returncode == 0:
                                    _probe = _rj.loads(_rp.stdout.decode() or "{}")
                                    _streams = _probe.get("streams", [])
                                    _vcodec = None
                                    _acodec = None
                                    _width = None
                                    _height = None
                                    _duration = None
                                    for s in _streams:
                                        if s.get("codec_type") == "video":
                                            _vcodec = s.get("codec_name", "unknown")
                                            _width = s.get("width")
                                            _height = s.get("height")
                                        elif s.get("codec_type") == "audio":
                                            _acodec = s.get("codec_name", "unknown")
                                    _fmt = _probe.get("format", {})
                                    if _fmt.get("duration"):
                                        with contextlib.suppress(ValueError, TypeError):
                                            _duration = float(_fmt["duration"])

                                    if _width and _height:
                                        _result_parts.append(f"🖥️ Resolution: `{_width}×{_height}`")
                                    if _duration:
                                        _dur_str = _format_seconds_to_hhmmss(_duration)
                                        _result_parts.append(f"⏱️ Duration: `{_dur_str}`")
                                    if _vcodec:
                                        _result_parts.append(f"🎞️ Video: `{_vcodec}`")
                                    if _acodec:
                                        _result_parts.append(f"🔊 Audio: `{_acodec}`")
                            except Exception:
                                logger.debug("handlers: ffprobe metadata extraction failed for result")

                    _result_parts.append(f"📎 Job: `{job_id[:12]}...`")
                    _result_text = "\n".join(_result_parts)
                    await _edit(_result_text)
                elif status == "cancelled":
                    if info.get("cancel_notified"):
                        pass
                    else:
                        await _edit(f"⏹️ Job {job_id} was cancelled.")
                else:
                    await _edit(f"⚠️ Job {job_id} finished with status: {status}")

                try:
                    _queued_chat_id = info.get("queued_message_chat_id")
                    _queued_message_id = info.get("queued_message_id")
                    if _queued_chat_id and _queued_message_id:
                        _queue_bot = bot
                        _msg = getattr(query, "message", None)
                        for _candidate in (
                            _queue_bot,
                            getattr(query, "bot", None),
                            getattr(_msg, "bot", None),
                            getattr(_msg, "_bot", None),
                            getattr(_msg, "_client", None),
                            getattr(getattr(_msg, "chat", None), "bot", None),
                        ):
                            if _candidate is not None:
                                _queue_bot = _candidate
                                break
                        if _queue_bot is None:
                            logger.debug(
                                "handlers: no bot object available to delete queued pipeline notification for %s",
                                job_id,
                            )
                        else:
                            with contextlib.suppress(Exception):
                                await _queue_bot.delete_message(
                                    chat_id=int(_queued_chat_id),
                                    message_id=int(_queued_message_id),
                                )
                except Exception:
                    logger.debug("handlers: failed to delete queued pipeline notification for %s", job_id)
            except Exception:
                logger.debug("handlers: final fetch for output or error")

            # Terminal jobs no longer need their temporary status messages. Delete
            # both the dedicated progress message and the callback message when
            # they are distinct; Telegram BadRequest is harmless if one is gone.
            _messages_to_delete = []
            if progress_msg is not None:
                _messages_to_delete.append(progress_msg)
            _query_message = getattr(query, "message", None)
            if _query_message is not None and _query_message is not progress_msg:
                _messages_to_delete.append(_query_message)
            for _message in _messages_to_delete:
                with contextlib.suppress(Exception):
                    await _message.delete()

            # ── T19: Cleanup pubsub subscription and connections ──
            if _pubsub_obj is not None:
                with contextlib.suppress(Exception):
                    await _pubsub_obj.unsubscribe(f"ffmpeg:progress:{job_id}")
            if _pubsub_conn is not None:
                try:
                    aclose = getattr(_pubsub_conn, "aclose", None)
                    if aclose is not None:
                        await aclose()
                    else:
                        await _pubsub_conn.close()
                except Exception:
                    logger.debug("handlers: pubsub connection cleanup failed")
            try:
                try:
                    aclose = getattr(r, "aclose", None)
                    if aclose is not None:
                        await aclose()
                    else:
                        await r.close()
                except Exception:
                    logger.debug("handlers: operation failed")
            except Exception:
                logger.debug("handlers: operation failed")
        except Exception:
            logger.exception("_watch_job_progress failed for %s", job_id)

    async def _watch_inline_callback_progress(
        self,
        update,
        context,
        callback_data: str,
        operation_task: asyncio.Task,
        finished: asyncio.Event,
        outcome: dict,
    ) -> None:
        """Publish elapsed-time heartbeats for slow callback work, not quick clicks."""
        threshold = max(1.0, float(os.getenv("INLINE_PROGRESS_START_SECONDS", "12")))
        interval = max(1.0, float(os.getenv("INLINE_PROGRESS_INTERVAL_SECONDS", "5")))
        max_runtime = max(60.0, float(os.getenv("INLINE_OPERATION_MAX_SECONDS", "7200")))
        started = time.monotonic()
        job_id = uuid.uuid4().hex
        key = f"ffmpeg:job:{job_id}"
        channel = f"ffmpeg:progress:{job_id}"
        redis = None
        progress_message = None

        try:
            try:
                await asyncio.wait_for(finished.wait(), timeout=threshold)
                return
            except TimeoutError:
                pass

            if finished.is_set():
                return

            from utils.job_queue import get_redis

            redis = await get_redis()
            label = callback_data.replace("_", " ").title()
            initial = {
                "status": "processing",
                "progress": "0",
                "message": f"{label} is running",
                "started_at": str(time.time()),
                "progress_channel": channel,
            }
            initial["job_id"] = job_id
            await redis.hset(key, mapping=initial)
            await redis.expire(key, 86400)

            from urllib.parse import urlencode

            from utils.job_access import JOB_CAPABILITY_PARAM, issue_job_token

            capability = await issue_job_token(job_id)
            web_base = getattr(config, "WEB_UPLOAD_URL", None) or getattr(config, "WEBAPP_URL", None)
            buttons = []
            if web_base and capability:
                url = f"{str(web_base).rstrip('/')}/?{urlencode({'track': job_id, JOB_CAPABILITY_PARAM: capability})}"
                buttons.append(InlineKeyboardButton("📊 Progress", url=url))
            buttons.append(InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}"))
            keyboard = InlineKeyboardMarkup([buttons])

            chat = getattr(update, "effective_chat", None)
            if chat is not None:
                progress_message = await context.bot.send_message(
                    chat_id=chat.id,
                    text=f"⏳ {label} is still processing…",
                    reply_markup=keyboard,
                )

            while not finished.is_set():
                elapsed = int(time.monotonic() - started)
                if elapsed >= max_runtime:
                    outcome["status"] = "error"
                    outcome["message"] = f"Operation timed out after {elapsed}s; processing was stopped."
                    operation_task.cancel()
                    break

                try:
                    cancel = await redis.hget(key, "cancel")
                    if cancel in (b"1", "1", 1):
                        outcome["status"] = "cancelled"
                        outcome["message"] = "Operation cancelled."
                        operation_task.cancel()
                        break
                except Exception:
                    logger.exception("Could not check inline operation cancellation for %s", job_id)

                message = f"{label} is still processing · {elapsed}s elapsed"
                await redis.hset(key, mapping={"status": "processing", "progress": "0", "message": message})
                event = {"status": "processing", "progress": 0, "message": message}
                event["job_id"] = job_id
                await redis.publish(channel, json.dumps(event))
                if progress_message is not None:
                    with contextlib.suppress(Exception):
                        await progress_message.edit_text(f"⏳ {message}", reply_markup=keyboard)
                try:
                    await asyncio.wait_for(finished.wait(), timeout=interval)
                except TimeoutError:
                    continue

            status = outcome.get("status", "done")
            terminal_message = outcome.get("message", "Operation finished")
            await redis.hset(
                key,
                mapping={
                    "status": status,
                    "progress": "100" if status == "done" else "0",
                    "message": terminal_message,
                    "finished_at": str(time.time()),
                },
            )
            event = {
                "status": status,
                "progress": 100 if status == "done" else 0,
                "message": terminal_message,
            }
            event["job_id"] = job_id
            await redis.publish(channel, json.dumps(event))
            if status == "done":
                source_message = getattr(getattr(update, "callback_query", None), "message", None)
                if source_message is None:
                    source_message = getattr(update, "message", None)
                for message in (
                    progress_message,
                    source_message,
                ):
                    if message is not None:
                        with contextlib.suppress(Exception):
                            await message.delete()
            elif progress_message is not None:
                with contextlib.suppress(Exception):
                    await progress_message.edit_text(f"⚠️ {terminal_message}")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Inline callback progress tracker failed for %s", callback_data)
        finally:
            if redis is not None:
                with contextlib.suppress(Exception):
                    close = getattr(redis, "aclose", None)
                    if close is not None:
                        await close()
                    else:
                        await redis.close()

    @staticmethod
    def _callback_needs_inline_progress(callback_data: str) -> bool:
        """Keep watchdogs off menus, remuxes and other normally quick actions.

        A video-format target is a queued conversion, not inline work: the
        handler downloads the source and hands the conversion to a worker, whose
        own watcher reports the real encode percentage. Starting the elapsed-time
        heartbeat for it showed "still processing · Ns elapsed" while the source
        was still downloading, and once the callback returned it deleted the very
        message the job watcher had taken over. Audio targets keep the heartbeat:
        a small file really is encoded in this process.
        """
        if callback_data.startswith("format_"):
            target = callback_data[len("format_") :].lower()
            if target in _QUEUED_VIDEO_FORMAT_TARGETS:
                return False
        if callback_data in {
            "convert_mp3",
            "remove_audio",
            "extract_audio",
            "extract_video",
            "extract_all_streams",
            "extract_streams",
            "compress_video",
            "repair_video",
            "merge_videos_start",
            "merge_compress",
            "merge_trim",
            "merge_convert",
            "merge_audios_start",
            "merge_av_menu",
            "normalize_audio",
            "trim_start",
            "trim_video",
            "fade_in",
            "fade_out",
            "fade_both",
            "add_subtitles",
            "trim_audio",
            "extract_subtitles",
        }:
            return True
        return callback_data.startswith(("bitrate_", "vbitrate_", "format_", "res_", "framerate_", "compress_"))

    async def _watch_queued_message(self, query, context, job_id: str, queued_message, superseded=None) -> None:
        """Hand a queued job's own message to a watcher, whichever update queued it.

        A callback names the message the watcher renders on: the one the user
        pressed. A *typed* request names nothing, and the "⏳ Queued ... — job ..."
        message this is looking at was the job's only message - so nothing
        watched it, and it stayed in the chat with its ❌ Cancel button long after
        the file had been delivered (pressing it then "cancelled" a job that had
        already finished). The watcher takes that message instead and deletes it
        once the job reaches a terminal state, which is the lifecycle every
        button-driven conversion already ends with.

        ``superseded`` is the typed request's own acknowledgement ("🎚️ Setting
        bitrate to 64k..."). It spoke for the request, not the job, so it goes as
        soon as the job has a message of its own.
        """
        try:
            if query is not None:
                asyncio.create_task(self._watch_job_progress(query, job_id, bot=context.bot))
                return
            # No callback query: the posted message is the watcher's target, and
            # the one it deletes when the job finishes. A `notify` that reports
            # through the callback instead (a bool) leaves nothing to watch.
            if not callable(getattr(queued_message, "edit_text", None)):
                return
            if superseded is not None and callable(getattr(superseded, "delete", None)):
                with contextlib.suppress(Exception):
                    await superseded.delete()
            asyncio.create_task(self._watch_job_progress(None, job_id, progress_msg=queued_message, bot=context.bot))
        except RuntimeError:
            logger.debug("queued job %s: no running loop to watch its message on", job_id)

    async def _watch_pipeline_job(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        job_id: str,
        summary: str,
        *,
        query=None,
        message=None,
        notice=None,
        superseded=None,
    ) -> None:
        """Hand a queued pipeline job to a watcher, whichever update opened it.

        A queued job is watched on one message, and that message is the whole
        point: it is what shows the live progress, its 📊 Progress button (the
        job's own page in the web UI) and its ❌ Cancel button - and it is what
        the watcher deletes once the job is done.

        A callback names that message: the one the user pressed. A *typed* value
        (the custom-bitrate prompt, a bitrate typed for a video) names nothing,
        so the pipeline's own "queued for processing" notice is taken over
        instead. Posting a second message in its place is what left a user
        holding a queued notice nobody cleaned up and a Cancel button for a job
        that had already delivered their file - while every button-driven
        conversion of the same media ended with no trace at all.

        ``superseded`` is the typed request's own acknowledgement ("🎚️ Setting
        bitrate to 32k...") - what was true while the file was still being
        fetched. It spoke for the request, not the job, so it goes as soon as
        the job has a message of its own; leaving it is the second stale line
        about work the progress message is already reporting.
        """
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]])
        if query is not None:
            await self.safe_edit(query, summary, reply_markup=kb)
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, job_id, bot=context.bot))
            return

        if notice is not None:
            # The pipeline already owns a message for this job: say the same
            # thing on it that the button-driven path says on the user's.
            with contextlib.suppress(BadRequest):
                await notice.edit_text(summary, reply_markup=kb)
        elif message is not None:
            with contextlib.suppress(BadRequest):
                notice = await message.reply_text(summary, reply_markup=kb)
        if notice is None:
            logger.debug("pipeline job %s: no message to watch it on", job_id)
            return
        # Only once the job owns a message: if there is nothing to watch it on,
        # the acknowledgement is the only thing the user has and it stays.
        if superseded is not None and callable(getattr(superseded, "delete", None)):
            with contextlib.suppress(Exception):
                await superseded.delete()
        # No callback query, so the message itself is the watcher's target - and
        # the one it will delete when the job reaches a terminal state.
        with contextlib.suppress(RuntimeError):
            asyncio.create_task(self._watch_job_progress(None, job_id, progress_msg=notice, bot=context.bot))

    async def _await_job_finished(self, job_id: str, poll_interval: float = 2.0, timeout: float = 0.0) -> str | None:
        """Wait for a queued job to reach a terminal state **without editing Telegram**.

        The bulk pipeline has to know when a file is done before it fetches the
        next source (30 x ~500 MB must never land on disk at once), but it must
        not own the user's message while it waits. :meth:`_watch_job_progress`
        edits the message it is handed and then *deletes* it on terminal status -
        and the batch progress bar used to live on that same message, which is why
        a batch could sit frozen at "0 of N" while its bar was deleted and
        reposted underneath it.

        This polls Redis only. The worker stays the single writer of the batch's
        progress message. Returns the terminal status, or ``None`` when Redis is
        unreachable or the wait times out. The wait is always bounded
        (:data:`_BULK_JOB_WAIT_SECONDS`): an unresponsive worker used to hang the
        apply silently and for good, which the user just sees as a batch frozen
        forever with nobody told anything.
        """
        timeout = _BULK_JOB_WAIT_SECONDS if not timeout else float(timeout)
        if not job_id:
            # Nothing to track. Returning straight away matters: the wait is
            # bounded but long, and a job with no id would otherwise hold the
            # apply for the whole timeout for no reason.
            return None
        try:
            from utils.job_queue import get_redis

            r = await get_redis()
        except Exception:
            logger.debug("_await_job_finished: no redis for %s", job_id)
            return None
        try:
            deadline = time.time() + timeout
            while True:
                with contextlib.suppress(Exception):
                    raw = await r.hget(f"ffmpeg:job:{job_id}", "status")
                    status = raw.decode() if isinstance(raw, (bytes, bytearray)) else raw
                    if status in ("done", "error", "cancelled"):
                        return status
                if deadline is not None and time.time() >= deadline:
                    logger.warning("_await_job_finished: timed out waiting for %s", job_id)
                    return None
                await asyncio.sleep(poll_interval)
        finally:
            with contextlib.suppress(Exception):
                aclose = getattr(r, "aclose", None)
                if aclose is not None:
                    await aclose()
                else:
                    await r.close()

    async def _bulk_show_fetch_progress(self, query, batch_id, index: int, total: int, file_info: dict) -> None:
        """Render one file's stage onto the message the handler owns.

        This is the apply's only message for the whole batch: the fetch, the
        queueing, the encode percentage and the delivery are all written here by
        whoever knows them at the time (the apply, the pipeline's download
        callback, the member stage watcher), always with the batch id and the Stop
        button kept. The worker's batch bar carries the aggregate view.
        """
        if query is None:
            return
        try:
            # The same message every stage of this file renders onto, so the batch
            # keeps one id, one Stop button and one shape from fetch to delivery.
            await self.safe_edit(
                query,
                _batch_member_text(
                    batch_id,
                    index,
                    total,
                    _bulk_display_name(file_info),
                    {"status": "fetching", "message": "fetching the source", "progress": 0},
                ),
                reply_markup=_batch_stop_markup(batch_id),
            )
        except Exception:
            logger.debug("bulk apply: could not show fetch progress")

    async def _batch_worker_counts_job(self, batch_id, job_id) -> bool:
        """Whether the worker will count this job toward the batch's progress.

        A job stamped with the batch id advances the batch counter when the
        worker finishes it running. A job created outside the batch (a pipeline
        job the user already had in flight) carries no such tag and stays
        invisible to that counter, so the handler has to count it instead.
        Counting a job both ways finished the batch at half its files and took
        its progress message down while files were still queued.
        """
        if not batch_id or not job_id:
            return False
        try:
            from utils.job_queue import get_redis

            r = await get_redis()
        except Exception:
            # Saved by the caller's own failure handling: with no Redis the
            # counter cannot be advanced either way.
            return False
        try:
            raw = await r.hget(f"ffmpeg:job:{job_id}", "batch_id")
        except Exception:
            logger.debug("bulk apply: could not read the batch tag of job %s", job_id)
            # Fails towards the worker: it is the primary counter, and assuming
            # otherwise would leave the bar one short forever.
            return True
        finally:
            with contextlib.suppress(Exception):
                aclose = getattr(r, "aclose", None)
                if aclose is not None:
                    await aclose()
                else:
                    await r.close()
        value = raw.decode() if isinstance(raw, (bytes, bytearray)) else raw
        return bool(value) and str(value) == str(batch_id)

    async def _close_batch_message(self, context, batch_id: str) -> None:
        """Delete a finished batch's progress message and stop tracking it.

        The worker takes the message down itself whenever its counter matches the
        batch total. When files were skipped at enqueue time the total it saw was
        the higher estimate, so this closes the batch out once the handler has
        waited for every job it queued.
        """
        from utils.batch_pipeline import batch_message_key, parse_batch_message_ref
        from utils.job_queue import get_redis

        r = await get_redis()
        try:
            stored = await r.get(batch_message_key(batch_id))
            if stored:
                ref = parse_batch_message_ref(stored)
                if ref:
                    with contextlib.suppress(Exception):
                        await context.bot.delete_message(chat_id=ref[0], message_id=ref[1])
                await r.delete(batch_message_key(batch_id))
        finally:
            with contextlib.suppress(Exception):
                aclose = getattr(r, "aclose", None)
                if aclose is not None:
                    await aclose()
                else:
                    await r.close()

    # ---------- Session persistence helpers (simple JSON store) ----------
    def _session_file(self, user_id: int) -> str:
        return os.path.join(self._session_store_dir, f"session_{user_id}.json")

    def _persist_session(self, user_id: int) -> None:
        """Persist minimal session info to disk for cross-worker retrieval."""
        try:
            session = self.user_sessions.get(user_id)
            if not session:
                # remove existing file if session cleared
                path = self._session_file(user_id)
                if os.path.exists(path):
                    with contextlib.suppress(OSError):
                        os.remove(path)
                return
            minimal = {
                "current_file": session.get("current_file"),
                "merge_list": session.get("merge_list", []),
                "bulk_list": session.get("bulk_list", []),
                "video_merge_selection": session.get("video_merge_selection", []),
                "audio_merge_selection": session.get("audio_merge_selection", []),
                "_bulk_apply_started_at": session.get("_bulk_apply_started_at"),
            }
            # Write locally for fast local recovery
            try:
                with open(self._session_file(user_id), "w", encoding="utf-8") as fh:
                    json.dump(minimal, fh, ensure_ascii=False)
            except Exception:
                logger.exception("Failed to write local session file for %s", user_id)

            # Persist to MongoDB when available (best-effort). The write is
            # scheduled on the running loop, which is the loop the Motor client
            # belongs to. A loop of this function's own (the old
            # ``run_until_complete`` fallback) would fail the same way the session
            # *read* used to - "got Future attached to a different loop" - so
            # without a running loop the JSON file written above is the record and
            # the Mongo write is skipped rather than attempted from the wrong loop.
            model = getattr(self, "db_model", None)
            if model is not None:
                try:
                    asyncio.get_running_loop()
                except RuntimeError:
                    logger.debug("No running loop for user %s; Mongo session save left to the JSON file", user_id)
                else:
                    self._schedule_session_save(model, user_id, minimal)
        except Exception:
            logger.exception("Failed to persist session for user %s", user_id)

    def _schedule_session_save(self, model, user_id: int, minimal: dict) -> None:
        """Write a session to MongoDB in the background, on this loop.

        The task is kept referenced until it finishes (an unreferenced task can be
        collected mid-flight) and its exception is retrieved, so a Mongo that is
        down is a debug line rather than a silent failure plus a "task exception
        was never retrieved" warning at shutdown.
        """
        try:
            task = asyncio.create_task(model.save_session(user_id, minimal))
        except Exception:
            logger.exception("Failed to schedule the DB session save for %s", user_id)
            return
        self._session_writes.add(task)

        def _finished(done) -> None:
            self._session_writes.discard(done)
            with contextlib.suppress(Exception):
                error = done.exception()
                if error is not None:
                    logger.debug("Mongo session save failed for %s: %s", user_id, error)

        task.add_done_callback(_finished)

    async def _load_persisted_session(self, user_id: int) -> dict | None:
        """Load a persisted session: the local file first, then MongoDB.

        Awaited on the loop the MongoDB client lives on, never from a thread with
        an ``asyncio.run`` loop of its own. A Motor client is bound to the loop it
        was created on, so a read from any other loop raises "got Future attached
        to a different loop" - and because that failure was swallowed, every user
        it happened to was answered "Session expired. Please send a file first."
        with their session sitting in Mongo the whole time.

        The JSON file is preferred (no network in the way) and a slow or
        unreachable Mongo is abandoned after ``_SESSION_LOAD_TIMEOUT_SECONDS``,
        because the caller is a button press: a menu must not hang on the
        database, and the file next to it is the same session anyway.
        """
        path = self._session_file(user_id)
        if os.path.exists(path):
            try:
                with open(path, encoding="utf-8") as fh:
                    return _session_lists_defaulted(json.load(fh))
            except Exception:
                # An unreadable file is not a lost session: the database may still
                # hold one, so the read continues instead of reporting nothing.
                logger.exception("Failed to read the session file for user %s; asking MongoDB", user_id)

        model = getattr(self, "db_model", None)
        if model is None or not hasattr(model, "load_session"):
            return None
        try:
            stored = await asyncio.wait_for(model.load_session(user_id), timeout=_SESSION_LOAD_TIMEOUT_SECONDS)
        except TimeoutError:
            logger.warning(
                "Session load for user %s timed out after %.0fs; the JSON file is the only record",
                user_id,
                _SESSION_LOAD_TIMEOUT_SECONDS,
            )
            return None
        except Exception:
            logger.exception("Failed to load the persisted session for user %s from MongoDB", user_id)
            return None
        return _session_lists_defaulted(stored)

    async def _run_with_concurrency_limit(self, user_id: int, task_name: str, coroutine):
        """Run a conversion task with concurrency limiting.

        Overlapping conversions for the same user are tracked with a per-user
        counter so that one file finishing does not erase another's entry.
        """
        async with self.conversion_semaphore:
            self.active_conversions[user_id] = task_name
            self._active_conversion_count[user_id] = self._active_conversion_count.get(user_id, 0) + 1
            try:
                return await coroutine
            finally:
                count = self._active_conversion_count.get(user_id, 0) - 1
                if count <= 0:
                    self.active_conversions.pop(user_id, None)
                    self._active_conversion_count.pop(user_id, None)
                else:
                    self._active_conversion_count[user_id] = count

    def get_active_conversions(self) -> dict[int, str]:
        """Get all active conversions."""
        return self.active_conversions.copy()

    async def safe_edit(self, query, text, **kwargs):
        """Safely edit a callback-query message, ignoring 'Message is not modified'
        and handling Telegram429 rate limits with exponential backoff.

        A flood window longer than the gate's inline maximum is never slept off: a
        long 429 means Telegram has stopped accepting writes to this chat, so
        blocking the handler for hours only makes the bot look dead. The edit is
        dropped instead, and the gate keeps the next calls from firing.

        Returns the API result, ``EDIT_UNCHANGED`` when the message already showed
        that text, or None when the edit was dropped.
        """
        from telegram.error import NetworkError, RetryAfter, TimedOut

        from utils.rate_limiter import telegram_flood_gate

        _chat_id, _message_id = _edit_target_ids(query)
        _scope = telegram_flood_gate.scope_for_chat(_chat_id)
        if await telegram_flood_gate.should_drop_inline(_scope):
            logger.debug(
                "safe_edit: skipped, Telegram flood control open for %.0fs more (scope=%s)",
                await telegram_flood_gate.remaining(_scope),
                _scope,
            )
            return None

        _max_retries = 3
        for _attempt in range(_max_retries):
            try:
                return await query.edit_message_text(text, **kwargs)
            except RetryAfter as e:
                _left = await telegram_flood_gate.note(getattr(e, "retry_after", None) or 5, _scope)
                if _left > telegram_flood_gate.inline_max:
                    logger.warning(
                        "safe_edit: Telegram flood control for %.0fs; dropping the edit instead of "
                        "blocking the handler (scope=%s)",
                        _left,
                        _scope,
                    )
                    return None
                # Short window — worth waiting out, then retrying the edit.
                logger.warning(
                    "safe_edit: Telegram rate limit (429), waiting %ss before retry (attempt %d/%d)",
                    _left,
                    _attempt + 1,
                    _max_retries,
                )
                await asyncio.sleep(_left + 0.5)  # small buffer
                continue
            except BadRequest as e:
                msg = str(e)
                # Log full BadRequest details for debugging
                try:
                    msg_obj = getattr(query, "message", None)
                    chat_obj = getattr(msg_obj, "chat", None) if msg_obj else None
                    chat_id = getattr(chat_obj, "id", None) if chat_obj else None

                    await self._log_bad_callback(
                        "BadRequest_edit",
                        {
                            "error": msg,
                            "callback_data": getattr(query, "data", None),
                        },
                        getattr(getattr(query, "from_user", None), "id", None),
                        chat_id,
                        getattr(msg_obj, "message_id", None),
                    )
                except Exception:
                    logger.exception("Failed to log BadRequest in safe_edit")

                if "Message is not modified" in msg or "specified new message content" in msg:
                    logger.debug("Ignored MessageNotModified error during edit")
                    return EDIT_UNCHANGED

                # Fall back to sending a new message if editing fails for other reasons
                try:
                    if getattr(query, "message", None):
                        return await query.message.reply_text(text, **kwargs)
                except Exception:
                    logger.exception("Fallback reply_text failed after edit BadRequest")

                # If fallback not possible, re-raise the original exception
                raise
            except (TimedOut, NetworkError) as e:
                if _attempt < _max_retries - 1:
                    _wait = 2 ** (_attempt + 1)
                    logger.warning("safe_edit: network error, retrying in %ss: %s", _wait, e)
                    await asyncio.sleep(_wait)
                    continue
                raise

        # All retries exhausted
        logger.debug("safe_edit: all %d retries exhausted", _max_retries)
        return None

    async def _say_in_chat(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        text: str,
        **kwargs,
    ):
        """Send *text* in the chat this update came from; return what was sent.

        The one implementation of "answer this update". A real message (a typed
        answer, a command) is replied to, so the note lands under the user's own
        message - above anything the handler re-sends. A callback press carries
        no ``update.message``, so it is answered with a new message in the chat
        instead, which lands below that result: reading ``update.message`` here
        raised ``AttributeError`` and the Media Forwarder reported an internal
        error *after* it had already re-sent the media.

        Returns the sent message (so a caller can edit or delete it), or ``None``
        when there was nowhere to send it. Callers that only care whether it
        arrived use :meth:`_reply_to_press`.
        """
        message = getattr(update, "message", None)
        if message is not None:
            try:
                return await message.reply_text(text, **kwargs)
            except Exception:
                logger.debug("handlers: could not reply to the message that carried the press")

        chat_id = getattr(getattr(update, "effective_chat", None), "id", None)
        if chat_id is None:
            return None
        try:
            return await context.bot.send_message(chat_id=chat_id, text=text, **kwargs)
        except Exception:
            logger.debug("handlers: could not post the note in the chat")
            return None

    async def _reply_to_press(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        text: str,
        **kwargs,
    ) -> bool:
        """Answer the press wherever it came from: a reply, else a fresh message.

        Returns True when the note reached the chat. See :meth:`_say_in_chat`.
        """
        return await self._say_in_chat(update, context, text, **kwargs) is not None

    def _claim_inline_op(self, session: dict | None, key: str) -> bool:
        """Claim an in-process action for this session, or report it is running.

        These actions encode into one fixed output path and delete it after sending
        it, so two presses of the same button overlap and the first to finish takes
        the file out from under the other. The marker lives on the session (the
        same place the batch guards live) and is released when the dispatch ends.
        """
        if not isinstance(session, dict) or not key:
            return True
        marker = f"_inline_op_{key}"
        now = time.time()
        try:
            started = float(session.get(marker) or 0)
        except (TypeError, ValueError):
            started = 0
        if started and (now - started) < _INLINE_OP_GUARD_SECONDS:
            return False
        session[marker] = now
        return True

    def _release_inline_op(self, session: dict | None, key: str | None) -> None:
        """Release a claim made by :meth:`_claim_inline_op`."""
        if isinstance(session, dict) and key:
            session.pop(f"_inline_op_{key}", None)

    async def _require_callback(self, update) -> bool:
        """Ensure the update contains a callback_query. Return True if present."""
        if getattr(update, "callback_query", None) is None:
            logger.warning("Handler invoked without callback_query")
            return False
        return True

    async def _log_bad_callback(
        self,
        reason: str,
        data,
        user_id: int | None = None,
        chat_id: int | None = None,
        message_id: int | None = None,
    ):
        """Log malformed or unexpected callback events for later inspection.

        Appends a JSON line to `logs/bad_callbacks.log` and increments an in-memory counter.
        """
        try:
            # Increment in-memory counter
            self.bad_callback_counts[reason] = self.bad_callback_counts.get(reason, 0) + 1

            # Ensure logs dir exists
            log_dir = os.path.join(os.path.dirname(__file__), "logs")
            os.makedirs(log_dir, exist_ok=True)
            log_path = os.path.join(log_dir, "bad_callbacks.log")

            entry = {
                "timestamp": utc_iso(),
                "reason": reason,
                "data": repr(data),
                "user_id": user_id,
                "chat_id": chat_id,
                "message_id": message_id,
            }

            with open(log_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
        except Exception:
            logger.exception("Failed to log bad callback event")

    async def _check_conversion_quota(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
        """Enforce per-user conversion rate limits if configured.

        Returns True if the user may proceed, False if they are rate-limited
        (and an informational message has been sent).
        """
        try:
            user_id = update.effective_user.id
        except Exception:
            user_id = None

        try:
            conversion_limiter = None
            if context and getattr(context, "application", None):
                conversion_limiter = context.application.bot_data.get("conversion_rate_limiter")
            if conversion_limiter and user_id is not None:
                allowed, message = await conversion_limiter.can_convert(str(user_id))
                if not allowed:
                    try:
                        if getattr(update, "callback_query", None):
                            await self.safe_edit(update.callback_query, message)
                        elif getattr(update, "message", None):
                            await update.message.reply_text(message)
                    except Exception:
                        logger.debug("Failed to notify user about conversion rate limit")
                return allowed
        except Exception:
            # On any error, allow the conversion to proceed (fail-open)
            logger.debug("Conversion quota check failed, allowing conversion")
        return True

    async def _discard_relay_copy(self, context, chat_id, message_id, reason: str = "") -> bool:
        """Delete a relay-group copy we forwarded but are not going to use.

        The relay group exists so the userbot can reach a file the bot itself
        cannot fetch. Once the reason for forwarding is gone - the batch was
        stopped, or the download that the copy was for failed - the copy is dead
        weight in a shared chat, and for a long video a lot of it. Best-effort:
        a failure here is logged and never fails the caller.
        """
        try:
            chat_id = int(chat_id)
            message_id = int(message_id)
        except (TypeError, ValueError):
            return False
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=message_id)
            logger.info(
                "Relay: removed the copy at %s/%s%s",
                chat_id,
                message_id,
                f" ({reason})" if reason else "",
            )
            return True
        except Exception:
            logger.debug("Relay: could not remove the copy at %s/%s", chat_id, message_id)
            return False

    async def _cleanup_dedup_key(self, dedup_key: str | None) -> None:
        """Delete a pipeline dedup key from Redis (best-effort, fire-and-forget).

        Used to clean up the "pending" placeholder when ingest fails so future
        retries aren't blocked.
        """
        if not dedup_key:
            return
        try:
            from utils.job_queue import get_redis as _get_dedup_redis

            _r = await _get_dedup_redis()
            try:
                await _r.delete(dedup_key)
            finally:
                with contextlib.suppress(Exception):
                    await _r.close()
        except Exception:
            pass

    async def _dedup_job_is_active(self, redis, job_id: str) -> bool:
        """Whether the job behind a dedup claim is still working on the media.

        A claim is only worth honouring while its job is alive: once that job is
        done, cancelled or errored the media has to be ingestible again at once -
        and a *cancelled* one even while its hash still says ``queued``, which is
        what lets a user reprocess a file they just stopped. An unreadable job
        hash counts as dead, because the alternative is a media nobody can ever
        fetch again until the key's TTL expires.
        """
        try:
            old_hash = await redis.hgetall(f"ffmpeg:job:{job_id}")
        except Exception:
            return False
        if not old_hash:
            return False
        cancel_val = old_hash.get(b"cancel") or old_hash.get("cancel")
        if cancel_val:
            value = cancel_val.decode() if isinstance(cancel_val, (bytes, bytearray)) else str(cancel_val)
            if value == "1":
                return False
        status = old_hash.get(b"status") or old_hash.get("status")
        if not status:
            return False
        text = status.decode() if isinstance(status, (bytes, bytearray)) else str(status)
        return text in ("processing", "queued", "waiting", "started", "uploading", "sending")

    async def _dedup_wait_for_owner(self, redis, key: str) -> str | None:
        """Wait for the request that claimed *key* to produce its job id.

        Returns that job id, or ``None`` when the claim turns out to be dead (its
        placeholder is stale or it is never replaced within
        :data:`_DEDUP_PENDING_WAIT_SECONDS`). ``None`` is the caller's signal to
        take the media over: a claim that produced nothing must not be allowed to
        keep standing in for work that is not happening.
        """
        deadline = time.monotonic() + _DEDUP_PENDING_WAIT_SECONDS
        while True:
            raw = None
            with contextlib.suppress(Exception):
                raw = await redis.get(key)
            value = raw.decode() if isinstance(raw, (bytes, bytearray)) else raw
            if not value:
                # Released while we waited: nobody owns it.
                return None
            if not str(value).startswith(_DEDUP_PENDING_PREFIX):
                return str(value)
            if _dedup_placeholder_is_stale(str(value)):
                return None
            if time.monotonic() >= deadline:
                logger.warning(
                    "Pipeline dedup: the claim on %s never became a job id within %.0fs; treating it as dead",
                    key,
                    _DEDUP_PENDING_WAIT_SECONDS,
                )
                return None
            await asyncio.sleep(_DEDUP_PENDING_POLL_SECONDS)

    async def _claim_pipeline_dedup(self, redis, key: str, file_uid: str, user_id) -> str | None:
        """Decide who fetches this media: another job's id, or nobody (us).

        Returns the id of the job that already has this media in hand, or ``None``
        when *this* request owns the ingest from here on (the claim has been taken,
        so the caller downloads and enqueues it).

        ``None`` is also the answer when a claim exists but nothing is behind it -
        the placeholder of an ingest that died. That distinction is the whole
        point: reading a bare ``pending`` as "another request is on it" made a new
        media unfetchable for the claim's entire TTL, with no S3 stream, no
        Pyrogram download and no job ever queued for it, which is exactly what a
        batch reported as a file that "could not be fetched" while it sat in the
        collected list.
        """
        raw = None
        with contextlib.suppress(Exception):
            raw = await redis.get(key)
        value = raw.decode() if isinstance(raw, (bytes, bytearray)) else raw
        if value:
            text = str(value)
            if text.startswith(_DEDUP_PENDING_PREFIX):
                # Somebody is ingesting it this second. Give their claim a bounded
                # chance to name the job they queued; if it never does, the claim
                # is dead and this request takes it over.
                owner = await self._dedup_wait_for_owner(redis, key)
                if owner:
                    return owner
                logger.info(
                    "Pipeline dedup: the claim on file %s is dead (no job behind it); re-ingesting for user %s",
                    file_uid,
                    user_id,
                )
                with contextlib.suppress(Exception):
                    await redis.delete(key)
            elif await self._dedup_job_is_active(redis, text):
                return text
            else:
                # Done, cancelled, errored, or no such job: the media is free.
                logger.info(
                    "Pipeline dedup: job %s for file %s is no longer active (stale/done); "
                    "clearing the claim and reprocessing",
                    text,
                    file_uid,
                )
                with contextlib.suppress(Exception):
                    await redis.delete(key)

        # ── Take the claim, atomically (SET NX) ──
        # Losing the race means another request claimed the media between the read
        # above and this write, so its job is what this request should follow. A
        # claim that never becomes a job id is dead (as above), and a *duplicate
        # download is still better than no download at all* - so the fallback when
        # even the re-claim fails is to ingest the media anyway.
        claimed = False
        with contextlib.suppress(Exception):
            claimed = await redis.set(key, _dedup_placeholder(), nx=True, ex=_DEDUP_PLACEHOLDER_TTL_SECONDS)
        if claimed:
            return None
        owner = await self._dedup_wait_for_owner(redis, key)
        if owner:
            return owner
        logger.warning(
            "Pipeline dedup: could not claim file %s (a stale claim is in the way); ingesting it anyway",
            file_uid,
        )
        with contextlib.suppress(Exception):
            await redis.delete(key)
            await redis.set(key, _dedup_placeholder(), nx=True, ex=_DEDUP_PLACEHOLDER_TTL_SECONDS)
        return None

    async def _cancel_stale_pipeline_job(self, session: dict, handler_name: str, user_id: int | None = None) -> bool:
        """Cancel any stale pipeline job that may have been started, so the user's specific settings take effect.

        Also clears the pipeline dedup Redis key so the same file can be re-processed.

        Args:
            session: The user session dict.
            handler_name: Name of the calling handler (for logging).
            user_id: Optional user ID. If provided, also deletes the pipeline dedup
                     Redis key to prevent stale dedup blocking.

        Returns True if a job was cancelled, False otherwise.
        """
        current_file = session.get("current_file")
        if not current_file:
            return False
        _existing_id = current_file.get("_pipeline_job_id")
        if not _existing_id:
            return False

        try:
            from utils.job_queue import get_redis as _cancel_r

            _r_cancel = await _cancel_r()
            try:
                # Mark job as cancelled (both the cancel flag and the status)
                await _r_cancel.hset(
                    f"ffmpeg:job:{_existing_id}",
                    mapping={"cancel": "1", "status": "cancelled"},
                )
                # Also clear the pipeline dedup key so future requests for the same
                # file aren't blocked by a stale dedup reference.
                _file_uid = current_file.get("file_unique_id")
                if user_id and _file_uid:
                    _dedup_key = f"ffmpeg:pipeline_dedup:{user_id}:{_file_uid}"
                    with contextlib.suppress(Exception):
                        await _r_cancel.delete(_dedup_key)
                logger.info(
                    "%s: cancelled stale pipeline job %s to apply specific settings",
                    handler_name,
                    _existing_id,
                )
            finally:
                with contextlib.suppress(Exception):
                    await _r_cancel.close()
        except Exception:
            logger.debug("%s: failed to cancel stale pipeline job %s", handler_name, _existing_id)

        current_file.pop("_pipeline_job_id", None)
        session["current_file"] = current_file
        return True

    # ── Media file_id caching helpers ─────────────────────────────────────
    async def _get_cached_file_id(
        self,
        media_type: str,
        *,
        file_unique_id: str | None = None,
        file_path: str | None = None,
    ) -> str | None:
        """Get a cached Telegram file_id for the given media, if available.

        Uses the file_id_cache module to retrieve a previously stored file_id.
        Falls back gracefully when the cache is unavailable.
        """
        try:
            from utils.file_id_cache import get_file_id

            return await get_file_id(
                media_type,
                file_unique_id=file_unique_id,
                file_path=file_path,
            )
        except Exception:
            logger.debug("handlers: file_id cache lookup failed, will upload fresh")
            return None

    async def _cache_file_id(
        self,
        media_type: str,
        file_id: str,
        *,
        file_unique_id: str | None = None,
        file_path: str | None = None,
    ) -> bool:
        """Cache a Telegram file_id for future reuse.

        Uses the file_id_cache module to store the file_id.
        Falls back gracefully when the cache is unavailable.
        """
        try:
            from utils.file_id_cache import store_file_id

            return await store_file_id(
                media_type,
                file_id,
                file_unique_id=file_unique_id,
                file_path=file_path,
            )
        except Exception:
            logger.debug("handlers: failed to cache file_id for %s", media_type)
            return False

    @staticmethod
    def _is_stale_file_id(error) -> bool:
        """Whether *error* means Telegram refused the file_id itself.

        Tells the two reactions apart: drop the token and upload fresh (it is
        dead), or leave the cache alone and let the failure surface (a flood wait
        or a network error was never the token's fault).
        """
        try:
            from utils.file_id_cache import is_stale_file_id

            return bool(is_stale_file_id(error))
        except Exception:
            return False

    async def _forget_cached_file_id(
        self,
        media_type: str,
        *,
        file_unique_id: str | None = None,
        file_path: str | None = None,
    ) -> None:
        """Drop a file_id Telegram refused, so the next send uploads fresh.

        A cached file_id is only a saving while a dead one costs a retry: without
        this, a token Telegram has revoked makes every delivery of that media
        fail, and the more durable the cache the more chances there are to hit
        one.
        """
        try:
            from utils.file_id_cache import invalidate_file_id

            await invalidate_file_id(
                media_type,
                file_unique_id=file_unique_id,
                file_path=file_path,
            )
            logger.info(
                "handlers: dropped the refused %s file_id; the next send uploads fresh",
                media_type,
            )
        except Exception:
            logger.debug("handlers: could not invalidate a refused %s file_id", media_type)

    # ── Video delivery helper: send_video with rich metadata ──────────────
    async def _adopt_stored_source(
        self,
        current_file: dict,
        *,
        entry: dict | None = None,
        backend=None,
        session: dict | None = None,
        user_id: int | None = None,
        persist: bool = True,
    ) -> str | None:
        """The whole object already stored for this media, or ``None``.

        The one stored-key derivation every button shares - the split, the
        trims, the extracts, the optimizes, the bulk apply and the ingest pipe -
        so a media that only lives in the bucket is found instead of being pulled
        down Telegram again. Two ways to name that object, cheapest first:

        1. the descriptor's ``input_key``, validated with a HEAD before it is
           trusted (existence and stored size, both metadata-only);
        2. the key derived from the media's own identity
           (``utils/source_store.stored_library_source``): one media is one
           ``.../source`` object under the name every producer derives for it, so
           this tier covers a descriptor that never survived, and a deployment
           storing only a probe header (``SOURCE_UPLOAD=header``) - the header is
           a *reference* to the media, and the whole object stored beside it is
           the stream a button can actually read.

        On a hit the caller's ``current_file`` is updated - the key written back,
        the probe verdict carried over - so the next request for this media
        resolves the same way without another lookup. Never answers from a probe
        header: a header is not a source.
        """
        _uid = current_file.get("file_unique_id")
        if not _uid:
            return None
        # The size is the validation, not the requirement: an identity without one
        # still names an object, and the HEAD answers what it can.
        _expected = current_file.get("size")
        if config.get_storage_backend_name() not in ("s3", "r2"):
            return None

        try:
            from utils import media_cache as _media_cache
            from utils.storage import get_storage_backend as _gsb
            from utils.storage import stored_object_is_intact as _stored_object_is_intact
        except Exception:
            return None

        _expected_key = _media_cache.media_library_key(_uid)
        if not _expected_key:
            return None
        if backend is None and _gsb is not None:
            try:
                backend = await _gsb()
            except Exception:
                backend = None
        if backend is None:
            return None

        _entry = entry if entry is not None else {}
        _stored_key = _entry.get("input_key")
        if not _stored_key and entry is None:
            try:
                if _media_cache.cache_enabled():
                    _entry = await _media_cache.lookup(_uid, expected_size=_expected) or {}
                    _stored_key = _entry.get("input_key")
            except Exception:
                # A cache that cannot answer is a miss, not a reason to give up:
                # the identity-derived key below needs no descriptor at all.
                logger.debug("handlers: media cache lookup failed for %s; deriving the stored key", _uid)

        _entry_uid = _entry.get("file_unique_id")
        if _entry_uid and str(_entry_uid) != str(_uid):
            logger.warning(
                "handlers: refusing media-cache descriptor for a different file_unique_id (expected=%s cached=%s)",
                _uid,
                _entry_uid,
            )
            _entry = {}
            _stored_key = None
        if _stored_key and _stored_key != _expected_key:
            logger.warning(
                "handlers: refusing non-canonical stored source for file_unique_id=%s (key=%s)",
                _uid,
                _stored_key,
            )
            _stored_key = None

        if not _stored_key:
            # No descriptor names this media. Derive the key from the media's own
            # identity: a whole object may be there from a producer that stored
            # it without a descriptor, or beside the probe header of a
            # header-mode deployment.
            try:
                from utils.source_store import stored_library_source as _stored_library_source

                _stored_key = await _stored_library_source(backend, _uid, expected_size=_expected)
            except Exception:
                logger.debug("handlers: could not derive the stored key for %s", _uid)
                _stored_key = None
            if not _stored_key:
                return None
            _stored_ok = True
        else:
            try:
                # Existence *and* size, both from a HEAD: the cached object is
                # validated before the descriptor is trusted, so a swept (or
                # replaced) object is a miss rather than a job handed the wrong
                # bytes. No bytes leave the bucket to find that out.
                _stored_ok = await _stored_object_is_intact(
                    backend, _stored_key, expected_size=current_file.get("size")
                )
            except Exception:
                # Conservatively treat an unchecked key as valid, matching the
                # stale-key guard in _ensure_current_file_downloaded.
                _stored_ok = True
        if not _stored_ok:
            return None

        current_file["input_key"] = _stored_key
        current_file["path"] = None
        # Carry the probe verdict captured at ingest across the reuse. Without it
        # a repeat rebuilds the caption and the audio tags from nothing but the
        # filename - the same loss the pipeline's own reuse path had to fix.
        _merge_cached_source_meta(current_file, _entry)
        if session is not None:
            session["current_file"] = current_file
        if persist and user_id is not None:
            with contextlib.suppress(Exception):
                self._persist_session(user_id)
        logger.info(
            "handlers: reused stored input_key=%s for user %s (file_unique_id=%s)",
            _stored_key,
            user_id or current_file.get("chat_id") or current_file.get("id"),
            _uid,
        )
        return _stored_key

    async def _download_stored_source(self, current_file: dict, stored_key: str) -> str | None:
        """Pull a stored object onto local disk for an action that needs real bytes.

        The buttons that cannot hand a key to a worker - the split, which runs
        its own stream copy, and the ones that read the media here (screenshots,
        the thumbnail grid, the analysis) - need a file. Downloading the object
        is how a media that only lives in the bucket still gets its button: one
        bucket read, no Telegram, and the ``path`` the descriptor now records.
        """
        try:
            from utils.storage import get_storage_backend

            backend = await get_storage_backend() if get_storage_backend is not None else None
            if backend is None:
                return None
            temp_dir = os.path.join(getattr(config, "TEMP_PATH", "storage/temp"))
            os.makedirs(temp_dir, exist_ok=True)
            ext = os.path.splitext(str(current_file.get("name") or ""))[1] or ".bin"
            dest = os.path.join(temp_dir, f"local_src_{current_file.get('id') or uuid.uuid4().hex}{ext}")
            if await backend.download_file(stored_key, dest) and os.path.getsize(dest) > 0:
                logger.info("handlers: fetched the stored source to %s (%s)", dest, stored_key)
                return dest
        except Exception:
            logger.exception("handlers: could not fetch the stored source from storage")
        return None

    def _local_copy(self, current_file: dict | None) -> str | None:
        """The readable on-disk copy of this media, or None when there is not one.

        The one reader for what every button used to spell out for itself, and
        the answer is the same everywhere: ``path`` first, then the
        ``_local_input_path`` hint a streamed ingest leaves behind - and only when
        the file is really there and not empty. A session that only carries a
        stored ``input_key`` has neither, which is the case every caller has to
        handle: ``current_file["path"]`` is a KeyError, and a ``None`` only fails
        later, inside ffmpeg.
        """
        file = current_file or {}
        for key in ("path", "_local_input_path"):
            candidate = file.get(key)
            try:
                if candidate and os.path.exists(candidate) and os.path.getsize(candidate) > 0:
                    return candidate
            except OSError:
                continue
        return None

    async def _resolve_local_source(
        self,
        current_file: dict,
        *,
        user_id: int | None = None,
        session: dict | None = None,
        require_stored_key_only: bool = False,
    ) -> str | None:
        """Return a readable local copy of the loaded media, or None.

        The actions that need real bytes on disk hit the same three cases:

        1. a local copy the user just sent (``REUSE_LOCAL_INPUT``),
        2. a stored whole object the session already names (``input_key``),
        3. a stored whole object named by the media's own identity.

        The third case is the one the callback layer used to miss. It is the same
        derivation :meth:`_ensure_current_file_downloaded` makes, shared through
        :meth:`_adopt_stored_source`, so the ingest path and the buttons can never
        disagree about which stored object belongs to this media.

        ``require_stored_key_only`` is used by the split helper and by the
        buttons that read the media here (screenshots, the thumbnail grid, the
        analysis): they need a real file on disk, not a key the caller would
        download itself, so a media that lives in the bucket is downloaded here
        and the local path is returned.
        """
        local_copy = self._local_copy(current_file)
        if local_copy:
            return local_copy

        if current_file.get("file_unique_id"):
            # The media identity decides which object belongs to this file;
            # current_file.input_key is only a hint until that lookup agrees.
            stored_key = await self._adopt_stored_source(current_file, session=session, user_id=user_id)
        else:
            stored_key = current_file.get("input_key") or await self._adopt_stored_source(
                current_file, session=session, user_id=user_id
            )
        if not stored_key:
            return None
        if not require_stored_key_only:
            return stored_key
        return await self._download_stored_source(current_file, stored_key)

    async def _adopt_rename_source(
        self, current_file: dict, *, session: dict | None = None, user_id=None
    ) -> str | None:
        """The one stored-source check the renamer makes, best-effort.

        Renaming is metadata-only, so it must never fetch the media - but it can
        record where the media already lives. The check is the same one every
        other button shares (``_adopt_stored_source``): the descriptor's
        ``input_key`` validated by a HEAD, else the key derived from the media's
        own identity, which is how a probe-header deployment's ``.../source``
        stream is found. On a hit the key is written back onto ``current_file``,
        so the *next* action reuses the stored object instead of pulling the same
        bytes down Telegram again - which is what keeps a renamed repeat from
        repeating the download.

        Any failure is a non-event: the session keeps exactly what it had.
        """
        try:
            return await self._adopt_stored_source(current_file, session=session, user_id=user_id)
        except Exception:
            logger.debug("handlers: the stored-source check for the renamer could not run")
            return None

    async def _split_local_source(self, current_file: dict, session: dict | None = None) -> str | None:
        """A readable local copy of the loaded media for the split button.

        The split needs real bytes on disk. The file the user sent is usually still
        there (``REUSE_LOCAL_INPUT`` keeps it), a cache repeat hands over its own
        copy, and the one case left is a media that only lives in the bucket - which
        is downloaded here rather than answering "send the file again".

        This is the split button's local-probe path through the shared
        :meth:`_resolve_local_source`; the split's need for a file on disk is the
        only part of it that is special.
        """
        return await self._resolve_local_source(
            current_file,
            session=session,
            require_stored_key_only=True,
        )

    async def _deliver_split_parts(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        current_file: dict,
        parts: list[str],
        *,
        status_message=None,
        as_audio: bool = False,
    ) -> int:
        """Send the parts one after another, naming the one that is on its way.

        A part is ordinary media, so it goes out the way every other result of
        these buttons does: the user's upload preference decides whether a video is
        a playable video or a document, the original names are kept.

        Parts that exceed BOT_API_MAX_MB are routed through the big-file delivery
        path (Pyrogram userbot -> direct MTProto send) rather than the Bot API, so
        a large part does not fail with "Could not send part i/N".

        The parts are sent in order and one at a time on purpose - each one is a
        complete file the user can start watching while the next is still being
        uploaded, so nothing waits for "the whole split" to finish first.
        """
        total = len(parts)
        chat_id = update.effective_chat.id
        user_id = update.effective_user.id if update.effective_user else None
        upload_mode = _user_upload_mode(user_id)
        base_caption = _metadata_caption(current_file)
        sent = 0
        for index, part in enumerate(parts, 1):
            label = f"part {index}/{total}"
            if status_message is not None:
                with contextlib.suppress(Exception):
                    await status_message.edit_text(f"📤 Sending {label}…")
            caption = f"{base_caption}\n\n({label})" if base_caption else label
            # The part's own file name is the media's name plus its number
            # (``Concert.001.mp4``) - the splitter wrote it that way, so nothing
            # here can fall back to naming a part after an output path.
            part_name = _split_part_name(current_file, part, index, total)
            try:
                # Check if this part exceeds the Bot API limit - if so, use userbot
                part_size = os.path.getsize(part) if os.path.exists(part) else 0
                if part_size > config.BOT_API_MAX_BYTES and getattr(config, "ENABLE_USERBOT", False):
                    # Route large parts through userbot for direct MTProto delivery.
                    # The requester's own account where there is one - the session
                    # the rest of the large-file delivery uses - and their upload
                    # preference, which /usersettings applies to every other video
                    # this bot sends and which this path used to drop.
                    sent_ok = await self._send_part_via_userbot(
                        chat_id,
                        part,
                        caption,
                        part_name,
                        as_audio,
                        current_file,
                        label,
                        user_id=user_id,
                        as_document=(not as_audio and upload_mode == _UPLOAD_MODE_FILE),
                    )
                    if sent_ok:
                        sent += 1
                    else:
                        logger.exception("handlers: could not send %s (%s) via userbot", label, part)
                        await update.message.reply_text(f"⚠️ Could not send {label}.")
                else:
                    if as_audio:
                        # The media's own title/performer travel to every part, so the
                        # metadata the source carried is preserved - with the part
                        # number added, because otherwise Telegram's player shows the
                        # same title for all of them.
                        #
                        # A media that carries no title of its own gets its name
                        # instead - the same string the splitter stamps into the
                        # part itself (``_part_tag_args``). The alternative was the
                        # part's file name (``Module 02.001``), which is a number
                        # rather than a title and reads as no metadata at all.
                        _title, _performer = _source_media_tags(current_file)
                        _fallback_title = _safe_media_stem(current_file.get("name"))
                        _title = f"{_title or _fallback_title} ({label})"
                        await self._send_audio_result(
                            context.bot,
                            chat_id,
                            part,
                            caption=caption,
                            title=_title,
                            performer=_performer or None,
                            filename=part_name,
                            # The part's own length, read off the part itself:
                            # without it Telegram's player shows 00:00 for it
                            # (see _audio_delivery_duration).
                            duration=await _audio_delivery_duration(part),
                        )
                    else:
                        await self._send_video_result(
                            context.bot,
                            chat_id,
                            part,
                            caption=caption,
                            delivery_name=part_name,
                            upload_mode=upload_mode,
                        )
                    sent += 1
            except Exception:
                logger.exception("handlers: could not send %s (%s)", label, part)
                await update.message.reply_text(f"⚠️ Could not send {label}.")
        return sent

    async def _send_part_via_userbot(
        self,
        chat_id: int,
        file_path: str,
        caption: str,
        delivery_name: str,
        as_audio: bool,
        current_file: dict,
        label: str,
        *,
        user_id: int | None = None,
        as_document: bool = False,
        media_kind: str | None = None,
    ) -> bool:
        """Send one over-limit file via userbot (MTProto).

        This is the large-file delivery path for split parts: when a part exceeds
        BOT_API_MAX_MB, the Bot API cannot deliver it, so we use Pyrogram/Telethon
        to send it directly via MTProto, which has no size limit. It is also the
        road a re-sent media takes when it is over the same ceiling, which is what
        ``media_kind`` is for: the splitter's parts are video or audio, while a
        re-send can be a document too.

        *user_id* is the requester's, so the send resolves the session the rest of
        the pipeline uses for them instead of whatever account is configured
        first; the uploader falls back on its own when a user has no session.
        *as_document* carries the ``/usersettings`` preference through MTProto too -
        the Bot API branch of this same delivery honours it.

        Returns True on success, False on failure.
        """
        from utils.userbot_uploader import send_file_via_userbot

        # ``media_kind`` only ever forces audio (see userbot_uploader); a document
        # is inferred from ``as_document`` and its extension, so the video default
        # is what a split part keeps.
        _media_kind = "audio" if as_audio else (media_kind or "video")
        _thumb_path = None

        # Probe metadata for video parts (audio doesn't need video metadata)
        if not as_audio and os.path.exists(file_path):
            try:
                from utils.ffmpeg_runner import probe_video_for_delivery

                _meta, _auto_thumb = await probe_video_for_delivery(file_path)
                if _auto_thumb and os.path.exists(_auto_thumb):
                    _thumb_path = _auto_thumb
            except Exception:
                logger.debug("handlers: probe_video_for_delivery failed for userbot send")

        # Build audio metadata if needed
        _audio_meta = None
        if as_audio:
            # Same title the Bot API path sends: the media's own, or its name when
            # it carries none, always with the part number that tells the parts
            # apart in a player.
            _title, _performer = _source_media_tags(current_file)
            _title = f"{_title or _safe_media_stem(current_file.get('name'))} ({label})"
            _audio_meta = {
                # The part's own length. Pyrogram sends the duration it is handed,
                # so leaving this unstated is what makes a long part arrive as
                # 00:00 - the same blank the Bot API branch above has to state its
                # way out of (see _audio_delivery_duration).
                "duration": await _audio_delivery_duration(file_path),
                "title": _title,
                "performer": _performer or None,
            }

        try:
            msg_id = await send_file_via_userbot(
                chat_id=chat_id,
                file_path=file_path,
                caption=caption,
                media_kind=_media_kind,
                delivery_name=delivery_name,
                video_meta=None,  # Will be probed inside
                thumb_path=_thumb_path,
                audio_meta=_audio_meta,
                user_id=user_id,
                # Audio is never sent as a document: the player that makes a music
                # file useful is lost that way, which is the rule every other
                # delivery path in this bot follows as well.
                as_document=bool(as_document) and not as_audio,
            )
            if msg_id:
                logger.info("handlers: sent %s via userbot (msg_id=%s)", label, msg_id)
                return True
            return False
        except Exception:
            logger.exception("handlers: userbot send failed for %s", label)
            return False
        finally:
            # Cleanup thumbnail if we created one
            if _thumb_path and os.path.exists(_thumb_path):
                with contextlib.suppress(Exception):
                    os.remove(_thumb_path)

    async def _send_audio_via_userbot(
        self,
        chat_id: int,
        file_path: str,
        caption: str,
        delivery_name: str,
        current_file: dict,
        *,
        user_id: int | None = None,
    ) -> bool:
        """Send one audio result over MTProto, for a file the Bot API will not carry.

        The Bot API refuses anything over ``BOT_API_MAX_BYTES`` (50MB by default),
        and a lossless target reaches that long before the media it came from does:
        a WAV runs about 10MB a minute, so Convert Format → WAV could only ever work
        for a short clip, and the over-limit send failed *after* the encode with
        nothing said. This is the delivery a large split part already takes, and the
        worker takes it for its own over-limit outputs: the userbot carries the file
        and its player tags, whatever its size.

        Returns True when the file was sent.
        """
        from utils.userbot_uploader import send_file_via_userbot

        _title, _performer = _source_media_tags(current_file)
        _audio_meta = {
            # Stated, not left to the uploader: Pyrogram sends the duration it is
            # handed, and 0 is what a player shows for a long track
            # (see _audio_delivery_duration).
            "duration": await _audio_delivery_duration(file_path),
            "title": _title or _safe_media_stem(current_file.get("name")),
            "performer": _performer or None,
        }
        try:
            msg_id = await send_file_via_userbot(
                chat_id=chat_id,
                file_path=file_path,
                caption=caption,
                media_kind="audio",
                delivery_name=delivery_name,
                audio_meta=_audio_meta,
                user_id=user_id,
                # Never a document: the player is the point of an audio result.
                as_document=False,
            )
        except Exception:
            logger.exception("handlers: userbot send failed for %s", delivery_name)
            return False
        if msg_id:
            logger.info("handlers: sent %s via userbot (msg_id=%s)", delivery_name, msg_id)
            return True
        return False

    async def _deliver_inline_result(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        output_path: str,
        current_file: dict | None,
        *,
        kind: str,
        delivery_name: str | None = None,
        caption: str | None = None,
        notify=None,
    ) -> bool:
        """Send what an in-process conversion produced, whatever its size.

        Fade, trim, merge-audio, normalize and bitrate all encode here and hand the
        result straight to Telegram, which is the one place the size tiers have to
        be applied - and they are the tiers every other delivery in this bot uses:

        * over ``config.BOT_API_MAX_BYTES`` (50MB by default) the Bot API refuses
          the upload outright, so the file goes over MTProto through the userbot,
          the road an over-limit split part and an over-limit subtitle merge
          already take;
        * everything else keeps the ordinary delivery - which is what carries the
          streamed header (``supports_streaming``) plus the probed duration and
          dimensions of a video, and the media's own title/performer plus its
          stated length for audio.

        A result over the ceiling with the userbot switched off is reported as
        exactly that rather than attempted, because Telegram's own "file is too
        big" arrives *after* the encode and reads as the button having failed.
        The same goes for a send that fails for any other reason, so no caller is
        left rendering a success it cannot back up.

        ``notify`` is the caller's own reporter (an async callable taking the
        text); it is used for the failure cases only. Returns True when the file
        was delivered.
        """

        def _mb(value: int) -> int:
            return max(1, value // 1024 // 1024)

        async def _fail(message: str) -> bool:
            """Tell the user why the result did not arrive, through the caller."""
            logger.warning("handlers: %s could not be delivered: %s", name, message)
            if notify is not None:
                with contextlib.suppress(Exception):
                    await notify(message)
            else:
                with contextlib.suppress(Exception):
                    await context.bot.send_message(chat_id=chat_id, text=message)
            return False

        size = 0
        with contextlib.suppress(OSError):
            size = os.path.getsize(output_path) if output_path else 0
        user_id = getattr(getattr(update, "effective_user", None), "id", None)
        chat_id = getattr(getattr(update, "effective_chat", None), "id", None)
        name = delivery_name or os.path.basename(output_path or "") or "result"
        text = caption if caption is not None else _metadata_caption(current_file)
        _as_document = kind != "audio" and _user_upload_mode(user_id) == _UPLOAD_MODE_FILE
        # Read tolerantly, the way every other ceiling check here does: a test or a
        # stripped-down config object without the constant means "no ceiling", not
        # an exception in the middle of a delivery.
        _ceiling = int(getattr(config, "BOT_API_MAX_BYTES", 0) or 0)

        if _ceiling and size > _ceiling:
            if not getattr(config, "ENABLE_USERBOT", False):
                return await _fail(
                    f"❌ The result is {_mb(size)}MB — over Telegram's Bot API limit "
                    f"({getattr(config, 'BOT_API_MAX_MB', 50)}MB) and the userbot is off, "
                    "so it cannot be delivered."
                )
            if kind == "audio":
                sent = await self._send_audio_via_userbot(
                    chat_id, output_path, text, name, current_file or {}, user_id=user_id
                )
            else:
                sent = await self._send_part_via_userbot(
                    chat_id,
                    output_path,
                    text,
                    name,
                    False,
                    current_file or {},
                    name,
                    user_id=user_id,
                    as_document=_as_document,
                )
            if sent:
                return True
            return await _fail(
                f"❌ The result is {_mb(size)}MB — over Telegram's Bot API limit, and the userbot could not send it."
            )

        try:
            if kind == "audio":
                # The output's own length: a re-encode can change it, and Telegram
                # will not derive it for a long clip (see _audio_delivery_duration).
                _duration = await _audio_delivery_duration(output_path)
                with open(output_path, "rb") as audio_file:
                    await context.bot.send_audio(
                        chat_id=chat_id,
                        audio=audio_file,
                        caption=text,
                        **_audio_tag_kwargs(current_file, name, _duration),
                        filename=name,
                    )
            else:
                # The streamed delivery: the header and the probed metadata are
                # set here rather than left to a bare document send.
                await self._send_video_result(
                    context.bot,
                    chat_id,
                    output_path,
                    caption=text,
                    delivery_name=name,
                    upload_mode=_user_upload_mode(user_id),
                )
        except Exception:
            logger.exception("handlers: could not deliver %s", name)
            return await _fail(f"❌ {name} was produced but could not be sent.")
        return True

    async def _redeliver_current_media(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        *,
        caption: str | None = None,
        keep_caption: bool = False,
        success_note: str = "",
        announce: bool = True,
    ) -> bool:
        """Send the loaded media again, captioned afresh, without re-encoding it.

        This is the one re-send behind the Caption Editor and the Media Forwarder
        (a cover re-forward: the bot sends the copy, so its header is the bot's),
        and it is ordered to cost as little as the delivery allows:

        1. the media's stored object is looked up first
           (:meth:`_adopt_stored_source`: a descriptor ``input_key`` validated by
           a HEAD, else the key derived from the media's own identity). That is
           the S3 check every other button makes, and it is metadata-only - no
           bytes leave the bucket to find out where the media already lives;
        2. the cheapest re-send there is: Telegram **copies** the message this bot
           already holds (:meth:`_copy_source_message`). No bytes move at all - no
           bucket read, no download, no upload - and the copy is a new message
           from the bot, which is what "the bot's own header" means. It is what a
           repeated re-forward of any media, of any size, costs;
        3. copy not possible (the source message is gone, or the delivery is not
           the media's own kind - a video the user asked to receive as a file)?
           Then what the copy would have been made of: a file_id Telegram already
           holds (the same bytes, for nothing), a local copy the user just sent,
           or the stored object fetched once (one bucket read, no Telegram);
        4. none of those? Then the media itself is fetched once, the step every
           other button takes (:meth:`_ensure_current_file_downloaded`). A media
           the user has just sent has nothing else to offer: registration is
           lazy, so the upload was never downloaded, no delivery has cached a
           file_id for it, and it is not in the bucket yet. This used to be
           answered with "send the file again" - which the user had just done,
           so the button looked broken on exactly the media it is most used on;
        5. a media over the Bot API's ceiling takes the userbot (MTProto) path -
           the same road a large split part takes - so a big media is delivered
           rather than reported as too large;
        6. the send itself goes through the standard delivery helpers, which try
           the cached token before uploading, so "1" to "3" together make a
           captioned re-forward of an already-delivered media free - and "4"
           makes one of a freshly sent media merely cost its own transfer.

        ``keep_caption=True`` turns the re-send into a plain forward: the media
        goes out with the caption *it* arrived with - recorded at ingest
        (:func:`_original_caption`) - and with no caption at all when it arrived
        bare. The bot's own caption is never built on this path, so a filename or
        an object-storage key can never be presented as words the media carried.
        This is what 📤 Media Forwarder and 📤 Forward Batch ask for: forwarding is
        not captioning. The copy route keeps the original words for free by
        omitting the caption (Telegram preserves it); the byte-moving routes carry
        the recorded words, or none.

        ``announce=False`` suppresses the notes this re-send makes about itself, so
        a caller that re-sends several media - the batch forward - can report once
        instead of once per file; the return value says the same thing either way.

        Returns True when the media was sent.
        """
        current_file = (session or {}).get("current_file") or {}

        async def _say(note: str) -> None:
            """The re-send's own note - or nothing when a batch is doing the talking."""
            if announce:
                await self._reply_to_press(update, context, note)

        if not current_file:
            await _say("❌ No media loaded. Send a file first.")
            return False

        user_id = update.effective_user.id if update.effective_user else None
        chat_id = update.effective_chat.id
        _uid = current_file.get("file_unique_id")
        kind = str(current_file.get("type") or "document").lower()
        if kind not in ("video", "audio", "photo", "document"):
            kind = "document"
        if keep_caption:
            # Forward, don't caption: the media's own words, or none at all when it
            # arrived bare. _original_caption answers None rather than "" so the
            # copy route knows to leave the source's caption alone.
            text = _original_caption(current_file)
            if text is None and _is_opaque_caption((current_file or {}).get("original_caption")):
                # The media arrived captioned with a machine token - its own file
                # reference, or a hash a source stamped on it. A forward must not
                # carry that, and the copy route *preserves* the source's caption
                # when the field is omitted - so the caption is set to empty,
                # which clears it instead of leaving the token under the media.
                text = ""
        else:
            text = caption if caption is not None else _metadata_caption(current_file)

        # The user's own upload preference turns a video result into a file (the
        # same bytes, in the document view - see /usersettings). It is applied by
        # choosing the delivery helper here rather than by asking the video helper
        # for it, because that branch reports no file_id and so cannot tell a
        # delivered copy from a failed one.
        if kind == "video" and _user_upload_mode(user_id) == _UPLOAD_MODE_FILE:
            kind = "document"

        # (1) The one stored-source check: it records the object this media
        # already has, so step (3) can read it instead of pulling the media down
        # Telegram again. Best-effort - a bucket that cannot answer changes
        # nothing about the re-send.
        with contextlib.suppress(Exception):
            await self._adopt_stored_source(current_file, session=session, user_id=user_id)

        # (2) The cheapest re-send there is: a copy of the message this bot already
        # holds, made by Telegram. Only when the copy would deliver the media the
        # way this delivery has to - a video the user asked to receive as a file
        # must not come back as a video.
        _source_kind = str(current_file.get("type") or "document").lower()
        if _source_kind == kind and await self._copy_source_message(
            context, current_file, chat_id=chat_id, caption=text
        ):
            logger.info(
                "handlers: re-sent %s by copying the message Telegram holds (no bytes moved)",
                current_file.get("name"),
            )
            if success_note:
                await _say(success_note)
            return True

        # (3) What the copy would have been made of.
        _token = await self._get_cached_file_id(kind, file_unique_id=_uid)
        local_path = self._local_copy(current_file)
        if not local_path:
            _key = current_file.get("input_key")
            if _key:
                local_path = await self._download_stored_source(current_file, _key)
        _fetch_error = ""
        if not local_path and not _token:
            # Nothing to re-send *from* yet: a media the user just sent is
            # registered lazily (the upload is not downloaded until an action
            # needs the bytes), nothing has cached a file_id for it, and it is not
            # in the bucket either. Fetch it - the same step every other button
            # takes - instead of answering with "send the file again", which is
            # what the user had just done. The fetch leaves either a local copy or
            # the whole object in storage; both are re-read below.
            _fetching = None
            if announce:
                with contextlib.suppress(Exception):
                    _fetching = await self._say_in_chat(update, context, "⬇️ Fetching the media to re-send…")
            # Re-sending is not a conversion: the previous button's pipeline
            # declaration must not be what fetches this source.
            _clear_pipeline_conversion(current_file)
            try:
                await self._ensure_current_file_downloaded(update, context, session)
            except Exception as exc:
                _fetch_error = str(exc) or exc.__class__.__name__
                logger.exception("handlers: could not fetch the media to re-send")
            if _fetching is not None:
                with contextlib.suppress(Exception):
                    await _fetching.delete()
            current_file = (session or {}).get("current_file") or current_file
            local_path = self._local_copy(current_file)
            if not local_path:
                _key = current_file.get("input_key")
                if _key:
                    local_path = await self._download_stored_source(current_file, _key)
            if caption is None and not keep_caption:
                # The fetch records the ingest's probe verdict (title/performer),
                # which is what the media's own caption is built from.
                text = _metadata_caption(current_file)

        if not local_path and not _token:
            # The note is plain text, so the fetch's own reason reads as a sentence
            # rather than as a code span Telegram would not render.
            _detail = f"\n{_fetch_error}" if _fetch_error else ""
            await _say(
                "❌ The media could not be fetched to re-send it - it is not on disk, "
                "not in storage, and Telegram would not hand it over."
                + _detail
                + "\nSend the file again and press the button once more."
            )
            return False

        _name = _redelivery_name(current_file, kind, local_path)
        _size = 0
        with contextlib.suppress(OSError):
            _size = os.path.getsize(local_path) if local_path else 0

        # (3) Over the Bot API's ceiling the userbot carries it, caption and all.
        # Only reachable with the bytes in hand: a token Telegram still holds is a
        # Bot API token by construction.
        if local_path and _size > config.BOT_API_MAX_BYTES and getattr(config, "ENABLE_USERBOT", False):
            if kind == "audio":
                sent = await self._send_audio_via_userbot(
                    chat_id, local_path, text, _name, current_file, user_id=user_id
                )
            else:
                sent = await self._send_part_via_userbot(
                    chat_id,
                    local_path,
                    text,
                    _name,
                    False,
                    current_file,
                    _name,
                    user_id=user_id,
                    as_document=(kind == "document"),
                    media_kind="document" if kind == "document" else None,
                )
            if sent:
                if success_note:
                    await _say(success_note)
                return True
            await _say("❌ The media is too large for the Bot API and the userbot could not send it.")
            return False

        # (4) The standard delivery helpers: each tries the cached file_id first
        # (so a stored token costs no upload at all), falls back to the bytes when
        # Telegram refuses it, names the copy after the media and states an audio
        # file's own length. They are handed an empty path only when Telegram's own
        # copy is all there is - a refused token then has nothing to fall back on,
        # which the failure says plainly rather than closing over.
        try:
            if kind == "video":
                sent = bool(
                    await self._send_video_result(
                        context.bot,
                        chat_id,
                        local_path or "",
                        caption=text,
                        delivery_name=_name,
                        file_unique_id=_uid,
                    )
                )
            elif kind == "audio":
                # The media's own length, stated: Telegram will not derive it for
                # a long clip (see _audio_delivery_duration).
                _duration = await _audio_delivery_duration(local_path)
                sent = bool(
                    await self._send_audio_result(
                        context.bot,
                        chat_id,
                        local_path or "",
                        caption=text,
                        filename=_name,
                        file_unique_id=_uid,
                        **_audio_tag_kwargs(current_file, _name, _duration),
                    )
                )
            elif kind == "photo":
                sent = bool(
                    await self._send_photo_result(
                        context.bot, chat_id, local_path or "", caption=text, file_unique_id=_uid
                    )
                )
            else:
                sent = bool(
                    await self._send_document_result(
                        context.bot,
                        chat_id,
                        local_path or "",
                        caption=text,
                        filename=_name,
                        file_unique_id=_uid,
                    )
                )
        except Exception:
            logger.exception("handlers: re-sending the media failed")
            sent = False

        if sent:
            if success_note:
                await _say(success_note)
        elif local_path:
            await _say("❌ Could not re-send the media.")
        else:
            await _say(
                "❌ Telegram would not re-use its stored copy and the media is not on "
                "disk. Send the file again and press the button once more."
            )
        return sent

    async def _copy_source_message(
        self,
        context: ContextTypes.DEFAULT_TYPE,
        current_file: dict,
        *,
        chat_id: int,
        caption: str | None = None,
    ) -> bool:
        """Re-send the media by copying the message this bot already holds.

        ``copyMessage`` is the cheapest cover re-forward there is: Telegram copies
        the media it already has, so no bytes move at all - no bucket read, no
        download, no upload - and the copy is a *new message from the bot*, which
        is exactly what "the bot's own header" means (forwarding would keep the
        original's "Forwarded from …"). A caption is set only when the caller
        passes one; ``None`` omits the field, and Telegram then keeps the caption
        the source message already has - which is how a plain forward sends the
        media as it is. Otherwise the caption is replaced with the one this
        delivery carries, which is what makes it the same re-send as the byte-moving
        routes and not a second feature.

        The message copied is the one **the bot itself received** - the same chat,
        ``msg_id`` - because that is the copy it is guaranteed to be able to read.
        A forwarded media also records where it was forwarded *from*
        (``forward``), and that is what the download paths need, but a source
        channel the bot is not in cannot be copied from: taking it would turn the
        one free route into a failed call plus a download. The forward source is
        used only when it is all that was recorded.

        Also the only route with no size ceiling: the Bot API's upload limit does
        not apply to a copy, so a media far over it can still be re-forwarded
        without the userbot.

        Returns True when the copy was sent. False - the source message is gone, was
        never recorded, or the chat is not readable by this bot - sends the caller
        on to the routes that move bytes, which is why nothing here is logged as a
        failure the user has to read.
        """
        # The bot's own received message first: it is in a chat the bot is by
        # definition able to read.
        source_chat = current_file.get("chat_id") or current_file.get("forward_chat_id")
        source_message = current_file.get("msg_id") or current_file.get("message_id")
        if source_chat is None or source_message is None:
            source_chat, source_message = _extract_large_file_source(current_file)
        if source_chat is None or source_message is None:
            # Nothing to copy *from*: a media restored from the cache without its
            # message coordinates, say. Not an error - just a route this media
            # cannot take.
            logger.debug("handlers: no source message recorded to copy %s from", current_file.get("name"))
            return False
        try:
            _copy_kwargs = {
                "chat_id": chat_id,
                "from_chat_id": source_chat,
                "message_id": int(source_message),
            }
            # No caption means "keep the one the media already has": Telegram
            # preserves it when the field is absent, so a forward that adds no
            # words also keeps the words the media arrived with.
            if caption is not None:
                _copy_kwargs["caption"] = caption
            await context.bot.copy_message(**_copy_kwargs)
        except Exception as error:
            # The message may be deleted, or in a chat this bot cannot read. The
            # bytes routes are the answer, so this is one line and no notice.
            logger.info(
                "handlers: could not copy %s/%s to re-send %s (%s); fetching instead",
                source_chat,
                source_message,
                current_file.get("name"),
                error,
            )
            return False
        return True

    async def forward_batch(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
    ) -> int:
        """📤 the whole collected batch: every media re-sent by the bot itself.

        The same cover re-forward the single 📤 Media Forwarder makes, applied to
        the batch (``bulk_list``, else the merge list, else the loaded file), so
        every copy arrives from the bot instead of carrying the ``Forwarded from
        …`` the original came with. Each entry goes through
        :meth:`_redeliver_current_media`, which is the one implementation of the
        re-send: the cached file_id where Telegram has one, the local copy or the
        stored object only when it does not - so a batch of media the bot already
        delivered costs no bucket read and no upload.

        Like the single button, each entry is forwarded **as it is**: the caption
        it arrived with, and none at all when it arrived bare (``keep_caption``),
        so a batch forward never stamps the bot's own caption onto the files.

        Forwarding is not consumption: the batch is left exactly as it was, so
        the same list can still be applied or forwarded again.

        One message carries the whole run: it is posted as the run's progress line
        and *edited* as each file goes out (``3/12 — two.mp4``), ending as the
        summary. The per-file notes of the single-media re-send are suppressed -
        thirty files must not put thirty messages in the chat - but a batch whose
        files each have to be fetched first would otherwise sit silent for minutes
        with nothing to show for it, and a batch that only half arrived still has
        to say which half.

        That one line also carries a **⏹️ Stop forward** button. The run is a loop
        here rather than a job in a worker, so stopping it is a flag the loop reads
        between files: the file being fetched right now always finishes - a
        half-fetched media is not a state anything can use - and nothing after it
        starts. The batch itself is untouched, so the rest can be forwarded later or
        applied as it is.

        Returns the number of media sent.
        """
        user_id = getattr(update.effective_user, "id", None)
        sess = session or self.user_sessions.get(user_id, {})

        entries: list[dict] = []
        for item in sess.get("bulk_list") or sess.get("merge_list") or []:
            entry = _normalize_bulk_item(item)
            if entry is not None and entry not in entries:
                entries.append(entry)
        if not entries and sess.get("current_file"):
            entries = [sess["current_file"]]

        if not entries:
            await self._reply_to_press(
                update,
                context,
                "❌ The batch is empty.\nSend the file(s) first - they are collected "
                "automatically - then press 📤 Forward Batch.",
            )
            return 0

        total = len(entries)

        # The run's own token, not just the chat: the Stop button carries it, so a
        # press stops *this* run and never a second one started from the same chat.
        run_key = f"{getattr(update.effective_chat, 'id', None)}:{uuid.uuid4().hex[:8]}"
        cancel_flag: list = [False]
        _batch_forward_cancel_flags[run_key] = cancel_flag
        stop_markup = _batch_forward_stop_markup(run_key)

        def _progress_text(done: int, current: str = "") -> str:
            """The run's one line: what it has done, and what it is on now.

            A media that has to be fetched first takes as long as its transfer,
            so the line names the file being worked on and the file's own place in
            the batch - the same shape the worker's per-batch bar uses.
            """
            head = f"📤 Batch forward: {done}/{total} sent"
            return f"{head}\n⏳ {current}" if current else head

        status = None
        _last_edit = [0.0]

        async def _refresh(done: int, current: str = "", *, force: bool = False) -> None:
            """Edit the run's line, paced so a fast batch cannot flood the chat."""
            if status is None:
                return
            now = time.monotonic()
            if not force and (now - _last_edit[0]) < _BATCH_FORWARD_EDIT_SECONDS:
                return
            _last_edit[0] = now
            with contextlib.suppress(Exception):
                # The button rides every edit, so the run stays stoppable for as
                # long as it is going on.
                await status.edit_text(_progress_text(done, current), reply_markup=stop_markup)

        sent = 0
        failed: list[str] = []
        try:
            # Posted before the first file and edited for the rest of the run, so a
            # batch costs one message and never goes quiet. A press has no message of
            # its own, so this is a new message; a command's reply is edited instead.
            status = await self._say_in_chat(
                update,
                context,
                _progress_text(0, _bulk_display_name(entries[0])),
                reply_markup=stop_markup,
            )

            for index, entry in enumerate(entries):
                if cancel_flag[0]:
                    # A press landed while the previous file was going out. The file
                    # in progress finished (a half-fetched media is not a state
                    # anything can use); nothing after it starts.
                    break
                current = _bulk_display_name(entry)
                await _refresh(sent, current)
                try:
                    ok = await self._redeliver_current_media(
                        update,
                        context,
                        # A throwaway session: the re-send writes the stored key back
                        # onto its own ``current_file``, and working through a batch
                        # must never re-point the loaded file at whichever entry is
                        # being sent.
                        {"current_file": entry},
                        keep_caption=True,
                        announce=False,
                    )
                except Exception:
                    # One unreadable entry must not take the rest of the batch with
                    # it: it is named in the summary and the loop carries on.
                    logger.exception("handlers: batch forward could not re-send %s", current)
                    ok = False
                if ok:
                    sent += 1
                else:
                    failed.append(current)
                if index + 1 < total:
                    await _refresh(sent, _bulk_display_name(entries[index + 1]))

            stopped = cancel_flag[0]
            if stopped:
                lines = [f"⏹️ Batch forward stopped: sent {sent} of {total} file(s) before you stopped it."]
                remaining = total - sent - len(failed)
                if remaining > 0:
                    # The rest were never attempted, so they are not failures: they
                    # are still there, which is what the user wants to know.
                    lines.append(f"• {remaining} file(s) are still in the batch — press 📤 Forward Batch to continue.")
            else:
                lines = [f"📤 Batch forward: sent {sent} of {total} file(s) as new copies from the bot."]
            if failed:
                shown = ", ".join(failed[:8])
                if len(failed) > 8:
                    shown += f", … (+{len(failed) - 8} more)"
                lines.append(f"❌ Not re-sent: {shown}")
            summary = "\n".join(lines)
            if status is not None:
                # The run's own line becomes the result: one message for the whole
                # batch, from its first file to its last. ``reply_markup=None`` takes
                # the Stop button away with the run - a finished forward has nothing
                # left to stop.
                with contextlib.suppress(Exception):
                    await status.edit_text(summary, reply_markup=None)
            else:
                await self._reply_to_press(update, context, summary)
        finally:
            # Only this run's own entry: a later run's flag must survive this one.
            # Unregistered for the whole run, not just the loop, so a failure before
            # the first file cannot leave a flag nothing will ever read.
            if _batch_forward_cancel_flags.get(run_key) is cancel_flag:
                _batch_forward_cancel_flags.pop(run_key, None)

        logger.info("handlers: batch forward for user %s — %d/%d sent", user_id, sent, total)
        return sent

    async def _handle_split_request(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        user_input: str,
    ) -> None:
        """Turn the timing the user typed into parts, then deliver them in order.

        The split itself is one stream copy of the source into a set of files, so
        it works the same for a video and for an audio file (the part extension is
        what differs) and costs seconds rather than the length of the media.
        """
        current_file = (session or {}).get("current_file") or {}
        kind = str(current_file.get("type") or "").lower()
        if kind not in ("video", "audio"):
            await update.message.reply_text("❌ Load a video or an audio file, then press the split button.")
            return

        try:
            mode, value, end = _parse_split_request(user_input)
        except ValueError as exc:
            await update.message.reply_text(
                f"❌ {exc}.\nSend the length of each part (`10:00`, `01:00:00`, `30m`), "
                "a number of equal parts (`4`), or a single range (`00:10-00:20`)."
            )
            return

        ext = (
            file_utils.safe_extension(current_file.get("name"), ".mp3" if kind == "audio" else ".mp4")
            if file_utils is not None
            else (".mp3" if kind == "audio" else ".mp4")
        )
        # Telegram labels plenty of audio uploads as video; the extension is the
        # better answer for which delivery to use.
        as_audio = kind == "audio" or ext in _AUDIO_SPLIT_EXTS

        # Metered like the trimmer, and checked before the source is resolved: a
        # rate-limited user must not start a download - or a stream copy - at all.
        if not await self._check_conversion_quota(update, context):
            return

        source_path = await self._split_local_source(current_file, session)
        fetch_error = ""
        if not source_path:
            # A media the user just sent is registered *lazily*: the upload was
            # not downloaded, and nothing was streamed to the bucket either,
            # because the bytes are only fetched when an action needs them.
            # Every other action asks for that fetch here (see
            # ``_ensure_current_file_downloaded``); the splitter used to skip
            # the step and answer a fresh upload with "send the media again".
            fetching = None
            with contextlib.suppress(Exception):
                fetching = await update.message.reply_text("⬇️ Fetching the media to split…")
            # Splitting writes several parts from one source, which is not a
            # pipeline job shape: clear a declaration left by the last conversion.
            _clear_pipeline_conversion(current_file)
            try:
                await self._ensure_current_file_downloaded(update, context, session)
            except Exception as exc:
                fetch_error = str(exc) or exc.__class__.__name__
                logger.exception("handlers: could not fetch the source to split")
            current_file = (session or {}).get("current_file") or current_file
            source_path = await self._split_local_source(current_file, session)
            if fetching is not None:
                with contextlib.suppress(Exception):
                    await fetching.delete()
        if not source_path:
            detail = f"\n`{fetch_error}`" if fetch_error else ""
            await update.message.reply_text(
                "❌ I could not get the source file to split it."
                + detail
                + "\nSend the media again and press the split button."
            )
            return

        # Known for the part-based modes: a *copy* can only cut on the source's
        # keyframes, so the length that comes back is not always the one that was
        # asked for, and the reply has to say so rather than claim a length ffmpeg
        # never produced. A single range is one cut and needs no length of its own.
        duration = 0.0
        if mode != "range":
            duration = await self._split_source_duration(current_file, source_path)
        if mode == "parts":
            try:
                seconds = segment_seconds_for_parts(duration, int(value))
            except ValueError:
                await update.message.reply_text(
                    "❌ I could not read this file's duration, so equal parts are not possible. "
                    "Send the part length instead (e.g. `10:00`)."
                )
                return
        else:
            seconds = float(value)

        # The parts are named after the media itself: ``Concert.mp4`` becomes
        # ``Concert.001.mp4``, ``Concert.002.mp4``, ... - the original name
        # preserved, which is also what the delivery uses.
        stem = _safe_media_stem(current_file.get("name"))
        out_dir = os.path.join(getattr(config, "OUTPUT_PATH", "storage/output"), f"split_{uuid.uuid4().hex}")
        status_message = None
        with contextlib.suppress(Exception):
            status_message = await update.message.reply_text("✂️ Splitting…")

        try:
            if mode == "range":
                # One part out of the middle: the same stream copy, cut once.
                from tasks.conversion_tasks import trim_media

                os.makedirs(out_dir, exist_ok=True)
                target = os.path.join(out_dir, f"{stem}.001{ext}")
                ok, message = await trim_media(source_path, target, format_clock(value), format_clock(float(end or 0)))
                parts = [target] if ok and os.path.exists(target) else []
            else:
                from tasks.conversion_tasks import split_media_segments

                ok, parts, message = await split_media_segments(
                    source_path,
                    out_dir,
                    seconds,
                    ext=ext,
                    stem=stem,
                    # The ingest already probed this media, so its tags need no
                    # second read - and a media that carries none still gets the
                    # name it does have stated on each part.
                    source_meta=current_file.get("_source_metadata"),
                )
            if not parts:
                detail = (message or "").strip()[:200]
                text = "❌ The split produced no parts." + (f"\n`{detail}`" if detail else "")
                if status_message is not None:
                    with contextlib.suppress(Exception):
                        await status_message.edit_text(text)
                else:
                    await update.message.reply_text(text)
                return

            # The split produced parts - optionally filter out obviously broken tail parts.
            # MP3 frame quantization can produce a final part that is just 1-2 frames
            # (e.g. 879 bytes = ~52ms of audio at 128kbps) which is unreadable noise,
            # not real content. A 0.5s tail (~8KB at 128kbps) is real and must be kept.
            #
            # We detect junk by checking if the part is both tiny AND the last part:
            # - Real short tails are meaningful content the user asked for (e.g. 10.5s
            #   video split into 10s parts gives a 0.5s final part).
            # - Junk tails are frame quantization artifacts: too small to be useful.
            #
            # Threshold: <1KB AND is the last part AND audio → likely junk.
            # Video parts are never filtered (keyframe alignment is the constraint there).
            _junk_threshold_bytes = 1024  # 1KB: below this for audio tail, likely frame quantization noise
            _junk_parts = []
            if as_audio and parts:
                _last_part = parts[-1]
                _last_size = os.path.getsize(_last_part) if os.path.exists(_last_part) else 0
                _last_ext = os.path.splitext(_last_part)[1].lower()
                if _last_size < _junk_threshold_bytes and _last_ext in _AUDIO_SPLIT_EXTS:
                    _junk_parts = [_last_part]
                    logger.info(
                        "handlers: split produced a junk MP3 tail part (<1KB, last part) - not delivering: %s",
                        _split_part_name(current_file, _last_part, len(parts), len(parts)),
                    )
            _delivery_parts = [p for p in parts if p not in _junk_parts]
            _junk_count = len(_junk_parts)

            _sent = await self._deliver_split_parts(
                update, context, current_file, _delivery_parts, status_message=status_message, as_audio=as_audio
            )

            if mode == "range":
                summary = f"✅ Cut {format_clock(value)}–{format_clock(float(end or 0))} out and sent it."
            elif len(parts) == 1 and duration > seconds * 1.05:
                # One part for a media that is *longer* than the part length: the
                # cut was impossible, not unnecessary. Saying "the file is shorter
                # than one part" here was simply false (a 24s video whose only
                # keyframe is the first one comes back whole for "5s parts").
                summary = (
                    f"✅ The whole file was sent as it is: it is {format_clock(duration)} long and its next "
                    f"keyframe is farther away than {format_clock(seconds)}. Without re-encoding a split can only "
                    "cut on a keyframe, so there was nowhere to cut - ask for a longer part."
                )
            elif len(parts) == 1:
                # The media is shorter than the part length: nothing to cut.
                summary = "✅ The file is shorter than one part, so it was sent as it is."
            else:
                # Say when the count is short of what was asked, because that is
                # the same keyframe rule showing up again: with no keyframe at the
                # target the previous part simply keeps going.
                whole, remainder = divmod(duration, seconds) if seconds else (0, 0)
                expected = max(1, int(whole) + (1 if remainder else 0))
                _delivered = _sent if _sent is not None else (len(parts) - _junk_count)
                summary = f"✅ Split into {len(parts)} parts of {format_clock(seconds)}, sent {_delivered} in order."
                if _junk_count > 0:
                    summary += f"\n(Filtered {_junk_count} junk tail part(s) - MP3 frame quantization noise, not real content.)"
                if duration > 0 and len(parts) < expected:
                    summary += f"\n(You asked for {expected}: cuts land on the source's keyframes, so the parts came out longer.)"
            if status_message is not None:
                with contextlib.suppress(Exception):
                    await status_message.edit_text(summary)
            else:
                await update.message.reply_text(summary)
        except Exception:
            logger.exception("handlers: split failed")
            if status_message is not None:
                with contextlib.suppress(Exception):
                    await status_message.edit_text("❌ The split failed.")
        finally:
            # The parts have been sent; the copies on disk have served their
            # purpose. A failure leaves nothing behind either.
            with contextlib.suppress(Exception):
                shutil.rmtree(out_dir, ignore_errors=True)

    async def _split_source_duration(self, current_file: dict, source_path: str) -> float:
        """How long the media is, for turning a part count into a part length.

        The ingest already probed the whole file and left the verdict on the
        session, so that comes first (no second read of the media); only a file
        that was never probed - a plain small upload - is probed here.
        """
        meta = current_file.get("_source_metadata")
        if isinstance(meta, dict):
            with contextlib.suppress(TypeError, ValueError):
                duration = float(meta.get("duration") or 0.0)
                if duration > 0:
                    return duration
        with contextlib.suppress(Exception):
            from utils.ffmpeg_runner import probe_media

            probed = await probe_media(source_path)
            duration = float((probed or {}).get("duration") or 0.0)
            if duration > 0:
                return duration
        return 0.0

    async def _send_video_result(
        self,
        bot,
        chat_id: int,
        file_path: str,
        caption: str = "",
        thumb_path: str | None = None,
        file_unique_id: str | None = None,
        delivery_name: str | None = None,
        upload_mode: str | None = None,
    ) -> str | None:
        """Send a video file with probed metadata (duration, width, height, thumbnail).

        Uses the shared ``probe_video_for_delivery`` utility to extract video
        metadata and generate a thumbnail, then calls send_video with all
        available info so Telegram shows the video's duration, dimensions,
        and thumbnail.

        Returns the Telegram file_id of the sent video, or None on failure.
        The file_id is cached for reuse on subsequent sends of the same media
        to avoid repeated egress from IDrive/object storage.

        Args:
            file_unique_id: Optional stable identifier for the video content.
                If provided, the resulting file_id will be cached for reuse.
        """
        _vid_duration = None
        _vid_width = None
        _vid_height = None
        _thumb_path = thumb_path
        _cleanup_thumb = False

        # ── Use shared probe+thumbnail utility ──
        try:
            from utils.ffmpeg_runner import probe_video_for_delivery

            _meta, _auto_thumb = await probe_video_for_delivery(file_path)
            if _meta:
                _vid_duration = _meta.get("duration")
                _vid_width = _meta.get("width")
                _vid_height = _meta.get("height")
            if not _thumb_path and _auto_thumb and os.path.exists(_auto_thumb):
                _thumb_path = _auto_thumb
                _cleanup_thumb = True
            elif _auto_thumb and os.path.exists(_auto_thumb):
                with contextlib.suppress(Exception):
                    os.remove(_auto_thumb)
        except Exception:
            logger.debug("handlers: probe_video_for_delivery failed")

        if str(upload_mode or "").lower() == _UPLOAD_MODE_FILE:
            # The user asked for videos as Telegram documents in /usersettings:
            # the same bytes, sent in the file view instead of as a preview.
            _doc_name = os.path.basename(delivery_name or file_path)
            try:
                with open(file_path, "rb") as _doc_fh:
                    await bot.send_document(
                        chat_id=chat_id,
                        document=_doc_fh,
                        caption=caption,
                        filename=_doc_name,
                    )
                return None
            except Exception:
                logger.exception("handlers: failed to send the video as a document")
                return None

        # ── Try to use cached file_id first ──
        _sent_file_id = None
        if file_unique_id:
            _cached_file_id = await self._get_cached_file_id(
                "video",
                file_unique_id=file_unique_id,
            )
            if _cached_file_id:
                logger.info(
                    "handlers: using cached file_id for video (chat_id=%s), avoiding re-upload",
                    chat_id,
                )
                _send_kwargs = {
                    "chat_id": chat_id,
                    "video": _cached_file_id,
                    "caption": caption,
                    "supports_streaming": True,
                }
                if _vid_duration is not None:
                    _send_kwargs["duration"] = _vid_duration
                if _vid_width is not None:
                    _send_kwargs["width"] = _vid_width
                if _vid_height is not None:
                    _send_kwargs["height"] = _vid_height
                try:
                    if _thumb_path:
                        try:
                            with open(_thumb_path, "rb") as _tf:
                                _send_kwargs["thumbnail"] = _tf
                                _msg = await bot.send_video(**_send_kwargs)
                        except Exception:
                            # The thumbnail may be what Telegram objected to, not
                            # the token: retry without it and keep the retry's
                            # message (this used to drop the result, leaving _msg
                            # unbound). The handle is closed by now, so the kwarg
                            # has to go too or the retry re-sends a dead file.
                            _send_kwargs.pop("thumbnail", None)
                            _msg = await bot.send_video(**_send_kwargs)
                    else:
                        _msg = await bot.send_video(**_send_kwargs)
                except Exception as _cached_exc:
                    if not self._is_stale_file_id(_cached_exc):
                        raise
                    # The token is dead: drop it and fall through to a real
                    # upload, so caching can never cost a delivery.
                    await self._forget_cached_file_id("video", file_unique_id=file_unique_id)
                else:
                    _sent_file_id = getattr(_msg, "video", None)
                    if _sent_file_id and hasattr(_sent_file_id, "file_id"):
                        _sent_file_id = _sent_file_id.file_id
                    return _sent_file_id

        # ── Send with all available metadata (fresh upload) ──
        try:
            with open(file_path, "rb") as _fh:
                _send_kwargs = {
                    "chat_id": chat_id,
                    "video": _fh,
                    "caption": caption,
                    "supports_streaming": True,
                }
                # Without this the video is named after the local output path.
                if delivery_name:
                    _send_kwargs["filename"] = os.path.basename(delivery_name)
                if _vid_duration is not None:
                    _send_kwargs["duration"] = _vid_duration
                if _vid_width is not None:
                    _send_kwargs["width"] = _vid_width
                if _vid_height is not None:
                    _send_kwargs["height"] = _vid_height
                if _thumb_path:
                    try:
                        with open(_thumb_path, "rb") as _tf:
                            _send_kwargs["thumbnail"] = _tf
                            _msg = await bot.send_video(**_send_kwargs)
                    except Exception:
                        # The handle is closed by now, so drop the kwarg rather
                        # than retry the send with a dead file object.
                        _send_kwargs.pop("thumbnail", None)
                        _msg = await bot.send_video(**_send_kwargs)
                else:
                    _msg = await bot.send_video(**_send_kwargs)
                _sent_file_id = getattr(_msg, "video", None)
                if _sent_file_id and hasattr(_sent_file_id, "file_id"):
                    _sent_file_id = _sent_file_id.file_id

                # Cache the file_id for future reuse
                if _sent_file_id and file_unique_id:
                    await self._cache_file_id(
                        "video",
                        _sent_file_id,
                        file_unique_id=file_unique_id,
                    )

                return _sent_file_id
        finally:
            if _cleanup_thumb and _thumb_path and os.path.exists(_thumb_path):
                with contextlib.suppress(Exception):
                    os.remove(_thumb_path)

    # ── Photo delivery helper with file_id caching ───────────────────────
    async def _send_photo_result(
        self,
        bot,
        chat_id: int,
        file_path: str,
        caption: str = "",
        file_unique_id: str | None = None,
    ) -> str | None:
        """Send a photo file with file_id caching.

        Returns the Telegram file_id of the sent photo, or None on failure.
        The file_id is cached for reuse on subsequent sends of the same photo
        to avoid repeated egress from IDrive/object storage.
        """
        # ── Try to use cached file_id first ──
        if file_unique_id:
            _cached_file_id = await self._get_cached_file_id(
                "photo",
                file_unique_id=file_unique_id,
            )
            if _cached_file_id:
                logger.info(
                    "handlers: using cached file_id for photo (chat_id=%s), avoiding re-upload",
                    chat_id,
                )
                try:
                    _msg = await bot.send_photo(
                        chat_id=chat_id,
                        photo=_cached_file_id,
                        caption=caption,
                    )
                except Exception as _cached_exc:
                    if not self._is_stale_file_id(_cached_exc):
                        raise
                    await self._forget_cached_file_id("photo", file_unique_id=file_unique_id)
                else:
                    _sent_file_id = getattr(_msg, "photo", None)
                    if _sent_file_id and hasattr(_sent_file_id, "file_id"):
                        _sent_file_id = _sent_file_id[-1].file_id  # Last photo is highest res
                    return _sent_file_id

        # ── Fresh upload ──
        try:
            with open(file_path, "rb") as _fh:
                _msg = await bot.send_photo(
                    chat_id=chat_id,
                    photo=_fh,
                    caption=caption,
                )
            _sent_file_id = getattr(_msg, "photo", None)
            if _sent_file_id and hasattr(_sent_file_id, "file_id"):
                _sent_file_id = _sent_file_id[-1].file_id  # Last photo is highest res

            # Cache the file_id for future reuse
            if _sent_file_id and file_unique_id:
                await self._cache_file_id(
                    "photo",
                    _sent_file_id,
                    file_unique_id=file_unique_id,
                )

            return _sent_file_id
        except Exception:
            logger.exception("handlers: failed to send photo")
            return None

    # ── Audio delivery helper with file_id caching ───────────────────────
    async def _send_audio_result(
        self,
        bot,
        chat_id: int,
        file_path: str,
        caption: str = "",
        title: str | None = None,
        performer: str | None = None,
        duration: int | None = None,
        filename: str | None = None,
        file_unique_id: str | None = None,
    ) -> str | None:
        """Send an audio file with file_id caching.

        Returns the Telegram file_id of the sent audio, or None on failure.
        The file_id is cached for reuse on subsequent sends of the same audio
        to avoid repeated egress from IDrive/object storage.

        *duration* is stated to Telegram whenever the caller has it: the server
        does not derive a long clip's length, and a player that was never told it
        shows ``00:00`` (see :func:`_audio_delivery_duration`).
        """
        # ── Try to use cached file_id first ──
        if file_unique_id:
            _cached_file_id = await self._get_cached_file_id(
                "audio",
                file_unique_id=file_unique_id,
            )
            if _cached_file_id:
                logger.info(
                    "handlers: using cached file_id for audio (chat_id=%s), avoiding re-upload",
                    chat_id,
                )
                _send_kwargs = {
                    "chat_id": chat_id,
                    "audio": _cached_file_id,
                    "caption": caption,
                }
                if title:
                    _send_kwargs["title"] = title
                if performer:
                    _send_kwargs["performer"] = performer
                if duration:
                    # Stated outright: Telegram does not derive this for a long
                    # clip, and a player left to work it out shows 00:00 forever.
                    _send_kwargs["duration"] = int(duration)
                if filename:
                    _send_kwargs["filename"] = filename
                try:
                    _msg = await bot.send_audio(**_send_kwargs)
                except Exception as _cached_exc:
                    if not self._is_stale_file_id(_cached_exc):
                        raise
                    await self._forget_cached_file_id("audio", file_unique_id=file_unique_id)
                else:
                    _sent_file_id = getattr(_msg, "audio", None)
                    if _sent_file_id and hasattr(_sent_file_id, "file_id"):
                        _sent_file_id = _sent_file_id.file_id
                    return _sent_file_id

        # ── Fresh upload ──
        try:
            with open(file_path, "rb") as _fh:
                _send_kwargs = {
                    "chat_id": chat_id,
                    "audio": _fh,
                    "caption": caption,
                }
                if title:
                    _send_kwargs["title"] = title
                if performer:
                    _send_kwargs["performer"] = performer
                if duration:
                    # Stated outright: Telegram does not derive this for a long
                    # clip, and a player left to work it out shows 00:00 forever.
                    _send_kwargs["duration"] = int(duration)
                if filename:
                    _send_kwargs["filename"] = filename
                _msg = await bot.send_audio(**_send_kwargs)
            _sent_file_id = getattr(_msg, "audio", None)
            if _sent_file_id and hasattr(_sent_file_id, "file_id"):
                _sent_file_id = _sent_file_id.file_id

            # Cache the file_id for future reuse
            if _sent_file_id and file_unique_id:
                await self._cache_file_id(
                    "audio",
                    _sent_file_id,
                    file_unique_id=file_unique_id,
                )

            return _sent_file_id
        except Exception:
            logger.exception("handlers: failed to send audio")
            return None

    # ── Document delivery helper with file_id caching ────────────────────
    async def _send_document_result(
        self,
        bot,
        chat_id: int,
        file_path: str,
        caption: str = "",
        filename: str | None = None,
        file_unique_id: str | None = None,
    ) -> str | None:
        """Send a document file with file_id caching.

        Returns the Telegram file_id of the sent document, or None on failure.
        The file_id is cached for reuse on subsequent sends of the same document
        to avoid repeated egress from IDrive/object storage.
        """
        # ── Try to use cached file_id first ──
        if file_unique_id:
            _cached_file_id = await self._get_cached_file_id(
                "document",
                file_unique_id=file_unique_id,
            )
            if _cached_file_id:
                logger.info(
                    "handlers: using cached file_id for document (chat_id=%s), avoiding re-upload",
                    chat_id,
                )
                _send_kwargs = {
                    "chat_id": chat_id,
                    "document": _cached_file_id,
                    "caption": caption,
                }
                if filename:
                    _send_kwargs["filename"] = filename
                try:
                    _msg = await bot.send_document(**_send_kwargs)
                except Exception as _cached_exc:
                    if not self._is_stale_file_id(_cached_exc):
                        raise
                    await self._forget_cached_file_id("document", file_unique_id=file_unique_id)
                else:
                    _sent_file_id = getattr(_msg, "document", None)
                    if _sent_file_id and hasattr(_sent_file_id, "file_id"):
                        _sent_file_id = _sent_file_id.file_id
                    return _sent_file_id

        # ── Fresh upload ──
        try:
            with open(file_path, "rb") as _fh:
                _send_kwargs = {
                    "chat_id": chat_id,
                    "document": _fh,
                    "caption": caption,
                }
                if filename:
                    _send_kwargs["filename"] = filename
                _msg = await bot.send_document(**_send_kwargs)
            _sent_file_id = getattr(_msg, "document", None)
            if _sent_file_id and hasattr(_sent_file_id, "file_id"):
                _sent_file_id = _sent_file_id.file_id

            # Cache the file_id for future reuse
            if _sent_file_id and file_unique_id:
                await self._cache_file_id(
                    "document",
                    _sent_file_id,
                    file_unique_id=file_unique_id,
                )

            return _sent_file_id
        except Exception:
            logger.exception("handlers: failed to send document")
            return None

    async def handle_archive_document(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        document,
        user_id: int,
        file_name: str,
    ) -> None:
        """Expand a sent archive and register its media members for the batch.

        Telegram Desktop zips a dragged folder and sends it "as a file", so a
        folder reaches the bot as one ``.zip`` document. It is unpacked by
        ``utils.archive_input.expand_archive``, which owns the zip-slip, symlink
        and zip-bomb defenses, and every media member joins the bulk batch as a
        *local* entry (``path`` set, no Telegram id) - which
        ``_ensure_bulk_file_downloaded`` reuses as-is, so Apply never fetches it
        from Telegram again.

        The download goes through the guard every action uses
        (:meth:`_ensure_local_media` -> :meth:`_ensure_current_file_downloaded`),
        not a bare Bot API call: the cloud Bot API refuses files over 20 MB, and
        that guard is what falls back to the userbot and the big-file pipeline. A
        large archive is therefore fetched the same way a large video is.

        Only video, audio and image members are kept: those are what a batch can
        act on, so a stray ``.srt`` or nested archive is left in the archive
        rather than handed to a plan with no step for it.
        """
        # Size guard before any fetch, the same one every document gets.
        try:
            max_size = int(MAX_FILE_SIZE)
        except Exception:
            max_size = 4 * 1024**3
        doc_size = getattr(document, "file_size", None)
        if doc_size and doc_size > max_size:
            await update.message.reply_text(
                f"❌ Archive too large ({doc_size // 1024 // 1024} MB). "
                f"Maximum allowed is {max_size // 1024 // 1024} MB."
            )
            return

        await update.message.reply_text("📥 Downloading archive...")

        # The fetch works on ``session["current_file"]``, so lend it the archive
        # for the duration and put whatever was there back afterwards.
        entry = {
            "path": None,
            "type": "document",
            "id": document.file_id,
            "size": doc_size,
            "name": file_name,
            "thumbnail": None,
            "forward": None,
            "chat_id": getattr(getattr(getattr(update, "message", None), "chat", None), "id", None),
            "msg_id": getattr(getattr(update, "message", None), "message_id", None),
            "file_unique_id": getattr(document, "file_unique_id", None),
        }
        had_current = "current_file" in session
        previous = session.get("current_file")
        # Unpacking an archive reads the media; it cannot be a conversion job.
        _clear_pipeline_conversion(entry)
        session["current_file"] = entry
        archive_path = None
        try:
            current, _notice = await self._ensure_local_media(
                update,
                context,
                session,
                notify=lambda text: update.message.reply_text(text),
            )
            if current is None:
                return
            # A large archive is streamed by the pipeline on its own job; wait
            # that job out (bounded) so there are bytes to unpack.
            pending = current.get("_pipeline_job_id")
            if pending:
                with contextlib.suppress(Exception):
                    await self._await_member_job(None, pending, name=file_name)
            archive_path = self._local_copy(current)
            if not archive_path:
                archive_path = await self._resolve_local_source(current, user_id=user_id, session=session)
        finally:
            if had_current:
                session["current_file"] = previous
            else:
                session.pop("current_file", None)

        if not archive_path or not os.path.exists(archive_path):
            await update.message.reply_text("❌ Could not fetch the archive. Please try again.")
            return

        input_dir = getattr(config, "INPUT_PATH", "storage/input") if config else "storage/input"
        dest_dir = os.path.join(input_dir, f"archive_{user_id}_{document.file_id}")
        try:
            expansion = expand_archive(
                archive_path,
                dest_dir,
                allowed_exts=frozenset((*_VIDEO_EXTS, *_AUDIO_EXTS, *_IMAGE_EXTS)),
            )
        except Exception:
            logger.exception("archive: expanding %s failed", archive_path)
            expansion = None

        if expansion is None or not expansion.members:
            shutil.rmtree(dest_dir, ignore_errors=True)
            skipped = f" ({expansion.skipped} item(s) skipped)" if expansion is not None else ""
            await update.message.reply_text(f"❌ The archive holds no supported media files.{skipped}")
            return

        # The batch is capped, and registering past the cap evicts its *oldest*
        # entry - which could be a file the user sent before the archive. Take
        # only what fits and say what was left out rather than silently dropping
        # one of their earlier files.
        queue = session.setdefault("bulk_list", [])
        capacity = max(0, _BULK_LIST_LIMIT - len(queue))
        added = 0
        overflow = 0
        for member in expansion.members:
            if added >= capacity:
                overflow += 1
                continue
            info = {
                "path": member.path,
                "type": _bulk_type_for_name(member.name) or "file",
                "id": None,
                "size": member.size,
                "name": member.name,
                "thumbnail": None,
            }
            if _register_bulk_file(session, info):
                added += 1
            else:
                overflow += 1

        with contextlib.suppress(Exception):
            self._persist_session(user_id)

        logger.info(
            "archive: unpacked %s for user %s — %d added, %d skipped, %d over the batch cap",
            file_name,
            user_id,
            added,
            expansion.skipped,
            overflow,
        )
        lines = [f"📦 Archive unpacked — added {added} file(s) to the batch."]
        if expansion.skipped:
            lines.append(f"↩️ {expansion.skipped} item(s) were not media and were skipped.")
        if overflow:
            lines.append(
                f"⚠️ {overflow} file(s) did not fit — the batch holds at most {_BULK_LIST_LIMIT}. "
                "Apply or clear it, then send the archive again for the rest."
            )
        lines.append("Open /bulkmenu and press ▶️ Apply Bulk when you are ready.")
        await update.message.reply_text("\n".join(lines))

    async def _ensure_bulk_file_downloaded(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        file_info: dict,
        *,
        declared: bool = False,
    ):
        """Make one bulk-list entry available locally and return its usable path.

        ``_ensure_current_file_downloaded`` only knows about ``session["current_file"]``,
        so point the session at each entry in turn and restore the previous value
        afterwards. Files already streamed to storage return their input key.
        """
        path = (file_info or {}).get("path")
        if path and os.path.exists(path):
            return path
        if (file_info or {}).get("input_key"):
            return file_info.get("input_key")

        had_current = "current_file" in session
        previous = session.get("current_file")
        pipeline_job_before = file_info.get("_pipeline_job_id")
        # A bulk conversion declares on its entry just before calling here; any
        # other collection (a slideshow input, an archive member) must not
        # inherit the declaration of the previous conversion on this entry.
        if not declared:
            _clear_pipeline_conversion(file_info)
        session["current_file"] = file_info
        try:
            await self._ensure_current_file_downloaded(update, context, session)
            pipeline_job_id = file_info.get("_pipeline_job_id")
            if pipeline_job_id and pipeline_job_id != pipeline_job_before:
                # Queued, not waited on here. The wait is not a fetch, so it must
                # not run under the caller's fetch timeout: it used to, and that
                # bound (45 min) cut a live conversion off mid-encode and reported
                # a file the worker was still converting as "could not fetch".
                # :meth:`_await_bulk_pipeline_job` owns the wait instead.
                file_info["_bulk_pipeline_job_pending"] = pipeline_job_id
        finally:
            if had_current:
                session["current_file"] = previous
            else:
                session.pop("current_file", None)
        return file_info.get("path")

    async def _watch_batch_member(
        self, query, *, batch_id, job_id, index: int = 0, total: int = 0, name: str = ""
    ) -> None:
        """Show one member's stage on the apply's message, start to delivery.

        The apply owns exactly one message per batch, so this renders onto that
        message instead of posting a second one: the fetch, the queueing, the live
        encode percentage and the delivery all appear in place, with the batch id
        and the Stop button kept. Returns when the job reaches a terminal state - a
        member that finished, failed or was stopped - and never touches anything
        else, so the apply is free to rewrite the message once the wait is over.
        """
        if query is None or not job_id:
            return
        try:
            from utils.job_queue import get_redis as _watch_redis

            r = await _watch_redis()
        except Exception:
            return

        from utils.rate_limiter import telegram_edit_coalescer, telegram_flood_gate

        _chat_id, _message_id = _edit_target_ids(query)
        _flood_scope = telegram_flood_gate.scope_for_chat(_chat_id)

        last_text = None
        _terminal_pending_since = None  # set once a terminal status is being retried
        try:
            while True:
                info: dict = {}
                with contextlib.suppress(Exception):
                    data = await r.hgetall(f"ffmpeg:job:{job_id}")
                    info = {
                        (k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
                        for k, v in (data or {}).items()
                    }
                text = _batch_member_text(batch_id, index, total, name, info)
                _terminal = str(info.get("status") or "").lower() in _TERMINAL_JOB_STATUSES
                # The job watcher and the big-file pipeline render onto this same
                # message, so go through the shared coalescer and the flood gate
                # rather than editing on our own schedule.
                _sent = False
                if text != last_text:
                    if telegram_edit_coalescer.should_skip(
                        _chat_id, _message_id, text, _BATCH_MEMBER_POLL_SECONDS, force=_terminal
                    ):
                        # Nothing to send only when that text is already on screen.
                        _sent = telegram_edit_coalescer.shows(_chat_id, _message_id, text)
                    elif not await telegram_flood_gate.should_drop_inline(_flood_scope):
                        with contextlib.suppress(Exception):
                            _sent = (
                                await self.safe_edit(query, text, reply_markup=_batch_stop_markup(batch_id))
                            ) is not None
                        if _sent:
                            telegram_edit_coalescer.record(_chat_id, _message_id, text)
                    if _sent:
                        # Only claim a text the message is actually showing, so a
                        # status the gate swallowed is retried next poll.
                        last_text = text
                if _terminal:
                    if last_text == text:
                        return
                    # A finished file whose final line could not be written keeps
                    # this watcher alive until the flood window closes; the apply
                    # rewrites the message anyway, so the wait is bounded.
                    if _terminal_pending_since is None:
                        _terminal_pending_since = time.time()
                    elif (time.time() - _terminal_pending_since) > _FLOOD_TERMINAL_MAX_WAIT_SECONDS:
                        logger.warning(
                            "Batch %s: file %s finished but its stage could not be written "
                            "(Telegram flood control on this chat)",
                            batch_id,
                            job_id,
                        )
                        return
                await asyncio.sleep(_BATCH_MEMBER_POLL_SECONDS)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("bulk apply: member stage watcher stopped for %s", job_id)
        finally:
            with contextlib.suppress(Exception):
                aclose = getattr(r, "aclose", None)
                if aclose is not None:
                    await aclose()
                else:
                    await r.close()

    async def _await_member_job(
        self, query, job_id: str, *, batch_id=None, index: int = 0, total: int = 0, name: str = ""
    ) -> str | None:
        """Wait for one member's job while the apply's message shows its stage.

        Returns the terminal status, or ``None`` when the wait gave up - the same
        contract as :meth:`_await_job_finished`, which this wraps. Every member the
        apply waits on goes through here (a pipeline job and a job the apply
        queued itself alike), so the batch's one message tracks all of them the
        same way instead of freezing on the last text the apply wrote.
        """
        member_task = None
        if query is not None and batch_id:
            try:
                member_task = asyncio.create_task(
                    self._watch_batch_member(
                        query, batch_id=batch_id, job_id=job_id, index=index, total=total, name=name
                    )
                )
            except Exception:
                logger.debug("bulk apply: could not start the stage watcher for %s", job_id)
        try:
            return await self._await_job_finished(job_id)
        finally:
            # The watcher stops itself on a terminal state; this only bounds how
            # long the apply waits for its last line before moving on.
            if member_task is not None:
                try:
                    await asyncio.wait_for(member_task, timeout=_BATCH_MEMBER_POLL_SECONDS + 5)
                except (TimeoutError, asyncio.CancelledError):
                    member_task.cancel()
                    with contextlib.suppress(Exception):
                        await member_task

    async def _await_bulk_pipeline_job(self, file_info: dict, *, query=None, index: int = 0, total: int = 0) -> None:
        """Wait out a pipeline job a bulk fetch just queued - and watch it live.

        The fetch that queued this job is bounded by
        :data:`_BULK_FETCH_TIMEOUT_SECONDS`; the job it queued is not a fetch. The
        wait used to live inside that bound, so a conversion that legitimately ran
        longer than 45 minutes was abandoned mid-encode - the apply reported the
        file as unfetchable and moved on while the worker finished it and delivered
        anyway. Here the wait is bounded only by :data:`_BULK_JOB_WAIT_SECONDS`,
        the same budget the jobs the apply enqueues itself get.

        While it waits, :meth:`_watch_batch_member` keeps the apply's own message
        showing which stage the file is in. Nothing watched these jobs before, so a
        batch file went from "queued" to delivered with nothing in between.
        """
        job_id = (file_info or {}).get("_bulk_pipeline_job_pending")
        if not job_id:
            return
        file_info.pop("_bulk_pipeline_job_pending", None)

        _pipeline_status = await self._await_member_job(
            query,
            job_id,
            batch_id=file_info.get("_pipeline_batch_id"),
            index=index,
            total=total,
            name=file_info.get("name") or "",
        )
        if _pipeline_status == "done":
            file_info["_bulk_pipeline_completed"] = True
        elif _pipeline_status == "cancelled":
            # Stopped, not finished. Reporting it as completed would count a
            # cancelled file as done and keep the batch running.
            file_info["_batch_cancelled"] = True
        elif _pipeline_status is None:
            # The wait gave up; the job did not. It is still queued and will
            # deliver on its own, so it is marked *pending* rather than done - a
            # second job for it would be worse than waiting, but calling it
            # finished is what put a file that was merely queued into the
            # "✅ finished" summary, remembered it as done in the resume record
            # (so a later Apply skipped a file nobody ever converted) and let the
            # batch report itself complete while its work was still outstanding.
            logger.warning(
                "bulk apply: gave up waiting for pipeline job %s; it is still queued and its result arrives on its own",
                job_id,
            )
            file_info["_bulk_pipeline_pending"] = job_id
        else:
            # Errored for real: say so, and never enqueue a second job for a file
            # the pipeline already tried and failed to convert.
            file_info["_pipeline_failed"] = True

    async def _ensure_current_file_downloaded(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        *,
        force_refresh: bool = False,
    ) -> Message | None:
        """Ensure the session's current_file is downloaded locally. Raises Exception on failure.

        Returns the message a queued pipeline job was announced on, or ``None``
        when nothing was queued (the media is local) - so a caller with no
        callback message of its own can watch the job on that message instead of
        posting a second one, which is what :meth:`_watch_pipeline_job` does.
        """
        user_id = update.effective_user.id if update and update.effective_user else None
        current_file = session.get("current_file") if session else None
        if not current_file:
            raise Exception("No file in session")

        # A forced refresh is used when the operation must bind output to the
        # exact Telegram upload, not a prior local/S3 cache entry. It deliberately
        # drops all reusable source pointers and uses an isolated destination.
        if force_refresh:
            current_file.pop("path", None)
            current_file.pop("_local_input_path", None)
            current_file.pop("input_key", None)
            current_file.pop("_subtitle_refresh_path", None)
            session["current_file"] = current_file

        # If already downloaded (local) or already streamed to S3, nothing to do.
        # Forced refresh intentionally bypasses both tiers.
        path = None if force_refresh else self._local_copy(current_file)
        input_key = None if force_refresh else current_file.get("input_key")
        _file_uid = current_file.get("file_unique_id")
        if not force_refresh and input_key and _file_uid:
            try:
                from utils import media_cache as _media_cache

                _expected_key = _media_cache.media_library_key(_file_uid)
            except Exception:
                _expected_key = None
            if input_key != _expected_key:
                logger.warning(
                    "Refusing non-canonical input_key for user=%s file_unique_id=%s: %s",
                    user_id,
                    _file_uid,
                    input_key,
                )
                current_file.pop("input_key", None)
                session["current_file"] = current_file
                input_key = None
        # ── Stale-key guard for pipeline-restored sessions: verify the S3 key
        #    actually exists before reusing it.  Only check when the key came from
        #    an earlier pipeline run (has _pipeline_job_id).  Freshly-streamed keys
        #    (set seconds ago in the S3 stream path) skip this check to avoid an
        #    unnecessary S3 head-object call on every conversion. ──
        if not force_refresh and input_key and current_file.get("_pipeline_job_id"):
            try:
                from utils.storage import get_storage_backend as _gsb

                _bn = config.get_storage_backend_name()
                if _bn in ("s3", "r2") and _gsb is not None:
                    _backend_check = await _gsb()
                    _exists = await _backend_check.exists(input_key)
                    if not _exists:
                        # Key is stale — clear it and proceed with fresh download
                        logger.warning(
                            "Stale input_key=%s for user=%s does not exist in S3; clearing and re-downloading",
                            input_key,
                            user_id,
                        )
                        current_file.pop("input_key", None)
                        session["current_file"] = current_file
                        input_key = None
            except Exception:
                # If the check fails, conservatively assume the key is valid
                pass
        if not force_refresh and (input_key or (path and os.path.exists(path))):
            return

        # Every button path funnels through here. Before any Telegram/Pyrogram
        # fetch, adopt the stored S3/R2 object whenever the media identity can
        # name one. This used to live only inside the media-cache lookup below,
        # so a cache miss, a disabled cache or a failed descriptor lookup sent
        # media info and other buttons back to Telegram even though the stream
        # was already stored. The HEAD + stream check in _adopt_stored_source is
        # the same one the buttons that follow the policy use.
        if not force_refresh:
            with contextlib.suppress(Exception):
                if await self._adopt_stored_source(current_file, entry={}, session=session, user_id=user_id):
                    session["current_file"] = current_file
                    logger.info(
                        "media cache: reused stored source before Telegram download for user %s (file_unique_id=%s)",
                        user_id,
                        _file_uid,
                    )
                    return

        file_id = current_file.get("id") or current_file.get("file_id")
        if not file_id:
            raise Exception("No file identifier available to download")

        # Check size against MAX_FILE_SIZE if present
        try:
            max_size = int(MAX_FILE_SIZE)
        except Exception:
            max_size = 4 * 1024**3
        size = current_file.get("size")
        if size and size > max_size:
            raise Exception(f"File too large ({size // 1024 // 1024}MB). Max allowed: {max_size // 1024 // 1024}MB")

        # Preserve the original source identifiers for userbot fallback and the
        # big-file pipeline so we can reuse the real chat/message pair when the
        # bot API download fails.
        #
        # NOTE: current_file["forward"] may be explicitly None (stored as such by
        # handle_document/handle_video when the message is not a forward), so we
        # MUST use ``current_file.get("forward") or {}`` instead of the seemingly
        # equivalent ``current_file.get("forward", {})`` — the latter returns None
        # when the key exists but its value is None, which would cause a
        # ``'NoneType' object has no attribute 'get'`` crash on the next .get() call.
        _forward = current_file.get("forward") or {}
        current_file.setdefault("chat_id", _forward.get("chat_id"))
        current_file.setdefault("msg_id", current_file.get("msg_id") or current_file.get("message_id"))
        current_file.setdefault("message_id", current_file.get("msg_id") or current_file.get("message_id"))
        current_file.setdefault("forward_chat_id", _forward.get("chat_id"))
        current_file.setdefault("forward_message_id", _forward.get("message_id"))

        # Prepare extension and paths early so fallback download (userbot) can use them
        ext = ""
        t = current_file.get("type")
        name = current_file.get("name") or ""
        if t == "video":
            ext = ".mp4"
        elif t == "audio":
            ext = os.path.splitext(name)[1] or ".mp3"
        else:
            ext = os.path.splitext(name)[1] or ""

        input_dir = getattr(
            config, "INPUT_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "storage", "input")
        )
        with contextlib.suppress(OSError):
            os.makedirs(input_dir, exist_ok=True)
        file_path = os.path.join(
            input_dir,
            f"{user_id}_{file_id}_{uuid.uuid4().hex}{ext}" if force_refresh else f"{user_id}_{file_id}{ext}",
        )

        # Track whether the BigFilePipeline already forwarded this file to the relay
        # group, so the error handler below can avoid a duplicate forward.
        _relay_forwarded_already = False

        # ── Media cache short-circuit: a media that already entered the pipe
        #    (same file_unique_id AND same byte size) is reused instead of being
        #    fetched from Telegram again. Three tiers, cheapest first:
        #      1. a stored remote key  (already uploaded to S3/R2)
        #      2. a local file path    (already downloaded to disk)
        #      3. the raw bytes        (small media kept verbatim in Redis)
        #    A size mismatch makes ``lookup`` return None, so a different file
        #    that merely shared an id is never reused.
        try:
            from utils import media_cache as _media_cache

            _uid = current_file.get("file_unique_id")
            if not force_refresh and _uid and _media_cache.cache_enabled():
                _expected = current_file.get("size")
                _entry = await _media_cache.lookup(_uid, expected_size=_expected)

                # 1) Remote copy already in object storage — reuse the key. The
                # derivation lives in :meth:`_adopt_stored_source` so this path,
                # the piped branch below and every button name the same object for
                # the same media: a repeat whose session only carries the media
                # identity and size still finds it instead of downloading again.
                if await self._adopt_stored_source(current_file, entry=_entry or {}, session=session, user_id=user_id):
                    return

                # 2) Local copy still on disk — reuse the file.
                _stored_path = (_entry or {}).get("path")
                if _stored_path and os.path.exists(_stored_path):
                    current_file["path"] = _stored_path
                    # A local copy this media was already fetched to carries the
                    # same descriptor verdict as a stored one; a repeat must not
                    # describe it worse than the first request did.
                    _merge_cached_source_meta(current_file, _entry)
                    session["current_file"] = current_file
                    with contextlib.suppress(Exception):
                        self._persist_session(user_id)
                    logger.info(
                        "media cache: reused local file for user %s (file_unique_id=%s)",
                        user_id,
                        _uid,
                    )
                    return

                # 3) Small media held verbatim in Redis.
                _cached = await _media_cache.get_bytes(_uid, expected_size=_expected)
                if _cached:
                    with open(file_path, "wb") as _fh:
                        _fh.write(_cached)
                    current_file["path"] = file_path
                    if force_refresh:
                        current_file["_subtitle_refresh_path"] = file_path
                    _merge_cached_source_meta(current_file, _entry)
                    session["current_file"] = current_file
                    with contextlib.suppress(Exception):
                        self._persist_session(user_id)
                    logger.info(
                        "media cache: reused %d bytes for user %s (file_unique_id=%s)",
                        len(_cached),
                        user_id,
                        _uid,
                    )
                    return
        except Exception:
            logger.debug("handlers: media cache lookup failed; continuing to download")

        # Attempt to fetch file via Telegram API (bot). If Telegram refuses due to
        # file size or access rules, prefer a user-account (userbot) fallback when
        # configured via env (`ENABLE_USERBOT` + API_ID/API_HASH).
        try:
            # ── Which pipe can carry this file ──
            # Two different limits, because Telegram has two of them: a bot may
            # *upload* 50MB (BOT_API_MAX_MB, which every delivery check reads) but
            # it may only *download* 20MB (BOT_API_DOWNLOAD_MAX_MB). Deciding how
            # to fetch from the upload number is how a 47MB audio was read as
            # "small": get_file was called for a file Telegram was never going to
            # hand over, and the userbot fallback that would have run anyway ran
            # twenty seconds later instead. A media past the download ceiling goes
            # to the pipeline / userbot route directly.
            #
            # The pipeline is only used when the caller has *declared what to
            # produce*: ffmpeg arguments for an encode, or a conversion type for
            # the job shapes whose work is fields rather than arguments
            # (extract_streams, trim, fade). A caller that declares neither is not
            # stranded - it is fetched by the userbot fallback below, which is the
            # local file it actually needs.
            bot_api_download_max_mb = getattr(config, "BOT_API_DOWNLOAD_MAX_MB", 20)
            file_size = current_file.get("size") or 0
            _declared_conversion = _has_pipeline_declaration(current_file)
            if (
                not force_refresh
                and file_size
                and file_size > bot_api_download_max_mb * 1024 * 1024
                and _bigfile_pipeline is not None
                and _declared_conversion
            ):
                _bot_chat, _bot_msg = _extract_large_file_source(current_file)
                if _bot_chat and _bot_msg:
                    # A batch that is already stopped must not reach the relay
                    # forward further down. Order matters: that forward happens
                    # *before* the pipeline ingests, so without this check pressing
                    # Stop mid-file leaves a copy of that file in the relay group
                    # and the ingest is then refused as "batch cancelled" - i.e. a
                    # forward with nothing processed.
                    _pre_batch_id = current_file.get("_pipeline_batch_id")
                    if _pre_batch_id:
                        with contextlib.suppress(Exception):
                            from utils.batch_pipeline import is_batch_cancelled as _is_cancelled_now

                            if await _is_cancelled_now(batch_id=_pre_batch_id):
                                current_file["_batch_cancelled"] = True
                                session["current_file"] = current_file
                                logger.info(
                                    "Batch %s is stopped: skipping fetch of %s",
                                    _pre_batch_id,
                                    current_file.get("name"),
                                )
                                return

                    # ── Redis-based pipeline dedup: if this file_unique_id was already
                    #    pipelined (e.g. from a previous callback where the session didn't
                    #    persist _pipeline_job_id), skip the pipeline entirely. This prevents
                    #    double Pyrogram downloads even when the session is reloaded. ──
                    _dedup_key = None
                    _file_uid = current_file.get("file_unique_id")
                    if user_id and _file_uid:
                        _dedup_key = f"ffmpeg:pipeline_dedup:{user_id}:{_file_uid}"
                        # ── One ingest per media at a time ──
                        #    The key holds the job that is ingesting this media, or
                        #    the ``pending`` placeholder the request that is doing it
                        #    now wrote before it had one. Whoever owns it keeps it:
                        #    downloading the same media twice is what this exists to
                        #    prevent. What it must never do is answer "someone else is
                        #    handling it" when nobody is - see _claim_pipeline_dedup.
                        try:
                            from utils.job_queue import get_redis

                            _r_dedup = await get_redis()
                            try:
                                _owner_job_id = await self._claim_pipeline_dedup(
                                    _r_dedup, _dedup_key, _file_uid, user_id
                                )
                            finally:
                                with contextlib.suppress(Exception):
                                    await _r_dedup.close()
                            if _owner_job_id:
                                logger.info(
                                    "Pipeline dedup: file %s is already being fetched by job %s; "
                                    "not downloading it a second time for user %s",
                                    _file_uid,
                                    _owner_job_id,
                                    user_id,
                                )
                                if current_file is not None:
                                    current_file["_pipeline_job_id"] = _owner_job_id
                                    session["current_file"] = current_file
                                return
                        except Exception:
                            logger.debug("handlers: pipeline dedup unavailable; ingesting the media")
                    # ── Relay-forward for pipeline: userbot may not have access to the
                    #    original chat (direct bot-user chat). If RELAY_CHAT_ID is configured,
                    #    forward the message there first so the userbot can download it.
                    _pipeline_chat = _bot_chat
                    _pipeline_msg = _bot_msg
                    _relay_chat_id = config.RELAY_CHAT_ID
                    if _relay_chat_id:
                        try:
                            _rid = int(_relay_chat_id)
                            logger.info(
                                "Big files pipeline: forwarding %s/%s to relay %s for pipeline download",
                                _bot_chat,
                                _bot_msg,
                                _rid,
                            )
                            _forwarded = await context.bot.forward_message(
                                chat_id=_rid,
                                from_chat_id=_bot_chat,
                                message_id=_bot_msg,
                            )
                            if _forwarded and getattr(_forwarded, "message_id", None):
                                _pipeline_chat = _rid
                                _pipeline_msg = _forwarded.message_id
                                # Mark this file as already forwarded to prevent double relay
                                _relay_forwarded_already = True
                                logger.info(
                                    "Big files pipeline: relay forwarded to %s/%s",
                                    _rid,
                                    _pipeline_msg,
                                )
                            else:
                                logger.warning(
                                    "Big files pipeline: relay forward returned no message_id; using original source"
                                )
                        except Exception as _relay_exc:
                            logger.warning(
                                "Big files pipeline: relay forward failed (%s); using original source", _relay_exc
                            )

                    # ── Show progress before pipeline download (no Cancel button —
                    #    pipeline download is fast and job_id isn't known yet) ──
                    _pipeline_progress_msg = None
                    _pipeline_loop = None
                    try:
                        _dl_text = f"⬇️ Downloading via pipeline ({file_size // (1024 * 1024)} MB)..."
                        # The caller (a menu press) owns the message progress belongs
                        # on. `query` is read from the update rather than the closure,
                        # because this path is reached from several handlers.
                        _pipeline_batch_id = current_file.get("_pipeline_batch_id")
                        if _pipeline_batch_id:
                            # In a batch the apply's message is the only message
                            # about this file, so the pipeline edits that one - with
                            # the batch id and the Stop button kept, and the fetch
                            # line naming the file. (Editing it *without* those used
                            # to be how the batch id and the button vanished behind
                            # "Large file (N MB) queued for processing".)
                            _dl_text = _batch_member_text(
                                _pipeline_batch_id,
                                current_file.get("_pipeline_file_index"),
                                current_file.get("_pipeline_file_total"),
                                current_file.get("name"),
                                {"status": "downloading", "message": "downloading from storage", "progress": 0},
                            )
                        query = getattr(update, "callback_query", None)
                        _batch_message = getattr(query, "message", None) if query else None
                        if _batch_message is not None:
                            # ``reply_markup=None`` leaves the existing keyboard in
                            # place, so a batch's Stop button survives every edit.
                            _pipeline_progress_msg = _batch_message
                            await _pipeline_progress_msg.edit_text(
                                _dl_text, reply_markup=_batch_stop_markup(_pipeline_batch_id)
                            )
                        elif update and update.message:
                            _pipeline_progress_msg = await update.message.reply_text(_dl_text)
                        elif update and update.effective_user and context and context.bot:
                            _pipeline_progress_msg = await context.bot.send_message(
                                chat_id=update.effective_user.id,
                                text=_dl_text,
                            )
                        _pipeline_loop = asyncio.get_running_loop()
                    except Exception:
                        pass

                    _pl_last_pct = [-1]
                    _pl_last_time = [0.0]
                    _pipeline_cancelled = [False]
                    _pipeline_cancel_task = None

                    async def _watch_pipeline_cancel():
                        batch_id = current_file.get("_pipeline_batch_id")
                        if not batch_id:
                            return
                        try:
                            from utils.job_queue import get_redis

                            while True:
                                redis = await get_redis()
                                try:
                                    from utils.batch_pipeline import is_batch_cancelled

                                    if await is_batch_cancelled(redis, batch_id):
                                        _pipeline_cancelled[0] = True
                                        return
                                finally:
                                    with contextlib.suppress(Exception):
                                        await redis.close()
                                await asyncio.sleep(0.5)
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            logger.debug("bulk: pipeline cancellation watcher stopped")

                    def _pipeline_progress_cb(sent: int, total: int):
                        """Sync callback for pipeline download progress."""
                        if _pipeline_cancelled[0]:
                            raise asyncio.CancelledError("batch cancelled during pipeline download")
                        if not _pipeline_progress_msg or not _pipeline_loop or total <= 0:
                            return
                        try:
                            pct = min(int(sent * 100 / total), 100)
                            now = time.time()
                            if pct == _pl_last_pct[0] and (now - _pl_last_time[0]) < 1.0:
                                return
                            _pl_last_pct[0] = pct
                            _pl_last_time[0] = now
                            mb_sent = sent // (1024 * 1024)
                            mb_total = total // (1024 * 1024)
                            batch_label = current_file.get("_pipeline_batch_id")
                            if batch_label:
                                # Same single message, same shape as every other
                                # stage of this file - only the state changes.
                                text = _batch_member_text(
                                    batch_label,
                                    current_file.get("_pipeline_file_index"),
                                    current_file.get("_pipeline_file_total"),
                                    current_file.get("name"),
                                    {"status": "downloading", "message": "downloading", "progress": pct},
                                )
                            else:
                                text = f"⬇️ Pipeline download: {pct}% ({mb_sent}MB / {mb_total}MB)"
                            asyncio.run_coroutine_threadsafe(
                                _pipeline_progress_msg.edit_text(text, reply_markup=_batch_stop_markup(batch_label)),
                                _pipeline_loop,
                            )
                        except Exception:
                            pass

                    try:
                        _pipeline_cancel_task = asyncio.create_task(_watch_pipeline_cancel())
                        _ingest = await _bigfile_pipeline.ingest_large_file(
                            chat_id=_pipeline_chat,
                            message_id=_pipeline_msg,
                            file_size=file_size,
                            file_unique_id=current_file.get("file_unique_id"),
                            user_id=user_id,
                            original_filename=current_file.get("name"),
                            ffmpeg_args=current_file.get("_pipeline_ffmpeg_args"),
                            conversion_type=current_file.get("_pipeline_conversion_type") or "ffmpeg",
                            output_ext=current_file.get("_pipeline_output_ext"),
                            remux_to=current_file.get("_pipeline_remux_to"),
                            caption=current_file.get("_pipeline_caption"),
                            progress_callback=_pipeline_progress_cb,
                            batch_id=current_file.get("_pipeline_batch_id"),
                            batch_seq=int(current_file.get("_pipeline_batch_seq") or 0),
                            batch_total=int(current_file.get("_pipeline_batch_total") or 0),
                            cancel_check=lambda: _pipeline_cancelled[0],
                            extra=(
                                current_file.get("_pipeline_extra")
                                if current_file.get("_pipeline_conversion_type") in _PIPELINE_FIELD_CONVERSIONS
                                else None
                            ),
                        )
                        if _ingest.error == "batch cancelled":
                            with contextlib.suppress(Exception):
                                if _pipeline_progress_msg:
                                    await _pipeline_progress_msg.edit_text("⏹️ Batch download cancelled.")
                            # The relay forward for this file ran *before* the
                            # pipeline could refuse it, so the copy is now dead
                            # weight - remove it instead of leaving the batch's
                            # in-flight file sitting in the relay group.
                            if _relay_forwarded_already:
                                await self._discard_relay_copy(
                                    context, _pipeline_chat, _pipeline_msg, "batch cancelled"
                                )
                            await self._cleanup_dedup_key(_dedup_key)
                            return
                        if _ingest.ok:
                            logger.info(
                                "Big files pipeline: job %s queued for %s/%s (%dMB)",
                                _ingest.job_id,
                                _pipeline_chat,
                                _pipeline_msg,
                                file_size // (1024 * 1024),
                            )
                            # ── Flag the session so convert_video_format (and other
                            #    callback handlers) know a pipeline job is already
                            #    queued and should NOT enqueue a duplicate. ──
                            if current_file is not None:
                                current_file["_pipeline_job_id"] = _ingest.job_id
                                # The ingest ffprobed the source itself, and its
                                # verdict is the only place a large file's title
                                # and performer can come from: this path never ran
                                # the disk probe that fills ``_source_metadata``,
                                # so every big file was delivered with a
                                # filename-derived caption. Keep whatever the
                                # session already had when the ingest had nothing.
                                if _ingest.source_metadata:
                                    current_file["_source_metadata"] = dict(_ingest.source_metadata)
                                # Also persist the S3 input_key so that
                                # _ensure_current_file_downloaded's early-return
                                # check (input_key or path.exists) catches this
                                # on subsequent calls from ANY handler, preventing
                                # a second pipeline run entirely.
                                if _ingest.s3_key:
                                    current_file["input_key"] = _ingest.s3_key
                                session["current_file"] = current_file
                                try:
                                    self._persist_session(user_id)
                                except Exception:
                                    logger.debug("Could not persist pipeline job flag")

                            # ── Set Redis dedup flag so the pipeline won't re-run
                            #    even if the session is lost or reloaded. ──
                            if _dedup_key:
                                try:
                                    _r_dedup_save = await get_redis()
                                    try:
                                        await _r_dedup_save.set(_dedup_key, _ingest.job_id, ex=86400)
                                        logger.info(
                                            "Pipeline dedup: set redis flag %s = %s (TTL 2h)",
                                            _dedup_key,
                                            _ingest.job_id,
                                        )
                                    finally:
                                        with contextlib.suppress(Exception):
                                            await _r_dedup_save.close()
                                except Exception:
                                    pass

                            # Return BEFORE the notification so pipeline success
                            # always short-circuits even if reply_text fails
                            # (e.g. when update.message is None for relay-originated files).
                            _notify_text = (
                                f"Large file ({file_size // (1024 * 1024)} MB) queued for processing.\n"
                                f"Job: {_ingest.job_id[:8]}... You will receive the result shortly."
                            )
                            _queued_message = None
                            if _pipeline_batch_id:
                                # The apply's message already names this file and now
                                # says it is queued, so a batch posts nothing else -
                                # which also means there is no per-file message left
                                # for a later watcher to delete out from under it.
                                if _pipeline_progress_msg:
                                    with contextlib.suppress(BadRequest):
                                        await _pipeline_progress_msg.edit_text(
                                            _batch_member_text(
                                                _pipeline_batch_id,
                                                current_file.get("_pipeline_file_index"),
                                                current_file.get("_pipeline_file_total"),
                                                current_file.get("name"),
                                                {"status": "queued", "message": "queued", "progress": 0},
                                            ),
                                            reply_markup=_batch_stop_markup(_pipeline_batch_id),
                                        )
                            elif _pipeline_progress_msg:
                                with contextlib.suppress(BadRequest):
                                    await _pipeline_progress_msg.edit_text(_notify_text)
                                _queued_message = _pipeline_progress_msg
                            elif update and update.message:
                                _queued_message = await update.message.reply_text(_notify_text)
                            elif update and update.effective_user and context and context.bot:
                                with contextlib.suppress(Exception):
                                    _queued_message = await context.bot.send_message(
                                        chat_id=update.effective_user.id,
                                        text=_notify_text,
                                    )

                            # Persist the queued notification message metadata so the
                            # background job watcher can remove it automatically once the
                            # processing job finishes.
                            if _queued_message is not None:
                                try:
                                    _queued_chat_id = getattr(_queued_message, "chat_id", None)
                                    if _queued_chat_id is None:
                                        _queued_chat = getattr(_queued_message, "chat", None)
                                        _queued_chat_id = getattr(_queued_chat, "id", None)
                                    _queued_message_id = getattr(_queued_message, "message_id", None)
                                    if _queued_chat_id and _queued_message_id:
                                        from utils.job_queue import get_redis as _get_r

                                        _r_queue_meta = await _get_r()
                                        try:
                                            await _r_queue_meta.hset(
                                                f"ffmpeg:job:{_ingest.job_id}",
                                                mapping={
                                                    "queued_message_chat_id": str(_queued_chat_id),
                                                    "queued_message_id": str(_queued_message_id),
                                                },
                                            )
                                        finally:
                                            with contextlib.suppress(Exception):
                                                await _r_queue_meta.close()
                                except Exception:
                                    logger.debug(
                                        "Big files pipeline: failed to store queued notification metadata for job %s",
                                        _ingest.job_id,
                                    )
                            # ── NOTE: We do NOT start _watch_job_progress here because the
                            #    caller (convert_video_format, optimize_video, etc.) will
                            #    start its own watcher on the callback message after detecting
                            #    _pipeline_job_id. Starting a second watcher would create
                            #    duplicate progress messages and make it look like two jobs.
                            #
                            #    A *batch* caller does start one, but from
                            #    _await_bulk_pipeline_job and bound to the file's own
                            #    message instead of the apply's - because while nothing
                            #    watched those jobs, a batch file showed nothing at all
                            #    between download and delivery. ──
                            #
                            #    The notice this announced the job on is handed back, so
                            #    a caller with no callback message of its own - a typed
                            #    value, like the custom-bitrate prompt - can give *that*
                            #    message to its watcher (see _watch_pipeline_job) instead
                            #    of posting a second one nothing would ever clean up.
                            return _queued_message
                        else:
                            logger.warning(
                                "Big files pipeline failed: %s (chat=%s msg=%s); falling back to Bot API",
                                _ingest.error,
                                _pipeline_chat,
                                _pipeline_msg,
                            )
                            # ── Clean up the "pending" dedup key so future retries aren't blocked ──
                            await self._cleanup_dedup_key(_dedup_key)
                    except Exception as pipeline_exc:
                        logger.warning(
                            "Big files pipeline error: %s (chat=%s msg=%s); falling back to Bot API",
                            pipeline_exc,
                            _pipeline_chat,
                            _pipeline_msg,
                        )
                        # ── Clean up the "pending" dedup key so future retries aren't blocked ──
                        await self._cleanup_dedup_key(_dedup_key)
                    finally:
                        if _pipeline_cancel_task is not None:
                            _pipeline_cancel_task.cancel()
                            with contextlib.suppress(asyncio.CancelledError, Exception):
                                await _pipeline_cancel_task

            # ── Clean early error: file > Bot API download limit but no fallback available ──
            if file_size and file_size > bot_api_download_max_mb * 1024 * 1024 and _bigfile_pipeline is None:
                _userbot_enabled = config.ENABLE_USERBOT
                if not _userbot_enabled:
                    _upload_url_early = (
                        os.environ.get("WEB_UPLOAD_URL") or os.environ.get("WEBAPP_URL") or "<your-server>/upload"
                    )
                    raise Exception(
                        f"File is {file_size // (1024 * 1024)} MB, which exceeds the "
                        f"{bot_api_download_max_mb} MB download limit.\n\n"
                        "To process files larger than this size, configure one of these:\n"
                        "• Set ENABLE_USERBOT=true and configure PYROGRAM_SESSION "
                        "(or API_ID/API_HASH + API_SESSION) so the bot can use a user account.\n"
                        f"• Upload the file via the web uploader at {_upload_url_early}."
                    )
                logger.info(
                    "BigFilePipeline unavailable but userbot fallback is enabled — "
                    "will attempt userbot download for %dMB file",
                    file_size // (1024 * 1024),
                )

            file = await context.bot.get_file(file_id)
        except Exception as e:
            logger.exception("get_file failed for %s: %s", file_id, e)
            err_text = str(e) or ""
            upload_url = os.environ.get("WEB_UPLOAD_URL") or os.environ.get("WEBAPP_URL") or "<your-server>/upload"
            enable_userbot = config.ENABLE_USERBOT

            async def _try_userbot_download(chat_id, message_id, reason):
                if not enable_userbot or not chat_id or not message_id:
                    return False
                _dl_batch_cancel_task = None
                try:
                    from utils.userbot_downloader import download_forward_via_userbot

                    logger.info(
                        "Attempting userbot download fallback (%s) for %s/%s -> %s",
                        reason,
                        chat_id,
                        message_id,
                        file_path,
                    )

                    # ── Download progress bar: edit callback message with Cancel button ──
                    _dl_progress_msg = None
                    _dl_loop = None
                    _cancel_key = f"{chat_id}:{message_id}"
                    _cancel_flag = [False]  # thread-safe via list mutation
                    _download_cancel_flags[_cancel_key] = _cancel_flag
                    # In a batch the apply owns exactly one message, so this fetch
                    # renders the same shape as every other stage of the file (id,
                    # index, Stop) instead of replacing it with a bare
                    # "Downloading: N%" line that hid the batch id and its button.
                    _dl_batch_id = current_file.get("_pipeline_batch_id")
                    _dl_batch_cancelled = [False]
                    try:
                        # Prefer editing the callback query message for continuity
                        _cq = getattr(update, "callback_query", None)
                        _kb_cancel = InlineKeyboardMarkup(
                            [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_dl:{_cancel_key}")]]
                        )
                        _dl_markup = _batch_stop_markup(_dl_batch_id) if _dl_batch_id else _kb_cancel
                        _dl_start_text = (
                            _batch_member_text(
                                _dl_batch_id,
                                current_file.get("_pipeline_file_index"),
                                current_file.get("_pipeline_file_total"),
                                current_file.get("name"),
                                {"status": "fetching", "message": "downloading the source", "progress": 0},
                            )
                            if _dl_batch_id
                            else "⬇️ Starting download..."
                        )
                        if _cq:
                            _dl_progress_msg = _cq.message
                            await _dl_progress_msg.edit_text(_dl_start_text, reply_markup=_dl_markup)
                        else:
                            _dl_progress_msg = await update.effective_message.reply_text(
                                _dl_start_text, reply_markup=_dl_markup
                            )
                        _dl_loop = asyncio.get_running_loop()
                    except Exception:
                        pass

                    async def _watch_userbot_batch_cancel():
                        """Abort this fetch when the batch's own Stop is pressed.

                        Stop flags the batch in Redis, not this download's local
                        flag, so without this the transfer ran to completion
                        before the apply noticed the batch was over.
                        """
                        try:
                            from utils.batch_pipeline import is_batch_cancelled
                            from utils.job_queue import get_redis as _bc_redis

                            while not _dl_batch_cancelled[0]:
                                _bc = await _bc_redis()
                                try:
                                    if await is_batch_cancelled(batch_id=_dl_batch_id):
                                        _dl_batch_cancelled[0] = True
                                        return
                                finally:
                                    with contextlib.suppress(Exception):
                                        await _bc.close()
                                await asyncio.sleep(0.5)
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            logger.debug("bulk: userbot download cancel watcher stopped")

                    if _dl_batch_id:
                        _dl_batch_cancel_task = asyncio.create_task(_watch_userbot_batch_cancel())

                    _dl_last_pct = [-1]
                    _dl_last_time = [0.0]

                    def _dl_progress_cb(sent, total):
                        """Sync callback called by Pyrogram/Telethon download_media.

                        Raises an exception when the user presses Cancel - or, in a
                        batch, the Stop button - so the download aborts and
                        propagates up.
                        """
                        if not _dl_progress_msg or not _dl_loop or total <= 0:
                            return
                        try:
                            # Check if user pressed Cancel, or stopped the batch
                            if _cancel_flag[0] or _dl_batch_cancelled[0]:
                                raise asyncio.CancelledError("Download cancelled by user")
                            pct = min(int(sent * 100 / total), 100)
                            now = time.time()
                            if pct == _dl_last_pct[0] and (now - _dl_last_time[0]) < 1.0:
                                return
                            _dl_last_pct[0] = pct
                            _dl_last_time[0] = now
                            mb_sent = sent // (1024 * 1024)
                            mb_total = total // (1024 * 1024)
                            if _dl_batch_id:
                                text = _batch_member_text(
                                    _dl_batch_id,
                                    current_file.get("_pipeline_file_index"),
                                    current_file.get("_pipeline_file_total"),
                                    current_file.get("name"),
                                    {"status": "fetching", "message": "downloading the source", "progress": pct},
                                )
                            else:
                                text = f"⬇️ Downloading: {pct}% ({mb_sent}MB / {mb_total}MB)"
                            asyncio.run_coroutine_threadsafe(
                                _dl_progress_msg.edit_text(text, reply_markup=_dl_markup),
                                _dl_loop,
                            )
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            pass

                    ok = await download_forward_via_userbot(
                        chat_id,
                        message_id,
                        file_path,
                        msg_date=current_file.get("msg_date")
                        or current_file.get("date")
                        or current_file.get("registered_at"),
                        file_unique_id=current_file.get("file_unique_id"),
                        progress_callback=_dl_progress_cb,
                        user_id=update.effective_user.id,
                        # The scans inside the fallback walk the chat and take the
                        # first message with media near this instant. Without these
                        # it can (and did) take a nearby photo instead of the audio,
                        # download it into this file's own path, and report "ok" - so
                        # the chat saw "✅ Download complete!" and the conversion that
                        # followed failed on a source with no audio track at all.
                        expected_size=current_file.get("size"),
                        want_audio=str(current_file.get("type") or "") == "audio",
                        strict_message=force_refresh,
                    )
                    logger.info(
                        "Userbot download fallback (%s) result for %s/%s: ok=%s exists=%s",
                        reason,
                        chat_id,
                        message_id,
                        bool(ok),
                        os.path.exists(file_path),
                    )
                    # Update progress message to reflect final state
                    if _dl_progress_msg:
                        try:
                            if ok and os.path.exists(file_path):
                                await _dl_progress_msg.edit_text("✅ Download complete!")
                            else:
                                await _dl_progress_msg.edit_text("❌ Download failed")
                        except Exception:
                            pass
                    if ok and os.path.exists(file_path):
                        if force_refresh:
                            expected_size = current_file.get("size")
                            actual_size = os.path.getsize(file_path)
                            if expected_size is not None and int(expected_size) != actual_size:
                                logger.error(
                                    "Refusing mismatched userbot source for file_id=%s: expected=%s actual=%s",
                                    file_id,
                                    expected_size,
                                    actual_size,
                                )
                                with contextlib.suppress(OSError):
                                    os.remove(file_path)
                                return False
                        current_file["path"] = file_path
                        if force_refresh:
                            current_file["_subtitle_refresh_path"] = file_path
                        # Read the media's own metadata now that its bytes are
                        # here: without this the fallback's download is the one
                        # path into the pipe with no probe verdict, and every
                        # caption and player tag built after it falls back to the
                        # filename (see _probe_downloaded_source).
                        await _probe_downloaded_source(current_file, file_path)
                        # Record where this fetch put the media. Nothing did: the
                        # userbot road left a local file and no descriptor, so the
                        # next request for the same media walked it again and a
                        # worker on another host had nothing to read.
                        try:
                            from utils.source_store import remember_fetched_source

                            if not force_refresh:
                                await remember_fetched_source(
                                    current_file,
                                    file_path,
                                    source_meta=current_file.get("_source_metadata"),
                                    log_prefix="handlers:userbot",
                                )
                        except Exception:
                            logger.debug("handlers: could not record the userbot fetch")
                        session["current_file"] = current_file
                        try:
                            self._persist_session(user_id)
                        except Exception:
                            logger.debug("Could not persist session after userbot download (%s)", reason)
                        _download_cancel_flags.pop(_cancel_key, None)
                        return True
                except asyncio.CancelledError:
                    # User cancelled the download — update message and return False
                    # NOTE: do NOT re-raise — `CancelledError` is a `BaseException` in
                    # Python 3.12+ so it would blast through all `except Exception:`
                    # blocks in the call stack and crash the PTB handler.
                    if _dl_progress_msg:
                        with contextlib.suppress(BadRequest):
                            await _dl_progress_msg.edit_text("⏹️ Download cancelled.")
                    return False
                except Exception:
                    logger.exception("Userbot download fallback failed (%s) for %s/%s", reason, chat_id, message_id)
                finally:
                    if _dl_batch_cancel_task is not None:
                        _dl_batch_cancel_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await _dl_batch_cancel_task
                    _download_cancel_flags.pop(_cancel_key, None)
                return False

            # For large-file bot API failures, try the userbot fallback first.
            # Guard: skip relay group fallback if the bigfile pipeline already
            # forwarded this file to the relay group.
            if enable_userbot and ("file is too big" in err_text.lower() or "too big" in err_text.lower()):
                _relay_already_done = _relay_forwarded_already
                forward = current_file.get("forward") if current_file else None
                if (
                    forward
                    and forward.get("chat_id")
                    and forward.get("message_id")
                    and await _try_userbot_download(forward.get("chat_id"), forward.get("message_id"), "origin_forward")
                ):
                    return

                bot_chat = current_file.get("chat_id")
                bot_msg = current_file.get("msg_id") or current_file.get("message_id")
                if bot_chat and bot_msg and await _try_userbot_download(bot_chat, bot_msg, "bot_chat_large_file"):
                    return

                # Relay group fallback: forward the file to a shared group/channel
                # where the userbot account has access, then download from there.
                # Guard: skip if the bigfile pipeline already forwarded to the relay group
                # for this file (prevents double forwarding).
                _relay_chat_id = config.RELAY_CHAT_ID
                if _relay_chat_id and bot_chat and bot_msg and not _relay_already_done:
                    try:
                        _relay_chat_id = int(_relay_chat_id)
                        logger.info(
                            "Relay: forwarding message %s/%s to relay group %s",
                            bot_chat,
                            bot_msg,
                            _relay_chat_id,
                        )
                        _forwarded = await context.bot.forward_message(
                            chat_id=_relay_chat_id,
                            from_chat_id=bot_chat,
                            message_id=bot_msg,
                        )
                        if _forwarded and getattr(_forwarded, "message_id", None):
                            _relay_msg_id = _forwarded.message_id
                            logger.info(
                                "Relay: forwarded to %s/%s, trying userbot download",
                                _relay_chat_id,
                                _relay_msg_id,
                            )
                            if await _try_userbot_download(_relay_chat_id, _relay_msg_id, "relay_group"):
                                return
                            logger.warning(
                                "Relay: userbot download from %s/%s failed",
                                _relay_chat_id,
                                _relay_msg_id,
                            )
                            # The copy was forwarded for that download only.
                            await self._discard_relay_copy(context, _relay_chat_id, _relay_msg_id, "download failed")
                    except Exception as _relay_exc:
                        logger.exception("Relay: forwarding/download failed: %s", _relay_exc)

            # If userbot fallback did not produce a file, keep the existing large-forward
            # handling behavior so the bot can persist metadata or provide upload guidance.
            if "file is too big" in err_text.lower() or "too big" in err_text.lower():
                try:
                    fh = await self._handle_large_forward(update, context, current_file, err_text, upload_url)
                    if fh:
                        raise Exception(
                            "Telegram reports the file is too big to download via the bot. "
                            f"Forward saved (id={fh}). The server will attempt to fetch it; or upload via {upload_url}?forward_hash={fh}"
                        )
                    else:
                        raise Exception(
                            "Telegram reports the file is too big to download via the bot. "
                            f"Please either upload the file via the web uploader (POST to {upload_url}) or provide a direct public URL to the file."
                            + (
                                " Configure PYROGRAM_SESSION (preferred) or API_ID/API_HASH + API_SESSION if you want automatic userbot fallback."
                                if enable_userbot
                                else ""
                            )
                        )
                except Exception:
                    raise Exception(
                        "Telegram reports the file is too big to download via the bot. "
                        f"Please either upload the file via the web uploader (POST to {upload_url}) or provide a direct public URL to the file."
                        + (
                            " Configure PYROGRAM_SESSION (preferred) or API_ID/API_HASH + API_SESSION if you want automatic userbot fallback."
                            if enable_userbot
                            else ""
                        )
                    ) from None

            # All userbot download attempts have been exhausted above.
            # Re-raise the original get_file/API error without retrying
            # the same dead-end fallbacks again.
            raise

        # Check if we should stream directly to remote storage (S3/R2), skipping local disk
        _backend = None
        _use_remote = False
        try:
            from utils.storage import get_storage_backend as _gsb

            _bn = config.get_storage_backend_name()
            if _bn in ("s3", "r2") and _gsb is not None:
                _backend = await _gsb()
                _use_remote = True
        except Exception:
            logger.debug("handlers: Check if we should stream directly to remote storage (S3/R2), skipp...")

        if force_refresh:
            _use_remote = False

        if _use_remote and _backend is not None:
            # ── Pipeline flow: download to temp → ffprobe → upload with job_id key → metadata in Redis ──
            _job_id = uuid.uuid4().hex
            _temp_dir = getattr(config, "TEMP_PATH", "storage/temp")
            with contextlib.suppress(Exception):
                os.makedirs(_temp_dir, exist_ok=True)
            # Keyed by job id rather than the upload second: the file is kept
            # for the worker to reuse (see below), so two uploads must never
            # share a name or one job could read the other's bytes.
            _temp_path = os.path.join(_temp_dir, f"src_{user_id}_{_job_id}{ext}")

            # ── Media cache: reuse a copy already in object storage so a repeat of
            #    the same media skips both the Telegram download and the upload.
            #    This is the piped (S3/R2) branch, which the local-disk cache
            #    short-circuit earlier never reaches. The derivation is the shared
            #    one (:meth:`_adopt_stored_source`), so no button and no pipeline
            #    run names a different object for the same media - including the
            #    identity-derived ``.../source`` key a header-mode deployment
            #    stores the stream under. ──
            _cache_uid = current_file.get("file_unique_id")
            _library_key = None
            try:
                from utils import media_cache as _media_cache

                if _cache_uid and _media_cache.cache_enabled():
                    _library_key = _media_cache.media_library_key(_cache_uid)
                    if await self._adopt_stored_source(
                        current_file, backend=_backend, session=session, user_id=user_id
                    ):
                        return
            except Exception:
                logger.debug("handlers: remote media-cache lookup failed for %s", file_id)

            # Download to temp file (disk, not bytearray — ffprobe needs a local file)
            await file.download_to_drive(_temp_path)

            # ── T4: ffprobe source analysis ──
            _source_meta = {}
            try:
                from utils.ffmpeg_runner import probe_media as _probe_media

                _source_meta = await _probe_media(_temp_path)
            except Exception:
                logger.debug("handlers: source ffprobe failed for %s", file_id)

            # Upload to storage through the one shared source-store helper, so
            # this path stores exactly what every other producer stores for the
            # same media under the same mode (utils/source_store.py). The key is
            # derived from the media identity when there is one, so a repeat of
            # this file is a cache hit instead of another download and upload.
            #
            # ``telegram_fallback=False``: the worker cannot read a Bot API file
            # id, so this path has no second way to reach the media. In ``header``
            # mode the whole object is therefore stored rather than a probe header
            # that nothing could turn back into a source.
            from utils.source_store import SourceRef as _SourceRef
            from utils.source_store import record_source as _record_source
            from utils.source_store import source_upload_mode as _source_upload_mode
            from utils.source_store import store_source as _store_source

            # ── The store is a cache, never the fetch ──
            # The bytes are already on this disk, so a bucket that refuses the
            # write - a read-only key, a policy that denies PutObject, an outage -
            # must not become "❌ Failed to download file". Everything that works
            # from the local copy (the subtitle burn, a screenshot, an in-process
            # trim) keeps working, and the worker prefers ``_local_input_path``
            # over ``input_key`` anyway. The userbot and the local-disk branches
            # already treat their store as best-effort (see
            # ``remember_fetched_source``); this branch was the one that failed the
            # whole request over an upload it did not need to succeed.
            _ref = _SourceRef(mode=_source_upload_mode())
            try:
                _ref = await _store_source(
                    _backend,
                    _temp_path,
                    key=_library_key or f"inputs/{_job_id}/source{ext}",
                    telegram_fallback=False,
                    log_prefix="handlers",
                )
            except Exception as _store_exc:
                logger.warning(
                    "handlers: could not store the fetched source (%s); keeping the local copy",
                    _store_exc,
                )
            _input_key = _ref.job_key

            # Record where this media now lives (and its bytes when small enough
            # for Redis) so the reuse paths can find it. Read the body before the
            # temp file is removed below.
            try:
                from utils import media_cache as _media_cache

                if _cache_uid:
                    _cached_size = current_file.get("size")
                    with contextlib.suppress(Exception):
                        _cached_size = os.path.getsize(_temp_path)
                    _payload = None
                    if _cached_size and _cached_size <= _media_cache.bytes_cache_limit():
                        with contextlib.suppress(Exception), open(_temp_path, "rb") as _fh:
                            _payload = _fh.read()
                    # One descriptor shape for every producer: a probe header
                    # lands in ``header_key`` and never in ``input_key``.
                    await _record_source(
                        _cache_uid,
                        ref=_ref,
                        size=_cached_size,
                        name=current_file.get("name"),
                        local_path=_temp_path,
                        data=_payload,
                        # The location token the upload came from: it is what lets
                        # a later step forward the media inside Telegram instead
                        # of fetching it down to this box again.
                        file_id=current_file.get("id"),
                        # The probe verdict from just above, so a repeat that is
                        # answered from the cache still describes the media (the
                        # caption's duration/codecs, the audio tags).
                        source_meta=_source_meta or None,
                        # Which of the two this record describes: with the upload
                        # refused, the descriptor must not claim an object that
                        # was never written.
                        storage="s3" if _ref.stored else "local",
                    )
            except Exception:
                logger.debug("handlers: failed to remember remote media in cache")

            # ── Source metadata stored on current_file; the callback handler
            #    will write it to Redis when the user picks an action. ──

            # The uploaded copy is deliberately left on disk when local reuse is
            # on (the default). The worker usually runs in this very container,
            # so a local copy means it can read the source instead of pulling
            # the same bytes back out of storage - a full extra copy of the
            # media out of the bucket for every job, which is pure egress and,
            # on a large video, minutes of transfer before ffmpeg starts.
            #
            # `_local_input_path` is only a hint: the worker prefers it and falls
            # straight back to `input_key` whenever the file is not there (a
            # separate worker container, a restart, or the temp sweep), so
            # nothing depends on it surviving. The worker deletes it after the
            # job and the temp sweep reclaims any that are abandoned.
            _keep_local_input = os.getenv("REUSE_LOCAL_INPUT", "1").strip().lower() not in (
                "0",
                "false",
                "no",
                "off",
            )
            try:
                _local_path = _temp_path if _keep_local_input and os.path.exists(_temp_path) else None
            except Exception:
                _local_path = None
            if _local_path:
                logger.debug("handlers: kept local source %s for reuse by the worker", _local_path)
            else:
                try:
                    os.remove(_temp_path)
                    logger.debug("handlers: cleaned up temp file %s", _temp_path)
                except Exception:
                    pass

            current_file["input_key"] = _input_key
            current_file["_source_job_id"] = _job_id
            current_file["_source_metadata"] = _source_meta
            current_file["path"] = None
            current_file["_local_input_path"] = _local_path

            logger.info(
                "Source ffprobe → S3: %s/%s → %s (dur=%s codec=%s %sx%s fps=%s rot=%s audio=%s)",
                user_id,
                file_id,
                _input_key,
                _source_meta.get("duration", "?"),
                _source_meta.get("video_codec", "?"),
                _source_meta.get("width", "?"),
                _source_meta.get("height", "?"),
                _source_meta.get("fps", "?"),
                _source_meta.get("rotation", "?"),
                _source_meta.get("audio_codec", "?"),
            )
        else:
            # Fallback: download to local disk
            await file.download_to_drive(file_path)
            expected_size = current_file.get("size")
            actual_size = os.path.getsize(file_path)
            if expected_size is not None and int(expected_size) != actual_size:
                with contextlib.suppress(OSError):
                    os.remove(file_path)
                raise Exception(
                    f"Downloaded Telegram source size mismatch for file_id={file_id}: "
                    f"expected {expected_size} bytes, received {actual_size}"
                )
            try:
                final_name = await detect_filename(file_path, getattr(update, "message", None))
                if final_name:
                    current_file["name"] = final_name
            except Exception:
                logger.debug("detect_filename failed after download")
            current_file["path"] = file_path
            if force_refresh:
                current_file["_subtitle_refresh_path"] = file_path
            # Same reason as the userbot fallback above: a media that reached
            # this disk still has to carry the verdict the rest of the bot reads
            # its captions and player tags from.
            await _probe_downloaded_source(current_file, file_path)

            # Record what this fetch produced through the one shared writer:
            # the on-disk location, the bytes when they are small enough for
            # Redis, and - in a deployment that stores to S3/R2 - the object
            # itself, under the key this media's identity derives. A repeat is
            # then a disk or bucket read, wherever it is asked from.
            try:
                from utils.source_store import remember_fetched_source

                if not force_refresh:
                    await remember_fetched_source(
                        current_file,
                        file_path,
                        source_meta=current_file.get("_source_metadata"),
                        log_prefix="handlers",
                    )
            except Exception:
                logger.debug("handlers: failed to remember the fetched media")

        session["current_file"] = current_file
        try:
            self._persist_session(user_id)
        except Exception:
            logger.debug("Could not persist session after download")

    async def _ensure_local_media(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        current_file: dict | None = None,
        *,
        query=None,
        notify=None,
    ) -> tuple[dict | None, Message | None]:
        """Make the session's current media available locally, or say why it is not.

        The guard every action button had written out for itself. The split, the
        trims, the screenshots, the extracts, the optimizes, the formats, the
        repairs, the resolutions, the archives and the analysis all repeated the
        same few lines around the same fetch. This is those lines, once: a media
        already on disk is left alone, and anything else goes through
        :meth:`_ensure_current_file_downloaded`, which reuses a stored object
        before it touches Telegram.

        Returns ``(current_file, queued_notice)`` - the refreshed file from the
        session, and the message a queued pipeline job was announced on (``None``
        when the media was simply local). ``current_file`` is ``None`` when the
        fetch failed, after the reason has been shown through ``notify`` (a
        coroutine taking the text) or on ``query``'s message, so a caller writes
        ``if current_file is None: return`` and carries on as before.
        """
        file = current_file if current_file is not None else (session or {}).get("current_file") or {}
        # The one reader for "is there a usable local copy" - the same answer every
        # caller uses, so a media the guard skips is exactly one _local_copy accepts.
        if self._local_copy(file):
            return file, None

        try:
            notice = await self._ensure_current_file_downloaded(update, context, session)
        except Exception as exc:
            text = f"❌ Failed to download file: {exc}"
            if notify is not None:
                await notify(text)
            elif query is not None:
                await self.safe_edit(query, text)
            else:
                logger.exception("handlers: could not make the media available locally")
            return None, None
        return (session or {}).get("current_file") or file, notice

    async def _handle_large_forward(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        current_file: dict,
        err_text: str,
        upload_url: str,
    ):
        """Persist forward metadata, optionally auto-fetch and enqueue, or raise an instruction.

        This centralizes the previous inline logic for handling "file is too big" errors
        so handlers can call it non-blockingly and keep the download flow readable.
        """
        try:
            from utils.forward_store import delete_forward_metadata, save_forward_metadata

            metadata = {
                "chat_id": current_file.get("chat_id"),
                "message_id": current_file.get("msg_id") or current_file.get("message_id"),
                "file_id": current_file.get("id") or current_file.get("file_id"),
                "file_unique_id": current_file.get("file_unique_id"),
                "name": current_file.get("name"),
                "size": current_file.get("size"),
                "type": current_file.get("type"),
                "registered_at": utc_iso(),
                # The user this forward belongs to, recorded here so the fetch that
                # happens *elsewhere* (the web app, the fetcher service, the ingest
                # tool) can resolve that user's own userbot session instead of the
                # deployment's global one - the global session belongs to whoever
                # seeded it, and a second user's media must not be fetched through
                # it just because the fetch runs in another process.
                "user_id": update.effective_user.id if update and update.effective_user else None,
            }
            fh = await save_forward_metadata(metadata)
            logger.info("Saved forward metadata id=%s for file_id=%s", fh, metadata.get("file_id"))

            auto_fetch = os.environ.get("AUTO_FETCH_FORWARDS", "").lower() in ("1", "true", "yes")
            web_upload_url = os.environ.get("WEB_UPLOAD_URL") or os.environ.get("WEBAPP_URL")

            # Diagnostic logging to help trace fallback behavior in production
            logger.info("_handle_large_forward: fh=%s auto_fetch=%s web_upload_url=%s", fh, auto_fetch, web_upload_url)

            # Extra debug: record which fetch paths we will try
            try:
                enable_userbot_env = config.ENABLE_USERBOT
                logger.info(
                    "_handle_large_forward debug: fh=%s enable_userbot_env=%s AUTO_FETCH_FORWARDS=%s PREFER_USERBOT=%s",
                    fh,
                    enable_userbot_env,
                    auto_fetch,
                    os.environ.get("PREFER_USERBOT"),
                )
            except Exception:
                logger.debug("handlers: Extra debug: record which fetch paths we will try")

            if auto_fetch:
                # Prepare local paths
                jid = str(uuid.uuid4())

                input_dir = getattr(
                    config, "INPUT_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "storage", "input")
                )
                with contextlib.suppress(OSError):
                    os.makedirs(input_dir, exist_ok=True)

                _meta_name = metadata.get("name") or ""
                if _meta_name and sanitize_filename is not None:
                    _safe_name = await sanitize_filename(_meta_name)
                else:
                    _safe_name = _meta_name
                ext = os.path.splitext(_safe_name)[1] or ".mp4"
                input_path = os.path.join(input_dir, f"{jid}{ext}") if jid else os.path.join(input_dir, f"{fh}{ext}")

                fetched = False

                # Try local userbot downloader first when enabled
                enable_userbot = config.ENABLE_USERBOT
                logger.info("_handle_large_forward: enable_userbot=%s for fh=%s", enable_userbot, fh)

                if enable_userbot:
                    try:
                        from utils.userbot_downloader import download_forward_via_userbot
                    except Exception as e:
                        logger.exception("Failed to import userbot_downloader: %s", e)
                        download_forward_via_userbot = None

                    if download_forward_via_userbot is not None:
                        # ── Cancel-download setup for this fallback path ──
                        _chat_id = metadata.get("chat_id")
                        _msg_id = metadata.get("message_id") or metadata.get("msg_id")
                        _cancel_key = f"{_chat_id}:{_msg_id}" if _chat_id and _msg_id else f"fh:{fh}"
                        _cancel_flag = [False]
                        _download_cancel_flags[_cancel_key] = _cancel_flag
                        _dl_progress_msg = None
                        _dl_loop = None
                        try:
                            _cq = getattr(update, "callback_query", None)
                            _kb_cancel = InlineKeyboardMarkup(
                                [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_dl:{_cancel_key}")]]
                            )
                            if _cq:
                                _dl_progress_msg = _cq.message
                                await _dl_progress_msg.edit_text("⬇️ Fetching via userbot...", reply_markup=_kb_cancel)
                            else:
                                _dl_progress_msg = await update.effective_message.reply_text(
                                    "⬇️ Fetching via userbot...", reply_markup=_kb_cancel
                                )
                            _dl_loop = asyncio.get_running_loop()
                        except Exception:
                            pass

                        _dl_last_pct = [-1]
                        _dl_last_time = [0.0]

                        def _dl_progress_cb(sent, total):
                            """Sync callback called by Pyrogram/Telethon download_media."""
                            if not _dl_progress_msg or not _dl_loop or total <= 0:
                                return
                            try:
                                if _cancel_flag[0]:
                                    raise asyncio.CancelledError("Download cancelled by user")
                                pct = min(int(sent * 100 / total), 100)
                                now = time.time()
                                if pct == _dl_last_pct[0] and (now - _dl_last_time[0]) < 1.0:
                                    return
                                _dl_last_pct[0] = pct
                                _dl_last_time[0] = now
                                mb_sent = sent // (1024 * 1024)
                                mb_total = total // (1024 * 1024)
                                text = f"⬇️ Fetching: {pct}% ({mb_sent}MB / {mb_total}MB)"
                                asyncio.run_coroutine_threadsafe(
                                    _dl_progress_msg.edit_text(text, reply_markup=_kb_cancel),
                                    _dl_loop,
                                )
                            except asyncio.CancelledError:
                                raise
                            except Exception:
                                pass

                        ok = False
                        try:
                            logger.info(
                                "Attempting userbot download for fh=%s chat=%s msg=%s -> %s",
                                fh,
                                _chat_id,
                                _msg_id,
                                input_path,
                            )
                            ok = await download_forward_via_userbot(
                                _chat_id,
                                _msg_id,
                                input_path,
                                msg_date=metadata.get("registered_at") or metadata.get("created_at"),
                                file_unique_id=metadata.get("file_unique_id"),
                                progress_callback=_dl_progress_cb,
                                user_id=update.effective_user.id,
                                expected_size=metadata.get("size"),
                                want_audio=str(metadata.get("type") or "") == "audio",
                            )
                            logger.info(
                                "userbot download result for fh=%s: ok=%s exists=%s",
                                fh,
                                bool(ok),
                                os.path.exists(input_path),
                            )
                            if ok and os.path.exists(input_path):
                                fetched = True
                                # This fetch is the media's only copy on this box:
                                # record it, so the next request for it - and any
                                # worker on another host - reads that copy instead
                                # of walking this same road again.
                                try:
                                    from utils.source_store import remember_fetched_source

                                    await remember_fetched_source(
                                        current_file,
                                        input_path,
                                        log_prefix="handlers:auto-fetch",
                                    )
                                except Exception:
                                    logger.debug("handlers: could not record the auto-fetch")
                        except asyncio.CancelledError:
                            # User cancelled — update message and do NOT re-raise (see _try_userbot_download)
                            if _dl_progress_msg:
                                with contextlib.suppress(BadRequest):
                                    await _dl_progress_msg.edit_text("⏹️ Fetch cancelled.")
                        except Exception:
                            logger.exception("auto-fetch via userbot failed for %s", fh)
                        finally:
                            _download_cancel_flags.pop(_cancel_key, None)
                            # Update progress message to reflect final state
                            if _dl_progress_msg and not _cancel_flag[0]:
                                try:
                                    if ok and os.path.exists(input_path):
                                        await _dl_progress_msg.edit_text("✅ Fetch complete!")
                                    else:
                                        await _dl_progress_msg.edit_text("❌ Fetch failed")
                                except Exception:
                                    pass

                # If local fetch failed and web upload endpoint is configured, ask webapp to fetch
                if not fetched and web_upload_url:
                    logger.info("Attempting server fetch via web upload URL %s for fh=%s", web_upload_url, fh)

                    def _post_fetch():
                        headers = {}
                        import requests

                        upload_secret = os.environ.get("UPLOAD_SECRET")
                        if upload_secret:
                            headers["X-Upload-Token"] = upload_secret
                        try:
                            resp = requests.post(web_upload_url, data={"forward_hash": fh}, headers=headers, timeout=60)
                            return resp
                        except requests.RequestException as e:
                            logger.exception("Webapp fetch POST failed: %s", e)
                            return None

                    resp = await asyncio.get_running_loop().run_in_executor(None, _post_fetch)
                    logger.info("Webapp fetch response for fh=%s: resp=%s", fh, getattr(resp, "status_code", None))

                    if resp is not None and getattr(resp, "status_code", None) == 200:
                        try:
                            j = resp.json()
                            queued_job = j.get("job_id")
                            # notify user
                            try:
                                if getattr(update, "callback_query", None):
                                    await self.safe_edit(
                                        update.callback_query,
                                        f"✅ Server fetched and queued conversion (job {queued_job}).",
                                    )
                                elif getattr(update, "message", None):
                                    await update.message.reply_text(
                                        f"✅ Server fetched and queued conversion (job {queued_job})."
                                    )
                            except Exception:
                                logger.debug("handlers: notify user")
                            # delete saved forward metadata to avoid duplicates
                            # Best-effort cleanup: storage backends may raise OSError or RuntimeError
                            with contextlib.suppress(OSError, RuntimeError):
                                await delete_forward_metadata(fh)
                            return fh
                        except Exception:
                            logger.exception("Failed to parse webapp enqueue response for %s", fh)

                # If we successfully fetched locally, enqueue the job directly
                if fetched:
                    job_id = str(uuid.uuid4())
                    output_dir = getattr(
                        config,
                        "OUTPUT_PATH",
                        os.path.join(os.path.dirname(os.path.abspath(__file__)), "storage", "output"),
                    )
                    with contextlib.suppress(OSError):
                        os.makedirs(output_dir, exist_ok=True)
                    _raw_name = metadata.get("name") or os.path.basename(input_path)
                    _safe_name = (
                        await sanitize_filename(_raw_name)
                        if sanitize_filename is not None
                        else os.path.basename(_raw_name)
                    )
                    base_name = os.path.splitext(_safe_name)[0]
                    output_path = os.path.join(output_dir, f"{base_name}_{job_id}.mp4")
                    job = {
                        "job_id": job_id,
                        "input_path": input_path,
                        "output_path": output_path,
                        "original_filename": _safe_name,
                        "output_filename": os.path.basename(output_path),
                        "ffmpeg_args": [
                            "-c:v",
                            "libx264",
                            "-preset",
                            "veryfast",
                            "-crf",
                            "23",
                            "-c:a",
                            "aac",
                            "-b:a",
                            "128k",
                            "-maxrate",
                            "2M",
                            "-bufsize",
                            "4M",
                        ],
                        "progress_channel": f"ffmpeg:progress:{job_id}",
                        "chat_id": update.effective_chat.id
                        if update and getattr(update, "effective_chat", None)
                        else None,
                        "thumbnail": metadata.get("thumbnail"),
                        "cleanup_input": True,
                        "cleanup_output": False,
                    }
                    # enqueue_job is already imported at module level
                    await enqueue_job(job)
                    # notify user (prefer editing the callback message when available)
                    try:
                        q = getattr(update, "callback_query", None)
                        if q is not None:
                            await self.safe_edit(q, f"✅ Fetched forwarded media and queued conversion (job {job_id}).")
                            with contextlib.suppress(RuntimeError):
                                asyncio.create_task(self._watch_job_progress(q, job_id, bot=context.bot))
                        else:
                            # fallback to replying in chat when no callback_query
                            if getattr(update, "message", None):
                                with contextlib.suppress(BadRequest):
                                    await update.message.reply_text(
                                        f"✅ Fetched forwarded media and queued conversion (job {job_id})."
                                    )
                    except Exception:
                        logger.exception("Failed to notify user after enqueue for %s", fh)
                    # cleanup saved forward metadata
                    # Best-effort cleanup: storage backends may raise OSError or RuntimeError
                    with contextlib.suppress(OSError, RuntimeError):
                        await delete_forward_metadata(fh)
                    return fh

            # Fallback: return instruction to user with forward-hash and web upload link
            raise Exception(
                "Telegram reports the file is too big to download via the bot. "
                f"You can either upload the file via the web uploader, or use this forward-hash to let the server fetch it via an opt-in userbot: {fh} -- visit {upload_url}?forward_hash={fh}"
            )
        except Exception:
            # Re-raise to allow caller to provide a simpler fallback message
            raise

    async def show_settings(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Show the user's preferences.

        Everything in this panel is a *setting*: it stores a value or toggles a
        preference, and shows which one is active. Nothing here encodes,
        downloads or queues media, so opening /usersettings can never start a
        conversion of whatever file happens to be loaded. The media actions live
        in the main menu's tool sub-menus (Audio Tools / Video Tools / Advanced
        Tools), which is also why this panel no longer needs a loaded file.
        """
        user_id = update.effective_user.id
        # Try loading preferences from Redis cache first
        _cached_prefs = None
        try:
            if self._cache:
                _cached_prefs = await self._cache.get_user_session(str(user_id))
        except Exception:
            logger.debug("handlers: Try loading preferences from Redis cache first")
        if _cached_prefs and context.user_data is not None:
            # Merge cached prefs into user_data for fast access
            for k, v in _cached_prefs.items():
                if k not in context.user_data or context.user_data.get(k) is None:
                    context.user_data[k] = v
        if user_settings is None:
            await update.message.reply_text("⚠️ Settings not available (missing module).")
            return

        text, markup = self._settings_view(user_id, 1)
        await update.message.reply_text(text, parse_mode="HTML", reply_markup=markup)
        context.user_data.clear()
        context.user_data["settings_page"] = 1

    def _settings_view(self, user_id, page: int = 1) -> tuple[str, InlineKeyboardMarkup]:
        """``(text, markup)`` for one page of the /usersettings panel.

        The page number is clamped through the shared pager, so every page the
        keyboard offers has text here and every text here has a page - a page
        cannot be reached by a button that renders something else.
        """
        s = user_settings.get_user_settings(user_id) if user_settings else {}
        page = settings_page_number(page)
        if page == 3:
            seconds = _sanitize_bulk_slideshow_seconds(s.get(SLIDESHOW_SECONDS_KEY))
            extract = _sanitize_bulk_extract_bitrate(s.get(BULK_EXTRACT_BITRATE_KEY))
            text = (
                f"📦 <b>Your Settings — Batch</b> ({page}/{SETTINGS_PAGE_COUNT})\n\n"
                f"• Slideshow : <b>{seconds:g}s</b> per photo\n"
                f"• Batch Extract Bitrate : <b>{extract}</b>\n\n"
                "<i>What a multi-file \u25b6\ufe0f Apply Bulk produces: the length of each "
                "photo when two or more photos become one slideshow video, and the "
                "quality of the audio it pulls out of videos. Picking a value here "
                "only stores it — nothing is converted.</i>"
            )
        elif page == 2:
            bitrate = _sanitize_audio_bitrate(s.get("audio_bitrate"))
            crf = _sanitize_bulk_crf(s.get(COMPRESS_QUALITY_KEY))
            preset = _sanitize_bulk_preset(s.get(OPTIMIZE_PRESET_KEY))
            text = (
                f"🎧 <b>Your Settings — Quality</b> ({page}/{SETTINGS_PAGE_COUNT})\n\n"
                f"• Compress Quality : <b>{compress_quality_label(crf)}</b> (CRF {crf})\n"
                f"• Optimize Preset : <b>{BULK_PRESET_LABELS.get(preset, preset.title())}</b>\n"
                f"• Audio Bitrate : <b>{bitrate}</b>\n\n"
                "<i>What an audio conversion starts from when nothing was picked "
                "for the file itself (Convert Format, Video To Audio, Normalize, "
                "Bitrate). A batch's Extract Audio has its own value on the Batch "
                "page. Picking a value here only stores it — "
                "nothing is converted. The audio converter also treats a file "
                "that already is the chosen format at this bitrate as the result "
                "and skips the re-encode.</i>"
            )
        else:
            mode = str(s.get("upload_mode") or _UPLOAD_MODE_VIDEO).lower()
            if mode not in _UPLOAD_MODES:
                mode = _UPLOAD_MODE_VIDEO
            text = (
                f"⚙️ <b>Your Settings — General</b> ({page}/{SETTINGS_PAGE_COUNT})\n\n"
                f"• Upload as Video : {'preview' if mode == _UPLOAD_MODE_VIDEO else 'document'}\n"
                f"• Custom Thumbnail : {'On' if s.get('use_custom_thumbnail') else 'Off'}\n"
                f"• Rename prefix : {html.escape(str(s.get('prefix') or '(none)'))}\n"
                f"• Rename suffix : {html.escape(str(s.get('suffix') or '(none)'))}\n\n"
                "<i>Each option is stored and applied to your next delivery — "
                "none of them start a conversion.</i>"
            )
        return text, MediaMenuBuilder.get_settings_page(page, s)

    async def show_bulk_menu(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Show the bulk-mode action menu (either as reply or edit)."""
        user_id = update.effective_user.id if update and update.effective_user else None
        s = _read_bulk_settings(user_id, self.user_sessions.get(user_id))
        crf = _sanitize_bulk_crf(s.get("bulk_crf"))
        preset = _sanitize_bulk_preset(s.get("bulk_optimize_preset"))
        bitrate = _sanitize_bulk_extract_bitrate(s.get("bulk_extract_bitrate"))
        sess = self.user_sessions.get(user_id) or {}
        # Subtract anything an interrupted earlier run already finished, so the
        # count here and the next Apply agree and neither redoes completed work.
        _recovered = 0
        try:
            from utils.batch_pipeline import forget_finished_entries, read_finished_entries
            from utils.job_queue import get_redis as _get_redis_here

            _r_here = await _get_redis_here()
            _finished_here = await read_finished_entries(_r_here, user_id)
            if _finished_here:
                _done_here = set().union(*_finished_here.values())
                _entries_here = sess.get("bulk_list") or []
                _kept_here = [e for e in _entries_here if _bulk_entry_key(e) not in _done_here]
                _recovered = len(_entries_here) - len(_kept_here)
                if _recovered:
                    sess["bulk_list"] = _kept_here
                    await forget_finished_entries(_r_here, _finished_here, _done_here)
                    with contextlib.suppress(Exception):
                        self._persist_session(user_id)
                    logger.info(
                        "bulk menu: recovered %d already-finished file(s) for user %s",
                        _recovered,
                        user_id,
                    )
        except Exception:
            logger.debug("show_bulk_menu: could not reconcile the resume record")
        entries = sess.get("bulk_list") or sess.get("merge_list") or []
        queued = len(entries)
        seconds = _sanitize_bulk_slideshow_seconds(s.get("bulk_slideshow_seconds"))
        photos = [e for e in entries if isinstance(e, dict) and e.get("type") == "photo"]
        music = _bulk_slideshow_music(entries)
        _slideshow_line = f"Slideshow : {seconds:g}s per photo"
        if len(photos) >= 2:
            _slideshow_line += f" → 1 video from {len(photos)} photos"
        _music_line = html.escape(_bulk_display_name(music)) if music else "none"
        _batch_block = ""
        if entries:
            _batch_block = "🗂 <b>Batch</b>\n" + "\n".join(_bulk_batch_lines(entries)) + "\n\n"
        if _recovered:
            _batch_block += (
                f"↩️ {_recovered} file(s) here were already finished by an interrupted run "
                "and were removed from this list.\n\n"
            )
        if queued >= _BULK_LIST_LIMIT:
            _batch_block += (
                f"⚠️ The batch holds its maximum of {_BULK_LIST_LIMIT} files — "
                "sending another drops the oldest. Apply or Clear the list before adding more.\n\n"
            )
        text = (
            f"📦 <b>Bulk Mode Actions</b>\n\n"
            f"Files queued : {queued}\n"
            f"Quality >> Compress CRF : {crf} · Optimize preset : {preset} · Extract Audio : {bitrate}\n"
            f"{_slideshow_line}\n"
            f"🎵 Slideshow music : {_music_line}\n\n"
            f"{_batch_block}"
            "Toggle one or more actions, then press ▶️ Apply Bulk.\n"
            "<i>Every file you send is collected here automatically, and Apply runs "
            "on all of them. One encoding pass per file: Extract Audio replaces the "
            "video actions, Compress wins over Optimize over Convert, and Remove "
            "Audio / Rename combine with them. Two or more photos become one "
            "slideshow video, scored with the first queued audio file.</i>\n\n"
            "Please select your preferred action below 👇"
        )
        # Build keyboard defensively. MediaMenuBuilder may be missing or raise,
        # so capture failures and still show a helpful message.
        kb = None
        try:
            if MediaMenuBuilder and hasattr(MediaMenuBuilder, "get_bulk_menu"):
                try:
                    kb = MediaMenuBuilder.get_bulk_menu(s)
                except Exception:
                    logger.exception("MediaMenuBuilder.get_bulk_menu() raised an exception")
                    kb = None
        except Exception:
            # If the import resolved to None or something unexpected, continue
            kb = None

        try:
            if getattr(update, "callback_query", None):
                if kb:
                    await self.safe_edit(update.callback_query, text, reply_markup=kb, parse_mode="HTML")
                else:
                    await self.safe_edit(update.callback_query, text, parse_mode="HTML")
            elif getattr(update, "message", None):
                if kb:
                    await update.message.reply_text(text, reply_markup=kb, parse_mode="HTML")
                else:
                    await update.message.reply_text(text, parse_mode="HTML")
            else:
                logger.warning("show_bulk_menu called without message or callback")
                return
        except Exception as e:
            logger.exception("Failed to show bulk menu: %s", e)
            # Try a resilient fallback: notify the user directly via any available channel
            try:
                chat_id = None
                if getattr(update, "callback_query", None):
                    with contextlib.suppress(BadRequest):
                        await update.callback_query.answer()
                    if getattr(update.callback_query, "message", None) and getattr(
                        update.callback_query.message, "chat", None
                    ):
                        chat_id = update.callback_query.message.chat.id
                elif getattr(update, "message", None) and getattr(update.message, "chat", None):
                    chat_id = update.message.chat.id

                # Prefer sending through context.bot if available
                if chat_id and getattr(context, "bot", None):
                    try:
                        await context.bot.send_message(chat_id=chat_id, text="⚠️ Failed to open bulk menu.")
                    except Exception:
                        logger.exception("Fallback send_message failed for bulk menu")
                else:
                    # Try to message the user directly
                    try:
                        if getattr(update, "effective_user", None) and getattr(context, "bot", None):
                            await context.bot.send_message(
                                chat_id=update.effective_user.id, text="⚠️ Failed to open bulk menu."
                            )
                    except Exception:
                        logger.exception("Secondary fallback for bulk menu failed")
            except Exception:
                logger.exception("Secondary fallback for bulk menu failed")

    async def bulk_url_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Enqueue one or more URLs provided as command arguments for processing."""
        if user_settings is None:
            await update.message.reply_text("⚠️ Settings not available (missing module).")
            return

        args = context.args if hasattr(context, "args") else []
        if not args:
            await update.message.reply_text(
                "Usage: /bulk_url <url1> [url2 ...]\nYou can also paste multiple URLs in a message."
            )
            return

        enqueued = 0
        rejected = 0
        for url in args:
            if not isinstance(url, str) or not url.startswith("http"):
                continue
            # The worker fetches this URL itself, so a URL pointing at loopback,
            # link-local (cloud metadata) or a private range would make the worker
            # an SSRF pivot. Reject it here so the user gets a clear answer instead
            # of a failed job, and the queue is never polluted with it.
            if not _validate_url_safe(url):
                rejected += 1
                continue
            job_id = str(uuid.uuid4())
            job = {
                "job_id": job_id,
                "source_url": url,
                # Keeps the delivered filename derived from the URL instead of the job id.
                "original_filename": filename_from_url(url),
                "progress_channel": f"ffmpeg:progress:{job_id}",
                "chat_id": update.effective_chat.id if update and update.effective_chat else None,
                "cleanup_input": True,
            }
            try:
                # Propagate per-update request_id (if present) for end-to-end tracing
                try:
                    job["request_id"] = getattr(update, "request_id", None)
                except Exception:
                    job["request_id"] = None
                await enqueue_job(job)
                enqueued += 1
            except Exception:
                logger.exception("Failed to enqueue bulk URL %s", url)

        message = f"✅ Enqueued {enqueued} URL(s) for processing."
        if rejected:
            message += f"\n⛔ Skipped {rejected} URL(s) that resolve to a private, loopback or link-local address."
        await update.message.reply_text(message)

    async def convert_video_format(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        target_format: str,
    ):
        """Convert video to different format."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")
        user_id = update.effective_user.id

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        # ── Cancel any stale pipeline job so user's specific settings take effect ──
        if current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "convert_video_format", user_id)

        await self.safe_edit(query, f"🎬 Queuing conversion to {target_format.upper()}...")

        # ── Store conversion metadata so the BigFilePipeline knows what to produce ──
        # Every H.264/AAC target states its preset and CRF. Without ``-preset``
        # libx264 runs its ``medium`` default - the very thing that made a large
        # MKV-to-MP4 convert outlast the job's runtime cap on a small host - and
        # without a CRF the quality is whatever the default happens to be. Both
        # values match the runner's fallback, so a convert and a no-arg job agree.
        _h264_aac = [
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "23",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
        ]
        _format_ffmpeg_args = {
            "mp4": list(_h264_aac) + ["-movflags", "+faststart"] + _source_metadata_ffmpeg_args(current_file),
            "mkv": list(_h264_aac) + _source_metadata_ffmpeg_args(current_file),
            "avi": [
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "23",
                "-c:a",
                "mp3",
                *_source_metadata_ffmpeg_args(current_file, include_chapters=False),
            ],
            "mov": list(_h264_aac) + ["-movflags", "+faststart"] + _source_metadata_ffmpeg_args(current_file),
            "webm": [
                "-c:v",
                "libvpx-vp9",
                "-deadline",
                "realtime",
                "-cpu-used",
                "5",
                "-threads",
                "1",
                "-crf",
                "30",
                "-b:v",
                "0",
                "-c:a",
                "libvorbis",
                *_source_metadata_ffmpeg_args(current_file, include_chapters=False),
            ],
            "flv": [
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "23",
                "-c:a",
                "aac",
                *_source_metadata_ffmpeg_args(current_file, include_chapters=False),
            ],
            "m4v": list(_h264_aac) + ["-movflags", "+faststart"] + _source_metadata_ffmpeg_args(current_file),
        }
        if target_format not in _format_ffmpeg_args:
            await self.safe_edit(query, f"❌ Unsupported video format: {target_format}.")
            return
        current_file["_pipeline_ffmpeg_args"] = _format_ffmpeg_args.get(target_format)
        current_file["_pipeline_output_ext"] = f".{target_format}"
        current_file["_pipeline_conversion_type"] = "format_video"
        # Only an MP4-family target can be served by a stream copy; the worker
        # probes the source and remuxes when its codecs already fit, otherwise it
        # re-encodes with the args above.
        _remux_to = "mp4" if target_format in ("mp4", "m4v", "mov") else None
        current_file["_pipeline_remux_to"] = _remux_to
        current_file["_pipeline_caption"] = _metadata_caption(current_file)
        session["current_file"] = current_file

        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return
        # If pipeline queued a job (big file), watch it and return.
        # Don't create a duplicate local job or cancel the pipeline job.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{_pipeline_job_id}")]]
            )
            await self.safe_edit(
                query,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the result when ready.",
                reply_markup=kb,
            )
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, _pipeline_job_id, bot=context.bot))
            return

        # Enqueue conversion job to Redis so a worker handles heavy lifting
        # (Only reached for small files downloaded via Bot API, not pipeline jobs)
        input_path = self._local_copy(current_file)
        output_ext = f".{target_format}"
        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file['id']}_converted{output_ext}")
        job_id = str(uuid.uuid4())
        job = {
            "job_id": job_id,
            "input_path": input_path,
            "input_key": current_file.get("input_key"),
            "output_path": output_path,
            # Keeps the delivered filename derived from the original name.
            "original_filename": current_file.get("name") or os.path.basename(output_path),
            "ffmpeg_args": current_file.get("_pipeline_ffmpeg_args") or _format_ffmpeg_args.get(target_format),
            "output_ext": f".{target_format}",
            "remux_to": current_file.get("_pipeline_remux_to"),
            "progress_channel": f"ffmpeg:progress:{job_id}",
            "chat_id": update.effective_chat.id if update and update.effective_chat else None,
            "thumbnail": current_file.get("thumbnail"),
            "caption": f"Conversion to {target_format.upper()} finished",
            "cleanup_input": True,
            "cleanup_output": False,
        }

        try:
            try:
                job["request_id"] = getattr(update, "request_id", None)
            except Exception:
                job["request_id"] = None
            await enqueue_job(job)
        except Exception:
            logger.exception("Failed to enqueue job")
            await self.safe_edit(query, "❌ Failed to queue conversion.")
            return

        # Inform user job queued and provide a cancel button
        try:
            kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]])
            await self.safe_edit(
                query, f"✅ Job queued (ID: {job_id}). I'll send the file when ready.", reply_markup=kb
            )
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, job_id, bot=context.bot))
        except Exception:
            await self.safe_edit(query, f"✅ Job queued (ID: {job_id}). I'll send the file when ready.")
        return

    async def handle_media_message(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Main entry point for media messages."""
        # ── Bot-self detection: skip messages sent by the bot's own Telethon userbot ──
        #    When the userbot sends output to the relay group, the bot would otherwise
        #    pick it up as a new input file, creating an infinite processing loop.
        try:
            _msg_obj = getattr(update, "message", None)
            _from_user = getattr(_msg_obj, "from_user", None) if _msg_obj else None
            _sender_id = getattr(_from_user, "id", None) if _from_user else None
            if _sender_id is not None:
                try:
                    from utils.userbot_downloader import _get_bot_user_id

                    _bot_id = _get_bot_user_id()
                    if _bot_id is not None and _sender_id == _bot_id:
                        logger.info(
                            "handle_media_message: skipping message from bot itself (sender=%s == bot_id=%s) to prevent processing loop",
                            _sender_id,
                            _bot_id,
                        )
                        return
                except Exception:
                    pass
        except Exception:
            pass

        # Log incoming update for debugging dispatch issues
        try:
            user_id = update.effective_user.id
        except Exception:
            user_id = None

        try:
            update_id = getattr(update, "update_id", None)
            msg_id = getattr(getattr(update, "message", None), "message_id", None)
            has_video = bool(getattr(getattr(update, "message", None), "video", None))
            has_document = bool(getattr(getattr(update, "message", None), "document", None))
            has_audio = bool(getattr(getattr(update, "message", None), "audio", None))
            text_preview = (getattr(getattr(update, "message", None), "text", None) or "")[:200]

            fmt = (
                "Incoming message update: user_id=%s update_id=%s msg_id=%s "
                "has_video=%s has_document=%s has_audio=%s text=%s"
            )
            logger.info(
                fmt,
                user_id,
                update_id,
                msg_id,
                has_video,
                has_document,
                has_audio,
                text_preview,
            )
        except Exception:
            logger.exception("Failed to log incoming message update")
        # Enforce access control for private bots
        try:
            if not is_user_allowed(user_id):
                await update.message.reply_text(t("access_denied"))
                return
        except Exception:
            # If ACL check fails for any reason, default to deny-safe
            with contextlib.suppress(BadRequest):
                await update.message.reply_text(t("access_denied_acl"))
            return

        # Initialize user session
        if user_id not in self.user_sessions:
            self.user_sessions[user_id] = {
                "files": {},
                "current_file": None,
                "merge_list": [],
                "bulk_list": [],
                "processing": False,
            }

        session = self.user_sessions[user_id]

        # Schedule session cleanup (resets timer on each interaction)
        self._schedule_session_cleanup(user_id)

        # Respect Telegram API rate limits if a limiter is provided in bot_data
        try:
            api_limiter = None
            if context and getattr(context, "bot_data", None) is not None:
                api_limiter = context.bot_data.get("api_rate_limiter")
            if api_limiter and user_id is not None:
                try:
                    await api_limiter.wait_if_needed(str(user_id))
                except Exception:
                    # If rate limiter fails, continue but log
                    logger.debug("API rate limiter wait failed or was skipped")
        except Exception:
            logger.debug("handlers: Respect Telegram API rate limits if a limiter is provided in bot_data")

        # Clear awaiting_custom_resolution if user sends non-text
        if getattr(context, "user_data", {}).get("awaiting_custom_resolution") and not getattr(
            update.message, "text", None
        ):
            context.user_data.pop("awaiting_custom_resolution", None)
            await update.message.reply_text(
                "❌ Cancelled custom resolution. Send text like 1280x720 or send a file.",
                reply_markup=MediaMenuBuilder.get_back_button(),
            )
            return

        # If user is in settings flow and sends a photo, treat as thumbnail upload
        try:
            if getattr(context, "user_data", {}).get("awaiting_settings") and getattr(update.message, "photo", None):
                photos = update.message.photo
                if photos:
                    # choose largest
                    file_obj = photos[-1]
                    await update.message.reply_text("📥 Downloading thumbnail photo and saving as default...")
                    file = await context.bot.get_file(file_obj.file_id)
                    thumb_dir = config.THUMBNAIL_PATH if hasattr(config, "THUMBNAIL_PATH") else "storage/thumbnails"
                    with contextlib.suppress(OSError):
                        os.makedirs(thumb_dir, exist_ok=True)
                    thumb_path = os.path.join(thumb_dir, f"{user_id}_{file_obj.file_id}.jpg")
                    await file.download_to_drive(thumb_path)
                    if user_settings:
                        user_settings.set_user_setting(user_id, "default_thumbnail", thumb_path)
                        user_settings.set_user_setting(user_id, "save_thumbnail", True)
                    await update.message.reply_text("✅ Default thumbnail saved.")
                    # clear awaiting flag
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    return
        except Exception:
            logger.exception("Failed to handle thumbnail photo upload")

        # If user is providing mp3 tag JSON while in mp3 tag editor flow
        try:
            if getattr(context, "user_data", {}).get("awaiting_mp3_tags") and getattr(update.message, "text", None):
                text = update.message.text.strip()
                try:
                    import json as _json

                    tags = _json.loads(text)
                except Exception:
                    await update.message.reply_text("❌ Invalid JSON. Send a JSON object with tag keys and values.")
                    return

                # Apply tags to current file if available
                session = self.user_sessions.get(update.effective_user.id, {})
                current_file = session.get("current_file") if session else None
                if not current_file or current_file.get("type") != "audio":
                    await update.message.reply_text("❌ No audio file selected to apply tags.")
                    # clear awaiting flag
                    context.user_data.pop("awaiting_mp3_tags", None)
                    return

                # Writing tags requires the bytes. Go through the shared guard
                # first so the stored object is reused before Telegram, then
                # fetch a stored object when this session only carries its key.
                if not self._local_copy(current_file):
                    # Writing tags is not a pipeline conversion; clear any stale
                    # declaration before the shared fetch guard runs.
                    _clear_pipeline_conversion(current_file)
                    try:
                        current_file, _ = await self._ensure_local_media(update, context, session, current_file)
                    except Exception:
                        logger.exception("Failed to prepare audio for mp3 tags")
                        current_file = None
                input_path = None
                if current_file is not None:
                    input_path = self._local_copy(current_file) or await self._resolve_local_source(
                        current_file, require_stored_key_only=True
                    )
                if not input_path:
                    await update.message.reply_text("❌ The media is not on this disk and has no stored copy to tag.")
                    context.user_data.pop("awaiting_mp3_tags", None)
                    return
                output_path = input_path + ".tagged" + os.path.splitext(input_path)[1]
                try:
                    ok = await self.converter.edit_metadata(input_path, output_path, tags)
                    if ok and os.path.exists(output_path):
                        # replace current file path
                        current_file["path"] = output_path
                        current_file["_source_metadata"] = dict(tags)
                        # Deliver the tagged file right away as streamable audio,
                        # otherwise the user never sees the result of this action.
                        delivery_name = _audio_delivery_name(
                            current_file.get("name"),
                            current_file.get("id"),
                            extension=os.path.splitext(output_path)[1] or ".mp3",
                        )
                        with open(output_path, "rb") as audio_file:
                            await update.message.reply_audio(
                                audio=audio_file,
                                caption=_metadata_caption(current_file),
                                title=tags.get("title") or os.path.splitext(delivery_name)[0],
                                performer=tags.get("artist") or tags.get("performer") or "",
                                filename=delivery_name,
                            )
                    else:
                        await update.message.reply_text("❌ Failed to apply tags.")
                except Exception:
                    logger.exception("Failed to apply mp3 tags")
                    await update.message.reply_text("❌ Error while applying tags.")

                # clear awaiting flag
                context.user_data.pop("awaiting_mp3_tags", None)
                return
        except Exception:
            logger.exception("Failed to handle awaiting_mp3_tags message")

        # If message contains a photo (normal incoming photo, not settings thumbnail),
        # save it to storage, queue it in the bulk batch, and keep it in the merge
        # list so multiple pasted photos are collected automatically.
        try:
            if getattr(update.message, "photo", None) and not getattr(context, "user_data", {}).get(
                "awaiting_settings"
            ):
                photos = update.message.photo
                if photos:
                    # choose largest size variant
                    file_obj = photos[-1]
                    input_dir = getattr(config, "INPUT_PATH", "storage/input")
                    with contextlib.suppress(OSError):
                        os.makedirs(input_dir, exist_ok=True)
                    photo_path = os.path.join(input_dir, f"{user_id}_{file_obj.file_id}.jpg")
                    _photo_uid = getattr(file_obj, "file_unique_id", None)
                    _photo_size = getattr(file_obj, "file_size", None)

                    # Reuse a photo that already entered the pipe (same id AND
                    # size) instead of fetching it from Telegram again.
                    _photo_reused = False
                    try:
                        from utils import media_cache as _media_cache

                        if _photo_uid and _media_cache.cache_enabled():
                            _entry = await _media_cache.lookup(_photo_uid, expected_size=_photo_size)
                            _stored_path = (_entry or {}).get("path")
                            if _stored_path and os.path.exists(_stored_path):
                                photo_path = _stored_path
                                _photo_reused = True
                            else:
                                _cached = await _media_cache.get_bytes(_photo_uid, expected_size=_photo_size)
                                if _cached:
                                    with open(photo_path, "wb") as _fh:
                                        _fh.write(_cached)
                                    _photo_reused = True
                    except Exception:
                        logger.debug("handlers: photo media-cache lookup failed")

                    if not _photo_reused:
                        file = await context.bot.get_file(file_obj.file_id)
                        await file.download_to_drive(photo_path)
                        try:
                            from utils import media_cache as _media_cache

                            if _photo_uid:
                                _download_size = os.path.getsize(photo_path)
                                _payload = None
                                if _download_size <= _media_cache.bytes_cache_limit():
                                    with open(photo_path, "rb") as _fh:
                                        _payload = _fh.read()
                                await _media_cache.remember(
                                    _photo_uid,
                                    size=_download_size,
                                    path=photo_path,
                                    name=os.path.basename(photo_path),
                                    storage="local",
                                    data=_payload,
                                    file_id=getattr(file_obj, "file_id", None),
                                )
                        except Exception:
                            logger.debug("handlers: failed to remember photo in cache")

                    # Every photo also joins the bulk batch — with videos and
                    # audio — so a single "Apply Bulk" covers everything sent.
                    # The bytes are already on disk, so Apply reuses this path
                    # instead of downloading the photo again.
                    _photo_entry = {
                        "id": getattr(file_obj, "file_id", None) or photo_path,
                        "file_unique_id": getattr(file_obj, "file_unique_id", None),
                        "name": os.path.basename(photo_path),
                        "path": photo_path,
                        "type": "photo",
                        "size": getattr(file_obj, "file_size", None),
                        "original_caption": _message_caption(update.message),
                    }
                    _register_bulk_file(session, _photo_entry)

                    # If part of an album (media_group_id), collect into temporary group
                    mgid = getattr(update.message, "media_group_id", None)
                    if mgid:
                        groups = session.setdefault("media_groups", {})
                        lst = groups.setdefault(mgid, [])
                        lst.append({"path": photo_path, "type": "photo"})
                        # schedule a finalize in 1s if not scheduled
                        timers = session.setdefault("media_group_timers", {})
                        if mgid not in timers:
                            try:
                                loop = asyncio.get_running_loop()
                                handle = loop.call_later(
                                    1.0, lambda: asyncio.create_task(self._finalize_media_group(user_id, mgid))
                                )
                                timers[mgid] = handle
                            except Exception:
                                # best-effort: finalize immediately
                                await self._finalize_media_group(user_id, mgid)
                        # One announcement for the whole album, not one per photo.
                        await self._buffer_album_item(update, context, session, user_id, "photo")
                        return

                    # Non-album single photo: keep it for the merger too, but the
                    # batch is what “Apply Bulk” reads.
                    if "merge_list" not in session:
                        session["merge_list"] = []
                    session["merge_list"].append({"path": photo_path, "type": "photo"})
                    try:
                        self._persist_session(user_id)
                    except Exception:
                        logger.debug("Could not persist session after photo download")
                    await update.message.reply_text(
                        f"✅ Photo queued. Batch size: {len(session.get('bulk_list') or [])}\n"
                        "Open /bulkmenu and press ▶️ Apply Bulk when you are ready."
                    )
                    return
        except Exception:
            logger.exception("Failed to auto-handle incoming photo")

        # Check if message has video
        if update.message.video:
            await self.handle_video(update, context, session)
        elif update.message.document:
            await self.handle_document(update, context, session)
        elif update.message.audio:
            await self.handle_audio(update, context, session)
        else:
            # Detect URLs in text and support bulk URL conversion
            text = getattr(update.message, "text", "") or ""
            import re

            urls = re.findall(r"(https?://\S+)", text)
            if urls:
                queued = 0
                for url in urls:
                    job_id = str(uuid.uuid4())
                    output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
                    with contextlib.suppress(OSError):
                        os.makedirs(output_dir, exist_ok=True)
                    output_path = os.path.join(output_dir, f"{job_id}.mp4")
                    # Same SSRF gate as /bulk_url: the worker performs this fetch
                    # on our behalf, so an internal address must never be queued.
                    if not _validate_url_safe(url):
                        logger.warning("SSRF blocked: refusing to enqueue internal URL from message")
                        continue
                    job = {
                        "job_id": job_id,
                        "source_url": url,
                        "output_path": output_path,
                        # Keeps the delivered filename derived from the URL instead of the job id.
                        "original_filename": filename_from_url(url),
                        "ffmpeg_args": [
                            "-c:v",
                            "libx264",
                            "-preset",
                            "veryfast",
                            "-crf",
                            "23",
                            "-c:a",
                            "aac",
                            "-b:a",
                            "128k",
                            "-maxrate",
                            "2M",
                            "-bufsize",
                            "4M",
                        ],
                        "progress_channel": f"ffmpeg:progress:{job_id}",
                        "chat_id": update.effective_chat.id if update and update.effective_chat else None,
                        "caption": f"✅ Converted from URL: {url}",
                        "cleanup_input": True,
                        "cleanup_output": False,
                    }
                    try:
                        try:
                            job["request_id"] = getattr(update, "request_id", None)
                        except Exception:
                            job["request_id"] = None
                        await enqueue_job(job)
                        queued += 1
                    except Exception:
                        logger.exception("Failed to enqueue URL job: %s", url)
                await update.message.reply_text(f"✅ Queued {queued} URL job(s).")
                return

            await update.message.reply_text(
                "Please send a video, audio, or document file. You can also paste one or more URLs (http/https) to enqueue conversions."
            )

    async def handle_video(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Handle incoming video files."""
        video = update.message.video
        user_id = update.effective_user.id

        # Check file size (configurable)
        try:
            max_size = int(MAX_FILE_SIZE)
        except Exception:
            max_size = 4 * 1024**3
        if video.file_size > max_size:
            await update.message.reply_text("❌ File too large (max 4GB).\nFor larger files, use the /upload command.")
            return

        # Register file lazily (do not download yet). We'll download on-demand
        # Preserve the filename Telegram gives us (videos sent as files carry
        # ``video.file_name``). Only fall back to a generated name when the
        # client did not send one, otherwise converted audio/video would be
        # delivered under an opaque ``{user_id}_{file_id}`` name.
        file_id = video.file_id
        ext = ".mp4"
        _original_name = (getattr(video, "file_name", None) or "").strip()
        if _original_name:
            _orig_ext = os.path.splitext(_original_name)[1].lower()
            if _orig_ext in self.converter.supported_formats["video"]:
                ext = _orig_ext
            default_name = _original_name if _orig_ext else f"{_original_name}{ext}"
        else:
            # Telegram did not send a filename (common for gallery videos), so
            # use a readable timestamp instead of the old "<user>_<file_id>" blob.
            # UTC, so the name does not shift with the host's zone.
            default_name = f"video_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}{ext}"
        final_name = default_name
        thumb = None
        try:
            if user_settings:
                s = user_settings.get_user_settings(user_id)
                prefix = s.get("prefix") or ""
                suffix = s.get("suffix") or ""
                final_name = f"{prefix}{final_name}{suffix}"
                if s.get("save_thumbnail") and s.get("default_thumbnail"):
                    thumb = s.get("default_thumbnail")
        except Exception:
            logger.exception("Failed to apply user settings to video name")

        # Capture forward metadata when available (useful for userbot fallback)
        forward_info = None
        try:
            fch = getattr(update.message, "forward_from_chat", None)
            f_msg_id = getattr(update.message, "forward_from_message_id", None)
            if fch or f_msg_id:
                tmp = {}
                if fch:
                    tmp["chat_id"] = getattr(fch, "id", None) or getattr(fch, "username", None)
                if f_msg_id:
                    tmp["message_id"] = f_msg_id
                forward_info = tmp
        except Exception:
            forward_info = None

        # capture message date and file unique id for better userbot fallback
        msg_date = None
        try:
            if getattr(update, "message", None) and getattr(update.message, "date", None):
                msg_date = update.message.date.isoformat()
        except Exception:
            msg_date = None

        file_unique_id = getattr(video, "file_unique_id", None)

        session["current_file"] = {
            "path": None,
            "type": "video",
            "id": file_id,
            "size": video.file_size,
            "name": final_name,
            "source_name": _original_name or default_name,
            "thumbnail": thumb,
            "forward": forward_info,
            "chat_id": getattr(update.message, "chat", None) and getattr(update.message.chat, "id", None),
            "msg_id": getattr(update.message, "message_id", None),
            "msg_date": msg_date,
            "file_unique_id": file_unique_id,
            # The words the media arrived with, so a forward can keep them
            # instead of inventing a caption from the filename (_original_caption).
            "original_caption": _message_caption(update.message),
        }

        logger.info(
            "registered current_file for user %s id=%s forward=%s size=%s",
            user_id,
            file_id,
            forward_info,
            video.file_size,
        )
        # Collect every sent file so "Apply Bulk" can run on the whole batch.
        _register_bulk_file(session, session["current_file"])
        try:
            self._persist_session(user_id)
        except Exception:
            logger.debug("Could not persist session after registering video")

        # Log to MongoDB if needed
        await self.log_media_to_db(user_id, session["current_file"])

        # An album arrives as one update per video, so show a menu only for a
        # standalone send; an album is collected and announced as a batch.
        if await self._buffer_album_item(update, context, session, user_id, "video"):
            return

        # ── Show action menu — let user choose what to do with the video ──
        await update.message.reply_text(
            f"✅ Video registered!\n📦 Size: {video.file_size // 1024 // 1024} MB\nChoose an action:",
            reply_markup=MediaMenuBuilder.get_main_menu("video"),
        )

    async def handle_audio(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Handle incoming audio files."""
        audio = update.message.audio
        user_id = update.effective_user.id

        ext = ".mp3"
        if audio.mime_type:
            ext_map = {
                "audio/mpeg": ".mp3",
                "audio/wav": ".wav",
                "audio/x-wav": ".wav",
                "audio/aac": ".aac",
                "audio/flac": ".flac",
                "audio/ogg": ".ogg",
            }
            ext = ext_map.get(audio.mime_type, ".mp3")

        # Prefer the sender's own filename, then the audio title, and only then a
        # generated name — so the delivered audio keeps the original name.
        _audio_original = (getattr(audio, "file_name", None) or "").strip()
        if _audio_original:
            default_name = _audio_original
        elif audio.title:
            default_name = audio.title if os.path.splitext(audio.title)[1] else f"{audio.title}{ext}"
        else:
            # UTC, so the name does not shift with the host's zone.
            default_name = f"audio_{datetime.now(UTC).strftime('%Y%m%d_%H%M%S')}{ext}"
        final_name = default_name
        thumb = None
        try:
            if user_settings:
                s = user_settings.get_user_settings(user_id)
                final_name = final_name.strip()
                if not os.path.splitext(final_name)[1]:
                    final_name += ext
                final_name = f"{s.get('prefix') or ''}{final_name}{s.get('suffix') or ''}"
                if s.get("save_thumbnail") and s.get("default_thumbnail"):
                    thumb = s.get("default_thumbnail")
        except Exception:
            logger.exception("Failed to apply user settings to audio name")

        # Capture forward metadata when available (useful for userbot fallback)
        forward_info = None
        try:
            fch = getattr(update.message, "forward_from_chat", None)
            f_msg_id = getattr(update.message, "forward_from_message_id", None)
            if fch or f_msg_id:
                tmp = {}
                if fch:
                    tmp["chat_id"] = getattr(fch, "id", None) or getattr(fch, "username", None)
                if f_msg_id:
                    tmp["message_id"] = f_msg_id
                forward_info = tmp
        except Exception:
            forward_info = None

        msg_date = None
        try:
            if getattr(update, "message", None) and getattr(update.message, "date", None):
                msg_date = update.message.date.isoformat()
        except Exception:
            msg_date = None

        file_unique_id = getattr(audio, "file_unique_id", None)

        session["current_file"] = {
            "path": None,
            "type": "audio",
            "id": audio.file_id,
            "size": audio.file_size,
            "name": final_name,
            "source_name": _audio_original or default_name,
            "thumbnail": thumb,
            "forward": forward_info,
            "chat_id": getattr(update.message, "chat", None) and getattr(update.message.chat, "id", None),
            "msg_id": getattr(update.message, "message_id", None),
            "msg_date": msg_date,
            "file_unique_id": file_unique_id,
            # The words the media arrived with, so a forward can keep them
            # instead of inventing a caption from the filename (_original_caption).
            "original_caption": _message_caption(update.message),
        }

        # Collect every sent file so "Apply Bulk" can run on the whole batch.
        _register_bulk_file(session, session["current_file"])
        try:
            self._persist_session(user_id)
        except Exception:
            logger.debug("Could not persist session after registering audio")

        logger.info(
            "registered current_file for user %s id=%s forward=%s size=%s",
            user_id,
            audio.file_id,
            forward_info,
            audio.file_size,
        )

        # An album arrives as one update per track: collect it instead of
        # showing a menu per track.
        if await self._buffer_album_item(update, context, session, user_id, "audio"):
            return

        # A pending Add Audio operation already has its video; keep that flow
        # visible instead of making the user navigate away to another menu.
        if context.user_data.get("_add_audio_video_target"):
            await update.message.reply_text(
                f"✅ Audio registered: {final_name}\nOpen Video Tools and press Add Audio to attach it.",
                reply_markup=MediaMenuBuilder.get_video_tools_menu(),
            )
        else:
            await update.message.reply_text(
                f"✅ Audio registered!\n🎵 {audio.title or 'Unknown title'}\nChoose an action:",
                reply_markup=MediaMenuBuilder.get_main_menu("audio"),
            )

    async def _apply_subtitle_file(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        document,
        file_ext: str,
        *,
        burn: bool,
    ) -> None:
        """Attach a subtitle file to the session's video, the way every button does.

        Media registration is lazy, so a video the user has *just* sent has no
        local copy and nothing in storage yet. This path used to resolve the
        media directly and answer "File not available on disk." for exactly that
        case - the file the user had just sent. It now asks the shared guard for
        the bytes (``_ensure_local_media``), the same step the trimmer, the
        splitter and every other action takes: a stored object is reused before
        Telegram is touched, and a fresh upload is fetched through whichever pipe
        can carry it (the Bot API for a small media, the userbot/pipeline for a
        large one, one ranged read when it already lives in the bucket).

        The subtitle bytes are then validated (an extension is only a claim), and
        the merge hardcodes the text into the picture - one MP4 with the subtitles
        in it, the same result the ``🔥 Burn Subtitles`` button produces, because
        both buttons exist to end with a single self-contained video.

        The result is delivered through the same helpers as its sibling buttons -
        cached token first, the user's upload preference, and the userbot for
        anything over the Bot API's ceiling - instead of a bare ``send_document``
        that left a large result undeliverable.
        """
        message = getattr(update, "message", None)
        user_id = update.effective_user.id if update.effective_user else None

        async def notify(text: str, **kwargs) -> None:
            if message is not None:
                await message.reply_text(text, **kwargs)
            else:
                await context.bot.send_message(update.effective_chat.id, text, **kwargs)

        current = session.get("current_file")
        if not current or current.get("type") != "video":
            await notify("❌ No video available in session to apply subtitles.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        await notify("📥 Downloading subtitle file...")
        file = await context.bot.get_file(document.file_id)
        input_dir = getattr(config, "INPUT_PATH", "storage/input") if config else "storage/input"
        with contextlib.suppress(OSError):
            os.makedirs(input_dir, exist_ok=True)
        subtitle_path = os.path.join(input_dir, f"{user_id}_{document.file_id}{file_ext}")
        await file.download_to_drive(subtitle_path)

        try:
            # Never hand ffmpeg a file that only *claims* to be a subtitle: the
            # extension arrives from Telegram, so the bytes are checked before
            # the merge. A bad file keeps the prompt armed, so a resend costs one
            # message rather than restarting the whole flow.
            subtitle_ok, reason = _validate_subtitle_file(subtitle_path, file_ext)
            if not subtitle_ok:
                context.user_data["awaiting_burn_subtitle" if burn else "awaiting_subtitle_file"] = True
                await notify(
                    f"❌ That file is not a usable subtitle: {reason}.\n"
                    f"Send a valid {file_ext} subtitle file and I'll try again."
                )
                return

            ok, reason = await self._burn_subtitle_into_current(
                update, context, session, current, subtitle_path, notify=notify
            )
            if ok:
                await notify("✅ Subtitles applied.")
            else:
                await notify(f"❌ Failed to apply subtitles ({reason}). See logs for details.")
        finally:
            with contextlib.suppress(OSError):
                os.remove(subtitle_path)

    async def _burn_subtitle_into_current(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        current: dict,
        subtitle_path: str,
        *,
        notify,
    ) -> tuple[bool, str]:
        """Merge ``subtitle_path`` into the session's video and deliver one MP4.

        The shared half of both subtitle flows - the single-file buttons and the
        batch run - so a batch cannot merge differently from a one-off. It makes
        the video's bytes available through the same guard every button uses, runs
        the burn, and delivers the result the way its sibling buttons do (cached
        token, the user's upload preference, the userbot over the Bot API's
        ceiling). Returns ``(ok, reason)``.
        """
        user_id = update.effective_user.id if update.effective_user else None

        session["current_file"] = current
        try:
            await self._ensure_current_file_downloaded(
                update,
                context,
                session,
                force_refresh=True,
            )
        except Exception as exc:
            logger.exception(
                "subtitle merge: could not fetch the exact Telegram source (file_id=%s, file_unique_id=%s)",
                current.get("id") or current.get("file_id"),
                current.get("file_unique_id"),
            )
            return False, f"could not fetch the original Telegram video: {exc}"

        current = session.get("current_file") or current
        video_path = self._local_copy(current)
        if not video_path:
            return False, "the exact Telegram video was not downloaded to local disk"
        refreshed_source_path = current.get("_subtitle_refresh_path")

        logger.info(
            "subtitle merge input verified: file_id=%s file_unique_id=%s path=%s bytes=%s",
            current.get("id") or current.get("file_id"),
            current.get("file_unique_id"),
            video_path,
            os.path.getsize(video_path),
        )

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        # The subtitles are merged *into* the frames, so the delivery is always
        # one MP4: the video is re-encoded to H.264/AAC and there is no subtitle
        # stream left to select, whatever container the source arrived in.
        out_stem = os.path.splitext(os.path.basename(video_path))[0] or str(current.get("id") or "video")
        out_path = os.path.join(output_dir, f"{user_id}_subtitled_{out_stem}.mp4")

        try:
            await notify("🔧 Merging subtitles into the video (this may take a while)...")
            ok = await self.converter.burn_subtitles(video_path, subtitle_path, out_path)
            if not (ok and os.path.exists(out_path)):
                # ``burn_subtitles`` returns only a bool, but the converter kept
                # ffmpeg's own words - so a killed encode (exit -9, the OOM killer)
                # is reported as that instead of a bare "the merge failed".
                return False, getattr(self.converter, "last_ffmpeg_failure", "") or "the merge failed"

            caption = _metadata_caption(current)
            delivery_name = _video_delivery_name(current, out_path)
            upload_mode = _user_upload_mode(user_id)
            size = 0
            with contextlib.suppress(OSError):
                size = os.path.getsize(out_path)
            sent = False
            # An output over the Bot API's ceiling takes the userbot (MTProto)
            # road - the same one an over-limit split part takes.
            if size > config.BOT_API_MAX_BYTES and getattr(config, "ENABLE_USERBOT", False):
                sent = await self._send_part_via_userbot(
                    update.effective_chat.id,
                    out_path,
                    caption,
                    delivery_name,
                    False,
                    current,
                    delivery_name,
                    user_id=user_id,
                    as_document=(upload_mode == _UPLOAD_MODE_FILE),
                )
            if not sent:
                sent = bool(
                    await self._send_video_result(
                        context.bot,
                        update.effective_chat.id,
                        out_path,
                        caption=caption,
                        delivery_name=delivery_name,
                        upload_mode=upload_mode,
                    )
                )
            return (True, "") if sent else (False, "the file could not be delivered")
        finally:
            with contextlib.suppress(OSError):
                os.remove(out_path)
            if refreshed_source_path:
                with contextlib.suppress(OSError):
                    os.remove(refreshed_source_path)
                if current.get("path") == refreshed_source_path:
                    current["path"] = None
                current.pop("_subtitle_refresh_path", None)

    @staticmethod
    def _batch_videos(sess: dict | None) -> list[dict]:
        """The video entries collected for the next batch, deduped and normalised."""
        source = (sess or {}).get("bulk_list") or (sess or {}).get("merge_list") or []
        videos: list[dict] = []
        seen: set = set()
        for item in source:
            entry = _normalize_bulk_item(item)
            if entry is None:
                continue
            key = _bulk_item_key(entry)
            if key in seen:
                continue
            if entry.get("type") != "video":
                continue
            seen.add(key)
            videos.append(entry)
        return videos

    @staticmethod
    def _match_batch_subtitle(
        video: dict, subtitles: list[dict], used: set, *, videos: list[dict] | None = None
    ) -> dict | None:
        """Pick the subtitle for one video: same filename first, else send order.

        The name is the honest pairing (a batch of ``clip.mp4``/``clip.srt`` is how
        these files arrive together, and ``clip.en.srt`` pairs through the loose
        key), so a name match always wins over the order the files were sent in.

        The send-order fallback is a last resort and is skipped for a subtitle
        whose name matches a *different* video in the batch: handing that one over
        is exactly how the wrong ``.srt`` gets burned into a video, so the video
        is reported unmatched instead (pass *videos* - the whole batch - to arm
        that check). A subtitle with no usable name (``subs.srt``) is still handed
        out in order, since there is nothing to contradict.
        """
        vstem, vloose = _subtitle_name_keys((video or {}).get("name"))
        if vstem:
            for sub in subtitles:
                if sub.get("file_id") in used:
                    continue
                sstem, _ = _subtitle_name_keys(sub.get("name"))
                if sstem == vstem:
                    return sub
            if vloose and vloose != vstem:
                for sub in subtitles:
                    if sub.get("file_id") in used:
                        continue
                    sstem, sloose = _subtitle_name_keys(sub.get("name"))
                    if sstem == vloose or sloose == vloose:
                        return sub

        # Send-order fallback, minus any subtitle that names another video.
        claimed: set[str] = set()
        for other in videos or []:
            ostem, oloose = _subtitle_name_keys((other or {}).get("name"))
            if ostem and ostem == vstem:
                continue
            claimed.update(key for key in (ostem, oloose) if key)
        claimed.discard(vloose)
        for sub in subtitles:
            if sub.get("file_id") in used:
                continue
            sstem, sloose = _subtitle_name_keys(sub.get("name"))
            if sstem in claimed or sloose in claimed:
                continue
            return sub
        return None

    @staticmethod
    def _batch_subtitle_markup() -> InlineKeyboardMarkup:
        """The two buttons the collector offers: start the merge, or go back."""
        return InlineKeyboardMarkup(
            [
                [InlineKeyboardButton("▶️ Start Merge", callback_data="bulk_subtitles_start")],
                [InlineKeyboardButton("↩️ Back to Batch", callback_data="bulk_menu")],
            ]
        )

    async def _start_batch_subtitles(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE, session, query, user_id
    ) -> None:
        """Open the batch subtitle flow: ask for every .srt first, then merge."""
        sess = session or self.user_sessions.get(user_id, {})
        videos = self._batch_videos(sess)
        if not videos:
            await self.safe_edit(
                query,
                "❌ No videos collected yet.\nSend the videos first — they are collected "
                "automatically — then press 📂 Send Subtitle Files.",
            )
            return

        # One subtitle flow at a time, and a fresh list for this run. Files from a
        # previous attempt are removed rather than left on disk.
        for key in list(context.user_data.keys()):
            if key.startswith("awaiting_"):
                del context.user_data[key]
        for entry in sess.get("subtitle_files") or []:
            path = entry.get("path") if isinstance(entry, dict) else None
            if path:
                with contextlib.suppress(OSError):
                    os.remove(path)
        sess["subtitle_files"] = []
        context.user_data["awaiting_bulk_subtitles"] = True
        status_chat_id, status_message_id = _edit_target_ids(query)
        if status_chat_id is not None and status_message_id is not None:
            context.user_data["_batch_subtitle_status"] = {
                "chat_id": status_chat_id,
                "message_id": status_message_id,
            }
        with contextlib.suppress(Exception):
            self._persist_session(user_id)

        await self.safe_edit(
            query,
            f"📝 <b>Batch Subtitles</b>\n\n"
            f"{len(videos)} video(s) queued. Send or forward the subtitle files "
            f"(.srt, .ass, .vtt) — one per video. Each is matched to a video by "
            f"name first, otherwise in the order you send them.\n\n"
            f"Press ▶️ Start Merge when they are all in.",
            reply_markup=self._batch_subtitle_markup(),
            parse_mode="HTML",
        )

    def _batch_subtitle_status_query(self, context: ContextTypes.DEFAULT_TYPE):
        """Build a safe-edit target for the collector's original batch message."""
        status = context.user_data.get("_batch_subtitle_status")
        if not isinstance(status, dict):
            return None
        chat_id = status.get("chat_id")
        message_id = status.get("message_id")
        if chat_id is None or message_id is None:
            return None

        async def edit_message_text(text, **kwargs):
            return await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                **kwargs,
            )

        async def reply_text(text, **kwargs):
            return await context.bot.send_message(chat_id=chat_id, text=text, **kwargs)

        message = SimpleNamespace(
            chat=SimpleNamespace(id=chat_id),
            message_id=message_id,
            reply_text=reply_text,
        )
        return SimpleNamespace(
            message=message,
            data="bulk_subtitles",
            edit_message_text=edit_message_text,
        )

    async def _collect_batch_subtitle(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict, document, file_ext: str
    ) -> None:
        """Receive one subtitle for the pending batch run, validated before it waits."""
        message = update.message
        user_id = update.effective_user.id if update.effective_user else None

        input_dir = getattr(config, "INPUT_PATH", "storage/input") if config else "storage/input"
        with contextlib.suppress(OSError):
            os.makedirs(input_dir, exist_ok=True)
        subtitle_path = os.path.join(input_dir, f"{user_id}_{document.file_id}{file_ext}")
        file = await context.bot.get_file(document.file_id)
        await file.download_to_drive(subtitle_path)

        ok, reason = _validate_subtitle_file(subtitle_path, file_ext)
        if not ok:
            with contextlib.suppress(OSError):
                os.remove(subtitle_path)
            await message.reply_text(
                f"❌ That file is not a usable subtitle: {reason}.\n"
                f"Send a valid {file_ext} file and I'll keep collecting.",
                reply_markup=self._batch_subtitle_markup(),
            )
            return

        entries = session.setdefault("subtitle_files", [])
        if any(isinstance(e, dict) and e.get("file_id") == document.file_id for e in entries):
            with contextlib.suppress(OSError):
                os.remove(subtitle_path)
            await message.reply_text("ℹ️ That subtitle is already queued.", reply_markup=self._batch_subtitle_markup())
            return
        if len(entries) >= _BULK_LIST_LIMIT:
            with contextlib.suppress(OSError):
                os.remove(subtitle_path)
            await message.reply_text(
                f"⚠️ The subtitle list is full ({_BULK_LIST_LIMIT}). Press ▶️ Start Merge to run what is queued.",
                reply_markup=self._batch_subtitle_markup(),
            )
            return

        _name = (document.file_name or f"subtitle{file_ext}").strip()
        entries.append(
            {
                "file_id": document.file_id,
                "name": _name,
                "path": subtitle_path,
                "ext": file_ext,
                "size": getattr(document, "file_size", None),
            }
        )
        with contextlib.suppress(Exception):
            self._persist_session(user_id)

        videos_queued = len(self._batch_videos(session))
        received = len(entries)
        subtitle_word = "file" if received == 1 else "files"
        video_word = "video" if videos_queued == 1 else "videos"
        confirmation = (
            f"✅ <b>{received} subtitle {subtitle_word} received successfully.</b>\n"
            f"🎬 {videos_queued} {video_word} queued. "
            "Send any remaining subtitles, or press ▶️ Start Merge when ready."
        )
        if received >= videos_queued:
            confirmation = (
                f"✅ <b>All {received} subtitle {subtitle_word} received successfully.</b>\n"
                f"🎬 {videos_queued} {video_word} queued. Press ▶️ Start Merge when ready."
            )
        status_query = self._batch_subtitle_status_query(context)
        if status_query is not None:
            await self.safe_edit(
                status_query,
                confirmation,
                reply_markup=self._batch_subtitle_markup(),
                parse_mode="HTML",
            )
        else:
            logger.warning("batch subtitles: status message unavailable for user %s", user_id)
            await message.reply_text(
                confirmation,
                reply_markup=self._batch_subtitle_markup(),
                parse_mode="HTML",
            )

    async def _run_batch_subtitles(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE, session, query, user_id
    ) -> None:
        """Merge the queued subtitles into the batch, one video at a time.

        The run is strictly sequential on purpose: one fetch, one burn, one
        delivery at a time, with a single progress message that becomes the
        summary - the same shape every other batch has. Each video's merge goes
        through :meth:`_burn_subtitle_into_current`, so the fetch/validate/burn/
        deliver rules are the single-file ones.
        """
        sess = session or self.user_sessions.get(user_id, {})
        videos = self._batch_videos(sess)
        subtitles = [e for e in (sess.get("subtitle_files") or []) if isinstance(e, dict) and e.get("file_id")]
        if not videos:
            await self.safe_edit(query, "❌ No videos collected. Send the videos first, then retry.")
            return
        if not subtitles:
            await self.safe_edit(query, "❌ No subtitle files received yet. Send the .srt/.ass/.vtt files first.")
            return

        context.user_data.pop("awaiting_bulk_subtitles", None)

        try:
            _started = float(sess.get("_bulk_subtitles_started_at") or 0)
        except (TypeError, ValueError):
            _started = 0
        if _started and (time.time() - _started) < _BULK_APPLY_GUARD_SECONDS:
            await self.safe_edit(query, "⏳ A subtitle merge is already running for your account.")
            return
        sess["_bulk_subtitles_started_at"] = time.time()

        if not await self._check_conversion_quota(update, context):
            sess.pop("_bulk_subtitles_started_at", None)
            return

        total = len(videos)
        used: set = set()
        results: list[tuple[str, str]] = []
        merged = failed = unmatched = 0

        for index, video in enumerate(videos, start=1):
            label = _bulk_display_name(video)
            # The whole batch is passed so the matcher can refuse to hand a
            # subtitle to a video it was not named for.
            sub = self._match_batch_subtitle(video, subtitles, used, videos=videos)
            if sub is None:
                unmatched += 1
                results.append((label, "⏭️ no matching subtitle"))
                continue
            used.add(sub["file_id"])
            sub_path = sub.get("path")
            if not sub_path or not os.path.exists(sub_path):
                failed += 1
                results.append((label, "❌ subtitle file missing"))
                continue

            sess["current_file"] = video

            async def notify(text: str, _index=index, _label=label, **kwargs) -> None:
                with contextlib.suppress(Exception):
                    await self.safe_edit(
                        query,
                        f"📝 <b>Batch Subtitles</b> — {_index}/{total}\n🎬 {_label}\n{text}",
                        parse_mode="HTML",
                    )

            try:
                ok, reason = await self._burn_subtitle_into_current(
                    update, context, sess, video, sub_path, notify=notify
                )
            except Exception as exc:
                logger.exception("batch subtitles: merge failed for %s", label)
                ok, reason = False, _bulk_failure_reason(exc)
            if ok:
                merged += 1
                results.append((label, "✅ merged"))
            else:
                failed += 1
                results.append((label, f"❌ {reason}"))

        # The progress message becomes the summary, exactly like Apply Bulk.
        head = f"📝 <b>Batch Subtitles</b> — {merged}/{total} merged"
        if unmatched:
            head += f"\n⚠️ {unmatched} video(s) had no matching subtitle."
        if failed:
            head += f"\n❗ {failed} video(s) failed."
        if results:
            _lines = [f"• {name} → {status}" for name, status in results[:_BULK_SUMMARY_MAX_LINES]]
            if len(results) > _BULK_SUMMARY_MAX_LINES:
                _lines.append(f"… +{len(results) - _BULK_SUMMARY_MAX_LINES} more")
            head += "\n\n🗂 Per-file:\n" + "\n".join(_lines)
        with contextlib.suppress(Exception):
            await self.safe_edit(query, head, reply_markup=None, parse_mode="HTML")

        # The run consumed both lists, the way a successful Apply Bulk clears its
        # own; the local subtitle files go with them.
        for entry in subtitles:
            with contextlib.suppress(OSError):
                os.remove(entry.get("path") or "")
        sess["bulk_list"] = []
        sess.pop("merge_list", None)
        sess.pop("subtitle_files", None)
        sess.pop("_bulk_subtitles_started_at", None)
        with contextlib.suppress(Exception):
            self._persist_session(user_id)
        context.user_data.pop("_batch_subtitle_status", None)

    async def handle_document(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Handle document files (could be video/audio)."""
        document = update.message.document
        user_id = update.effective_user.id

        # Check file extension
        file_name = document.file_name or f"file_{document.file_id}"
        file_ext = os.path.splitext(file_name)[1].lower()

        # If the user was asked to send a subtitle file, handle specially
        awaiting_sub = context.user_data.pop("awaiting_subtitle_file", False)
        awaiting_burn = context.user_data.pop("awaiting_burn_subtitle", False)
        # The batch collector stays armed across several uploads, so it is read
        # rather than popped: every subtitle sent joins the same run.
        awaiting_bulk_sub = context.user_data.get("awaiting_bulk_subtitles", False)

        subtitle_exts = {".srt", ".ass", ".vtt"}
        if (awaiting_sub or awaiting_burn or awaiting_bulk_sub) and file_ext in subtitle_exts:
            if awaiting_bulk_sub and not (awaiting_sub or awaiting_burn):
                await self._collect_batch_subtitle(update, context, session, document, file_ext)
                return
            await self._apply_subtitle_file(update, context, session, document, file_ext, burn=awaiting_burn)
            return

        # A .zip is not a media file. Rather than reject it as an unknown
        # document, expand it and let the media inside join the batch.
        if is_archive(file_name):
            await self.handle_archive_document(update, context, session, document, user_id, file_name)
            return

        # Determine file type. An image is checked *first*: a photo sent
        # uncompressed arrives as a document, and the media lists below carry no
        # image extension - so the branch that queues it as a photo sat behind a
        # rejection it could never pass, and a photo sent this way was answered
        # "unsupported file format" instead of joining the batch.
        if file_ext in _IMAGE_EXTS:
            file_type = "photo"
        elif file_ext in self.converter.supported_formats["video"]:
            file_type = "video"
        elif file_ext in self.converter.supported_formats["audio"]:
            file_type = "audio"
        else:
            await update.message.reply_text(
                f"❌ Unsupported file format: {file_ext}\n"
                f"Supported formats:\n"
                f"Video: {', '.join(self.converter.supported_formats['video'][:5])}\n"
                f"Audio: {', '.join(self.converter.supported_formats['audio'][:5])}"
            )
            return

        # Check file size (if provided) to avoid calling get_file on huge files
        try:
            max_size = int(MAX_FILE_SIZE)
        except Exception:
            max_size = 4 * 1024**3

        doc_size = getattr(document, "file_size", None)
        if doc_size and doc_size > max_size:
            await update.message.reply_text(
                f"❌ File too large ({doc_size // 1024 // 1024} MB). "
                f"Maximum allowed is {max_size // 1024 // 1024} MB.\n"
                "For large files please provide a direct download URL or use the web upload endpoint."
            )
            return

        # For subtitle flows we still need to download immediately (handled above).
        # Otherwise register the document lazily and show the menu.
        final_name = file_name
        thumb = None
        try:
            if user_settings:
                s = user_settings.get_user_settings(user_id)
                final_name = final_name.strip()
                if not os.path.splitext(final_name)[1] and file_ext:
                    final_name += file_ext
                final_name = f"{s.get('prefix') or ''}{final_name}{s.get('suffix') or ''}"
                if s.get("save_thumbnail") and s.get("default_thumbnail"):
                    thumb = s.get("default_thumbnail")
        except Exception:
            logger.exception("Failed to apply user settings to document name")

        # Capture forward metadata when available (useful for userbot fallback)
        forward_info = None
        try:
            fch = getattr(update.message, "forward_from_chat", None)
            f_msg_id = getattr(update.message, "forward_from_message_id", None)
            if fch or f_msg_id:
                tmp = {}
                if fch:
                    tmp["chat_id"] = getattr(fch, "id", None) or getattr(fch, "username", None)
                if f_msg_id:
                    tmp["message_id"] = f_msg_id
                forward_info = tmp
        except Exception:
            forward_info = None

        msg_date = None
        try:
            if getattr(update, "message", None) and getattr(update.message, "date", None):
                msg_date = update.message.date.isoformat()
        except Exception:
            msg_date = None

        # document may be a photo, file or other; attempt to extract unique id
        file_unique_id = None
        try:
            if getattr(document, "file_unique_id", None):
                file_unique_id = document.file_unique_id
            else:
                # photos stored in message.photo list
                photos = getattr(update.message, "photo", None)
                if photos:
                    file_unique_id = getattr(photos[-1], "file_unique_id", None)
        except Exception:
            file_unique_id = None

        session["current_file"] = {
            "path": None,
            "type": file_type,
            "id": document.file_id,
            "size": document.file_size,
            "name": final_name,
            "source_name": file_name,
            "thumbnail": thumb,
            "forward": forward_info,
            "chat_id": getattr(update.message, "chat", None) and getattr(update.message.chat, "id", None),
            "msg_id": getattr(update.message, "message_id", None),
            "msg_date": msg_date,
            "file_unique_id": file_unique_id,
            # The words the media arrived with, so a forward can keep them
            # instead of inventing a caption from the filename (_original_caption).
            "original_caption": _message_caption(update.message),
        }

        # Collect every sent file so "Apply Bulk" can run on the whole batch.
        # A photo sent uncompressed arrives as a document; queue it as a photo so
        # it joins the slideshow instead of being handled as a generic file.
        if file_ext in _IMAGE_EXTS:
            _register_bulk_file(session, {**session["current_file"], "type": "photo"})
        else:
            _register_bulk_file(session, session["current_file"])
        try:
            self._persist_session(user_id)
        except Exception:
            logger.debug("Could not persist session after registering document")

        logger.info(
            "registered current_file for user %s id=%s forward=%s size=%s",
            user_id,
            document.file_id,
            forward_info,
            document.file_size,
        )

        # An album arrives as one update per file: collect it instead of showing
        # a menu per file.
        if await self._buffer_album_item(update, context, session, user_id, file_type):
            return

        # ── Show action menu — let user choose what to do with the file ──
        await update.message.reply_text(
            f"✅ {file_type.capitalize()} registered!\n📁 {file_name}\nChoose an action:",
            reply_markup=MediaMenuBuilder.get_main_menu(file_type),
        )

    async def _trim_current_media(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        current_file: dict,
        start_time: str,
        end_time: str,
    ) -> None:
        """Trim ``current_file`` between two times and deliver the result.

        Shared by the Trimmer menu (Trimmer 1 & 2) and the audio-tools Trim
        button so both behave identically: the output container follows the
        source type (audio in -> audio out, not a hard-coded ``.mp4``), the
        times are normalized to ``HH:MM:SS`` so ``MM:SS`` and plain-seconds
        input also work, and every outcome - including the failure reason - is
        reported instead of failing silently.

        A media-cache repeat has no local copy but does have an ``input_key``:
        that path queues the object-storage ``trim`` worker job rather than
        pulling the media back over Pyrogram, so a repeat never re-downloads
        what the first run already streamed to storage.
        """
        message = getattr(update, "message", None)

        async def notify(text: str, **kwargs) -> None:
            if message is not None:
                await message.reply_text(text, **kwargs)
            else:
                await context.bot.send_message(update.effective_chat.id, text, **kwargs)

        if not current_file:
            await notify("❌ No file available to trim. Send a file first.")
            return

        try:
            start_s = _parse_time_to_seconds(start_time)
            end_s = _parse_time_to_seconds(end_time)
        except ValueError as exc:
            await notify(f"❌ {exc}")
            return

        if end_s <= start_s:
            await notify("❌ End time must be after the start time. Please restart the trimmer.")
            return

        # The ffmpeg trim helper only understands HH:MM:SS, so normalize both
        # endpoints before they reach it.
        start_norm = _format_seconds_to_hhmmss(start_s)
        end_norm = _format_seconds_to_hhmmss(end_s)

        # Checked before either branch so a stored-object repeat is metered the
        # same way a local trim is.
        if not await self._check_conversion_quota(update, context):
            return

        is_audio = current_file.get("type") == "audio"
        ext = os.path.splitext(current_file.get("name") or "")[1].lower()
        supported = self.converter.supported_formats.get("audio" if is_audio else "video") or ()
        if ext not in supported:
            ext = ".mp3" if is_audio else ".mp4"

        output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_base, exist_ok=True)
        output_path = os.path.join(output_base, f"{current_file['id']}_trimmed{ext}")

        _stem = os.path.splitext(os.path.basename(current_file.get("name") or ""))[0] or str(
            current_file.get("id") or "media"
        )
        delivery_name = (
            _audio_delivery_name(current_file.get("name"), current_file.get("id"), extension=ext)
            if is_audio
            else f"{_stem}_trimmed{ext}"
        )

        # A job already running for this media is not the one this fetch may
        # queue: cancel it so it cannot deliver a stale result of its own.
        if current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "trim", update.effective_user.id)

        # Declared before the fetch: a source past the Bot API ceiling is then
        # fetched and trimmed in one pipeline job. Trim's work is its start/end
        # pair, so those travel as job fields rather than ffmpeg arguments.
        _declare_pipeline_conversion(
            current_file,
            ffmpeg_args=None,
            output_ext=ext,
            conversion_type="trim",
            caption=_metadata_caption(current_file),
            extra={"start_time": start_norm, "end_time": end_norm, "output_filename": delivery_name},
        )
        session["current_file"] = current_file

        # Lazy-download: a media-cache repeat has no local copy yet, and the
        # trim used to dead-end on those with "No file available to trim".
        current_file, _pipeline_notice = await self._ensure_local_media(
            update, context, session, current_file, notify=notify
        )
        if current_file is None:
            return
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            await self._watch_pipeline_job(
                update,
                context,
                _pipeline_job_id,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the trimmed file when ready.",
                message=message,
                notice=_pipeline_notice,
            )
            return

        local_input = self._local_copy(current_file)
        if not (local_input and os.path.exists(local_input)):
            # ── No local copy: serve the repeat from the object it already lives
            #    in. ``input_key`` is the S3/MinIO object the first run streamed
            #    to storage (or its probe header); the worker reads it from there
            #    (or the shared source cache) instead of a new Pyrogram download.
            queued = await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=output_path,
                ffmpeg_args=None,
                output_ext=ext,
                job_type="trim",
                caption=_metadata_caption(current_file),
                notify=notify,
                extra={
                    "start_time": start_norm,
                    "end_time": end_norm,
                    "output_filename": delivery_name,
                },
            )
            if not queued:
                await notify("❌ File is no longer available to trim. Send it again.")
            return

        await notify(f"✂️ Trimming from {start_norm} to {end_norm}...")

        # trim_video delegates to the shared trim_media implementation, which
        # stream-copies either container, so it is safe for audio too.
        success = await self.converter.trim_video(local_input, output_path, start_norm, end_norm)

        if not (success and os.path.exists(output_path)):
            await notify("❌ Failed to trim media. Check that the times are within the file duration and try again.")
            return

        # The trim's own delivery, tiers and all: an over-limit trimmed export
        # used to be handed to the Bot API with no ceiling check, which is the same
        # "failed after the encode" shape the fade had.
        _trim_name = delivery_name if is_audio else _video_delivery_name(current_file, output_path)
        try:
            delivered = await self._deliver_inline_result(
                update,
                context,
                output_path,
                current_file,
                kind="audio" if is_audio else "video",
                delivery_name=_trim_name,
                caption=_metadata_caption(current_file),
                notify=notify,
            )
            if delivered:
                await notify(f"✅ Trim complete ({start_norm} → {end_norm}).")
        finally:
            with contextlib.suppress(OSError):
                os.remove(output_path)

    async def _apply_fade(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        fade_in: float = 0.0,
        fade_out: float = 0.0,
    ):
        """Apply audio fade-in and/or fade-out to the current file.

        A media-cache repeat has no local copy but does have an ``input_key``:
        that path queues a ``fade`` worker job instead of failing with "File not
        found on disk". The worker owns the duration probe a fade-out needs,
        because it is the side that can see the resolved source.
        """
        query = getattr(update, "callback_query", None)
        if query is None:
            return

        current_file = session.get("current_file") if session else None
        if not current_file:
            await self.safe_edit(
                query,
                "❌ No file registered. Send a media file first.",
                reply_markup=MediaMenuBuilder.get_back_button(),
            )
            return

        if not await self._check_conversion_quota(update, context):
            return

        is_audio = current_file.get("type") == "audio"
        ext = os.path.splitext(current_file.get("name") or "")[1].lower()
        supported = self.converter.supported_formats.get("audio" if is_audio else "video") or ()
        if ext not in supported:
            ext = ".mp3" if is_audio else ".mp4"

        _stem = os.path.splitext(os.path.basename(current_file.get("name") or ""))[0] or str(
            current_file.get("id") or "media"
        )
        delivery_name = (
            _audio_delivery_name(current_file.get("name"), current_file.get("id"), extension=ext)
            if is_audio
            else f"{_stem}_faded{ext}"
        )

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file.get('id', 'unknown')}_faded{ext}")

        await self.safe_edit(query, "📈 Applying fade effect...", reply_markup=MediaMenuBuilder.get_back_button())

        # A job already running for this media is not the one this fetch may
        # queue: cancel it so it cannot deliver a stale result of its own.
        if current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "fade", update.effective_user.id)

        # Declared before the fetch: a source past the Bot API ceiling is fetched
        # and faded in one pipeline job. The fade's work is its in/out pair, so
        # those travel as job fields rather than ffmpeg arguments.
        _declare_pipeline_conversion(
            current_file,
            ffmpeg_args=None,
            output_ext=ext,
            conversion_type="fade",
            caption=_metadata_caption(current_file),
            extra={"fade_in": fade_in, "fade_out": fade_out, "output_filename": delivery_name},
        )
        session["current_file"] = current_file

        current_file, _pipeline_notice = await self._ensure_local_media(
            update, context, session, current_file, query=query
        )
        if current_file is None:
            return
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            await self._watch_pipeline_job(
                update,
                context,
                _pipeline_job_id,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the faded file when ready.",
                query=query,
                notice=_pipeline_notice,
            )
            return

        input_path = self._local_copy(current_file)
        if not (input_path and os.path.exists(input_path)):
            # ── No local copy: apply the fade from the stored object. The worker
            #    probes the duration for a fade-out from the source it resolves,
            #    so no repeat has to come back over Pyrogram.
            queued = await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=output_path,
                ffmpeg_args=None,
                output_ext=ext,
                job_type="fade",
                caption=_metadata_caption(current_file),
                query=query,
                extra={
                    "fade_in": fade_in,
                    "fade_out": fade_out,
                    "output_filename": delivery_name,
                },
            )
            if not queued:
                await self.safe_edit(
                    query,
                    "❌ File is no longer available to fade. Send it again.",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )
            return

        success = await self.converter.apply_fade(input_path, output_path, fade_in, fade_out)
        if success and os.path.exists(output_path):
            current_file["path"] = output_path
            await self.safe_edit(
                query, "✅ Fade applied! Sending file...", reply_markup=MediaMenuBuilder.get_back_button()
            )
            # The faded export used to be a bare ``send_document``: no caption, no
            # probed metadata and - the part that hurt - no size tier, so an
            # over-limit video failed *after* the encode and read as a broken
            # button. It goes out the way every other result does now, audio as
            # streamable audio and video through the streamed delivery, with the
            # userbot carrying anything over the Bot API's ceiling.
            await self._deliver_inline_result(
                update,
                context,
                output_path,
                current_file,
                kind="audio" if is_audio else "video",
                delivery_name=(delivery_name if is_audio else _video_delivery_name(current_file, output_path)),
                caption=_metadata_caption(current_file),
                notify=lambda text: self.safe_edit(query, text, reply_markup=MediaMenuBuilder.get_back_button()),
            )
            return

        await self.safe_edit(query, "❌ Failed to apply fade effect.", reply_markup=MediaMenuBuilder.get_back_button())

    async def callback_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle all callback queries with enhanced features."""
        query = update.callback_query
        logger.info(
            "Callback received: user=%s data=%s message_id=%s",
            getattr(update.effective_user, "id", None),
            getattr(query, "data", None),
            getattr(getattr(query, "message", None), "message_id", None),
        )
        # Defensive: ensure we have a callback_query
        if query is None:
            logger.warning("callback_handler called without callback_query")
            # Log and persist this event
            await self._log_bad_callback(
                "missing_query",
                None,
                getattr(update.effective_user, "id", None),
                getattr(update.effective_chat, "id", None),
                None,
            )
            return
        await query.answer()

        user_id = update.effective_user.id
        data = query.data

        # Validate callback payload
        if not isinstance(data, str):
            with contextlib.suppress(BadRequest):
                await query.answer()
            await self.safe_edit(query, "⚠️ Invalid button payload.")
            # Log the shape of the payload, not the payload itself: callback data
            # is tied to a user and would land in the shared log store unmasked.
            # `_log_bad_callback` below already persists the value for diagnosis.
            logger.warning("Invalid callback data type: %s", type(data).__name__)
            # Persist bad callback event
            await self._log_bad_callback(
                "invalid_payload",
                data,
                user_id,
                getattr(update.effective_chat, "id", None),
                getattr(getattr(query, "message", None), "message_id", None),
            )
            return
        # Accept older/alternate callback names from `MediaMenuBuilder` by mapping
        # them to the canonical names expected by this handler. This keeps
        # `utils/keyboard_utils.py` unchanged while ensuring callbacks are handled.
        aliases = {
            # Main/menu aliases
            "video_tools": "menu_video",
            "back_to_main": "menu_main",
            "media_info": "info",
            "send_file": "menu_main",
            "help": "menu_main",
            "quick_start": "menu_main",
            # Conversion / format aliases
            "convert_audio": "convert_format_menu",
            "convert_video": "convert_format_menu",
            "audio_mp3": "format_mp3",
            "audio_wav": "format_wav",
            "audio_aac": "format_aac",
            "audio_flac": "format_flac",
            "audio_ogg": "format_ogg",
            "audio_m4a": "format_m4a",
            # Merge aliases
            "merge_audio": "merge_audios_menu",
            "merge_start": "merge_videos_start",
            # individual merge menu actions are handled via UI flow; map sensible
            "merge_add": "merge_add",
            "merge_view": "merge_view",
            "merge_clear": "merge_clear",
            # Resolution presets: map explicit WxH to handler-friendly keys
            "res_3840_2160": "res_4k",
            "res_1920_1080": "res_1080",
            "res_1280_720": "res_720",
            "res_854_480": "res_480",
            "res_640_360": "res_360",
            # Screenshot menu differences
            "screenshot_grid_3": "screenshot_9grid",
            "screenshot_grid_4": "screenshot_multiple",
            # Extraction aliases (see MediaMenuBuilder.get_extraction_menu)
            "extract_audio_only": "extract_audio",
            "extract_video_only": "extract_video",
            "extract_all": "extract_all_streams",
            # Misc small mappings
            "add_audio": "merge_av_menu",
            # UI-friendly names mapping to canonical handler keys
            "thumbnail_grid": "thumbnail_grid",
            "thumbnail_extractor": "thumbnail_grid",
            "caption_editor": "caption_editor",
            "media_forwarder": "media_forwarder",
            "stream_remover": "remove_audio",
            "stream_extractor": "extract_streams",
            "video_splitter": "video_splitter",
            "manual_shots": "screenshot_custom",
            "video_to_audio": "convert_mp3",
            "subtitle_merger": "add_subtitles",
            "video_renamer": "video_renamer",
            "video_converter": "convert_format_menu",
            # Fade aliases
            "fade_in": "fade_in",
            "fade_out": "fade_out",
            "fade_both": "fade_both",
        }

        # Remap data if an alias exists
        data = aliases.get(data, data)

        _progress_finished = None
        _progress_watch_task = None
        _progress_outcome = None
        if self._callback_needs_inline_progress(data):
            _progress_finished = asyncio.Event()
            _progress_outcome = {"status": "done", "message": "Operation finished"}
            operation_task = asyncio.current_task()
            if operation_task is not None:
                _progress_watch_task = asyncio.create_task(
                    self._watch_inline_callback_progress(
                        update,
                        context,
                        data,
                        operation_task,
                        _progress_finished,
                        _progress_outcome,
                    )
                )

        # Wrap handler dispatch in try/except to catch unexpected errors
        # Import canonical callback names for comparison when needed
        # canonical callback names (if ever needed) are provided by `utils.callbacks`.
        # We don't import them here to avoid unused-name noise from linters.
        # Claimed inside the try, released in the finally below: a claim has to
        # survive every early return in between, and a press that raises on the way
        # must not leave the action locked.
        _inline_key: str | None = None
        _inline_session = None
        try:
            # Map video bitrate shortcuts to generic bitrate handler
            if isinstance(data, str) and data.startswith("vbitrate_"):
                data = "bitrate_" + data.split("_", 1)[1]

            # Ensure session exists
            if user_id not in self.user_sessions:
                # Try to load persisted session (useful when running multiple workers)
                persisted = await self._load_persisted_session(user_id)
                if persisted:
                    # If the persisted apply guard is older than the guard window,
                    # treat it as expired and clear it to avoid a stale lock.
                    _persisted_guard = persisted.get("_bulk_apply_started_at")
                    if _persisted_guard:
                        try:
                            _guard_age = time.time() - float(_persisted_guard)
                            if _guard_age >= _BULK_APPLY_GUARD_SECONDS:
                                _persisted_guard = None
                        except (TypeError, ValueError):
                            _persisted_guard = None
                    self.user_sessions[user_id] = {
                        "files": {},
                        "current_file": persisted.get("current_file"),
                        "merge_list": persisted.get("merge_list", []),
                        "bulk_list": persisted.get("bulk_list", []),
                        "video_merge_selection": persisted.get("video_merge_selection", []),
                        "audio_merge_selection": persisted.get("audio_merge_selection", []),
                        "_bulk_apply_started_at": _persisted_guard,
                    }
                else:
                    self.user_sessions[user_id] = {"files": {}, "current_file": None}

            session = self.user_sessions[user_id]
            current_file = session.get("current_file")

            # ── Idempotency for the in-process actions ──
            # Fade, trim, normalize, bitrate and merge-audio all encode here into
            # one fixed output path and then remove it once sent. A second press
            # while the first is still running overlaps it, and whichever finishes
            # first deletes the file the other is about to send - the same guard
            # shape the batch runs use (``_bulk_apply_started_at``).
            _inline_key = _inline_op_key(data)
            if _inline_key is not None:
                _inline_session = session
                if not self._claim_inline_op(session, _inline_key):
                    await self.safe_edit(
                        query,
                        f"⏳ {_inline_key.replace('_', ' ').title()} is already running for your account — "
                        "wait for it to finish before starting it again.",
                    )
                    return

            # Main menu navigation
            if data == "menu_main":
                await self.safe_edit(
                    query,
                    "🎬 **Media Conversion Bot**\nSelect a category:",
                    reply_markup=MediaMenuBuilder.get_main_menu(current_file["type"] if current_file else None),
                )

            elif data == "menu_video":
                await self.safe_edit(
                    query,
                    "🎬 **Video Tools**\nChoose an action:",
                    reply_markup=MediaMenuBuilder.get_video_tools_menu(),
                )

            elif data == "menu_audio":
                await self.safe_edit(
                    query,
                    "🎧 **Audio Tools**\nChoose an action:",
                    reply_markup=MediaMenuBuilder.get_audio_tools_menu(),
                )

            # Video tools
            elif data == "convert_mp3":
                # Let the user pick the MP3 quality before extracting audio.
                await self.show_mp3_quality_menu(update, context, session)

            elif isinstance(data, str) and data.startswith("mp3q_"):
                quality = data.split("_", 1)[1]
                if quality == "custom":
                    await self.safe_edit(query, "✏️ Send the MP3 bitrate (32k-320k, e.g. 128k):")
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_mp3_bitrate"] = True
                    return
                await self.convert_to_mp3(update, context, session, bitrate=quality)

            elif data == "compress_menu":
                # The user's stored quality is marked "(default)": this menu still
                # applies whatever is picked here to this file only.
                await self.safe_edit(
                    query,
                    "📉 **Compression Options**\nSelect quality preset:",
                    reply_markup=MediaMenuBuilder.get_compression_menu(_user_compress_crf(user_id)),
                )

            elif isinstance(data, str) and data.startswith("compress_"):
                crf = data.split("_")[1]
                await self.compress_video(update, context, session, crf)

            elif data == "trim_video":
                # Refuse early when there is no file at all; an audio file is
                # still allowed here because the trimmer handles both types.
                if not current_file:
                    await self.safe_edit(query, "❌ No file to trim. Send a file first.")
                    return
                # Open trimmer selection menu with two dynamic modes
                _kind = "Audio" if current_file.get("type") == "audio" else "Video"
                await self.safe_edit(
                    query,
                    f"✂️ **{_kind} Trimming**\nChoose a trimmer mode:",
                    reply_markup=MediaMenuBuilder.get_trimmer_menu(),
                )

            elif data == "trimmer_1":
                # Trimmer 1: ask for start then end time
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_trimmer"] = "trimmer1_start"
                await self.safe_edit(
                    query,
                    "✂️ Trimmer 1 selected.\nSend START time (HH:MM:SS[.ms])\nExample: 00:01:00",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )
                return

            elif data == "trimmer_2":
                # Trimmer 2: ask for start then duration
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_trimmer"] = "trimmer2_start"
                await self.safe_edit(
                    query,
                    "✂️ Trimmer 2 selected.\nSend START time (HH:MM:SS[.ms])\nExample: 00:05:00",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )
                return

            elif data == "merge_videos_menu":
                session["video_merge_selection"] = self._video_merge_candidates(session)
                self._persist_session(user_id)
                await self._show_video_merge_selection(query, session)

            elif data == "merge_videos_start":
                await self.merge_videos(update, context, session)

            elif data == "merge_options":
                session["video_merge_selection"] = self._video_merge_candidates(session)
                self._persist_session(user_id)
                await self._show_video_merge_selection(query, session)

            elif data.startswith("merge_remove:"):
                try:
                    index = int(data.split(":", 1)[1])
                    selected = session.get("video_merge_selection")
                    if not isinstance(selected, list) or not 0 <= index < len(selected):
                        raise ValueError("stale selection")
                    selected.pop(index)
                    session["video_merge_selection"] = selected
                    self._persist_session(user_id)
                    await self._show_video_merge_selection(query, session)
                except (TypeError, ValueError):
                    await self.safe_edit(query, "❌ That list entry is no longer available. Reopen Merge to refresh.")
                return

            elif data == "merge_reset":
                session["video_merge_selection"] = self._video_merge_candidates(session)
                self._persist_session(user_id)
                await self._show_video_merge_selection(query, session)
                return

            elif data == "merge_unavailable":
                await self._show_video_merge_selection(query, session)
                return

            elif data == "merge_trim":
                if not self._video_merge_ready(session):
                    await self._show_video_merge_selection(query, session)
                    return
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_merge_trim"] = True
                await self.safe_edit(
                    query,
                    "✂️ <b>Merge + Trim</b>\n\n"
                    "Send the start and end time for the merged video, "
                    "e.g. <code>00:10 00:40</code> (or <code>00:10-00:40</code>).",
                    parse_mode="HTML",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )

            elif data == "merge_compress":
                await self.merge_videos(update, context, session)

            elif data == "merge_convert":
                if not self._video_merge_ready(session):
                    await self._show_video_merge_selection(query, session)
                    return
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_merge_convert"] = True
                await self.safe_edit(
                    query,
                    "🔄 <b>Merge + Convert</b>\n\nSend the target video format "
                    "(e.g. <code>mkv</code>, <code>mov</code>, <code>avi</code>).",
                    parse_mode="HTML",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )

            elif data == "remove_audio":
                await self.remove_audio(update, context, session)

            elif data == "merge_av_menu":
                await self.add_audio_to_video(update, context, session)

            elif data == "resolution_menu":
                await self.safe_edit(
                    query,
                    "📐 **Change Resolution**\nSelect preset:",
                    reply_markup=MediaMenuBuilder.get_resolution_menu(),
                )

            elif data == "res_custom":
                if not current_file or current_file.get("type") != "video":
                    await self.safe_edit(query, "❌ Send or select a video first.")
                else:
                    await self.safe_edit(
                        query,
                        "📐 Enter a target canvas (even width 16–7680 × height 16–4320, e.g. 1280x720). "
                        "The video’s aspect ratio will be preserved.",
                        reply_markup=MediaMenuBuilder.get_back_button(),
                    )
                    context.user_data["awaiting_custom_resolution"] = True

            elif isinstance(data, str) and data.startswith("res_"):
                resolution = data.split("_")[1]
                await self.change_resolution(update, context, session, resolution)

            elif data == "optimize_menu":
                await self.safe_edit(
                    query,
                    "⚡ **Optimize Video**\nSelect optimization preset:",
                    reply_markup=MediaMenuBuilder.get_optimize_menu(_user_optimize_preset(user_id)),
                )

            elif data == "optimize_custom":
                if not current_file:
                    await self.safe_edit(query, "\u274c No file registered. Send a file first.")
                else:
                    await self.safe_edit(
                        query, "\u2699\ufe0f Custom optimization: compressing with CRF 23, preset medium, faststart..."
                    )
                    _custom_optimize_args = [
                        "-c:v",
                        "libx264",
                        "-preset",
                        "medium",
                        "-crf",
                        "23",
                        "-movflags",
                        "+faststart",
                        "-c:a",
                        "aac",
                    ]
                    # A job already running for this media is not the one this
                    # fetch may queue: cancel it so it cannot deliver a stale
                    # result of its own.
                    if current_file.get("_pipeline_job_id"):
                        await self._cancel_stale_pipeline_job(session, "optimize_video", user_id)
                    # Declared before the fetch: the pipeline has to know this is a
                    # custom optimize, not whatever the previous button queued.
                    _declare_pipeline_conversion(
                        current_file,
                        ffmpeg_args=_custom_optimize_args,
                        output_ext=".mp4",
                        conversion_type="optimize_video",
                        caption=_metadata_caption(current_file),
                    )
                    session["current_file"] = current_file
                    current_file, _pipeline_notice = await self._ensure_local_media(
                        update, context, session, current_file, query=query
                    )
                    if current_file is None:
                        return
                    if current_file.get("_pipeline_job_id"):
                        _pipeline_job_id = current_file["_pipeline_job_id"]
                        await self._watch_pipeline_job(
                            update,
                            context,
                            _pipeline_job_id,
                            f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). "
                            "I'll send the optimized video when ready.",
                            query=query,
                            notice=_pipeline_notice,
                        )
                        return
                    output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
                    with contextlib.suppress(OSError):
                        os.makedirs(output_dir, exist_ok=True)
                    input_path = self._local_copy(current_file)
                    if input_path is None:
                        # No local copy: the media is a stored object, so the worker
                        # reads it there - the route the preset optimizer takes
                        # (``_enqueue_keyed_job``) - instead of optimising from None.
                        queued = await self._enqueue_keyed_job(
                            update,
                            context,
                            current_file,
                            output_path=os.path.join(output_dir, f"{current_file.get('id', 'unknown')}_optimized.mp4"),
                            ffmpeg_args=_custom_optimize_args,
                            output_ext=".mp4",
                            job_type="optimize_video",
                            caption=_metadata_caption(current_file),
                            query=query,
                        )
                        if not queued:
                            await self.safe_edit(
                                query, "❌ The media has no local copy and no stored object to optimise."
                            )
                        return
                    ext = os.path.splitext(input_path)[1] or ".mp4"
                    output_path = os.path.join(output_dir, f"{current_file.get('id', 'unknown')}_optimized{ext}")
                    success = await self.converter.optimize_video(input_path, output_path, preset="medium", crf=23)
                    if success and os.path.exists(output_path):
                        current_file["path"] = output_path
                        await self.safe_edit(
                            query,
                            "\u2705 Custom optimization complete!",
                            reply_markup=MediaMenuBuilder.get_back_button(),
                        )
                        try:
                            # The custom optimize path used to be a bare document
                            # send: no caption, no probed metadata, and no ceiling
                            # check, so a large re-encode failed after finishing.
                            await self._deliver_inline_result(
                                update,
                                context,
                                output_path,
                                current_file,
                                kind="video",
                                delivery_name=_video_delivery_name(current_file, output_path),
                                caption=_metadata_caption(current_file),
                                notify=lambda text: self.safe_edit(query, text),
                            )
                        except Exception:
                            await self.safe_edit(
                                query,
                                "\u2705 Optimized but failed to send.",
                                reply_markup=MediaMenuBuilder.get_back_button(),
                            )
                    else:
                        await self.safe_edit(
                            query, "\u274c Failed to optimize.", reply_markup=MediaMenuBuilder.get_back_button()
                        )
            elif isinstance(data, str) and data.startswith("optimize_"):
                preset = data.split("_")[1]
                await self.optimize_video(update, context, session, preset)

            elif data == "repair_video":
                await self.repair_video(update, context, session)

            elif data == "screenshots_menu":
                await self.safe_edit(
                    query,
                    "🖼️ **Screenshot Options**\nChoose an option:",
                    reply_markup=MediaMenuBuilder.get_screenshots_menu(),
                )

            elif data == "screenshot_start":
                await self._quick_screenshot(update, context, session, time_str="00:00:00.500")

            elif data == "screenshot_middle":
                # Will be resolved in the handler using video duration
                await self._quick_screenshot(update, context, session, time_str="__middle__")

            elif data == "screenshot_end":
                # Will be resolved in the handler using video duration
                await self._quick_screenshot(update, context, session, time_str="__end__")

            elif isinstance(data, str) and data.startswith("screenshot_"):
                option = data.split("_")[1]
                await self.take_screenshot(update, context, session, option)

            elif data == "extraction_menu":
                # Opened from the video tools menu; the individual actions are
                # handled by extract_audio / extract_streams / extract_subtitles.
                _has_video = bool(current_file) and current_file.get("type") == "video"
                _hint = (
                    "\n\nℹ️ Video Only, Subtitles and Media Tracks need a video file. "
                    "Media Tracks extracts video, audio and subtitle streams; data tracks are skipped."
                    if not _has_video
                    else "\n\nℹ️ Media Tracks extracts video, audio and subtitle streams; data tracks are skipped."
                )
                await self.safe_edit(
                    query,
                    f"🗂️ **Extract Streams**\nChoose what to extract:{_hint}",
                    reply_markup=MediaMenuBuilder.get_extraction_menu(),
                )

            elif data == "extract_streams":
                await self.extract_streams(update, context, session)

            elif data == "extract_audio":
                await self.extract_audio(update, context, session)

            elif data == "extract_video":
                await self.extract_video(update, context, session)

            # Audio tools
            elif data == "convert_format_menu":
                # Determine appropriate media type for format menu (video vs audio)
                media_type = "audio"
                try:
                    if current_file and current_file.get("type") == "video":
                        media_type = "video"
                except Exception:
                    media_type = "audio"

                await self.safe_edit(
                    query,
                    _format_picker_prompt("Convert Format", media_type, current_file, user_id),
                    reply_markup=MediaMenuBuilder.get_format_menu(media_type),
                )

            elif isinstance(data, str) and data.startswith("format_"):
                format_type = data.split("_")[1]
                if format_type in ("audio", "video"):
                    # "🔄 Convert" entry points use format_audio/format_video to
                    # only open the picker — they are not conversion targets.
                    media_type = "video" if format_type == "video" else "audio"
                    await self.safe_edit(
                        query,
                        _format_picker_prompt(
                            f"Convert {media_type.title()} Format", media_type, current_file, user_id
                        ),
                        reply_markup=MediaMenuBuilder.get_format_menu(media_type),
                    )
                    return
                # Route to video or audio conversion depending on current file type
                if current_file and current_file.get("type") == "video":
                    await self.convert_video_format(update, context, session, format_type)
                else:
                    await self.convert_audio_format(update, context, session, format_type)

            elif data == "bitrate_menu":
                # The picker marks what will be used: the bitrate last set for this
                # file, or the user's own setting when nothing was picked for it
                # yet. A custom value is shown on the Custom row (see
                # _custom_bitrate_button), so the menu never marks a preset that
                # is not the one in force - and the value in force is stated, so
                # the menu cannot leave the user guessing which one that is.
                _current_bitrate = _effective_audio_bitrate(current_file, user_id)
                await self.safe_edit(
                    query,
                    "🎚️ **Adjust Bitrate**\n"
                    "Select bitrate:\n"
                    f"Bitrate in force: **{_current_bitrate}** ({_audio_bitrate_source(current_file)})",
                    reply_markup=MediaMenuBuilder.get_bitrate_menu("audio", _current_bitrate),
                )

            # Merge list interactions
            elif data == "merge_add":
                # Add the current file to the merge list.
                #
                # The media is registered lazily, so a freshly sent video has no
                # local copy and nothing in storage yet: the shared guard fetches
                # it (or reads a stored object) instead of answering "File not
                # available to add" for the file the user had just sent.
                current_file = session.get("current_file")
                if not current_file:
                    await self.safe_edit(query, "❌ No current file to add. Send a file first.")
                    return
                current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
                if current_file is None:
                    return
                path = await self._resolve_local_source(current_file, require_stored_key_only=True)
                if not path:
                    await self.safe_edit(query, "❌ File not available to add.")
                    return
                # Ensure merge_list stores file paths
                if "merge_list" not in session:
                    session["merge_list"] = []
                session["merge_list"].append(path)
                # Persist session after update
                try:
                    self._persist_session(user_id)
                except Exception:
                    logger.debug("Could not persist session after merge_add")
                await self.safe_edit(
                    query,
                    f"➕ Added to merge list. Total files: {len(session['merge_list'])}",
                )
                with contextlib.suppress(BadRequest):
                    await query.answer("Added to merge list")

            elif isinstance(data, str) and data.startswith("merge_view"):
                # Support pagination: callback forms: 'merge_view' or 'merge_view:2'
                try:
                    parts = data.split(":")
                    page = int(parts[1]) if len(parts) > 1 else 1
                except Exception:
                    page = 1

                merge_list = session.get("merge_list") or []
                if not merge_list:
                    await self.safe_edit(query, "🗒️ Merge list is empty.")
                else:
                    per_page = 5
                    total = len(merge_list)
                    last_page = max(1, (total + per_page - 1) // per_page)
                    page = max(1, min(page, last_page))
                    start = (page - 1) * per_page
                    end = start + per_page
                    slice_items = merge_list[start:end]

                    text_lines = [f"🗒️ Merge list ({page}/{last_page}):\n"]
                    for idx, p in enumerate(slice_items, start=start + 1):
                        text_lines.append(f"{idx}. {os.path.basename(p)}")

                    # Build navigation buttons
                    nav_buttons = []
                    if page > 1:
                        nav_buttons.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"merge_view:{page - 1}"))
                    if page < last_page:
                        nav_buttons.append(InlineKeyboardButton("Next ➡️", callback_data=f"merge_view:{page + 1}"))

                    control_row = [
                        InlineKeyboardButton("🗑️ Clear", callback_data="merge_clear"),
                        InlineKeyboardButton("↩️ Back", callback_data="menu_main"),
                    ]

                    kb = [[InlineKeyboardButton(os.path.basename(p), callback_data="noop")] for p in slice_items]
                    if nav_buttons:
                        kb.append(nav_buttons)
                    kb.append(control_row)

                    await self.safe_edit(query, "\n".join(text_lines), reply_markup=InlineKeyboardMarkup(kb))

            elif data == "merge_clear":
                session["merge_list"] = []
                try:
                    self._persist_session(user_id)
                except Exception:
                    logger.debug("Could not persist session after merge_clear")
                await self.safe_edit(query, "🗑️ Merge list cleared.")
                with contextlib.suppress(BadRequest):
                    await query.answer("Merge list cleared")

            elif data == "framerate_menu":
                if not current_file or current_file.get("type") != "video":
                    await self.safe_edit(query, "❌ Send or select a video first.")
                    return
                await self.safe_edit(
                    query,
                    "⏱️ **Change Framerate**\nEnter target FPS from 1 to 120 (e.g., 23.976, 30, 60).",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )
                # Clear previous prompts *before* arming this one, otherwise the
                # loop below would delete the flag we just set.
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_framerate"] = True

            elif data == "fade_menu":
                await self.safe_edit(
                    query,
                    "📈 Fade In/Out\nChoose a fade type:",
                    reply_markup=MediaMenuBuilder.get_fade_menu(),
                )

            elif data == "fade_in":
                await self._apply_fade(update, context, session, fade_in=3.0)

            elif data == "fade_out":
                await self._apply_fade(update, context, session, fade_out=3.0)

            elif data == "fade_both":
                await self._apply_fade(update, context, session, fade_in=3.0, fade_out=3.0)
            elif data == "cancel":
                # Clear any awaiting inputs and notify user, close the menu
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data.pop("_add_audio_video_target", None)
                await self.safe_edit(
                    query,
                    "❌ Operation cancelled.",
                )

            elif data == "confirm":
                await self.safe_edit(
                    query,
                    "✅ Confirmed.",
                    reply_markup=MediaMenuBuilder.get_main_menu(current_file["type"] if current_file else None),
                )

            elif isinstance(data, str) and data.startswith("bitrate_"):
                bitrate = data.split("_")[1]
                await self.adjust_bitrate(update, context, session, bitrate)

            elif data == "trim_audio":
                # Refuse early when there is nothing (or the wrong media) to
                # trim, instead of collecting both times and then failing.
                if not current_file:
                    await self.safe_edit(query, "❌ No file to trim. Send an audio file first.")
                    return
                if current_file.get("type") != "audio":
                    await self.safe_edit(
                        query,
                        "❌ That file is a video. Use ✂️ Media Trimmer instead.",
                    )
                    return
                # Clear previous prompts *before* arming this one, otherwise the
                # loop below would delete the flag we just set.
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_trim"] = "start"
                await self.safe_edit(
                    query,
                    "✂️ **Trim Audio**\nSend start time (HH:MM:SS):",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )

            elif data == "caption_editor":
                # Ask for the one caption this media should be delivered with.
                # The current caption is shown in a copyable block, like the
                # renamer shows the current name: the answer is usually a small
                # edit of it, and the media is re-sent with it the moment it is
                # typed (see the awaiting_caption branch of handle_custom_input).
                current_file = session.get("current_file")
                if not current_file:
                    await self.safe_edit(query, "❌ No file found to caption.")
                    return
                await self.safe_edit(
                    query,
                    _caption_prompt_text(current_file),
                    parse_mode="HTML",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_caption"] = True

            elif data == "video_renamer":
                current_file = session.get("current_file")
                if not current_file:
                    await self.safe_edit(query, "❌ No file found to rename.")
                    return
                # One storage check before the prompt. Renaming touches no bytes,
                # but recording where the media already lives is what stops the
                # *next* action downloading the same file again (see
                # _adopt_rename_source).
                await self._adopt_rename_source(current_file, session=session, user_id=user_id)
                await self.safe_edit(
                    query,
                    _rename_prompt_text(current_file),
                    parse_mode="HTML",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_rename"] = True

            elif data == "video_splitter":
                current_file = session.get("current_file")
                # The splitter works on audio as well as video: splitting a long
                # recording into hour-long parts is the same stream copy, and the
                # parts are ``.mp3`` instead of ``.mp4``.
                _split_kind = str((current_file or {}).get("type") or "").lower()
                if not current_file or _split_kind not in ("video", "audio"):
                    await self.safe_edit(query, "❌ No video or audio file found to split.")
                    return
                await self.safe_edit(
                    query,
                    "📌 Send the length of each part:\n• `10:00` / `01:00:00` / `30m` / `2h` — part length\n"
                    "• `4` — split into 4 equal parts\n"
                    "• `00:10-00:20` — cut that single range out",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_split"] = True

            elif data == "media_forwarder":
                # A cover re-forward: the bot sends the media itself, so the copy
                # carries the bot's own header instead of whatever the original
                # was forwarded from. It goes to this chat - one tap, no target to
                # type - and a media that only lives in the bucket is fetched for
                # it like any other result (_redeliver_current_media), which is
                # what the old version could not do: it demanded a local path and
                # gave up with "❌ Source file not available on disk".
                #
                # ``keep_caption`` sends the media as it is: it keeps the caption
                # it arrived with and adds none when it had none, instead of
                # stamping the bot's own metadata caption (a filename, or an
                # object-storage key) onto a file the user sent bare.
                current_file = session.get("current_file")
                if not current_file:
                    await self.safe_edit(query, "❌ No file to forward.")
                    return
                await self.safe_edit(query, "📤 Re-sending the media from this chat…")
                await self._redeliver_current_media(
                    update,
                    context,
                    session,
                    keep_caption=True,
                    success_note="✅ Re-sent above — as a new copy, from the bot.",
                )

            elif data == "merge_audios_menu":
                session["audio_merge_selection"] = self._audio_merge_candidates(session)
                self._persist_session(user_id)
                await self._show_audio_merge_selection(query, session)

            elif data == "merge_audios_start":
                await self.merge_audios(update, context, session)

            elif data.startswith("audio_merge_remove:"):
                try:
                    index = int(data.split(":", 1)[1])
                    selected = session.get("audio_merge_selection")
                    if not isinstance(selected, list) or not 0 <= index < len(selected):
                        raise ValueError("stale selection")
                    selected.pop(index)
                    self._persist_session(user_id)
                    await self._show_audio_merge_selection(query, session)
                except (TypeError, ValueError):
                    await self.safe_edit(query, "❌ That audio entry is no longer available. Reopen Merge to refresh.")
                return

            elif data == "audio_merge_reset":
                session["audio_merge_selection"] = self._audio_merge_candidates(session)
                self._persist_session(user_id)
                await self._show_audio_merge_selection(query, session)
                return

            elif data == "audio_merge_unavailable":
                await self._show_audio_merge_selection(query, session)
                return

            elif data == "normalize_audio":
                await self.normalize_audio(update, context, session)

            # Advanced tools
            elif data == "extract_all_streams":
                await self.extract_all_streams(update, context, session)

            elif data == "extract_subtitles":
                await self.extract_subtitles(update, context, session)

            elif data == "edit_metadata":
                await self.safe_edit(
                    query,
                    "🏷️ Edit metadata: send JSON (example in README).",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_metadata"] = True

            elif data == "full_info":
                await self.show_full_info(update, context, session)

            elif data == "create_archive":
                await self.create_archive(update, context, session)

            elif data == "archive_name_default":
                await self._archive_use_default_name(update, context, session)

            elif data == "archive_part_menu":
                await self._show_archive_part_menu(update, context, session)

            elif isinstance(data, str) and data.startswith("archive_set_part:"):
                await self._archive_set_part(update, context, session, data.split(":", 1)[1])

            elif data == "archive_part_back":
                # The picker's Back returns to the archive flow, not the settings
                # page - and to whichever stage it was opened from: the name
                # prompt until a name is chosen, the summary after that.
                sess = session or self.user_sessions.get(user_id, {})
                if sess.get("archive_name"):
                    await self._show_archive_summary(sess, sess["archive_name"], user_id=user_id, query=query)
                else:
                    context.user_data["awaiting_archive_name"] = True
                    await self._show_archive_name_prompt(sess, user_id=user_id, query=query)

            elif data == "archive_confirm":
                await self.confirm_archive(update, context, session)

            elif data == "archive_cancel":
                # Dropping the staged selection is the whole cancel: nothing was
                # packed and the batch is untouched, so the user can retry.
                sess = session or self.user_sessions.get(user_id, {})
                sess.pop("archive_pending", None)
                sess.pop("archive_name", None)
                sess.pop("archive_pending_source", None)
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                with contextlib.suppress(Exception):
                    self._persist_session(user_id)
                await self.safe_edit(query, "📦 Archive cancelled — your batch is unchanged.")

            elif data == "bulk_menu":
                # Open the bulk action menu
                await self.show_bulk_menu(update, context)

            elif isinstance(data, str) and data.startswith("bulk_toggle:"):
                # Toggle a boolean bulk setting for the user
                try:
                    key = data.split(":", 1)[1]
                except Exception:
                    key = None
                if not key:
                    await self.safe_edit(query, "⚠️ Invalid toggle request.")
                    return

                try:
                    sess = session or self.user_sessions.setdefault(user_id, {})
                    new = not bool(_read_bulk_settings(user_id, sess).get(key))
                    _write_bulk_setting(user_id, sess, key, new)

                    if key == "bulk_subtitles" and new:
                        # Switching the batch subtitle action on needs the files:
                        # arm the same collector the dedicated button uses and ask
                        # for them now, so Apply Bulk has subtitles to merge.
                        for _k in list(context.user_data.keys()):
                            if _k.startswith("awaiting_"):
                                del context.user_data[_k]
                        sess.setdefault("subtitle_files", [])
                        context.user_data["awaiting_bulk_subtitles"] = True
                        await self.safe_edit(
                            query,
                            "📝 <b>Batch Subtitles: On</b>\n\n"
                            "Send or forward the subtitle files (.srt, .ass, .vtt) — one per "
                            "video — then press ▶️ Apply Bulk. They are matched by name first, "
                            "else in the order you send them.",
                            reply_markup=self._batch_subtitle_markup(),
                            parse_mode="HTML",
                        )
                        return

                    await self.safe_edit(query, f"✅ {key.replace('_', ' ').title()}: {'On' if new else 'Off'}")
                    # re-render the bulk menu to show updated status
                    await self.show_bulk_menu(update, context)
                except Exception:
                    logger.exception("Failed to toggle bulk setting %s", key)
                    await self.safe_edit(query, "⚠️ Failed to toggle setting")

            elif data == "bulk_crf_menu":
                # Compress quality picker for the next Apply
                sess = session or self.user_sessions.setdefault(user_id, {})
                current = _sanitize_bulk_crf(_read_bulk_settings(user_id, sess).get("bulk_crf"))
                await self.safe_edit(
                    query,
                    f"🎚️ <b>Bulk compress quality</b>\n\nCurrent: CRF {current}\n"
                    "<i>Lower CRF means better quality and a larger file.</i>",
                    reply_markup=MediaMenuBuilder.get_bulk_crf_menu(current),
                    parse_mode="HTML",
                )

            elif data == "bulk_preset_menu":
                # Optimize preset picker for the next Apply
                sess = session or self.user_sessions.setdefault(user_id, {})
                current = _sanitize_bulk_preset(_read_bulk_settings(user_id, sess).get("bulk_optimize_preset"))
                await self.safe_edit(
                    query,
                    f"⚡ <b>Bulk optimize preset</b>\n\nCurrent: {current}\n"
                    "<i>Applied when the Optimize toggle is on.</i>",
                    reply_markup=MediaMenuBuilder.get_bulk_preset_menu(current),
                    parse_mode="HTML",
                )

            elif data == "bulk_bitrate_menu":
                # Extract Audio bitrate picker for the next Apply. Like the audio
                # pickers, it states the value in force and where it comes from:
                # one preference (the settings panel's Batch Extract Bitrate) that
                # this menu and /usersettings both write through the same key.
                sess = session or self.user_sessions.setdefault(user_id, {})
                current = _sanitize_bulk_extract_bitrate(_read_bulk_settings(user_id, sess).get("bulk_extract_bitrate"))
                await self.safe_edit(
                    query,
                    f"🎵 <b>Bulk Extract Audio bitrate</b>\n\n"
                    f"Bitrate in force: <b>{current}</b> (from /usersettings)\n"
                    "<i>Applied when the Extract Audio toggle is on — higher is better quality and a bigger file.</i>",
                    reply_markup=MediaMenuBuilder.get_bulk_bitrate_menu(current),
                    parse_mode="HTML",
                )

            elif data == "bulk_slideshow_menu":
                # Slideshow seconds-per-photo picker for the next Apply
                sess = session or self.user_sessions.setdefault(user_id, {})
                current = _sanitize_bulk_slideshow_seconds(
                    _read_bulk_settings(user_id, sess).get("bulk_slideshow_seconds")
                )
                await self.safe_edit(
                    query,
                    f"🎞️ <b>Slideshow seconds per photo</b>\n\nCurrent: {current:g}s\n"
                    "<i>Applied when two or more photos are queued — they become one "
                    "slideshow video.</i>",
                    reply_markup=MediaMenuBuilder.get_bulk_slideshow_menu(current),
                    parse_mode="HTML",
                )

            elif isinstance(data, str) and data.startswith("bulk_set_slideshow:"):
                # Store the chosen seconds-per-photo
                value = data.split(":", 1)[1]
                sess = session or self.user_sessions.setdefault(user_id, {})
                seconds = _sanitize_bulk_slideshow_seconds(value, default=0)
                if not seconds:
                    await self.safe_edit(query, "⚠️ Invalid slideshow option.")
                else:
                    _write_bulk_setting(user_id, sess, "bulk_slideshow_seconds", seconds)
                    await self.safe_edit(query, f"✅ Slideshow set to {seconds:g}s per photo.")
                    await self.show_bulk_menu(update, context)

            elif isinstance(data, str) and data.startswith("bulk_set_bitrate:"):
                # Store the chosen Extract Audio bitrate (or arm the custom prompt)
                value = data.split(":", 1)[1]
                sess = session or self.user_sessions.setdefault(user_id, {})
                if value == "custom":
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_bulk_bitrate"] = True
                    await self.safe_edit(
                        query,
                        f"✏️ Send the MP3 bitrate ({_AUDIO_BITRATE_MIN_KBPS}k-{_AUDIO_BITRATE_MAX_KBPS}k, e.g. 128k):",
                    )
                else:
                    bitrate = _sanitize_audio_bitrate(value, default="")
                    if not bitrate:
                        await self.safe_edit(query, "⚠️ Invalid bitrate option.")
                    else:
                        _write_bulk_setting(user_id, sess, "bulk_extract_bitrate", bitrate)
                        await self.safe_edit(query, f"✅ Bulk Extract Audio bitrate set to {bitrate}.")
                        await self.show_bulk_menu(update, context)

            elif isinstance(data, str) and data.startswith("bulk_set_crf:"):
                # Store the chosen CRF (or arm the custom-input prompt)
                value = data.split(":", 1)[1]
                sess = session or self.user_sessions.setdefault(user_id, {})
                if value == "custom":
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_bulk_crf"] = True
                    await self.safe_edit(
                        query,
                        f"✏️ Enter a CRF between {_BULK_COMPRESS_CRF_MIN} and {_BULK_COMPRESS_CRF_MAX}"
                        " (e.g. 23). Lower means better quality.",
                    )
                else:
                    crf = _parse_bulk_crf(value)
                    if crf is None:
                        await self.safe_edit(query, "⚠️ Invalid CRF option.")
                    else:
                        _write_bulk_setting(user_id, sess, "bulk_crf", crf)
                        await self.safe_edit(query, f"✅ Bulk compress CRF set to {crf}.")
                        await self.show_bulk_menu(update, context)

            elif isinstance(data, str) and data.startswith("bulk_set_preset:"):
                # Store the chosen optimize preset
                value = data.split(":", 1)[1]
                sess = session or self.user_sessions.setdefault(user_id, {})
                preset = str(value or "").strip().lower()
                if preset not in _BULK_OPTIMIZE_PRESETS:
                    await self.safe_edit(query, "⚠️ Invalid preset option.")
                else:
                    _write_bulk_setting(user_id, sess, "bulk_optimize_preset", preset)
                    await self.safe_edit(query, f"✅ Bulk optimize preset set to {preset}.")
                    await self.show_bulk_menu(update, context)

            elif data == "bulk_subtitles":
                # Batch subtitle entry point: ask for every .srt first, then merge
                # them into the queued videos one at a time (see
                # _start_batch_subtitles / _run_batch_subtitles).
                await self._start_batch_subtitles(update, context, session, query, user_id)

            elif data == "bulk_subtitles_start":
                # The collector's ▶️ Start Merge: run the batch now.
                await self._run_batch_subtitles(update, context, session, query, user_id)

            elif data == "bulk_apply":
                # Apply bulk actions to the files collected for this batch. Sent
                # files land in bulk_list automatically; older sessions may still
                # only have a merge list or a single current file.
                try:
                    sess = session or self.user_sessions.get(user_id, {})
                    _source = sess.get("bulk_list") or sess.get("merge_list") or []
                    files = []
                    for item in _source:
                        entry = _normalize_bulk_item(item)
                        if entry is not None and entry not in files:
                            files.append(entry)
                    if not files and sess.get("current_file"):
                        files = [sess.get("current_file")]

                    if not files:
                        await self.safe_edit(
                            query,
                            "❌ No files to process.\nSend the file(s) first — they are collected "
                            "automatically — then press ▶️ Apply Bulk.",
                        )
                        return

                    # One apply at a time per account: the list is only cleared when
                    # a run finishes, so a second press would queue the whole batch
                    # again while the first is still working through it.
                    try:
                        _apply_started = float(sess.get("_bulk_apply_started_at") or 0)
                    except (TypeError, ValueError):
                        _apply_started = 0
                    if _apply_started and (time.time() - _apply_started) < _BULK_APPLY_GUARD_SECONDS:
                        await self.safe_edit(
                            query,
                            "⏳ A bulk apply is already running for your account.\n"
                            "Open its progress message and press ⏹️ Stop batch to end it first.",
                        )
                        return
                    sess["_bulk_apply_started_at"] = time.time()

                    # Ask the resume record which of these files an interrupted
                    # earlier run already finished, and drop them. Without this a
                    # restart mid-batch would silently redo every file it had
                    # already converted. Runs here rather than in the menu so a
                    # direct Apply gets it too.
                    _reclaimed = 0
                    try:
                        from utils.batch_pipeline import forget_finished_entries, read_finished_entries
                        from utils.job_queue import get_redis as _get_redis_resume

                        _r_resume = await _get_redis_resume()
                        _finished = await read_finished_entries(_r_resume, user_id)
                        if _finished:
                            _done_keys = set().union(*_finished.values())
                            _kept = [e for e in files if _bulk_entry_key(e) not in _done_keys]
                            _reclaimed = len(files) - len(_kept)
                            if _reclaimed:
                                files = _kept
                                await forget_finished_entries(_r_resume, _finished, _done_keys)
                                # Keep the stored collection in step with what is
                                # actually left, now that those keys are consumed
                                # and would no longer be pruned by a later resume.
                                sess["bulk_list"] = _kept
                                with contextlib.suppress(Exception):
                                    self._persist_session(user_id)
                                logger.info(
                                    "bulk apply: recovered %d already-finished file(s) for user %s",
                                    _reclaimed,
                                    user_id,
                                )
                    except Exception:
                        logger.debug("bulk apply: could not read the resume record")

                    if not files:
                        await self.safe_edit(
                            query,
                            "✅ Nothing left to do — every file collected here was already finished by an earlier run.",
                        )
                        with contextlib.suppress(Exception):
                            sess.pop("_bulk_apply_started_at", None)
                        return

                    # Honor every bulk toggle (convert / compress / extract audio /
                    # remove audio / rename / optimize) and tell the user which
                    # ones could not fit into the single pass, so nothing is
                    # silently ignored.
                    _bulk_settings = _read_bulk_settings(user_id, sess)

                    if _bulk_settings.get("bulk_subtitles"):
                        # Batch Subtitles is a mode of its own: it needs the .srt
                        # files collected first and burns each video one at a time
                        # in this process (see _run_batch_subtitles), so it does not
                        # go through the worker-job plan the other toggles share.
                        with contextlib.suppress(Exception):
                            sess.pop("_bulk_apply_started_at", None)
                        if not (sess.get("subtitle_files") or []):
                            await self.safe_edit(
                                query,
                                "📝 <b>Batch Subtitles is on</b>, but no .srt files were received.\n"
                                "Press 📂 Send Subtitle Files to send them, then Apply Bulk again.",
                                parse_mode="HTML",
                            )
                            return
                        await self._run_batch_subtitles(update, context, sess, query, user_id)
                        return

                    _plan = _resolve_bulk_plan(_bulk_settings)
                    _bulk_args = _plan["ffmpeg_args"]
                    _bulk_ext = _plan["output_ext"]

                    # A photo has no audio/video stream, so audio-only plans skip
                    # it (and are reported) instead of enqueuing a job that fails.
                    _photo_ok = _bulk_photo_supported(_plan)
                    # A plan that produces a video cannot run on an audio file, and
                    # the other way round (see _bulk_audio_supported). Both kinds
                    # can sit in one batch, so each is answered for what it is.
                    _audio_ok = _bulk_audio_supported(_plan)
                    _slideshow_seconds = _sanitize_bulk_slideshow_seconds(_bulk_settings.get("bulk_slideshow_seconds"))

                    enqueued = 0
                    skipped = 0
                    photo_skipped = 0
                    audio_skipped = 0
                    # Files whose own audio already carries the bitrate the batch
                    # asked for, so the conversion would have produced a copy of
                    # what the user sent (see the compare/validate step below).
                    # Neither enqueued nor skipped: nothing was queued, and
                    # nothing failed.
                    already = 0
                    failed = 0
                    # (label, status) pairs — one per queued file/group — shown below.
                    results: list[tuple[str, str]] = []

                    # One identity for the whole apply. The worker uses it to run
                    # the batch strictly one file at a time (a per-batch Redis
                    # lock) and to force a memory cleanup between jobs, so 30
                    # videos never overlap in RAM. Redis holds the backlog; only
                    # one member of this batch runs at a time no matter how many
                    # worker replicas are up.
                    _batch_id = None
                    _batch_total = 0
                    _batch_seq = 0
                    try:
                        from utils.batch_pipeline import new_batch_id, tag_batch_job

                        _batch_id = new_batch_id()
                        _batch_total = len(files)
                    except Exception:
                        logger.debug("bulk apply: sequential batch tagging unavailable")

                    if _batch_id:
                        # This message stays the handler's: it carries the batch
                        # id and the Stop button for the duration of the apply
                        # and becomes the per-file summary at the end. The batch's
                        # own progress message is posted and owned by the worker,
                        # so exactly one writer ever touches either message. (The
                        # handler used to hand this message to the worker as the
                        # batch message as well, and the single-file progress
                        # watcher deleted it out from under the batch bar.)
                        with contextlib.suppress(Exception):
                            await self.safe_edit(
                                query,
                                f"▶️ Batch started: `{_batch_id}`\n"
                                "Progress for this batch, and for every other batch you "
                                "have running, is in the message below.\n"
                                f"`/cancelbatch {_batch_id}` also works.",
                                reply_markup=InlineKeyboardMarkup(
                                    [
                                        [
                                            InlineKeyboardButton(
                                                "⏹️ Stop batch",
                                                callback_data=f"batch_cancel:{_batch_id}",
                                            )
                                        ]
                                    ]
                                ),
                            )
                        # Make the batch visible to the aggregate view, and publish
                        # the expected count before the first job is queued so the
                        # worker can render its bar from the first second.
                        with contextlib.suppress(Exception):
                            from utils.batch_pipeline import (
                                open_batch_resume,
                                register_active_batch,
                                set_batch_total,
                            )

                            await set_batch_total(batch_id=_batch_id, total=len(files))
                            await register_active_batch(batch_id=_batch_id)
                            # Make the apply resumable before the first file starts,
                            # so a restart cannot leave finished work to be redone.
                            await open_batch_resume(batch_id=_batch_id, user_id=user_id)

                    # Photos in the batch become ONE slideshow video instead of a
                    # per-photo still-image encode. A lone photo keeps the normal
                    # single-file path in the loop below.
                    _photos = [f for f in files if f.get("type") == "photo"]
                    # Only when the plan can actually produce a video: the photo
                    # guard below says an audio-only plan has nothing to run on a
                    # photo, and grouping them into a slideshow anyway was how one
                    # photo got skipped while two became a video - the same file,
                    # two answers, decided by how many photos came with it.
                    _slideshow_photos = _photos if (len(_photos) >= 2 and _photo_ok) else []
                    if _slideshow_photos:
                        _photo_paths: list[str] = []
                        for _pf in _slideshow_photos:
                            try:
                                _p = await self._ensure_bulk_file_downloaded(update, context, sess, _pf)
                            except Exception:
                                logger.debug("bulk: slideshow download failed for %s", _pf.get("id"))
                                _p = None
                            if _p and os.path.exists(_p):
                                _photo_paths.append(_p)
                            else:
                                skipped += 1

                        # Background music: the first queued audio file, looped to
                        # cover the slideshow and cut at the video's end - but only
                        # when the plan keeps audio at all. A batch that asked to
                        # remove audio must not come back with a video that has a
                        # soundtrack, which is what the batch's own audio action
                        # and the slideshow's music were doing to each other.
                        _music_path = None
                        _music_entry = None
                        if "bulk_remove_audio" not in _plan["applied"]:
                            _music_entry = _bulk_slideshow_music(files)
                        if _music_entry is not None:
                            try:
                                _mp = await self._ensure_bulk_file_downloaded(update, context, sess, _music_entry)
                            except Exception:
                                logger.debug("bulk: slideshow music download failed for %s", _music_entry.get("id"))
                                _mp = None
                            if _mp and os.path.exists(_mp):
                                _music_path = _mp

                        # What the slideshow consumes: the photos that became it,
                        # and - once it actually runs - the audio that scores it.
                        # Both are done with this batch, so neither goes back into
                        # the per-file loop: leaving the music there would fetch and
                        # encode the very bytes the slideshow is still using as its
                        # soundtrack, which is the one combination in this batch
                        # that can race over a file.
                        _slideshow_inputs = list(_slideshow_photos)
                        if _photo_paths and _music_entry is not None and _music_path:
                            _slideshow_inputs.append(_music_entry)

                        if _photo_paths:
                            _label = f"🎞 slideshow ({len(_photo_paths)} photos)"
                            job_id = str(uuid.uuid4()) if uuid else None
                            output_dir = (
                                getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
                            )
                            with contextlib.suppress(OSError):
                                os.makedirs(output_dir, exist_ok=True)
                            _ss_name = "slideshow.mp4"
                            if _plan["rename"]:
                                _renamed, _renamed_ok = _bulk_rename_filename(_ss_name, _bulk_settings)
                                if _renamed_ok:
                                    _ss_name = _renamed
                            # The plan's own quality travels with the slideshow. A
                            # photo is a video encode like any other, so a batch that
                            # asked to Compress or Optimize has to mean it here too -
                            # otherwise the apply reported the user's CRF/preset as
                            # applied while the slideshow encoded at its defaults.
                            _ss_crf = None
                            _ss_preset = None
                            if "bulk_compress" in _plan["applied"]:
                                _ss_crf = _plan["crf"]
                            elif "bulk_optimize" in _plan["applied"]:
                                _ss_preset, _ss_crf, _ = _BULK_OPTIMIZE_PRESETS[_plan["optimize_preset"]]
                            _ss_job = {
                                "job_id": job_id,
                                "type": "slideshow",
                                "files": _photo_paths,
                                "output_path": os.path.join(output_dir, f"{job_id}_slideshow.mp4"),
                                "output_ext": ".mp4",
                                "original_filename": _ss_name,
                                "seconds_per_image": _slideshow_seconds,
                                "music_path": _music_path,
                                "crf": _ss_crf,
                                "preset": _ss_preset,
                                "progress_channel": f"ffmpeg:progress:{job_id}",
                                "chat_id": update.effective_chat.id
                                if update and getattr(update, "effective_chat", None)
                                else None,
                                "user_id": user_id,
                                "caption": f"🎞 Slideshow from {len(_photo_paths)} photo(s)",
                                "cleanup_input": True,
                                "cleanup_output": False,
                            }
                            if _batch_id:
                                try:
                                    tag_batch_job(_ss_job, _batch_id, _batch_seq, _batch_total)
                                    _batch_seq += 1
                                except Exception:
                                    logger.debug("bulk apply: could not tag slideshow job")
                            if enqueue_job:
                                try:
                                    try:
                                        _ss_job["request_id"] = getattr(update, "request_id", None)
                                    except Exception:
                                        _ss_job["request_id"] = None
                                    await enqueue_job(_ss_job)
                                    enqueued += 1
                                    results.append((_label, f"📋 queued · {job_id}"))
                                    # This loop is what paces the batch, so it has to
                                    # wait for the slideshow too. Without that the
                                    # loop could finish (and the batch be closed out)
                                    # while the slideshow was still converting, and
                                    # the batch's counts could never line up.
                                    if (
                                        await self._await_member_job(
                                            query,
                                            job_id,
                                            batch_id=_batch_id,
                                            index=_batch_seq,
                                            total=_batch_total,
                                            name=_label,
                                        )
                                        == "done"
                                    ):
                                        # The photos became this one video and the
                                        # music was consumed to score it, so both are
                                        # done - otherwise a resume would rebuild the
                                        # slideshow and re-fetch its soundtrack.
                                        with contextlib.suppress(Exception):
                                            from utils.batch_pipeline import mark_batch_entry_finished
                                            from utils.job_queue import get_redis as _get_redis_ss

                                            _r_ss = await _get_redis_ss()
                                            for _photo_entry in _slideshow_inputs:
                                                await mark_batch_entry_finished(
                                                    _r_ss, _batch_id, _bulk_entry_key(_photo_entry)
                                                )
                                except Exception:
                                    logger.exception("Failed to enqueue bulk slideshow")
                                    failed += 1
                                    results.append((_label, "❌ enqueue failed"))
                            else:
                                sess.setdefault("queued_bulk_jobs", []).append(_ss_job)
                                enqueued += 1
                                results.append((_label, f"📋 queued · {job_id}"))

                        # Slideshow inputs are handled — keep them out of the loop.
                        _slideshow_ids = {id(f) for f in _slideshow_inputs}
                        files = [f for f in files if id(f) not in _slideshow_ids]

                    stopped = False
                    stalled = False
                    # Files whose job is queued and still running when the batch
                    # gave up waiting: handed off, not finished.
                    pending = 0
                    # Files whose job was cancelled while the apply waited on it.
                    # Neither finished nor queued: the job will never deliver, so
                    # counting them as handled (or as still coming) would both be
                    # wrong in the one place the user learns what happened.
                    cancelled_members = 0
                    _bulk_files = list(files)
                    for _idx, f in enumerate(_bulk_files):
                        try:
                            # Honour Stop between files, not just between jobs. The
                            # worker checks this marker before starting a job, but
                            # nothing used to check it here - so after pressing Stop
                            # the apply carried on fetching, which for a file over the
                            # Bot API limit means forwarding it to the relay group and
                            # downloading it with the userbot, only for the job it was
                            # for to be discarded. Stop should stop the fetching too.
                            if _batch_id:
                                try:
                                    from utils.batch_pipeline import is_batch_cancelled

                                    if await is_batch_cancelled(batch_id=_batch_id):
                                        stopped = True
                                        _remaining = len(_bulk_files) - _idx - 1
                                        if _remaining:
                                            results.append((f"+{_remaining} remaining file(s)", "⏹️ batch stopped"))
                                        break
                                except Exception:
                                    logger.debug("bulk apply: could not read the cancel marker")

                            if f.get("type") == "photo" and not _photo_ok:
                                photo_skipped += 1
                                results.append((_bulk_display_name(f), "⏭️ skipped — needs audio/video"))
                                continue

                            # The same guard for the other kind: an audio file in a
                            # video-only plan is skipped and said so, rather than
                            # queued to write an MP4 with no video in it.
                            if f.get("type") == "audio" and not _audio_ok:
                                audio_skipped += 1
                                results.append((_bulk_display_name(f), "⏭️ skipped — this action needs video"))
                                continue

                            # Say which file is being fetched, on the handler's
                            # own message. Downloading a 500 MB source takes
                            # minutes and the worker's bar only appears once a job
                            # is running, so without this the one thing the user
                            # stares at while a batch is being fed is a message
                            # that has not changed since they pressed Apply.
                            await self._bulk_show_fetch_progress(query, _batch_id, _idx + 1, len(_bulk_files), f)

                            # ── Compare → validate → already exists ──
                            # The batch's Extract Audio makes the same promise as the
                            # single-file one, and holds the same trap: these are the
                            # user's own files, so a queued audio that already
                            # carries the requested bitrate would be downloaded in
                            # full only to be re-encoded into itself. Answering it
                            # here keeps the fetch - the part that costs minutes on
                            # a large file - out of the batch entirely. Only an
                            # audio source is answered this way: an extraction from
                            # a *video* produces a file the user does not have yet,
                            # matching bitrate or not.
                            if _plan["convert_type"] == "extract_audio" and f.get("type") == "audio":
                                # The same three answers the single-file button asks -
                                # the bitrate read from the source's own header (the
                                # S3 ranged GET first), its codec, and its container -
                                # so a batch cannot call a file "already" where the
                                # button would convert it, or convert where the button
                                # would stop.
                                _existing = await _already_at_bitrate(
                                    f,
                                    _plan["extract_bitrate"],
                                    user_id=user_id,
                                    target_codec="mp3",
                                    target_format="mp3",
                                )
                                if _existing:
                                    already += 1
                                    results.append(
                                        (
                                            _bulk_display_name(f),
                                            f"ℹ️ already {_plan['extract_bitrate']}",
                                        )
                                    )
                                    continue

                            # Each entry may need its own download — the session's
                            # current_file is not necessarily this file.
                            try:
                                f["_pipeline_ffmpeg_args"] = list(_bulk_args)
                                f["_pipeline_conversion_type"] = _plan["convert_type"]
                                f["_pipeline_output_ext"] = _bulk_ext
                                f["_pipeline_remux_to"] = _plan.get("remux_to")
                                _bulk_fallback_caption = (
                                    f"✅ Audio extracted ({_plan['extract_bitrate']})"
                                    if _bulk_ext == ".mp3"
                                    else f"Bulk conversion finished for {_safe_media_stem(f.get('name'))}"
                                )
                                # A file that carries tags keeps its metadriven
                                # caption in a batch too - the same one the
                                # single-file actions build - so the title and
                                # performer survive Apply Bulk instead of every
                                # result arriving with one generic line. A file
                                # with no tags at all keeps the batch wording.
                                _bulk_tag_caption = (
                                    _metadata_caption(f)
                                    if (f.get("_source_metadata") or f.get("source_metadata"))
                                    else ""
                                )
                                f["_pipeline_caption"] = _bulk_tag_caption or _bulk_fallback_caption
                                f["_pipeline_batch_id"] = _batch_id
                                f["_pipeline_batch_seq"] = _batch_seq
                                f["_pipeline_batch_total"] = _batch_total
                                # What the apply's message shows while this file is
                                # fetched, queued, encoded and sent: the same one
                                # message for the whole batch.
                                f["_pipeline_file_index"] = _idx + 1
                                f["_pipeline_file_total"] = len(_bulk_files)
                                # Bounded on purpose: every step inside has its own
                                # timeout, but this is what guarantees the loop
                                # advances even if one of them is added later
                                # without one. Without it a single dead transfer
                                # stopped the apply dead - no next file queued, no
                                # bar moving, nothing said.
                                _file_path = await asyncio.wait_for(
                                    self._ensure_bulk_file_downloaded(update, context, sess, f, declared=True),
                                    timeout=_BULK_FETCH_TIMEOUT_SECONDS,
                                )
                            except TimeoutError:
                                # ``asyncio.wait_for`` raises the builtin (the alias
                                # of ``asyncio.TimeoutError`` on 3.11+).
                                logger.warning(
                                    "bulk apply: fetching %s exceeded %.0fs; skipping it",
                                    _bulk_display_name(f),
                                    _BULK_FETCH_TIMEOUT_SECONDS,
                                )
                                skipped += 1
                                results.append(
                                    (
                                        _bulk_display_name(f),
                                        f"❌ could not fetch — timed out after "
                                        f"{int(_BULK_FETCH_TIMEOUT_SECONDS // 60)}m",
                                    )
                                )
                                continue
                            except Exception as _fetch_exc:
                                logger.warning(
                                    "bulk apply: could not fetch %s: %s",
                                    _bulk_display_name(f),
                                    _fetch_exc,
                                )
                                skipped += 1
                                results.append(
                                    (
                                        _bulk_display_name(f),
                                        f"❌ could not fetch — {_bulk_failure_reason(_fetch_exc)}",
                                    )
                                )
                                continue

                            # A pipeline job this file just queued is what fetches,
                            # converts and delivers it, so it is waited out here -
                            # after the fetch bound, which must never cut a live
                            # conversion short - with its own watchdog showing the
                            # encode instead of a silent poll.
                            await self._await_bulk_pipeline_job(f, query=query, index=_idx + 1, total=len(_bulk_files))

                            # A file the batch stopped before touching reports no
                            # path and no storage key - identical to a real fetch
                            # failure - which is why a stopped batch summarised as
                            # "Could not fetch N file(s)". Say what actually happened.
                            if f.get("_batch_cancelled"):
                                # Not a skipped file: the batch was stopped before
                                # this one was ever attempted, so it must not be
                                # counted or reported as a fetch failure.
                                stopped = True
                                results.append((_bulk_display_name(f), "⏹️ stopped with the batch"))
                                break

                            if f.get("_pipeline_failed"):
                                # The pipeline already had this file and could not
                                # convert it, so queueing another job for it would
                                # just fail twice.
                                failed += 1
                                results.append((_bulk_display_name(f), "❌ conversion failed"))
                                continue

                            if f.get("_bulk_pipeline_pending"):
                                # Queued, and the wait ran out before it finished.
                                # It is a real hand-off - the worker owns it and
                                # will deliver - so it counts as handled and must
                                # not have a second job queued for it, but it is
                                # not a finished file: not counted as completed,
                                # not written to the resume record, and reported
                                # for what it is.
                                pending += 1
                                enqueued += 1
                                results.append(
                                    (
                                        _bulk_display_name(f),
                                        f"⏳ still queued · {f.get('_bulk_pipeline_pending')}",
                                    )
                                )
                                continue

                            # Check completion *before* looking for a local file: a
                            # conversion the pipeline already queued has neither a
                            # path nor a key of its own yet - its job is what fetches
                            # it. Checking for a path first reported those files as
                            # "could not fetch" and left them out of the batch count.
                            if f.pop("_bulk_pipeline_completed", False):
                                enqueued += 1
                                _batch_seq += 1
                                # The pipeline already queued this file's conversion,
                                # and that job is what fetches, converts and
                                # delivers - so it is a real worker job, not an
                                # inline one. Count it here *only* when the job is
                                # not tagged with this batch, because a tagged job
                                # is counted by the worker that runs it: counting
                                # both ways finished the batch at half its files
                                # and took the progress message down with files
                                # still queued.
                                if _batch_id and not await self._batch_worker_counts_job(
                                    _batch_id, f.get("_pipeline_job_id")
                                ):
                                    with contextlib.suppress(Exception):
                                        from utils.batch_pipeline import mark_batch_file_done

                                        await mark_batch_file_done(batch_id=_batch_id)
                                if _batch_id:
                                    with contextlib.suppress(Exception):
                                        from utils.batch_pipeline import mark_batch_entry_finished
                                        from utils.job_queue import get_redis as _get_redis_mark

                                        await mark_batch_entry_finished(
                                            await _get_redis_mark(), _batch_id, _bulk_entry_key(f)
                                        )
                                results.append((_bulk_display_name(f), f"✅ completed · {f.get('_pipeline_job_id')}"))
                                continue

                            if not _file_path and not f.get("input_key"):
                                skipped += 1
                                results.append((_bulk_display_name(f), "❌ could not fetch — no file or storage key"))
                                continue

                            job_id = str(uuid.uuid4()) if uuid else None
                            output_dir = (
                                getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
                            )
                            with contextlib.suppress(OSError):
                                os.makedirs(output_dir, exist_ok=True)
                            out_path = os.path.join(output_dir, f"{f.get('id')}_bulk{_bulk_ext}")
                            # Keep the delivered filename derived from the original
                            # name, applying the Rename toggle when it is on.
                            _bulk_name = f.get("name") or os.path.basename(out_path)
                            if _plan["rename"]:
                                _renamed, _renamed_ok = _bulk_rename_filename(_bulk_name, _bulk_settings)
                                if _renamed_ok:
                                    _bulk_name = _renamed
                            job = {
                                "job_id": job_id,
                                "input_path": self._local_copy(f),
                                "input_key": f.get("input_key"),
                                "output_path": out_path,
                                "original_filename": _bulk_name,
                                "ffmpeg_args": list(_bulk_args),
                                "output_ext": _bulk_ext,
                                "remux_to": _plan.get("remux_to"),
                                "type": _plan["convert_type"],
                                "progress_channel": f"ffmpeg:progress:{job_id}",
                                "chat_id": update.effective_chat.id
                                if update and getattr(update, "effective_chat", None)
                                else None,
                                "thumbnail": None if _bulk_ext == ".mp3" else f.get("thumbnail"),
                                "caption": (
                                    f"✅ Audio extracted ({_plan['extract_bitrate']})"
                                    if _bulk_ext == ".mp3"
                                    else f"Bulk conversion finished for {_bulk_name}"
                                ),
                                "cleanup_input": True,
                                "cleanup_output": False,
                            }
                            if _batch_id:
                                try:
                                    tag_batch_job(job, _batch_id, _batch_seq, _batch_total)
                                    _batch_seq += 1
                                except Exception:
                                    logger.debug("bulk apply: could not tag job %s", job_id)

                            if enqueue_job:
                                try:
                                    try:
                                        job["request_id"] = getattr(update, "request_id", None)
                                    except Exception:
                                        job["request_id"] = None
                                    await enqueue_job(job)
                                    enqueued += 1
                                    # Remember where this file's line sits so the
                                    # wait below can *replace* it with the outcome
                                    # it actually had. Leaving the queueing line
                                    # there reported every file the apply queued
                                    # as "📋 queued" for good - a delivered file read
                                    # as merely queued in the per-file summary, and
                                    # a failed one read as if it were on its way.
                                    _result_idx = len(results)
                                    results.append((_bulk_display_name(f), f"📋 queued · {job_id}"))
                                    # Keep bulk ingestion serial: do not download the next
                                    # source until this job has reached a terminal state,
                                    # so 30 large sources never pile up on disk or in RAM.
                                    # The batch's own message shows this member's stage
                                    # while we wait - the wait itself never writes code
                                    # into the chat (see _await_job_finished).
                                    _job_status = await self._await_member_job(
                                        query,
                                        job_id,
                                        batch_id=_batch_id,
                                        index=_idx + 1,
                                        total=len(_bulk_files),
                                        name=_bulk_name,
                                    )
                                    if _job_status is None:
                                        stalled = True
                                        results[_result_idx] = (
                                            _bulk_display_name(f),
                                            f"⏱️ worker did not finish {job_id}",
                                        )
                                        break
                                    if _job_status == "done":
                                        # The job ran and delivered: say so, and keep
                                        # the job id the queueing line carried.
                                        results[_result_idx] = (
                                            _bulk_display_name(f),
                                            f"✅ completed · {job_id}",
                                        )
                                        if _batch_id:
                                            # This file is genuinely finished, so a later
                                            # resume must not convert it again.
                                            with contextlib.suppress(Exception):
                                                from utils.batch_pipeline import mark_batch_entry_finished
                                                from utils.job_queue import get_redis as _get_redis_mark

                                                await mark_batch_entry_finished(
                                                    await _get_redis_mark(), _batch_id, _bulk_entry_key(f)
                                                )
                                    elif _job_status == "cancelled":
                                        # Stopped, not queued and not finished. The
                                        # batch's own cancel marker decides what the
                                        # rest of the run does; this file is counted
                                        # apart so the summary cannot claim it was
                                        # handled.
                                        cancelled_members += 1
                                        results[_result_idx] = (
                                            _bulk_display_name(f),
                                            f"⏹️ cancelled · {job_id}",
                                        )
                                    else:
                                        # "error": the worker tried and could not
                                        # convert it. Counting it as queued left a
                                        # failure out of the summary's own totals.
                                        failed += 1
                                        results[_result_idx] = (
                                            _bulk_display_name(f),
                                            f"❌ conversion failed · {job_id}",
                                        )
                                except Exception:
                                    logger.exception("Failed to enqueue bulk job for %s", f.get("id"))
                                    failed += 1
                                    results.append((_bulk_display_name(f), "❌ enqueue failed"))
                            else:
                                sess.setdefault("queued_bulk_jobs", []).append(job)
                                enqueued += 1
                                results.append((_bulk_display_name(f), f"📋 queued · {job_id}"))
                        except Exception:
                            logger.exception("Failed processing bulk file %s", f.get("id"))
                            failed += 1
                            results.append((_bulk_display_name(f), "❌ failed"))

                    # Record how many jobs this apply really enqueued. The worker
                    # uses it to know when the batch is finished and to take its
                    # single progress message down; the payload total is only the
                    # number of collected files, and some can be skipped above.
                    if _batch_id:
                        try:
                            from utils.batch_pipeline import set_batch_total

                            await set_batch_total(batch_id=_batch_id, total=enqueued)
                        except Exception:
                            logger.debug("bulk apply: could not record the batch total")
                        # The loop above waited on every job it queued, so the
                        # batch is over. The worker already removed its message
                        # whenever its counter matched the total; this covers the
                        # case where files were skipped at enqueue and the total
                        # the worker saw was the higher estimate.
                        #
                        # Unless something is still queued: then the batch is not
                        # over. Its progress message is where the user watches the
                        # job that is still running, so it is left alone, and the
                        # batch stays registered until that work arrives.
                        if not pending:
                            with contextlib.suppress(Exception):
                                await self._close_batch_message(context, _batch_id)
                            with contextlib.suppress(Exception):
                                from utils.batch_pipeline import unregister_active_batch

                                await unregister_active_batch(batch_id=_batch_id)
                        # A batch that accounted for every member it queued is
                        # over: it has nothing left to resume, and its counters
                        # have nothing left to outlive. Retire it here rather than
                        # let a 30-day trace sit in Redis - the state a manual
                        # ``scripts/cleanup_stale_redis.py`` run used to clear, and
                        # the reason a later Apply could answer "nothing left to
                        # do" when a stale resume record outlived its batch.
                        _batch_finished = enqueued == 0
                        if _batch_id and not _batch_finished:
                            try:
                                from utils.batch_pipeline import batch_counters_finished

                                _batch_finished = await batch_counters_finished(batch_id=_batch_id)
                            except Exception:
                                _batch_finished = False
                        if _batch_finished:
                            with contextlib.suppress(Exception):
                                from utils.batch_pipeline import retire_finished_batch

                                await retire_finished_batch(batch_id=_batch_id)
                        # A run that finished - even one the watchdog gave up on
                        # after every job had already reported - keeps no resume
                        # record: its collection is cleared, so there is nothing
                        # left to skip. A run that genuinely still has work queued
                        # or still to count keeps its record deliberately: those
                        # files were never finished, and pressing Apply again should
                        # continue from where it stopped rather than convert the
                        # finished ones a second time.
                        if _batch_finished or not (stopped or stalled or pending):
                            with contextlib.suppress(Exception):
                                from utils.batch_pipeline import close_batch_resume

                                await close_batch_resume(batch_id=_batch_id, user_id=user_id)

                    # Batch consumed — start fresh for the next round.
                    sess["bulk_list"] = []
                    with contextlib.suppress(Exception):
                        sess.pop("_bulk_apply_started_at", None)
                    try:
                        self._persist_session(user_id)
                    except Exception:
                        logger.debug("Could not persist session after bulk apply")

                    _applied = ", ".join(_BULK_ACTION_LABELS[key] for key in _plan["applied"])
                    _quality = _bulk_quality_label(_plan)
                    if _quality:
                        _applied = f"{_applied} ({_quality})"
                    if stalled:
                        _head = (
                            f"⏱️ Bulk apply stalled — {enqueued} file(s) were handled, then a job "
                            f"did not finish in time.\n• Applied: {_applied}"
                        )
                    elif stopped:
                        # You stopped this batch, so "finished" and "could not
                        # fetch" are both wrong: the files the stop prevented were
                        # never attempted. Say so plainly instead of dressing an
                        # abandoned batch up as a completed one with failures.
                        _head = (
                            f"⏹️ Bulk apply stopped — {enqueued} file(s) were already handled "
                            f"before the stop.\n• Applied: {_applied}"
                        )
                    elif pending:
                        # Saying "finished" here was the lie the summary is not
                        # allowed to tell: some of these files are still queued,
                        # and their results arrive after this message.
                        _head = (
                            f"⏳ Bulk apply handed off {enqueued} file(s) — {pending} of them are still "
                            f"queued and will arrive on their own.\n• Applied: {_applied}"
                        )
                    else:
                        _head = f"✅ Bulk apply finished — queued {enqueued} file(s).\n• Applied: {_applied}"
                    _halted = stopped or stalled or bool(pending) or bool(cancelled_members)
                    if pending:
                        _head += f"\n⏳ {pending} file(s) are still queued — no need to press Apply again for them."
                    if _batch_id and not _halted:
                        _head += (
                            f"\n• Batch ID: `{_batch_id}`\nUse `/cancelbatch {_batch_id}` to stop the remaining jobs."
                        )
                    if enqueued and not _halted:
                        _head += (
                            "\n🐢 Processing one file at a time (memory-safe) — "
                            "each result arrives as its job finishes."
                        )
                    if stopped:
                        _head += "\n⏹️ The remaining files were not fetched or queued."
                    if stalled:
                        _head += (
                            "\n⏱️ Gave up waiting after "
                            f"{int(_BULK_JOB_WAIT_SECONDS // 3600)}h — the worker may be down. "
                            "Check `/session_status`. The remaining files were not queued."
                        )
                    if skipped:
                        # Only genuine failures land here now; stopped files have
                        # their own line and are counted separately.
                        _head += f"\n⚠️ Could not fetch {skipped} file(s)."
                    if failed:
                        # Covers both outcomes: a file that could not be queued and
                        # one the pipeline already tried and failed to convert.
                        _head += f"\n❗ {failed} file(s) failed."
                    if cancelled_members:
                        # Separate from "failed": nothing went wrong, the batch was
                        # stopped while these files were running. Their results will
                        # never arrive, so they are named as cancelled rather than
                        # left in the list reading "queued".
                        _head += f"\n⏹️ {cancelled_members} file(s) were cancelled."
                    if _reclaimed:
                        _head += f"\n↩️ Skipped {_reclaimed} file(s) an earlier run had already finished."
                    if already:
                        # Not a failure and not a skip: these files already are
                        # what the batch asked for, so there is nothing to fetch
                        # and nothing to encode. Saying so is the whole point of
                        # the check - otherwise the user only sees a file quietly
                        # missing from the "queued" count.
                        _head += (
                            f"\nℹ️ {already} file(s) were already {_plan['extract_bitrate']} — nothing to re-encode."
                        )
                    if photo_skipped:
                        _head += f"\n⚠️ Skipped {photo_skipped} photo(s) — “{_applied}” needs an audio/video stream."
                    if audio_skipped:
                        _head += f"\n⚠️ Skipped {audio_skipped} audio file(s) — “{_applied}” needs a video stream."
                    if _plan["ignored"]:
                        _skipped = ", ".join(_BULK_ACTION_LABELS[key] for key in _plan["ignored"])
                        _head += f"\n⚠️ Skipped — cannot run in the same pass: {_skipped}"

                    if results:
                        _lines = [f"• {name} → {status}" for name, status in results[:_BULK_SUMMARY_MAX_LINES]]
                        if len(results) > _BULK_SUMMARY_MAX_LINES:
                            _lines.append(f"… +{len(results) - _BULK_SUMMARY_MAX_LINES} more")
                        _head += "\n\n🗂 Per-file:\n" + "\n".join(_lines)
                    # The batch is over, so its Stop button goes with it.
                    await self.safe_edit(query, _head, reply_markup=None)
                except Exception:
                    logger.exception("bulk_apply failed")
                    # Release the apply guard, or a failed run would lock the user
                    # out of their own batch until the guard's window expires.
                    with contextlib.suppress(Exception):
                        (session or self.user_sessions.get(user_id, {})).pop("_bulk_apply_started_at", None)
                    await self.safe_edit(query, "⚠️ Failed to apply bulk actions.")

            elif data == "bulk_forward":
                # The batch's cover re-forward: every collected media is sent
                # again by the bot itself, so the copies carry the bot's own
                # header instead of the "Forwarded from …" the originals arrived
                # with. One tap, the same one the single-media 📤 makes, and it
                # does not consume the batch - the list is still there for an
                # Apply (or another forward).
                await self.safe_edit(query, "📤 Re-sending the batch from the bot…")
                try:
                    await self.forward_batch(update, context, session)
                except Exception:
                    logger.exception("bulk_forward failed")
                    await self._reply_to_press(update, context, "❌ Could not forward the batch.")
                else:
                    # Leave the batch menu where the press found it; the copies
                    # and the one summary are above it.
                    await self.show_bulk_menu(update, context)

            elif data == "bulk_clear":
                # Drop the collected batch without processing it.
                #
                # This has to clear the merge list too. Apply Bulk reads
                # `bulk_list or merge_list`, and the menu counts the same way, so
                # clearing only `bulk_list` left everything in `merge_list` still
                # queued and still counted - which is why the button looked like it
                # did nothing. It also confirms what it removed, because a silent
                # re-render of an identical menu is indistinguishable from a
                # broken button.
                sess = session or self.user_sessions.get(user_id, {})
                # Count distinct entries: the same file can sit in both lists
                # (photos are added to each), and reporting it twice would be as
                # confusing as the silent button was.
                _seen = set()
                for _item in (sess.get("bulk_list") or []) + (sess.get("merge_list") or []):
                    _key = _bulk_item_key(_item) if isinstance(_item, dict) else str(_item)
                    if _key:
                        _seen.add(_key)
                total_cleared = len(_seen)
                sess["bulk_list"] = []
                sess["merge_list"] = []
                # Also clear the apply guard in case it's stuck
                sess.pop("_bulk_apply_started_at", None)
                try:
                    self._persist_session(user_id)
                except Exception:
                    logger.debug("Could not persist session after bulk_clear")

                if total_cleared:
                    _toast = f"🗑️ Cleared {total_cleared} file(s)"
                    logger.info("bulk_clear: cleared %s file(s) for user %s", total_cleared, user_id)
                else:
                    _toast = "List was already empty"
                with contextlib.suppress(BadRequest):
                    await query.answer(_toast, show_alert=False)
                await self.show_bulk_menu(update, context)

            elif data == "video_reorder":
                await self.show_video_reorder(update, context, session)

            elif isinstance(data, str) and data.startswith("reorder_"):
                await self._handle_reorder_move(update, context, session, data)

            elif data == "mp3_tag_editor":
                # Simple entry point for mp3 tag edits (advanced editor may be added later)
                try:
                    # Clear stale prompts before arming this one (see add_subtitles).
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_mp3_tags"] = True
                    await self.safe_edit(
                        query,
                        '✏️ Mp3 Tag Editor\n\nSend a JSON object with tag keys and values (example: {"title":"Song"}).',
                        reply_markup=MediaMenuBuilder.get_back_button(),
                    )
                except Exception:
                    await self.safe_edit(query, "⚠️ Failed to open Mp3 Tag Editor.")

            elif data == "convert_to_video":
                if not current_file or current_file.get("type") != "video":
                    await self.safe_edit(query, "❌ Send or select a video first.")
                    return
                await self.safe_edit(
                    query,
                    "🔄 <b>Video Format</b>\nSelect a target container. MP4 (H.264/AAC) is the best choice for Windows compatibility.",
                    reply_markup=MediaMenuBuilder.get_format_menu("video"),
                    parse_mode="HTML",
                )

            elif data == "convert_to_file":
                if not current_file:
                    await self.safe_edit(query, "❌ Send a media file first.")
                    return
                media_type = "video" if current_file.get("type") == "video" else "audio"
                await self.safe_edit(
                    query,
                    f"🔄 <b>Convert {media_type.title()} Format</b>\nSelect a target format:",
                    reply_markup=MediaMenuBuilder.get_format_menu(media_type),
                    parse_mode="HTML",
                )

            elif data == "batch_process":
                await self.show_bulk_menu(update, context)

            # Settings pagination and preference handlers
            elif isinstance(data, str) and data.startswith("settings_page:"):
                # Show a specific settings page
                try:
                    page = int(data.split(":", 1)[1])
                except Exception:
                    page = 1
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                else:
                    text, markup = self._settings_view(user_id, page)
                    await self.safe_edit(query, text, reply_markup=markup, parse_mode="HTML")

            elif data == "settings_bitrate_menu":
                # Audio bitrate preference. Only ever stores a value - see
                # _settings_view for why the panel never converts anything.
                current = _user_audio_bitrate(user_id)
                await self.safe_edit(
                    query,
                    "🎚️ <b>Audio Bitrate</b>\n\n"
                    f"Current: <b>{current}</b>\n"
                    "<i>Applied whenever audio is converted without a quality of its "
                    "own. Choosing a value only stores it.</i>",
                    reply_markup=MediaMenuBuilder.get_settings_bitrate_menu(current),
                    parse_mode="HTML",
                )

            elif data.startswith("settings_set_bitrate:"):
                # Store the chosen default bitrate (or arm the custom prompt).
                value = data.split(":", 1)[1]
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                elif value == "custom":
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_settings_bitrate"] = True
                    await self.safe_edit(
                        query,
                        f"✏️ Send the audio bitrate ({_AUDIO_BITRATE_MIN_KBPS}k-{_AUDIO_BITRATE_MAX_KBPS}k, e.g. 128k):",
                        reply_markup=MediaMenuBuilder.get_back_button(),
                    )
                else:
                    bitrate = _sanitize_audio_bitrate(value, default="")
                    if not bitrate:
                        await self.safe_edit(query, "⚠️ Invalid bitrate option.")
                    else:
                        user_settings.set_user_setting(user_id, "audio_bitrate", bitrate)
                        await self.safe_edit(
                            query,
                            f"✅ Audio bitrate set to <b>{bitrate}</b>.",
                            reply_markup=MediaMenuBuilder.get_settings_bitrate_menu(bitrate),
                            parse_mode="HTML",
                        )

            elif data.startswith("settings_set_quality:"):
                # Store the chosen compress quality (or arm the custom prompt).
                value = data.split(":", 1)[1]
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                elif value == "custom":
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_settings_quality"] = True
                    await self.safe_edit(
                        query,
                        f"✏️ Send the quality (CRF {_BULK_COMPRESS_CRF_MIN}-{_BULK_COMPRESS_CRF_MAX}, "
                        "e.g. 23 — lower means better quality):",
                        reply_markup=MediaMenuBuilder.get_back_button(),
                    )
                else:
                    crf = _parse_bulk_crf(value)
                    if crf is None:
                        await self.safe_edit(query, "⚠️ Invalid quality option.")
                    else:
                        user_settings.set_user_setting(user_id, COMPRESS_QUALITY_KEY, crf)
                        await self.safe_edit(
                            query,
                            f"✅ Compress quality set to <b>{compress_quality_label(crf)}</b> (CRF {crf}).",
                            reply_markup=MediaMenuBuilder.get_settings_quality_menu(crf),
                            parse_mode="HTML",
                        )

            elif data.startswith("settings_set_slideshow:"):
                # Store the chosen slideshow length (or arm the custom prompt).
                value = data.split(":", 1)[1]
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                elif value == "custom":
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_settings_slideshow"] = True
                    await self.safe_edit(
                        query,
                        f"✏️ Send the seconds per photo ({_BULK_SLIDESHOW_MIN:g}-{_BULK_SLIDESHOW_MAX:g}, e.g. 4):",
                        reply_markup=MediaMenuBuilder.get_back_button(),
                    )
                else:
                    seconds = _sanitize_bulk_slideshow_seconds(value, default=0)
                    if not seconds:
                        await self.safe_edit(query, "⚠️ Invalid slideshow option.")
                    else:
                        user_settings.set_user_setting(user_id, SLIDESHOW_SECONDS_KEY, seconds)
                        await self.safe_edit(
                            query,
                            f"✅ Slideshow set to <b>{seconds:g}s</b> per photo.",
                            reply_markup=MediaMenuBuilder.get_settings_slideshow_menu(seconds),
                            parse_mode="HTML",
                        )

            elif data.startswith("settings_set_bulk_bitrate:"):
                # Store the chosen batch extraction bitrate (or arm the custom prompt).
                value = data.split(":", 1)[1]
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                elif value == "custom":
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_settings_bulk_bitrate"] = True
                    await self.safe_edit(
                        query,
                        f"✏️ Send the batch extract bitrate ({_AUDIO_BITRATE_MIN_KBPS}k-"
                        f"{_AUDIO_BITRATE_MAX_KBPS}k, e.g. 128k):",
                        reply_markup=MediaMenuBuilder.get_back_button(),
                    )
                else:
                    bitrate = _sanitize_audio_bitrate(value, default="")
                    if not bitrate:
                        await self.safe_edit(query, "⚠️ Invalid bitrate option.")
                    else:
                        user_settings.set_user_setting(user_id, BULK_EXTRACT_BITRATE_KEY, bitrate)
                        await self.safe_edit(
                            query,
                            f"✅ Batch extract bitrate set to <b>{bitrate}</b>.",
                            reply_markup=MediaMenuBuilder.get_settings_bulk_bitrate_menu(bitrate),
                            parse_mode="HTML",
                        )

            elif data.startswith("settings_set_preset:"):
                # Store the chosen optimize preset.
                preset = data.split(":", 1)[1].strip().lower()
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                elif preset not in _BULK_OPTIMIZE_PRESETS:
                    await self.safe_edit(query, "⚠️ Invalid optimize preset.")
                else:
                    user_settings.set_user_setting(user_id, OPTIMIZE_PRESET_KEY, preset)
                    await self.safe_edit(
                        query,
                        f"✅ Optimize preset set to <b>{BULK_PRESET_LABELS.get(preset, preset.title())}</b>.",
                        reply_markup=MediaMenuBuilder.get_settings_preset_menu(preset),
                        parse_mode="HTML",
                    )

            elif data.startswith("settings_upload_mode:"):
                # Video delivery format: playable media (preview) or document.
                mode = data.split(":", 1)[1].strip().lower()
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                elif mode not in _UPLOAD_MODES:
                    await self.safe_edit(query, "⚠️ Invalid upload mode.")
                else:
                    user_settings.set_user_setting(user_id, "upload_mode", mode)
                    text, markup = self._settings_view(user_id, 1)
                    await self.safe_edit(query, text, reply_markup=markup, parse_mode="HTML")

            elif isinstance(data, str) and data.startswith("settings_toggle:"):
                key = data.split(":", 1)[1]
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                else:
                    try:
                        user_settings.toggle_user_setting(user_id, key)
                        text, markup = self._settings_view(user_id, 1)
                        await self.safe_edit(query, text, reply_markup=markup, parse_mode="HTML")
                    except Exception:
                        logger.exception("Failed to toggle setting %s for user %s", key, user_id)
                        await self.safe_edit(query, "⚠️ Failed to change setting.")

            elif data == "settings_rename_menu":
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                else:
                    s = user_settings.get_user_settings(user_id)
                    await self.safe_edit(
                        query,
                        "✏️ <b>Rename Delivered Files</b>\n\n"
                        f"• Prefix : {html.escape(str(s.get('prefix') or '(none)'))}\n"
                        f"• Suffix : {html.escape(str(s.get('suffix') or '(none)'))}\n\n"
                        "<i>Applied to the name of every file the bot delivers.</i>",
                        reply_markup=MediaMenuBuilder.get_settings_rename_menu(s),
                        parse_mode="HTML",
                    )

            elif data == "settings_set_prefix" or data == "settings_set_suffix":
                which = "prefix" if data.endswith("prefix") else "suffix"
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data[f"awaiting_settings_{which}"] = True
                await self.safe_edit(
                    query,
                    f"✏️ Send the filename {which} (send '-' to clear it):",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )

            elif data == "settings_clear_rename":
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                else:
                    user_settings.set_user_setting(user_id, "prefix", "")
                    user_settings.set_user_setting(user_id, "suffix", "")
                    text, markup = self._settings_view(user_id, 1)
                    await self.safe_edit(
                        query,
                        "✅ Filename prefix and suffix cleared.\n\n" + text,
                        reply_markup=markup,
                        parse_mode="HTML",
                    )

            elif data == "settings_quality_menu":
                # Compress-quality preference. Stored under the key the bulk
                # picker uses, so the panel and the bulk menu cannot disagree.
                current = _user_compress_crf(user_id)
                await self.safe_edit(
                    query,
                    "🎚️ <b>Compress Quality</b>\n\n"
                    f"Current: <b>{compress_quality_label(current)}</b> (CRF {current})\n"
                    "<i>Lower CRF means better quality and a larger file. This is "
                    "what the next Compress and Apply Bulk start from.</i>",
                    reply_markup=MediaMenuBuilder.get_settings_quality_menu(current),
                    parse_mode="HTML",
                )

            elif data == "settings_archive_part_menu":
                # Archive part-size preference. Create Archive reads this same key,
                # so the panel and a packed ZIP's split cannot disagree.
                current = _user_archive_part(user_id)
                await self.safe_edit(
                    query,
                    "📦 <b>Archive Part Size</b>\n\n"
                    f"Current: <b>{archive_split.label(current)}</b>\n"
                    "<i>How a packed archive is split before delivery. A ZIP larger "
                    "than the part size becomes .001/.002 volumes the recipient joins "
                    "by opening the first.</i>",
                    reply_markup=MediaMenuBuilder.get_settings_archive_part_menu(current),
                    parse_mode="HTML",
                )

            elif data.startswith("settings_set_archive_part:"):
                # Store the chosen part size (or arm the custom prompt, which
                # accepts a typed size like ``500MB`` or a count of equal parts).
                value = data.split(":", 1)[1]
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                elif value == "custom":
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_settings_archive_part"] = True
                    await self.safe_edit(
                        query,
                        "✏️ Send the archive part size (e.g. `500MB`, `1.5GB`) or a number of equal parts (e.g. `3`):",
                        reply_markup=MediaMenuBuilder.get_back_button(),
                    )
                else:
                    canonical = archive_split.normalize(value)
                    user_settings.set_user_setting(user_id, "archive_part", canonical)
                    await self.safe_edit(
                        query,
                        f"✅ Archive part size set to <b>{archive_split.label(canonical)}</b>.",
                        reply_markup=MediaMenuBuilder.get_settings_archive_part_menu(canonical),
                        parse_mode="HTML",
                    )

            elif data == "settings_slideshow_menu":
                # Slideshow preference. Stored under the key the bulk picker
                # writes, so the panel and the bulk menu cannot disagree.
                current = _user_slideshow_seconds(user_id)
                await self.safe_edit(
                    query,
                    "🎞️ <b>Slideshow</b>\n\n"
                    f"Current: <b>{current:g}s</b> per photo\n"
                    "<i>Applied when two or more photos are queued in a batch — they "
                    "become one slideshow video.</i>",
                    reply_markup=MediaMenuBuilder.get_settings_slideshow_menu(current),
                    parse_mode="HTML",
                )

            elif data == "settings_bulk_bitrate_menu":
                current = _user_bulk_extract_bitrate(user_id)
                await self.safe_edit(
                    query,
                    "🎵 <b>Batch Extract Bitrate</b>\n\n"
                    f"Current: <b>{current}</b>\n"
                    "<i>Applied when Apply Bulk pulls the audio out of a video.</i>",
                    reply_markup=MediaMenuBuilder.get_settings_bulk_bitrate_menu(current),
                    parse_mode="HTML",
                )

            elif data == "settings_preset_menu":
                current = _user_optimize_preset(user_id)
                await self.safe_edit(
                    query,
                    "⚡ <b>Optimize Preset</b>\n\n"
                    f"Current: <b>{BULK_PRESET_LABELS.get(current, current.title())}</b>\n"
                    "<i>What the next Optimize and Apply Bulk start from.</i>",
                    reply_markup=MediaMenuBuilder.get_settings_preset_menu(current),
                    parse_mode="HTML",
                )

            elif isinstance(data, str) and data.startswith("toggle_"):
                # toggle_<key>
                key = data.split("_", 1)[1]
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                else:
                    try:
                        new = user_settings.toggle_user_setting(user_id, key)
                        await self.safe_edit(query, f"✅ `{key}` set to {new}", parse_mode="Markdown")
                        with contextlib.suppress(BadRequest):
                            await query.answer("Setting updated")
                    except Exception:
                        logger.exception("Failed to toggle setting %s for user %s", key, user_id)
                        await self.safe_edit(query, "⚠️ Failed to change setting.")

            elif data == "reset_settings":
                # Reset user's settings to defaults (confirmation shown)
                if user_settings is None:
                    await self.safe_edit(query, "⚠️ Settings not available.")
                else:
                    try:
                        user_settings.clear_user_settings(user_id)
                        await self.safe_edit(query, "✅ Your settings have been reset to defaults.")
                        with contextlib.suppress(BadRequest):
                            await query.answer("Settings reset")
                    except Exception:
                        logger.exception("Failed to reset settings for user %s", user_id)
                        await self.safe_edit(query, "⚠️ Failed to reset settings.")

            elif isinstance(data, str) and data.startswith("cancel_job:"):
                # User pressed a Cancel button for a queued job
                try:
                    job_id = data.split(":", 1)[1]
                except Exception:
                    await self.safe_edit(query, "⚠️ Invalid cancel request.")
                    return

                try:
                    from utils.job_queue import cancel_job

                    # The outcome decides what the user is told: a job that has
                    # already delivered their file is not "cancelled", and the
                    # message they pressed the button on is a leftover the
                    # watcher failed to clean up rather than a job still in the
                    # queue. Claiming otherwise rewrote a finished job's
                    # hash into a cancelled one - and told the user a delivery
                    # they had already received never happened.
                    _outcome = await cancel_job(job_id)
                    if _outcome in ("done", "error"):
                        await self.safe_edit(query, f"✅ Job {job_id} already finished — nothing to cancel.")
                        with contextlib.suppress(BadRequest):
                            await query.answer("Job already finished")
                    elif _outcome == "missing":
                        await self.safe_edit(query, f"ℹ️ Job {job_id} is no longer in the queue.")
                        with contextlib.suppress(BadRequest):
                            await query.answer("Job not in the queue")
                    else:
                        await self.safe_edit(query, f"⏹️ Job {job_id} cancelled and removed from queue.")
                        with contextlib.suppress(BadRequest):
                            await query.answer("Job removed")
                except Exception:
                    logger.exception("Failed to cancel job %s", job_id)
                    await self.safe_edit(query, "⚠️ Failed to cancel job.")

            elif isinstance(data, str) and data.startswith("batch_cancel:"):
                # Stop button on a batch's progress message. The batch id rides in
                # the callback data, so the user never has to read it off a
                # message or type /cancelbatch to stop a batch.
                try:
                    batch_id = data.split(":", 1)[1]
                except Exception:
                    await self.safe_edit(query, "⚠️ Invalid batch cancel request.")
                    return

                try:
                    from utils.batch_pipeline import cancel_batch

                    # The stop takes the whole batch down itself: members flagged,
                    # queue and delayed entries pruned, the members' dedup keys
                    # dropped, and every ``ffmpeg:batch:<id>:*`` key removed apart
                    # from the tombstone that keeps a still-finishing worker from
                    # reposting the bar. The progress message's location comes back
                    # in ``report['message']`` so the bar can be deleted here.
                    report = await cancel_batch(batch_id=batch_id, requested_by=user_id)

                    # A batch can show two stoppable messages - the bot's summary and
                    # the worker's progress bar - and each carries its own Stop
                    # button. Stopping from one used to leave the other behind as a
                    # stale bar that nothing would ever remove, which reads exactly
                    # like a batch frozen at its last percentage. Take the batch's
                    # own progress message down as well, unless it is the one the
                    # user just pressed (that becomes the confirmation below).
                    _ref = report.get("message")
                    _pressed_id = getattr(getattr(query, "message", None), "message_id", None)
                    if _ref and _ref[1] != _pressed_id:
                        with contextlib.suppress(Exception):
                            await context.bot.delete_message(chat_id=_ref[0], message_id=_ref[1])

                    await self.safe_edit(
                        query,
                        "⏹️ Batch stopped.\n"
                        f"• Flagged {report['jobs']} job(s)\n"
                        f"• Removed {report['queued']} queued and {report['delayed']} waiting job(s)\n"
                        f"• Dropped {report.get('dedup', 0)} dedup key(s) and cleared the batch state",
                    )
                    with contextlib.suppress(BadRequest):
                        await query.answer("Batch stopped")
                except Exception:
                    logger.exception("Failed to cancel batch %s", batch_id)
                    await self.safe_edit(query, "⚠️ Failed to stop the batch.")

            elif isinstance(data, str) and data.startswith("batch_forward_cancel:"):
                # Stop button on a running batch forward. Unlike Apply Bulk, whose
                # jobs run in a worker and are stopped through Redis, the forward is
                # a loop in this process: the flag its loop reads between files is
                # all it takes, and the file being fetched right now finishes first.
                try:
                    run_key = data.split(":", 1)[1]
                except Exception:
                    await self.safe_edit(query, "⚠️ Invalid stop request.")
                    return

                cancel_flag = _batch_forward_cancel_flags.get(run_key)
                if cancel_flag is not None:
                    cancel_flag[0] = True
                    # The line keeps being refreshed while the current file goes
                    # out, so this is the last word until the run's own summary.
                    await self.safe_edit(query, "⏹️ Stopping after the file in progress…")
                    with contextlib.suppress(BadRequest):
                        await query.answer("Stopping after the current file")
                else:
                    # The run is over (or was never this one): say so rather than
                    # leave a button that appears to do nothing.
                    await self.safe_edit(query, "⏳ This forward already finished.")
                    with contextlib.suppress(BadRequest):
                        await query.answer("Already finished")

            elif isinstance(data, str) and data.startswith("cancel_dl:"):
                # User pressed the Cancel button during a userbot download
                try:
                    key = data.split(":", 1)[1]
                except Exception:
                    await self.safe_edit(query, "⚠️ Invalid cancel request.")
                    return

                cancel_flag = _download_cancel_flags.get(key)
                if cancel_flag is not None:
                    cancel_flag[0] = True
                    await self.safe_edit(query, "⏹️ Cancelling download...")
                    with contextlib.suppress(BadRequest):
                        await query.answer("Cancellation requested")
                else:
                    await self.safe_edit(query, "⏳ Download already completed or not found.")

            elif data == "add_thumb_instruction":
                # Provide instructions to the user for adding a custom thumbnail
                await self.safe_edit(
                    query,
                    "To add a custom thumbnail: reply to a photo with the command /addthumb",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("Close", callback_data="menu_main")]]),
                )

            elif data == "delete_custom_thumb":
                # Delete per-user thumbnail file if present
                try:
                    thumb_path = os.path.join(os.path.dirname(__file__), "thumbnails", f"{user_id}.jpg")
                    if os.path.exists(thumb_path):
                        os.remove(thumb_path)
                        await self.safe_edit(query, "🗑️ Custom thumbnail deleted.")
                    else:
                        await self.safe_edit(query, "⚠️ No custom thumbnail set.")
                except Exception:
                    logger.exception("Failed to delete custom thumbnail for user %s", user_id)
                    await self.safe_edit(query, "⚠️ Failed to delete thumbnail.")

            elif data == "thumbnail_grid":
                await self.create_thumbnail_grid(update, context, session)

            elif data == "add_subtitles":
                # Clear stale prompts before arming this one so the next upload is
                # routed here rather than into a previously armed flow.
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
                context.user_data["awaiting_subtitle_file"] = True
                await self.safe_edit(
                    query,
                    "➕ **Add Subtitles**\nSend subtitle file (.srt, .ass):",
                    reply_markup=MediaMenuBuilder.get_back_button(),
                )

            elif data == "burn_subtitles":
                # Ask user to send subtitle file to burn into current video
                current_file = session.get("current_file")
                if not current_file or current_file.get("type") != "video":
                    await self.safe_edit(query, "❌ No video file found to burn subtitles into.")
                else:
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    context.user_data["awaiting_burn_subtitle"] = True
                    await self.safe_edit(
                        query,
                        ("✏️ **Burn Subtitles**\nSend subtitle file (.srt, .ass) to burn into the current video:"),
                        reply_markup=MediaMenuBuilder.get_back_button(),
                    )

            # Information
            elif data == "info":
                await self.show_media_info(update, context, session)

            elif data == "noop":
                # Non-actionable placeholder button pressed; acknowledge silently.
                with contextlib.suppress(BadRequest):
                    await query.answer()
                return

            else:
                await self.safe_edit(query, f"Unknown command: {data}")
        except Exception as e:
            if _progress_outcome is not None:
                _progress_outcome["status"] = "error"
                _progress_outcome["message"] = "Operation failed."
            # Log unexpected exceptions along with callback metadata
            try:
                await self._log_bad_callback(
                    "callback_handler_exception",
                    {
                        "exception": repr(e),
                        "callback_data": data,
                    },
                    getattr(update.effective_user, "id", None),
                    getattr(update.effective_chat, "id", None),
                    getattr(getattr(query, "message", None), "message_id", None),
                )
            except Exception:
                logger.exception("Failed to persist callback_handler exception")

            # Optional debug dump of full Update JSON when enabled via env
            try:
                if os.environ.get("DEBUG_DUMP_UPDATES", "0").lower() in ("1", "true", "yes"):
                    dump_dir = os.path.join(os.path.dirname(__file__), "logs")
                    os.makedirs(dump_dir, exist_ok=True)
                    dump_path = os.path.join(dump_dir, "update_dumps.log")
                    try:
                        # Prefer structured dict if Update supports it
                        if hasattr(update, "to_dict"):
                            update_data = update.to_dict()
                        elif hasattr(update, "to_json"):
                            # to_json may return a JSON string
                            try:
                                update_data = json.loads(update.to_json())
                            except Exception:
                                update_data = {"repr": repr(update)}
                        else:
                            update_data = {"repr": repr(update)}

                        entry = {
                            "timestamp": utc_iso(),
                            "update_id": getattr(update, "update_id", None),
                            "callback_data": data,
                            "exception": repr(e),
                            "update": update_data,
                        }
                        with open(dump_path, "a", encoding="utf-8") as fh:
                            fh.write(json.dumps(entry, ensure_ascii=False, default=str) + "\n")
                        logger.info("Wrote update dump to %s", dump_path)
                    except Exception:
                        logger.exception("Failed writing update dump for callback exception")
            except Exception:
                logger.exception("Failed to evaluate DEBUG_DUMP_UPDATES")

            logger.exception("Unhandled exception in callback_handler: %s", e)
            try:
                await self.safe_edit(query, "⚠️ Internal error while handling the button. Try again later.")
            except Exception:
                # Best-effort only
                logger.exception("Failed to notify user after callback_handler exception")
            return
        finally:
            if _progress_finished is not None:
                _progress_finished.set()
            if _progress_watch_task is not None:
                try:
                    await asyncio.wait_for(_progress_watch_task, timeout=5)
                except TimeoutError:
                    _progress_watch_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await _progress_watch_task
            # Whatever the branch did - delivered, queued a job, reported a
            # failure or returned early - the action this press claimed is free
            # again. Queued work is tracked by its own job, not by this marker.
            self._release_inline_op(_inline_session, _inline_key)

    # ========== IMPLEMENTATION METHODS ==========

    async def show_mp3_quality_menu(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Show the MP3 quality picker used before extracting audio from a video."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file.get("type") != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        # The file's own pick wins; otherwise the bitrate from /usersettings, so
        # the preference the user set is what the picker opens on - and the menu
        # states the value in force and which of the two it is.
        current = _effective_audio_bitrate(current_file, update.effective_user.id)
        await self.safe_edit(
            query,
            "🎵 **Extract Audio (MP3)**\n"
            f"Bitrate in force: **{current}** ({_audio_bitrate_source(current_file)})\n"
            f"{current} keeps the file small and still sounds good.",
            reply_markup=MediaMenuBuilder.get_mp3_quality_menu(current),
        )

    async def extract_audio(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Extract the audio track of the current media ("Audio Only" button).

        Videos go through the MP3 quality picker; audio files go through the
        bitrate picker, which re-encodes them at the chosen quality.
        """
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file:
            await self.safe_edit(query, "❌ No file found.")
            return

        if current_file.get("type") == "video":
            await self.show_mp3_quality_menu(update, context, session)
            return

        if current_file.get("type") == "audio":
            await self.safe_edit(
                query,
                "🎚️ Choose the target bitrate for this audio:",
                reply_markup=MediaMenuBuilder.get_bitrate_menu(
                    "audio",
                    _effective_audio_bitrate(current_file, update.effective_user.id),
                ),
            )
            return

        await self.safe_edit(query, "❌ Audio can only be extracted from a video or audio file.")

    async def extract_video(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Extract the video track only (audio/subtitles dropped) into an MP4.

        This is the "🎬 Video Only" action of the extraction menu; "All Streams"
        (``extract_streams``) keeps every track and delivers a ZIP instead.
        """
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")
        user_id = update.effective_user.id

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        # ── Cancel any stale pipeline job so user's specific settings take effect ──
        if current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "extract_video", user_id)

        await self.safe_edit(query, "🎬 Extracting video (without audio)...")

        # ── Store conversion metadata so the BigFilePipeline knows what to produce ──
        current_file["_pipeline_ffmpeg_args"] = list(_EXTRACT_VIDEO_FFMPEG_ARGS)
        current_file["_pipeline_output_ext"] = ".mp4"
        current_file["_pipeline_conversion_type"] = "extract_video"
        current_file["_pipeline_caption"] = _metadata_caption(current_file)
        session["current_file"] = current_file

        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return
        # If the pipeline queued a job (big file), watch it and return.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{_pipeline_job_id}")]]
            )
            await self.safe_edit(
                query,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the video when ready.",
                reply_markup=kb,
            )
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, _pipeline_job_id, bot=context.bot))
            return

        # Enqueue the job so a worker handles the encoding, progress and delivery
        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file['id']}_video_only.mp4")
        job_id = str(uuid.uuid4())
        job = {
            "job_id": job_id,
            "input_path": self._local_copy(current_file),
            "input_key": current_file.get("input_key"),
            "output_path": output_path,
            # Keeps the delivered filename derived from the original name.
            "original_filename": current_file.get("name") or os.path.basename(output_path),
            "ffmpeg_args": list(_EXTRACT_VIDEO_FFMPEG_ARGS),
            "output_ext": ".mp4",
            "type": "extract_video",
            "progress_channel": f"ffmpeg:progress:{job_id}",
            "chat_id": update.effective_chat.id if update and update.effective_chat else None,
            "thumbnail": current_file.get("thumbnail"),
            "caption": "✅ Video extracted (audio removed)",
            "cleanup_input": True,
            "cleanup_output": False,
        }

        try:
            try:
                job["request_id"] = getattr(update, "request_id", None)
            except Exception:
                job["request_id"] = None
            await enqueue_job(job)
        except Exception:
            logger.exception("Failed to enqueue extract_video job")
            await self.safe_edit(query, "❌ Failed to queue extraction.")
            return

        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]])
        await self.safe_edit(query, f"✅ Job queued (ID: {job_id}). I'll send the video when ready.", reply_markup=kb)
        with contextlib.suppress(RuntimeError):
            asyncio.create_task(self._watch_job_progress(query, job_id, bot=context.bot))

    async def _enqueue_keyed_job(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        current_file: dict,
        output_path: str,
        ffmpeg_args: list | None,
        output_ext: str,
        job_type: str,
        caption: str | None = None,
        query=None,
        notify=None,
        superseded=None,
        extra: dict | None = None,
    ) -> bool:
        """Queue a worker job whose source is an object-storage key.

        Handlers fall back to this when the session has no local copy of the
        media but the media cache already knows where its whole object lives
        (the repeat case: tier-1 cache reuse sets ``path = None`` and leaves
        ``input_key``). The worker reads that object itself, so there is no
        Telegram download and no Pyrogram. Returns True when the job was
        queued, False when no key was available or enqueueing failed.

        ``extra`` adds job-type specific fields (trim's ``start_time``/
        ``end_time``, an explicit ``output_filename``) on top of the common
        payload, so a repeat is served from the stored object rather than a
        fresh Pyrogram fetch.
        """
        input_key = current_file.get("input_key")
        if not input_key:
            return False
        job_id = str(uuid.uuid4())
        job = {
            "job_id": job_id,
            "input_path": self._local_copy(current_file),
            "input_key": input_key,
            "output_path": output_path,
            "original_filename": current_file.get("name") or os.path.basename(output_path),
            "ffmpeg_args": ffmpeg_args,
            "output_ext": output_ext,
            "progress_channel": f"ffmpeg:progress:{job_id}",
            # Delivery target and the user whose userbot session may carry the
            # result: an output over the Bot API limit (large audio, video) is
            # uploaded by that userbot, so this field is what makes the delivery
            # - the one Telegram step a repeat genuinely cannot avoid - work.
            "chat_id": update.effective_chat.id if update and update.effective_chat else None,
            "user_id": update.effective_user.id if update and update.effective_user else None,
            "thumbnail": current_file.get("thumbnail"),
            "caption": caption or _metadata_caption(current_file),
            "type": job_type,
            # The media identity and original size: the worker uses them to
            # estimate the download budget and to recover the stored copy from
            # the media registry if the key were ever replaced.
            "file_unique_id": current_file.get("file_unique_id"),
            "file_size": current_file.get("size"),
            "cleanup_input": True,
            "cleanup_output": False,
            # NOTE: `source_chat_id` / `source_message_id` are deliberately left
            # off. The worker reads the source over Telegram first whenever they
            # are present (it prefers MTProto over bucket egress); omitting them
            # is what keeps a repeat served from the stored object instead of
            # re-fetching the media over Telegram.
        }
        if extra:
            job.update(extra)
        # Hand the ingest's probe verdict to the worker so it skips the redundant
        # storage range-probe and reports real progress.
        _src_meta = current_file.get("_source_metadata")
        if isinstance(_src_meta, dict) and _src_meta:
            with contextlib.suppress(Exception):
                from utils.bigfile_pipeline import _flatten_source_meta

                job.update(_flatten_source_meta(_src_meta))
        try:
            job["request_id"] = getattr(update, "request_id", None)
        except Exception:
            job["request_id"] = None
        try:
            await enqueue_job(job)
        except Exception:
            logger.exception("Failed to enqueue keyed %s job", job_type)
            return False
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]])
        text = f"⏳ Queued {job_type.replace('_', ' ')} — job {job_id[:8]}"
        _queued_message = None
        if notify is not None:
            _queued_message = await notify(text, reply_markup=kb)
        elif query is not None:
            _queued_message = await self.safe_edit(query, text, reply_markup=kb)
        await self._watch_queued_message(query, context, job_id, _queued_message, superseded)
        return True

    async def _enqueue_worker_job(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        current_file: dict,
        *,
        output_path: str,
        ffmpeg_args: list | None,
        output_ext: str,
        job_type: str,
        caption: str | None = None,
        delivery_name: str | None = None,
        query=None,
        notify=None,
        superseded=None,
    ) -> bool:
        """Queue this file's conversion for a worker, from disk or from storage.

        The sibling of :meth:`_enqueue_keyed_job`, for the case that one cannot
        serve: the media is on *this* disk but there is no stored object to name
        (a source the Bot API size limit forced through the userbot). Both ends
        are handed over - the local path, which a worker sharing this filesystem
        reads directly, and the Telegram chat/message the media came from, which
        lets a worker on any other host fetch it over MTProto. A job with none of
        those is exactly the one that dies as "the source is missing from
        storage", so nothing is queued when neither exists.

        ``cleanup_input`` stays off deliberately: these bytes are the session's
        own copy of the media, still pointed at by ``current_file`` for every
        other action, and a worker must not delete them out from under it.
        """
        path = self._local_copy(current_file)
        input_key = current_file.get("input_key")
        if not path and not input_key:
            return False
        forward = current_file.get("forward") or {}
        source_chat = current_file.get("chat_id") or forward.get("chat_id")
        source_msg = current_file.get("msg_id") or current_file.get("message_id") or forward.get("message_id")
        job_id = str(uuid.uuid4())
        job = {
            "job_id": job_id,
            "input_path": path,
            "input_key": input_key,
            "output_path": output_path,
            # The delivered name comes from the media, never from the transient
            # output path this store wrote it under.
            "original_filename": delivery_name or current_file.get("name") or os.path.basename(output_path),
            "ffmpeg_args": ffmpeg_args,
            "output_ext": output_ext,
            "progress_channel": f"ffmpeg:progress:{job_id}",
            "chat_id": update.effective_chat.id if update and update.effective_chat else None,
            "user_id": update.effective_user.id if update and update.effective_user else None,
            "message_id": source_msg,
            # Where the media can be read from if this disk cannot be seen.
            "source_chat_id": source_chat,
            "source_message_id": source_msg,
            "file_unique_id": current_file.get("file_unique_id"),
            "file_size": current_file.get("size"),
            "thumbnail": None if output_ext == ".mp3" else current_file.get("thumbnail"),
            "caption": caption or _metadata_caption(current_file),
            "type": job_type,
            "cleanup_input": False,
            "cleanup_output": False,
        }
        try:
            job["request_id"] = getattr(update, "request_id", None)
        except Exception:
            job["request_id"] = None
        try:
            await enqueue_job(job)
        except Exception:
            logger.exception("Failed to enqueue %s job for %s", job_type, path or input_key)
            return False
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]])
        text = f"⏳ Queued {job_type.replace('_', ' ')} — job {job_id[:8]}"
        _queued_message = None
        if notify is not None:
            _queued_message = await notify(text, reply_markup=kb)
        elif query is not None:
            _queued_message = await self.safe_edit(query, text, reply_markup=kb)
        await self._watch_queued_message(query, context, job_id, _queued_message, superseded)
        return True

    async def convert_to_mp3(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        bitrate: str | None = None,
    ):
        """Extract MP3 audio from the current video and deliver it as playable audio.

        ``bitrate`` is the requested audio bitrate (e.g. ``"128k"``). When it is
        omitted the bitrate previously chosen for this file — or the 128k
        default — is used. The original media name is preserved for delivery.
        """
        query = getattr(update, "callback_query", None)
        message = getattr(update, "message", None)

        if query is None and message is None:
            logger.warning("convert_to_mp3 invoked without callback_query or message")
            return

        async def notify(text, **kwargs):
            """Report progress through whichever update context triggered this run.

            Returns what the send returned - a ``Message`` for a typed request, a
            bool for a button - because a typed request's acknowledgement is a
            message of its own, and the queued path has to be able to remove it.
            """
            if query is not None:
                return await self.safe_edit(query, text, **kwargs)
            return await message.reply_text(text)

        current_file = session.get("current_file")
        user_id = update.effective_user.id

        if not current_file or current_file.get("type") != "video":
            await notify("❌ No video file found.")
            return

        audio_bitrate = _effective_audio_bitrate(current_file, user_id, override=bitrate)
        current_file["audio_bitrate"] = audio_bitrate
        # The bitrate is a setting as much as an argument: keep it, so the next
        # conversion without a quality of its own uses it and the quality picker
        # reads it back.
        _remember_audio_bitrate(update, audio_bitrate)
        session["current_file"] = current_file
        delivery_name = _audio_delivery_name(current_file.get("name"), current_file.get("id"))
        caption = _metadata_caption(current_file)

        # Conversion quota enforcement
        if not await self._check_conversion_quota(update, context):
            return

        # Check rate limiting
        conversion_limiter = context.application.bot_data.get("conversion_rate_limiter")
        if conversion_limiter:
            allowed, limit_message = await conversion_limiter.can_convert(str(user_id))
            if not allowed:
                await notify(limit_message)
                return

        # Check queue status
        active_count = len(self.active_conversions)
        max_conversions = getattr(self, "_max_conversions", 1)

        # Kept so the queued path below can drop it: it says what is being asked
        # for, not what the job is doing, and the job gets a message that says
        # the second one live.
        if active_count >= max_conversions:
            queue_position = active_count - max_conversions + 1
            _ack = await notify(
                f"⏳ Queue position: #{queue_position}\n"
                f"Active conversions: {active_count}/{max_conversions}\n"
                f"Your conversion will start soon...",
            )
        else:
            _ack = await notify(f"🎵 Converting to MP3 ({audio_bitrate})...")

        async def do_conversion():
            # Lock the input file to prevent concurrent access
            output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
            with contextlib.suppress(OSError):
                os.makedirs(output_dir, exist_ok=True)
            # Transient on-disk name; ``delivery_name`` carries the original name.
            output_path = os.path.join(output_dir, f"{current_file['id']}_audio.mp3")

            async def _deliver():
                """Send the extracted MP3, over the Bot API's ceiling included."""
                # This used to be the one place that answered "too large" with a
                # refusal ("try compression first"), even though the userbot tier
                # exists for exactly this and the extraction had already run: a
                # long video's track is over the ceiling at 320k, and the request
                # was thrown away after the encode. It takes the shared delivery
                # now, so an over-limit track is carried over MTProto instead.
                await self._deliver_inline_result(
                    update,
                    context,
                    output_path,
                    current_file,
                    kind="audio",
                    delivery_name=delivery_name,
                    caption=caption,
                    notify=notify,
                )

            if AsyncFileLock:
                # Defensive: ensure we have a concrete file path before attempting locks
                path = self._local_copy(current_file)
                if not path:
                    await notify("❌ Local file missing. Try re-downloading or use the web uploader.")
                    return

                lock = await AsyncFileLock.acquire(path)
                async with lock:
                    success = await self.converter.extract_audio_from_video(path, output_path, "mp3", audio_bitrate)

                    if success and os.path.exists(output_path):
                        await _deliver()
                        os.remove(output_path)
                    else:
                        await notify("❌ Conversion failed.")

                await AsyncFileLock.release(path)
            else:
                # Fallback without locking
                success = await self.converter.extract_audio_from_video(
                    self._local_copy(current_file),
                    output_path,
                    "mp3",
                    audio_bitrate,
                )

                if success and os.path.exists(output_path):
                    await _deliver()
                    os.remove(output_path)
                else:
                    await notify("❌ Conversion failed.")

        # ── Store conversion metadata so the BigFilePipeline knows what to produce ──
        # The pipeline derives the delivered filename from ``original_filename``
        # (i.e. ``current_file["name"]``), so the original name is preserved.
        current_file["_pipeline_ffmpeg_args"] = ["-vn", "-acodec", "libmp3lame", "-ab", audio_bitrate]
        current_file["_pipeline_output_ext"] = ".mp3"
        current_file["_pipeline_conversion_type"] = "extract_audio"
        current_file["_pipeline_caption"] = caption
        session["current_file"] = current_file

        current_file, _pipeline_notice = await self._ensure_local_media(
            update, context, session, current_file, notify=notify
        )
        if current_file is None:
            return
        # The pipeline queued the conversion itself: it owns the fetch,
        # the encode and the delivery, so queueing a second job for the
        # same file here would convert and send it twice.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            await self._watch_pipeline_job(
                update,
                context,
                _pipeline_job_id,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the MP3 when ready.",
                query=query,
                message=message,
                notice=_pipeline_notice,
                superseded=_ack,
            )
            return

        # ── Cancel any stale pipeline job so user's specific settings take effect ──
        if current_file and current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "convert_to_mp3", user_id)

        # ── No local copy: the source is already in object storage (a repeat
        #    answered from the media cache). Queue the worker with the key so it
        #    reads the stored object instead of a None path. ──
        local_input = self._local_copy(current_file)
        if not (local_input and os.path.exists(local_input)):
            queued = await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=os.path.join(
                    getattr(config, "OUTPUT_PATH", "storage/output"), f"{current_file['id']}_audio.mp3"
                ),
                ffmpeg_args=current_file.get("_pipeline_ffmpeg_args"),
                output_ext=".mp3",
                job_type="extract_audio",
                caption=caption,
                query=query,
                notify=notify,
                superseded=_ack,
            )
            if not queued:
                await notify("❌ Local file missing. Try re-downloading or use the web uploader.")
            return

        await self._run_with_concurrency_limit(user_id, "mp3_conversion", do_conversion())

    async def compress_video(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        crf: str,
    ):
        """Compress video with specified CRF.

        Accepts either a callback (a preset button) or a plain text message (the
        custom-CRF prompt), so a value typed after "Custom" is actually used and
        acknowledged instead of hitting an early ``_require_callback`` return.
        """
        query = getattr(update, "callback_query", None)
        message = getattr(update, "message", None)
        if query is None and message is None:
            logger.warning("compress_video invoked without callback_query or message")
            return

        async def notify(text, **kwargs):
            """Report progress through whichever update context triggered this run."""
            if query is not None:
                await self.safe_edit(query, text, **kwargs)
            else:
                await message.reply_text(text, **kwargs)

        user_id = update.effective_user.id

        if not await self._check_conversion_quota(update, context):
            return

        if crf == "custom":
            # Clear previous prompts *before* arming this one (the loop would
            # otherwise delete the flag we just set) and stop here so the value
            # typed by the user is the one that gets used.
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            context.user_data["awaiting_crf"] = True
            await notify("✏️ Enter CRF value (18-51, lower=better quality):")
            return

        current_file = session.get("current_file")
        if not current_file or current_file["type"] != "video":
            await notify("❌ No video file found.")
            return

        active_count = len(self.active_conversions)
        max_conversions = getattr(self, "_max_conversions", 1)

        if active_count >= max_conversions:
            queue_position = active_count - max_conversions + 1
            await notify(
                f"⏳ Queue position: #{queue_position}\n"
                f"Active conversions: {active_count}/{max_conversions}\n"
                f"Your compression will start soon...",
            )
        else:
            await notify(f"📉 Compressing with CRF {crf}...")

        async def do_compression():
            output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
            with contextlib.suppress(OSError):
                os.makedirs(output_dir, exist_ok=True)
            output_path = os.path.join(output_dir, f"{current_file['id']}_compressed.mp4")

            # Map resolution presets
            resolution_map = {
                "4k_to_1080": ("1920", "1080"),
                "1080_to_720": ("1280", "720"),
            }

            _local = self._local_copy(current_file)
            if crf in resolution_map:
                width, height = resolution_map[crf]
                success = await self.converter.change_resolution(_local, output_path, int(width), int(height))
            else:
                # default optimize path: treat crf as an integer when possible
                crf_value = int(crf) if isinstance(crf, str) and crf.isdigit() else 28
                success = await self.converter.optimize_video(_local, output_path, "medium", crf_value)

            if success and os.path.exists(output_path):
                file_size = os.path.getsize(output_path)
                if file_size > 2 * 1024**3:  # 2GB
                    await notify(
                        f"❌ Compressed file still too large ({file_size // 1024 // 1024}MB).\nTry higher compression.",
                    )
                    with contextlib.suppress(OSError):
                        os.remove(output_path)
                else:
                    await self._send_video_result(
                        context.bot,
                        update.effective_chat.id,
                        output_path,
                        caption=_metadata_caption(current_file),
                        delivery_name=_video_delivery_name(current_file, output_path),
                        upload_mode=_user_upload_mode(update.effective_user.id),
                    )
                    with contextlib.suppress(OSError):
                        os.remove(output_path)
                    await notify(f"✅ Compression complete (CRF {crf}). Here is your file.")
            else:
                await notify("❌ Compression failed.")

        # ── Store conversion metadata so the BigFilePipeline knows what to produce ──
        _crf_value = int(crf) if isinstance(crf, str) and crf.isdigit() else 28
        current_file["_pipeline_ffmpeg_args"] = [
            "-c:v",
            "libx264",
            "-preset",
            "medium",
            "-crf",
            str(_crf_value),
            "-movflags",
            "+faststart",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
        ]
        current_file["_pipeline_output_ext"] = ".mp4"
        current_file["_pipeline_conversion_type"] = "compress_video"
        current_file["_pipeline_caption"] = _metadata_caption(current_file)
        session["current_file"] = current_file

        current_file, _ = await self._ensure_local_media(update, context, session, current_file, notify=notify)
        if current_file is None:
            return
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{_pipeline_job_id}")]]
            )
            await notify(
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the compressed video when ready.",
                reply_markup=kb,
            )
            if query is not None:
                with contextlib.suppress(RuntimeError):
                    asyncio.create_task(self._watch_job_progress(query, _pipeline_job_id, bot=context.bot))
            return

        # ── Cancel any stale pipeline job so user's specific settings take effect ──
        if current_file and current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "compress_video", user_id)

        # ── No local copy: the source is already in object storage (a repeat
        #    answered from the media cache). Queue the worker with the key. ──
        local_input = self._local_copy(current_file)
        if not (local_input and os.path.exists(local_input)):
            queued = await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=os.path.join(
                    getattr(config, "OUTPUT_PATH", "storage/output"), f"{current_file['id']}_compressed.mp4"
                ),
                ffmpeg_args=current_file.get("_pipeline_ffmpeg_args"),
                output_ext=".mp4",
                job_type="compress_video",
                caption=current_file.get("_pipeline_caption"),
                query=query,
                notify=notify,
            )
            if not queued:
                await notify("❌ Local file missing. Try re-downloading or use the web uploader.")
            return

        await self._run_with_concurrency_limit(user_id, "compression", do_compression())

    @staticmethod
    def _video_merge_candidates(session: dict) -> list[dict]:
        candidates = []
        seen = set()
        for raw in session.get("bulk_list") or []:
            item = _normalize_bulk_item(raw)
            if not item or item.get("type") != "video":
                continue
            key = _bulk_item_key(item)
            key = str(key) if key is not None else None
            if key is not None and key in seen:
                continue
            if key is not None:
                seen.add(key)
            candidates.append(dict(item))
        return candidates

    @staticmethod
    def _video_merge_item_error(item: dict) -> str | None:
        if item.get("type") != "video":
            return "video only"
        source_name = item.get("source_name") or item.get("name") or item.get("path") or ""
        if os.path.splitext(str(source_name))[1].lower() != ".mp4":
            return "MP4 only"
        try:
            size = int(item.get("size"))
        except (TypeError, ValueError):
            return "size unavailable"
        if size <= 0:
            return "size unavailable"
        if size > _VIDEO_MERGE_MAX_BYTES:
            return "over 500 MB"
        return None

    @classmethod
    def _video_merge_ready(cls, session: dict) -> bool:
        selected = session.get("video_merge_selection")
        return (
            isinstance(selected, list)
            and len(selected) == _VIDEO_MERGE_MAX_COUNT
            and all(isinstance(item, dict) and cls._video_merge_item_error(item) is None for item in selected)
        )

    async def _show_video_merge_selection(self, query, session: dict) -> None:
        selected = session.get("video_merge_selection")
        if not isinstance(selected, list):
            selected = []
            session["video_merge_selection"] = selected

        lines = [
            "🔀 <b>Merge Videos</b>",
            f"Kept: <b>{len(selected)}/{_VIDEO_MERGE_MAX_COUNT}</b> (exactly {_VIDEO_MERGE_MAX_COUNT} required)",
            f"Limit: {_VIDEO_MERGE_MAX_BYTES // (1024 * 1024)} MB per video · MP4 only",
        ]
        remove_labels = []
        valid_count = 0
        for index, item in enumerate(selected):
            name = _bulk_display_name(item)
            remove_labels.append(str(index + 1))
            reason = self._video_merge_item_error(item)
            if reason is None:
                size_mb = int(item["size"]) / (1024 * 1024)
                status = f"✅ {size_mb:.1f} MB"
                valid_count += 1
            else:
                status = f"❌ {reason}"
            lines.append(f"{index + 1}. {html.escape(name)} — {status}")

        if not selected:
            lines.extend(
                [
                    "",
                    "No videos detected yet. Send or forward videos here; they are added automatically.",
                ]
            )
        elif len(selected) > _VIDEO_MERGE_MAX_COUNT:
            lines.extend(["", f"Remove videos until exactly {_VIDEO_MERGE_MAX_COUNT} remain."])
        elif valid_count != _VIDEO_MERGE_MAX_COUNT:
            lines.extend(["", "Remove invalid entries or send MP4 videos under the size limit."])

        await self.safe_edit(
            query,
            "\n".join(lines),
            reply_markup=MediaMenuBuilder.get_video_merge_review_menu(
                remove_labels,
                self._video_merge_ready(session),
            ),
            parse_mode="HTML",
        )

    async def _prepare_video_merge_sources(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        notify,
    ) -> tuple[list[str], list[str]]:
        """Fetch exactly the selected Telegram sources one at a time.

        Stored objects are not reused because the cache records a Telegram
        unique ID and byte size, not a content digest; a same-size replacement
        cannot be ruled out. A forced isolated refresh downloads the exact
        queued Telegram file ID and refuses nearby-message substitutions.
        """
        selected = session.get("video_merge_selection")
        if not self._video_merge_ready(session):
            raise ValueError("Choose exactly two videos that are MP4 and at most 500 MB each.")

        user_id = getattr(getattr(update, "effective_user", None), "id", None)
        paths: list[str] = []
        owned_paths: list[str] = []

        try:
            for index, queued_item in enumerate(selected, 1):
                item = dict(queued_item)
                name = _bulk_display_name(item)
                expected_size = int(item["size"])
                await notify(f"📥 Preparing video {index}/{_VIDEO_MERGE_MAX_COUNT}: {name}")

                isolated_item = dict(queued_item)
                had_current = "current_file" in session
                previous = session.get("current_file")
                # A merge input is fetched for the merge, never converted on its own.
                _clear_pipeline_conversion(isolated_item)
                session["current_file"] = isolated_item
                try:
                    await self._ensure_current_file_downloaded(
                        update,
                        context,
                        session,
                        force_refresh=True,
                    )
                except Exception as exc:
                    for candidate in (isolated_item.get("path"), isolated_item.get("_local_input_path")):
                        if candidate and os.path.exists(candidate):
                            owned_paths.append(candidate)
                    raise RuntimeError(f"Could not fetch the exact source for {name}: {exc}") from exc
                finally:
                    if had_current:
                        session["current_file"] = previous
                    else:
                        session.pop("current_file", None)
                    if user_id is not None:
                        self._persist_session(user_id)
                source_path = self._local_copy(isolated_item)
                if not source_path:
                    for candidate in (isolated_item.get("path"), isolated_item.get("_local_input_path")):
                        if candidate and os.path.exists(candidate):
                            owned_paths.append(candidate)
                    raise RuntimeError(f"Exact source unavailable for {name}; no nearby message was substituted.")
                owned_paths.append(source_path)

                actual_size = os.path.getsize(source_path)
                if actual_size != expected_size:
                    raise RuntimeError(
                        f"Size check failed for {name}: expected {expected_size} bytes, received {actual_size}."
                    )
                if actual_size > _VIDEO_MERGE_MAX_BYTES:
                    raise RuntimeError(f"{name} exceeds the 500 MB per-video merge limit.")

                from utils.ffmpeg_runner import probe_media

                metadata = await probe_media(source_path)
                formats = set(str(metadata.get("format_name") or "").lower().split(","))
                if "mp4" not in formats or int(metadata.get("video_streams") or 0) < 1:
                    raise RuntimeError(f"{name} is not a valid MP4 video.")
                paths.append(source_path)

            return paths, owned_paths
        except Exception:
            for path in owned_paths:
                with contextlib.suppress(OSError):
                    os.remove(path)
            raise

    @staticmethod
    def _audio_merge_candidates(session: dict) -> list[dict]:
        candidates = []
        seen = set()
        for raw in session.get("bulk_list") or []:
            item = _normalize_bulk_item(raw)
            if not item or item.get("type") != "audio":
                continue
            key = _bulk_item_key(item)
            key = str(key) if key is not None else None
            if key is not None and key in seen:
                continue
            if key is not None:
                seen.add(key)
            candidates.append(dict(item))
        return candidates

    @staticmethod
    def _audio_merge_item_error(item: dict) -> str | None:
        if item.get("type") != "audio":
            return "audio only"
        source_name = item.get("source_name") or item.get("name") or item.get("path") or ""
        if os.path.splitext(str(source_name))[1].lower() not in _AUDIO_EXTS:
            return "unsupported audio format"
        try:
            size = int(item.get("size"))
            max_size = int(MAX_FILE_SIZE)
        except (TypeError, ValueError):
            return "size unavailable"
        if size <= 0:
            return "size unavailable"
        if size > max_size:
            return f"over {max_size // (1024 * 1024)} MB"
        return None

    @classmethod
    def _audio_merge_ready(cls, session: dict) -> bool:
        selected = session.get("audio_merge_selection")
        return (
            isinstance(selected, list)
            and len(selected) >= 2
            and len(selected) <= _BULK_LIST_LIMIT
            and all(isinstance(item, dict) and cls._audio_merge_item_error(item) is None for item in selected)
        )

    async def _show_audio_merge_selection(self, query, session: dict) -> None:
        selected = session.get("audio_merge_selection")
        if not isinstance(selected, list):
            selected = []
            session["audio_merge_selection"] = selected

        lines = [
            "🔀 <b>Merge Audio</b>",
            f"Kept: <b>{len(selected)}</b> audio file(s) (at least 2 required)",
        ]
        remove_labels = []
        valid_count = 0
        for index, item in enumerate(selected):
            name = _bulk_display_name(item)
            remove_labels.append(str(index + 1))
            reason = self._audio_merge_item_error(item)
            if reason is None:
                size_mb = int(item["size"]) / (1024 * 1024)
                status = f"✅ {size_mb:.1f} MB"
                valid_count += 1
            else:
                status = f"❌ {reason}"
            lines.append(f"{index + 1}. {html.escape(name)} — {status}")

        if not selected:
            lines.extend(
                ["", "No audio files detected yet. Send or forward audio files here; they are added automatically."]
            )
        elif valid_count != len(selected) or len(selected) < 2:
            lines.extend(["", "Remove invalid entries or send at least two supported audio files."])

        await self.safe_edit(
            query,
            "\n".join(lines),
            reply_markup=MediaMenuBuilder.get_audio_merge_review_menu(
                remove_labels,
                self._audio_merge_ready(session),
            ),
            parse_mode="HTML",
        )

    async def _prepare_audio_merge_sources(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        notify,
    ) -> tuple[list[str], list[str]]:
        """Refresh and validate each selected Telegram audio source sequentially."""
        selected = session.get("audio_merge_selection")
        if not self._audio_merge_ready(session):
            raise ValueError("Choose at least two supported audio files.")

        user_id = getattr(getattr(update, "effective_user", None), "id", None)
        paths: list[str] = []
        owned_paths: list[str] = []
        try:
            for index, queued_item in enumerate(selected, 1):
                item = dict(queued_item)
                name = _bulk_display_name(item)
                expected_size = int(item["size"])
                await notify(f"📥 Preparing audio {index}/{len(selected)}: {name}")

                had_current = "current_file" in session
                previous = session.get("current_file")
                item["name"] = item.get("source_name") or item.get("name") or item.get("path")
                # A merge input is fetched for the merge, never converted on its own.
                _clear_pipeline_conversion(item)
                session["current_file"] = item
                try:
                    await self._ensure_current_file_downloaded(
                        update,
                        context,
                        session,
                        force_refresh=True,
                    )
                except Exception as exc:
                    for candidate in (item.get("path"), item.get("_local_input_path")):
                        if candidate and os.path.exists(candidate):
                            owned_paths.append(candidate)
                    raise RuntimeError(f"Could not fetch the exact source for {name}: {exc}") from exc
                finally:
                    if had_current:
                        session["current_file"] = previous
                    else:
                        session.pop("current_file", None)
                    if user_id is not None:
                        self._persist_session(user_id)

                source_path = self._local_copy(item)
                if not source_path:
                    for candidate in (item.get("path"), item.get("_local_input_path")):
                        if candidate and os.path.exists(candidate):
                            owned_paths.append(candidate)
                    raise RuntimeError(f"Exact source unavailable for {name}; no nearby message was substituted.")
                owned_paths.append(source_path)

                actual_size = os.path.getsize(source_path)
                if actual_size != expected_size:
                    raise RuntimeError(
                        f"Size check failed for {name}: expected {expected_size} bytes, received {actual_size}."
                    )
                if actual_size > int(MAX_FILE_SIZE):
                    raise RuntimeError(f"{name} exceeds the maximum allowed file size.")

                from utils.ffmpeg_runner import probe_media

                metadata = await probe_media(source_path)
                if int(metadata.get("audio_streams") or 0) < 1:
                    raise RuntimeError(f"{name} does not contain a readable audio stream.")
                paths.append(source_path)

            return paths, owned_paths
        except Exception:
            for path in owned_paths:
                with contextlib.suppress(OSError):
                    os.remove(path)
            raise

    async def merge_videos(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        *,
        post: str | None = None,
        trim: tuple | None = None,
        target_format: str | None = None,
    ):
        """Merge the two videos currently kept in the auto-detected review list."""
        if not await self._require_callback(update):
            return
        query = update.callback_query

        if not await self._check_conversion_quota(update, context):
            return

        async def notify(text: str, **kwargs) -> None:
            await self.safe_edit(query, text, **kwargs)

        await self._merge_videos_core(
            update, context, session, notify=notify, post=post, trim=trim, target_format=target_format
        )

    async def _merge_videos_core(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        *,
        notify,
        post: str | None = None,
        trim: tuple | None = None,
        target_format: str | None = None,
    ) -> None:
        """Fetch, validate, compress, and deliver the two explicitly kept videos."""
        user_id = getattr(getattr(update, "effective_user", None), "id", None)
        if session.get("_video_merge_running"):
            await notify("⏳ A merge is already running for this account.")
            return
        if not self._video_merge_ready(session):
            await self._show_video_merge_selection(
                getattr(update, "callback_query", None),
                session,
            ) if getattr(update, "callback_query", None) else await notify(
                "❌ Choose exactly two MP4 videos, each no larger than 500 MB."
            )
            return

        session["_video_merge_running"] = True

        async def _run_merge() -> None:
            owned_inputs: list[str] = []
            produced_paths: set[str] = set()
            preserve_merged = False
            try:
                input_paths, owned_inputs = await self._prepare_video_merge_sources(
                    update,
                    context,
                    session,
                    notify,
                )
                output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
                os.makedirs(output_dir, exist_ok=True)
                token = uuid.uuid4().hex
                merged_path = os.path.join(output_dir, f"merged_{user_id or 'user'}_{token}.mp4")
                produced_paths.add(merged_path)

                await notify("🔀 Merging and compressing 2 videos (H.264 CRF 28, one FFmpeg thread)…")
                success = await self.converter.merge_videos_compressed(input_paths, merged_path)
                merged_ok = bool(success and os.path.exists(merged_path) and os.path.getsize(merged_path) > 0)
                final_path = merged_path if merged_ok else None

                if final_path and post:
                    candidate_ext = target_format if post == "convert" and target_format else "mp4"
                    candidate = os.path.join(output_dir, f"merged_{user_id or 'user'}_{token}_{post}.{candidate_ext}")
                    produced_paths.add(candidate)
                    try:
                        if post == "trim" and trim:
                            ok = await self.converter.trim_video(merged_path, candidate, trim[0], trim[1])
                        elif post == "convert" and target_format:
                            ok = await self.converter.convert_video_format(merged_path, candidate, target_format)
                        else:
                            ok = False
                    except Exception:
                        logger.exception("merge: the %s follow-up failed", post)
                        ok = False
                    final_path = candidate if ok and os.path.exists(candidate) else None

                if final_path:
                    names = [_bulk_display_name(item)[:100] for item in session["video_merge_selection"]]
                    caption = f"Merged 2 videos: {names[0]} + {names[1]}"
                    delivery_ok = await self._deliver_inline_result(
                        update,
                        context,
                        final_path,
                        session["video_merge_selection"][0],
                        kind="video",
                        delivery_name=(
                            f"{os.path.splitext(os.path.basename(names[0]))[0]}_merged.mp4"
                            if names
                            else "merged_video.mp4"
                        ),
                        caption=caption[:1024],
                        notify=notify,
                    )
                    if delivery_ok:
                        await notify("✅ Merge complete.")
                        for path in produced_paths:
                            with contextlib.suppress(OSError):
                                os.remove(path)
                        session["video_merge_selection"] = []
                        if user_id is not None:
                            self._persist_session(user_id)
                        return

                if merged_ok and post and final_path is None:
                    merged_name = os.path.basename(merged_path)
                    merged_entry = {
                        "path": merged_path,
                        "type": "video",
                        "id": f"merged_{token}",
                        "name": merged_name,
                        "source_name": merged_name,
                        "size": os.path.getsize(merged_path),
                    }
                    session["current_file"] = merged_entry
                    _register_bulk_file(session, merged_entry)
                    preserve_merged = True
                    await notify(
                        f"⚠️ The two videos were merged and compressed, but the {post} step failed. "
                        "The merged file is kept as the current video."
                    )
                elif not merged_ok:
                    await notify("❌ Merge failed. The inputs were kept; check that both MP4 files are valid.")
            except (ValueError, RuntimeError) as exc:
                await notify(f"❌ {exc}")
            except Exception:
                logger.exception("video merge failed")
                await notify("❌ Merge failed unexpectedly. The selected source files were kept.")
            finally:
                for path in owned_inputs:
                    with contextlib.suppress(OSError):
                        os.remove(path)
                if not preserve_merged:
                    for path in produced_paths:
                        with contextlib.suppress(OSError):
                            os.remove(path)

        try:
            await self._run_with_concurrency_limit(user_id, "video_merge", _run_merge())
        finally:
            session.pop("_video_merge_running", None)

    async def merge_audios(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Merge audio files selected from the automatically detected upload list."""
        if not await self._require_callback(update):
            return
        query = update.callback_query

        if not await self._check_conversion_quota(update, context):
            return

        if session.get("_audio_merge_running"):
            await self.safe_edit(query, "⏳ An audio merge is already running for this account.")
            return
        if not self._audio_merge_ready(session):
            await self._show_audio_merge_selection(query, session)
            return

        user_id = getattr(getattr(update, "effective_user", None), "id", None)
        session["_audio_merge_running"] = True
        input_paths: list[str] = []
        owned_paths: list[str] = []
        output_path: str | None = None
        try:
            input_paths, owned_paths = await self._prepare_audio_merge_sources(
                update,
                context,
                session,
                lambda text: self.safe_edit(query, text),
            )
            await self.safe_edit(query, f"🔀 Merging {len(input_paths)} audio files…")

            output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
            os.makedirs(output_dir, exist_ok=True)
            output_path = os.path.join(output_dir, f"merged_audio_{user_id or 'user'}_{uuid.uuid4().hex}.mp3")
            success = await self.converter.merge_audios(input_paths, output_path)

            if not success or not os.path.exists(output_path) or os.path.getsize(output_path) <= 0:
                await self.safe_edit(query, "❌ Audio merge failed. Your selected files are still available to retry.")
                return

            first = session["audio_merge_selection"][0]
            first_name = first.get("source_name") or first.get("name") or "Merged Audio"
            delivery_name = _audio_delivery_name(first_name, first.get("id"), extension=".mp3")
            delivered = await self._deliver_inline_result(
                update,
                context,
                output_path,
                first,
                kind="audio",
                delivery_name=delivery_name,
                caption=_metadata_caption(first),
                notify=lambda text: self.safe_edit(query, text),
            )
            if delivered:
                await self.safe_edit(query, "✅ Audio merge complete.")
                session["audio_merge_selection"] = []
                self._persist_session(user_id)
            else:
                await self.safe_edit(
                    query, "❌ The merged audio could not be delivered. Your selection is still available to retry."
                )
        except (ValueError, RuntimeError) as exc:
            await self.safe_edit(query, f"❌ {exc}")
        except Exception:
            logger.exception("audio merge failed")
            await self.safe_edit(
                query, "❌ Audio merge failed unexpectedly. Your selected files are still available to retry."
            )
        finally:
            for path in owned_paths:
                with contextlib.suppress(OSError):
                    os.remove(path)
            if output_path:
                with contextlib.suppress(OSError):
                    os.remove(output_path)
            session.pop("_audio_merge_running", None)

    @staticmethod
    def _reorder_item_name(item, index: int) -> str:
        """How the reorder panel names one collected item.

        The merge list holds either a path (a video/audio file) or a dict (a
        photo entry), and a row with no label reads as a button that does
        nothing - so a nameless entry still gets a stable, numbered label.
        """
        if isinstance(item, dict):
            return _bulk_display_name(item)
        name = os.path.basename(str(item)) if item else ""
        return name or f"file {index + 1}"

    async def show_video_reorder(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict, page=1):
        """Show and reorder the exact selection consumed by the video merge."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        items = session.get("video_merge_selection")
        if not isinstance(items, list) or not items:
            items = self._video_merge_candidates(session)
            session["video_merge_selection"] = items
            with contextlib.suppress(Exception):
                self._persist_session(update.effective_user.id)
        total = len(items)
        last_page = max(1, (total + REORDER_PER_PAGE - 1) // REORDER_PER_PAGE)
        try:
            page = max(1, min(int(page), last_page))
        except (TypeError, ValueError):
            page = 1
        start = (page - 1) * REORDER_PER_PAGE
        window = items[start : start + REORDER_PER_PAGE]

        if not items:
            await self.safe_edit(
                query,
                "🔁 <b>Video Reorder</b>\n\n"
                "No videos have been detected yet. Send or forward the videos first, "
                "then open Merge or Video Reorder again.",
                reply_markup=MediaMenuBuilder.get_reorder_menu([], page=1),
                parse_mode="HTML",
            )
            return

        lines = [f"🔁 <b>Video Reorder</b>  ({page}/{last_page} · {total} item(s))", ""]
        for offset, item in enumerate(window):
            position = start + offset
            lines.append(f"{position + 1}. {html.escape(self._reorder_item_name(item, position))}")
        lines += ["", "Merge uses this exact order, top to bottom. Use ⬆️/⬇️ to move one place."]
        await self.safe_edit(
            query,
            "\n".join(lines),
            reply_markup=MediaMenuBuilder.get_reorder_menu(items, page=page),
            parse_mode="HTML",
        )

    async def _handle_reorder_move(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict, data: str):
        """Move one collected item up/down (``reorder_up:N``) or turn a page."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        items = session.get("video_merge_selection") or []

        action, _, remainder = data.partition(":")
        direction = "up" if action.endswith("up") else ("down" if action.endswith("down") else None)
        try:
            index = int(remainder)
        except (TypeError, ValueError):
            index = -1

        if direction is None:
            # ``reorder_page:<n>`` - a turn of the page, not a move.
            await self.show_video_reorder(update, context, session, page=index if index > 0 else 1)
            return

        target = index - 1 if direction == "up" else index + 1
        moved = False
        if 0 <= index < len(items) and 0 <= target < len(items):
            items[index], items[target] = items[target], items[index]
            session["video_merge_selection"] = items
            moved = True
            try:
                self._persist_session(update.effective_user.id)
            except Exception:
                logger.debug("Could not persist session after a reorder move")

        with contextlib.suppress(BadRequest):
            await query.answer("Moved" if moved else "Nothing to move")
        # Show the page the moved item landed on, so a move at a page boundary
        # follows the item instead of leaving the user looking at a stale page.
        page = max(1, target // REORDER_PER_PAGE + 1) if moved else 1
        await self.show_video_reorder(update, context, session, page=page)

    async def add_audio_to_video(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Attach the selected audio to a video while keeping the video as the named source."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")
        pending_key = "_add_audio_video_target"
        target_video = context.user_data.get(pending_key)

        if current_file and current_file.get("type") == "video":
            context.user_data[pending_key] = dict(current_file)
            await self.safe_edit(
                query,
                "🎵 Send the audio track to mix with the video’s existing sound, then open "
                "Video Tools → Add Audio again. The video’s duration, name, and metadata will be kept.",
            )
            return
        if not current_file or current_file.get("type") != "audio" or not target_video:
            await self.safe_edit(query, "❌ Select a video, choose Add Audio, then send an audio file.")
            return
        if not await self._check_conversion_quota(update, context):
            return

        audio_file = dict(current_file)
        original_current = session.get("current_file")
        local_paths: list[str] = []
        output_path = None
        try:
            for source in (dict(target_video), audio_file):
                # Both inputs are read for the mix; neither is a pipeline conversion.
                _clear_pipeline_conversion(source)
                session["current_file"] = source
                refreshed, _ = await self._ensure_local_media(update, context, session, source, query=query)
                if refreshed is None:
                    return
                source = refreshed
                if source.get("_pipeline_job_id"):
                    await self.safe_edit(
                        query,
                        "❌ This source is still being downloaded by the large-file pipeline. "
                        "Wait for it to finish, then send/select the files again.",
                    )
                    return
                source_path = self._local_copy(source)
                if not source_path:
                    source_path = await self._resolve_local_source(
                        source,
                        user_id=update.effective_user.id,
                        session=session,
                        require_stored_key_only=True,
                    )
                if not source_path:
                    await self.safe_edit(query, f"❌ Could not read {source.get('name') or 'a source file'}.")
                    return
                await _probe_downloaded_source(source, source_path)
                local_paths.append(source_path)
                if source.get("type") == "video":
                    target_video = source

            output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
            os.makedirs(output_dir, exist_ok=True)
            token = uuid.uuid4().hex
            output_path = os.path.join(output_dir, f"add_audio_{token}.mp4")
            await self.safe_edit(query, "🎵 Adding audio to the video…")
            success = await self.converter.merge_audio_video(
                local_paths[0], local_paths[1], output_path, video_file=target_video
            )
            if not success or not os.path.exists(output_path) or os.path.getsize(output_path) <= 0:
                await self.safe_edit(query, "❌ Could not add this audio track. The original files are unchanged.")
                return

            delivered = await self._deliver_inline_result(
                update,
                context,
                output_path,
                target_video,
                kind="video",
                delivery_name=_video_delivery_name(target_video, output_path),
                caption=_metadata_caption(target_video),
                notify=lambda text, **kwargs: self.safe_edit(query, text, **kwargs),
            )
            if delivered:
                context.user_data.pop(pending_key, None)
        except Exception:
            logger.exception("Failed to add audio to video")
            await self.safe_edit(query, "❌ Failed to add audio. The original files are unchanged.")
        finally:
            session["current_file"] = original_current
            with contextlib.suppress(Exception):
                self._persist_session(update.effective_user.id)
            if output_path and os.path.exists(output_path):
                with contextlib.suppress(OSError):
                    os.remove(output_path)

    async def remove_audio(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Remove the audio track from the current video.

        The same steps every other action button takes, in the same order:
        make the source local (the big-file pipeline fetches it when it is past
        the Bot API ceiling), validate that there is an audio track to remove,
        run the operation with a watcher on its progress, then deliver the
        result through the shared size tiers.

        Two things this button used to skip are what made it behave unlike its
        neighbours: it never declared what a pipeline fetch should produce, so a
        large source was queued with no ffmpeg arguments and came back as the
        same video with its audio intact; and it ran the removal inline with no
        watcher and no ceiling-aware delivery, so a long job showed no progress
        and an over-limit result failed to upload after the work was already
        done.
        """
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        user_id = update.effective_user.id

        # ── Cancel any stale pipeline job so these arguments take effect ──
        if current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "remove_audio", user_id)

        # ── Declare what a pipeline fetch should produce ──
        # Without this a source the pipeline has to fetch was queued with no
        # ffmpeg arguments and no conversion type, so the audio was never
        # removed. The same recipe as the inline path below, so both produce the
        # same file.
        _declare_pipeline_conversion(
            current_file,
            ffmpeg_args=_REMOVE_AUDIO_FFMPEG_ARGS,
            output_ext=".mp4",
            conversion_type="remove_audio",
            caption=_metadata_caption(current_file),
        )
        session["current_file"] = current_file

        await self.safe_edit(query, "🔉 Removing audio...")

        current_file, _pipeline_notice = await self._ensure_local_media(
            update, context, session, current_file, query=query
        )
        if current_file is None:
            return
        # The pipeline queued the fetch *and* the conversion: it owns both, so
        # queueing a second job here would process the media twice.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            await self._watch_pipeline_job(
                update,
                context,
                _pipeline_job_id,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the video when ready.",
                query=query,
                notice=_pipeline_notice,
            )
            return

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file['id']}_no_audio.mp4")
        delivery_name = _video_delivery_name(current_file, output_path)

        # No local copy: the source is a stored object, so the worker reads it
        # there - the route the compressor and the repair already take. There is
        # no path to hand ffmpeg, and no download to make one.
        input_path = self._local_copy(current_file)
        if input_path is None:
            queued = await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=output_path,
                ffmpeg_args=list(_REMOVE_AUDIO_FFMPEG_ARGS),
                output_ext=".mp4",
                job_type="remove_audio",
                caption=_metadata_caption(current_file),
                query=query,
            )
            if not queued:
                await self.safe_edit(query, "❌ The media has no local copy and no stored object to work from.")
            return

        # ── Validation, before any encode ──
        # A silent video has nothing to remove, and ffmpeg's exit code for that
        # is indistinguishable from a real failure. Answer what is actually the
        # matter instead of running the work.
        if not await _source_has_audio(input_path, current_file):
            await self.safe_edit(query, "❌ This video has no audio track to remove.")
            return

        # ── Run it where the other conversions run: a worker job with progress
        # and a watcher. The result is delivered by the worker, so a video over
        # the Bot API ceiling still reaches the user. ──
        queued = await self._enqueue_worker_job(
            update,
            context,
            current_file,
            output_path=output_path,
            ffmpeg_args=list(_REMOVE_AUDIO_FFMPEG_ARGS),
            output_ext=".mp4",
            job_type="remove_audio",
            caption=_metadata_caption(current_file),
            delivery_name=delivery_name,
            query=query,
        )
        if queued:
            return

        # ── No queue in this process: run it inline, then deliver through the
        # same size tiers the queued path uses. ──
        success = await self.converter.remove_audio(input_path, output_path)
        if not success or not os.path.exists(output_path):
            await self.safe_edit(query, "❌ Failed to remove audio.")
            return

        delivered = await self._deliver_inline_result(
            update,
            context,
            output_path,
            current_file,
            kind="video",
            delivery_name=delivery_name,
            caption=_metadata_caption(current_file),
            notify=lambda text, **kwargs: self.safe_edit(query, text, **kwargs),
        )
        with contextlib.suppress(OSError):
            os.remove(output_path)
        if delivered:
            await self.safe_edit(query, "✅ Audio removed. Here is your video.")

    async def change_resolution(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        resolution: str,
    ):
        """Change video resolution."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        # Resolution mapping
        res_map = {
            "4k": (3840, 2160),
            "2k": (2560, 1440),
            "1080": (1920, 1080),
            "720": (1280, 720),
            "480": (854, 480),
            "360": (640, 360),
            "mobile": (480, 854),  # Portrait mobile
        }

        if resolution == "custom":
            # Clear previous prompts before arming this one, then stop so the
            # resolution typed by the user is the one that gets encoded.
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            context.user_data["awaiting_resolution"] = True
            await self.safe_edit(query, "📐 Enter resolution (WIDTHxHEIGHT):\nExample: 1280x720")
            return

        if not await self._check_conversion_quota(update, context):
            return

        if resolution not in res_map:
            await self.safe_edit(query, "❌ Invalid resolution.")
            return

        width, height = res_map[resolution]
        await self.safe_edit(query, f"📐 Changing resolution to {width}x{height}...")

        # A job already running for this media is not the one this fetch may
        # queue: cancel it so it cannot deliver a stale result of its own.
        if current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "change_resolution", update.effective_user.id)

        # Declared before the fetch, so a source the pipeline has to download is
        # queued for *this* scale, not for whatever the previous button left on
        # the session.
        scale_filter = (
            f"scale={width}:{height}:force_original_aspect_ratio=decrease,pad={width}:{height}:(ow-iw)/2:(oh-ih)/2"
        )
        ffmpeg_args = [
            "-map",
            "0:v:0",
            "-map",
            "0:a?",
            "-vf",
            scale_filter,
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "23",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
            *_source_metadata_ffmpeg_args(current_file),
            "-movflags",
            "+faststart",
        ]
        _declare_pipeline_conversion(
            current_file,
            ffmpeg_args=ffmpeg_args,
            output_ext=".mp4",
            conversion_type="change_resolution",
            caption=_metadata_caption(current_file),
        )
        session["current_file"] = current_file

        current_file, _pipeline_notice = await self._ensure_local_media(
            update, context, session, current_file, query=query
        )
        if current_file is None:
            return
        # The pipeline queued the fetch and the encode: watching it is the only
        # work left here, and queueing a second job would scale the media twice.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            await self._watch_pipeline_job(
                update,
                context,
                _pipeline_job_id,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the video when ready.",
                query=query,
                notice=_pipeline_notice,
            )
            return

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file['id']}_{width}x{height}.mp4")

        # No local copy: the stored object is the source, so the worker scales it
        # there instead of ffmpeg being handed a path this session does not have.
        input_path = self._local_copy(current_file)
        if input_path is None:
            queued = await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=output_path,
                ffmpeg_args=ffmpeg_args,
                output_ext=".mp4",
                job_type="change_resolution",
                caption=_metadata_caption(current_file),
                query=query,
            )
            if not queued:
                await self.safe_edit(query, "❌ The media has no local copy and no stored object to work from.")
            return

        success = await self.converter.change_resolution(input_path, output_path, width, height)

        if success and os.path.exists(output_path):
            await self._send_video_result(
                context.bot,
                update.effective_chat.id,
                output_path,
                caption=_metadata_caption(current_file),
                delivery_name=_video_delivery_name(current_file, output_path),
                upload_mode=_user_upload_mode(update.effective_user.id),
            )
            os.remove(output_path)
        else:
            await self.safe_edit(query, "❌ Failed to change resolution.")

    async def optimize_video(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        preset: str,
    ):
        """Optimize video for specific use case."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        # Preset mapping
        preset_map = {
            "web": ("slow", 23, "128k"),
            "mobile": ("medium", 28, "96k"),
            "tv": ("slow", 20, "192k"),
            "storage": ("veryfast", 35, "64k"),
            "fast": ("veryfast", 28, "128k"),
        }

        if preset == "custom":
            # Clear previous prompts before arming this one, then stop so the
            # settings typed by the user are the ones that get encoded.
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            context.user_data["awaiting_optimize"] = True
            await self.safe_edit(
                query,
                "⚡ Enter optimization settings:\nFormat: preset,crf,bitrate\nExample: slow,23,128k",
            )
            return

        if preset not in preset_map:
            await self.safe_edit(query, "❌ Invalid preset.")
            return

        encoder_preset, crf, bitrate = preset_map[preset]
        # ── Store conversion metadata so the BigFilePipeline knows what to produce ──
        current_file["_pipeline_ffmpeg_args"] = [
            "-c:v",
            "libx264",
            "-preset",
            encoder_preset,
            "-crf",
            str(crf),
            "-movflags",
            "+faststart",
            "-c:a",
            "aac",
            "-b:a",
            bitrate,
        ]
        current_file["_pipeline_output_ext"] = ".mp4"
        current_file["_pipeline_conversion_type"] = "optimize_video"
        current_file["_pipeline_caption"] = _metadata_caption(current_file)
        session["current_file"] = current_file

        await self.safe_edit(query, f"⚡ Optimizing for {preset}...")

        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return
        # If pipeline queued a job (big file), watch it and return.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{_pipeline_job_id}")]]
            )
            await self.safe_edit(
                query,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the result when ready.",
                reply_markup=kb,
            )
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, _pipeline_job_id, bot=context.bot))
            return

        # ── Cancel any stale pipeline job so user's specific settings take effect ──
        # (Only reached for small files downloaded via Bot API)
        if current_file and current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "optimize_video", update.effective_user.id)

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file['id']}_optimized.mp4")

        # Use FFmpeg command for optimization
        cmd = [
            "-c:v",
            "libx264",
            "-preset",
            encoder_preset,
            "-crf",
            str(crf),
            "-c:a",
            "aac",
            "-b:a",
            bitrate,
            "-movflags",
            "+faststart",
        ]

        # Try to enqueue as a background job to get progress + cancel support
        if enqueue_job and uuid:
            job_id = str(uuid.uuid4())
            job = {
                "job_id": job_id,
                "input_path": self._local_copy(current_file),
                "input_key": current_file.get("input_key"),
                "output_path": output_path,
                # Keeps the delivered filename derived from the original name.
                "original_filename": current_file.get("name") or os.path.basename(output_path),
                "ffmpeg_args": cmd,
                "progress_channel": f"ffmpeg:progress:{job_id}",
                "chat_id": update.effective_chat.id if update and update.effective_chat else None,
                "thumbnail": current_file.get("thumbnail"),
                "caption": f"✅ Optimized for {preset}",
                "cleanup_input": True,
                "cleanup_output": True,
            }
            try:
                try:
                    job["request_id"] = getattr(update, "request_id", None)
                except Exception:
                    job["request_id"] = None
                await enqueue_job(job)
            except Exception:
                logger.exception("Failed to enqueue optimization job")
                await self.safe_edit(query, "❌ Failed to queue optimization job.")
                return

            # Inform user and provide cancel button
            try:
                kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]])
                await self.safe_edit(
                    query, f"✅ Optimization job queued (ID: {job_id}). I'll update you with progress.", reply_markup=kb
                )
                with contextlib.suppress(RuntimeError):
                    asyncio.create_task(self._watch_job_progress(query, job_id, bot=context.bot))
            except Exception:
                await self.safe_edit(query, f"✅ Optimization job queued (ID: {job_id}).")
            return

        # Fallback: inline execution if no job queue available. There is no
        # worker to read the stored object for this one, so the only source left
        # is a local file - the session's own copy, or the stored object the
        # shared resolver fetches (never ``current_file["path"]``, which is a
        # KeyError or a None that only fails inside ffmpeg).
        input_path = self._local_copy(current_file) or await self._resolve_local_source(
            current_file, require_stored_key_only=True
        )
        success, _ = await self.converter.execute_ffmpeg(cmd, input_path, output_path)

        if success and os.path.exists(output_path):
            await self._send_video_result(
                context.bot,
                update.effective_chat.id,
                output_path,
                caption=_metadata_caption(current_file),
                delivery_name=_video_delivery_name(current_file, output_path),
                upload_mode=_user_upload_mode(update.effective_user.id),
            )
            os.remove(output_path)
        else:
            await self.safe_edit(query, "❌ Optimization failed.")

    async def repair_video(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Attempt to repair corrupted video."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        # Conversion quota enforcement
        if not await self._check_conversion_quota(update, context):
            return

        # ── Store conversion metadata so the BigFilePipeline knows what to produce ──
        current_file["_pipeline_ffmpeg_args"] = [
            "-fflags",
            "+genpts",
            "-err_detect",
            "ignore_err",
            "-map",
            "0:v:0?",
            "-map",
            "0:a?",
            "-c",
            "copy",
            *_source_metadata_ffmpeg_args(current_file),
            "-movflags",
            "+faststart",
        ]
        current_file["_pipeline_output_ext"] = ".mp4"
        current_file["_pipeline_conversion_type"] = "repair_video"
        current_file["_pipeline_caption"] = _metadata_caption(current_file)
        session["current_file"] = current_file

        await self.safe_edit(
            query, "🔧 Attempting a container remux (repairs indexing/timestamp issues, not damaged frames)…"
        )
        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return
        # If pipeline queued a job (big file), watch it and return.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{_pipeline_job_id}")]]
            )
            await self.safe_edit(
                query,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the result when ready.",
                reply_markup=kb,
            )
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, _pipeline_job_id, bot=context.bot))
            return

        # ── Cancel any stale pipeline job so user's specific settings take effect ──
        # (Only reached for small files downloaded via Bot API)
        if current_file and current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "repair_video", update.effective_user.id)

        # enqueue repair job
        job_id = str(uuid.uuid4())
        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file['id']}_repaired.mp4")
        job = {
            "job_id": job_id,
            "input_path": self._local_copy(current_file),
            "input_key": current_file.get("input_key"),
            "output_path": output_path,
            # Keeps the delivered filename derived from the original name.
            "original_filename": current_file.get("name") or os.path.basename(output_path),
            "ffmpeg_args": list(current_file["_pipeline_ffmpeg_args"]),
            "progress_channel": f"ffmpeg:progress:{job_id}",
            "chat_id": update.effective_chat.id if update and update.effective_chat else None,
            "thumbnail": current_file.get("thumbnail"),
            "caption": "✅ Container remux completed",
            "cleanup_input": True,
            "cleanup_output": True,
        }

        try:
            try:
                job["request_id"] = getattr(update, "request_id", None)
            except Exception:
                job["request_id"] = None
            await enqueue_job(job)
            await self.safe_edit(query, f"✅ Repair job queued (ID: {job_id}). I'll send the file when ready.")
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, job_id, bot=context.bot))
        except Exception:
            logger.exception("Failed to enqueue repair job")
            await self.safe_edit(query, "❌ Failed to queue repair job.")
        return

    async def _quick_screenshot(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        time_str: str,
    ):
        """Take a single screenshot for the Start/Middle/End shortcuts.

        ``time_str`` may be ``"__middle__"`` or ``"__end__"``, which are resolved
        against the media duration; any other value is passed to ffmpeg as-is.
        """
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file.get("type") != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        # A screenshot reads a frame; it is not a conversion the pipeline can run.
        _clear_pipeline_conversion(current_file)
        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return

        # A session that only carries a stored object has no local copy: read the
        # object out of the bucket - one read, no Telegram - rather than refusing
        # a media this deployment already holds (see _resolve_local_source).
        input_path = await self._resolve_local_source(current_file, require_stored_key_only=True)
        if not input_path:
            await self.safe_edit(query, "❌ File not available on disk.")
            return

        if time_str in ("__middle__", "__end__"):
            duration = None
            try:
                from utils.ffmpeg_runner import probe_media

                _meta = await probe_media(input_path)
                duration = _meta.get("duration")
            except Exception:
                duration = None
            if duration:
                if time_str == "__middle__":
                    time_str = f"{float(duration) / 2:.3f}"
                else:
                    time_str = f"{max(0.0, float(duration) - 1):.3f}"
            else:
                logger.warning("Could not read duration of %s; using 00:00:01", input_path)
                time_str = "00:00:01"

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file.get('id', 'unknown')}_screenshot.jpg")

        await self.safe_edit(query, f"🖼️ Taking screenshot at {time_str}...")
        success = await self.converter.take_screenshot_at_time(input_path, output_path, time_str)

        if success and os.path.exists(output_path):
            with open(output_path, "rb") as photo_file:
                await context.bot.send_photo(
                    chat_id=update.effective_chat.id,
                    photo=photo_file,
                    caption=_metadata_caption(current_file),
                )
            os.remove(output_path)
        else:
            await self.safe_edit(query, "❌ Failed to take screenshot.")

    async def take_screenshot(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        option: str,
    ):
        """Take screenshot(s) from video."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        # Conversion quota enforcement
        if not await self._check_conversion_quota(update, context):
            return

        # Get video duration for calculations (try ffmpeg-python binding, fallback to error)
        ffmpeg_mod = ffmpeg
        if ffmpeg_mod is None:
            try:
                import importlib

                ffmpeg_mod = importlib.import_module("ffmpeg")
            except Exception:
                ffmpeg_mod = None

        if not ffmpeg_mod:
            await self.safe_edit(
                query,
                "FFmpeg-python binding is not available on the server. This operation requires ffmpeg-python.",
            )
            logger.info("ffmpeg-python not available for take_screenshot; falling back to CLI where possible")
            return

        # A screenshot reads a frame; it is not a conversion the pipeline can run.
        _clear_pipeline_conversion(current_file)
        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return

        # The same rule as the single-shot screenshot: the frame has to be read
        # from a real file, and a stored object is fetched here when the session
        # has no local copy of it.
        input_path = await self._resolve_local_source(current_file, require_stored_key_only=True)
        if not input_path:
            await self.safe_edit(query, "❌ File not available on disk.")
            return

        try:
            probe = ffmpeg_mod.probe(input_path)
            duration = float(probe["format"]["duration"])
        except Exception as e:
            logger.warning(f"ffmpeg.probe failed: {e}")
            await self.safe_edit(query, "Failed to read media info for screenshot operation.")
            return

        if option == "custom":
            # Clear previous prompts before arming this one and wait for the time
            # instead of falling through and grabbing a frame at 00:00:01.
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            context.user_data["awaiting_screenshot_time"] = True
            await self.safe_edit(query, "✏️ Enter time (HH:MM:SS or seconds):")
            return

        # Calculate time based on option
        def _fmt_time(seconds: float) -> str:
            secs = max(0.0, float(seconds))
            hours = int(secs // 3600)
            mins = int((secs % 3600) // 60)
            rem = secs % 60
            return f"{hours:02d}:{mins:02d}:{rem:06.3f}"

        middle = duration / 2
        end_time = max(0.0, duration - 1)

        time_map = {
            "start": "00:00:01",
            "middle": _fmt_time(middle),
            "end": _fmt_time(end_time),
        }

        if option == "9grid":
            await self.create_thumbnail_grid(update, context, session)
            return
        elif option == "multiple":
            # Clear previous prompts before arming this one and wait for the count
            # instead of falling through and taking a single screenshot.
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            context.user_data["awaiting_screenshot_count"] = True
            await self.safe_edit(query, "✏️ How many screenshots? (2-20)")
            return

        time_str = time_map.get(option, "00:00:01")
        await self.safe_edit(query, f"🖼️ Taking screenshot at {time_str}...")

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file.get('id', 'unknown')}_screenshot.jpg")
        success = await self.converter.take_screenshot_at_time(input_path, output_path, time_str)

        if success and os.path.exists(output_path):
            with open(output_path, "rb") as photo_file:
                await context.bot.send_photo(
                    chat_id=update.effective_chat.id,
                    photo=photo_file,
                    caption=_metadata_caption(current_file),
                )
            os.remove(output_path)
        else:
            await self.safe_edit(query, "❌ Failed to take screenshot.")

    async def create_thumbnail_grid(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Create thumbnail grid from video."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        # A thumbnail grid reads frames; it is not a conversion the pipeline can run.
        _clear_pipeline_conversion(current_file)
        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return

        await self.safe_edit(query, "🖼️ Creating thumbnail grid...")

        input_path = await self._resolve_local_source(current_file, require_stored_key_only=True)
        if not input_path:
            await self.safe_edit(query, "❌ File not available on disk.")
            return

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, f"{current_file['id']}_grid.jpg")
        success = await self.converter.extract_thumbnail_grid(input_path, output_path, 3, 3)

        if success and os.path.exists(output_path):
            with open(output_path, "rb") as photo_file:
                await context.bot.send_photo(
                    chat_id=update.effective_chat.id,
                    photo=photo_file,
                    caption=_metadata_caption(current_file),
                )
            os.remove(output_path)
        else:
            # Fallback to single screenshot
            await self.take_screenshot(update, context, session, "middle")

    async def extract_streams(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Extract all streams from video."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        # ── Store conversion metadata so the BigFilePipeline knows what to produce ──
        # Its work is the multi-stream extraction the worker owns, so it declares
        # a conversion type rather than ffmpeg arguments (the gate accepts either).
        if current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "extract_streams", update.effective_user.id)
        _declare_pipeline_conversion(
            current_file,
            ffmpeg_args=None,
            output_ext=".zip",
            conversion_type="extract_streams",
            caption=_metadata_caption(current_file),
        )
        session["current_file"] = current_file

        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return
        # If pipeline queued a job (big file), watch it and return.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{_pipeline_job_id}")]]
            )
            await self.safe_edit(
                query,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the result when ready.",
                reply_markup=kb,
            )
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, _pipeline_job_id, bot=context.bot))
            return

        # ── Cancel any stale pipeline job so user's specific settings take effect ──
        # (Only reached for small files downloaded via Bot API)
        if current_file and current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "extract_streams", update.effective_user.id)

        await self.safe_edit(query, "🎞️ Extracting streams...")

        # enqueue extract_streams job to worker for progress/cancel support
        job_id = str(uuid.uuid4())
        out_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        out_dir = os.path.join(out_base, f"{current_file['id']}_streams")
        with contextlib.suppress(OSError):
            os.makedirs(out_dir, exist_ok=True)
        archive_path = f"{out_dir}.zip"
        # The worker delivers `archive_path`, not `output_path`, so the archive
        # name has to be carried explicitly or the zip arrives as `{job_id}_streams.zip`.
        _source_stem = os.path.splitext(current_file.get("name") or "")[0]
        _streams_name = f"{_source_stem}_streams.zip" if _source_stem else os.path.basename(archive_path)
        job = {
            "job_id": job_id,
            "type": "extract_streams",
            "input_path": self._local_copy(current_file),
            "input_key": current_file.get("input_key"),
            "output_dir": out_dir,
            "archive_path": archive_path,
            "original_filename": current_file.get("name") or os.path.basename(archive_path),
            "output_filename": _streams_name,
            "progress_channel": f"ffmpeg:progress:{job_id}",
            "chat_id": update.effective_chat.id if update and update.effective_chat else None,
            "thumbnail": current_file.get("thumbnail"),
            "cleanup_input": True,
        }

        try:
            job["request_id"] = getattr(update, "request_id", None)
        except Exception:
            job["request_id"] = None
        try:
            job["request_id"] = getattr(update, "request_id", None)
        except Exception:
            job["request_id"] = None
        await enqueue_job(job)
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]])
        await self.safe_edit(query, f"⏳ Job queued: {job_id} — extracting streams", reply_markup=kb)
        with contextlib.suppress(RuntimeError):
            asyncio.create_task(self._watch_job_progress(query, job_id, bot=context.bot))
        return

    async def convert_audio_format(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        format_type: str,
    ):
        """Convert audio to different format."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "audio":
            await self.safe_edit(query, "❌ No audio file found.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        # ── Store conversion metadata so the BigFilePipeline knows what to produce ──
        # The codec table lives in ``tasks.conversion_tasks`` - the same one the
        # in-process converter below reads - so a target is encoded the same way
        # whether the file is small enough to convert here or queued for the worker.
        # This used to be a *second* table, and that is how the M4A button came to
        # fail: the in-process converter had no entry for it and fell back to
        # libmp3lame, which writes nothing into an MP4 container, while the very
        # same media converted fine whenever it went to the worker instead. A target
        # the table does not know is refused here - the old fallback handed the
        # worker ``-c:a copy``, which writes a file whose contents do not match its
        # extension.
        #
        # ── The bitrate this button encodes with ──
        # It is the user's own setting - the one /usersettings stores and every
        # bitrate picker writes - rather than a constant of this button. Pressing
        # 64k in the settings menu and then Convert Format has to encode at 64k,
        # and it has to be the same 64k the already-exists check below compares
        # against, or the check and the encoder would be reading two different
        # numbers. The file's own pick still wins when it has one.
        audio_bitrate = _effective_audio_bitrate(current_file, update.effective_user.id)
        current_file["audio_bitrate"] = audio_bitrate
        session["current_file"] = current_file

        from tasks.conversion_tasks import (
            AUDIO_FORMAT_PROBE_CODECS,
            audio_format_ffmpeg_args,
            audio_format_takes_bitrate,
        )

        _pipeline_args = audio_format_ffmpeg_args(format_type, audio_bitrate)
        if _pipeline_args is None:
            await self.safe_edit(
                query,
                f"❌ Unsupported audio format: {format_type}.\nPick one of MP3, WAV, AAC, FLAC, OGG or M4A.",
            )
            return
        current_file["_pipeline_ffmpeg_args"] = _pipeline_args
        current_file["_pipeline_output_ext"] = f".{format_type}"
        current_file["_pipeline_conversion_type"] = "format_audio"
        current_file["_pipeline_caption"] = _metadata_caption(current_file)
        session["current_file"] = current_file

        await self.safe_edit(query, f"🔄 Converting to {format_type.upper()}...")

        # ── Compare → validate → already exists ──
        # Three questions, all answered before anything is fetched: what bitrate
        # the source carries (read from the stored object's header first - the S3
        # ranged GET the gate is built around - then a local copy, and only then
        # Telegram), which codec it carries, and which container it is in. A
        # request has nothing to produce only when all three already match: an MP3
        # the user has, at the bitrate they chose in the settings menu, is the very
        # file this branch would write back, so it is answered instead of fetched
        # and re-encoded. The targets whose encoder takes no bitrate (WAV, FLAC)
        # are left alone - there is no bitrate to compare, and a lossless re-encode
        # is not a duplicate this can prove.
        _probe_codec = AUDIO_FORMAT_PROBE_CODECS.get(format_type)
        if _probe_codec and audio_format_takes_bitrate(format_type):
            _existing = await _already_at_bitrate(
                current_file,
                audio_bitrate,
                user_id=update.effective_user.id,
                target_codec=_probe_codec,
                target_format=format_type,
            )
            if _existing:
                session["current_file"] = current_file
                await self.safe_edit(query, _already_at_bitrate_text(audio_bitrate))
                return

        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return
        # If pipeline queued a job (big file), watch it and return.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{_pipeline_job_id}")]]
            )
            await self.safe_edit(
                query,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the result when ready.",
                reply_markup=kb,
            )
            with contextlib.suppress(RuntimeError):
                asyncio.create_task(self._watch_job_progress(query, _pipeline_job_id, bot=context.bot))
            return

        # ── Cancel any stale pipeline job so user's specific settings take effect ──
        # (Only reached for small files downloaded via Bot API)
        if current_file and current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "convert_audio_format", update.effective_user.id)

        local_input = self._local_copy(current_file)
        output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_base, exist_ok=True)
        output_path = os.path.join(output_base, f"{current_file['id']}_converted.{format_type}")

        if not (local_input and os.path.exists(local_input)):
            # ── No local copy: the source is already in object storage. That is
            #    the case on a repeat answered from the media cache (tier-1 key
            #    reuse), where `path` is deliberately None, and on the S3 path
            #    that hands the source over as a key. The in-process converter
            #    needs a real file — calling it with None is what produced the
            #    ``ffmpeg -i None`` failure — so the job goes to the worker,
            #    which reads the stored object itself: no Telegram download and
            #    no Pyrogram. ──
            if not await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=output_path,
                ffmpeg_args=current_file.get("_pipeline_ffmpeg_args"),
                output_ext=f".{format_type}",
                job_type="format_audio",
                caption=current_file.get("_pipeline_caption"),
                query=query,
            ):
                await self.safe_edit(query, f"❌ Failed to convert to {format_type}: the source is not available.")
            return

        # The bitrate is stated rather than left to the quality default: the gate
        # above answers "already at this bitrate" with the value the settings menu
        # chose, and the queued job for a larger source was built from that same
        # value - so a small file and a large one come out at one bitrate, and all
        # three readings of the user's setting agree.
        success = await self.converter.convert_audio_format(
            local_input, output_path, format_type, bitrate=audio_bitrate
        )

        if success and os.path.exists(output_path):
            # NOTE: Bot API infers the MIME type from the filename, and
            # ``send_audio`` has no mime_type parameter — passing one raises
            # TypeError and would silently downgrade delivery to a document.
            delivery_name = _audio_delivery_name(
                current_file.get("name"), current_file.get("id"), extension=f".{format_type}"
            )
            # ── A lossless target is large long before the source is: about 10MB a
            #    minute for WAV, against a Bot API limit measured in tens of MB. The
            #    over-limit send used to fail *after* the encode with nothing said,
            #    which is what left this button looking stuck on "🔄 Converting to
            #    WAV…", so an over-limit result takes the same road a large split
            #    part does. ──
            _output_size = os.path.getsize(output_path)
            if _output_size > config.BOT_API_MAX_BYTES:
                _sent_direct = False
                if getattr(config, "ENABLE_USERBOT", False):
                    _sent_direct = await self._send_audio_via_userbot(
                        update.effective_chat.id,
                        output_path,
                        _metadata_caption(current_file),
                        delivery_name,
                        current_file,
                        user_id=update.effective_user.id if update.effective_user else None,
                    )
                _output_mb = _output_size // 1024 // 1024
                if _sent_direct:
                    await self.safe_edit(
                        query, f"✅ Converted to {format_type.upper()} — sent directly ({_output_mb}MB)."
                    )
                else:
                    await self.safe_edit(
                        query,
                        f"❌ The {format_type.upper()} is {_output_mb}MB — over Telegram's Bot API limit. "
                        "MP3 and M4A stay far smaller.",
                    )
                with contextlib.suppress(OSError):
                    os.remove(output_path)
                return
            # The output's own length, not the source's: a re-encode can change
            # it, and Telegram will not derive either for a long clip
            # (see _audio_delivery_duration).
            _audio_duration = await _audio_delivery_duration(output_path)
            with open(output_path, "rb") as audio_file:
                await context.bot.send_audio(
                    chat_id=update.effective_chat.id,
                    audio=audio_file,
                    caption=_metadata_caption(current_file),
                    **_audio_tag_kwargs(current_file, delivery_name, _audio_duration),
                    filename=delivery_name,
                )
            os.remove(output_path)
        else:
            await self.safe_edit(query, f"❌ Failed to convert to {format_type}.")

    async def adjust_bitrate(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: dict,
        bitrate: str,
    ):
        """Re-encode the current audio file at a specific bitrate.

        Accepts either a callback (a picker button) or a plain text message (the
        custom-bitrate prompt), mirroring ``convert_to_mp3``. Previously this
        required a callback, so a value typed into the "Custom" prompt reached
        an early ``_require_callback`` return and vanished with no reply at all.
        """
        query = getattr(update, "callback_query", None)
        message = getattr(update, "message", None)
        if query is None and message is None:
            logger.warning("adjust_bitrate invoked without callback_query or message")
            return

        async def notify(text, **kwargs):
            """Report progress through whichever update context triggered this run.

            Returns what the send returned - a ``Message`` for a typed request, a
            bool for a button - because a typed request's acknowledgement is a
            message of its own, and the queued path has to be able to remove it.
            """
            if query is not None:
                return await self.safe_edit(query, text, **kwargs)
            return await message.reply_text(text, **kwargs)

        current_file = session.get("current_file")

        if not current_file:
            await notify("❌ No audio file found.")
            return

        if current_file.get("type") != "audio":
            # Videos are handled by the Video -> Audio flow so the user also
            # gets to pick the container/quality before anything is encoded.
            await notify("❌ No audio file found. Use 🎵 Video To Audio for videos.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        if bitrate == "custom":
            # Clear previous prompts *before* arming this one, otherwise the
            # loop would delete the flag we just set.
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            context.user_data["awaiting_bitrate"] = True
            await notify("✏️ Enter bitrate (32k-320k, e.g. 128k, 320k):")
            return

        audio_bitrate = _sanitize_audio_bitrate(bitrate)
        current_file["audio_bitrate"] = audio_bitrate
        session["current_file"] = current_file

        # The value is also the user's *setting*, not only this file's argument: a
        # bitrate chosen here is the one the audio converter uses the next time it
        # runs without a quality of its own (``_user_audio_bitrate``), and the
        # picker reads it back as "✅ Custom: 64k" instead of leaving the choice
        # visible only on the file it was made for.
        _remember_audio_bitrate(update, audio_bitrate)

        # The acknowledgement goes first. The check below reads the media's own
        # header to answer, and that read can go over the network (a range GET of
        # the stored object, or the first bytes off Telegram), so a button that
        # said nothing while it ran looked like a button that did nothing.
        #
        # It is also kept: it says what is being asked for, not what the job is
        # doing, and the queued path below drops it once the job has a message of
        # its own that says the second one live.
        _ack = await notify(f"🎚️ Setting bitrate to {audio_bitrate}...")

        # ── Compare → validate → already exists ──
        # A bitrate change on an audio file is the one request whose answer can
        # already be in the user's hands: they sent the media, so a file that
        # already carries this bitrate *is* the result. Ask the source what it
        # carries before fetching it, because the fetch is the expensive half -
        # a 47MB audio is past what the Bot API will hand a bot, so acting on
        # "64k" for a file that is already 64k used to mean a full userbot
        # download of the media to re-encode it into an identical file. An
        # unknown verdict falls through to the normal path, exactly as before,
        # and the check is bounded to a few seconds either way.
        _existing = await _already_at_bitrate(current_file, audio_bitrate, user_id=update.effective_user.id)
        if _existing:
            session["current_file"] = current_file
            _already_text = _already_at_bitrate_text(audio_bitrate)
            # On the message the user just answered in, where there is one: the
            # answer replaces the acknowledgement instead of arriving beside it.
            if callable(getattr(_ack, "edit_text", None)):
                with contextlib.suppress(Exception):
                    await _ack.edit_text(_already_text)
            else:
                await notify(_already_text)
            return

        output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_base, exist_ok=True)
        output_path = os.path.join(output_base, f"{current_file['id']}_{audio_bitrate}.mp3")

        # Convert with specific bitrate.
        #
        # The media's own tags are copied explicitly (``-map_metadata 0``) and
        # written as ID3v2.3 (``-id3v2_version 3``): the title/artist/album/
        # album_artist/track the file carries are what the user sees in Telegram
        # *and* in their file explorer, and ffmpeg writes ID3v2.4 by default,
        # which Explorer does not read - it shows an empty Properties panel for a
        # file that still has every tag in it. One recipe, shared with the
        # splitter, so a bitrate change and a split keep the same metadata.
        cmd = [*MP3_METADATA_ARGS, "-c:a", "libmp3lame", "-b:a", audio_bitrate]

        # ── Declare what a pipeline fetch should produce ──
        # An audio past the Bot API's download ceiling cannot be fetched by this
        # process at all, so it is handed to the pipeline - and a pipeline job
        # carries its ffmpeg arguments from the moment it is queued. Declaring
        # the very command the inline path below runs is what makes this button's
        # large files take that route instead of falling back to the same
        # download-by-hand the pipeline exists to replace.
        current_file["_pipeline_ffmpeg_args"] = list(cmd)
        current_file["_pipeline_output_ext"] = ".mp3"
        current_file["_pipeline_conversion_type"] = "format_audio"
        session["current_file"] = current_file

        current_file, _pipeline_notice = await self._ensure_local_media(
            update, context, session, current_file, notify=notify
        )
        if current_file is None:
            return
        # The pipeline queued the conversion itself: it owns the fetch,
        # the encode and the delivery, so queueing a second job for the
        # same file here would convert and send it twice.
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            await self._watch_pipeline_job(
                update,
                context,
                _pipeline_job_id,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the MP3 when ready.",
                query=query,
                message=message,
                notice=_pipeline_notice,
                superseded=_ack,
            )
            return

        local_input = self._local_copy(current_file)
        delivery_name = _audio_delivery_name(current_file.get("name"), current_file.get("id"))
        if not (local_input and os.path.exists(local_input)):
            if not await self._enqueue_worker_job(
                update,
                context,
                current_file,
                output_path=output_path,
                ffmpeg_args=cmd,
                output_ext=".mp3",
                job_type="format_audio",
                caption=_metadata_caption(current_file),
                delivery_name=delivery_name,
                query=query,
                notify=notify,
                superseded=_ack,
            ):
                await notify("❌ Failed to adjust bitrate.")
            return

        # ── Nothing an audio encode can produce ──
        # A source with no audio stream (a video-only video, or a download that
        # is not the media it claims to be) makes ffmpeg fail in a fraction of a
        # second, and the exit code alone reaches the user as a flat "Failed to
        # adjust bitrate" - which is true but says nothing about the cause, and
        # leaves them retrying the same button.
        if not await _source_has_audio(local_input, current_file):
            await notify("❌ This file has no audio track to re-encode.")
            return

        success, reason = await self.converter.execute_ffmpeg(cmd, local_input, output_path)

        if success and os.path.exists(output_path):
            # A high bitrate on a long track is the audio result that grows past
            # the Bot API's ceiling, so this delivery reads the ceiling too.
            delivered = await self._deliver_inline_result(
                update,
                context,
                output_path,
                current_file,
                kind="audio",
                delivery_name=delivery_name,
                caption=_metadata_caption(current_file),
                notify=notify,
            )
            with contextlib.suppress(OSError):
                os.remove(output_path)
            if delivered:
                await notify(f"✅ Bitrate set to {audio_bitrate}. Here is your file.")
            return

        # ── The inline encode failed: hand the work to a worker ──
        # Re-encoding in the web process is what the buttons do for a small file,
        # and it is bounded by whatever else that process is holding and by the
        # request that triggered it. The queue is the path every other conversion
        # in this bot takes - the same ffmpeg, its own process, with retries and
        # a progress bar - so a failure here is a reason to move the work, not a
        # verdict on the file. The cause is logged and, when the queue cannot
        # take it either, shown to the user instead of the bare "failed".
        logger.warning(
            "adjust_bitrate: the inline encode to %s failed for %s%s; queueing it for a worker",
            audio_bitrate,
            local_input,
            _short_reason(reason),
        )
        queued = await self._enqueue_worker_job(
            update,
            context,
            current_file,
            output_path=output_path,
            ffmpeg_args=cmd,
            output_ext=".mp3",
            job_type="format_audio",
            caption=_metadata_caption(current_file),
            delivery_name=delivery_name,
            query=query,
            notify=notify,
            superseded=_ack,
        )
        if not queued:
            await notify(f"❌ Failed to adjust bitrate.{_short_reason(reason)}")

    async def normalize_audio(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Normalize audio volume."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "audio":
            await self.safe_edit(query, "❌ No audio file found.")
            return

        if not await self._check_conversion_quota(update, context):
            return

        await self.safe_edit(query, "🔊 Normalizing audio...")

        output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_base, exist_ok=True)
        output_path = os.path.join(output_base, f"{current_file['id']}_normalized.mp3")
        audio_bitrate = _effective_audio_bitrate(current_file, update.effective_user.id)

        # Use loudnorm filter for normalization
        cmd = [
            "-filter:a",
            "loudnorm=I=-16:TP=-1.5:LRA=11",
            "-c:a",
            "libmp3lame",
            "-b:a",
            audio_bitrate,
        ]

        # A job already running for this media is not the one this fetch may
        # queue: cancel it so it cannot deliver a stale result of its own.
        if current_file.get("_pipeline_job_id"):
            await self._cancel_stale_pipeline_job(session, "normalize_audio", update.effective_user.id)

        # Declared before the fetch: a source past the download ceiling is then
        # fetched by the pipeline and normalized in one job, instead of being
        # pulled to this disk by hand (or queued for a previous button's args).
        _declare_pipeline_conversion(
            current_file,
            ffmpeg_args=cmd,
            output_ext=".mp3",
            conversion_type="format_audio",
            caption=_metadata_caption(current_file),
        )
        session["current_file"] = current_file

        current_file, _pipeline_notice = await self._ensure_local_media(
            update, context, session, current_file, query=query
        )
        if current_file is None:
            return
        if current_file.get("_pipeline_job_id"):
            _pipeline_job_id = current_file["_pipeline_job_id"]
            await self._watch_pipeline_job(
                update,
                context,
                _pipeline_job_id,
                f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the audio when ready.",
                query=query,
                notice=_pipeline_notice,
            )
            return

        local_input = self._local_copy(current_file)
        if not (local_input and os.path.exists(local_input)):
            if not await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=output_path,
                ffmpeg_args=cmd,
                output_ext=".mp3",
                job_type="format_audio",
                caption=_metadata_caption(current_file),
                query=query,
            ):
                await self.safe_edit(query, "❌ Failed to normalize audio.")
            return

        success, _ = await self.converter.execute_ffmpeg(cmd, local_input, output_path)

        if success and os.path.exists(output_path):
            delivery_name = _audio_delivery_name(current_file.get("name"), current_file.get("id"))
            # The normalize result takes the shared delivery, so its size tier and
            # the media's own tags are the same here as everywhere else.
            await self._deliver_inline_result(
                update,
                context,
                output_path,
                current_file,
                kind="audio",
                delivery_name=delivery_name,
                caption=_metadata_caption(current_file),
                notify=lambda text: self.safe_edit(query, text),
            )
            os.remove(output_path)
        else:
            await self.safe_edit(query, "❌ Failed to normalize audio.")

    async def extract_all_streams(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Extract all streams (video, audio, subtitles)."""
        if not await self._require_callback(update):
            return
        await self.extract_streams(update, context, session)

    async def extract_subtitles(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Extract subtitles from video."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file or current_file["type"] != "video":
            await self.safe_edit(query, "❌ No video file found.")
            return

        await self.safe_edit(query, "📝 Extracting subtitles...")

        # Reading a subtitle stream is not a video conversion: any declaration
        # left by the previous button must not fetch this source.
        _clear_pipeline_conversion(current_file)
        current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
        if current_file is None:
            return

        output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_base, exist_ok=True)
        output_path = os.path.join(output_base, f"{current_file['id']}_subtitles.srt")

        # No local copy: the stored object is the source. The worker maps the
        # subtitle stream out of it and delivers the .srt as a document, so
        # nothing has to pull the media back onto this disk to read it.
        input_path = self._local_copy(current_file)
        if input_path is None:
            queued = await self._enqueue_keyed_job(
                update,
                context,
                current_file,
                output_path=output_path,
                ffmpeg_args=["-map", "0:s:0", "-c:s", "srt"],
                output_ext=".srt",
                job_type="extract_subtitles",
                caption=_metadata_caption(current_file),
                query=query,
            )
            if not queued:
                await self.safe_edit(
                    query, "❌ The media has no local copy and no stored object to read subtitles from."
                )
            return

        success = await self.converter.extract_subtitles(input_path, output_path)

        if success and os.path.exists(output_path):
            # The media's own name with the subtitle extension: the old
            # ``<name>.mp4_subtitles.srt`` doubled the extension and crashed
            # outright when the session had no name at all.
            subtitle_name = f"{_safe_media_stem(current_file.get('name'), fallback='subtitles')}.srt"
            with open(output_path, "rb") as sub_file:
                await context.bot.send_document(
                    chat_id=update.effective_chat.id,
                    document=sub_file,
                    caption=_metadata_caption(current_file),
                    filename=subtitle_name,
                )
            os.remove(output_path)
        else:
            await self.safe_edit(query, "❌ No subtitles found or extraction failed.")

    async def _probe_stored_header(self, current_file: dict, ffmpeg_mod):
        """Raw ffprobe result from the stored S3/R2 header, or ``None``.

        Info-only buttons use this first. A ranged GET of the header slice (or
        the stored library object) is enough to describe a media, so it must not
        trigger a full Telegram/Pyrogram download.
        """
        import tempfile

        uid = current_file.get("file_unique_id")
        keys: list[str] = []
        stored_key = current_file.get("input_key")
        if isinstance(stored_key, str) and stored_key:
            keys.append(stored_key)
        try:
            from utils import media_cache as _mc

            if uid and _mc.cache_enabled():
                entry = await _mc.lookup(uid, expected_size=current_file.get("size"))
                if isinstance(entry, dict):
                    for field in ("input_key", "header_key"):
                        key = entry.get(field)
                        if isinstance(key, str) and key and key not in keys:
                            keys.append(key)
            if uid:
                lib_key = _mc.shared_library_key(uid)
                if lib_key and lib_key not in keys:
                    keys.insert(0, lib_key)
        except Exception:
            logger.debug("stored header: media cache lookup failed", exc_info=True)
        if not keys:
            return None
        try:
            from utils.storage import get_storage_backend

            backend = await get_storage_backend()
        except Exception:
            backend = None
        if backend is None:
            return None
        for key in keys:
            dest = os.path.join(tempfile.gettempdir(), f"info_probe_{uuid.uuid4().hex}.bin")
            try:
                ok = await backend.download_range(key, dest, end=max(0, 2 * 1024 * 1024 - 1))
                if ok and os.path.exists(dest) and os.path.getsize(dest) > 0:
                    probe = await asyncio.to_thread(ffmpeg_mod.probe, dest)
                    if isinstance(probe, dict) and probe.get("format") and probe.get("streams"):
                        return probe
            except Exception:
                logger.debug("stored header: probe failed for key %s", key, exc_info=True)
            finally:
                with contextlib.suppress(OSError):
                    if os.path.exists(dest):
                        os.remove(dest)
        return None

    async def show_full_info(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Show full media information."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        current_file = session.get("current_file")

        if not current_file:
            await self.safe_edit(query, "❌ No file found.")
            return

        await self.safe_edit(query, "📊 Analyzing media...")

        ffmpeg_mod = ffmpeg
        if ffmpeg_mod is None:
            try:
                import importlib

                ffmpeg_mod = importlib.import_module("ffmpeg")
            except Exception:
                ffmpeg_mod = None

        if not ffmpeg_mod:
            await self.safe_edit(
                query,
                "FFmpeg-python binding is not available on the server. Full media analysis requires ffmpeg-python.",
            )
            logger.warning("ffmpeg-python not available for media analysis")
            return

        # Analysis reads the media; it is not a conversion the pipeline can run.
        _clear_pipeline_conversion(current_file)

        # Info needs only a header, not the whole media. Probe the stored
        # header first (a small ranged GET from S3/R2) so a media that already
        # has a stored object or header is not downloaded again from Telegram.
        try:
            probe = await self._probe_stored_header(current_file, ffmpeg_mod)
        except Exception:
            probe = None

        if probe is None:
            current_file, _ = await self._ensure_local_media(update, context, session, current_file, query=query)
            if current_file is None:
                return

            # Analysis reads the media itself, so it needs a real file: a stored
            # object is fetched for it when the session has no local copy (see
            # _resolve_local_source) instead of failing on a null path.
            input_path = await self._resolve_local_source(current_file, require_stored_key_only=True)
            if not input_path:
                await self.safe_edit(query, "❌ File not available on disk.")
                return
            try:
                probe = ffmpeg_mod.probe(input_path)
            except Exception as e:
                logger.error(f"Error analyzing media: {e}")
                await self.safe_edit(query, "❌ Failed to analyze media.")
                return

        try:
            # Format information
            format_info = probe.get("format", {})
            streams = probe.get("streams", [])

            # HTML, and every value that comes from the file is escaped: the
            # headings used ``**`` and no parse_mode, so the user read the literal
            # asterisks - and a filename with ``<`` or ``&`` would have broken the
            # message entirely.
            info_text = "📊 <b>Full Media Analysis</b>\n\n"
            info_text += f"📁 <b>File:</b> {html.escape(str(current_file['name']))}\n"
            info_text += f"📦 <b>Size:</b> {_probe_int(format_info.get('size')) // (1024 * 1024)} MB\n"
            info_text += f"🎞️ <b>Format:</b> {html.escape(str(format_info.get('format_name', 'N/A')))}\n"
            info_text += f"⏱️ <b>Duration:</b> {_probe_float(format_info.get('duration')):.2f}s\n"
            # ffprobe reports the container bitrate as text (or not at all).
            _container_bitrate = _probe_int(format_info.get("bit_rate"))
            _container_label = f"{_container_bitrate // 1000} kbps" if _container_bitrate else "N/A"
            info_text += f"📈 <b>Bitrate:</b> {_container_label}\n\n"

            # Streams information
            info_text += f"🎬 <b>Streams ({len(streams)}):</b>\n"

            for i, stream in enumerate(streams):
                codec_type = stream.get("codec_type", "unknown")
                info_text += f"\n<b>Stream {i + 1} ({html.escape(str(codec_type))}):</b>\n"

                if codec_type == "video":
                    info_text += f"  Codec: {html.escape(str(stream.get('codec_name', 'N/A')))}\n"
                    info_text += f"  Resolution: {stream.get('width', 'N/A')}x{stream.get('height', 'N/A')}\n"
                    # A rate that is absent or not ``num/den`` must not take the
                    # whole panel down with it; a video stream is reason enough to
                    # be careful, not to raise.
                    _num, _, _den = str(stream.get("avg_frame_rate") or "0/1").partition("/")
                    _den_value = _probe_float(_den)
                    fps = _probe_float(_num) / _den_value if _den_value else 0.0
                    info_text += f"  FPS: {fps:.2f}\n"
                    sb = stream.get("bit_rate")
                    sb_kbps = f"{_probe_int(sb) // 1000} kbps" if sb else "N/A"
                    info_text += f"  Bitrate: {sb_kbps}\n"

                elif codec_type == "audio":
                    info_text += f"  Codec: {html.escape(str(stream.get('codec_name', 'N/A')))}\n"
                    info_text += f"  Channels: {stream.get('channels', 'N/A')}\n"
                    info_text += f"  Sample Rate: {stream.get('sample_rate', 'N/A')} Hz\n"
                    sb = stream.get("bit_rate")
                    sb_kbps = f"{_probe_int(sb) // 1000} kbps" if sb else "N/A"
                    info_text += f"  Bitrate: {sb_kbps}\n"

                elif codec_type == "subtitle":
                    info_text += f"  Codec: {html.escape(str(stream.get('codec_name', 'N/A')))}\n"
                    _lang = html.escape(str(stream.get("tags", {}).get("language", "N/A")))
                    info_text += f"  Language: {_lang}\n"

            await self.safe_edit(query, info_text[:4000], parse_mode="HTML")  # Telegram message limit

        except Exception as e:
            logger.error(f"Error analyzing media: {e}")
            await self.safe_edit(query, "❌ Failed to analyze media.")

    async def create_archive(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Collect the batch, state what would be packed, and ask first.

        The button packs what the *batch* staged, the way Apply Bulk reads it,
        instead of sweeping every ``{user_id}_*`` file out of the output
        directory: that sweep archived whatever the account had ever produced -
        leftovers included - and gave the user no idea what was inside until the
        ZIP arrived.

        Nothing is packed here. The selection is parked on the session and a
        summary is shown, so the confirm that follows packs exactly what was
        listed even if the batch changes in between.
        """
        if not await self._require_callback(update):
            return
        query = update.callback_query
        user_id = update.effective_user.id
        session = session or self.user_sessions.setdefault(user_id, {})

        source = session.get("bulk_list") or session.get("merge_list") or []
        selection = _archive_selection(source)
        if not selection and session.get("current_file"):
            # Older sessions may have only the loaded file; the batch is preferred
            # but a single loaded media is still something to pack.
            selection = _archive_selection([session.get("current_file")])

        if not selection:
            await self.safe_edit(
                query,
                "❌ No files to archive.\n"
                "Send the media first — it is collected automatically — then press "
                "📦 Create Archive to pack this batch.",
            )
            return

        session["archive_pending"] = selection
        # Which list the batch came from, so the confirm can consume exactly the
        # one it packed rather than whichever happens to be non-empty.
        session["archive_pending_source"] = "bulk_list" if session.get("bulk_list") else "merge_list"
        session.pop("archive_name", None)
        with contextlib.suppress(Exception):
            self._persist_session(user_id)

        # The name is asked for first: the summary that follows is what the user
        # confirms, and it states the name the archive will be delivered under.
        # Arming the flag replaces any other pending prompt, so two "send me a
        # value" flows can never both claim the user's next message.
        for key in list(context.user_data.keys()):
            if key.startswith("awaiting_"):
                del context.user_data[key]
        context.user_data["awaiting_archive_name"] = True
        await self._show_archive_name_prompt(session, user_id=user_id, query=query)

    async def _show_archive_name_prompt(self, session: dict, *, user_id=None, query=None, message=None) -> None:
        """(Re)render the name prompt, with the current part-size setting.

        Shared by the button that starts the flow and the 📐 shortcut beside it,
        so a part size chosen here returns to this same prompt instead of jumping
        past the name to a summary the user never chose.
        """
        selection = session.get("archive_pending")
        if not selection:
            text = "⌛ That archive request expired. Press 📦 Create Archive again."
            if query is not None:
                await self.safe_edit(query, text)
            elif message is not None:
                await message.reply_text(text)
            return
        text = _archive_name_prompt_text(
            selection,
            _archive_default_name(selection),
            _user_archive_part(user_id),
            cap_bytes=int(getattr(config, "ARCHIVE_SPLIT_MAX_BYTES", 0) or 0),
        )
        markup = MediaMenuBuilder.get_archive_name_menu()
        if query is not None:
            await self.safe_edit(query, text, reply_markup=markup, parse_mode="HTML")
        elif message is not None:
            await message.reply_text(text, reply_markup=markup, parse_mode="HTML")

    async def _show_archive_summary(self, session: dict, name: str, *, user_id=None, query=None, message=None) -> None:
        """Render the confirm summary for a staged archive and its chosen name.

        Shared by both ways to choose the name (typed, or the default button) so
        the summary the user sees and the name the job is queued with cannot
        drift apart. A staged selection that is gone answers with what to do
        instead of rendering an empty summary.
        """
        selection = session.get("archive_pending")
        if not selection:
            text = "⌛ That archive request expired. Press 📦 Create Archive again."
            if query is not None:
                await self.safe_edit(query, text)
            elif message is not None:
                await message.reply_text(text)
            return
        text = _archive_summary_text(
            selection,
            name,
            _user_archive_part(user_id),
            cap_bytes=int(getattr(config, "ARCHIVE_SPLIT_MAX_BYTES", 0) or 0),
        )
        if query is not None:
            await self.safe_edit(
                query, text, reply_markup=MediaMenuBuilder.get_archive_confirm_menu(), parse_mode="HTML"
            )
        elif message is not None:
            await message.reply_text(text, reply_markup=MediaMenuBuilder.get_archive_confirm_menu(), parse_mode="HTML")

    async def _archive_use_default_name(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict
    ) -> None:
        """Accept the name derived from the batch and show the summary."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        user_id = update.effective_user.id
        session = session or self.user_sessions.setdefault(user_id, {})
        for key in list(context.user_data.keys()):
            if key.startswith("awaiting_"):
                del context.user_data[key]
        name = _archive_default_name(session.get("archive_pending") or [])
        session["archive_name"] = name
        with contextlib.suppress(Exception):
            self._persist_session(user_id)
        await self._show_archive_summary(session, name, user_id=user_id, query=query)

    async def _show_archive_part_menu(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict) -> None:
        """Open the part-size picker without leaving the Create Archive flow."""
        if not await self._require_callback(update):
            return
        query = update.callback_query
        user_id = update.effective_user.id
        session = session or self.user_sessions.setdefault(user_id, {})
        current = _user_archive_part(user_id)
        await self.safe_edit(
            query,
            "📐 <b>Archive Part Size</b>\n\n"
            f"Current: <b>{archive_split.label(current)}</b>\n"
            "<i>A ZIP larger than the part size is split into .001/.002 volumes; the "
            "recipient downloads every part and opens the first.</i>",
            reply_markup=MediaMenuBuilder.get_archive_part_menu(current),
            parse_mode="HTML",
        )

    async def _archive_set_part(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict, value: str
    ) -> None:
        """Store a part size chosen from the archive flow and show the summary again.

        The same setting /usersettings writes, so a size picked here and one picked
        there are one preference; the only difference is where the flow returns to.
        """
        if not await self._require_callback(update):
            return
        query = update.callback_query
        user_id = update.effective_user.id
        session = session or self.user_sessions.setdefault(user_id, {})
        if user_settings is None:
            await self.safe_edit(query, "⚠️ Settings not available.")
            return
        if value == "custom":
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            context.user_data["awaiting_archive_part_size"] = True
            await self.safe_edit(
                query,
                "✏️ Send the archive part size (e.g. `500MB`, `1.5GB`) or a number of equal parts (e.g. `3`):",
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data="archive_cancel")]]
                ),
            )
            return
        canonical = archive_split.normalize(value)
        user_settings.set_user_setting(user_id, "archive_part", canonical)
        # Return to the stage the picker was opened from: a name not chosen yet
        # means the name prompt, not a summary that would have defaulted it.
        if session.get("archive_name"):
            await self._show_archive_summary(session, session["archive_name"], user_id=user_id, query=query)
        else:
            await self._show_archive_name_prompt(session, user_id=user_id, query=query)

    async def confirm_archive(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Pack the batch the summary listed, once the user has confirmed.

        Every member is resolved the way Apply Bulk resolves one: a file already
        on disk is used as it is, and anything else is fetched through the same
        guard (Bot API, then the userbot / big-file pipeline for media over the
        Bot API's 20 MB limit). A large member the pipeline streamed to storage
        is handed to the worker as its object key, which is what lets the pack
        pull it in one file at a time rather than the whole set at once.

        A member that could not be read is named in the queued notice, never
        silently dropped from an archive the user believes holds everything.
        """
        if not await self._require_callback(update):
            return
        query = update.callback_query
        user_id = update.effective_user.id
        session = session or self.user_sessions.setdefault(user_id, {})

        selection = session.pop("archive_pending", None)
        if not selection:
            await self.safe_edit(query, "⌛ That archive request expired. Press 📦 Create Archive again.")
            return

        total = len(selection)
        await self.safe_edit(query, f"📦 Collecting {total} file(s)...")

        sources: list[dict] = []
        unavailable: list[str] = []
        for index, entry in enumerate(selection, start=1):
            name = _bulk_display_name(entry)
            # Name the member being fetched, and count it. This loop fetches what
            # the batch staged one file at a time - an over-limit member comes back
            # over MTProto - and it used to sit on a single "Collecting N file(s)..."
            # line for as long as that took, which is the archive looking like it
            # had stopped.
            await self.safe_edit(query, f"📦 Collecting {index}/{total}: {name}...")
            try:
                await self._ensure_bulk_file_downloaded(update, context, session, entry)
            except Exception:
                logger.debug("archive: could not make %s available locally", name)
            # A fetch that queued a pipeline job is not a fetch: wait it out so
            # the member actually has bytes (or an object key) before packing.
            if entry.get("_bulk_pipeline_job_pending"):
                with contextlib.suppress(Exception):
                    await self._await_bulk_pipeline_job(entry, query=query, index=index, total=total)
            path = entry.get("path")
            if path and os.path.exists(path):
                sources.append({"name": name, "path": path})
                continue
            key = entry.get("input_key")
            if key:
                sources.append({"name": name, "input_key": key})
                continue
            unavailable.append(name)

        if not sources:
            detail = f" ({len(unavailable)} could not be read)" if unavailable else ""
            await self.safe_edit(query, f"❌ None of the batched files could be read{detail}.")
            return

        output_dir = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
        with contextlib.suppress(OSError):
            os.makedirs(output_dir, exist_ok=True)
        archive_path = os.path.join(output_dir, f"{user_id}_archive.zip")
        # The name the user chose, or the first file's stem when a confirm arrives
        # without one (an older session, or a prompt that was never answered).
        chosen = str(session.pop("archive_name", "") or "").strip()
        stem = chosen or (os.path.splitext(_bulk_display_name(sources[0]))[0] or "media")
        # The split the user set, resolved to what the worker needs: a byte cap
        # (``default`` uses the configured ceiling), a part count, or neither.
        # The worker turns a count into a size once it knows the packed size.
        _archive_split_plan = archive_split.plan(
            _user_archive_part(user_id),
            cap_bytes=int(getattr(config, "ARCHIVE_SPLIT_MAX_BYTES", 0) or 0),
        )
        job_id = str(uuid.uuid4())
        job = {
            "job_id": job_id,
            "type": "create_archive",
            "files": sources,
            "output_path": archive_path,
            # Every other job states the account that owns it; this one used to
            # omit it, which left the worker's per-user accounting without an
            # owner for an archive (its rate-limit key and any user-scoped
            # delivery naming would fall back to the chat, or to "global").
            "user_id": user_id,
            "original_filename": f"{stem}.zip",
            # Delivered as one ZIP unless it outgrows a single Telegram send; the
            # worker splits it into .001/.002 volumes once it knows the real size.
            # 0 switches splitting off entirely.
            "split_max_bytes": _archive_split_plan[0],
            "split_parts": _archive_split_plan[1],
            "progress_channel": f"ffmpeg:progress:{job_id}",
            "chat_id": update.effective_chat.id if update and update.effective_chat else None,
        }
        try:
            job["request_id"] = getattr(update, "request_id", None)
        except Exception:
            job["request_id"] = None
        await enqueue_job(job)

        # The batch is consumed by the archive it produced: emptying the list it
        # came from is what "packed" means, and it stops the next Apply from
        # happening on files the user has already archived.
        source_key = session.pop("archive_pending_source", None)
        if source_key in ("bulk_list", "merge_list"):
            session[source_key] = []
        with contextlib.suppress(Exception):
            self._persist_session(user_id)

        note = f"\n⚠️ {len(unavailable)} file(s) could not be read and were left out." if unavailable else ""
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_job:{job_id}")]])
        await self.safe_edit(
            query,
            f"⏳ Job queued: {job_id} — packing {len(sources)} file(s) into {job['original_filename']}{note}\n"
            "🗑️ Batch cleared.",
            reply_markup=kb,
        )
        with contextlib.suppress(RuntimeError):
            asyncio.create_task(self._watch_job_progress(query, job_id, bot=context.bot))

    async def show_media_info(self, update: Update, context: ContextTypes.DEFAULT_TYPE, session: dict):
        """Show basic media information."""
        if not await self._require_callback(update):
            return
        await self.show_full_info(update, context, session)

    async def log_media_to_db(self, user_id: int, file_info: dict):
        """Log media processing to MongoDB."""
        try:
            # Prefer an existing, cached model created during application startup
            if getattr(self, "db_model", None) is not None:
                model = self.db_model
            else:
                # If the optional top-level model class isn't available, skip
                if MediaConversionModel is None:
                    logger.info("MongoDB model class not available; skipping DB logging")
                    return

                # Resolve canonical Mongo URI (prefer config if imported)
                mongo_uri = None
                try:
                    if "config" in globals() and config is not None:
                        mongo_uri = (
                            getattr(config, "MONGO_URI", None)
                            or os.environ.get("MONGO_URI")
                            or os.environ.get("MONGODB_URL")
                        )
                    else:
                        mongo_uri = os.environ.get("MONGO_URI") or os.environ.get("MONGODB_URL")
                except Exception:
                    mongo_uri = os.environ.get("MONGO_URI") or os.environ.get("MONGODB_URL")

                if not mongo_uri:
                    logger.info("No MongoDB URI configured; skipping DB logging")
                    return

                # Create and cache a Motor client + model for reuse
                try:
                    from motor.motor_asyncio import AsyncIOMotorClient

                    client = AsyncIOMotorClient(mongo_uri)
                    model = MediaConversionModel(
                        client,
                        db_name=os.environ.get("MONGODB_NAME", None) or "media_conversion_bot",
                    )
                    # Cache on the handler so subsequent calls reuse the same model
                    self.db_model = model
                    # Register globally too, so the userbot downloader/uploader
                    # (which only receive a user_id) can reach MongoDB.
                    from utils.telethon_session import set_db_model

                    set_db_model(model)

                    # Ensure indexes asynchronously (best-effort)
                    try:
                        import asyncio as _asyncio

                        try:
                            _asyncio.get_running_loop()
                            _asyncio.create_task(model.ensure_indexes())
                        except RuntimeError:
                            pass
                    except Exception:
                        logger.debug("Could not schedule async index creation for Mongo model")

                except Exception as e:
                    logger.error(f"Failed to initialize MongoDB client/model: {e}")
                    return

            # Build log entry and persist via the model
            try:
                log_entry = {
                    "user_id": user_id,
                    "file_name": file_info.get("name"),
                    "file_type": file_info.get("type"),
                    "file_size": file_info.get("size"),
                    "timestamp": datetime.now(UTC),
                    "action": "upload",
                }

                await model.log_conversion(log_entry)
                logger.info("Logged media upload for user %s", user_id)
            except Exception as e:
                logger.error(f"Failed to log to MongoDB: {e}")

            else:
                # Catch-all for any unhandled callback (guarded: no update/query/data available here)
                logger.debug("log_media_to_db: unhandled path for user %s", user_id)

        except Exception as e:
            logger.error(f"Failed to log to MongoDB: {e}")

    async def _handle_text_message_impl(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Route a plain text message to whichever flow is waiting for it.

        Almost every inline "Custom"/"Enter …" button arms an ``awaiting_*`` flag
        on ``context.user_data`` and expects the user's next text message to be
        answered by the matching branch of :meth:`handle_custom_input`. The MP3
        tag editor is the exception: it consumes a JSON object and is handled by
        the media-message entry point, which owns that flow. Deciding here keeps
        both reachable from a single text handler.
        """
        # A pending login step owns the message (phone / code / password); the
        # login handler runs in a higher-priority group and answers it, so this
        # router must not mistake it for a custom-input reply.
        try:
            _bot_data = getattr(getattr(context, "application", None), "bot_data", None) or {}
            _login_futures = _bot_data.get("login_futures") or {}
            _uid = getattr(update.effective_user, "id", None)
            if _uid is not None and _login_futures.get(_uid) is not None:
                return
        except Exception:
            logger.debug("handlers: login-pending check failed; continuing to custom input")

        user_data = getattr(context, "user_data", None) or {}
        if user_data.get("awaiting_mp3_tags"):
            await self.handle_media_message(update, context)
            return
        await self.handle_custom_input(update, context)

    async def _handle_settings_prompt(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE, user_id, user_input: str
    ) -> bool:
        """/usersettings prompts: store one preference and say so.

        Returns True when this message was one of them, so the caller stops there -
        a settings value must never fall through to a conversion.

        Answering these is deliberately ahead of the session guard in
        ``handle_custom_input``: a preference belongs to the *user*, and the panel
        renders with no file loaded at all, so its prompts have to be answerable in
        exactly that state. Behind the guard, a custom bitrate typed on a fresh
        bot answered "Session expired. Please send a file first." and the value was
        silently dropped.
        """
        pending = next(
            (
                flag
                for flag in (
                    "awaiting_settings_bitrate",
                    "awaiting_settings_quality",
                    "awaiting_settings_slideshow",
                    "awaiting_settings_bulk_bitrate",
                    "awaiting_settings_archive_part",
                    "awaiting_settings_prefix",
                    "awaiting_settings_suffix",
                )
                if context.user_data.get(flag)
            ),
            None,
        )
        if pending is None:
            return False

        text_value = user_input.strip()
        if user_settings is None:
            await update.message.reply_text("⚠️ Settings backend not available.")
        elif pending == "awaiting_settings_bitrate":
            parsed = _sanitize_audio_bitrate(text_value, default="")
            if parsed:
                user_settings.set_user_setting(user_id, "audio_bitrate", parsed)
                await update.message.reply_text(
                    f"✅ Audio bitrate set to {parsed}.",
                    reply_markup=MediaMenuBuilder.get_settings_bitrate_menu(parsed),
                )
            else:
                await update.message.reply_text(
                    f"❌ Invalid bitrate. Use a value between {_AUDIO_BITRATE_MIN_KBPS}k and"
                    f" {_AUDIO_BITRATE_MAX_KBPS}k (e.g. 128k)."
                )
        elif pending == "awaiting_settings_quality":
            # Out-of-range input is refused outright rather than silently stored as
            # the default, so the number the user typed and the number ffmpeg gets
            # agree.
            crf = _parse_bulk_crf(text_value)
            if crf is None:
                await update.message.reply_text(
                    f"❌ Invalid quality. Send a CRF between {_BULK_COMPRESS_CRF_MIN} and"
                    f" {_BULK_COMPRESS_CRF_MAX} (e.g. 23)."
                )
            else:
                user_settings.set_user_setting(user_id, COMPRESS_QUALITY_KEY, crf)
                await update.message.reply_text(
                    f"✅ Compress quality set to {compress_quality_label(crf)} (CRF {crf}).",
                    reply_markup=MediaMenuBuilder.get_settings_quality_menu(crf),
                )
        elif pending == "awaiting_settings_slideshow":
            seconds = _sanitize_bulk_slideshow_seconds(text_value, default=0)
            if not seconds:
                await update.message.reply_text(
                    f"❌ Invalid length. Send seconds between {_BULK_SLIDESHOW_MIN:g} and"
                    f" {_BULK_SLIDESHOW_MAX:g} (e.g. 4)."
                )
            else:
                user_settings.set_user_setting(user_id, SLIDESHOW_SECONDS_KEY, seconds)
                await update.message.reply_text(
                    f"✅ Slideshow set to {seconds:g}s per photo.",
                    reply_markup=MediaMenuBuilder.get_settings_slideshow_menu(seconds),
                )
        elif pending == "awaiting_settings_bulk_bitrate":
            bitrate = _sanitize_audio_bitrate(text_value, default="")
            if not bitrate:
                await update.message.reply_text(
                    f"❌ Invalid bitrate. Use a value between {_AUDIO_BITRATE_MIN_KBPS}k and"
                    f" {_AUDIO_BITRATE_MAX_KBPS}k (e.g. 128k)."
                )
            else:
                user_settings.set_user_setting(user_id, BULK_EXTRACT_BITRATE_KEY, bitrate)
                await update.message.reply_text(
                    f"✅ Batch extract bitrate set to {bitrate}.",
                    reply_markup=MediaMenuBuilder.get_settings_bulk_bitrate_menu(bitrate),
                )
        elif pending == "awaiting_settings_archive_part":
            try:
                canonical = archive_split.parse(text_value)
            except ValueError as exc:
                await update.message.reply_text(f"❌ {exc}.")
            else:
                user_settings.set_user_setting(user_id, "archive_part", canonical)
                await update.message.reply_text(
                    f"✅ Archive part size set to <b>{archive_split.label(canonical)}</b>.",
                    reply_markup=MediaMenuBuilder.get_settings_archive_part_menu(canonical),
                    parse_mode="HTML",
                )

        else:
            which = "prefix" if pending.endswith("prefix") else "suffix"
            # "-" is the documented way to clear one without retyping the other.
            value = "" if text_value in ("-", "") else text_value
            user_settings.set_user_setting(user_id, which, value)
            _state = user_settings.get_user_settings(user_id)
            await update.message.reply_text(
                f"✅ Filename {which} set to {value or '(none)'}.",
                reply_markup=MediaMenuBuilder.get_settings_rename_menu(_state),
            )

        for key in list(context.user_data.keys()):
            if key.startswith("awaiting_"):
                del context.user_data[key]
        return True

    async def handle_custom_input(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle custom user input for various operations."""
        user_input = update.message.text.strip()
        user_id = update.effective_user.id

        # Preference prompts are answered first, and before the session guard
        # below - see _handle_settings_prompt for why.
        if await self._handle_settings_prompt(update, context, user_id, user_input):
            return ConversationHandler.END

        if user_id not in self.user_sessions:
            await update.message.reply_text("❌ Session expired. Please send a file first.")
            return ConversationHandler.END

        session = self.user_sessions[user_id]
        current_file = session.get("current_file")

        # --- Create Archive name prompt ---
        # The 📦 button stages the batch and asks for a name; this answers that
        # question. An unusable name keeps the prompt open rather than dropping
        # the staged request, so a mistyped name costs a retype and nothing else.
        if context.user_data.get("awaiting_archive_name"):
            name = _sanitize_archive_name(user_input)
            if not name:
                await update.message.reply_text(
                    "❌ That name has no usable characters. Send a name like `myclips`, or press ✅ Use default name.",
                    reply_markup=MediaMenuBuilder.get_archive_name_menu(),
                )
                return ConversationHandler.END
            context.user_data.pop("awaiting_archive_name", None)
            session["archive_name"] = name
            with contextlib.suppress(Exception):
                self._persist_session(user_id)
            await self._show_archive_summary(session, name, user_id=user_id, message=update.message)
            return ConversationHandler.END

        # --- Create Archive part size, typed from the summary's 📐 picker ---
        # Stores the same preference /usersettings does, then shows the summary
        # again so the new part size is confirmed where the choice was made.
        if context.user_data.get("awaiting_archive_part_size"):
            try:
                canonical = archive_split.parse(user_input)
            except ValueError as exc:
                await update.message.reply_text(f"❌ {exc}.")
                return ConversationHandler.END
            context.user_data.pop("awaiting_archive_part_size", None)
            if user_settings is not None:
                user_settings.set_user_setting(user_id, "archive_part", canonical)
            if session.get("archive_name"):
                await self._show_archive_summary(
                    session, session["archive_name"], user_id=user_id, message=update.message
                )
            else:
                # The size was changed before the name was given: go back to the
                # name prompt (re-arming it) rather than defaulting the name.
                context.user_data["awaiting_archive_name"] = True
                await self._show_archive_name_prompt(session, user_id=user_id, message=update.message)
            return ConversationHandler.END

        # --- Dynamic trimmer flow (Trimmer 1 & 2) ---
        if context.user_data.get("awaiting_trimmer"):
            mode = context.user_data.get("awaiting_trimmer")

            def _clear_trimmer_state() -> None:
                for k in list(context.user_data.keys()):
                    if k.startswith("awaiting_") or k.startswith("trimmer"):
                        del context.user_data[k]

            # A trim without a registered file used to be discovered only after
            # both times were collected. Say so up front instead.
            if not current_file:
                await update.message.reply_text(
                    "❌ No file available to trim. Send a file first, then open the trimmer."
                )
                _clear_trimmer_state()
                return

            try:
                if mode == "trimmer1_start":
                    # Validate start time
                    _ = _parse_time_to_seconds(user_input)
                    context.user_data["trimmer_start"] = user_input.strip()
                    context.user_data["awaiting_trimmer"] = "trimmer1_end"
                    await update.message.reply_text(
                        "📥 Start time saved. Now send END time (HH:MM:SS[.ms])\nExample: 00:10:00",
                        reply_markup=InlineKeyboardMarkup(
                            [[InlineKeyboardButton("❌ Cancel", callback_data="cancel")]]
                        ),
                    )
                    return

                elif mode == "trimmer1_end":
                    start = context.user_data.get("trimmer_start")
                    if not start:
                        await update.message.reply_text("❌ Missing start time. Please restart Trimmer.")
                        _clear_trimmer_state()
                        return

                    # Validate before trimming so a bad end time keeps the
                    # prompt open instead of discarding the user's start time.
                    if _parse_time_to_seconds(user_input) <= _parse_time_to_seconds(start):
                        await update.message.reply_text("❌ End time must be after start time. Send END time again.")
                        return

                    await self._trim_current_media(update, context, session, current_file, start, user_input)
                    _clear_trimmer_state()
                    return

                elif mode == "trimmer2_start":
                    # Save start and ask for duration
                    _ = _parse_time_to_seconds(user_input)
                    context.user_data["trimmer_start"] = user_input.strip()
                    context.user_data["awaiting_trimmer"] = "trimmer2_duration"
                    await update.message.reply_text(
                        "📥 Start time saved. Now send DURATION (HH:MM:SS[.ms] or seconds)\nExample: 00:10:00",
                        reply_markup=InlineKeyboardMarkup(
                            [[InlineKeyboardButton("❌ Cancel", callback_data="cancel")]]
                        ),
                    )
                    return

                elif mode == "trimmer2_duration":
                    start = context.user_data.get("trimmer_start")
                    if not start:
                        await update.message.reply_text("❌ Missing start time. Please restart Trimmer.")
                        _clear_trimmer_state()
                        return

                    start_s = _parse_time_to_seconds(start)
                    dur_s = _parse_time_to_seconds(user_input)
                    end_str = _format_seconds_to_hhmmss(start_s + dur_s)

                    await self._trim_current_media(update, context, session, current_file, start, end_str)
                    _clear_trimmer_state()
                    return
            except ValueError as e:
                await update.message.reply_text(f"❌ {e}")
                return

        # Check what we're waiting for
        if context.user_data.get("awaiting_settings"):
            if user_settings is None:
                await update.message.reply_text("⚠️ Settings backend not available.")
            else:
                cmd = user_input.strip()
                lower = cmd.lower()
                try:
                    if lower.startswith("set prefix:"):
                        val = cmd.split(":", 1)[1].strip()
                        user_settings.set_user_setting(user_id, "prefix", val)
                        await update.message.reply_text(f"✅ Prefix set to: {val}")
                    elif lower.startswith("set suffix:"):
                        val = cmd.split(":", 1)[1].strip()
                        user_settings.set_user_setting(user_id, "suffix", val)
                        await update.message.reply_text(f"✅ Suffix set to: {val}")
                    elif lower.startswith("set upload_mode:"):
                        val = cmd.split(":", 1)[1].strip().lower()
                        if val in ("video", "file", "zip"):
                            user_settings.set_user_setting(user_id, "upload_mode", val)
                            await update.message.reply_text(f"✅ Upload mode set to: {val}")
                        else:
                            await update.message.reply_text("❌ Invalid upload_mode. Choose video|file|zip")
                    elif lower == "toggle save_thumbnail":
                        cur = user_settings.get_user_settings(user_id).get("save_thumbnail", False)
                        user_settings.set_user_setting(user_id, "save_thumbnail", not cur)
                        await update.message.reply_text(f"✅ save_thumbnail set to: {not cur}")
                    elif lower.startswith("set thumb_url:"):
                        val = cmd.split(":", 1)[1].strip()
                        user_settings.set_user_setting(user_id, "default_thumbnail", val)
                        user_settings.set_user_setting(user_id, "save_thumbnail", True)
                        await update.message.reply_text("✅ Default thumbnail saved.")
                    elif lower == "clear_thumb":
                        user_settings.set_user_setting(user_id, "default_thumbnail", None)
                        user_settings.set_user_setting(user_id, "save_thumbnail", False)
                        await update.message.reply_text("✅ Default thumbnail cleared.")
                    else:
                        await update.message.reply_text(
                            "❓ Unknown settings command. Send /usersettings for instructions."
                        )
                except Exception:
                    await update.message.reply_text("⚠️ Failed to update settings.")

            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]

        elif context.user_data.get("awaiting_crf"):
            if user_input.isdigit() and 18 <= int(user_input) <= 51:
                await self.compress_video(update, context, session, user_input)
            else:
                await update.message.reply_text("❌ Invalid CRF. Enter 18-51.")
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]

        elif context.user_data.get("awaiting_bulk_bitrate"):
            # Custom Extract Audio bitrate for the next ▶️ Apply Bulk.
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            _bitrate = _sanitize_audio_bitrate(user_input, default="")
            if not _bitrate:
                await update.message.reply_text(
                    f"❌ Invalid bitrate. Use a value between {_AUDIO_BITRATE_MIN_KBPS}k and"
                    f" {_AUDIO_BITRATE_MAX_KBPS}k (e.g. 128k)."
                )
            else:
                _write_bulk_setting(user_id, session, "bulk_extract_bitrate", _bitrate)
                await update.message.reply_text(f"✅ Bulk Extract Audio bitrate set to {_bitrate}.")

        elif context.user_data.get("awaiting_bulk_crf"):
            # Custom compress quality for the next ▶️ Apply Bulk.
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]
            _crf = _parse_bulk_crf(user_input)
            if _crf is None:
                await update.message.reply_text(
                    f"❌ Invalid CRF. Enter {_BULK_COMPRESS_CRF_MIN}-{_BULK_COMPRESS_CRF_MAX}."
                )
            else:
                _write_bulk_setting(user_id, session, "bulk_crf", _crf)
                await update.message.reply_text(f"✅ Bulk compress CRF set to {_crf}.")

        elif context.user_data.get("awaiting_resolution") or context.user_data.get("awaiting_custom_resolution"):
            match = re.fullmatch(r"\s*(\d{1,4})\s*[xX]\s*(\d{1,4})\s*", user_input)
            if not match:
                await update.message.reply_text("❌ Use WIDTHxHEIGHT, for example 1280x720.")
                return
            width, height = map(int, match.groups())
            if not (16 <= width <= 7680 and 16 <= height <= 4320 and width % 2 == 0 and height % 2 == 0):
                await update.message.reply_text("❌ Use even dimensions: width 16–7680 and height 16–4320.")
                return
            if not current_file or current_file.get("type") != "video":
                await update.message.reply_text("❌ Select a video before changing its resolution.")
                for key in ("awaiting_resolution", "awaiting_custom_resolution"):
                    context.user_data.pop(key, None)
                return

            for key in ("awaiting_resolution", "awaiting_custom_resolution"):
                context.user_data.pop(key, None)
            if not await self._check_conversion_quota(update, context):
                return
            await update.message.reply_text(f"📐 Changing resolution to {width}x{height}…")
            # A job already running for this media is not the one this fetch may
            # queue: cancel it so it cannot deliver a stale result of its own.
            if current_file.get("_pipeline_job_id"):
                await self._cancel_stale_pipeline_job(session, "change_resolution", user_id)
            # Built before the fetch so a large source is fetched by the pipeline
            # for this scale, not for whatever the previous action declared.
            scale_filter = (
                f"scale={width}:{height}:force_original_aspect_ratio=decrease,pad={width}:{height}:(ow-iw)/2:(oh-ih)/2"
            )
            ffmpeg_args = [
                "-map",
                "0:v:0",
                "-map",
                "0:a?",
                "-vf",
                scale_filter,
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "23",
                "-c:a",
                "aac",
                "-b:a",
                "128k",
                *_source_metadata_ffmpeg_args(current_file),
                "-movflags",
                "+faststart",
            ]
            _declare_pipeline_conversion(
                current_file,
                ffmpeg_args=ffmpeg_args,
                output_ext=".mp4",
                conversion_type="change_resolution",
                caption=_metadata_caption(current_file),
            )
            session["current_file"] = current_file
            current_file, _pipeline_notice = await self._ensure_local_media(
                update, context, session, current_file, notify=update.message.reply_text
            )
            if current_file is None:
                return
            if current_file.get("_pipeline_job_id"):
                _pipeline_job_id = current_file["_pipeline_job_id"]
                await self._watch_pipeline_job(
                    update,
                    context,
                    _pipeline_job_id,
                    f"✅ Large file queued (Job: {_pipeline_job_id[:8]}...). I'll send the video when ready.",
                    message=update.message,
                    notice=_pipeline_notice,
                )
                return
            output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
            os.makedirs(output_base, exist_ok=True)
            output_path = os.path.join(output_base, f"{current_file['id']}_{width}x{height}.mp4")
            input_path = self._local_copy(current_file)
            if input_path is None:
                if not await self._enqueue_keyed_job(
                    update,
                    context,
                    current_file,
                    output_path=output_path,
                    ffmpeg_args=ffmpeg_args,
                    output_ext=".mp4",
                    job_type="change_resolution",
                    caption=_metadata_caption(current_file),
                    notify=update.message.reply_text,
                ):
                    await update.message.reply_text("❌ The media has no local copy and no stored object to work from.")
            else:
                try:
                    success = await self.converter.change_resolution(input_path, output_path, width, height)
                    if success and os.path.exists(output_path):
                        await self._send_video_result(
                            context.bot,
                            update.effective_chat.id,
                            output_path,
                            caption=_metadata_caption(current_file),
                            delivery_name=_video_delivery_name(current_file, output_path),
                            upload_mode=_user_upload_mode(update.effective_user.id),
                        )
                    else:
                        await update.message.reply_text("❌ Failed to change resolution.")
                finally:
                    if os.path.exists(output_path):
                        with contextlib.suppress(OSError):
                            os.remove(output_path)

        elif context.user_data.get("awaiting_caption"):
            # The Caption Editor's answer. Both halves matter: the caption is
            # stored on the file, where every later delivery of this media reads
            # it (``_metadata_caption``), and the media is re-sent with it right
            # away - the proof is the copy arriving with the new words on it.
            # The old code wrote a field no delivery ever read and answered
            # "saved": the caption looked accepted and appeared nowhere.
            _typed_caption = str(user_input or "").strip()
            if not current_file:
                await update.message.reply_text("❌ No file in session.")
            elif not _typed_caption:
                # An empty answer would deliver the media with no caption at all.
                # Ask again rather than accept it, keeping the prompt armed.
                await update.message.reply_text(
                    "❌ The caption cannot be empty. Send the text it should carry, "
                    "or - to go back to the media's own caption."
                )
                return ConversationHandler.END
            else:
                if _typed_caption == "-":
                    # The way back: a caption set by mistake must be undoable
                    # from the prompt that set it.
                    current_file.pop("caption", None)
                    current_file.pop("_pipeline_caption", None)
                    _note = "♻️ Back to the media's own caption."
                else:
                    current_file["caption"] = _typed_caption
                    current_file["_pipeline_caption"] = _typed_caption
                    _note = "✅ Caption set — the copy above carries it."
                session["current_file"] = current_file
                with contextlib.suppress(Exception):
                    self._persist_session(update.effective_user.id)
                await self._redeliver_current_media(update, context, session, success_note=_note)
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]

        elif context.user_data.get("awaiting_rename"):
            _new_name = str(user_input or "").strip()
            if not current_file:
                await update.message.reply_text("❌ No file in session.")
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]
            elif not _new_name:
                # An empty answer would blank the name, and every delivery name is
                # built from it - the file would go out under the opaque output
                # path instead of the name the user chose. Ask again rather than
                # accept it, keeping the prompt armed.
                await update.message.reply_text("❌ The filename cannot be empty. Send a name (include the extension).")
            else:
                # Only change stored name, do not move files on disk here. The
                # delivery name is rebuilt from this stem plus the output
                # extension, so a renamed file keeps whatever the conversion
                # produced while carrying the name the user chose.
                session["current_file"]["name"] = _new_name
                await update.message.reply_text(f"✅ Filename set to: {_new_name}")
                with contextlib.suppress(Exception):
                    self._persist_session(update.effective_user.id)
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]

        elif context.user_data.get("awaiting_split"):
            # The whole split - splitting and the one-at-a-time delivery of the
            # parts - lives in one place, for video and audio alike.
            await self._handle_split_request(update, context, session, user_input)
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]

        elif context.user_data.get("awaiting_trim"):
            # Handle trim time input (audio or video).
            # NOTE: the awaiting flag must survive the start -> end transition,
            # otherwise the second reply never reaches this branch.
            context.user_data["trim_time"] = user_input
            if context.user_data["awaiting_trim"] == "start":
                # Validate before collecting the end time: without a file the
                # old code asked for both times and only then said it could not
                # trim anything.
                if not current_file:
                    await update.message.reply_text("❌ No file available to trim. Send an audio or video file first.")
                    for key in list(context.user_data.keys()):
                        if key.startswith("awaiting_"):
                            del context.user_data[key]
                    return
                try:
                    _parse_time_to_seconds(user_input)
                except ValueError as exc:
                    await update.message.reply_text(f"❌ {exc}")
                    return
                context.user_data["start_time"] = user_input.strip()
                context.user_data["awaiting_trim"] = "end"
                await update.message.reply_text(
                    "📥 Start time saved. Now send the END time (HH:MM:SS[.ms])\nExample: 00:01:30"
                )
                return

            start_time = context.user_data.get("start_time", "00:00:00")
            end_time = user_input

            await self._trim_current_media(update, context, session, current_file, start_time, end_time)
            for key in list(context.user_data.keys()):
                if key.startswith("awaiting_"):
                    del context.user_data[key]

        elif context.user_data.get("awaiting_screenshot_time"):
            # Handle screenshot time
            await update.message.reply_text(f"🖼️ Taking screenshot at {user_input}...")

            output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
            with contextlib.suppress(OSError):
                os.makedirs(output_base, exist_ok=True)
            output_path = os.path.join(output_base, f"{current_file['id']}_screenshot.jpg")
            # The same rope every other action takes: a lazily-registered upload
            # is fetched (or read from storage) before the frame is grabbed, so a
            # screenshot of a file the user just sent does not answer "File not
            # available on disk."
            current_file, _ = await self._ensure_local_media(
                update, context, session, current_file, notify=update.message.reply_text
            )
            if current_file is None:
                return
            input_path = await self._resolve_local_source(current_file, require_stored_key_only=True)
            if not input_path:
                await update.message.reply_text("❌ File not available on disk.")
                return
            success = await self.converter.take_screenshot_at_time(input_path, output_path, user_input)

            if success and os.path.exists(output_path):
                with open(output_path, "rb") as photo_file:
                    await context.bot.send_photo(
                        chat_id=update.effective_chat.id,
                        photo=photo_file,
                        caption=_metadata_caption(current_file),
                    )
                os.remove(output_path)
            else:
                await update.message.reply_text("❌ Failed to take screenshot.")

        elif context.user_data.get("awaiting_screenshot_count"):
            # Handle multiple screenshots
            if user_input.isdigit() and 2 <= int(user_input) <= 20:
                count = int(user_input)
                await update.message.reply_text(f"🖼️ Taking {count} screenshots...")

                # ``output_base`` is branch-local: it was never defined here, so
                # this prompt used to die with a NameError before making a grid.
                output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
                with contextlib.suppress(OSError):
                    os.makedirs(output_base, exist_ok=True)

                # Same shared fetch as the single-screenshot branch: the grid of a
                # freshly sent media must not be refused for want of a download.
                current_file, _ = await self._ensure_local_media(
                    update, context, session, current_file, notify=update.message.reply_text
                )
                if current_file is None:
                    return
                input_path = await self._resolve_local_source(current_file, require_stored_key_only=True)
                if not input_path:
                    await update.message.reply_text("❌ File not available on disk.")
                    return
                screenshots = await self.converter.take_screenshot_grid(
                    input_path,
                    os.path.join(output_base, f"{current_file['id']}_grid"),
                    count,
                )

                if screenshots:
                    # Send as album
                    media_group = []
                    for i, screenshot_path in enumerate(screenshots):
                        with open(screenshot_path, "rb") as photo_file:
                            media_group.append(
                                InputMediaPhoto(
                                    photo_file,
                                    caption=(f"Screenshot {i + 1}" if i == 0 else ""),
                                )
                            )

                    await context.bot.send_media_group(chat_id=update.effective_chat.id, media=media_group)

                    # Cleanup
                    for screenshot_path in screenshots:
                        if os.path.exists(screenshot_path):
                            os.remove(screenshot_path)
                else:
                    await update.message.reply_text("❌ Failed to take screenshots.")
            else:
                await update.message.reply_text("❌ Enter number 2-20.")
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]

        elif context.user_data.get("awaiting_framerate"):
            if not current_file or current_file.get("type") != "video":
                await update.message.reply_text("❌ Select a video before changing its framerate.")
                context.user_data.pop("awaiting_framerate", None)
                return
            try:
                fps = float(user_input.strip())
            except (TypeError, ValueError):
                fps = float("nan")
            if not math.isfinite(fps) or not 1 <= fps <= 120:
                await update.message.reply_text("❌ Enter a finite framerate from 1 to 120 (for example 23.976).")
                return

            if not await self._check_conversion_quota(update, context):
                context.user_data.pop("awaiting_framerate", None)
                return
            context.user_data.pop("awaiting_framerate", None)
            await update.message.reply_text(f"⏱️ Changing framerate to {fps:g} fps…")
            output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
            os.makedirs(output_base, exist_ok=True)
            fps_token = f"{fps:.3f}".rstrip("0").rstrip(".").replace(".", "p")
            output_path = os.path.join(output_base, f"{current_file['id']}_fr_{fps_token}.mp4")
            ffmpeg_args = [
                "-map",
                "0:v:0",
                "-map",
                "0:a?",
                "-r",
                f"{fps:g}",
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "23",
                "-c:a",
                "aac",
                "-b:a",
                "128k",
                *_source_metadata_ffmpeg_args(current_file),
                "-movflags",
                "+faststart",
            ]
            current_file, _ = await self._ensure_local_media(
                update, context, session, current_file, notify=update.message.reply_text
            )
            if current_file is None:
                return
            input_path = self._local_copy(current_file)
            if input_path is None:
                if not await self._enqueue_keyed_job(
                    update,
                    context,
                    current_file,
                    output_path=output_path,
                    ffmpeg_args=ffmpeg_args,
                    output_ext=".mp4",
                    job_type="change_framerate",
                    caption=_metadata_caption(current_file),
                    notify=update.message.reply_text,
                ):
                    await update.message.reply_text("❌ The media has no local copy and no stored object to work from.")
            else:
                try:
                    success = await self.converter.change_framerate(input_path, output_path, fps)
                    if success and os.path.exists(output_path):
                        await self._send_video_result(
                            context.bot,
                            update.effective_chat.id,
                            output_path,
                            caption=_metadata_caption(current_file),
                            delivery_name=_video_delivery_name(current_file, output_path),
                            upload_mode=_user_upload_mode(update.effective_user.id),
                        )
                    else:
                        await update.message.reply_text("❌ Failed to change framerate.")
                finally:
                    if os.path.exists(output_path):
                        with contextlib.suppress(OSError):
                            os.remove(output_path)

        elif context.user_data.get("awaiting_mp3_bitrate"):
            # Handle a custom bitrate for video -> MP3 extraction
            parsed = _sanitize_audio_bitrate(user_input, default="")
            if parsed:
                await self.convert_to_mp3(update, context, session, bitrate=parsed)
            else:
                await update.message.reply_text("❌ Invalid bitrate. Use a value between 32k and 320k (e.g. 128k).")
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]

        elif context.user_data.get("awaiting_bitrate"):
            # Handle custom bitrate
            parsed = _sanitize_audio_bitrate(user_input, default="")
            if parsed:
                await self.adjust_bitrate(update, context, session, parsed)
            else:
                await update.message.reply_text("❌ Invalid bitrate. Use a value between 32k and 320k (e.g. 128k).")
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]

        elif context.user_data.get("awaiting_optimize"):
            # Handle custom optimization
            try:
                preset, crf, bitrate = user_input.split(",")
                await update.message.reply_text(f"⚡ Optimizing with preset={preset}, crf={crf}, bitrate={bitrate}...")

                output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
                with contextlib.suppress(OSError):
                    os.makedirs(output_base, exist_ok=True)
                output_path = os.path.join(output_base, f"{current_file['id']}_optimized.mp4")
                cmd = [
                    "-c:v",
                    "libx264",
                    "-preset",
                    preset.strip(),
                    "-crf",
                    crf.strip(),
                    "-c:a",
                    "aac",
                    "-b:a",
                    bitrate.strip(),
                    "-movflags",
                    "+faststart",
                ]

                current_file, _ = await self._ensure_local_media(
                    update, context, session, current_file, notify=update.message.reply_text
                )
                if current_file is None:
                    return
                input_path = self._local_copy(current_file)
                if input_path is None:
                    # No local copy: the worker runs exactly this command against
                    # the stored object (the same route the optimizer takes).
                    if not await self._enqueue_keyed_job(
                        update,
                        context,
                        current_file,
                        output_path=output_path,
                        ffmpeg_args=list(cmd),
                        output_ext=".mp4",
                        job_type="optimize_video",
                        caption=_metadata_caption(current_file),
                        notify=update.message.reply_text,
                    ):
                        await update.message.reply_text(
                            "❌ The media has no local copy and no stored object to optimize."
                        )
                else:
                    success, _ = await self.converter.execute_ffmpeg(cmd, input_path, output_path)

                    if success and os.path.exists(output_path):
                        await self._send_video_result(
                            context.bot,
                            update.effective_chat.id,
                            output_path,
                            caption=_metadata_caption(current_file),
                            delivery_name=_video_delivery_name(current_file, output_path),
                            upload_mode=_user_upload_mode(update.effective_user.id),
                        )
                        os.remove(output_path)
                    else:
                        await update.message.reply_text("❌ Optimization failed.")
            except Exception:
                logger.exception("Invalid custom optimize input; expected preset,crf,bitrate")
                await update.message.reply_text("❌ Invalid format. Use: preset,crf,bitrate")
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]

        elif context.user_data.get("awaiting_merge_trim"):
            # Merge + Trim: the typed answer is the start and end for the merged
            # file. A bad answer keeps the prompt armed rather than dropping it.
            raw = str(user_input).replace("-", " ").replace(",", " ").split()
            try:
                if len(raw) < 2:
                    raise ValueError("send both a start and an end time")
                start_s = _parse_time_to_seconds(raw[0])
                end_s = _parse_time_to_seconds(raw[1])
            except ValueError as exc:
                await update.message.reply_text(f"❌ {exc}.\nSend e.g. 00:10 00:40")
                return ConversationHandler.END
            if end_s <= start_s:
                await update.message.reply_text("❌ The end must be after the start. Send e.g. 00:10 00:40")
                return ConversationHandler.END
            if not await self._check_conversion_quota(update, context):
                return ConversationHandler.END
            await self._merge_videos_core(
                update,
                context,
                session,
                notify=update.message.reply_text,
                post="trim",
                trim=(_format_seconds_to_hhmmss(start_s), _format_seconds_to_hhmmss(end_s)),
            )

        elif context.user_data.get("awaiting_merge_convert"):
            # Merge + Convert: the typed answer is the target video container.
            target = str(user_input).strip().lower().lstrip(".")
            supported = self.converter.supported_formats.get("video") or ()
            if f".{target}" not in supported:
                _choices = ", ".join(sorted(str(ext).lstrip(".") for ext in supported))
                await update.message.reply_text(f"❌ Unsupported format: {target}.\nSupported: {_choices}")
                return ConversationHandler.END
            if not await self._check_conversion_quota(update, context):
                return ConversationHandler.END
            await self._merge_videos_core(
                update,
                context,
                session,
                notify=update.message.reply_text,
                post="convert",
                target_format=target,
            )

        elif context.user_data.get("awaiting_metadata"):
            # Handle metadata JSON
            try:
                metadata = json.loads(user_input)
                output_base = getattr(config, "OUTPUT_PATH", "storage/output") if config else "storage/output"
                with contextlib.suppress(OSError):
                    os.makedirs(output_base, exist_ok=True)
                # Keep the source container: ``edit_metadata`` copies the streams
                # (``-c copy``), so a hardcoded ``.mp4`` made the write fail for
                # everything else - a webm's vp9/opus is not an MP4 stream.
                _metadata_ext = file_utils.safe_extension(current_file.get("name"), ".mp4")
                output_path = os.path.join(output_base, f"{current_file['id']}_with_metadata{_metadata_ext}")

                # Editing tags needs the bytes. A lazily-registered upload has no
                # local copy and nothing in storage yet, so the media is fetched
                # through the shared guard first (a stored object is reused, else
                # the same pipe every other button uses); the stored key alone is
                # then read out of the bucket. Without the guard a metadata edit of
                # a file the user had just sent answered "File not available on
                # disk."
                current_file, _ = await self._ensure_local_media(
                    update, context, session, current_file, notify=update.message.reply_text
                )
                if current_file is None:
                    return
                input_path = await self._resolve_local_source(current_file, require_stored_key_only=True)
                if not input_path:
                    await update.message.reply_text("❌ File not available on disk.")
                    return
                success = await self.converter.edit_metadata(input_path, output_path, metadata)

                if success and os.path.exists(output_path):
                    await self._send_video_result(
                        context.bot,
                        update.effective_chat.id,
                        output_path,
                        caption=_metadata_caption(current_file),
                        delivery_name=_video_delivery_name(current_file, output_path),
                        upload_mode=_user_upload_mode(update.effective_user.id),
                    )
                    os.remove(output_path)
                else:
                    await update.message.reply_text("❌ Failed to update metadata.")
            except json.JSONDecodeError:
                await update.message.reply_text("❌ Invalid JSON format.")
                for key in list(context.user_data.keys()):
                    if key.startswith("awaiting_"):
                        del context.user_data[key]

        # Clear context
        for key in list(context.user_data.keys()):
            if key.startswith("awaiting_"):
                del context.user_data[key]

        return ConversationHandler.END

    async def handle_text_message(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Track custom inputs that start potentially long media operations."""
        heavy_inputs = (
            "awaiting_framerate",
            "awaiting_resolution",
            "awaiting_custom_resolution",
            "awaiting_bitrate",
            "awaiting_video_bitrate",
            "awaiting_merge_trim",
            "awaiting_merge_convert",
            "awaiting_trimmer",
            "awaiting_trim",
        )
        pending = next((name for name in heavy_inputs if context.user_data.get(name)), None)
        if pending is None:
            return await self._handle_text_message_impl(update, context)

        finished = asyncio.Event()
        outcome = {"status": "done", "message": "Operation finished"}
        operation_task = asyncio.current_task()
        watcher = None
        if operation_task is not None:
            watcher = asyncio.create_task(
                self._watch_inline_callback_progress(
                    update,
                    context,
                    pending.removeprefix("awaiting_"),
                    operation_task,
                    finished,
                    outcome,
                )
            )
        try:
            return await self._handle_text_message_impl(update, context)
        except Exception:
            outcome["status"] = "error"
            outcome["message"] = "Operation failed."
            raise
        finally:
            if operation_task is not None and operation_task.cancelling() and outcome["status"] == "done":
                outcome["status"] = "cancelled"
                outcome["message"] = "Operation cancelled."
            finished.set()
            if watcher is not None:
                try:
                    await asyncio.wait_for(watcher, timeout=5)
                except TimeoutError:
                    watcher.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await watcher
