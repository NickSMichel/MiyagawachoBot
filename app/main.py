import os, logging
from dataclasses import dataclass
from uuid import uuid4
from typing import Optional, Any, Dict, List, Literal
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator, ConfigDict, model_validator, ValidationError
from dotenv import load_dotenv
import re
from time import time

from app.helper import client_from_env
import asyncio
import httpx

from app.bridge import is_attached, schedule_send_embed_with_options
from app.roblox_group_ranker import (
    RobloxGroupRanker,
    RobloxGroupRankerError,
    RoleNotFoundError,
    group_ranker_from_env,
)

load_dotenv()

def _split_options(s: str | None) -> List[str]:
    if not s:
        return []
    out = []
    for part in s.split(","):
        p = part.strip()
        if p:
            out.append(p)
    return out

BRIDGE_TOKEN = os.getenv("BRIDGE_TOKEN") or ""
DEFAULT_CHANNEL_ID = os.getenv("DEFAULT_CHANNEL_ID")
SELECT_OPTIONS = _split_options(os.getenv("SELECT_OPTIONS"))

if not BRIDGE_TOKEN:
    raise RuntimeError("BRIDGE_TOKEN missing .env")

allowed_places_env = os.getenv("ALLOWED_PLACE_IDS", "").strip()
ALLOWED_PLACE_IDS: Optional[List[int]] = None
if allowed_places_env:
    try:
        ALLOWED_PLACE_IDS = [int(x.strip()) for x in allowed_places_env.split(",") if x.strip()]
    except ValueError:
        raise RuntimeError("ALLOWED_PLACE_IDS doesn't have proper integers")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
logger = logging.getLogger("roblox-bridge")

app = FastAPI(title="Roblox Bridge (Questions→Embed)", version="0.4.0")

UID_RE = re.compile(r"\((\d+)\)")
_ds_client = None
_group_ranker: Optional[RobloxGroupRanker] | bool = None
_auto_rank_lock = asyncio.Lock()
_auto_rank_request_cache: Dict[str, tuple[float, Dict[str, Any]]] = {}
_auto_rank_user_last_seen: Dict[int, float] = {}

AUTO_RANK_GROUP_ID = 33987338
AUTO_RANK_ALLOWED_TARGETS = {5, 6}
AUTO_RANK_PROTECTED_RANK_MIN = 7
AUTO_RANK_TOKEN = (
    os.getenv("AUTO_RANK_BEARER_TOKEN")
    or os.getenv("AUTORANK_BEARER_TOKEN")
    or os.getenv("BRIDGE_TOKEN")
    or ""
)
AUTO_RANK_RATE_LIMIT_SECONDS = max(0, int(os.getenv("AUTO_RANK_RATE_LIMIT_SECONDS", "2")))
AUTO_RANK_IDEMPOTENCY_TTL_SECONDS = max(60, int(os.getenv("AUTO_RANK_IDEMPOTENCY_TTL_SECONDS", "900")))

APPLICATION_WEBHOOK_URLS = _split_options(os.getenv("APPLICATION_WEBHOOK_URLS"))
APPLICATION_QUEUE_SIZE = max(1, int(os.getenv("APPLICATION_QUEUE_SIZE", "200")))
APPLICATION_MAX_RETRIES = max(1, int(os.getenv("APPLICATION_MAX_RETRIES", "6")))
APPLICATION_MIN_INTERVAL_SECONDS = max(0.0, float(os.getenv("APPLICATION_MIN_INTERVAL_SECONDS", "1.25")))
APPLICATION_DEFAULT_RETRY_AFTER_SECONDS = max(1.0, float(os.getenv("APPLICATION_DEFAULT_RETRY_AFTER_SECONDS", "10")))
APPLICATION_REQUEST_TIMEOUT_SECONDS = max(3.0, float(os.getenv("APPLICATION_REQUEST_TIMEOUT_SECONDS", "12")))

ATTENDANCE_WEBHOOK_URLS = _split_options(os.getenv("ATTENDANCE_WEBHOOK_URLS"))
ATTENDANCE_QUEUE_SIZE = max(1, int(os.getenv("ATTENDANCE_QUEUE_SIZE", "300")))
ATTENDANCE_MAX_RETRIES = max(1, int(os.getenv("ATTENDANCE_MAX_RETRIES", "8")))
ATTENDANCE_MIN_INTERVAL_SECONDS = max(0.0, float(os.getenv("ATTENDANCE_MIN_INTERVAL_SECONDS", "1.5")))
ATTENDANCE_DEFAULT_RETRY_AFTER_SECONDS = max(1.0, float(os.getenv("ATTENDANCE_DEFAULT_RETRY_AFTER_SECONDS", "20")))
ATTENDANCE_REQUEST_TIMEOUT_SECONDS = max(3.0, float(os.getenv("ATTENDANCE_REQUEST_TIMEOUT_SECONDS", "15")))

_application_queue: Optional[asyncio.Queue["ApplicationDispatchJob"]] = None
_application_worker_task: Optional[asyncio.Task[Any]] = None
_application_http_client: Optional[httpx.AsyncClient] = None
_application_next_send_at = 0.0
_application_next_url_index = 0
_application_last_error = ""

_attendance_queue: Optional[asyncio.Queue["AttendanceDispatchJob"]] = None
_attendance_worker_task: Optional[asyncio.Task[Any]] = None
_attendance_http_client: Optional[httpx.AsyncClient] = None
_attendance_next_send_at = 0.0
_attendance_next_url_index = 0
_attendance_last_error = ""


@dataclass
class ApplicationDispatchJob:
    requestId: str
    payload: Dict[str, Any]
    receivedAtUnix: int
    resultFuture: asyncio.Future[tuple[bool, str]]


@dataclass
class AttendanceDispatchJob:
    requestId: str
    payload: Dict[str, Any]
    receivedAtUnix: int
    resultFuture: asyncio.Future[tuple[bool, str]]


# ---------- Models ----------
class Meta(BaseModel):
    model_config = ConfigDict(extra='allow')   # Pydantic v2

    placeId: Optional[int] = None
    player: Optional[str] = None
    severity: Optional[Literal["info","warn","error"]] = None
    uniqueId: Optional[str] = None             # ⬅️ explizit aufnehmen (optional)

class ExtraField(BaseModel):
    name: str
    value: str
    inline: bool = False

class Opts(BaseModel):
    title: Optional[str] = "New Event Request"
    color: Optional[Any] = 0x5865F2
    username: Optional[str] = "Event Bot"        # (Webhook-only, ignoriert vom Bot)
    avatar_url: Optional[str] = "https://i.imgur.com/AfFp7pu.png"  # (Webhook-only)
    includeTimestamp: Optional[bool] = True
    author_name: Optional[str] = "upsibey • sunflower"

class Questions(BaseModel):
    day: Optional[str] = None
    exactDate: Optional[str] = None
    exactDateSlot: Optional[int] = None
    guestCount: Optional[Any] = None
    occasion: Optional[str] = None
    guestOfHonor: Optional[str] = None
    foodOrActivity: Optional[str] = None
    geishaRequest: Optional[str] = None
    timeStamp: Optional[int] = None
    timestamp: Optional[int] = None
    easternTimeZone: Optional[str] = None

class BridgePayload(BaseModel):
    channel_id: Optional[str] = None        # falls leer -> DEFAULT_CHANNEL_ID
    questions: Questions
    extras: Optional[List[ExtraField]] = None
    opts: Optional[Opts] = None
    meta: Optional[Meta] = None
    # Optional override für Options (sonst SELECT_OPTIONS aus .env)
    options: Optional[List[str]] = None

    @field_validator("options")
    @classmethod
    def _valid_options(cls, v):
        if v is None:
            return v
        if not (1 <= len(v) <= 25):
            raise ValueError("options must have between 1 and 25 items")
        vv = []
        for s in v:
            s = str(s).strip()
            if not s:
                raise ValueError("options must not contain empty items")
            if len(s) > 100:
                raise ValueError("options items must be <= 100 chars")
            vv.append(s)
        return vv

class RankRequest(BaseModel):
    userId: int = Field(..., ge=1, description="Target Roblox user id")
    roleId: Optional[int] = Field(default=None, ge=1, description="Role id to assign")
    roleName: Optional[str] = Field(default=None, max_length=100, description="Role display name")
    onlyIfCurrentRankEquals: Optional[int] = Field(
        default=None,
        ge=0,
        le=255,
        description="Only apply rank change when current live group rank equals this value",
    )
    onlyIfCurrentRankAtMost: Optional[int] = Field(
        default=None,
        ge=0,
        le=255,
        description="Only apply rank change when current live group rank is at most this value",
    )

    @model_validator(mode="after")
    def _validate_choice(self) -> "RankRequest":
        has_role_id = self.roleId is not None
        has_role_name = self.roleName is not None and self.roleName.strip() != ""
        if has_role_id == has_role_name:
            # either both True or both False → invalid
            raise ValueError("Provide exactly one of roleId or roleName")

        if self.onlyIfCurrentRankEquals is not None and self.onlyIfCurrentRankAtMost is not None:
            raise ValueError("Provide at most one of onlyIfCurrentRankEquals or onlyIfCurrentRankAtMost")

        return self

class VipAutoRankRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    userId: int = Field(..., ge=1, strict=True)
    groupId: int = Field(..., strict=True)
    targetRank: int = Field(..., strict=True)
    reason: Literal["player_joined", "periodic_check"]
    requestId: str = Field(..., min_length=1, max_length=120)
    timestampUnix: int = Field(..., ge=1, strict=True)

    @field_validator("targetRank")
    @classmethod
    def _validate_target_rank(cls, value: int) -> int:
        if value not in AUTO_RANK_ALLOWED_TARGETS:
            raise ValueError("targetRank must be one of [5, 6]")
        return value

    @field_validator("groupId")
    @classmethod
    def _validate_group_id(cls, value: int) -> int:
        if value != AUTO_RANK_GROUP_ID:
            raise ValueError(f"groupId must be {AUTO_RANK_GROUP_ID}")
        return value

# ---------- Helpers ----------
def get_ds():
    global _ds_client
    if _ds_client is None:
        try:
            _ds_client = client_from_env()
            logger.info("DataStore client initialisiert (universe=%s, datastore=%s)", 
                        os.getenv("RC_UNIVERSE_ID") or os.getenv("ROBLOX_UNIVERSE_ID"),
                        os.getenv("RC_DATASTORE_NAME", "Reservations"))
        except Exception as e:
            logger.warning("DataStore client NICHT aktiv (%s). Reservierungen werden nicht persistiert.", e)
            _ds_client = False  # Marker: bewusst deaktiviert
    return _ds_client if _ds_client is not False else None

def get_group_ranker() -> Optional[RobloxGroupRanker]:
    global _group_ranker
    if _group_ranker is None:
        try:
            _group_ranker = group_ranker_from_env()
            logger.info("Group ranker initialisiert für Gruppe %s", _group_ranker.group_id)
        except Exception as exc:
            logger.warning("Group ranker deaktiviert: %s", exc)
            _group_ranker = False
    return _group_ranker if _group_ranker is not False else None

def ensure_unique_id(meta: Optional[Meta]) -> str:
    # wenn vom Roblox-Client geliefert → benutzen; sonst generieren
    if meta and hasattr(meta, "uniqueId") and getattr(meta, "uniqueId"):
        return str(getattr(meta, "uniqueId"))
    return str(uuid4())

def extract_owner_id(meta: Optional[Meta]) -> Optional[int]:
    if not meta or not meta.player:
        return None
    m = UID_RE.search(meta.player)
    if not m:
        return None
    try:
        return int(m.group(1))
    except:
        return None

def extract_player_name(meta: Optional[Meta]) -> Optional[str]:
    """
    Extract player name from meta.player field.
    Expected format: "PlayerName (12345)" or just "PlayerName"
    
    Returns:
        Player name string or None if not found
    """
    if not meta or not meta.player:
        return None
    
    player_str = str(meta.player).strip()
    # Remove the ID part in parentheses if present: "Name (123)" -> "Name"
    m = UID_RE.search(player_str)
    if m:
        # Extract everything before the opening parenthesis
        name = player_str[:m.start()].strip()
        return name if name else None
    
    # If no ID found, return the whole string as the name
    return player_str if player_str else None

def make_questions_dict(q: "Questions") -> Dict[str, Any]:
    return {
        "day": q.day,
        "exactDate": q.exactDate,
        "exactDateSlot": q.exactDateSlot,
        "guestCount": q.guestCount,
        "occasion": q.occasion,
        "guestOfHonor": q.guestOfHonor,
        "foodOrActivity": q.foodOrActivity,
        "geishaRequest": q.geishaRequest,
        "timeStamp": q.timeStamp,
        "timestamp": q.timestamp,
        "easternTimeZone": q.easternTimeZone,
        # timestamp/uniqueId füllen wir kurz vor dem Persist
    }

def _read_reservation_timestamp_seconds(q: Questions) -> Optional[int]:
    if isinstance(q.timestamp, (int, float)):
        return int(q.timestamp)
    if isinstance(q.timeStamp, (int, float)):
        return int(q.timeStamp)
    return None

def _format_human_time(value: datetime) -> str:
    hour12 = value.hour % 12
    if hour12 == 0:
        hour12 = 12
    meridiem = "AM" if value.hour < 12 else "PM"
    return f"{value.strftime('%B')} {value.day}, {hour12}:{value.minute:02d} {meridiem}"

def require_bearer(auth_header: str | None, *, valid_tokens: Optional[List[str]] = None) -> None:
    if not auth_header or not auth_header.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing or invalid Authorization header")

    allowed_tokens: List[str] = []
    source_tokens = valid_tokens if valid_tokens is not None else [BRIDGE_TOKEN]
    for token_candidate in source_tokens:
        if isinstance(token_candidate, str):
            normalized_token = token_candidate.strip()
            if normalized_token and normalized_token not in allowed_tokens:
                allowed_tokens.append(normalized_token)

    if not allowed_tokens:
        raise HTTPException(status_code=503, detail="Bearer token is not configured")

    token = auth_header.split(" ", 1)[1].strip()
    if token not in allowed_tokens:
        raise HTTPException(status_code=403, detail="Invalid token")

def check_allowlist(meta: Optional[Meta]) -> None:
    if ALLOWED_PLACE_IDS is None:
        return
    if not meta or meta.placeId is None:
        raise HTTPException(status_code=400, detail="meta.placeId required due to allowlist")
    if meta.placeId not in ALLOWED_PLACE_IDS:
        raise HTTPException(status_code=403, detail=f"placeId not allowed (got {meta.placeId}, allowed {ALLOWED_PLACE_IDS})")

def _auto_rank_error(error_code: str, message: str, request_id: str | None, status_code: int) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={
            "ok": False,
            "errorCode": error_code,
            "message": message,
            "requestId": request_id,
        },
    )

def _parse_bearer_token(auth_header: str | None) -> str | None:
    if not auth_header or not auth_header.lower().startswith("bearer "):
        return None
    return auth_header.split(" ", 1)[1].strip()

def _cache_auto_rank_result(request_id: str, response_content: Dict[str, Any]) -> None:
    _auto_rank_request_cache[request_id] = (time(), response_content)

def _prune_auto_rank_cache(now_ts: float) -> None:
    if not _auto_rank_request_cache:
        return
    expired_ids = [
        request_id
        for request_id, (saved_at, _) in _auto_rank_request_cache.items()
        if (now_ts - saved_at) > AUTO_RANK_IDEMPOTENCY_TTL_SECONDS
    ]
    for request_id in expired_ids:
        _auto_rank_request_cache.pop(request_id, None)

def build_embed_from_questions(q: Questions, extras: Optional[List[ExtraField]], opts: Opts) -> Dict[str, Any]:
    def push(fields: List[Dict[str,Any]], name: str, value: Any, inline: bool):
        if value is None:
            return
        s = str(value)
        if s.strip() == "":
            return
        fields.append({"name": name, "value": s, "inline": inline})

    fields: List[Dict[str,Any]] = []
    push(fields, "Day", q.day, True)
    reservation_timestamp = _read_reservation_timestamp_seconds(q)
    if reservation_timestamp is not None and reservation_timestamp > 0:
        has_eastern_label = False
        try:
            eastern_date_time = datetime.fromtimestamp(reservation_timestamp, ZoneInfo("America/New_York"))
            eastern_abbreviation = eastern_date_time.tzname() or "ET"
            push(fields, "Reservation Time (ET)", f"{_format_human_time(eastern_date_time)} {eastern_abbreviation}", False)
            has_eastern_label = True
        except Exception as exc:
            logger.warning("Failed to resolve Eastern timezone label; using local-only reservation time: %s", exc)

        push(fields, "Reservation Time (Local)", f"<t:{reservation_timestamp}:F> (<t:{reservation_timestamp}:t>)", False)
        if not has_eastern_label:
            push(fields, "Timezone Note", "Showing local viewer time only.", False)
    else:
        push(fields, "Exact Time (ET)", q.exactDate, True)
    push(fields, "Guest Count", q.guestCount, True)
    push(fields, "Occasion", q.occasion, True)
    push(fields, "Guest of Honor", q.guestOfHonor, True)
    push(fields, "Food / Activity", q.foodOrActivity, False)
    push(fields, "Geisha Request", q.geishaRequest, False)

    if extras:
        for f in extras:
            push(fields, f.name, f.value, f.inline)

    embed: Dict[str, Any] = {
        "title": opts.title or "New Event Request",
        "description": "A new reservation request was submitted.",
        "color": opts.color,
        "fields": fields,
        "footer": {"text": "Miya Bot"},
        "author": {"name": opts.author_name or "Miyagawacho"},
    }
    if opts.includeTimestamp is not False:
        # ISO-UTC
        embed["timestamp"] = datetime.now(timezone.utc).isoformat()

    return embed

def _has_valid_bridge_token(authorization_header: str | None, bridge_token_header: str | None, query_token: str | None) -> bool:
    if authorization_header and authorization_header.lower().startswith("bearer "):
        bearer_token = authorization_header.split(" ", 1)[1].strip()
        if bearer_token == BRIDGE_TOKEN:
            return True

    if bridge_token_header and bridge_token_header.strip() == BRIDGE_TOKEN:
        return True

    if query_token and query_token.strip() == BRIDGE_TOKEN:
        return True

    return False

def _truncate_debug_value(value: str, max_length: int = 220) -> str:
    if len(value) <= max_length:
        return value
    return value[:max_length]

def _parse_retry_after_seconds(response: httpx.Response, default_retry_after_seconds: float) -> float:
    try:
        json_body = response.json()
    except Exception:
        return default_retry_after_seconds

    retry_after_value = json_body.get("retry_after") if isinstance(json_body, dict) else None
    if isinstance(retry_after_value, (int, float)):
        return max(float(retry_after_value), 1.0)

    if isinstance(retry_after_value, str):
        try:
            return max(float(retry_after_value), 1.0)
        except ValueError:
            return default_retry_after_seconds

    return default_retry_after_seconds

async def _post_application_payload(payload: Dict[str, Any]) -> tuple[bool, str]:
    global _application_next_send_at
    global _application_next_url_index
    global _application_http_client

    if not APPLICATION_WEBHOOK_URLS:
        return False, "APPLICATION_WEBHOOK_URLS is not configured"

    if _application_http_client is None:
        _application_http_client = httpx.AsyncClient(timeout=APPLICATION_REQUEST_TIMEOUT_SECONDS)

    last_error = "unknown dispatch error"
    for _attempt_index in range(APPLICATION_MAX_RETRIES):
        delay_until_allowed = _application_next_send_at - time()
        if delay_until_allowed > 0:
            await asyncio.sleep(delay_until_allowed)

        webhook_url = APPLICATION_WEBHOOK_URLS[_application_next_url_index % len(APPLICATION_WEBHOOK_URLS)]
        _application_next_url_index = (_application_next_url_index + 1) % len(APPLICATION_WEBHOOK_URLS)

        try:
            response = await _application_http_client.post(
                webhook_url,
                headers={"Content-Type": "application/json"},
                json=payload,
            )
        except Exception as exc:
            last_error = f"request-error: {exc}"
            _application_next_send_at = time() + APPLICATION_MIN_INTERVAL_SECONDS
            continue

        if 200 <= response.status_code < 300:
            _application_next_send_at = time() + APPLICATION_MIN_INTERVAL_SECONDS
            return True, ""

        body_text = _truncate_debug_value(response.text or "")
        if response.status_code == 429:
            retry_after_seconds = _parse_retry_after_seconds(response, APPLICATION_DEFAULT_RETRY_AFTER_SECONDS)
            _application_next_send_at = time() + retry_after_seconds
            last_error = f"HTTP 429 retry_after={retry_after_seconds}s body={body_text}"
            continue

        if 500 <= response.status_code <= 599:
            _application_next_send_at = time() + max(APPLICATION_MIN_INTERVAL_SECONDS, 1.0)
            last_error = f"HTTP {response.status_code} body={body_text}"
            continue

        _application_next_send_at = time() + APPLICATION_MIN_INTERVAL_SECONDS
        return False, f"HTTP {response.status_code} body={body_text}"

    return False, last_error

async def _post_attendance_payload(payload: Dict[str, Any]) -> tuple[bool, str]:
    global _attendance_next_send_at
    global _attendance_next_url_index
    global _attendance_http_client

    if not ATTENDANCE_WEBHOOK_URLS:
        return False, "ATTENDANCE_WEBHOOK_URLS is not configured"

    if _attendance_http_client is None:
        _attendance_http_client = httpx.AsyncClient(timeout=ATTENDANCE_REQUEST_TIMEOUT_SECONDS)

    last_error = "unknown attendance dispatch error"
    for _attempt_index in range(ATTENDANCE_MAX_RETRIES):
        delay_until_allowed = _attendance_next_send_at - time()
        if delay_until_allowed > 0:
            await asyncio.sleep(delay_until_allowed)

        webhook_url = ATTENDANCE_WEBHOOK_URLS[_attendance_next_url_index % len(ATTENDANCE_WEBHOOK_URLS)]
        _attendance_next_url_index = (_attendance_next_url_index + 1) % len(ATTENDANCE_WEBHOOK_URLS)

        try:
            response = await _attendance_http_client.post(
                webhook_url,
                headers={"Content-Type": "application/json"},
                json=payload,
            )
        except Exception as exc:
            last_error = f"request-error: {exc}"
            _attendance_next_send_at = time() + ATTENDANCE_MIN_INTERVAL_SECONDS
            continue

        if 200 <= response.status_code < 300:
            _attendance_next_send_at = time() + ATTENDANCE_MIN_INTERVAL_SECONDS
            return True, ""

        body_text = _truncate_debug_value(response.text or "")
        if response.status_code == 429:
            retry_after_seconds = _parse_retry_after_seconds(response, ATTENDANCE_DEFAULT_RETRY_AFTER_SECONDS)
            _attendance_next_send_at = time() + retry_after_seconds
            last_error = f"HTTP 429 retry_after={retry_after_seconds}s body={body_text}"
            continue

        if 500 <= response.status_code <= 599:
            _attendance_next_send_at = time() + max(ATTENDANCE_MIN_INTERVAL_SECONDS, 1.0)
            last_error = f"HTTP {response.status_code} body={body_text}"
            continue

        _attendance_next_send_at = time() + ATTENDANCE_MIN_INTERVAL_SECONDS
        return False, f"HTTP {response.status_code} body={body_text}"

    return False, last_error

async def _application_dispatch_worker() -> None:
    global _application_last_error
    if _application_queue is None:
        return

    while True:
        next_job = await _application_queue.get()
        try:
            success, error_message = await _post_application_payload(next_job.payload)
            if success:
                logger.info("application relay sent requestId=%s", next_job.requestId)
                _application_last_error = ""
                if not next_job.resultFuture.done():
                    next_job.resultFuture.set_result((True, ""))
            else:
                _application_last_error = error_message
                logger.warning("application relay failed requestId=%s error=%s", next_job.requestId, error_message)
                if not next_job.resultFuture.done():
                    next_job.resultFuture.set_result((False, error_message))
        except asyncio.CancelledError:
            if not next_job.resultFuture.done():
                next_job.resultFuture.set_result((False, "relay worker cancelled"))
            raise
        except Exception as exc:
            _application_last_error = str(exc)
            logger.exception("application relay worker exception: %s", exc)
            if not next_job.resultFuture.done():
                next_job.resultFuture.set_result((False, str(exc)))
        finally:
            _application_queue.task_done()

async def _attendance_dispatch_worker() -> None:
    global _attendance_last_error
    if _attendance_queue is None:
        return

    while True:
        next_job = await _attendance_queue.get()
        try:
            success, error_message = await _post_attendance_payload(next_job.payload)
            if success:
                logger.info("attendance relay sent requestId=%s", next_job.requestId)
                _attendance_last_error = ""
                if not next_job.resultFuture.done():
                    next_job.resultFuture.set_result((True, ""))
            else:
                _attendance_last_error = error_message
                logger.warning("attendance relay failed requestId=%s error=%s", next_job.requestId, error_message)
                if not next_job.resultFuture.done():
                    next_job.resultFuture.set_result((False, error_message))
        except asyncio.CancelledError:
            if not next_job.resultFuture.done():
                next_job.resultFuture.set_result((False, "attendance relay worker cancelled"))
            raise
        except Exception as exc:
            _attendance_last_error = str(exc)
            logger.exception("attendance relay worker exception: %s", exc)
            if not next_job.resultFuture.done():
                next_job.resultFuture.set_result((False, str(exc)))
        finally:
            _attendance_queue.task_done()

@app.on_event("startup")
async def startup_application_relay_worker() -> None:
    global _application_queue
    global _application_worker_task
    global _application_http_client

    if not APPLICATION_WEBHOOK_URLS:
        logger.warning("APPLICATION_WEBHOOK_URLS missing; /application/webhook will be unavailable")
        return

    _application_queue = asyncio.Queue(maxsize=APPLICATION_QUEUE_SIZE)
    _application_http_client = httpx.AsyncClient(timeout=APPLICATION_REQUEST_TIMEOUT_SECONDS)
    _application_worker_task = asyncio.create_task(_application_dispatch_worker())
    logger.info("application relay worker started (urls=%s queue=%s)", len(APPLICATION_WEBHOOK_URLS), APPLICATION_QUEUE_SIZE)

@app.on_event("startup")
async def startup_attendance_relay_worker() -> None:
    global _attendance_queue
    global _attendance_worker_task
    global _attendance_http_client

    if not ATTENDANCE_WEBHOOK_URLS:
        logger.warning("ATTENDANCE_WEBHOOK_URLS missing; /attendance/webhook will be unavailable")
        return

    _attendance_queue = asyncio.Queue(maxsize=ATTENDANCE_QUEUE_SIZE)
    _attendance_http_client = httpx.AsyncClient(timeout=ATTENDANCE_REQUEST_TIMEOUT_SECONDS)
    _attendance_worker_task = asyncio.create_task(_attendance_dispatch_worker())
    logger.info("attendance relay worker started (urls=%s queue=%s)", len(ATTENDANCE_WEBHOOK_URLS), ATTENDANCE_QUEUE_SIZE)

@app.on_event("shutdown")
async def shutdown_application_relay_worker() -> None:
    global _application_worker_task
    global _application_http_client

    if _application_worker_task is not None:
        _application_worker_task.cancel()
        try:
            await _application_worker_task
        except asyncio.CancelledError:
            pass
        _application_worker_task = None

    if _application_http_client is not None:
        await _application_http_client.aclose()
        _application_http_client = None

@app.on_event("shutdown")
async def shutdown_attendance_relay_worker() -> None:
    global _attendance_worker_task
    global _attendance_http_client

    if _attendance_worker_task is not None:
        _attendance_worker_task.cancel()
        try:
            await _attendance_worker_task
        except asyncio.CancelledError:
            pass
        _attendance_worker_task = None

    if _attendance_http_client is not None:
        await _attendance_http_client.aclose()
        _attendance_http_client = None

# ---------- Routes ----------
@app.get("/health")
async def health():
    return {"ok": True, "status": "healthy"}

@app.get("/application/health")
async def application_health():
    queue_depth = _application_queue.qsize() if _application_queue is not None else 0
    next_send_in_seconds = max(0.0, _application_next_send_at - time())
    return {
        "ok": True,
        "configured": bool(APPLICATION_WEBHOOK_URLS),
        "queueDepth": queue_depth,
        "nextSendInSeconds": round(next_send_in_seconds, 2),
        "lastError": _application_last_error or None,
    }

@app.get("/attendance/health")
async def attendance_health():
    queue_depth = _attendance_queue.qsize() if _attendance_queue is not None else 0
    next_send_in_seconds = max(0.0, _attendance_next_send_at - time())
    return {
        "ok": True,
        "configured": bool(ATTENDANCE_WEBHOOK_URLS),
        "queueDepth": queue_depth,
        "nextSendInSeconds": round(next_send_in_seconds, 2),
        "lastError": _attendance_last_error or None,
    }

@app.post("/application/webhook")
async def application_webhook_proxy(
    payload: Dict[str, Any],
    Authorization: str = Header(default=None),
    X_Bridge_Token: str = Header(default=None),
    token: str | None = None,
):
    if not _has_valid_bridge_token(Authorization, X_Bridge_Token, token):
        raise HTTPException(status_code=401, detail="Missing or invalid bridge token")

    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="payload must be a JSON object")

    if _application_queue is None:
        raise HTTPException(status_code=503, detail="Application relay is not configured")

    if _application_queue.full():
        raise HTTPException(status_code=429, detail="Application relay queue is full; retry shortly")

    request_id = str(uuid4())
    loop = asyncio.get_running_loop()
    result_future: asyncio.Future[tuple[bool, str]] = loop.create_future()
    next_job = ApplicationDispatchJob(
        requestId=request_id,
        payload=payload,
        receivedAtUnix=int(time()),
        resultFuture=result_future,
    )
    await _application_queue.put(next_job)

    try:
        sent_successfully, error_message = await asyncio.wait_for(result_future, timeout=25)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Relay timeout waiting for Discord delivery")

    if not sent_successfully:
        if "HTTP 429" in error_message:
            raise HTTPException(status_code=429, detail=error_message)
        raise HTTPException(status_code=502, detail=error_message)

    return {
        "ok": True,
        "accepted": True,
        "requestId": request_id,
        "queueDepth": _application_queue.qsize(),
    }

@app.post("/attendance/webhook")
async def attendance_webhook_proxy(
    payload: Dict[str, Any],
    Authorization: str = Header(default=None),
    X_Bridge_Token: str = Header(default=None),
    token: str | None = None,
):
    if not _has_valid_bridge_token(Authorization, X_Bridge_Token, token):
        raise HTTPException(status_code=401, detail="Missing or invalid bridge token")

    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="payload must be a JSON object")

    if _attendance_queue is None:
        raise HTTPException(status_code=503, detail="Attendance relay is not configured")

    if _attendance_queue.full():
        raise HTTPException(status_code=429, detail="Attendance relay queue is full; retry shortly")

    request_id = str(uuid4())
    loop = asyncio.get_running_loop()
    result_future: asyncio.Future[tuple[bool, str]] = loop.create_future()
    next_job = AttendanceDispatchJob(
        requestId=request_id,
        payload=payload,
        receivedAtUnix=int(time()),
        resultFuture=result_future,
    )
    await _attendance_queue.put(next_job)

    try:
        sent_successfully, error_message = await asyncio.wait_for(result_future, timeout=25)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Relay timeout waiting for Discord delivery")

    if not sent_successfully:
        if "HTTP 429" in error_message:
            raise HTTPException(status_code=429, detail=error_message)
        raise HTTPException(status_code=502, detail=error_message)

    return {
        "ok": True,
        "accepted": True,
        "requestId": request_id,
        "queueDepth": _attendance_queue.qsize(),
    }

@app.post("/group/rank")
async def group_rank(payload: RankRequest, Authorization: str = Header(default=None)):
    """Rank a user in group with optional live current-rank guard."""
    require_bearer(Authorization, valid_tokens=[BRIDGE_TOKEN, AUTO_RANK_TOKEN])
    ranker = get_group_ranker()
    if not ranker:
        raise HTTPException(status_code=503, detail="Group ranker not configured")

    try:
        current_rank = await ranker.get_user_current_rank(payload.userId)
        if payload.onlyIfCurrentRankEquals is not None:
            if current_rank is None:
                raise HTTPException(status_code=404, detail="User is not a member of the configured group")

            if current_rank != payload.onlyIfCurrentRankEquals:
                return {
                    "ok": True,
                    "action": "skipped_gate",
                    "message": (
                        f"Skipped rank change because current rank {current_rank} does not match "
                        f"required rank {payload.onlyIfCurrentRankEquals}"
                    ),
                    "currentRank": current_rank,
                    "requiredRank": payload.onlyIfCurrentRankEquals,
                }

        if payload.onlyIfCurrentRankAtMost is not None:
            if current_rank is None:
                raise HTTPException(status_code=404, detail="User is not a member of the configured group")

            if current_rank > payload.onlyIfCurrentRankAtMost:
                return {
                    "ok": True,
                    "action": "skipped_gate",
                    "message": (
                        f"Skipped rank change because current rank {current_rank} exceeds "
                        f"max allowed rank {payload.onlyIfCurrentRankAtMost}"
                    ),
                    "currentRank": current_rank,
                    "maxAllowedRank": payload.onlyIfCurrentRankAtMost,
                }

        if payload.roleId is not None:
            result = await ranker.rank_user_to_role_id(payload.userId, payload.roleId)
        else:
            assert payload.roleName is not None
            result = await ranker.rank_user_to_role_name(payload.userId, payload.roleName.strip())

        new_rank = await ranker.get_user_current_rank(payload.userId)
    except RoleNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except RobloxGroupRankerError as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    except Exception as exc:
        logger.exception("Unerwarteter Fehler beim Ranking")
        raise HTTPException(status_code=500, detail="internal error") from exc

    return {
        "ok": True,
        "action": "ranked",
        "previousRank": current_rank,
        "newRank": new_rank,
        "result": result,
    }

@app.post("/from-roblox")
async def from_roblox(payload: BridgePayload, Authorization: str = Header(default=None)):
    require_bearer(Authorization)
    check_allowlist(payload.meta)

    channel_str = payload.channel_id or DEFAULT_CHANNEL_ID
    if not channel_str:
        raise HTTPException(status_code=400, detail="channel_id required (or set DEFAULT_CHANNEL_ID)")
    try:
        channel_id = int(channel_str)
    except ValueError:
        raise HTTPException(status_code=400, detail="channel_id must be numeric string")

    opts = payload.opts or Opts()
    
    # Extract player name from meta if available, use as author name
    player_name = extract_player_name(payload.meta)
    if player_name and (not opts.author_name or opts.author_name == "upsibey • sunflower"):
        # Only override if it's the default value or not set
        opts.author_name = player_name
    
    embed_dict = build_embed_from_questions(payload.questions, payload.extras, opts)
    options = payload.options or (SELECT_OPTIONS if SELECT_OPTIONS else ["Error","Report To","Dev"])
    # Always offer the Hotel locations in the approval dropdown (new list; don't mutate SELECT_OPTIONS)
    options = list(options) + [loc for loc in ("Hotel", "Hotel Restaurant") if loc not in options]

    # ---- DataStore: pending persistieren (tolerant, kein Hard-Failure) ----
    unique_id = ensure_unique_id(payload.meta)
    owner_id = extract_owner_id(payload.meta)
    # meta fürs Bot-Event anreichern
    meta_out: Dict[str, Any] = payload.meta.model_dump(exclude_none=True) if payload.meta else {}
    meta_out.setdefault("uniqueId", unique_id)
    if owner_id is not None:
        meta_out.setdefault("ownerId", owner_id)

    ds = get_ds()
    if ds and owner_id is not None:
        try:
            questions_dict = make_questions_dict(payload.questions)
            # timestamp & uniqueId in questions rein
            reservation_timestamp_seconds = _read_reservation_timestamp_seconds(payload.questions)
            questions_dict["timestamp"] = reservation_timestamp_seconds if reservation_timestamp_seconds is not None else int(time())
            questions_dict["uniqueId"] = unique_id

            # pending anlegen + Owner-Index
            await ds.put_reservation_pending(
                unique_id=unique_id,
                owner_id=owner_id,
                questions=questions_dict,
                extra=None,  # falls du Zusatzfelder auf Top-Level brauchst, hier reingeben
            )
            logger.info("DataStore: pending %s für owner %s geschrieben", unique_id, owner_id)
        except Exception as e:
            logger.exception("DataStore persist failed (non-fatal): %s", e)
    else:
        if ds is None:
            logger.info("DataStore ausgeschaltet/nicht konfiguriert – überspringe persist.")
        else:
            logger.info("ownerId fehlt – kann Owner-Index nicht schreiben; überspringe persist.")

    # ---- Discord dispatch ----
    job_id = str(uuid4())

    if is_attached():
        try:
            # META mitgeben → Bot schickt sie später bei accept/decline/cancel zurück
            schedule_send_embed_with_options(
                channel_id,
                embed_dict,
                options,
                meta_out
            )
        except Exception as e:
            logger.exception("Dispatch failed via attached Discord bot")
            raise HTTPException(status_code=500, detail=f"dispatch error: {e!s}")
    elif APPLICATION_WEBHOOK_URLS:
        webhook_payload: Dict[str, Any] = {
            "embeds": [embed_dict],
        }

        if opts.username:
            webhook_payload["username"] = opts.username

        if opts.avatar_url:
            webhook_payload["avatar_url"] = opts.avatar_url

        relay_success, relay_error = await _post_application_payload(webhook_payload)
        if not relay_success:
            logger.warning("Dispatch failed via webhook relay: %s", relay_error)
            raise HTTPException(status_code=502, detail=f"relay dispatch error: {relay_error}")
    else:
        raise HTTPException(
            status_code=503,
            detail="Discord bot is not attached and APPLICATION_WEBHOOK_URLS is not configured",
        )

    logger.info("Job %s dispatched → channel=%s uniqueId=%s", job_id, channel_str, unique_id)
    return {"ok": True, "job_id": job_id, "dispatched": True, "uniqueId": unique_id}

@app.post("/vip/auto-rank")
async def vip_auto_rank(payload: Dict[str, Any], Authorization: str = Header(default=None)):
    request_id_hint = payload.get("requestId") if isinstance(payload, dict) else None
    request_id_hint = str(request_id_hint) if request_id_hint is not None else None

    if not AUTO_RANK_TOKEN:
        return _auto_rank_error(
            "provider_error",
            "Auto-rank endpoint is not configured (missing AUTO_RANK_BEARER_TOKEN)",
            request_id_hint,
            503,
        )

    token = _parse_bearer_token(Authorization)
    if not token or token != AUTO_RANK_TOKEN:
        return _auto_rank_error("unauthorized", "Missing or invalid bearer token", request_id_hint, 401)

    try:
        req = VipAutoRankRequest.model_validate(payload)
    except ValidationError as exc:
        first_error = exc.errors()[0] if exc.errors() else {"msg": "invalid payload"}
        return _auto_rank_error("invalid_payload", str(first_error.get("msg", "invalid payload")), request_id_hint, 400)

    now_ts = time()
    async with _auto_rank_lock:
        _prune_auto_rank_cache(now_ts)
        cached = _auto_rank_request_cache.get(req.requestId)
        if cached:
            _, cached_response = cached
            logger.info(
                "vip_auto_rank cached requestId=%s userId=%s targetRank=%s action=%s status=ok",
                req.requestId,
                req.userId,
                req.targetRank,
                cached_response.get("action"),
            )
            return cached_response

        if AUTO_RANK_RATE_LIMIT_SECONDS > 0:
            last_seen = _auto_rank_user_last_seen.get(req.userId)
            if last_seen is not None and (now_ts - last_seen) < AUTO_RANK_RATE_LIMIT_SECONDS:
                logger.warning(
                    "vip_auto_rank rate_limited requestId=%s userId=%s targetRank=%s status=rate_limited",
                    req.requestId,
                    req.userId,
                    req.targetRank,
                )
                return _auto_rank_error(
                    "rate_limited",
                    f"Too many requests for user {req.userId}",
                    req.requestId,
                    429,
                )

        _auto_rank_user_last_seen[req.userId] = now_ts

    ranker = get_group_ranker()
    if not ranker:
        return _auto_rank_error("provider_error", "Group ranker not configured", req.requestId, 503)

    try:
        current_rank = await ranker.get_user_current_rank(req.userId)
        if current_rank is None:
            logger.error(
                "vip_auto_rank unable_to_resolve_rank requestId=%s userId=%s groupId=%s",
                req.requestId,
                req.userId,
                req.groupId,
            )
            return _auto_rank_error(
                "provider_error",
                "Unable to resolve current group rank for user",
                req.requestId,
                502,
            )

        if current_rank >= AUTO_RANK_PROTECTED_RANK_MIN:
            response_payload = {
                "ok": True,
                "action": "no_op",
                "previousRank": current_rank,
                "newRank": current_rank,
                "requestId": req.requestId,
            }
        elif current_rank >= req.targetRank:
            response_payload = {
                "ok": True,
                "action": "no_op",
                "previousRank": current_rank,
                "newRank": current_rank,
                "requestId": req.requestId,
            }
        else:
            role_id = await ranker.get_role_id_by_rank(req.targetRank)
            await ranker.rank_user_to_role_id(req.userId, role_id)
            response_payload = {
                "ok": True,
                "action": "promoted",
                "previousRank": current_rank,
                "newRank": req.targetRank,
                "requestId": req.requestId,
            }

    except RoleNotFoundError as exc:
        return _auto_rank_error("provider_error", str(exc), req.requestId, 502)
    except RobloxGroupRankerError as exc:
        return _auto_rank_error("provider_error", str(exc), req.requestId, 502)
    except Exception as exc:
        logger.exception("vip_auto_rank unexpected error")
        return _auto_rank_error("provider_error", f"Unexpected error: {exc}", req.requestId, 500)

    async with _auto_rank_lock:
        _cache_auto_rank_result(req.requestId, response_payload)

    logger.info(
        "vip_auto_rank requestId=%s userId=%s targetRank=%s previousRank=%s action=%s status=ok",
        req.requestId,
        req.userId,
        req.targetRank,
        response_payload.get("previousRank"),
        response_payload.get("action"),
    )
    return response_payload
