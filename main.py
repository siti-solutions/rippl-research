from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
import asyncio
import datetime
import html
import json
import os
import re
import tempfile
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import httpx

# Load .env before importing chrome_extractor: it reads CHROME_* config at
# import time, so the env must be populated first or those values are ignored.
ENV_PATH = Path(__file__).with_name(".env")
if ENV_PATH.exists():
    for line in ENV_PATH.read_text().splitlines():
        if not line.strip() or line.strip().startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())

from chrome_extractor import fetch_ig_profile_chrome, fetch_linkedin_profile_chrome, get_existing_chrome_connection, quick_check_instagram_profile_chrome, release_chrome_port

OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY", "")
OPENAI_MODEL = os.environ.get("OPENAI_MODEL", "gpt-4.1-mini")
RIPPL_API_KEY = os.environ.get("RIPPL_API_KEY", "")
INSTAGRAM_CONCURRENCY = int(os.environ.get("INSTAGRAM_CONCURRENCY", "12"))
_instagram_semaphore = asyncio.Semaphore(INSTAGRAM_CONCURRENCY)
INSTAGRAM_CACHE_TTL_SECONDS = int(os.environ.get("INSTAGRAM_CACHE_TTL_SECONDS", "60"))
FAILED_SCAN_HISTORY_LIMIT = int(os.environ.get("FAILED_SCAN_HISTORY_LIMIT", "50"))
FAILED_SCAN_NOTIFY_COOLDOWN_SECONDS = int(os.environ.get("FAILED_SCAN_NOTIFY_COOLDOWN_SECONDS", "600"))
FAILED_SCAN_TELEGRAM_TARGET = os.environ.get("FAILED_SCAN_TELEGRAM_TARGET", "1135713423")
OPENCLAW_CLI = os.environ.get("OPENCLAW_CLI", "/usr/bin/openclaw")
FAILED_SCAN_LOG_PATH = Path(os.environ.get("FAILED_SCAN_LOG_PATH", "/var/lib/rippl-research/failed-scans.jsonl"))

CONCURRENCY_TRACE_LOG = Path(__file__).with_name("concurrency-trace.log")
_active_request_ids: set[str] = set()
_failed_scan_history = deque(maxlen=FAILED_SCAN_HISTORY_LIMIT)
_failed_scan_last_notified: dict[str, float] = {}
_instagram_cache: dict[tuple[str, Optional[int]], tuple[float, dict]] = {}
_instagram_inflight: dict[tuple[str, Optional[int]], asyncio.Task] = {}
_instagram_cache_lock = asyncio.Lock()


def _trace_concurrency(message: str) -> None:
    line = f"[Concurrency Trace] {message}"
    print(line)
    try:
        with CONCURRENCY_TRACE_LOG.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def _is_blank_or_unavailable(value: Any) -> bool:
    if value is None:
        return True
    text = str(value).strip().lower()
    return text in {"", "unavailable", "none", "null"}


def _is_failed_scan(profile: dict) -> bool:
    if not isinstance(profile, dict):
        return False
    if profile.get("data_source") != "unavailable":
        return False
    numeric_fields_empty = all((profile.get(field) in {None, 0, ""}) for field in ("followers", "following", "posts_count"))
    text_fields_empty = all(_is_blank_or_unavailable(profile.get(field)) for field in ("name", "bio", "pic_url", "website", "external_url"))
    collection_fields_empty = all(not profile.get(field) for field in ("bio_links", "recent_captions", "timeline_posts", "reels_posts", "tagged_posts"))
    return numeric_fields_empty and text_fields_empty and collection_fields_empty


async def _send_failed_scan_notification(username: str, platform: str, reason: str) -> None:
    message = f"Rippl scan failed: @{username} on {platform} returned fully unavailable data. Reason: {reason or 'unavailable'}"
    try:
        proc = await asyncio.create_subprocess_exec(
            OPENCLAW_CLI,
            "message",
            "send",
            "--channel",
            "telegram",
            "--target",
            FAILED_SCAN_TELEGRAM_TARGET,
            "--message",
            message,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.communicate()
    except Exception as exc:
        _trace_concurrency(f"failed_scan_notify username={username} error={exc}")


def _recent_failed_scans(limit: int = 20) -> list[dict]:
    output = list(_failed_scan_history)[:limit]
    if len(output) >= limit or not FAILED_SCAN_LOG_PATH.exists():
        return output
    seen = {f"{item.get('timestamp')}:{item.get('platform')}:{item.get('username')}" for item in output}
    try:
        lines = FAILED_SCAN_LOG_PATH.read_text(encoding="utf-8").splitlines()[-FAILED_SCAN_HISTORY_LIMIT:]
    except Exception:
        return output
    for line in reversed(lines):
        try:
            item = json.loads(line)
        except Exception:
            continue
        key = f"{item.get('timestamp')}:{item.get('platform')}:{item.get('username')}"
        if key in seen:
            continue
        output.append(item)
        seen.add(key)
        if len(output) >= limit:
            break
    return output


def _record_failed_scan(platform: str, username: str, profile: dict) -> None:
    now = time.time()
    diagnostic = ""
    platform_data = profile.get("platform_data")
    if isinstance(platform_data, dict):
        diagnostic = str(platform_data.get("diagnostic") or platform_data.get("http_status") or "")
    event = {
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform,
        "username": username,
        "data_source": profile.get("data_source", "unavailable"),
        "reason": diagnostic or "fully_unavailable",
    }
    _failed_scan_history.appendleft(event)
    try:
        FAILED_SCAN_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with FAILED_SCAN_LOG_PATH.open("a", encoding="utf-8") as f:
            f.write(json.dumps(event, separators=(",", ":")) + "\n")
    except Exception as exc:
        _trace_concurrency(f"failed_scan_log username={username} error={exc}")
    last_notified = _failed_scan_last_notified.get(f"{platform}:{username}", 0)
    if now - last_notified >= FAILED_SCAN_NOTIFY_COOLDOWN_SECONDS:
        _failed_scan_last_notified[f"{platform}:{username}"] = now


app = FastAPI(title="Rippl Research API", version="2.1.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def fact(value: Any, source_type: str = "observed", confidence_score: float = 1.0, confidence_reason: str = "Directly observed") -> dict:
    return {
        "value": value,
        "source_type": source_type,
        "confidence_score": confidence_score,
        "confidence_reason": confidence_reason,
    }


def lean_value(field: dict) -> Any:
    if not isinstance(field, dict):
        return field
    return field.get("value")


def item(name: str = "", url: str = "", source_type: str = "observed", confidence_score: float = 1.0, evidence: str = "") -> dict:
    return {
        "name": name,
        "url": url,
        "source_type": source_type,
        "confidence_score": confidence_score,
        "evidence": evidence,
    }


def _parse_metric_text(text: str) -> int:
    if not text:
        return 0
    match = re.search(r'([\d.,]+)\s*([KMB]?)', text.strip(), re.IGNORECASE)
    if not match:
        return 0
    raw_number = match.group(1).replace(',', '')
    suffix = match.group(2).upper()
    try:
        value = float(raw_number)
    except ValueError:
        return 0
    multiplier = {'': 1, 'K': 1_000, 'M': 1_000_000, 'B': 1_000_000_000}.get(suffix, 1)
    return int(value * multiplier)


def classify_link(url: str) -> str:
    domain = urlparse(url).netloc.lower()
    if "linktr.ee" in domain or "beacons.ai" in domain or "bio.link" in domain or "solo.to" in domain:
        return "Linktree"
    if "wa.me" in domain or "whatsapp" in domain:
        return "WhatsApp"
    if url.startswith("mailto:"):
        return "email"
    if any(x in domain for x in ["shop", "store", "amazon", "flipkart", "etsy"]):
        return "storefront"
    if any(x in domain for x in ["cal.com", "calendly", "topmate", "book"]):
        return "booking"
    if any(x in domain for x in ["substack", "beehiiv", "newsletter"]):
        return "newsletter"
    if any(x in domain for x in ["notion", "github", "behance", "dribbble"]):
        return "portfolio"
    return "website"


def sanitize_instagram_username(value: str) -> str:
    raw = (value or "").strip()
    if not raw:
        return ""

    if raw.startswith("http://") or raw.startswith("https://"):
        parsed = urlparse(raw)
        raw = parsed.path.strip("/").split("/")[0]

    raw = raw.lstrip("@").strip()
    raw = raw.split("?")[0].split("#")[0].strip()

    if "profile picture" in raw.lower():
        raw = raw.split("profile picture", 1)[0].strip()

    match = re.search(r'([A-Za-z0-9._]{1,30})', raw)
    return match.group(1) if match else ""


def normalize_instagram_url(username: str) -> str:
    normalized = sanitize_instagram_username(username)
    return f"https://www.instagram.com/{normalized}/" if normalized else "https://www.instagram.com/"


def parse_profile_input(platform: str, handle_or_url: str) -> tuple[str, str, str]:
    platform = platform.lower().strip()
    raw = handle_or_url.strip()

    if raw.startswith("http://") or raw.startswith("https://"):
        parsed = urlparse(raw)
        domain = parsed.netloc.lower().replace("www.", "")
        path = parsed.path.strip("/")

        if "instagram.com" in domain:
            username = sanitize_instagram_username(raw)
            if not username:
                raise HTTPException(400, "Pass a valid Instagram handle or profile URL")
            return "instagram", username, raw
        if "youtube.com" in domain:
            if path.startswith("@"):
                return "youtube", path[1:].split("/")[0], raw
            return "youtube", path.split("/")[-1], raw
        if "linkedin.com" in domain:
            if "/in/" in parsed.path:
                return "linkedin", parsed.path.split("/in/")[-1].strip("/").split("/")[0], raw
            return "linkedin", path.split("/")[-1], raw
        raise HTTPException(400, f"Unsupported URL: {raw}")

    if platform == "instagram":
        username = sanitize_instagram_username(raw)
        if not username:
            raise HTTPException(400, "Pass a valid Instagram username")
        return platform, username, raw

    return platform, raw.lstrip("@"), raw


def _instagram_result_is_usable(profile: Optional[dict]) -> bool:
    if not isinstance(profile, dict):
        return False
    if profile.get("data_source") == "unavailable":
        return False
    if (profile.get("name") or "").strip() and (profile.get("name") or "").strip().lower() != "unavailable":
        return True
    if (profile.get("bio") or "").strip():
        return True
    if profile.get("followers") or profile.get("following") or profile.get("posts_count"):
        return True
    if (profile.get("pic_url") or "").strip():
        return True
    return False


async def _fetch_instagram_public_uncached(username: str, forced_chrome_port: Optional[int] = None) -> dict:
    request_id = uuid.uuid4().hex[:8]
    started_at = time.monotonic()
    _trace_concurrency(f"request_id={request_id} username={username} stage=entered active_before={len(_active_request_ids)}")
    async with _instagram_semaphore:
        _active_request_ids.add(request_id)
        _trace_concurrency(f"request_id={request_id} username={username} stage=semaphore_acquired active_now={len(_active_request_ids)}")
        try:
            chrome_data = None
            try:
                chrome_data = await asyncio.wait_for(fetch_ig_profile_chrome(username, forced_port=forced_chrome_port), timeout=18)
            except asyncio.TimeoutError:
                _trace_concurrency(f"request_id={request_id} username={username} stage=chrome_timeout elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
                chrome_data = None
            except Exception as e:
                _trace_concurrency(f"request_id={request_id} username={username} stage=chrome_exception error={str(e)} elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
                chrome_data = None

            diagnostic = ((chrome_data.get("platform_data") or {}).get("diagnostic") or "") if isinstance(chrome_data, dict) and isinstance(chrome_data.get("platform_data"), dict) else ""
            should_retry_browser = forced_chrome_port is None and not _instagram_result_is_usable(chrome_data) and diagnostic not in {"page_not_available"}
            if should_retry_browser:
                try:
                    await asyncio.sleep(0.75)
                    retry_data = await asyncio.wait_for(fetch_ig_profile_chrome(username, forced_port=None), timeout=18)
                    if _instagram_result_is_usable(retry_data):
                        chrome_data = retry_data
                    elif isinstance(retry_data, dict) and not chrome_data:
                        chrome_data = retry_data
                except Exception:
                    pass

            if chrome_data:
                if chrome_data.get("data_source") not in {"unavailable", "chrome_network", "chrome_dom"}:
                    chrome_data["data_source"] = "chrome"
                if _instagram_result_is_usable(chrome_data):
                    _trace_concurrency(f"request_id={request_id} username={username} stage=return_browser_success data_source={chrome_data.get('data_source')} elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
                    return chrome_data
                diagnostic = ((chrome_data.get("platform_data") or {}).get("diagnostic") or "") if isinstance(chrome_data.get("platform_data"), dict) else ""
                if diagnostic in {"page_not_available"}:
                    _trace_concurrency(f"request_id={request_id} username={username} stage=return_page_not_available elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
                    return chrome_data

            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
                "Accept": "application/json,text/plain,*/*",
                "Referer": "https://www.instagram.com/",
            }
            api_url = f"https://www.instagram.com/api/v1/users/web_profile_info/?username={username}"
            async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=20.0) as client:
                resp = await client.get(api_url)
                if resp.status_code == 200:
                    data = resp.json()
                    user = data.get("data", {}).get("user")
                    if user:
                        _trace_concurrency(f"request_id={request_id} username={username} stage=return_instagram_api_success elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
                        return {
                            "username": user.get("username", username),
                            "name": user.get("full_name", ""),
                            "bio": user.get("biography", ""),
                            "followers": user.get("edge_followed_by", {}).get("count", 0),
                            "following": user.get("edge_follow", {}).get("count", 0),
                            "posts_count": user.get("edge_owner_to_timeline_media", {}).get("count", 0),
                            "pic_url": user.get("profile_pic_url_hd", ""),
                            "is_private": user.get("is_private", False),
                            "website": user.get("external_url"),
                            "external_url": user.get("external_url"),
                            "bio_links": ([{"title": "Website", "url": user.get("external_url")}] if user.get("external_url") else []),
                            "music_tags": [],
                            "recent_captions": [],
                            "hashtags": [],
                            "tagged_accounts": [],
                            "location_mentions": [],
                            "timeline_posts": [],
                            "reels_posts": [],
                            "tagged_posts": [],
                            "tab_totals": {},
                            "platform_data": {},
                            "data_source": "instagram_api",
                        }

                _trace_concurrency(f"request_id={request_id} username={username} stage=return_unavailable elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
                return {
                    "username": username,
                    "name": "",
                    "bio": "",
                    "followers": 0,
                    "following": 0,
                    "posts_count": 0,
                    "pic_url": "",
                    "is_private": False,
                    "website": None,
                    "external_url": None,
                    "bio_links": [],
                    "music_tags": [],
                    "recent_captions": [],
                    "hashtags": [],
                    "tagged_accounts": [],
                    "location_mentions": [],
                    "timeline_posts": [],
                    "reels_posts": [],
                    "tagged_posts": [],
                    "tab_totals": {},
                    "platform_data": {"http_status": resp.status_code},
                    "data_source": "unavailable",
                }
        finally:
            _active_request_ids.discard(request_id)
            _trace_concurrency(f"request_id={request_id} username={username} stage=finished active_now={len(_active_request_ids)} elapsed_ms={int((time.monotonic() - started_at) * 1000)}")


async def fetch_instagram_public(username: str, forced_chrome_port: Optional[int] = None) -> dict:
    username = sanitize_instagram_username(username)
    if not username:
        return {
            "username": "",
            "name": "",
            "bio": "",
            "followers": 0,
            "following": 0,
            "posts_count": 0,
            "pic_url": "",
            "is_private": False,
            "website": None,
            "external_url": None,
            "bio_links": [],
            "music_tags": [],
            "recent_captions": [],
            "hashtags": [],
            "tagged_accounts": [],
            "location_mentions": [],
            "timeline_posts": [],
            "reels_posts": [],
            "tagged_posts": [],
            "tab_totals": {},
            "platform_data": {"diagnostic": "invalid_username"},
            "data_source": "unavailable",
        }
    cache_key = (username.lower().strip(), forced_chrome_port)
    now = time.monotonic()

    async with _instagram_cache_lock:
        cached = _instagram_cache.get(cache_key)
        if cached and now - cached[0] <= INSTAGRAM_CACHE_TTL_SECONDS:
            _trace_concurrency(f"username={username} stage=cache_hit forced_port={forced_chrome_port}")
            return cached[1]

        inflight = _instagram_inflight.get(cache_key)
        if inflight is None:
            inflight = asyncio.create_task(_fetch_instagram_public_uncached(username, forced_chrome_port=forced_chrome_port))
            _instagram_inflight[cache_key] = inflight
            owner = True
            _trace_concurrency(f"username={username} stage=inflight_create forced_port={forced_chrome_port}")
        else:
            owner = False
            _trace_concurrency(f"username={username} stage=inflight_join forced_port={forced_chrome_port}")

    try:
        result = await inflight
    finally:
        if owner:
            async with _instagram_cache_lock:
                _instagram_inflight.pop(cache_key, None)

    async with _instagram_cache_lock:
        _instagram_cache[cache_key] = (time.monotonic(), result)

    return result


def _extract_json_after(marker: str, html: str):
    idx = html.find(marker)
    if idx == -1:
        return None
    start = html.find('{', idx)
    if start == -1:
        return None
    depth = 0
    in_str = False
    escape = False
    for i in range(start, len(html)):
        ch = html[i]
        if in_str:
            if escape:
                escape = False
            elif ch == '\\':
                escape = True
            elif ch == '"':
                in_str = False
        else:
            if ch == '"':
                in_str = True
            elif ch == '{':
                depth += 1
            elif ch == '}':
                depth -= 1
                if depth == 0:
                    try:
                        return json.loads(html[start:i+1])
                    except Exception:
                        return None
    return None


def _walk(obj, visit):
    if isinstance(obj, dict):
        visit(obj)
        for v in obj.values():
            _walk(v, visit)
    elif isinstance(obj, list):
        for item in obj:
            _walk(item, visit)


async def fetch_youtube_public(username: str) -> dict:
    base = f"https://www.youtube.com/@{username}"
    candidates = [
        base,
        f"{base}/about",
        f"{base}/videos",
        f"{base}/shorts",
        f"{base}/playlists",
    ]
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    }

    pages = []
    async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=25.0) as client:
        for url in candidates:
            try:
                resp = await client.get(url)
                if resp.status_code == 200 and "youtube" in str(resp.url):
                    pages.append((str(resp.url), resp.text))
            except Exception:
                continue

    if not pages:
        return {
            "username": username, "name": username, "bio": "", "followers": None, "following": None,
            "posts_count": 0, "pic_url": "", "is_private": False, "website": None, "external_url": None,
            "bio_links": [], "music_tags": [], "recent_captions": [], "hashtags": [], "tagged_accounts": [],
            "location_mentions": [], "timeline_posts": [], "reels_posts": [], "tagged_posts": [], "tab_totals": {},
            "platform_data": {}, "data_source": "unavailable",
        }

    yt_payloads = []
    for page_url, page_html in pages:
        yt_data = _extract_json_after("var ytInitialData =", page_html) or _extract_json_after("window[\"ytInitialData\"] =", page_html) or {}
        yt_payloads.append((page_url, yt_data))

    def find_first_key(obj, target_key):
        found = None
        def visit(node):
            nonlocal found
            if found is not None:
                return
            if isinstance(node, dict):
                if target_key in node:
                    found = node[target_key]
                    return
                for v in node.values():
                    visit(v)
            elif isinstance(node, list):
                for item in node:
                    visit(item)
        visit(obj)
        return found

    channel = {
        "username": username,
        "name": username,
        "bio": "",
        "followers": None,
        "following": None,
        "posts_count": 0,
        "pic_url": "",
        "is_private": False,
        "website": None,
        "external_url": None,
        "bio_links": [],
        "music_tags": [],
        "recent_captions": [],
        "hashtags": [],
        "tagged_accounts": [],
        "location_mentions": [],
        "timeline_posts": [],
        "reels_posts": [],
        "tagged_posts": [],
        "tab_totals": {},
        "platform_data": {"source_urls": [u for u, _ in pages]},
        "data_source": "youtube_html",
    }

    videos = []
    def visit(node):
        if not channel["name"] or channel["name"] == username:
            title = node.get("title")
            if isinstance(title, str) and len(title) < 120 and node.get("channelHandleText") is None:
                pass

        if "channelMetadataRenderer" in node:
            meta = node["channelMetadataRenderer"]
            channel["name"] = meta.get("title", channel["name"])
            channel["bio"] = meta.get("description", "")
            channel["external_url"] = meta.get("vanityChannelUrl") or meta.get("channelUrl")
            channel["website"] = channel["external_url"]
            avatar = (((meta.get("avatar") or {}).get("thumbnails")) or [])
            if avatar and not channel["pic_url"]:
                channel["pic_url"] = avatar[-1].get("url", "")
        if "pageHeaderViewModel" in node:
            ph = node["pageHeaderViewModel"]
            title = (((ph.get("title") or {}).get("dynamicTextViewModel") or {}).get("text", {}).get("content"))
            if title:
                channel["name"] = title
            image = (((((ph.get("image") or {}).get("decoratedAvatarViewModel") or {}).get("avatar") or {}).get("avatarViewModel") or {}).get("image") or {})
            sources = image.get("sources") or []
            if sources and not channel["pic_url"]:
                channel["pic_url"] = sources[-1].get("url", "")
        if "c4TabbedHeaderRenderer" in node:
            hdr = node["c4TabbedHeaderRenderer"]
            channel["name"] = hdr.get("title", channel["name"])
            sub = hdr.get("subscriberCountText", {}).get("simpleText", "")
            if sub:
                channel["followers"] = _parse_metric_text(sub)
                channel["platform_data"]["subscriber_count_text"] = sub
            avatar = (((hdr.get("avatar") or {}).get("thumbnails")) or [])
            if avatar:
                channel["pic_url"] = avatar[-1].get("url", "")
            vids = hdr.get("videosCountText", {}).get("runs", [])
            if vids:
                txt = ''.join(run.get('text','') for run in vids)
                channel["posts_count"] = _parse_metric_text(txt)
        if "aboutChannelRenderer" in node:
            about = node["aboutChannelRenderer"]
            md = about.get("metadata", {})
            channel["bio"] = md.get("description", channel["bio"])
            links = (((about.get("links") or {}).get("primaryLinks")) or []) + (((about.get("links") or {}).get("secondaryLinks")) or [])
            for link in links:
                title = (((link.get("title") or {}).get("simpleText")) or '')
                url = (((link.get("navigationEndpoint") or {}).get("urlEndpoint") or {}).get("url")) or ''
                if url:
                    channel["bio_links"].append({"title": title or classify_link(url), "url": url})
            joined = about.get("joinedDateText", {}).get("runs", [])
            if joined:
                channel["platform_data"]["joined_date_text"] = ''.join(run.get('text','') for run in joined)
        if "channelAboutFullMetadataRenderer" in node:
            about = node["channelAboutFullMetadataRenderer"]
            channel["bio"] = about.get("description", channel["bio"])
            joined = about.get("joinedDateText", {}).get("runs", [])
            if joined:
                channel["platform_data"]["joined_date_text"] = ''.join(run.get('text','') for run in joined)
            for link in about.get("primaryLinks", []) or []:
                title = ((link.get("title") or {}).get("simpleText")) or ''
                url = (((link.get("navigationEndpoint") or {}).get("urlEndpoint") or {}).get("url")) or ''
                if url:
                    channel["bio_links"].append({"title": title or classify_link(url), "url": url})
        if "videoRenderer" in node:
            vr = node["videoRenderer"]
            video_id = vr.get("videoId")
            title = ''.join(run.get('text','') for run in vr.get('title', {}).get('runs', [])) or vr.get('title', {}).get('simpleText', '')
            thumb = (((vr.get('thumbnail') or {}).get('thumbnails')) or [])
            published = vr.get('publishedTimeText', {}).get('simpleText', '')
            views = vr.get('viewCountText', {}).get('simpleText', '')
            duration = (((vr.get('lengthText') or {}).get('simpleText')) or '')
            desc = ''.join(run.get('text','') for run in vr.get('descriptionSnippet', {}).get('runs', []))
            videos.append({
                'content_id': video_id or '',
                'content_type': 'video',
                'url': f"https://www.youtube.com/watch?v={video_id}" if video_id else '',
                'caption_text': desc,
                'title': title,
                'thumbnail_url': thumb[-1].get('url', '') if thumb else '',
                'hashtags': re.findall(r'#\w+', title + ' ' + desc),
                'tagged_accounts': [],
                'tagged_places': [],
                'music': [],
                'likes': None,
                'comments': None,
                'views': _parse_metric_text(views) if views else None,
                'taken_at': published,
                'duration': duration,
            })
        if "reelItemRenderer" in node:
            rr = node["reelItemRenderer"]
            video_id = rr.get("videoId")
            headline = rr.get("headline", {}).get("simpleText", "")
            thumb = (((rr.get("thumbnail") or {}).get("thumbnails")) or [])
            views = rr.get("viewCountText", {}).get("simpleText", "")
            videos.append({
                'content_id': video_id or '',
                'content_type': 'reel',
                'url': f"https://www.youtube.com/shorts/{video_id}" if video_id else '',
                'caption_text': headline,
                'title': headline,
                'thumbnail_url': thumb[-1].get('url', '') if thumb else '',
                'hashtags': re.findall(r'#\w+', headline),
                'tagged_accounts': [],
                'tagged_places': [],
                'music': [],
                'likes': None,
                'comments': None,
                'views': _parse_metric_text(views) if views else None,
                'taken_at': '',
                'duration': '',
                'video_url': '',
            })

    for _, payload in yt_payloads:
        _walk(payload, visit)

    for _, payload in yt_payloads:
        sub_text = find_first_key(payload, 'subscriberCountText')
        if isinstance(sub_text, dict) and not channel['followers']:
            simple = sub_text.get('simpleText', '')
            runs = ''.join(r.get('text','') for r in sub_text.get('runs', []))
            val = simple or runs
            if val:
                channel['followers'] = _parse_metric_text(val)
                channel['platform_data']['subscriber_count_text'] = val

        avatar = find_first_key(payload, 'avatar')
        if isinstance(avatar, dict) and not channel['pic_url']:
            thumbs = avatar.get('thumbnails') or []
            if thumbs:
                channel['pic_url'] = thumbs[-1].get('url', '')

    dedup = []
    seen_ids = set()
    for v in videos:
        cid = v.get('content_id') or v.get('url')
        if cid in seen_ids:
            continue
        seen_ids.add(cid)
        dedup.append(v)

    channel["timeline_posts"] = [v for v in dedup if v.get("content_type") == "video"]
    channel["reels_posts"] = [v for v in dedup if v.get("content_type") == "reel"]
    channel["recent_captions"] = [v.get("caption_text", "") for v in dedup if v.get("caption_text")]
    channel["hashtags"] = list(dict.fromkeys([h for v in dedup for h in v.get("hashtags", [])]))[:100]
    channel["posts_count"] = channel["posts_count"] or len(channel["timeline_posts"])

    html_joined = re.search(r'Joined\s+([A-Za-z]{3,9}\s+\d{1,2},?\s*\d{4}|[A-Za-z]{3,9}\s+\d{4})', ''.join(html for _, html in pages), re.IGNORECASE)
    if html_joined and not channel["platform_data"].get("joined_date_text"):
        channel["platform_data"]["joined_date_text"] = html_joined.group(0)

    html_blob = ''.join(html for _, html in pages)
    subs_match = re.search(r'"subscriberCountText":\{"simpleText":"([^"]+)"', html_blob)
    if subs_match and not channel["followers"]:
        channel["followers"] = _parse_metric_text(subs_match.group(1))
        channel["platform_data"]["subscriber_count_text"] = subs_match.group(1)

    html_subs = re.search(r'([0-9][0-9.,]*\s*[KMBkmb]?\s+subscribers)', html_blob, re.IGNORECASE)
    if html_subs and not channel["followers"]:
        channel["followers"] = _parse_metric_text(html_subs.group(1))
        channel["platform_data"]["subscriber_count_text"] = html_subs.group(1)

    return channel


async def fetch_linkedin_public(username: str) -> dict:
    chrome_result = await fetch_linkedin_profile_chrome(username)
    if isinstance(chrome_result, dict) and chrome_result.get("data_source") == "linkedin_chrome":
        return chrome_result

    url = f"https://www.linkedin.com/in/{username}"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    }
    try:
        async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=25.0) as client:
            resp = await client.get(url)
            html = resp.text
    except Exception:
        html = ""

    result = {
        "username": username,
        "name": username,
        "bio": "",
        "followers": None,
        "following": None,
        "posts_count": None,
        "pic_url": "",
        "is_private": False,
        "website": None,
        "external_url": None,
        "bio_links": [],
        "music_tags": [],
        "recent_captions": [],
        "hashtags": [],
        "tagged_accounts": [],
        "location_mentions": [],
        "timeline_posts": [],
        "reels_posts": [],
        "tagged_posts": [],
        "tab_totals": {},
        "platform_data": {"source_url": url},
        "data_source": "linkedin_html" if html else "unavailable",
        "linkedin_current_role": {},
        "linkedin_experience": [],
        "linkedin_education": [],
        "linkedin_skills": [],
        "linkedin_featured": [],
        "linkedin_services": [],
        "linkedin_languages": [],
        "linkedin_interests": [],
        "linkedin_certifications": [],
    }

    if not html:
        return result

    title_match = re.search(r'<title>(.*?)</title>', html, re.I | re.S)
    if title_match:
        title = re.sub(r'\s+', ' ', title_match.group(1)).strip()
        title = title.replace('| LinkedIn', '').strip()
        if title:
            result['name'] = title.split(' - ')[0].strip()

    desc_match = re.search(r'<meta[^>]+name="description"[^>]+content="([^"]+)"', html, re.I)
    if desc_match:
        desc = desc_match.group(1).strip()
        result['bio'] = desc
        parts = [p.strip() for p in desc.split('·')]
        headline = parts[0] if parts else ''
        result['platform_data']['headline_text'] = headline

    og_img = re.search(r'<meta[^>]+property="og:image"[^>]+content="([^"]+)"', html, re.I)
    if og_img:
        result['pic_url'] = og_img.group(1)

    location_match = re.search(r'Location:\s*([^·<]+)', html)
    if location_match:
        result['location_mentions'] = [location_match.group(1).strip()]

    ld_json_blocks = re.findall(r'<script[^>]+type="application/ld\+json"[^>]*>(.*?)</script>', html, re.I | re.S)
    featured = []
    for block in ld_json_blocks:
        try:
            data = json.loads(block.strip())
        except Exception:
            continue
        graph = data.get('@graph', []) if isinstance(data, dict) else []
        for item in graph:
            if item.get('@type') == 'Article':
                featured.append({
                    'title': item.get('headline', ''),
                    'type': 'article',
                    'url': item.get('url', ''),
                    'description': '',
                })
                result['timeline_posts'].append({
                    'content_id': item.get('url', ''),
                    'content_type': 'article',
                    'title': item.get('headline', ''),
                    'caption_text': item.get('headline', ''),
                    'thumbnail_url': '',
                    'hashtags': [],
                    'tagged_accounts': [],
                    'tagged_places': [],
                    'music': [],
                    'likes': ((item.get('interactionStatistic') or {}).get('userInteractionCount')) if isinstance(item.get('interactionStatistic'), dict) else None,
                    'comments': None,
                    'views': None,
                    'taken_at': item.get('datePublished', ''),
                    'url': item.get('url', ''),
                    'duration': '',
                })
    result['linkedin_featured'] = featured[:20]

    return result


def infer_creator_type(profile: dict) -> dict:
    bio = (profile.get("bio") or "").lower()
    username = (profile.get("username") or "").lower()
    signals = bio + " " + username

    if any(x in signals for x in ["founder", "builder", "startup", "vc", "operator"]):
        return fact("high-agency founder operator", "derived", 0.82, "Bio/handle contains founder-operator language")
    if any(x in signals for x in ["fashion", "beauty", "style", "makeup", "luxury"]):
        return fact("aesthetic lifestyle maximalist", "derived", 0.77, "Beauty/style/lifestyle markers in visible text")
    if any(x in signals for x in ["fitness", "gym", "runner", "wellness"]):
        return fact("fitness-first discipline creator", "derived", 0.79, "Fitness/wellness terms present")
    return fact("general creator / personal brand", "estimated", 0.45, "Limited explicit niche signals available")


async def expand_bio_link(url: str) -> list[dict]:
    domain = urlparse(url).netloc.lower()
    if not any(x in domain for x in ["linktr.ee", "openinapp.co", "beacons.ai", "solo.to", "bio.link"]):
        return []

    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=20.0) as client:
            resp = await client.get(url)
            text = resp.text
    except Exception:
        return []

    def is_noise_url(candidate: str) -> bool:
        parsed = urlparse(candidate)
        host = parsed.netloc.lower()
        path = parsed.path.lower()
        source_host = urlparse(url).netloc.lower()
        if not parsed.scheme or not host:
            return True
        if candidate.rstrip("/") == url.rstrip("/"):
            return True
        if any(x in host for x in [
            "instagram.com",
            "facebook.com",
            "cdn",
            "cloudfront",
            "cloudflare",
            "google-analytics",
            "doubleclick",
            "schema.org",
        ]):
            return True
        if host == "assets.production.linktr.ee":
            return True
        if host.endswith("linktr.ee") and (
            path in {"", "/"}
            or path.startswith("/og/")
            or path.startswith("/sticker/")
            or path == urlparse(url).path.lower()
            or path == f"{urlparse(url).path.lower()}#person"
        ):
            return True
        if re.search(r'\.(?:jpg|jpeg|png|gif|webp|svg|ico|css|js|json|webmanifest)(?:$|\?)', path):
            return True
        if host == source_host and path.startswith("/profiles/_next/"):
            return True
        return False

    def add_found(items: list[dict], title: str, candidate: str, seen: set[str]) -> None:
        cleaned = (candidate or "").strip().rstrip('\\/').rstrip('.,;:"\'')
        if not cleaned or is_noise_url(cleaned) or cleaned in seen:
            return
        seen.add(cleaned)
        items.append({
            "title": title or classify_link(cleaned),
            "url": cleaned,
        })

    found = []
    seen = set()
    if "openinapp.co" in domain:
        add_found(found, "", str(resp.url), seen)
        return found[:1]

    if "linktr.ee" in domain:
        match = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', text, re.DOTALL)
        if match:
            try:
                data = json.loads(html.unescape(match.group(1)))
                page_props = (((data.get("props") or {}).get("pageProps")) or {})
                for link in (page_props.get("links") or []):
                    if not isinstance(link, dict):
                        continue
                    add_found(found, link.get("title") or "", link.get("url") or "", seen)
                    for child in link.get("children") or []:
                        if isinstance(child, dict):
                            add_found(found, child.get("title") or "", child.get("url") or "", seen)
                for link in (page_props.get("socialLinks") or []):
                    if isinstance(link, dict):
                        add_found(found, link.get("type") or "", link.get("url") or "", seen)
                return found[:20]
            except Exception:
                pass

    for match in re.findall(r'https?://[^\s"\'<>]+', text):
        add_found(found, "", match, seen)
    return found[:20]


def extract_bio_text_links(text: str) -> list[dict]:
    found = []
    seen = set()
    raw = (text or '').strip()
    if not raw:
        return found

    patterns = []
    # High-priority explicit Rippl creator links first.
    for match in re.finditer(r'\b(?:https?://)?(?:creators\.)?rippl\.app/[A-Za-z0-9._-]+(?:\?[^^\s<>"]*)?', raw, re.IGNORECASE):
        patterns.append(match.group(0))
    for match in re.finditer(r'(?<!@)\bhttps?://[^\s<>"]+', raw, re.IGNORECASE):
        patterns.append(match.group(0))
    for match in re.finditer(r'(?<![\w@])(?:www\.)?[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?:/[^\s<>"]*)?', raw, re.IGNORECASE):
        patterns.append(match.group(0))
    for match in re.finditer(r'@([A-Za-z0-9.-]+\.[A-Za-z]{2,}(?:/[^\s<>"]*)?)', raw, re.IGNORECASE):
        patterns.append(match.group(1))

    for candidate in patterns:
        cleaned = candidate.strip().rstrip(",.;:!?)\]\"'")
        if not cleaned:
            continue
        normalized = cleaned if re.match(r'^https?://', cleaned, re.IGNORECASE) else f'https://{cleaned.lstrip("@")}'
        parsed = urlparse(normalized)
        host = (parsed.netloc or '').lower()
        if not host or '.' not in host:
            continue
        if any(x in host for x in ['instagram.com', 'facebook.com', 'cdn', 'cloudfront', 'google-analytics', 'doubleclick']):
            continue
        path = parsed.path or ''
        if host.endswith('rippl.app') and path.count('/') >= 1:
            title = 'creator_profile'
        else:
            title = classify_link(normalized)
        
            continue
        if normalized in seen:
            continue
        seen.add(normalized)
        found.append({'title': title, 'url': normalized})
    return found[:20]


TRACKING_QUERY_PARAMS = {
    "fbclid",
    "gclid",
    "gbraid",
    "wbraid",
    "mc_cid",
    "mc_eid",
    "igshid",
    "igsh",
    "brid",
}


def canonical_external_url(raw_url: str) -> str:
    try:
        parsed = urlparse(raw_url)
        if not parsed.scheme or not parsed.netloc:
            return raw_url
        query = [
            (key, value)
            for key, value in parse_qsl(parsed.query, keep_blank_values=True)
            if not key.lower().startswith("utm_") and key.lower() not in TRACKING_QUERY_PARAMS
        ]
        return urlunparse((
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            parsed.path.rstrip("/") or parsed.path,
            parsed.params,
            urlencode(query, doseq=True),
            parsed.fragment,
        ))
    except Exception:
        return raw_url


def _is_generic_link_title(title: str) -> bool:
    return (title or "").strip().lower() in {"", "link", "website"}


async def build_external_links(profile: dict) -> list[dict]:
    output = []
    raw_links = []
    raw_links.extend(profile.get("visible_external_links", []) or [])
    raw_links.extend(profile.get("bio_links", []) or [])
    raw_links.extend(extract_bio_text_links(profile.get('bio', '')))

    deduped_links = []
    seen_indexes = {}
    for link in raw_links:
        raw_url = link.get("url") or link.get("link") or ""
        if not raw_url:
            continue
        canonical_url = canonical_external_url(raw_url)
        key = canonical_url.rstrip("/")
        current = {**link, "url": canonical_url}
        if key in seen_indexes:
            existing_index = seen_indexes[key]
            existing = deduped_links[existing_index]
            existing_title = existing.get("title") or existing.get("name") or ""
            current_title = current.get("title") or current.get("name") or ""
            if _is_generic_link_title(existing_title) and not _is_generic_link_title(current_title):
                deduped_links[existing_index] = current
            continue
        seen_indexes[key] = len(deduped_links)
        deduped_links.append(current)

    for link in deduped_links:
        raw_url = link.get("url") or link.get("link") or ""
        output.append({
            "link_title": fact(link.get("title") or link.get("name") or classify_link(raw_url), "observed", 1.0, "Visible in bio/about links"),
            "raw_url": fact(raw_url, "observed", 1.0, "Visible in bio/about links"),
            "domain": fact(urlparse(raw_url).netloc.lower(), "observed", 1.0, "Derived directly from visible URL"),
            "likely_link_type": fact(classify_link(raw_url), "derived", 0.95, "Classified from link domain/pattern"),
        })

    return output


def build_social_graph(profile: dict) -> dict:
    tagged = profile.get("tagged_accounts", []) or []
    recurring_brands = []
    return {
        "tagged_accounts": [item(name=x, url=f"https://instagram.com/{x}", evidence="Visible in extracted tagged accounts") for x in tagged],
        "brand_accounts_repeatedly_tagged": recurring_brands,
        "collaborator_accounts": [],
        "featured_creators": [],
        "recurring_co_appearances": [],
        "other_social_handles": [],
        "linked_socials_found_via_bio_about_website": [],
    }


def infer_post_topics(caption: str) -> list[str]:
    text = (caption or '').lower()
    topics = []
    mapping = {
        'comedy': ['comedy', 'show', 'tour', 'audience', 'hall', 'stand-up'],
        'film_tv': ['netflix', 'film', 'movie', 'series', 'streaming'],
        'promotion': ['out now', 'tickets', 'streaming now', 'watch', 'book now'],
        'travel_events': ['london', 'mumbai', 'delhi', 'tour', 'hall', 'event'],
        'collaboration': ['@'],
    }
    for topic, keywords in mapping.items():
        if any(k in text for k in keywords):
            topics.append(topic)
    return topics


def infer_tonality(caption: str) -> str:
    text = (caption or '').lower()
    if any(x in text for x in ['thank', 'love', 'grateful', '🙏', '❤️']):
        return 'warm / appreciative'
    if any(x in text for x in ['out now', 'streaming now', 'tickets', 'watch']):
        return 'promotional / energetic'
    if any(x in text for x in ['comedy', 'joke', 'funny']):
        return 'playful / humorous'
    return 'neutral / public-facing'


def build_content_analysis(platform: str, profile: dict, max_items: int) -> dict:
    timeline_posts = profile.get("timeline_posts", [])[:max_items]
    reels_posts = profile.get("reels_posts", [])[:max_items]

    posts = []
    for post in timeline_posts:
        caption = post.get("caption_text") or post.get("caption") or ""
        topics = infer_post_topics(caption)
        tonality = infer_tonality(caption)
        commerce_intent = 75 if any(x in caption.lower() for x in ['tickets', 'out now', 'watch', 'streaming']) else 20
        lifestyle_signal = 65 if any(x in caption.lower() for x in ['london', 'hall', 'tour']) else 25
        posts.append({
            "content_id": post.get("content_id", ""),
            "content_type": post.get("content_type", post.get("media_type", "post")),
            "url": post.get("url", ""),
            "published_at": post.get("taken_at"),
            "caption": caption,
            "hashtags": post.get("hashtags", []),
            "thumbnail": post.get("thumbnail_url", post.get("image_url", "")),
            "image_urls": post.get("image_urls", []),
            "video_url": post.get("video_url"),
            "tagged_accounts": post.get("tagged_accounts", []),
            "tagged_places": post.get("tagged_places", []),
            "music": post.get("music", []),
            "likes": post.get("likes"),
            "comments_count": post.get("comments"),
            "views": post.get("views"),
            "sample_comments": [],
            "topic_cluster": topics,
            "tonality": tonality,
            "commerce_intent_score": commerce_intent,
            "lifestyle_signal_score": lifestyle_signal,
            "source_type": "observed",
            "carousel_media": post.get("carousel_media", []),
            "product_type": post.get("product_type", ""),
        })

    reels = []
    reel_source = reels_posts or [p for p in timeline_posts if p.get("content_type") == "reel"]
    for reel in reel_source:
        caption = reel.get("caption_text") or reel.get("caption") or ""
        topics = infer_post_topics(caption)
        tonality = infer_tonality(caption)
        commerce_intent = 75 if any(x in caption.lower() for x in ['tickets', 'out now', 'watch', 'streaming']) else 20
        lifestyle_signal = 65 if any(x in caption.lower() for x in ['london', 'hall', 'tour']) else 25
        reels.append({
            "content_id": reel.get("content_id", ""),
            "content_type": "reel",
            "url": reel.get("url", ""),
            "video_url": reel.get("video_url"),
            "published_at": reel.get("taken_at"),
            "caption": caption,
            "hashtags": reel.get("hashtags", []),
            "thumbnail": reel.get("thumbnail_url", reel.get("image_url", "")),
            "image_urls": reel.get("image_urls", []),
            "tagged_accounts": reel.get("tagged_accounts", []),
            "tagged_places": reel.get("tagged_places", []),
            "music": reel.get("music", []),
            "likes": reel.get("likes"),
            "comments_count": reel.get("comments"),
            "views": reel.get("views"),
            "sample_comments": [],
            "topic_cluster": topics,
            "tonality": tonality,
            "commerce_intent_score": commerce_intent,
            "lifestyle_signal_score": lifestyle_signal,
            "source_type": "observed",
            "carousel_media": reel.get("carousel_media", []),
            "product_type": reel.get("product_type", ""),
        })

    return {
        "posts": posts,
        "reels": reels,
        "videos": [] if platform != "youtube" else posts,
        "linkedin_activity": [] if platform != "linkedin" else posts,
    }


def build_location_lifestyle(profile: dict, country_hint: Optional[str]) -> dict:
    bio = profile.get("bio") or ""
    location_value = country_hint or None
    if not location_value:
        city_match = re.search(r"\b(mumbai|delhi|bangalore|bengaluru|goa|dubai|london|new york)\b", bio, re.IGNORECASE)
        if city_match:
            location_value = city_match.group(1).title()

    return {
        "likely_country": fact(location_value or "unavailable", "estimated" if location_value else "unavailable", 0.35 if location_value else 0.0, "Weak visible location signals" if location_value else "No public location signal found"),
        "likely_city_metro_cluster": fact(location_value or "unavailable", "estimated" if location_value else "unavailable", 0.32 if location_value else 0.0, "Inferred from bio/location hints" if location_value else "No city signal found"),
        "travel_history": [],
        "frequently_visited_places": [],
        "event_attendance_patterns": [],
        "luxury_budget_niche_taste_indicators": [],
        "local_language_global_exposure_mix": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
        "device_ecosystem_hints": fact("unavailable", "unavailable", 0.0, "No ethical public evidence"),
        "streaming_content_ecosystem_hints": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
        "fashion_beauty_gym_food_travel_wellness_affinity": [],
    }


def build_persona(profile: dict, content_analysis: Optional[dict] = None, ai_inference: Optional[dict] = None) -> dict:
    creator_type = infer_creator_type(profile)
    bio = profile.get("bio") or ""
    content_analysis = content_analysis or {}
    ai_inference = ai_inference or {}
    posts = content_analysis.get("posts", []) or []
    topics = [topic for post in posts for topic in post.get("topic_cluster", [])]
    dominant_topics = list(dict.fromkeys(topics))[:5]

    persona = {
        "one_line_persona_summary": creator_type,
        "personality_sketch": fact(
            "Public profile suggests a creator/personal-brand presence, but several deeper traits remain inferred until more public content is visible.",
            "derived",
            0.56,
            "Built from visible bio, category hints, and lack/presence of content signals"
        ),
        "trait_tags": [
            item(name="public-facing", source_type="derived", confidence_score=0.72, evidence="Maintains a public social profile"),
            item(name="identity-led", source_type="derived", confidence_score=0.58, evidence="Bio/profile structure centers personal handle/name"),
        ],
        "tonality_description": ai_inference.get("tonality") or fact(posts[0].get("tonality", "unavailable") if posts else "unavailable", "derived" if posts else "unavailable", 0.68 if posts else 0.0, "Derived from observed recent post captions" if posts else "Not enough recent text content extracted"),
        "content_persona_archetype": creator_type,
        "shopping_persona_archetype": fact("unavailable", "unavailable", 0.0, "Need stronger public taste signals"),
        "social_persona_archetype": fact("unavailable", "unavailable", 0.0, "Need visible interaction patterns"),
        "likely_motivations": [item(name=t, source_type="derived", confidence_score=0.62, evidence="Recurring observed content themes") for t in dominant_topics],
        "likely_aspirations": [item(name="audience growth", source_type="derived", confidence_score=0.58, evidence="High-frequency public publishing and promotion")] if posts else [],
        "likely_dislikes_avoidance_patterns": [],
        "taste_polarity": {
            "mainstream_vs_niche": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
            "luxury_vs_accessible": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
            "aesthetic_vs_practical": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
            "loud_vs_understated": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
            "trend_following_vs_trend_setting": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
            "playful_vs_serious": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
            "aspirational_vs_relatable": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
        },
        "scores": {
            "persona_clarity_score": {"score": 32, "reason": "Some identity signals exist but limited content signals were extracted."},
            "taste_signal_density_score": {"score": 18, "reason": "Very few publicly captured taste markers available."},
            "brand_collab_readiness_score": {"score": 20, "reason": "Need more observable creator-brand patterns."},
            "social_commerce_fit_score": {"score": 24, "reason": "Insufficient public commerce cues."},
            "audience_monetization_potential_score": {"score": 28, "reason": "Follower count alone is not enough without engagement/content context."},
            "rippl_profile_auto_fill_score": {"score": 42, "reason": "Basic profile can be auto-filled, but preference/persona fields need more data."},
        },
    }
    return persona


async def generate_ai_inference(profile: dict, platform: str) -> dict:
    if not OPENAI_API_KEY:
        return {}

    observed_payload = {
        'platform': platform,
        'username': profile.get('username'),
        'name': profile.get('name'),
        'bio': profile.get('bio'),
        'website': profile.get('website'),
        'external_url': profile.get('external_url'),
        'recent_captions': profile.get('recent_captions', [])[:10],
        'hashtags': profile.get('hashtags', [])[:20],
        'tagged_accounts': profile.get('tagged_accounts', [])[:20],
        'timeline_posts': profile.get('timeline_posts', [])[:8],
    }

    prompt = (
        "You are generating only derived/estimated social profile intelligence. "
        "Never invent inaccessible facts. Use only the observed payload. "
        "Return strict JSON with keys: persona_summary, tonality, audience_icp, likely_brand_fit_categories, "
        "shopping, listening, watching, reading, going_out, traveling, invites. "
        "Every scalar inference must include value, source_type, confidence_score, confidence_reason. "
        "Recommendations should be arrays of objects with name, category, why_it_fits_this_person, evidence_from_profile, source_type, confidence_score, estimated_match_score.\n\n"
        f"Observed payload:\n{json.dumps(observed_payload, ensure_ascii=False)}"
    )

    headers = {
        'Authorization': f'Bearer {OPENAI_API_KEY}',
        'Content-Type': 'application/json',
    }
    payload = {
        'model': OPENAI_MODEL,
        'messages': [
            {'role': 'system', 'content': 'You produce strict JSON only.'},
            {'role': 'user', 'content': prompt},
        ],
        'temperature': 0.2,
        'response_format': {'type': 'json_object'},
    }

    try:
        async with httpx.AsyncClient(timeout=40.0) as client:
            resp = await client.post('https://api.openai.com/v1/chat/completions', headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()
            content = data['choices'][0]['message']['content']
            return json.loads(content)
    except Exception:
        return {}


def build_audience_breakdown(profile: dict, country_hint: Optional[str], language_hint: Optional[str], ai_inference: Optional[dict] = None, content_analysis: Optional[dict] = None) -> dict:
    ai_inference = ai_inference or {}
    content_analysis = content_analysis or {}
    posts = content_analysis.get("posts", []) or []
    top_geos = []
    if any('london' in (p.get('caption','').lower()) for p in posts):
        top_geos.append(item(name="UK / London", source_type="derived", confidence_score=0.72, evidence="Observed recent caption references to London venues/events"))
    return {
        "likely_audience_age_bands": [item(name="18-34", source_type="estimated", confidence_score=0.38, evidence="Generic public creator audience prior; low confidence")],
        "gender_mix_estimate": fact("unavailable", "unavailable", 0.0, "Would require stronger content/audience signals"),
        "top_geographies": ([item(name=country_hint, source_type="estimated", confidence_score=0.4, evidence="Country hint provided")] if country_hint else []) or top_geos,
        "language_mix": [item(name=language_hint, source_type="estimated", confidence_score=0.4, evidence="Language hint provided")] if language_hint else [],
        "affluence_estimate": fact("unavailable", "unavailable", 0.0, "Too weak a signal to estimate ethically"),
        "urban_tier_mix": fact("unavailable", "unavailable", 0.0, "Insufficient evidence"),
        "device_split_estimate": fact("unavailable", "unavailable", 0.0, "No ethical public evidence"),
        "purchase_power_estimate": fact("unavailable", "unavailable", 0.0, "Too weak a signal to estimate responsibly"),
        "audience_motivations": [],
        "trust_drivers": [],
        "content_expectations": [],
        "likely_brand_fit_categories": ai_inference.get("likely_brand_fit_categories", []),
        "audience_icp_paragraph": ai_inference.get("audience_icp", fact("Audience ICP remains low-confidence until more public engagement/content signals are visible.", "estimated", 0.28, "Extraction coverage is limited")),
        "audience_persona_tags": [],
    }


def recommendation(name: str, category: str, why: str, evidence: str, source_type: str = "derived", confidence_score: float = 0.4, match_score: int = 40) -> dict:
    return {
        "name": name,
        "category": category,
        "why_it_fits_this_person": why,
        "evidence_from_profile": evidence,
        "source_type": source_type,
        "confidence_score": confidence_score,
        "estimated_match_score": match_score,
    }


def build_rippl_tabs(profile: dict, ai_inference: Optional[dict] = None) -> dict:
    ai_inference = ai_inference or {}
    creator_type = infer_creator_type(profile)["value"]
    evidence = f"Derived from public bio/handle signals suggesting: {creator_type}"
    fallback = {
        "shopping": [recommendation("Creator gear", "shopping", "Useful default for public-facing creators and personal brands.", evidence)],
        "listening": [recommendation("Mood / focus playlists", "listening", "Safe low-assumption recommendation when music signals are sparse.", "No strong public music evidence; low-confidence fallback", "estimated", 0.22, 28)],
        "watching": [recommendation("Creator economy / lifestyle content", "watching", "Generally aligned with profile-building behavior.", evidence)],
        "reading": [recommendation("Creator newsletters", "reading", "Useful for people building public identity and collaborations.", evidence)],
        "going_out": [recommendation("Cafes / creator-friendly work spots", "going_out", "Broad fit for urban creator and operator personas.", "Weak inferred fit from public social presence", "estimated", 0.25, 30)],
        "traveling": [recommendation("Short city breaks", "traveling", "Low-risk broad recommendation for public lifestyle profiles.", "No strong travel signal; generic fallback", "estimated", 0.18, 24)],
        "invites": [recommendation("Tagged collaborators", "invites", "Best invite candidates come from visible tagged relationships.", "Currently no reliable tagged collaborator graph extracted", "estimated", 0.15, 20)],
    }
    return {
        "shopping": ai_inference.get("shopping", fallback["shopping"]),
        "listening": ai_inference.get("listening", fallback["listening"]),
        "watching": ai_inference.get("watching", fallback["watching"]),
        "reading": ai_inference.get("reading", fallback["reading"]),
        "going_out": ai_inference.get("going_out", fallback["going_out"]),
        "traveling": ai_inference.get("traveling", fallback["traveling"]),
        "invites": ai_inference.get("invites", fallback["invites"]),
    }


def build_coverage_report(profile: dict, external_links: list, content_analysis: dict) -> dict:
    observed_sections = []
    inferred_sections = []
    unavailable_sections = []

    if profile.get("username") or profile.get("name") or profile.get("bio"):
        observed_sections.append("identity")
    else:
        unavailable_sections.append("identity")

    if external_links:
        observed_sections.append("external_links")
    else:
        unavailable_sections.append("external_links")

    if any(content_analysis.values()):
        observed_sections.append("content_analysis")
    else:
        unavailable_sections.append("content_analysis")

    inferred_sections.extend(["persona", "audience_breakdown", "rippl_tabs"])

    completeness = 0.25
    if observed_sections:
        completeness += min(len(observed_sections) * 0.12, 0.45)

    return {
        "directly_available_sections": observed_sections,
        "inferred_sections": inferred_sections,
        "unavailable_sections": unavailable_sections,
        "overall_completeness_score": round(min(completeness, 0.92), 2),
    }


def build_risk_flags(profile: dict) -> list[dict]:
    flags = []
    if profile.get("data_source") == "unavailable":
        flags.append({
            "type": "low-confidence extraction",
            "severity": "medium",
            "reason": "Profile data could not be fully retrieved from the public source",
        })
    flags.append({
        "type": "private-data risk avoided",
        "severity": "info",
        "reason": "No attempt made to infer private address, non-public contacts, or sensitive attributes",
    })
    return flags


def build_executive_summary(platform: str, username: str, profile: dict, coverage: dict) -> str:
    available_name = profile.get("name") or username
    return (
        f"Who this person likely is: {available_name} appears to maintain a public {platform} presence, but the current extraction coverage is partial. "
        f"What they seem to care about: only limited public signals were available, so deeper taste and persona claims remain low-confidence. "
        f"How they present themselves online: the visible profile identity layer was captured more reliably than content and audience layers. "
        f"What their audience likely looks like: not enough public engagement evidence was available to estimate this strongly. "
        f"What should auto-fill on Rippl: core identity, visible links, and minimal persona scaffolding. "
        f"What data is real vs inferred: direct profile fields are marked observed, while persona/audience/recommendations are explicitly derived or estimated. "
        f"What still needs manual confirmation: niche, audience fit, purchase signals, and most recommendation depth. Completeness score: {coverage['overall_completeness_score']}."
    )


def _is_authorized(request: Request, token: Optional[str] = None) -> bool:
    if not RIPPL_API_KEY:
        return True
    if token and token == RIPPL_API_KEY:
        return True
    auth_header = request.headers.get("authorization", "")
    x_api_key = request.headers.get("x-api-key", "")
    if auth_header == f"Bearer {RIPPL_API_KEY}":
        return True
    if x_api_key == RIPPL_API_KEY:
        return True
    return False


async def fetch_profile(platform: str, username: str, forced_chrome_port: Optional[int] = None) -> dict:
    if platform == "instagram":
        return await fetch_instagram_public(username, forced_chrome_port=forced_chrome_port)
    if platform == "youtube":
        return await fetch_youtube_public(username)
    if platform == "linkedin":
        return await fetch_linkedin_public(username)
    raise HTTPException(400, f"Platform '{platform}' not supported. Use: instagram, youtube, linkedin")


async def check_instagram_username(username: str, forced_chrome_port: Optional[int] = None) -> dict:
    return await quick_check_instagram_profile_chrome(username, forced_port=forced_chrome_port)


def _extract_price_candidates(text: str) -> list[str]:
    if not text:
        return []
    patterns = [
        r'(?:₹|Rs\.?|INR)\s?[\d,]+(?:\.\d{1,2})?',
        r'\$\s?[\d,]+(?:\.\d{1,2})?',
        r'€\s?[\d,]+(?:\.\d{1,2})?',
        r'£\s?[\d,]+(?:\.\d{1,2})?',
    ]
    matches: list[str] = []
    for pattern in patterns:
        for match in re.findall(pattern, text, flags=re.IGNORECASE):
            normalized = re.sub(r'\s+', ' ', match).strip()
            if normalized not in matches:
                matches.append(normalized)
    return matches


def _youtube_structured_output(raw_profile: dict, latest_n: int, top_m_comments: int) -> dict:
    platform_data = raw_profile.get("platform_data") or {}
    if not isinstance(platform_data, dict):
        platform_data = {}

    external_links = []
    seen_links = set()
    for link in raw_profile.get("bio_links", []) or []:
        if not isinstance(link, dict):
            continue
        url = (link.get("url") or "").strip()
        if not url or url in seen_links:
            continue
        seen_links.add(url)
        external_links.append(url)

    about_text = raw_profile.get("bio") or ""
    joined_date = platform_data.get("joined_date_text") or None
    subscriber_count = raw_profile.get("followers") if isinstance(raw_profile.get("followers"), int) else None
    total_videos = raw_profile.get("posts_count") if isinstance(raw_profile.get("posts_count"), int) else None

    videos = []
    source_videos = (raw_profile.get("timeline_posts") or [])[:latest_n]
    for post in source_videos:
        if not isinstance(post, dict):
            continue
        caption_text = post.get("caption_text") or ""
        video_title = post.get("title") or caption_text or ""
        hashtags = post.get("hashtags") if isinstance(post.get("hashtags"), list) else []
        mentions = post.get("tagged_accounts") if isinstance(post.get("tagged_accounts"), list) else []
        videos.append({
            "video_title": video_title,
            "video_url": post.get("url") or "",
            "published_date": post.get("taken_at") or "",
            "duration": post.get("duration") or "",
            "view_count": post.get("views") if isinstance(post.get("views"), int) else None,
            "like_count": post.get("likes") if isinstance(post.get("likes"), int) else None,
            "comment_count": post.get("comments") if isinstance(post.get("comments"), int) else None,
            "caption_text": caption_text,
            "video_description": caption_text,
            "hashtags": hashtags,
            "mentions": mentions,
            "tags": [],
            "thumbnail_url": post.get("thumbnail_url") or "",
            "top_comments": [] if top_m_comments >= 0 else [],
        })

    combined_text = " ".join(filter(None, [about_text] + [v.get("video_title", "") + " " + v.get("caption_text", "") for v in videos]))
    probable_language = []
    if combined_text:
        probable_language = ["English"]

    people_mentioned = []
    seen_people = set()
    for video in videos:
        for mention in video.get("mentions", []) or []:
            if mention and mention not in seen_people:
                seen_people.add(mention)
                people_mentioned.append(mention)

    return {
        "channel_profile": {
            "channel_name": raw_profile.get("name") or "",
            "channel_handle": raw_profile.get("username") or "",
            "channel_url": raw_profile.get("external_url") or f"https://www.youtube.com/@{raw_profile.get('username', '')}" if raw_profile.get("username") else "",
            "description": about_text,
            "subscriber_count": subscriber_count,
            "total_views": None,
            "total_videos": total_videos,
            "joined_date": joined_date or "",
            "location": "",
            "category": "",
            "verified_status": raw_profile.get("verified") if isinstance(raw_profile.get("verified"), bool) else None,
            "profile_image_url": raw_profile.get("pic_url") or "",
            "banner_image_url": "",
        },
        "external_links": external_links,
        "contact_emails": [],
        "more_info": {
            "about_section_text": about_text,
            "other_public_metadata": [joined_date] if joined_date else [],
        },
        "videos": videos,
        "intelligence_summary": {
            "primary_content_topics": raw_profile.get("hashtags", [])[:20] if isinstance(raw_profile.get("hashtags"), list) else [],
            "recurring_formats": list(dict.fromkeys([post.get("content_type") for post in source_videos if isinstance(post, dict) and post.get("content_type")]))[:10],
            "audience_type": [],
            "probable_language": probable_language,
            "brand_collaborations_detected": [],
            "products_or_services_mentioned": [],
            "places_mentioned": [],
            "people_mentioned": people_mentioned,
        }
    }


def _linkedin_structured_output(raw_profile: dict, latest_n: int) -> dict:
    platform_data = raw_profile.get("platform_data") or {}
    if not isinstance(platform_data, dict):
        platform_data = {}

    body_text_preview = platform_data.get("body_text_preview") or ""
    html_preview = platform_data.get("html_preview") or ""
    headline_text = platform_data.get("headline_text") or ""
    top_card_text = platform_data.get("top_card_text") or ""
    top_card_summary = platform_data.get("top_card_summary") or ""
    name_text = (raw_profile.get("name") or "").strip()
    location_text = (platform_data.get("location_text") or "").strip()
    about_text = (raw_profile.get("bio") or "").strip()

    if not about_text and top_card_summary:
        about_text = top_card_summary

    if not about_text and top_card_text:
        top_lines = [line.strip() for line in re.split(r'\n+', top_card_text) if line.strip()]
        filtered = []
        for line in top_lines:
            lower_line = line.lower()
            if name_text and lower_line == name_text.lower():
                continue
            if location_text and lower_line == location_text.lower():
                continue
            if 'connection' in lower_line or 'follower' in lower_line:
                continue
            if len(line) < 4:
                continue
            filtered.append(line)
        if filtered:
            about_text = filtered[0]

    def looks_like_human_summary(text: str) -> bool:
        if not text:
            return False
        lowered = text.lower().strip()
        if len(lowered) < 12 or len(lowered) > 280:
            return False
        bad_markers = ['{', '}', '.css', '.video-js', 'padding-top', 'width:', 'height:', 'function(', 'var ', '<script', '</style', 'display:', 'px;']
        if any(marker in lowered for marker in bad_markers):
            return False
        if lowered.count(';') > 2:
            return False
        if re.search(r'^[.#a-z0-9_\-\s]+\{', lowered):
            return False
        return True

    if not about_text and html_preview:
        meta_desc_match = re.search(r'<meta[^>]+name="description"[^>]+content="([^"]+)"', html_preview, re.IGNORECASE)
        if meta_desc_match:
            candidate = re.sub(r'\s+', ' ', meta_desc_match.group(1)).strip()
            if looks_like_human_summary(candidate) and 'linkedin' not in candidate.lower():
                about_text = candidate

    if not about_text and body_text_preview:
        lines = [line.strip() for line in re.split(r'\n+', body_text_preview) if line.strip()]
        if 'About' in lines:
            idx = lines.index('About')
            collected = []
            for line in lines[idx + 1:idx + 8]:
                if line in {'Activity', 'Experience', 'Education', 'Licenses & certifications', 'Featured', 'Connections'}:
                    break
                collected.append(line)
            about_text = ' '.join(collected).strip()

    if not about_text:
        about_text = headline_text or ""

    connections = None
    connection_match = re.search(r'(\d[\d,]*)\+?\s+connections', body_text_preview, re.IGNORECASE)
    if not connection_match and html_preview:
        connection_match = re.search(r'(\d[\d,]*)\+?\s+connections', html_preview, re.IGNORECASE)
    if connection_match:
        try:
            connections = int(connection_match.group(1).replace(',', ''))
        except Exception:
            connections = None

    return {
        "name": raw_profile.get("name") or "",
        "photo": raw_profile.get("pic_url") or "",
        "about": about_text,
        "profile_url": raw_profile.get("external_url") or platform_data.get("source_url") or f"https://www.linkedin.com/in/{raw_profile.get('username', '')}" if raw_profile.get("username") else "",
        "connections": connections,
    }


async def scrape_marketplace_url(url: str, chrome_port: Optional[int] = None) -> dict:
    playwright = None
    browser = None
    port = None
    screenshot_path = None
    try:
        playwright, browser, port = await get_existing_chrome_connection(forced_port=chrome_port)
        if not browser:
            return {
                'url': url,
                'status': 'error',
                'error': 'existing_browser_not_attachable',
                'chrome_debug_port': chrome_port,
            }

        if browser.contexts:
            context = browser.contexts[0]
        else:
            context = await browser.new_context()

        page = await context.new_page()
        await page.goto(url, wait_until='domcontentloaded', timeout=30000)
        await page.wait_for_timeout(2500)

        head_data = await page.evaluate("""
            () => {
                const getMeta = (selectors) => {
                    for (const selector of selectors) {
                        const el = document.querySelector(selector);
                        const value = el?.getAttribute('content') || el?.getAttribute('href') || '';
                        if (value) return value.trim();
                    }
                    return '';
                };

                const title = getMeta([
                    'meta[property="og:title"]',
                    'meta[name="twitter:title"]',
                    'meta[name="title"]'
                ]) || document.title || '';

                const description = getMeta([
                    'meta[property="og:description"]',
                    'meta[name="twitter:description"]',
                    'meta[name="description"]'
                ]);

                const imageUrl = getMeta([
                    'meta[property="og:image"]',
                    'meta[name="twitter:image"]',
                    'link[rel="image_src"]'
                ]);

                const pageText = (document.body?.innerText || '').slice(0, 12000);
                return { title, description, imageUrl, pageText };
            }
        """)

        fd, screenshot_path = tempfile.mkstemp(prefix='marketplace_', suffix='.png')
        os.close(fd)
        await page.screenshot(path=screenshot_path, full_page=True)

        page_text = head_data.get('pageText', '') or ''
        price_candidates = _extract_price_candidates(page_text)
        original_price = price_candidates[0] if price_candidates else None
        selling_price = price_candidates[1] if len(price_candidates) > 1 else original_price

        await page.close()

        return {
            'url': url,
            'status': 'ok',
            'chrome_debug_port': port,
            'title': head_data.get('title', ''),
            'description': head_data.get('description', ''),
            'image_url': head_data.get('imageUrl', ''),
            'pricing': {
                'mrp': original_price,
                'selling_price': selling_price,
                'price_candidates': price_candidates[:10],
                'source': 'visible_page_text',
            },
            'debug': {
                'final_url': page.url,
                'screenshot_path': screenshot_path,
            }
        }
    except Exception as e:
        return {
            'url': url,
            'status': 'error',
            'error': str(e),
            'chrome_debug_port': port or chrome_port,
        }
    finally:
        if browser:
            try:
                await browser.close()
            except Exception:
                pass
        if playwright:
            try:
                await playwright.stop()
            except Exception:
                pass
        release_chrome_port(port)


@app.get("/health")
async def health(request: Request, token: Optional[str] = Query(None)) -> dict:
    if not _is_authorized(request, token):
        raise HTTPException(401, "Unauthorized")
    return {
        "status": "ok",
        "service": "rippl-profile-intelligence",
        "version": app.version,
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "active_request_count": len(_active_request_ids),
        "failed_scan_count": len(_recent_failed_scans(FAILED_SCAN_HISTORY_LIMIT)),
        "recent_failed_scans": _recent_failed_scans(20),
        "endpoints": ["/health", "/profile", "/marketplace-scrape"],
    }


@app.get("/marketplace-scrape")
async def marketplace_scrape(
    request: Request,
    url: str = Query(..., description="Marketplace product URL"),
    chrome_port: Optional[int] = Query(None, description="Chrome remote debug port, e.g. 7060"),
    token: Optional[str] = Query(None),
):
    if not _is_authorized(request, token):
        raise HTTPException(401, "Unauthorized")
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise HTTPException(400, "Pass a valid http(s) URL")
    return await scrape_marketplace_url(url, chrome_port=chrome_port)


@app.get("/checkUsername")
async def check_username(
    request: Request,
    username: str = Query(..., description="Instagram username or @handle"),
    force_chrome_port: Optional[int] = Query(None),
    token: Optional[str] = Query(None),
):
    if not _is_authorized(request, token):
        raise HTTPException(401, "Unauthorized")
    normalized_username = username.strip().lstrip("@")
    if not normalized_username:
        raise HTTPException(400, "Pass a valid Instagram username")
    return await check_instagram_username(normalized_username, forced_chrome_port=force_chrome_port)


@app.get("/youtubeProfileStructured")
async def youtube_profile_structured(
    request: Request,
    handle_or_url: str = Query(..., description="YouTube @handle or full public URL"),
    latest_videos: int = Query(10, ge=1, le=50),
    top_comments_per_video: int = Query(5, ge=0, le=20),
    token: Optional[str] = Query(None),
):
    if not _is_authorized(request, token):
        raise HTTPException(401, "Unauthorized")
    normalized_platform, username, _ = parse_profile_input("youtube", handle_or_url)
    if normalized_platform != "youtube":
        raise HTTPException(400, "Pass a valid YouTube handle or URL")
    raw_profile = await fetch_youtube_public(username)
    return _youtube_structured_output(raw_profile, latest_videos, top_comments_per_video)


@app.get("/profile")
async def profile(
    request: Request,
    platform: str = Query(..., description="instagram | youtube | linkedin"),
    handle_or_url: str = Query(..., description="Public handle or full public URL"),
    country_hint: Optional[str] = Query(None),
    language_hint: Optional[str] = Query(None),
    analysis_depth: str = Query("standard"),
    max_items_per_section: int = Query(20, ge=1, le=50),
    include_recommendations: bool = Query(True),
    debug: bool = Query(False),
    force_chrome_port: Optional[int] = Query(None),
    token: Optional[str] = Query(None),
):
    if not _is_authorized(request, token):
        raise HTTPException(401, "Unauthorized")
    normalized_platform, username, raw_input = parse_profile_input(platform, handle_or_url)
    raw_profile = await fetch_profile(normalized_platform, username, forced_chrome_port=force_chrome_port)

    if normalized_platform == "youtube":
        return _youtube_structured_output(raw_profile, max_items_per_section, 5)
    if normalized_platform == "linkedin":
        return _linkedin_structured_output(raw_profile, max_items_per_section)
    if _is_failed_scan(raw_profile):
        _record_failed_scan(normalized_platform, username, raw_profile)

    external_links, ai_inference = await asyncio.gather(
        build_external_links(raw_profile),
        generate_ai_inference(raw_profile, normalized_platform),
    )
    social_graph = build_social_graph(raw_profile)
    content_analysis = build_content_analysis(normalized_platform, raw_profile, max_items_per_section)
    professional_background = {}
    location_lifestyle = build_location_lifestyle(raw_profile, country_hint)
    persona = build_persona(raw_profile, content_analysis, ai_inference)
    if isinstance(ai_inference.get("persona_summary"), dict) and ai_inference.get("persona_summary", {}).get("value") is not None:
        persona["one_line_persona_summary"] = ai_inference["persona_summary"]
    if isinstance(ai_inference.get("tonality"), dict) and ai_inference.get("tonality", {}).get("value") is not None:
        persona["tonality_description"] = ai_inference["tonality"]
    audience_breakdown = build_audience_breakdown(raw_profile, country_hint, language_hint, ai_inference, content_analysis)
    coverage_report = build_coverage_report(raw_profile, external_links, content_analysis)
    risk_flags = build_risk_flags(raw_profile)

    identity_meta = {
        "full_name": fact(raw_profile.get("name", "") or "unavailable", "observed" if raw_profile.get("name") else "unavailable", 1.0 if raw_profile.get("name") else 0.0, "Visible in public profile" if raw_profile.get("name") else "Not publicly retrieved"),
        "username_handle": fact(raw_profile.get("username", username), "observed", 1.0, "Visible in profile URL/handle"),
        "platform": fact(normalized_platform, "observed", 1.0, "Provided in request / parsed from URL"),
        "bio_about": fact(raw_profile.get("bio", "") or "unavailable", "observed" if raw_profile.get("bio") else "unavailable", 1.0 if raw_profile.get("bio") else 0.0, "Visible in public bio/about" if raw_profile.get("bio") else "No bio retrieved"),
        "profile_headline": fact("unavailable", "unavailable", 0.0, "Not available for this platform/profile"),
        "category_creator_type": infer_creator_type(raw_profile),
        "profile_photo_presence": fact(bool(raw_profile.get("pic_url")), "observed", 1.0, "Presence of profile image URL"),
        "follower_count": fact(raw_profile.get("followers", None), "observed" if raw_profile.get("followers") is not None else "unavailable", 1.0 if raw_profile.get("followers") is not None else 0.0, "Visible from public profile data" if raw_profile.get("followers") is not None else "Could not retrieve count"),
        "following_count": fact(raw_profile.get("following", None), "observed" if raw_profile.get("following") is not None else "unavailable", 1.0 if raw_profile.get("following") is not None else 0.0, "Visible from public profile data" if raw_profile.get("following") is not None else "Could not retrieve count"),
        "total_posts_videos_count": fact(raw_profile.get("posts_count", None), "observed" if raw_profile.get("posts_count") is not None else "unavailable", 1.0 if raw_profile.get("posts_count") is not None else 0.0, "Visible from public profile data" if raw_profile.get("posts_count") is not None else "Could not retrieve count"),
        "joined_date": fact("unavailable", "unavailable", 0.0, "Not publicly retrieved"),
        "verification_status": fact(raw_profile.get("verified", False) if isinstance(raw_profile.get("verified"), bool) else False, "observed" if "verified" in raw_profile else "unavailable", 1.0 if "verified" in raw_profile else 0.0, "Visible badge status" if "verified" in raw_profile else "No verification state retrieved"),
        "location": fact("unavailable", "unavailable", 0.0, "No direct public location field retrieved"),
        "business_category": fact("unavailable", "unavailable", 0.0, "Not directly visible"),
        "contact_buttons_ctas": [],
        "profile_url": fact(normalize_instagram_url(username) if normalized_platform == "instagram" else raw_input, "observed", 1.0, "Built from public handle/url"),
        "data_source": fact(raw_profile.get("data_source", "unavailable"), "observed", 1.0, "Internal extraction result"),
        "platform_data": fact(raw_profile.get("platform_data", {}), "observed", 1.0, "Raw extractor metadata"),
        "network_requests": fact(raw_profile.get("network_requests", []), "observed", 1.0, "Captured request URLs from browser session"),
    }
    identity = {
        "full_name": lean_value(identity_meta["full_name"]),
        "username_handle": lean_value(identity_meta["username_handle"]),
        "platform": lean_value(identity_meta["platform"]),
        "bio_about": lean_value(identity_meta["bio_about"]),
        "profile_headline": lean_value(identity_meta["profile_headline"]),
        "category_creator_type": lean_value(identity_meta["category_creator_type"]),
        "profile_photo_presence": lean_value(identity_meta["profile_photo_presence"]),
        "follower_count": lean_value(identity_meta["follower_count"]),
        "following_count": lean_value(identity_meta["following_count"]),
        "total_posts_videos_count": lean_value(identity_meta["total_posts_videos_count"]),
        "joined_date": lean_value(identity_meta["joined_date"]),
        "verification_status": lean_value(identity_meta["verification_status"]),
        "location": lean_value(identity_meta["location"]),
        "business_category": lean_value(identity_meta["business_category"]),
        "contact_buttons_ctas": [],
        "profile_url": lean_value(identity_meta["profile_url"]),
        "data_source": lean_value(identity_meta["data_source"]),
        "platform_data": {
            "network_source": (lean_value(identity_meta["platform_data"]) or {}).get("network_source", "unavailable") if isinstance(lean_value(identity_meta["platform_data"]), dict) else "unavailable"
        },
    }

    all_items = (content_analysis.get("posts", []) + content_analysis.get("reels", []) + content_analysis.get("videos", []) + content_analysis.get("linkedin_activity", []))[:max_items_per_section * 2]
    bio_is_page_title = isinstance(raw_profile.get("bio"), str) and raw_profile.get("bio", "").startswith("See Instagram photos and videos from ")
    shell_only_result = raw_profile.get("data_source") in {"chrome_dom", "unavailable"} and not all_items
    if bio_is_page_title:
        identity["bio_about"] = "unavailable"
    if shell_only_result:
        identity["verification_status"] = False
    rippl_tabs = build_rippl_tabs(raw_profile, ai_inference) if include_recommendations and all_items else {
        "shopping": [], "listening": [], "watching": [], "reading": [], "going_out": [], "traveling": [], "invites": []
    }
    avg_likes = round(sum((item.get("likes") or 0) for item in all_items) / len(all_items), 2) if all_items else None
    avg_comments = round(sum((item.get("comments_count") or 0) for item in all_items) / len(all_items), 2) if all_items else None
    avg_views = round(sum((item.get("views") or 0) for item in all_items if item.get("views") is not None) / max(1, len([i for i in all_items if i.get("views") is not None])), 2) if any(i.get("views") is not None for i in all_items) else None

    hashtag_counts = {}
    tagged_counts = {}
    place_counts = {}
    music_counts = {}
    for item in all_items:
        for h in item.get("hashtags", []):
            hashtag_counts[h] = hashtag_counts.get(h, 0) + 1
        for a in item.get("tagged_accounts", []):
            tagged_counts[a] = tagged_counts.get(a, 0) + 1
        for p in item.get("tagged_places", []):
            place_counts[p] = place_counts.get(p, 0) + 1
        for m in item.get("music", []):
            key = (m.get("title") or "", m.get("artist") or "")
            music_counts[key] = music_counts.get(key, 0) + 1

    report = {
        "report_name": "Personality breakdown",
        "report_version": "3.0",
        "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "input": {
            "submitted_handle_or_url": raw_input,
            "primary_platform": normalized_platform,
            "platforms_detected": [normalized_platform],
            "analysis_depth": analysis_depth,
            "requested_limits": {
                "posts": max_items_per_section,
                "reels": max_items_per_section,
                "videos": max_items_per_section,
                "comments_per_content": 100,
            },
        },
        "data_quality": {
            "extraction_status": (
                "success" if raw_profile.get("data_source") in {"instagram_api", "chrome_network"}
                else "partial" if raw_profile.get("data_source") not in {"unavailable"}
                else "unavailable"
            ),
            "warnings": [
                warning for warning in [
                    "content_not_extracted" if not all_items else None,
                    "fallback_inference_only" if not all_items and include_recommendations else None,
                    "bio_looks_like_page_title" if bio_is_page_title else None,
                    "shell_only_result" if shell_only_result else None,
                ] if warning
            ],
            "blocked_or_unavailable_fields": coverage_report.get("unavailable_sections", []),
            "privacy_guardrails_applied": True,
        },
        "identity": {
            "name": identity.get("full_name", ""),
            "username": identity.get("username_handle", ""),
            "display_name": identity.get("full_name", ""),
            "bio": identity.get("bio_about", ""),
            "about": identity.get("bio_about", ""),
            "headline": raw_profile.get("platform_data", {}).get("headline_text", identity.get("profile_headline", "")),
            "category_or_niche": identity.get("category_creator_type", ""),
            "verified": identity.get("verification_status", False),
            "joined_date": raw_profile.get("platform_data", {}).get("joined_date_text", identity.get("joined_date", "")),
            "profile_url": identity.get("profile_url", ""),
            "profile_photo_url": raw_profile.get("pic_url", ""),
            "declared_location": identity.get("location", ""),
            "estimated_location": {
                "country": location_lifestyle.get("likely_country", {}).get("value", "") if isinstance(location_lifestyle.get("likely_country"), dict) else "",
                "city": location_lifestyle.get("likely_city_metro_cluster", {}).get("value", "") if isinstance(location_lifestyle.get("likely_city_metro_cluster"), dict) else "",
            },
            "demographics_estimated": {
                "age_range": "",
                "gender": "",
                "birthday": "",
            },
            "languages": [],
            "other_social_accounts": [],
        },
        "social_metrics": {
            "followers_or_subscribers_count": identity.get("follower_count"),
            "following_count": identity.get("following_count"),
            "posts_count": (raw_profile.get("posts_count") or len(content_analysis.get("posts", []))) if normalized_platform == "youtube" else (identity.get("total_posts_videos_count") or len(content_analysis.get("posts", []))),
            "reels_count": raw_profile.get("reels_count", len(content_analysis.get("reels", []))),
            "videos_count": len(content_analysis.get("videos", [])) if normalized_platform == "youtube" else len(content_analysis.get("videos", [])),
            "engagement_summary": {
                "avg_likes": avg_likes,
                "avg_comments": avg_comments,
                "avg_views": avg_views,
                "engagement_rate_estimated": None,
            },
        },
        "external_links_in_bio": [
            {
                "link_title": link.get("link_title", {}).get("value", "") if isinstance(link.get("link_title"), dict) else "",
                "link_url": link.get("raw_url", {}).get("value", "") if isinstance(link.get("raw_url"), dict) else "",
                "domain": link.get("domain", {}).get("value", "") if isinstance(link.get("domain"), dict) else "",
                "link_type": link.get("likely_link_type", {}).get("value", "") if isinstance(link.get("likely_link_type"), dict) else "",
                "source_location": "bio" if link.get("raw_url", {}).get("source_type") == "observed" else "bio_link_destination",
                "is_primary_link": idx == 0,
            } for idx, link in enumerate(external_links)
        ],
        "network_signals": {
            "following_accounts": [],
            "accounts_tagged_overall": [
                {"username": name, "display_name": "", "platform": normalized_platform, "times_tagged": count, "contexts": []}
                for name, count in sorted(tagged_counts.items(), key=lambda x: x[1], reverse=True)
            ],
            "brands_tagged_overall": [],
            "places_tagged_overall": [
                {"place_name": name, "city": "", "country": "", "times_tagged": count}
                for name, count in sorted(place_counts.items(), key=lambda x: x[1], reverse=True)
            ],
            "songs_tagged_overall": [
                {"song_name": key[0], "artist_name": key[1], "audio_reference": "", "times_used": count}
                for key, count in sorted(music_counts.items(), key=lambda x: x[1], reverse=True)
            ],
            "hashtags_overall": [
                {"hashtag": name, "times_used": count}
                for name, count in sorted(hashtag_counts.items(), key=lambda x: x[1], reverse=True)
            ],
        },
        "content": {
            "items": [
                {
                    "content_id": item.get("content_id") or (item.get("url", "").rstrip('/').split('/')[-1] if item.get("url") else ""),
                    "platform": normalized_platform,
                    "content_type": item.get("content_type", ""),
                    "url": item.get("url", ""),
                    "title": item.get("title", ""),
                    "caption": item.get("caption", ""),
                    "thumbnail_url": item.get("thumbnail", ""),
                    "image_urls": item.get("image_urls", []),
                    "video_url": item.get("video_url"),
                    "hashtags": item.get("hashtags", []),
                    "accounts_tagged": item.get("tagged_accounts", []),
                    "brands_tagged": [],
                    "places_tagged": item.get("tagged_places", []),
                    "songs_or_music_tagged": [
                        {
                            "song_name": m.get("title", ""),
                            "artist_name": m.get("artist", ""),
                            "audio_reference": m.get("audio_reference", ""),
                        } for m in item.get("music", [])
                    ],
                    "playlist_name": "",
                    "description_links": [],
                    "like_count": item.get("likes"),
                    "comment_count": item.get("comments_count"),
                    "view_count": item.get("views"),
                    "posted_at": item.get("published_at"),
                    "duration": item.get("duration", ""),
                    "detected_language": "",
                    "comments": item.get("sample_comments", []),
                    "product_mentions": [],
                    "brand_mentions": [],
                    "cta_detected": "",
                    "tonality": item.get("tonality", ""),
                    "aesthetic_style": "",
                    "carousel_media": item.get("carousel_media", []),
                    "product_type": item.get("product_type", ""),
                } for item in all_items
            ],
            "content_summary": {
                "top_topics": list(dict.fromkeys([topic for item in all_items for topic in item.get("topic_cluster", [])]))[:10],
                "top_brands_mentioned": [],
                "top_places_mentioned": [name for name, _ in sorted(place_counts.items(), key=lambda x: x[1], reverse=True)[:10]],
                "top_music_used": [f"{key[0]} - {key[1]}".strip(" -") for key, _ in sorted(music_counts.items(), key=lambda x: x[1], reverse=True)[:10]],
                "posting_frequency_estimated": "",
                "content_format_mix": {
                    "posts_percentage": round((len([i for i in all_items if i.get("content_type") == "post"]) / len(all_items)) * 100, 2) if all_items else None,
                    "reels_percentage": round((len([i for i in all_items if i.get("content_type") == "reel"]) / len(all_items)) * 100, 2) if all_items else None,
                    "videos_percentage": 0,
                    "documents_percentage": 0,
                },
                "best_performing_patterns": [],
            },
        },
        "professional_background": {
            "current_role": raw_profile.get("linkedin_current_role", {"title": "", "company": "", "employment_type": "", "location": "", "start_date": "", "end_date": ""}),
            "work_experience": raw_profile.get("linkedin_experience", []),
            "education": raw_profile.get("linkedin_education", []),
            "licenses_and_certifications": raw_profile.get("linkedin_certifications", []),
            "skills": raw_profile.get("linkedin_skills", []),
            "top_skills": [s.get("skill_name", "") for s in raw_profile.get("linkedin_skills", [])[:10]],
            "services": raw_profile.get("linkedin_services", []),
            "recommendations": [],
            "featured_items": raw_profile.get("linkedin_featured", []),
            "languages": raw_profile.get("linkedin_languages", []),
            "interests": raw_profile.get("linkedin_interests", []),
        },
        "lifestyle_and_background_estimates": {
            "places_visited": [{"place_name": name, "city": "", "country": "", "context": "tagged/mentioned"} for name in place_counts.keys()],
            "travel_patterns": {"travel_frequency_estimated": "", "travel_style_estimated": "", "domestic_vs_international_bias": ""},
            "streaming_services_estimated": [],
            "device_type_estimated": "",
            "income_per_annum_estimated": {"amount": "", "currency": ""},
            "family_background_estimated": "",
            "upbringing_estimated": "",
            "owned_places_or_assets_estimated": [],
        },
        "personality_trainer": {
            "personality_type": persona.get("content_persona_archetype", {}).get("value", "") if isinstance(persona.get("content_persona_archetype"), dict) else "",
            "persona_summary": persona.get("personality_sketch", {}).get("value", "") if isinstance(persona.get("personality_sketch"), dict) else "",
            "traits_15_words": [t.get("name") for t in persona.get("trait_tags", [])][:15],
            "likes": [m.get("name") for m in persona.get("likely_motivations", [])],
            "dislikes": [d.get("name") for d in persona.get("likely_dislikes_avoidance_patterns", [])],
            "tonality": persona.get("tonality_description", {}).get("value", "") if isinstance(persona.get("tonality_description"), dict) else "",
            "style_codes": [],
            "taste_clusters": [m.get("name") for m in persona.get("likely_motivations", [])],
            "content_archetype": persona.get("content_persona_archetype", {}).get("value", "") if isinstance(persona.get("content_persona_archetype"), dict) else "",
            "shopping_archetype": persona.get("shopping_persona_archetype", {}).get("value", "") if isinstance(persona.get("shopping_persona_archetype"), dict) else "",
            "social_archetype": persona.get("social_persona_archetype", {}).get("value", "") if isinstance(persona.get("social_persona_archetype"), dict) else "",
            "brand_affinity_clusters": [],
            "music_affinity_clusters": [],
            "watching_affinity_clusters": [],
            "reading_affinity_clusters": [],
            "food_affinity_clusters": [],
            "travel_affinity_clusters": [],
        },
        "audience_analysis": {
            "audience_age_distribution_estimated": [],
            "audience_gender_ratio_estimated": [],
            "audience_locations_estimated": audience_breakdown.get("top_geographies", []),
            "audience_device_split_estimated": [],
            "audience_personality_sketch": audience_breakdown.get("audience_icp_paragraph", {}).get("value", "") if isinstance(audience_breakdown.get("audience_icp_paragraph"), dict) else "",
            "audience_traits": audience_breakdown.get("audience_persona_tags", []),
            "audience_interest_clusters": audience_breakdown.get("likely_brand_fit_categories", []),
            "audience_affluence_estimate": audience_breakdown.get("affluence_estimate", {}).get("value", "") if isinstance(audience_breakdown.get("affluence_estimate"), dict) else "",
            "audience_icp_description": audience_breakdown.get("audience_icp_paragraph", {}).get("value", "") if isinstance(audience_breakdown.get("audience_icp_paragraph"), dict) else "",
        },
        "brand_identity_estimation": {
            "brand_identity_summary": persona.get("personality_sketch", {}).get("value", "") if isinstance(persona.get("personality_sketch"), dict) else "",
            "brand_tonality": persona.get("tonality_description", {}).get("value", "") if isinstance(persona.get("tonality_description"), dict) else "",
            "brand_visual_style": "",
            "brand_content_pillars": list(dict.fromkeys([topic for item in all_items for topic in item.get("topic_cluster", [])]))[:10],
            "posting_pattern_summary": {"posting_frequency_estimated": "", "best_performing_content_patterns": [], "engagement_patterns": []},
            "brand_positioning_estimated": "",
            "brand_price_band_estimated": "",
            "brand_audience_type_estimated": "",
            "brand_keywords": [],
            "brand_caption_style_notes": [],
            "brand_thumbnail_style_notes": [],
            "brand_hashtag_style_notes": [],
        },
        "rippl_output": {
            "shopping_tab": rippl_tabs.get("shopping", []),
            "listening_tab": rippl_tabs.get("listening", []),
            "watching_tab": rippl_tabs.get("watching", []),
            "reading_tab": rippl_tabs.get("reading", []),
            "going_out_tab": rippl_tabs.get("going_out", []),
            "traveling_tab": rippl_tabs.get("traveling", []),
            "invites_tab": [
                {
                    "username": entry.get("name", ""),
                    "display_name": "",
                    "platform": normalized_platform,
                    "why_invite": entry.get("why_it_fits_this_person", ""),
                    "relationship_type": "tagged_or_similar",
                    "priority_order": idx + 1,
                }
                for idx, entry in enumerate(rippl_tabs.get("invites", []))
            ],
        },
        "fallback_logic_match": {
            "primary_creator_type_estimated": identity.get("category_creator_type", ""),
            "secondary_creator_type_estimated": "",
            "matched_buckets": [],
            "fallback_recommendation_bias": {"shopping_bias": [], "watching_bias": [], "music_bias": [], "travel_bias": [], "food_bias": []},
        },
        "completeness_band": "shell_only" if shell_only_result else ("partial" if not all_items else "good"),
        "similar_profiles": [],
        "executive_summary": {
            "who_this_person_is": identity.get("full_name", "") or username,
            "what_they_care_about": "Limited public signals available; recommendations are low-confidence until more content is accessible.",
            "how_they_present_online": build_executive_summary(normalized_platform, username, raw_profile, coverage_report),
            "what_their_audience_looks_like": audience_breakdown.get("audience_icp_paragraph", {}).get("value", "") if isinstance(audience_breakdown.get("audience_icp_paragraph"), dict) else "",
            "what_should_fill_on_rippl": "Identity, social metrics, links, content, and inferred taste scaffolding.",
            "observed_vs_estimated_note": "Observed fields come from public profile/content data. Estimated fields are inference-based and should be treated as directional.",
        },
    }

    if debug:
        report["debug"] = {
            "raw_profile": raw_profile,
            "extractor_summary": {
                "data_source": raw_profile.get("data_source"),
                "platform_data": raw_profile.get("platform_data", {}),
                "network_requests": raw_profile.get("network_requests", []),
                "forced_chrome_port": force_chrome_port,
            },
        }
    return report
