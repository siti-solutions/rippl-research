"""
Chrome extractor for existing logged-in browser sessions only.
Primary strategy: attach to an existing Chrome CDP session, navigate in that browser,
and capture Instagram network responses plus DOM fallbacks.
"""
import asyncio
import itertools
import json
import os
import re
import shlex
import signal
import time
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from typing import Optional, Dict, List, Tuple

from playwright.async_api import async_playwright, Browser, BrowserContext, Page
from playwright._impl._errors import TargetClosedError

CHROME_DEBUG_PORT = int(os.environ.get("CHROME_DEBUG_PORT", "3000"))
CHROME_DEBUG_PORTS = [
    int(p.strip()) for p in os.environ.get("CHROME_DEBUG_PORTS", "3000,3001,3002,3003,3004,3005,3006,3007,3008,3009").split(",")
    if p.strip()
]
CHROME_DEBUG_URL = f"http://localhost:{CHROME_DEBUG_PORT}"
CHROME_TABS_PER_BROWSER = int(os.environ.get("CHROME_TABS_PER_BROWSER", "1"))
TAB_WARMUP_URL = os.environ.get("TAB_WARMUP_URL", "https://www.google.com")
WORKER_CONTEXT_COOKIE_NAME = os.environ.get("WORKER_CONTEXT_COOKIE_NAME", "rippl_worker_pool")
CHROME_BIN = os.environ.get("CHROME_BIN", "google-chrome")
CHROME_PROFILE_DIR_TEMPLATE = os.environ.get("CHROME_PROFILE_DIR_TEMPLATE", os.path.expanduser("~/chrome-debug-{port}"))
CHROME_RELAUNCH_WAIT_MS = int(os.environ.get("CHROME_RELAUNCH_WAIT_MS", "5000"))
CHROME_AUTO_LAUNCH = os.environ.get("CHROME_AUTO_LAUNCH", "false").lower() in {"1", "true", "yes", "on"}
CHROME_BASE_PORT_END = int(os.environ.get("CHROME_BASE_PORT_END", "3009"))
CHROME_STARTUP_RESET = os.environ.get("CHROME_STARTUP_RESET", "false").lower() in {"1", "true", "yes", "on"}
CHROME_STARTUP_KILL_WAIT_MS = int(os.environ.get("CHROME_STARTUP_KILL_WAIT_MS", "1500"))
TRACE_LOG_PATH = os.environ.get("INSTAGRAM_TRACE_LOG", os.path.join(os.path.dirname(__file__), "instagram-trace.log"))
_chrome_port_cycle = itertools.cycle(CHROME_DEBUG_PORTS)
_chrome_port_lock = asyncio.Lock()
_chrome_busy_ports: set[int] = set()
# In-flight request count per port. A port can serve up to its tab capacity
# concurrently (one request per managed tab), instead of one request total.
_port_inflight: dict[int, int] = {}
_tab_pool_lock = asyncio.Lock()
_playwright_manager = None


@dataclass
class WorkerSlot:
    tab_index: int
    page: Page


@dataclass
class WorkerPool:
    port: int
    playwright: object
    browser: Browser
    context: BrowserContext
    queue: asyncio.Queue
    slots: dict[int, WorkerSlot]


_worker_pools: dict[int, WorkerPool] = {}
_active_slots: dict[int, set[int]] = {port: set() for port in CHROME_DEBUG_PORTS}
_ephemeral_ports_in_use: set[int] = set()
_burst_launch_lock = asyncio.Lock()


def _is_persistent_port(port: int) -> bool:
    return port <= CHROME_BASE_PORT_END


def _port_capacity(port: int) -> int:
    # Persistent ports expose CHROME_TABS_PER_BROWSER managed tabs; ephemeral
    # burst ports are kept to one request at a time.
    return CHROME_TABS_PER_BROWSER if _is_persistent_port(port) else 1


def _prune_stale_busy_ports() -> None:
    stale_ports = {port for port in _chrome_busy_ports if not _chrome_debugging_available(port)}
    if stale_ports:
        _chrome_busy_ports.difference_update(stale_ports)
        _ephemeral_ports_in_use.difference_update(stale_ports)
        for port in stale_ports:
            _port_inflight.pop(port, None)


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


def _chrome_debugging_available(port: int) -> bool:
    try:
        with urllib.request.urlopen(f"http://localhost:{port}/json/version", timeout=2) as resp:
            return resp.status == 200
    except Exception:
        return False


def _chrome_profile_dir(port: int) -> str:
    return CHROME_PROFILE_DIR_TEMPLATE.format(port=port)


def _chrome_process_matches_port(cmdline: str, port: int) -> bool:
    profile_dir = _chrome_profile_dir(port)
    return f"--remote-debugging-port={port}" in cmdline or f"--user-data-dir={profile_dir}" in cmdline


async def _kill_managed_chrome_for_port(port: int) -> None:
    profile_dir = _chrome_profile_dir(port)
    try:
        proc = await asyncio.create_subprocess_exec(
            "pgrep", "-a", "-f", CHROME_BIN,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await proc.communicate()
    except Exception as e:
        print(f"[Chrome WorkerPool] Failed to inspect Chrome processes for port {port}: {e}")
        return

    pids: list[int] = []
    for line in (stdout or b"").decode(errors="ignore").splitlines():
        parts = line.strip().split(maxsplit=1)
        if len(parts) != 2:
            continue
        pid_text, cmdline = parts
        if _chrome_process_matches_port(cmdline, port):
            try:
                pids.append(int(pid_text))
            except ValueError:
                continue

    if not pids:
        return

    print(f"[Chrome WorkerPool] Killing managed Chrome for port {port}: pids={pids} profile={profile_dir}")
    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        except Exception as e:
            print(f"[Chrome WorkerPool] Failed SIGTERM for pid {pid} on port {port}: {e}")

    await asyncio.sleep(max(CHROME_STARTUP_KILL_WAIT_MS, 0) / 1000)

    for pid in pids:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            continue
        except Exception:
            continue
        try:
            os.kill(pid, signal.SIGKILL)
            print(f"[Chrome WorkerPool] Sent SIGKILL to stubborn Chrome pid {pid} on port {port}")
        except ProcessLookupError:
            pass
        except Exception as e:
            print(f"[Chrome WorkerPool] Failed SIGKILL for pid {pid} on port {port}: {e}")


async def _launch_chrome_for_port(port: int) -> bool:
    profile_dir = _chrome_profile_dir(port)
    os.makedirs(profile_dir, exist_ok=True)
    initial_url = TAB_WARMUP_URL or "about:blank"
    cmd = [
        CHROME_BIN,
        f"--remote-debugging-port={port}",
        f"--user-data-dir={profile_dir}",
        "--new-window",
        initial_url,
    ]
    try:
        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        print(f"[Chrome WorkerPool] Launched Chrome for port {port}: {' '.join(shlex.quote(part) for part in cmd)} pid={process.pid}")
    except Exception as e:
        print(f"[Chrome WorkerPool] Failed to launch Chrome for port {port}: {e}")
        return False

    for _ in range(max(1, CHROME_RELAUNCH_WAIT_MS // 250)):
        await asyncio.sleep(0.25)
        if _chrome_debugging_available(port):
            print(f"[Chrome WorkerPool] Chrome became available on port {port}")
            return True
    print(f"[Chrome WorkerPool] Chrome did not become available on port {port} after relaunch")
    return False


async def _launch_next_burst_port_if_needed() -> Optional[int]:
    async with _burst_launch_lock:
        _prune_stale_busy_ports()
        for port in CHROME_DEBUG_PORTS:
            if _is_persistent_port(port):
                continue
            if _chrome_debugging_available(port) or port in _chrome_busy_ports or port in _ephemeral_ports_in_use:
                continue
            launched = await _launch_chrome_for_port(port)
            if launched:
                _ephemeral_ports_in_use.add(port)
                print(f"[Chrome WorkerPool] Eager-launched burst port {port}")
                return port
    return None


async def acquire_chrome_port(forced_port: Optional[int] = None) -> Optional[int]:
    async with _chrome_port_lock:
        _prune_stale_busy_ports()
        if forced_port is not None:
            if not _chrome_debugging_available(forced_port):
                _chrome_busy_ports.discard(forced_port)
                _port_inflight.pop(forced_port, None)
                return None
            if _port_inflight.get(forced_port, 0) >= _port_capacity(forced_port):
                return None
            _port_inflight[forced_port] = _port_inflight.get(forced_port, 0) + 1
            _chrome_busy_ports.add(forced_port)
            if not _is_persistent_port(forced_port):
                _ephemeral_ports_in_use.add(forced_port)
            return forced_port
        for _ in range(len(CHROME_DEBUG_PORTS)):
            port = next(_chrome_port_cycle)
            if not _chrome_debugging_available(port):
                _chrome_busy_ports.discard(port)
                _port_inflight.pop(port, None)
                continue
            if _port_inflight.get(port, 0) >= _port_capacity(port):
                continue
            _port_inflight[port] = _port_inflight.get(port, 0) + 1
            _chrome_busy_ports.add(port)
            if not _is_persistent_port(port):
                _ephemeral_ports_in_use.add(port)
            return port

    launched_port = await _launch_next_burst_port_if_needed()
    if launched_port is not None:
        async with _chrome_port_lock:
            if _port_inflight.get(launched_port, 0) < _port_capacity(launched_port) and _chrome_debugging_available(launched_port):
                _port_inflight[launched_port] = _port_inflight.get(launched_port, 0) + 1
                _chrome_busy_ports.add(launched_port)
                _ephemeral_ports_in_use.add(launched_port)
                return launched_port
    return None


def release_chrome_port(port: Optional[int]) -> None:
    if port is None:
        return
    remaining = _port_inflight.get(port, 0) - 1
    if remaining > 0:
        _port_inflight[port] = remaining
    else:
        _port_inflight.pop(port, None)
        _chrome_busy_ports.discard(port)


async def _get_playwright_manager():
    global _playwright_manager
    if _playwright_manager is None:
        _playwright_manager = await async_playwright().start()
    return _playwright_manager


async def _find_or_create_worker_context(browser: Browser, port: int) -> Optional[BrowserContext]:
    try:
        context = browser.contexts[0] if browser.contexts else await browser.new_context()
        print(f"[Chrome WorkerPool] Using managed worker context on port {port}")
        return context
    except Exception as e:
        print(f"[Chrome WorkerPool] Failed to prepare worker context on port {port}: {e}")
        return None


async def _connect_browser_for_port(port: int) -> Optional[tuple[object, Browser, BrowserContext]]:
    try:
        playwright = await _get_playwright_manager()
        chrome_debug_url = f"http://localhost:{port}"
        browser = await playwright.chromium.connect_over_cdp(chrome_debug_url)
        try:
            setattr(browser, '_debug_port', port)
        except Exception:
            pass
        context = await _find_or_create_worker_context(browser, port)
        if context is None:
            try:
                await browser.close()
            except Exception:
                pass
            return None
        print(f"[Chrome WorkerPool] Connected to port {port}")
        return playwright, browser, context
    except Exception as e:
        print(f"[Chrome WorkerPool] Failed to connect on port {port}: {e}")
        return None


async def _create_worker_page(context: BrowserContext, port: int, tab_index: int) -> Optional[Page]:
    try:
        page = await context.new_page()
        try:
            await page.goto('about:blank', wait_until='domcontentloaded', timeout=5000)
        except Exception:
            pass
        print(f"[Chrome WorkerPool] Created worker tab {tab_index} on port {port}")
        return page
    except Exception as e:
        print(f"[Chrome WorkerPool] Failed to create worker tab {tab_index} on port {port}: {e}")
        return None


async def _invalidate_worker_pool(port: int) -> None:
    pool = _worker_pools.pop(port, None)
    if not pool:
        return
    try:
        await pool.browser.close()
    except Exception:
        pass
    print(f"[Chrome WorkerPool] Invalidated pool on port {port}")


async def _close_ephemeral_port_if_idle(port: int) -> None:
    if _is_persistent_port(port):
        return
    if port in _chrome_busy_ports:
        return
    if _active_slots.get(port):
        return
    await _invalidate_worker_pool(port)
    await _kill_managed_chrome_for_port(port)
    _ephemeral_ports_in_use.discard(port)
    print(f"[Chrome WorkerPool] Closed ephemeral port {port} after use")


async def _ensure_worker_pool(port: int) -> Optional[WorkerPool]:
    async with _tab_pool_lock:
        existing_pool = _worker_pools.get(port)
        if existing_pool is not None:
            try:
                if existing_pool.browser.is_connected() and _chrome_debugging_available(port):
                    return existing_pool
            except Exception:
                pass
            await _invalidate_worker_pool(port)

        if not _chrome_debugging_available(port):
            if not CHROME_AUTO_LAUNCH:
                return None
            relaunched = await _launch_chrome_for_port(port)
            if not relaunched:
                return None
            if not _is_persistent_port(port):
                _ephemeral_ports_in_use.add(port)

        connected = await _connect_browser_for_port(port)
        if not connected:
            return None
        playwright, browser, context = connected
        queue: asyncio.Queue = asyncio.Queue()
        slots: dict[int, WorkerSlot] = {}

        existing_pages = []
        for page in context.pages:
            try:
                if not page.is_closed():
                    existing_pages.append(page)
            except Exception:
                continue

        while len(existing_pages) > CHROME_TABS_PER_BROWSER:
            page_to_close = existing_pages.pop()
            try:
                await page_to_close.close()
            except Exception:
                pass

        while len(existing_pages) < CHROME_TABS_PER_BROWSER:
            page = await _create_worker_page(context, port, len(existing_pages) + 1)
            if page is None:
                try:
                    await browser.close()
                except Exception:
                    pass
                return None
            existing_pages.append(page)

        for idx, page in enumerate(existing_pages[:CHROME_TABS_PER_BROWSER], start=1):
            slot = WorkerSlot(tab_index=idx, page=page)
            slots[idx] = slot
            await queue.put(idx)
        print(f"[Chrome WorkerPool] Prepared exactly {CHROME_TABS_PER_BROWSER} managed tabs on port {port}")

        pool = WorkerPool(port=port, playwright=playwright, browser=browser, context=context, queue=queue, slots=slots)
        _worker_pools[port] = pool
        return pool


def _append_trace(message: str) -> None:
    try:
        with open(TRACE_LOG_PATH, "a", encoding="utf-8") as f:
            f.write(message + "\n")
    except Exception:
        pass


def _trace_prefix(username: Optional[str], request_id: Optional[str]) -> str:
    return f"[IG Trace] request_id={request_id or '-'} username={username or '-'}"


def _trace(username: Optional[str], request_id: Optional[str], message: str) -> None:
    line = f"{_trace_prefix(username, request_id)} {message}"
    print(line)
    _append_trace(line)


async def get_existing_chrome_connection(forced_port: Optional[int] = None, username: Optional[str] = None, request_id: Optional[str] = None) -> Tuple[Optional[object], Optional[Browser], Optional[int]]:
    if forced_port is not None:
        port = await acquire_chrome_port(forced_port=forced_port)
        if port is None:
            _trace(username, request_id, f"forced_port={forced_port} acquisition=failed")
            print(f"[Chrome WorkerPool] Forced port {forced_port} unavailable")
            return None, None, None
        pool = await _ensure_worker_pool(port)
        if pool is None:
            _trace(username, request_id, f"forced_port={forced_port} port={port} attach=failed")
            release_chrome_port(port)
            return None, None, None
        _trace(username, request_id, f"forced_port={forced_port} port={port} attach=ok")
        return pool.playwright, pool.browser, port

    attempted_ports: list[int] = []
    for _ in range(len(CHROME_DEBUG_PORTS)):
        port = await acquire_chrome_port()
        if port is None:
            _trace(username, request_id, f"acquisition=exhausted attempted={attempted_ports}")
            break
        attempted_ports.append(port)
        _trace(username, request_id, f"selected_port={port}")
        pool = await _ensure_worker_pool(port)
        if pool is not None:
            _trace(username, request_id, f"port={port} attach=ok")
            return pool.playwright, pool.browser, port
        _trace(username, request_id, f"port={port} attach=failed")
        release_chrome_port(port)

    print(f"[Chrome WorkerPool] No available Chrome debug ports in pool: {CHROME_DEBUG_PORTS}; attempted={attempted_ports}")
    return None, None, None


async def _recreate_worker_slot(pool: WorkerPool, tab_index: int) -> Optional[Page]:
    try:
        old_slot = pool.slots.get(tab_index)
        if old_slot is not None:
            try:
                await old_slot.page.close()
            except Exception:
                pass
        page = await _create_worker_page(pool.context, pool.port, tab_index)
        if page is None:
            return None
        pool.slots[tab_index] = WorkerSlot(tab_index=tab_index, page=page)
        print(f"[Chrome WorkerPool] Recreated worker tab {tab_index} on port {pool.port}")
        return page
    except Exception as e:
        print(f"[Chrome WorkerPool] Failed to recreate tab {tab_index} on port {pool.port}: {e}")
        return None


async def _acquire_browser_page(browser: Browser, port: int) -> Tuple[Optional[Page], Optional[WorkerPool], Optional[int]]:
    try:
        pool = await _ensure_worker_pool(port)
        if pool is None:
            return None, None, None
        tab_index = await pool.queue.get()
        slot = pool.slots.get(tab_index)
        if slot is None:
            page = await _recreate_worker_slot(pool, tab_index)
            if page is None:
                return None, pool, tab_index
            slot = pool.slots.get(tab_index)
        page = slot.page
        if page.is_closed():
            page = await _recreate_worker_slot(pool, tab_index)
            if page is None:
                return None, pool, tab_index
        _active_slots.setdefault(port, set()).add(tab_index)
        print(f"[Chrome WorkerPool] Acquired port {port} tab {tab_index} active={sorted(_active_slots.get(port, set()))} active_count={len(_active_slots.get(port, set()))}")
        return page, pool, tab_index
    except Exception as e:
        print(f"[Chrome WorkerPool] Could not acquire page on port {port}: {e}")
        return None, None, None


async def _release_browser_page(page: Optional[Page], pool: Optional[WorkerPool], tab_index: Optional[int]) -> None:
    if not pool or tab_index is None:
        return
    try:
        slot = pool.slots.get(tab_index)
        current_page = slot.page if slot else page
        if not pool.browser.is_connected() or not _chrome_debugging_available(pool.port):
            await _invalidate_worker_pool(pool.port)
            if CHROME_AUTO_LAUNCH:
                await _launch_chrome_for_port(pool.port)
        else:
            if current_page is None or current_page.is_closed():
                current_page = await _recreate_worker_slot(pool, tab_index)
            else:
                try:
                    await current_page.goto('about:blank', wait_until='domcontentloaded', timeout=5000)
                except Exception:
                    current_page = await _recreate_worker_slot(pool, tab_index)
            print(f"[Chrome WorkerPool] Releasing port {pool.port} tab {tab_index}")
    finally:
        _active_slots.setdefault(pool.port if pool else -1, set()).discard(tab_index)
        if pool:
            print(f"[Chrome WorkerPool] Released port {pool.port} tab {tab_index} active={sorted(_active_slots.get(pool.port, set()))} active_count={len(_active_slots.get(pool.port, set()))}")
            await pool.queue.put(tab_index)
            if not _is_persistent_port(pool.port):
                await _close_ephemeral_port_if_idle(pool.port)


def _extract_counts_from_body_text(body_text: str) -> Dict[str, int]:
    counts = {'followers': 0, 'following': 0, 'posts_count': 0}
    m = re.search(r'([\d.,]+\s*[KMB]?)\s+followers', body_text, re.IGNORECASE)
    if m:
        counts['followers'] = _parse_metric_text(m.group(1))
    m = re.search(r'([\d.,]+\s*[KMB]?)\s+following', body_text, re.IGNORECASE)
    if m:
        counts['following'] = _parse_metric_text(m.group(1))
    m = re.search(r'([\d.,]+\s*[KMB]?)\s+posts', body_text, re.IGNORECASE)
    if m:
        counts['posts_count'] = _parse_metric_text(m.group(1))
    return counts


async def _extract_dom_external_links(page: Page) -> list[dict]:
    try:
        for _ in range(4):
            links = await page.evaluate(r"""
                () => {
                    const clean = (value) => (value || '').replace(/\s+/g, ' ').trim();
                    const unwrapInstagramRedirect = (href) => {
                        try {
                            const url = new URL(href, window.location.origin);
                            if (url.hostname === 'l.instagram.com') {
                                const target = url.searchParams.get('u');
                                if (target) return decodeURIComponent(target);
                            }
                        } catch {}
                        return href;
                    };
                    const root = document.querySelector('header') || document.querySelector('main') || document.body;
                    const out = [];
                    const seen = new Set();
                    for (const a of Array.from(root.querySelectorAll('a[href]'))) {
                        const text = clean(a.innerText || a.textContent || '');
                        let href = unwrapInstagramRedirect(a.href || '');
                        if (!href || !/^https?:\/\//.test(href)) continue;
                        try {
                            const host = new URL(href).hostname.toLowerCase();
                            if (host.includes('instagram.com') || href.includes('facebook.com/help')) continue;
                        } catch {
                            continue;
                        }
                        if (seen.has(href)) continue;
                        seen.add(href);
                        out.push({ title: text || 'Link', url: href });
                    }
                    return out.slice(0, 20);
                }
            """)
            if isinstance(links, list) and links:
                return links
            try:
                await page.wait_for_timeout(1200)
            except Exception:
                break
        return []
    except Exception:
        return []


def _unwrap_instagram_redirect(url: str) -> str:
    if not url:
        return ''
    try:
        parsed = urllib.parse.urlparse(url)
        if parsed.hostname == 'l.instagram.com':
            target = urllib.parse.parse_qs(parsed.query).get('u', [''])[0]
            if target:
                return urllib.parse.unquote(target)
    except Exception:
        pass
    return url


def _extract_profile_bio_links(user: Dict) -> List[Dict]:
    links = []
    seen = set()
    if not isinstance(user, dict):
        return links

    for link in user.get('bio_links', []) or []:
        if not isinstance(link, dict):
            continue
        link_url = _unwrap_instagram_redirect(link.get('url') or link.get('lynx_url') or '')
        if not link_url or link_url in seen:
            continue
        seen.add(link_url)
        links.append({
            'title': link.get('title') or link.get('name') or 'Link',
            'url': link_url,
            'link_type': link.get('link_type'),
        })

    external_url = _unwrap_instagram_redirect(user.get('external_url') or user.get('external_url_linkshimmed') or '')
    if external_url and external_url not in seen:
        links.append({'title': 'Website', 'url': external_url, 'link_type': 'external'})

    return links


async def _extract_dom_profile(page: Page, username: str) -> Dict:
    profile_data = await page.evaluate(r"""
        () => {
            const clean = (value) => (value || '').replace(/\s+/g, ' ').trim();
            const unwrapInstagramRedirect = (href) => {
                try {
                    const url = new URL(href, window.location.origin);
                    if (url.hostname === 'l.instagram.com') {
                        const target = url.searchParams.get('u');
                        if (target) return decodeURIComponent(target);
                    }
                } catch {}
                return href;
            };
            const pathUsername = (window.location.pathname.split('/').filter(Boolean)[0] || '');
            const result = {
                username: pathUsername,
                name: '',
                bio: '',
                bio_links: [],
                followers: 0,
                following: 0,
                posts_count: 0,
                pic_url: '',
                is_private: false,
                verified: false,
                website: null,
                external_url: null,
                network_requests: [],
                recent_captions: [],
                hashtags: [],
                timeline_posts: [],
                visible_external_links: [],
                meta_debug: {}
            };

            const bodyText = document.body?.innerText || '';
            const header = document.querySelector('header') || document.querySelector('main');
            const meta = (prop, attr='property') => document.querySelector(`meta[${attr}="${prop}"]`)?.content || '';

            const ogTitle = clean(meta('og:title'));
            const ogDescription = clean(meta('og:description'));
            const ogImage = clean(meta('og:image'));
            const metaDescription = clean(meta('description', 'name'));

            result.meta_debug = {
                og_title: ogTitle,
                og_description: ogDescription,
                og_image: ogImage,
                meta_description: metaDescription,
                debug_visible_external_links: []
            };

            if (!result.pic_url && ogImage) result.pic_url = ogImage;

            const profileImg = document.querySelector('header img, img[alt*="profile" i], img[xlink\\:href], img[crossorigin="anonymous"]');
            if (profileImg && profileImg.src) result.pic_url = profileImg.src;

            result.is_private = /This account is private/i.test(bodyText);
            result.verified = !!(document.querySelector('svg[aria-label*="Verified"]') || document.querySelector('[aria-label*="Verified"]'));

            const countMatches = bodyText.match(/([\d.,]+\s*[KMB]?)\s+(posts|followers|following)/gi) || [];
            for (const match of countMatches) {
                const m = match.match(/([\d.,]+\s*[KMB]?)\s+(posts|followers|following)/i);
                if (!m) continue;
                const value = m[1];
                const label = m[2].toLowerCase();
                if (label === 'posts') result.posts_count = value;
                if (label === 'followers') result.followers = value;
                if (label === 'following') result.following = value;
            }

            if (!result.name && ogTitle) {
                const normalizedTitle = ogTitle.replace(/\(@[^)]+\)\s*•\s*Instagram.*$/i, '').replace(/•\s*Instagram.*$/i, '').trim();
                if (normalizedTitle && normalizedTitle.toLowerCase() !== 'instagram') {
                    result.name = normalizedTitle;
                }
            }

            if (!result.bio && ogDescription) {
                const cleanedOgDescription = ogDescription
                    .replace(/\s*on Instagram:.*$/i, '')
                    .replace(/^\d+[\d,\.]*\s+Followers,\s*\d+[\d,\.]*\s+Following,\s*\d+[\d,\.]*\s+Posts\s*-\s*/i, '')
                    .trim();
                if (cleanedOgDescription) {
                    result.bio = cleanedOgDescription;
                }
            }

            if (header) {
                const strongNameSelectors = [
                    'header section h1',
                    'header h1',
                    'main header h1',
                    'main h1'
                ];
                for (const selector of strongNameSelectors) {
                    const el = document.querySelector(selector);
                    const text = clean(el?.innerText || '');
                    if (text && text.toLowerCase() !== 'instagram' && text !== result.username && text !== `@${result.username}`) {
                        result.name = text;
                        break;
                    }
                }

                const blocks = Array.from(header.querySelectorAll('h1, h2, span, div, section'))
                    .map(el => clean(el.innerText || ''))
                    .filter(Boolean)
                    .filter(t => !/followers|following|posts/i.test(t));

                const uniqueBlocks = [];
                for (const block of blocks) {
                    if (!uniqueBlocks.includes(block)) uniqueBlocks.push(block);
                }

                const candidates = uniqueBlocks.filter(t => t.toLowerCase() !== 'instagram');
                if (!result.name) {
                    for (const text of candidates) {
                        if (text !== result.username && text !== `@${result.username}`) {
                            result.name = text;
                            break;
                        }
                    }
                }

                const bioCandidates = candidates
                    .filter(t => t !== result.name && t !== result.username && t !== `@${result.username}`)
                    .filter(t => t.length > 1)
                    .slice(0, 6);
                result.bio = bioCandidates.join(' ').slice(0, 500);
            }

            const bioRoot = document.querySelector('header') || document.querySelector('main');
            const seenLinks = new Set();
            if (bioRoot) {
                const links = bioRoot.querySelectorAll('a[href]');
                const visibleExternalTexts = [];
                for (const link of links) {
                    const href = link.href;
                    const text = clean(link.innerText || link.textContent || '');
                    if (!href) continue;
                    let finalHref = unwrapInstagramRedirect(href);
                    if (!/^https?:\/\//.test(finalHref)) continue;
                    try {
                        const host = new URL(finalHref).hostname.toLowerCase();
                        if ((host.includes('instagram.com') && host !== 'l.instagram.com') || finalHref.includes('facebook.com/help')) continue;
                    } catch {
                        continue;
                    }
                    if (text && /\.[A-Za-z]{2,}|\//.test(text) && !visibleExternalTexts.includes(text)) {
                        visibleExternalTexts.push(text);
                    }
                    result.meta_debug.debug_visible_external_links.push({ text: text || '', url: finalHref });
                    result.visible_external_links.push({ title: text || 'Link', url: finalHref });
                    if (seenLinks.has(finalHref)) continue;
                    seenLinks.add(finalHref);
                    result.bio_links.push({ title: text || 'Link', url: finalHref });
                    if (!result.external_url) {
                        result.external_url = finalHref;
                        result.website = finalHref;
                    }
                }
                if (visibleExternalTexts.length) {
                    const additions = visibleExternalTexts.filter(t => !result.bio.includes(t));
                    if (additions.length) {
                        result.bio = clean(`${result.bio} ${additions.join(' ')}`);
                    }
                }
            }

            const articleImgs = document.querySelectorAll('article img');
            for (const img of articleImgs) {
                const alt = clean(img.alt || '');
                const src = img.src || '';
                if (alt) {
                    result.recent_captions.push(alt.slice(0, 500));
                    const tags = alt.match(/#\w+/g) || [];
                    for (const t of tags) {
                        if (!result.hashtags.includes(t)) result.hashtags.push(t);
                    }
                }
                if (src) {
                    result.timeline_posts.push({
                        content_type: 'post',
                        caption_text: alt,
                        thumbnail_url: src,
                        hashtags: (alt.match(/#\w+/g) || []),
                        tagged_accounts: (alt.match(/@[A-Za-z0-9._]+/g) || []).map(x => x.slice(1))
                    });
                }
                if (result.timeline_posts.length >= 20) break;
            }

            return result;
        }
    """)

    body_text = await page.inner_text('body')
    if not profile_data.get('username'):
        profile_data['username'] = username

    counts = _extract_counts_from_body_text(body_text)
    profile_data['followers'] = _parse_metric_text(str(profile_data.get('followers') or '')) or counts['followers']
    profile_data['following'] = _parse_metric_text(str(profile_data.get('following') or '')) or counts['following']
    profile_data['posts_count'] = _parse_metric_text(str(profile_data.get('posts_count') or '')) or counts['posts_count']

    if profile_data.get('name', '').strip().lower() == 'instagram':
        profile_data['name'] = ''

    meta_debug = profile_data.get('meta_debug') or {}
    if not isinstance(meta_debug, dict):
        meta_debug = {}

    if not profile_data.get('name'):
        meta_title = (meta_debug.get('og_title') or '').strip()
        if meta_title:
            meta_title = re.sub(r'\s*\(@[^)]+\)\s*•\s*Instagram.*$', '', meta_title, flags=re.IGNORECASE).strip()
            meta_title = re.sub(r'\s*•\s*Instagram.*$', '', meta_title, flags=re.IGNORECASE).strip()
            if meta_title.lower() != 'instagram':
                profile_data['name'] = meta_title

    if not profile_data.get('username') or profile_data.get('username') == username:
        final_url = page.url or ''
        m = re.search(r'instagram\.com/([^/?#]+)/?', final_url)
        if m and m.group(1).lower() not in {'accounts', 'explore', 'p'}:
            profile_data['username'] = m.group(1)

    og_image = (meta_debug.get('og_image') or '').strip()
    if og_image:
        profile_data['pic_url'] = og_image

    bio_clean = re.sub(r'\s+', ' ', profile_data.get('bio', '') or '').strip()
    username_lc = (profile_data.get('username') or '').strip().lower()
    if bio_clean.lower() in {'instagram', username_lc, username.strip().lower()}:
        bio_clean = ''
    if bio_clean and profile_data.get('name'):
        repeated_name_pattern = re.escape(profile_data['name'].strip())
        bio_clean = re.sub(rf'^(?:{repeated_name_pattern}\s*)+', '', bio_clean, flags=re.IGNORECASE).strip()
    page_title_bio = bool(re.match(r'^See Instagram photos and videos from .+\(@[^)]+\)$', bio_clean, re.IGNORECASE))
    if page_title_bio:
        bio_clean = ''
    if not bio_clean:
        meta_description = (meta_debug.get('meta_description') or meta_debug.get('og_description') or '').strip()
        if meta_description:
            follower_match = re.search(r'([\d.,]+[KMB]?)\s+Followers', meta_description, re.IGNORECASE)
            following_match = re.search(r'([\d.,]+[KMB]?)\s+Following', meta_description, re.IGNORECASE)
            posts_match = re.search(r'([\d.,]+[KMB]?)\s+Posts', meta_description, re.IGNORECASE)
            if follower_match and not profile_data.get('followers'):
                profile_data['followers'] = _parse_metric_text(follower_match.group(1))
            if following_match and not profile_data.get('following'):
                profile_data['following'] = _parse_metric_text(following_match.group(1))
            if posts_match and not profile_data.get('posts_count'):
                profile_data['posts_count'] = _parse_metric_text(posts_match.group(1))
            actual_bio_match = re.search(r'on Instagram:\s*"([^"]+)"', meta_description, re.IGNORECASE)
            if actual_bio_match:
                bio_clean = actual_bio_match.group(1).strip()
            else:
                meta_description = re.sub(r'\s*on Instagram:.*$', '', meta_description, flags=re.IGNORECASE).strip()
                meta_description = re.sub(r'^\d+[\d,\.KMB]*\s+Followers,\s*\d+[\d,\.KMB]*\s+Following,\s*\d+[\d,\.KMB]*\s+Posts\s*-\s*', '', meta_description, flags=re.IGNORECASE).strip()
                bio_clean = meta_description
    profile_data['bio'] = bio_clean

    if not profile_data.get('name'):
        final_title = await page.title()
        cleaned_title = re.sub(r'\s*•\s*Instagram.*$', '', final_title or '', flags=re.IGNORECASE).strip()
        cleaned_title = re.sub(r'\s*\(@[^)]+\)\s*$', '', cleaned_title, flags=re.IGNORECASE).strip()
        if cleaned_title and cleaned_title.lower() != 'instagram':
            profile_data['name'] = cleaned_title

    return profile_data


async def extract_instagram_profile_from_existing_chrome(browser: Browser, username: str, port: Optional[int] = None, request_id: Optional[str] = None) -> Optional[Dict]:
    actual_port = port or getattr(browser, '_debug_port', CHROME_DEBUG_PORT)
    page, page_queue, tab_index = await _acquire_browser_page(browser, actual_port)
    if not page:
        _trace(username, request_id, f"port={actual_port} page_acquire=failed")
        return None
    _trace(username, request_id, f"port={actual_port} tab={tab_index} page_acquire=ok")

    network_data: Dict = {
        'profile_api': None,
        'graphql_profile': None,
        'timeline_media_edges': [],
        'timeline_end_cursor': None,
        'requests': [],
        'all_instagram_requests': [],
        'response_debug': [],
        'raw_response_bodies': [],
        'final_page_url': '',
        'final_page_title': '',
        'body_text_preview': '',
        'page_html_preview': '',
    }

    async def handle_response(response):
        try:
            url = response.url
            if 'instagram.com' not in url:
                return

            content_type = (response.headers or {}).get('content-type', '') if hasattr(response, 'headers') else ''
            status = response.status
            response_entry = {
                'url': url,
                'status': status,
                'content_type': content_type,
            }

            parsed_body = None
            raw_text = None
            if any(x in url for x in ['/api/v1/users/web_profile_info/', '/graphql/query', '/api/graphql/query']):
                try:
                    parsed_body = await response.json()
                except Exception:
                    try:
                        raw_text = await response.text()
                    except Exception:
                        raw_text = None

            if '/api/v1/users/web_profile_info/' in url:
                data = parsed_body if isinstance(parsed_body, dict) else {}
                network_data['profile_api'] = data or network_data['profile_api']
                network_data['response_debug'].append({
                    **response_entry,
                    'kind': 'profile_api',
                    'top_keys': list(data.keys())[:20] if isinstance(data, dict) else [],
                    'data_keys': list((data.get('data') or {}).keys())[:20] if isinstance(data, dict) and isinstance(data.get('data'), dict) else [],
                })
                network_data['raw_response_bodies'].append({
                    **response_entry,
                    'kind': 'profile_api',
                    'body_preview': json.dumps(data)[:4000] if data else (raw_text or '')[:4000],
                })
            elif '/graphql/query' in url or '/api/graphql/query' in url:
                data = parsed_body if isinstance(parsed_body, dict) else {}
                network_data['response_debug'].append({
                    **response_entry,
                    'kind': 'graphql',
                    'top_keys': list(data.keys())[:20] if isinstance(data, dict) else [],
                    'data_keys': list((data.get('data') or {}).keys())[:20] if isinstance(data, dict) and isinstance(data.get('data'), dict) else [],
                })
                network_data['raw_response_bodies'].append({
                    **response_entry,
                    'kind': 'graphql',
                    'body_preview': json.dumps(data)[:4000] if data else (raw_text or '')[:4000],
                })
                if 'data' in data and 'user' in data.get('data', {}):
                    user = data['data']['user']
                    network_data['graphql_profile'] = user
                    edges = user.get('edge_owner_to_timeline_media', {}).get('edges', [])
                    if edges:
                        network_data['timeline_media_edges'] = edges
                elif 'data' in data and 'xdt_api__v1__feed__user_timeline_graphql_connection' in data.get('data', {}):
                    conn = data['data']['xdt_api__v1__feed__user_timeline_graphql_connection'] or {}
                    edges = conn.get('edges', []) or conn.get('items', []) or []
                    page_info = conn.get('page_info', {}) or {}
                    if page_info.get('end_cursor'):
                        network_data['timeline_end_cursor'] = page_info.get('end_cursor')
                    if edges:
                        network_data['timeline_media_edges'] = edges
                elif 'items' in data and isinstance(data.get('items'), list):
                    network_data['timeline_media_edges'] = data.get('items', [])
            else:
                network_data['response_debug'].append({
                    **response_entry,
                    'kind': 'other',
                })
        except Exception:
            pass

    async def handle_request(request):
        try:
            url = request.url
            if 'instagram.com' in url:
                network_data['all_instagram_requests'].append(url)
                if '/api/' in url or '/graphql/' in url:
                    network_data['requests'].append(url)
        except Exception:
            pass

    page.on('response', handle_response)
    page.on('request', handle_request)

    try:
        url = f"https://www.instagram.com/{username}/"
        _trace(username, request_id, f"port={actual_port} tab={tab_index} navigation=start url={url}")
        print(f"[Chrome Existing] Navigating to {url} on port {actual_port} tab {tab_index}")
        await page.goto(url, wait_until='domcontentloaded', timeout=12000)
        await page.wait_for_timeout(1200)
        try:
            await page.wait_for_load_state('networkidle', timeout=2500)
        except Exception:
            pass

        visible_selectors = [
            'header',
            'main',
            'header img',
            'article',
            'main img',
            'svg[aria-label*="Verified"]'
        ]
        for selector in visible_selectors:
            try:
                await page.wait_for_selector(selector, state='visible', timeout=1200)
                break
            except Exception:
                continue

        try:
            unavailable_text = re.sub(r'\s+', ' ', await page.inner_text('body')).strip().lower()
        except Exception:
            unavailable_text = ''

        if any(marker in unavailable_text for marker in [
            "sorry, this page isn't available",
            "sorry, this page isn’t available",
            "the link you followed may be broken",
            "page isn't available",
            "page isn’t available",
        ]):
            return {
                'username': username,
                'name': '',
                'bio': '',
                'followers': 0,
                'following': 0,
                'posts_count': 0,
                'pic_url': '',
                'is_private': False,
                'website': None,
                'external_url': None,
                'bio_links': [],
                'music_tags': [],
                'recent_captions': [],
                'hashtags': [],
                'tagged_accounts': [],
                'location_mentions': [],
                'timeline_posts': [],
                'reels_posts': [],
                'tagged_posts': [],
                'tab_totals': {},
                'platform_data': {
                    'diagnostic': 'page_not_available',
                    'chrome_debug_port': getattr(page.context.browser, '_debug_port', None) if getattr(page.context, 'browser', None) else None,
                    'chrome_tab_index': tab_index,
                    'final_page_url': page.url or '',
                },
                'status': False,
                'data_source': 'unavailable',
            }

        try:
            profile_api_result = await page.evaluate(r"""
                async (username) => {
                    const response = await fetch(`/api/v1/users/web_profile_info/?username=${encodeURIComponent(username)}`, {
                        credentials: 'include',
                        headers: {'x-ig-app-id': '936619743392459'}
                    });
                    const text = await response.text();
                    let data = null;
                    try {
                        data = JSON.parse(text);
                    } catch {}
                    return {
                        url: response.url,
                        status: response.status,
                        content_type: response.headers.get('content-type') || '',
                        data,
                        body_preview: text.slice(0, 4000)
                    };
                }
            """, username)
            if isinstance(profile_api_result, dict):
                api_url = profile_api_result.get('url') or f"https://www.instagram.com/api/v1/users/web_profile_info/?username={username}"
                if api_url not in network_data['requests']:
                    network_data['requests'].append(api_url)
                data = profile_api_result.get('data') if isinstance(profile_api_result.get('data'), dict) else {}
                if data:
                    network_data['profile_api'] = data
                network_data['response_debug'].append({
                    'url': api_url,
                    'status': profile_api_result.get('status'),
                    'content_type': profile_api_result.get('content_type', ''),
                    'kind': 'profile_api_forced',
                    'top_keys': list(data.keys())[:20] if isinstance(data, dict) else [],
                    'data_keys': list((data.get('data') or {}).keys())[:20] if isinstance(data, dict) and isinstance(data.get('data'), dict) else [],
                })
                network_data['raw_response_bodies'].append({
                    'url': api_url,
                    'status': profile_api_result.get('status'),
                    'content_type': profile_api_result.get('content_type', ''),
                    'kind': 'profile_api_forced',
                    'body_preview': json.dumps(data)[:4000] if data else (profile_api_result.get('body_preview') or '')[:4000],
                })
        except Exception:
            pass

        await page.wait_for_timeout(700)
        try:
            await page.evaluate("window.scrollTo(0, document.body.scrollHeight * 0.25)")
            await page.wait_for_timeout(300)
            await page.evaluate("window.scrollTo(0, document.body.scrollHeight * 0.5)")
            await page.wait_for_timeout(300)
            await page.evaluate("window.scrollTo(0, document.body.scrollHeight * 0.75)")
            await page.wait_for_timeout(300)
            await page.evaluate("window.scrollTo(0, 0)")
            await page.wait_for_timeout(500)
        except Exception:
            pass

        graphql_user = network_data.get('graphql_profile')
        if not isinstance(graphql_user, dict):
            graphql_user = None
        timeline_edges = network_data.get('timeline_media_edges') or []
        if not isinstance(timeline_edges, list):
            timeline_edges = []

        profile_api_payload = network_data.get('profile_api') or {}
        if not isinstance(profile_api_payload, dict):
            profile_api_payload = {}
        profile_api_user = ((profile_api_payload.get('data') or {}).get('user') or {})
        if not isinstance(profile_api_user, dict):
            profile_api_user = {}
        try:
            network_data['final_page_url'] = page.url or ''
        except Exception:
            network_data['final_page_url'] = ''
        try:
            network_data['final_page_title'] = await page.title()
        except Exception:
            network_data['final_page_title'] = ''
        try:
            network_data['body_text_preview'] = re.sub(r'\s+', ' ', await page.inner_text('body')).strip()[:1000]
        except Exception:
            network_data['body_text_preview'] = ''
        try:
            full_page_html = await page.content()
            network_data['page_html_preview'] = full_page_html[:4000]
        except Exception:
            full_page_html = ''
            network_data['page_html_preview'] = ''
        dom_profile = await _extract_dom_profile(page, username)
        dom_header_links = await _extract_dom_external_links(page)
        html_visible_links = []
        if full_page_html:
            seen_html = set()
            for match in re.finditer(r'https://l\.instagram\.com/\?u=([^"\'&\s>]+)', full_page_html, re.IGNORECASE):
                try:
                    decoded = urllib.parse.unquote(match.group(1))
                except Exception:
                    decoded = match.group(1)
                if not decoded.startswith('http'):
                    continue
                if decoded in seen_html:
                    continue
                seen_html.add(decoded)
                html_visible_links.append({'title': 'Link', 'url': decoded})
            for match in re.finditer(r'https?://(?:creators\.)?rippl\.app/[A-Za-z0-9._/?=&%-]+', full_page_html, re.IGNORECASE):
                url = match.group(0)
                if url in seen_html:
                    continue
                seen_html.add(url)
                html_visible_links.append({'title': 'Link', 'url': url})
        merged_dom_links = []
        seen_dom_links = set()
        for link in (dom_header_links or []) + html_visible_links:
            if not isinstance(link, dict):
                continue
            url = link.get('url')
            if not url or url in seen_dom_links:
                continue
            seen_dom_links.add(url)
            merged_dom_links.append(link)
        if merged_dom_links:
            existing = dom_profile.get('bio_links') or []
            visible = dom_profile.get('visible_external_links') or []
            seen = {link.get('url') for link in existing if isinstance(link, dict)}
            seen_visible = {link.get('url') for link in visible if isinstance(link, dict)}
            for link in merged_dom_links:
                url = link.get('url')
                if url not in seen_visible:
                    seen_visible.add(url)
                    visible.append(link)
                if url in seen:
                    continue
                seen.add(url)
                existing.append(link)
            dom_profile['visible_external_links'] = visible
            dom_profile['bio_links'] = existing
            if not dom_profile.get('external_url') and existing:
                dom_profile['external_url'] = existing[0].get('url')
                dom_profile['website'] = existing[0].get('url')

        if graphql_user or timeline_edges:
            timeline_posts = []
            hashtags = set()
            recent_captions = []
            tagged_accounts = set()
            for edge in timeline_edges[:20]:
                if not isinstance(edge, dict):
                    continue
                node = edge.get('node', edge)
                if not isinstance(node, dict):
                    continue
                edge_media_to_caption = node.get('edge_media_to_caption') or {}
                if not isinstance(edge_media_to_caption, dict):
                    edge_media_to_caption = {}
                caption_edges = edge_media_to_caption.get('edges') or []
                first_caption_node = {}
                if caption_edges and isinstance(caption_edges[0], dict):
                    first_caption_node = caption_edges[0].get('node') or {}
                    if not isinstance(first_caption_node, dict):
                        first_caption_node = {}
                caption_obj = node.get('caption') or {}
                if not isinstance(caption_obj, dict):
                    caption_obj = {}
                caption_text = (
                    caption_obj.get('text', '')
                    or first_caption_node.get('text', '')
                )
                if caption_text:
                    recent_captions.append(caption_text)
                found_tags = re.findall(r'#\w+', caption_text)
                for t in found_tags:
                    hashtags.add(t)
                found_accounts = re.findall(r'@([A-Za-z0-9._]+)', caption_text)
                for a in found_accounts:
                    tagged_accounts.add(a)

                image_candidates = (((node.get('image_versions2') or {}).get('candidates')) or [])
                image_urls = [c.get('url') for c in image_candidates if c.get('url')]
                thumbnail_url = (
                    node.get('thumbnail_src')
                    or node.get('display_url', '')
                    or (image_urls[1] if len(image_urls) > 1 else (image_urls[0] if image_urls else ''))
                )
                video_versions = node.get('video_versions') or []
                video_url = video_versions[0].get('url') if video_versions else None
                media_type = node.get('media_type')
                product_type = node.get('product_type') or ''
                content_type = 'reel' if media_type == 2 or product_type == 'clips' else 'post'

                location_obj = node.get('location') or {}
                location = location_obj.get('name') or ''
                usertags_obj = node.get('usertags') or {}
                if not isinstance(usertags_obj, dict):
                    usertags_obj = {}
                usertags = usertags_obj.get('in') or []
                for tag in usertags:
                    if not isinstance(tag, dict):
                        continue
                    user = (tag.get('user') or {})
                    if not isinstance(user, dict):
                        user = {}
                    uname = user.get('username')
                    if uname and uname not in found_accounts:
                        found_accounts.append(uname)
                coauthor = ((node.get('coauthor_producers') or []) or [])
                for user in coauthor:
                    uname = user.get('username')
                    if uname and uname not in found_accounts:
                        found_accounts.append(uname)
                music_meta = []
                clips_metadata = node.get('clips_metadata') or {}
                if isinstance(clips_metadata, dict):
                    music_asset = ((clips_metadata.get('music_info') or {}).get('music_asset_info') or {})
                    music_name = music_asset.get('title')
                    artist_name = music_asset.get('display_artist')
                    if music_name:
                        music_meta.append({'title': music_name, 'artist': artist_name, 'audio_reference': music_asset.get('audio_cluster_id')})
                    else:
                        original_sound = clips_metadata.get('original_sound_info') or {}
                        original_title = original_sound.get('original_audio_title')
                        original_artist = ((original_sound.get('ig_artist') or {}).get('username'))
                        if original_title:
                            music_meta.append({'title': original_title, 'artist': original_artist, 'audio_reference': original_sound.get('audio_asset_id')})

                carousel_media = []
                for child in (node.get('carousel_media') or [])[:10]:
                    if not isinstance(child, dict):
                        continue
                    child_image_versions = child.get('image_versions2') or {}
                    if not isinstance(child_image_versions, dict):
                        child_image_versions = {}
                    child_images = (child_image_versions.get('candidates') or [])
                    child_videos = child.get('video_versions') or []
                    carousel_media.append({
                        'media_type': child.get('media_type'),
                        'image_url': next((c.get('url') for c in child_images if c.get('url')), None),
                        'video_url': child_videos[0].get('url') if child_videos else None,
                    })
                timeline_posts.append({
                    'content_id': node.get('id') or node.get('pk') or '',
                    'content_type': content_type,
                    'caption_text': caption_text,
                    'thumbnail_url': thumbnail_url,
                    'image_urls': image_urls[:10],
                    'hashtags': found_tags,
                    'tagged_accounts': found_accounts,
                    'tagged_places': [location] if location else [],
                    'music': music_meta,
                    'likes': node.get('like_count') or node.get('edge_liked_by', {}).get('count', 0),
                    'comments': node.get('comment_count') or node.get('edge_media_to_comment', {}).get('count', 0),
                    'views': node.get('view_count') or node.get('video_view_count'),
                    'taken_at': node.get('taken_at') or node.get('taken_at_timestamp'),
                    'url': f"https://www.instagram.com/p/{node.get('code')}/" if node.get('code') else '',
                    'video_url': video_url,
                    'video_dash_manifest': node.get('video_dash_manifest'),
                    'location_obj': location_obj,
                    'carousel_media': carousel_media,
                    'product_type': product_type,
                })

            graphql_user = graphql_user or {}
            followers = (
                profile_api_user.get('edge_followed_by', {}).get('count', 0)
                or graphql_user.get('edge_followed_by', {}).get('count', 0)
                or dom_profile.get('followers', 0)
            )
            following = (
                profile_api_user.get('edge_follow', {}).get('count', 0)
                or graphql_user.get('edge_follow', {}).get('count', 0)
                or dom_profile.get('following', 0)
            )
            posts_count = (
                profile_api_user.get('edge_owner_to_timeline_media', {}).get('count', 0)
                or graphql_user.get('edge_owner_to_timeline_media', {}).get('count', 0)
                or dom_profile.get('posts_count', 0)
                or len(timeline_posts)
            )
            pic_url = (
                profile_api_user.get('profile_pic_url_hd', '')
                or profile_api_user.get('profile_pic_url', '')
                or graphql_user.get('profile_pic_url_hd', '')
                or dom_profile.get('pic_url', '')
            )

            graph_bio_links = _extract_profile_bio_links(graphql_user)
            profile_api_bio_links = _extract_profile_bio_links(profile_api_user)
            merged_bio_links = []
            seen_bio_urls = set()
            for link in (dom_profile.get('bio_links') or []) + graph_bio_links + profile_api_bio_links:
                if not isinstance(link, dict):
                    continue
                link_url = link.get('url')
                if not link_url or link_url in seen_bio_urls:
                    continue
                seen_bio_urls.add(link_url)
                merged_bio_links.append(link)

            return {
                'username': profile_api_user.get('username', '') or graphql_user.get('username', '') or dom_profile.get('username', username) or username,
                'name': profile_api_user.get('full_name', '') or graphql_user.get('full_name', '') or dom_profile.get('name', ''),
                'bio': profile_api_user.get('biography', '') or graphql_user.get('biography', '') or dom_profile.get('bio', ''),
                'followers': followers,
                'following': following,
                'posts_count': posts_count,
                'reels_count': graphql_user.get('total_clips_count', 0),
                'pic_url': ((profile_api_user.get('hd_profile_pic_url_info') or {}).get('url')) or pic_url or ((graphql_user.get('hd_profile_pic_url_info') or {}).get('url')) or graphql_user.get('profile_pic_url') or dom_profile.get('pic_url', ''),
                'is_private': profile_api_user.get('is_private', False) if profile_api_user else graphql_user.get('is_private', False),
                'verified': profile_api_user.get('is_verified', False) if profile_api_user else (graphql_user.get('is_verified', False) if graphql_user else False),
                'website': graphql_user.get('external_url') or profile_api_user.get('external_url') or dom_profile.get('website'),
                'external_url': graphql_user.get('external_url') or profile_api_user.get('external_url') or dom_profile.get('external_url'),
                'bio_links': merged_bio_links or (dom_profile.get('bio_links') or []),
                'music_tags': [],
                'recent_captions': [c for c in recent_captions if c][:20],
                'hashtags': list(hashtags)[:30],
                'tagged_accounts': list(tagged_accounts)[:30],
                'location_mentions': [],
                'timeline_posts': timeline_posts,
                'reels_posts': [p for p in timeline_posts if p.get('content_type') == 'reel'],
                'tagged_posts': [],
                'tab_totals': {'posts': graphql_user.get('edge_owner_to_timeline_media', {}).get('count', 0)},
                'platform_data': {
                    'network_source': 'graphql_timeline' if timeline_edges and not network_data.get('graphql_profile') else 'graphql',
                    'chrome_debug_port': getattr(page.context.browser, '_debug_port', None) if getattr(page.context, 'browser', None) else None,
                    'debug_request_count': len(network_data['requests']),
                    'debug_request_samples': network_data['requests'][:20],
                    'debug_has_timeline_edges': bool(network_data.get('timeline_media_edges')),
                    'debug_response_samples': network_data['response_debug'][:20],
                    'debug_raw_response_bodies': network_data['raw_response_bodies'][:20],
                    'debug_first_timeline_node': (network_data.get('timeline_media_edges') or [{}])[0],
                    'debug_timeline_end_cursor': network_data.get('timeline_end_cursor'),
                    'final_page_url': network_data.get('final_page_url', ''),
                    'final_page_title': network_data.get('final_page_title', ''),
                },
                'network_requests': network_data['requests'][:50],
                'data_source': 'chrome_network',
            }

        if profile_api_user:
            profile_api_bio_links = _extract_profile_bio_links(profile_api_user)
            merged_bio_links = []
            seen_bio_urls = set()
            for link in (dom_profile.get('bio_links') or []) + profile_api_bio_links:
                if not isinstance(link, dict):
                    continue
                link_url = link.get('url')
                if not link_url or link_url in seen_bio_urls:
                    continue
                seen_bio_urls.add(link_url)
                merged_bio_links.append(link)
            return {
                'username': profile_api_user.get('username', username),
                'name': profile_api_user.get('full_name', '') or dom_profile.get('name', ''),
                'bio': profile_api_user.get('biography', '') or dom_profile.get('bio', ''),
                'followers': profile_api_user.get('edge_followed_by', {}).get('count', 0) or dom_profile.get('followers', 0),
                'following': profile_api_user.get('edge_follow', {}).get('count', 0) or dom_profile.get('following', 0),
                'posts_count': profile_api_user.get('edge_owner_to_timeline_media', {}).get('count', 0) or dom_profile.get('posts_count', 0),
                'pic_url': profile_api_user.get('profile_pic_url_hd', '') or dom_profile.get('pic_url', ''),
                'is_private': profile_api_user.get('is_private', False),
                'verified': profile_api_user.get('is_verified', False),
                'website': profile_api_user.get('external_url') or dom_profile.get('website'),
                'external_url': profile_api_user.get('external_url') or dom_profile.get('external_url'),
                'bio_links': merged_bio_links,
                'music_tags': [],
                'recent_captions': [],
                'hashtags': [],
                'tagged_accounts': [],
                'location_mentions': [],
                'timeline_posts': [],
                'reels_posts': [],
                'tagged_posts': [],
                'tab_totals': {},
                'platform_data': {
                    'network_source': 'profile_api',
                    'chrome_debug_port': getattr(page.context.browser, '_debug_port', None) if getattr(page.context, 'browser', None) else None,
                    'debug_request_count': len(network_data['requests']),
                    'debug_request_samples': network_data['requests'][:20],
                    'debug_has_timeline_edges': bool(network_data.get('timeline_media_edges')),
                    'debug_response_samples': network_data['response_debug'][:20],
                    'debug_raw_response_bodies': network_data['raw_response_bodies'][:20],
                    'final_page_url': network_data.get('final_page_url', ''),
                    'final_page_title': network_data.get('final_page_title', ''),
                },
                'network_requests': network_data['requests'][:50],
                'data_source': 'chrome_network',
            }

        body_preview = network_data.get('body_text_preview', '') or ''
        meta_debug = dom_profile.get('meta_debug', {}) if isinstance(dom_profile.get('meta_debug', {}), dict) else {}
        dom_profile['platform_data'] = {
            'network_source': 'dom_fallback',
            'chrome_debug_port': getattr(page.context.browser, '_debug_port', None) if getattr(page.context, 'browser', None) else None,
            'debug_request_count': len(network_data['requests']),
            'debug_request_samples': network_data['requests'][:50],
            'debug_all_instagram_requests': network_data['all_instagram_requests'][:100],
            'debug_has_timeline_edges': bool(network_data.get('timeline_media_edges')),
            'debug_response_samples': network_data['response_debug'][:20],
            'debug_raw_response_bodies': network_data['raw_response_bodies'][:20],
            'final_page_url': network_data.get('final_page_url', ''),
            'final_page_title': network_data.get('final_page_title', ''),
            'body_text_preview': body_preview,
            'page_html_preview': network_data.get('page_html_preview', ''),
            'meta_debug': meta_debug,
        }
        dom_profile['network_requests'] = network_data['requests'][:50]
        dom_profile['data_source'] = 'chrome_dom'

        has_dom_signal = any([
            dom_profile.get('name'),
            dom_profile.get('bio'),
            dom_profile.get('pic_url'),
            dom_profile.get('followers', 0),
            dom_profile.get('following', 0),
            dom_profile.get('posts_count', 0),
            meta_debug.get('og_title'),
            meta_debug.get('og_description'),
            meta_debug.get('og_image'),
            body_preview,
        ])
        if has_dom_signal:
            return dom_profile

        return {
            'username': username,
            'name': '',
            'bio': '',
            'followers': 0,
            'following': 0,
            'posts_count': 0,
            'pic_url': '',
            'is_private': False,
            'website': None,
            'external_url': None,
            'bio_links': [],
            'music_tags': [],
            'recent_captions': [],
            'hashtags': [],
            'tagged_accounts': [],
            'location_mentions': [],
            'timeline_posts': [],
            'reels_posts': [],
            'tagged_posts': [],
            'tab_totals': {},
            'platform_data': {
                **dom_profile['platform_data'],
                'diagnostic': 'dom_loaded_but_sparse',
            },
            'network_requests': network_data['requests'][:50],
            'data_source': 'unavailable',
        }

    except TargetClosedError:
        print('[Chrome Existing] Browser/page closed during extraction')
        return None
    except Exception as e:
        print(f'[Chrome Existing] Extraction failed: {e}')
        return {
            'username': username,
            'name': '',
            'bio': '',
            'followers': 0,
            'following': 0,
            'posts_count': 0,
            'pic_url': '',
            'is_private': False,
            'website': None,
            'external_url': None,
            'bio_links': [],
            'music_tags': [],
            'recent_captions': [],
            'hashtags': [],
            'tagged_accounts': [],
            'location_mentions': [],
            'timeline_posts': [],
            'reels_posts': [],
            'tagged_posts': [],
            'tab_totals': {},
            'platform_data': {
                'diagnostic': 'extractor_exception',
                'error': str(e),
            },
            'data_source': 'unavailable',
        }
    finally:
        try:
            page.remove_listener('response', handle_response)
            page.remove_listener('request', handle_request)
        except Exception:
            pass
        await _release_browser_page(page, page_queue, tab_index)


async def reset_and_prewarm_chrome_workers() -> None:
    print("[Chrome WorkerPool] Starting managed Chrome reset/prewarm")
    for port in CHROME_DEBUG_PORTS:
        await _invalidate_worker_pool(port)
    for port in CHROME_DEBUG_PORTS:
        if CHROME_STARTUP_RESET:
            await _kill_managed_chrome_for_port(port)
        await _launch_chrome_for_port(port)
    for port in CHROME_DEBUG_PORTS:
        try:
            await _ensure_worker_pool(port)
        except Exception as e:
            print(f"[Chrome WorkerPool] Prewarm failed on port {port}: {e}")
    print("[Chrome WorkerPool] Managed Chrome reset/prewarm complete")


async def quick_check_instagram_profile_chrome(username: str, forced_port: Optional[int] = None) -> Dict:
    request_id = uuid.uuid4().hex[:8]
    started_at = time.monotonic()
    browser = None
    port = None
    page = None
    page_queue = None
    tab_index = None
    normalized_username = username.strip().lstrip('@')
    _trace(normalized_username, request_id, f"quick_check start forced_port={forced_port}")
    try:
        _, browser, port = await get_existing_chrome_connection(forced_port=forced_port, username=normalized_username, request_id=request_id)
        if not browser:
            _trace(normalized_username, request_id, f"quick_check result=existing_browser_not_attachable elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
            return {
                'username': normalized_username,
                'valid': False,
                'status': False,
                'diagnostic': 'existing_browser_not_attachable',
                'chrome_debug_port': forced_port,
                'data_source': 'unavailable',
            }

        page, page_queue, tab_index = await _acquire_browser_page(browser, port)
        if not page:
            _trace(normalized_username, request_id, f"quick_check port={port} page_acquire=failed")
            return {
                'username': normalized_username,
                'valid': False,
                'status': False,
                'diagnostic': 'page_acquire_failed',
                'chrome_debug_port': port,
                'data_source': 'unavailable',
            }

        url = f"https://www.instagram.com/{normalized_username}/"
        _trace(normalized_username, request_id, f"quick_check port={port} tab={tab_index} navigation=start url={url}")
        await page.goto(url, wait_until='domcontentloaded', timeout=6000)
        await page.wait_for_timeout(500)

        final_url = page.url or ''
        title = ''
        body_text = ''
        try:
            title = await page.title()
        except Exception:
            title = ''
        try:
            body_text = re.sub(r'\s+', ' ', await page.inner_text('body')).strip().lower()
        except Exception:
            body_text = ''

        invalid_markers = [
            "sorry, this page isn't available",
            "sorry, this page isn’t available",
            "the link you followed may be broken",
            "page isn't available",
            "page isn’t available",
        ]
        is_invalid = any(marker in body_text for marker in invalid_markers)
        is_valid = not is_invalid and (
            f"/{normalized_username.lower()}/" in final_url.lower()
            or normalized_username.lower() in (title or '').lower()
            or 'instagram' in (title or '').lower()
        )
        diagnostic = 'page_not_available' if is_invalid else None
        elapsed_ms = int((time.monotonic() - started_at) * 1000)
        _trace(normalized_username, request_id, f"quick_check result={'valid' if is_valid else 'invalid'} diagnostic={diagnostic or '-'} port={port} elapsed_ms={elapsed_ms}")
        return {
            'username': normalized_username,
            'valid': is_valid,
            'status': is_valid,
            'diagnostic': diagnostic,
            'chrome_debug_port': port,
            'data_source': 'quick_check',
            'final_url': final_url,
            'title': title,
            'elapsed_ms': elapsed_ms,
        }
    except Exception as e:
        elapsed_ms = int((time.monotonic() - started_at) * 1000)
        _trace(normalized_username, request_id, f"quick_check result=exception error={str(e)} elapsed_ms={elapsed_ms}")
        return {
            'username': normalized_username,
            'valid': False,
            'status': False,
            'diagnostic': 'quick_check_exception',
            'error': str(e),
            'chrome_debug_port': port,
            'data_source': 'unavailable',
        }
    finally:
        await _release_browser_page(page, page_queue, tab_index)
        release_chrome_port(port)


async def fetch_linkedin_profile_chrome(username: str, forced_port: Optional[int] = None) -> Dict:
    request_id = uuid.uuid4().hex[:8]
    started_at = time.monotonic()
    browser = None
    port = None
    page = None
    page_queue = None
    tab_index = None
    normalized_username = username.strip().strip('/')
    _trace(normalized_username, request_id, f"linkedin start forced_port={forced_port}")
    try:
        _, browser, port = await get_existing_chrome_connection(forced_port=forced_port, username=normalized_username, request_id=request_id)
        if not browser:
            _trace(normalized_username, request_id, f"linkedin result=existing_browser_not_attachable elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
            return {
                'username': normalized_username,
                'name': normalized_username,
                'bio': '',
                'followers': None,
                'following': None,
                'posts_count': None,
                'pic_url': '',
                'is_private': False,
                'website': None,
                'external_url': f'https://www.linkedin.com/in/{normalized_username}',
                'bio_links': [],
                'music_tags': [],
                'recent_captions': [],
                'hashtags': [],
                'tagged_accounts': [],
                'location_mentions': [],
                'timeline_posts': [],
                'reels_posts': [],
                'tagged_posts': [],
                'tab_totals': {},
                'platform_data': {'diagnostic': 'existing_browser_not_attachable', 'source_url': f'https://www.linkedin.com/in/{normalized_username}'},
                'data_source': 'unavailable',
                'linkedin_current_role': {},
                'linkedin_experience': [],
                'linkedin_education': [],
                'linkedin_skills': [],
                'linkedin_featured': [],
                'linkedin_services': [],
                'linkedin_languages': [],
                'linkedin_interests': [],
                'linkedin_certifications': [],
            }

        page, page_queue, tab_index = await _acquire_browser_page(browser, port)
        if not page:
            _trace(normalized_username, request_id, f"linkedin port={port} page_acquire=failed")
            raise RuntimeError('linkedin_page_acquire_failed')

        url = f"https://www.linkedin.com/in/{normalized_username}/"
        _trace(normalized_username, request_id, f"linkedin port={port} tab={tab_index} navigation=start url={url}")
        await page.goto(url, wait_until='domcontentloaded', timeout=12000)
        await page.wait_for_timeout(1500)
        try:
            await page.wait_for_selector('main, section, h1, .top-card-layout, .pv-top-card', state='visible', timeout=3500)
        except Exception:
            pass

        try:
            last_height = 0
            for _ in range(12):
                current_height = await page.evaluate("document.body.scrollHeight")
                await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                await page.wait_for_timeout(600)
                new_height = await page.evaluate("document.body.scrollHeight")
                if new_height == current_height == last_height:
                    break
                last_height = new_height
            await page.evaluate("window.scrollTo(0, 0)")
            await page.wait_for_timeout(400)
        except Exception:
            pass

        page_html = ''
        try:
            page_html = await page.content()
        except Exception:
            page_html = ''

        dom_data = await page.evaluate(r"""
            () => {
                const clean = (value) => (value || '').replace(/\s+/g, ' ').trim();
                const textOf = (selectors) => {
                    for (const selector of selectors) {
                        const el = document.querySelector(selector);
                        const text = clean(el?.innerText || el?.textContent || '');
                        if (text) return text;
                    }
                    return '';
                };
                const attrOf = (selectors, attr) => {
                    for (const selector of selectors) {
                        const el = document.querySelector(selector);
                        const value = clean(el?.getAttribute?.(attr) || '');
                        if (value) return value;
                    }
                    return '';
                };
                const allTexts = (selectors) => {
                    const out = [];
                    for (const selector of selectors) {
                        document.querySelectorAll(selector).forEach((el) => {
                            const text = clean(el.innerText || el.textContent || '');
                            if (text && !out.includes(text)) out.push(text);
                        });
                    }
                    return out;
                };
                const allLinks = (selectors) => {
                    const out = [];
                    for (const selector of selectors) {
                        document.querySelectorAll(selector).forEach((el) => {
                            const href = clean(el.getAttribute('href') || '');
                            const text = clean(el.innerText || el.textContent || '');
                            if (href) out.push({ href, text });
                        });
                    }
                    return out;
                };
                const sectionByLabel = (labels) => {
                    const sections = Array.from(document.querySelectorAll('section'));
                    for (const section of sections) {
                        const heading = clean(section.querySelector('h2, h3, header, .pvs-header__title')?.innerText || '');
                        if (labels.some((label) => heading.toLowerCase().includes(label))) {
                            return clean(section.innerText || '');
                        }
                    }
                    return '';
                };
                const sectionItems = (labels) => {
                    const sections = Array.from(document.querySelectorAll('section'));
                    for (const section of sections) {
                        const heading = clean(section.querySelector('h2, h3, header, .pvs-header__title')?.innerText || '');
                        if (labels.some((label) => heading.toLowerCase().includes(label))) {
                            const items = [];
                            const candidates = section.querySelectorAll('li, .pvs-list__item--line-separated, .artdeco-list__item, .pvs-entity');
                            candidates.forEach((el) => {
                                const text = clean(el.innerText || el.textContent || '');
                                if (text && !items.includes(text)) items.push(text);
                            });
                            if (!items.length) {
                                const sectionText = clean(section.innerText || '');
                                if (sectionText) items.push(sectionText);
                            }
                            return items;
                        }
                    }
                    return [];
                };
                const topCardText = textOf(['.top-card-layout', '.pv-top-card', '.pv-text-details__left-panel']);
                const topCardLines = topCardText.split(/\n+/).map((x) => clean(x)).filter(Boolean);
                return {
                    title: clean(document.title || ''),
                    full_name: textOf(['h1', '.text-heading-xlarge', '.top-card-layout__title', '.pv-text-details__left-panel h1']),
                    headline: textOf(['.text-body-medium', '.top-card-layout__headline', '.top-card-layout__first-subline', '.pv-text-details__left-panel .text-body-medium']),
                    location: textOf(['.top-card-layout__first-subline .text-body-small', '.top-card__subline-item', '.top-card-layout__second-subline', '.pv-text-details__left-panel .text-body-small.inline']),
                    about: sectionByLabel(['about']),
                    experience_text: sectionByLabel(['experience']),
                    experience_items: sectionItems(['experience']),
                    education_text: sectionByLabel(['education']),
                    education_items: sectionItems(['education']),
                    certifications_text: sectionByLabel(['licenses', 'certifications']),
                    certification_items: sectionItems(['licenses', 'certifications']),
                    featured_text: sectionByLabel(['featured']),
                    featured_items: sectionItems(['featured']),
                    activity_text: sectionByLabel(['activity', 'posts']),
                    activity_items: sectionItems(['activity', 'posts']),
                    image_url: attrOf(['img.pv-top-card-profile-picture__image', '.top-card-layout__entity-image img', '.pv-top-card-profile-picture__image--show', 'img'], 'src'),
                    background_image_url: attrOf(['.profile-background-image img', '.top-card-layout__background-image img'], 'src'),
                    links: allLinks(['main a[href]', 'section a[href]']),
                    buttons: allTexts(['button', '[role="button"]']),
                    body_text: clean(document.body?.innerText || ''),
                    top_card_text: topCardText,
                    top_card_lines: topCardLines,
                };
            }
        """)

        body_text_lower = (dom_data.get('body_text') or '').lower()
        title_lower = (dom_data.get('title') or '').lower()
        if any(marker in body_text_lower for marker in ['sign in', 'join now', 'log in', 'linkedin helps you']) and not dom_data.get('full_name'):
            _trace(normalized_username, request_id, f"linkedin result=login_wall port={port} elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
            return {
                'username': normalized_username,
                'name': normalized_username,
                'bio': '',
                'followers': None,
                'following': None,
                'posts_count': None,
                'pic_url': '',
                'is_private': False,
                'website': None,
                'external_url': f'https://www.linkedin.com/in/{normalized_username}/',
                'bio_links': [],
                'music_tags': [],
                'recent_captions': [],
                'hashtags': [],
                'tagged_accounts': [],
                'location_mentions': [],
                'timeline_posts': [],
                'reels_posts': [],
                'tagged_posts': [],
                'tab_totals': {},
                'platform_data': {'diagnostic': 'linkedin_login_wall', 'source_url': url, 'chrome_debug_port': port, 'chrome_tab_index': tab_index},
                'data_source': 'unavailable',
                'linkedin_current_role': {},
                'linkedin_experience': [],
                'linkedin_education': [],
                'linkedin_skills': [],
                'linkedin_featured': [],
                'linkedin_services': [],
                'linkedin_languages': [],
                'linkedin_interests': [],
                'linkedin_certifications': [],
            }

        full_name = dom_data.get('full_name') or ''
        if not full_name and normalized_username.lower() not in title_lower:
            full_name = (dom_data.get('title') or '').replace('| LinkedIn', '').replace('| linkedin', '').strip()
        if full_name.lower().endswith(' linkedin'):
            full_name = re.sub(r'\s+linkedin$', '', full_name, flags=re.IGNORECASE).strip()
        if not full_name:
            full_name = normalized_username
        name_parts = [part for part in full_name.split() if part]
        headline_text = dom_data.get('headline') or ''
        top_card_text = dom_data.get('top_card_text') or ''
        top_card_parts = [part.strip() for part in top_card_text.split('·') if part.strip()]
        raw_top_card_lines = dom_data.get('top_card_lines') if isinstance(dom_data.get('top_card_lines'), list) else []
        top_card_lines = [line.strip() for line in raw_top_card_lines if isinstance(line, str) and line.strip()] or [line.strip() for line in re.split(r'\n+', top_card_text) if line.strip()]
        if not headline_text and len(top_card_lines) >= 2:
            candidate = top_card_lines[1]
            if candidate and candidate.lower() != full_name.lower():
                headline_text = candidate

        current_company = ''
        if len(top_card_parts) >= 2:
            current_company = top_card_parts[1]
        if not current_company and len(top_card_lines) >= 3:
            current_company = top_card_lines[2]

        about_text = (dom_data.get('about') or '').strip()
        top_card_summary = ''
        experience_text = (dom_data.get('experience_text') or '').strip()
        education_text = (dom_data.get('education_text') or '').strip()
        certifications_text = (dom_data.get('certifications_text') or '').strip()

        filtered_top_lines = []
        for line in top_card_lines:
            lower_line = line.lower()
            if full_name and lower_line == full_name.lower():
                continue
            if dom_data.get('location') and lower_line == str(dom_data.get('location')).lower():
                continue
            if 'connection' in lower_line or 'follower' in lower_line:
                continue
            if len(line) < 4:
                continue
            filtered_top_lines.append(line)
        if filtered_top_lines:
            top_card_summary = filtered_top_lines[0]

        if not about_text:
            body_lines = [line.strip() for line in re.split(r'\n+', dom_data.get('body_text') or '') if line.strip()]
            if 'About' in body_lines:
                idx = body_lines.index('About')
                about_candidates = []
                for line in body_lines[idx + 1:idx + 8]:
                    if line in {'Activity', 'Experience', 'Education', 'Licenses & certifications', 'Featured'}:
                        break
                    about_candidates.append(line)
                about_text = ' '.join(about_candidates).strip()
        if not about_text and top_card_summary:
            about_text = top_card_summary

        current_role = {
            'title': headline_text,
            'company': current_company,
            'employment_type': '',
            'location': dom_data.get('location') or '',
            'start_date': '',
            'end_date': '',
        }
        bio_links = []
        seen_urls = set()
        for link in dom_data.get('links', []) or []:
            if not isinstance(link, dict):
                continue
            href = (link.get('href') or '').strip()
            if not href or href in seen_urls:
                continue
            if href.startswith('/'): 
                href = f'https://www.linkedin.com{href}'
            seen_urls.add(href)
            if 'linkedin.com' in href and '/in/' in href:
                continue
            title = (link.get('text') or '').strip() or 'link'
            bio_links.append({'title': title, 'url': href})

        posts = []
        activity_text = (dom_data.get('activity_text') or '').strip()
        activity_chunks = []
        if isinstance(dom_data.get('activity_items'), list):
            for item_text in dom_data.get('activity_items'):
                cleaned_item = re.sub(r'\s+', ' ', item_text).strip()
                if cleaned_item and len(cleaned_item) > 40 and cleaned_item not in activity_chunks:
                    activity_chunks.append(cleaned_item)
        if activity_text:
            raw_chunks = re.split(r'(?=(?:' + re.escape(full_name) + r'\s+(?:Premium Profile\s+)?(?:1st|2nd|3rd\+|3rd\+)?))', activity_text, flags=re.IGNORECASE)
            for chunk in raw_chunks:
                cleaned_chunk = re.sub(r'\s+', ' ', chunk).strip()
                if len(cleaned_chunk) < 40:
                    continue
                if cleaned_chunk.lower() in {'activity', 'posts', 'comments', 'images'}:
                    continue
                activity_chunks.append(cleaned_chunk)
        if not activity_chunks and activity_text:
            sentences = re.split(r'(?<=\.)(?:\s+)', re.sub(r'\s+', ' ', activity_text))
            current = []
            for sentence in sentences:
                sentence = sentence.strip()
                if not sentence:
                    continue
                current.append(sentence)
                joined = ' '.join(current).strip()
                if len(joined) >= 500:
                    activity_chunks.append(joined)
                    current = []
            if current:
                activity_chunks.append(' '.join(current).strip())

        for idx, chunk in enumerate(activity_chunks[:latest_n if 'latest_n' in locals() else 5], start=1):
            cleaned_chunk = re.sub(r'^Activity\s+\d+[\d,]*\s+followers\s+Follow\s+Posts\s+Comments\s+Images\s*', '', chunk, flags=re.IGNORECASE).strip()
            cleaned_chunk = re.sub(r'\s+(?:Like|Comment|Repost|Send)(?:\s+|$).*$', '', cleaned_chunk, flags=re.IGNORECASE).strip()
            post_date_match = re.search(r'\b(\d+[smhdwoy]|\d+mo)\b', cleaned_chunk)
            post_date = post_date_match.group(1) if post_date_match else ''
            posts.append({
                'content_id': f'{normalized_username}-activity-{idx}',
                'content_type': 'linkedin_post',
                'title': cleaned_chunk[:120],
                'caption_text': cleaned_chunk,
                'thumbnail_url': '',
                'hashtags': re.findall(r'#\w+', cleaned_chunk),
                'tagged_accounts': re.findall(r'@([A-Za-z0-9._-]+)', cleaned_chunk),
                'tagged_places': [],
                'music': [],
                'likes': None,
                'comments': None,
                'views': None,
                'taken_at': post_date,
                'url': f'https://www.linkedin.com/in/{normalized_username}/recent-activity/all/',
                'duration': '',
            })

        featured_items = []
        featured_lines = [line.strip() for line in (dom_data.get('featured_text') or '').split('\n') if line.strip() and len(line.strip()) > 5]
        if isinstance(dom_data.get('featured_items'), list):
            for line in dom_data.get('featured_items'):
                cleaned_line = re.sub(r'\s+', ' ', line).strip()
                if cleaned_line and cleaned_line not in featured_lines:
                    featured_lines.append(cleaned_line)
        for line in featured_lines[:8]:
            featured_items.append({'title': line, 'type': 'featured', 'url': '', 'description': ''})

        experience_items = dom_data.get('experience_items') if isinstance(dom_data.get('experience_items'), list) else []
        education_items = dom_data.get('education_items') if isinstance(dom_data.get('education_items'), list) else []
        certification_items = dom_data.get('certification_items') if isinstance(dom_data.get('certification_items'), list) else []

        def parse_section_blocks(section_text: str, stop_labels: list[str]) -> list[str]:
            if not section_text:
                return []
            lines = [line.strip() for line in re.split(r'\n+', section_text) if line.strip()]
            if not lines:
                return []
            if lines and any(lines[0].lower() == label.lower() for label in stop_labels):
                lines = lines[1:]
            blocks = []
            current = []
            for line in lines:
                lower_line = line.lower()
                if any(lower_line == label.lower() for label in stop_labels):
                    break
                if current and (re.match(r'^[A-Z][A-Za-z0-9&,/().+\-\s]{2,}$', line) and len(line) < 120):
                    blocks.append('\n'.join(current).strip())
                    current = [line]
                else:
                    current.append(line)
            if current:
                blocks.append('\n'.join(current).strip())
            cleaned = []
            for block in blocks:
                block = block.strip()
                if not block:
                    continue
                if block.lower() in {label.lower() for label in stop_labels}:
                    continue
                if block not in cleaned:
                    cleaned.append(block)
            return cleaned

        def extract_body_section(body_text: str, start_label: str, stop_labels: list[str]) -> str:
            if not body_text:
                return ''
            lines = [line.strip() for line in re.split(r'\n+', body_text) if line.strip()]
            start_idx = None
            for idx, line in enumerate(lines):
                if line.lower() == start_label.lower():
                    start_idx = idx + 1
                    break
            if start_idx is None:
                return ''
            collected = []
            for line in lines[start_idx:]:
                if any(line.lower() == stop.lower() for stop in stop_labels):
                    break
                collected.append(line)
            return '\n'.join(collected).strip()

        body_text = dom_data.get('body_text') or ''
        if not experience_items:
            fallback_experience_text = experience_text or extract_body_section(body_text, 'Experience', ['Education', 'Licenses & certifications', 'Featured', 'Activity', 'Skills'])
            if fallback_experience_text:
                experience_items = parse_section_blocks(fallback_experience_text, ['Experience', 'Education', 'Licenses & certifications', 'Featured', 'Activity'])
        if not education_items:
            fallback_education_text = education_text or extract_body_section(body_text, 'Education', ['Licenses & certifications', 'Featured', 'Activity', 'Skills'])
            if fallback_education_text:
                education_items = parse_section_blocks(fallback_education_text, ['Education', 'Licenses & certifications', 'Featured', 'Activity'])
        if not certification_items:
            fallback_cert_text = certifications_text or extract_body_section(body_text, 'Licenses & certifications', ['Featured', 'Activity', 'Skills'])
            if fallback_cert_text:
                certification_items = parse_section_blocks(fallback_cert_text, ['Licenses & certifications', 'Featured', 'Activity'])

        linkedin_experience = []
        for item_text in experience_items[:12]:
            cleaned_item = re.sub(r'\s+', ' ', item_text).strip()
            if not cleaned_item:
                continue
            lines = [line.strip() for line in item_text.split('\n') if line.strip()]
            line_blob = ' '.join(lines)
            date_match = re.search(r'([A-Za-z]{3,9}\s+\d{4}|\d{4})\s*[-–]\s*(Present|[A-Za-z]{3,9}\s+\d{4}|\d{4})', line_blob)
            duration_match = re.search(r'(\d+\s+yrs?(?:\s+\d+\s+mos?)?|\d+\s+mos?)', line_blob)
            linkedin_experience.append({
                'title': lines[0] if lines else current_role['title'],
                'company': lines[1] if len(lines) > 1 else current_role['company'],
                'employment_type': '',
                'start_date': date_match.group(1) if date_match else '',
                'end_date': date_match.group(2) if date_match else '',
                'is_current': True if date_match and date_match.group(2).lower() == 'present' else None,
                'duration': duration_match.group(1) if duration_match else '',
                'location': lines[2] if len(lines) > 2 and ' · ' not in lines[2] else '',
                'description': cleaned_item,
            })

        linkedin_education = []
        for item_text in education_items[:8]:
            cleaned_item = re.sub(r'\s+', ' ', item_text).strip()
            if not cleaned_item:
                continue
            lines = [line.strip() for line in item_text.split('\n') if line.strip()]
            line_blob = ' '.join(lines)
            date_match = re.search(r'([A-Za-z]{3,9}\s+\d{4}|\d{4})\s*[-–]\s*(Present|[A-Za-z]{3,9}\s+\d{4}|\d{4})', line_blob)
            linkedin_education.append({
                'school': lines[0] if lines else '',
                'degree': lines[1] if len(lines) > 1 else '',
                'field_of_study': lines[2] if len(lines) > 2 else '',
                'start_date': date_match.group(1) if date_match else '',
                'end_date': date_match.group(2) if date_match else '',
                'grade': '',
                'activities': '',
                'description': cleaned_item,
            })

        linkedin_certifications = []
        for item_text in certification_items[:8]:
            cleaned_item = re.sub(r'\s+', ' ', item_text).strip()
            if not cleaned_item:
                continue
            lines = [line.strip() for line in item_text.split('\n') if line.strip()]
            line_blob = ' '.join(lines)
            issue_match = re.search(r'Issued\s+([A-Za-z]{3,9}\s+\d{4}|\d{4})', line_blob, re.IGNORECASE)
            linkedin_certifications.append({
                'name': lines[0] if lines else '',
                'issuing_organization': lines[1] if len(lines) > 1 else '',
                'issue_date': issue_match.group(1) if issue_match else '',
                'expiration_date': '',
                'credential_id': '',
                'credential_url': '',
                'description': cleaned_item,
            })

        result = {
            'username': normalized_username,
            'name': full_name,
            'bio': about_text or headline_text or '',
            'followers': None,
            'following': None,
            'posts_count': len(posts) if posts else None,
            'pic_url': dom_data.get('image_url') or '',
            'is_private': False,
            'website': bio_links[0]['url'] if bio_links else None,
            'external_url': f'https://www.linkedin.com/in/{normalized_username}/',
            'bio_links': bio_links,
            'music_tags': [],
            'recent_captions': [post['caption_text'] for post in posts if post.get('caption_text')],
            'hashtags': list(dict.fromkeys([h for post in posts for h in post.get('hashtags', [])]))[:50],
            'tagged_accounts': list(dict.fromkeys([m for post in posts for m in post.get('tagged_accounts', [])]))[:50],
            'location_mentions': [dom_data.get('location')] if dom_data.get('location') else [],
            'timeline_posts': posts,
            'reels_posts': [],
            'tagged_posts': [],
            'tab_totals': {},
            'platform_data': {
                'source_url': url,
                'headline_text': headline_text,
                'top_card_text': top_card_text,
                'top_card_summary': top_card_summary,
                'location_text': dom_data.get('location') or '',
                'body_text_preview': (dom_data.get('body_text') or '')[:4000],
                'html_preview': page_html[:12000],
                'chrome_debug_port': port,
                'chrome_tab_index': tab_index,
            },
            'data_source': 'linkedin_chrome',
            'linkedin_current_role': current_role,
            'linkedin_experience': linkedin_experience or ([{'title': current_role['title'], 'company': current_role['company'], 'employment_type': '', 'start_date': '', 'end_date': '', 'is_current': None, 'duration': '', 'location': current_role['location'], 'description': experience_text}] if (current_role['title'] or experience_text) else []),
            'linkedin_education': linkedin_education or ([{'school': '', 'degree': '', 'field_of_study': '', 'start_date': '', 'end_date': '', 'grade': '', 'activities': '', 'description': education_text}] if education_text else []),
            'linkedin_skills': [],
            'linkedin_featured': featured_items,
            'linkedin_services': [],
            'linkedin_languages': [],
            'linkedin_interests': [],
            'linkedin_certifications': linkedin_certifications or ([{'name': '', 'issuing_organization': '', 'issue_date': '', 'expiration_date': '', 'credential_id': '', 'credential_url': '', 'description': certifications_text}] if certifications_text else []),
        }
        _trace(normalized_username, request_id, f"linkedin result=ok port={port} elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
        return result
    except Exception as e:
        _trace(normalized_username, request_id, f"linkedin result=exception error={str(e)} elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
        return {
            'username': normalized_username,
            'name': normalized_username,
            'bio': '',
            'followers': None,
            'following': None,
            'posts_count': None,
            'pic_url': '',
            'is_private': False,
            'website': None,
            'external_url': f'https://www.linkedin.com/in/{normalized_username}/',
            'bio_links': [],
            'music_tags': [],
            'recent_captions': [],
            'hashtags': [],
            'tagged_accounts': [],
            'location_mentions': [],
            'timeline_posts': [],
            'reels_posts': [],
            'tagged_posts': [],
            'tab_totals': {},
            'platform_data': {'diagnostic': 'linkedin_browser_exception', 'error': str(e), 'source_url': f'https://www.linkedin.com/in/{normalized_username}/'},
            'data_source': 'unavailable',
            'linkedin_current_role': {},
            'linkedin_experience': [],
            'linkedin_education': [],
            'linkedin_skills': [],
            'linkedin_featured': [],
            'linkedin_services': [],
            'linkedin_languages': [],
            'linkedin_interests': [],
            'linkedin_certifications': [],
        }
    finally:
        await _release_browser_page(page, page_queue, tab_index)
        release_chrome_port(port)


def _normalize_instagram_username(username: str) -> str:
    raw = (username or '').strip().lstrip('@')
    raw = raw.split('?')[0].split('#')[0].strip()
    if 'profile picture' in raw.lower():
        raw = raw.split('profile picture', 1)[0].strip()
    match = re.search(r'([A-Za-z0-9._]{1,30})', raw)
    return match.group(1) if match else ''


async def fetch_ig_profile_chrome(username: str, forced_port: Optional[int] = None) -> Optional[Dict]:
    """Attach to existing logged-in Chrome only; do not launch a fresh browser."""
    username = _normalize_instagram_username(username)
    request_id = uuid.uuid4().hex[:8]
    started_at = time.monotonic()
    playwright = None
    browser = None
    port = None
    _trace(username or 'invalid', request_id, f"start forced_port={forced_port}")
    try:
        if not username:
            return {
                'username': '',
                'name': '',
                'bio': '',
                'followers': 0,
                'following': 0,
                'posts_count': 0,
                'pic_url': '',
                'is_private': False,
                'website': None,
                'external_url': None,
                'bio_links': [],
                'music_tags': [],
                'recent_captions': [],
                'hashtags': [],
                'tagged_accounts': [],
                'location_mentions': [],
                'timeline_posts': [],
                'reels_posts': [],
                'tagged_posts': [],
                'tab_totals': {},
                'platform_data': {
                    'diagnostic': 'invalid_username',
                    'chrome_debug_url': CHROME_DEBUG_URL,
                    'chrome_debug_ports': CHROME_DEBUG_PORTS,
                },
                'status': False,
                'data_source': 'unavailable',
            }
        playwright, browser, port = await get_existing_chrome_connection(forced_port=forced_port, username=username, request_id=request_id)
        if not browser:
            _trace(username, request_id, f"result=existing_browser_not_attachable elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
            return {
                'username': username,
                'name': '',
                'bio': '',
                'followers': 0,
                'following': 0,
                'posts_count': 0,
                'pic_url': '',
                'is_private': False,
                'website': None,
                'external_url': None,
                'bio_links': [],
                'music_tags': [],
                'recent_captions': [],
                'hashtags': [],
                'tagged_accounts': [],
                'location_mentions': [],
                'timeline_posts': [],
                'reels_posts': [],
                'tagged_posts': [],
                'tab_totals': {},
                'platform_data': {
                    'diagnostic': 'existing_browser_not_attachable',
                    'chrome_debug_url': CHROME_DEBUG_URL,
                    'chrome_debug_ports': CHROME_DEBUG_PORTS,
                },
                'status': False,
                'data_source': 'unavailable',
            }

        profile = await extract_instagram_profile_from_existing_chrome(browser, username, port=port, request_id=request_id)
        if isinstance(profile, dict):
            profile.setdefault('platform_data', {})
            if isinstance(profile['platform_data'], dict):
                profile['platform_data'].setdefault('chrome_debug_port', port)
            profile.setdefault('status', profile.get('data_source') != 'unavailable')
            diagnostic = ((profile.get('platform_data') or {}).get('diagnostic') or '') if isinstance(profile.get('platform_data'), dict) else ''
            _trace(username, request_id, f"result={profile.get('data_source')} diagnostic={diagnostic or '-'} port={port} elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
        else:
            _trace(username, request_id, f"result=none port={port} elapsed_ms={int((time.monotonic() - started_at) * 1000)}")
        return profile
    finally:
        release_chrome_port(port)


def fetch_ig_profile_chrome_sync(username: str, forced_port: Optional[int] = None) -> Optional[Dict]:
    try:
        return asyncio.run(fetch_ig_profile_chrome(username, forced_port=forced_port))
    except Exception as e:
        print(f"[Chrome Sync] Error: {e}")
        return None
