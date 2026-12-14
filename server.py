#!/usr/bin/env python3
"""
Shopify MCP Server — Full Admin API access via FastMCP.
Provides tools for managing products, orders, customers, collections,
inventory, fulfillments, navigation menus, pages, blogs/articles,
policies, markets, redirects, and theme assets through the Shopify
Admin REST + GraphQL API.

Token Management:
  - Uses client_credentials grant to auto-generate and refresh tokens
  - Set SHOPIFY_CLIENT_ID + SHOPIFY_CLIENT_SECRET (recommended for OAuth apps)
  - Falls back to static SHOPIFY_ACCESS_TOKEN if client credentials not set
"""
import json
import os
import re
import sys
import secrets
import logging
import time
import asyncio
from typing import Optional, List, Dict, Any
from enum import Enum
import httpx
from pydantic import BaseModel, Field, ConfigDict, field_validator
from mcp.server.fastmcp import FastMCP

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SHOPIFY_STORE        = os.environ.get("SHOPIFY_STORE", "")           # e.g. "my-store"
SHOPIFY_TOKEN        = os.environ.get("SHOPIFY_ACCESS_TOKEN", "")    # Static token (shpat_...)
SHOPIFY_CLIENT_ID    = os.environ.get("SHOPIFY_CLIENT_ID", "")
SHOPIFY_CLIENT_SECRET = os.environ.get("SHOPIFY_CLIENT_SECRET", "")
API_VERSION          = os.environ.get("SHOPIFY_API_VERSION", "2024-10")

# Refresh buffer: refresh token 30 minutes before expiry (only used with OAuth)
TOKEN_REFRESH_BUFFER = int(os.environ.get("TOKEN_REFRESH_BUFFER", "1800"))

_PATH_SECRET_EARLY = os.environ.get("MCP_PATH_SECRET", "").strip()


class _RedactingStream:
    """Wraps stdout/stderr so the path secret never reaches the log output, whatever
    wrote it: log records with non-str args, tracebacks, print(), warnings."""

    def __init__(self, inner):
        self._inner = inner

    def write(self, s):
        if _PATH_SECRET_EARLY and isinstance(s, str):
            s = s.replace(_PATH_SECRET_EARLY, "<secret>")
        return self._inner.write(s)

    def __getattr__(self, name):
        return getattr(self._inner, name)


if re.fullmatch(r"[A-Za-z0-9_-]{32,}", _PATH_SECRET_EARLY):
    sys.stdout = _RedactingStream(sys.stdout)
    sys.stderr = _RedactingStream(sys.stderr)
else:
    _PATH_SECRET_EARLY = ""

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("shopify_mcp")

PORT          = int(os.environ.get("PORT", "8000"))
MCP_TRANSPORT = os.environ.get("MCP_TRANSPORT", "streamable-http")

# ---------------------------------------------------------------------------
# Access: the MCP endpoint lives behind a secret path
#
# This server has full Admin API access to the store, so nothing may be reachable
# without a secret. claude.ai custom connectors cannot send a custom header, so the
# secret lives in the URL:
#
#   https://<host>/mcp/<MCP_PATH_SECRET>          Streamable HTTP
#   https://<host>/mcp/<MCP_PATH_SECRET>/sse      SSE (only when MCP_TRANSPORT=sse)
#
# Rules (same as the google-drive and reamaze MCP servers):
# - Every other path, and every wrong secret, gets a plain 404. Never a 401, a
#   WWW-Authenticate header or /.well-known/oauth-* documents: those make claude.ai
#   start OAuth client registration and the connector breaks.
# - No secret, or a weak one (under 32 URL-safe characters), means nothing is served.
#   The server fails closed; it never falls back to an open /mcp.
# - The secret is never logged.
# ---------------------------------------------------------------------------

MIN_SECRET_LENGTH = 32
_PATH_SECRET = os.environ.get("MCP_PATH_SECRET", "").strip()
SECRET_USABLE = bool(re.fullmatch(r"[A-Za-z0-9_-]{%d,}" % MIN_SECRET_LENGTH, _PATH_SECRET))

if SECRET_USABLE:
    MCP_HTTP_PATH = f"/mcp/{_PATH_SECRET}"
else:
    # Mount on a throwaway path nobody knows, so every request gets 404.
    MCP_HTTP_PATH = f"/mcp/{secrets.token_urlsafe(48)}"
    logger.error(
        "MCP_PATH_SECRET is missing or weaker than %d URL-safe characters (A-Z a-z 0-9 _ -). "
        "Every MCP route answers 404 until it is set in Railway -> Variables.",
        MIN_SECRET_LENGTH,
    )

def _redact(value: Any) -> Any:
    if isinstance(value, str):
        return value.replace(_PATH_SECRET, "<secret>")
    if isinstance(value, tuple):
        return tuple(_redact(v) for v in value)
    if isinstance(value, dict):
        return {k: _redact(v) for k, v in value.items()}
    return value


_base_record_factory = logging.getLogRecordFactory()


def _redacting_record_factory(*args, **kwargs) -> logging.LogRecord:
    # uvicorn logs every request line, path included. Strip the secret from every log
    # record at creation, so no handler or log config set up later can leak it.
    record = _base_record_factory(*args, **kwargs)
    if SECRET_USABLE:
        record.msg = _redact(record.msg)
        if record.args:
            record.args = _redact(record.args)
    return record


logging.setLogRecordFactory(_redacting_record_factory)

mcp = FastMCP(
    f"shopify_mcp_{SHOPIFY_STORE}",
    host="0.0.0.0",
    port=PORT,
    json_response=True,
    streamable_http_path=MCP_HTTP_PATH,
    sse_path=f"{MCP_HTTP_PATH}/sse",
    message_path=f"{MCP_HTTP_PATH}/messages/",
)


# ---------------------------------------------------------------------------
# Token Manager — handles automatic token lifecycle
# ---------------------------------------------------------------------------

class TokenManager:
    """
    Manages Shopify Admin API access tokens.

    Two modes:
      1. Static token  — set SHOPIFY_ACCESS_TOKEN (recommended for Custom Apps)
      2. OAuth / client_credentials — set SHOPIFY_CLIENT_ID + SHOPIFY_CLIENT_SECRET
         Enables auto-refresh before expiry and retry on 401.
    """

    def __init__(
        self,
        store: str,
        client_id: str,
        client_secret: str,
        static_token: str = "",
        refresh_buffer: int = 1800,
    ):
        self._store         = store
        self._client_id     = client_id
        self._client_secret = client_secret
        self._static_token  = static_token
        self._refresh_buffer = refresh_buffer

        self._access_token: str   = ""
        self._expires_at: float   = 0.0
        self._lock = asyncio.Lock()

        self._use_client_credentials = bool(client_id and client_secret)

        if self._use_client_credentials:
            logger.info("Token mode: client_credentials (auto-refresh enabled)")
        elif static_token:
            logger.info("Token mode: static SHOPIFY_ACCESS_TOKEN (no auto-refresh)")
            self._access_token = static_token
            self._expires_at   = float("inf")
        else:
            logger.warning(
                "No credentials configured. Set SHOPIFY_ACCESS_TOKEN or "
                "SHOPIFY_CLIENT_ID + SHOPIFY_CLIENT_SECRET."
            )

    @property
    def is_expired(self) -> bool:
        if not self._access_token:
            return True
        return time.time() >= (self._expires_at - self._refresh_buffer)

    async def get_token(self) -> str:
        if not self.is_expired:
            return self._access_token

        async with self._lock:
            if not self.is_expired:
                return self._access_token

            if self._use_client_credentials:
                await self._refresh_token()
            elif not self._access_token:
                raise RuntimeError(
                    "No valid token available. "
                    "Set SHOPIFY_ACCESS_TOKEN in your environment variables."
                )

        return self._access_token

    async def force_refresh(self) -> str:
        if not self._use_client_credentials:
            raise RuntimeError(
                "Cannot refresh — using a static token. "
                "Set SHOPIFY_CLIENT_ID + SHOPIFY_CLIENT_SECRET to enable auto-refresh."
            )
        async with self._lock:
            await self._refresh_token()
        return self._access_token

    async def _refresh_token(self) -> None:
        url = f"https://{self._store}.myshopify.com/admin/oauth/access_token"
        logger.info("Refreshing Shopify access token via client_credentials grant...")

        async with httpx.AsyncClient() as client:
            resp = await client.post(
                url,
                data={
                    "grant_type":    "client_credentials",
                    "client_id":     self._client_id,
                    "client_secret": self._client_secret,
                },
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                timeout=15.0,
            )

            if resp.status_code != 200:
                logger.error(f"Token refresh failed ({resp.status_code}): {resp.text[:500]}")
                raise RuntimeError(
                    f"Token refresh failed ({resp.status_code}). "
                    "Check SHOPIFY_CLIENT_ID and SHOPIFY_CLIENT_SECRET."
                )

            data               = resp.json()
            self._access_token = data["access_token"]
            expires_in         = data.get("expires_in", 86399)
            self._expires_at   = time.time() + expires_in

            scope         = data.get("scope", "")
            scope_preview = scope[:80] + "..." if len(scope) > 80 else scope
            logger.info(
                f"Token refreshed. Expires in {expires_in}s "
                f"({expires_in // 3600}h {(expires_in % 3600) // 60}m). "
                f"Scopes: {scope_preview}"
            )


# Global token manager
token_manager = TokenManager(
    store=SHOPIFY_STORE,
    client_id=SHOPIFY_CLIENT_ID,
    client_secret=SHOPIFY_CLIENT_SECRET,
    static_token=SHOPIFY_TOKEN,
    refresh_buffer=TOKEN_REFRESH_BUFFER,
)


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _base_url() -> str:
    return f"https://{SHOPIFY_STORE}.myshopify.com/admin/api/{API_VERSION}"


async def _headers() -> dict:
    token = await token_manager.get_token()
    return {
        "X-Shopify-Access-Token": token,
        "Content-Type": "application/json",
    }


async def _request(
    method: str,
    path: str,
    params: Optional[dict] = None,
    body:   Optional[dict] = None,
    _retried: bool = False,
) -> dict:
    """Central HTTP helper — every API call flows through here.
    Auto-retries once on 401 when using OAuth credentials.
    """
    if not SHOPIFY_STORE:
        raise RuntimeError(
            "Missing SHOPIFY_STORE environment variable. "
            "Set it before starting the server."
        )

    # Hold as draft: a write that makes a held product live is never sent (see HOLD AS DRAFT below).
    live_ids, live_unknown = _rest_live_targets(method, path, body, params)
    if live_ids or live_unknown:
        await _refuse_if_held(live_ids, live_unknown)

    url = f"{_base_url()}/{path}"
    MAX_429_RETRIES = 5

    async with httpx.AsyncClient() as client:
        for attempt in range(MAX_429_RETRIES + 1):
            headers = await _headers()
            resp = await client.request(
                method, url,
                headers=headers,
                params=params,
                json=body,
                timeout=30.0,
            )

            if resp.status_code == 401 and not _retried and token_manager._use_client_credentials:
                logger.warning("Got 401 — refreshing token and retrying...")
                await token_manager.force_refresh()
                return await _request(method, path, params=params, body=body, _retried=True)

            # REST is hard-capped (2/s; 4/s Plus). On 429, honour Retry-After and
            # retry instead of failing — lets concurrent bulk edits ride the limit.
            if resp.status_code == 429 and attempt < MAX_429_RETRIES:
                retry_after = resp.headers.get("Retry-After")
                wait = float(retry_after) if retry_after else 1.0 * (attempt + 1)
                logger.warning(f"REST 429 — waiting {wait:.1f}s (retry {attempt + 1}/{MAX_429_RETRIES})")
                await asyncio.sleep(wait)
                continue

            resp.raise_for_status()
            if resp.status_code == 204:
                return {}
            return resp.json()

    # Exhausted retries — surface the last 429 as an error.
    raise RuntimeError("Shopify REST rate limit: still 429 after retries")


async def _graphql(
    query: str,
    variables: Optional[dict] = None,
    _retried: bool = False,
) -> dict:
    """GraphQL helper — for APIs only available via Shopify GraphQL Admin API (e.g. menus)."""
    if not SHOPIFY_STORE:
        raise RuntimeError("Missing SHOPIFY_STORE environment variable.")

    # Hold as draft: a mutation that makes a held product live is never sent (see HOLD AS DRAFT below).
    live_ids, live_unknown = _graphql_live_targets(query, variables)
    if live_ids or live_unknown:
        await _refuse_if_held(live_ids, live_unknown)

    url = f"{_base_url()}/graphql.json"
    payload: Dict[str, Any] = {"query": query}
    if variables:
        payload["variables"] = variables
    MAX_RETRIES = 5

    async with httpx.AsyncClient() as client:
        for attempt in range(MAX_RETRIES + 1):
            headers = await _headers()
            resp = await client.post(url, headers=headers, json=payload, timeout=30.0)

            if resp.status_code == 401 and not _retried and token_manager._use_client_credentials:
                logger.warning("GraphQL 401 — refreshing token and retrying...")
                await token_manager.force_refresh()
                return await _graphql(query, variables=variables, _retried=True)

            if resp.status_code == 429 and attempt < MAX_RETRIES:
                retry_after = resp.headers.get("Retry-After")
                wait = float(retry_after) if retry_after else 1.0 * (attempt + 1)
                logger.warning(f"GraphQL HTTP 429 — waiting {wait:.1f}s")
                await asyncio.sleep(wait)
                continue

            resp.raise_for_status()
            data = resp.json()

            if "errors" in data:
                # Shopify returns GraphQL COST throttling as HTTP 200 + errors:THROTTLED
                # (not a 429). Wait for the cost bucket to refill, then retry.
                errs = data["errors"] if isinstance(data["errors"], list) else []
                throttled = any(
                    (isinstance(e, dict) and (e.get("extensions", {}).get("code") == "THROTTLED"
                     or "throttl" in str(e.get("message", "")).lower()))
                    for e in errs
                )
                if throttled and attempt < MAX_RETRIES:
                    cost = (data.get("extensions") or {}).get("cost") or {}
                    ts = cost.get("throttleStatus") or {}
                    need = cost.get("requestedQueryCost")
                    avail = ts.get("currentlyAvailable")
                    rate = ts.get("restoreRate") or 50
                    wait = 1.0 * (attempt + 1)
                    if isinstance(need, (int, float)) and isinstance(avail, (int, float)) and need > avail and rate > 0:
                        wait = min(6.0, (need - avail) / rate + 0.2)
                    logger.warning(f"GraphQL THROTTLED — waiting {wait:.1f}s")
                    await asyncio.sleep(wait)
                    continue
                raise RuntimeError(f"GraphQL errors: {json.dumps(data['errors'])}")

            return data.get("data", data)

    raise RuntimeError("GraphQL cost limit: still throttled after retries")


def _error(e: Exception) -> str:
    if isinstance(e, httpx.HTTPStatusError):
        status = e.response.status_code
        try:
            detail = e.response.json()
        except Exception:
            detail = e.response.text[:500]
        messages = {
            401: "Authentication failed — check your SHOPIFY_ACCESS_TOKEN (should start with shpat_).",
            403: "Permission denied — your token may be missing required API scopes.",
            404: "Resource not found — double-check the ID.",
            422: f"Validation error: {json.dumps(detail)}",
            429: "Rate-limited — wait a moment and retry.",
        }
        return messages.get(status, f"Shopify API error {status}: {json.dumps(detail)}")
    if isinstance(e, httpx.TimeoutException):
        return "Request timed out — try again."
    if isinstance(e, RuntimeError):
        return str(e)
    return f"Unexpected error: {type(e).__name__}: {e}"


def _fmt(data: Any) -> str:
    return json.dumps(data, indent=2, default=str)


# ---------------------------------------------------------------------------
# HOLD AS DRAFT (EcomTakeover, owner 13-12-2026: "Andere routes waarlangs een draft live kan gaan ook dichtzetten")
#
# A person can hold a draft product in the EcomTakeover app ("Hold as draft"): nothing may set it ACTIVE (or UNLISTED)
# or publish it to a sales channel until a person releases the hold in the app. The app refuses that in its own
# Shopify transport; this server talks to Shopify directly, so it asks the app itself.
#
# THE RULE. Before any write that can make a product live, this server reads the shop's open holds from the app
# (GET {ETO_APP_URL}/api/products/draft-holds/by-shop?shop=<SHOPIFY_STORE>, header X-Agent-Key: ETO_AGENT_KEY, the
# owner's read-only key). The proof of a hold is the product's own Shopify id in that list; nothing else holds.
#   - held: that write is refused (HELD_SENTENCE); nothing of it is sent.
#   - ETO_AGENT_KEY is NOT set on this service: the check is inactive (coordinator 14-12-2026: nothing may stop
#     until the owner has set the key). Logged at start and on every live-making write (INACTIVE_SENTENCE).
#   - the key IS set and the list cannot be read (the app down or slow, 401/403/5xx, a shop the key's account does not have, an
#     incomplete or malformed answer): ONLY writes that can make a product live are refused (fail closed). Every
#     other write (title, description, tags, prices, variants, images, SEO, status draft, status archived) never asks
#     the app and keeps working.
#   - a live-making write that does not name its product by id (productSet by handle, a bulk operation): refused when
#     the shop has any hold, or when the list cannot be read.
#   - a NEW product (REST POST products.json, productCreate, productSet without id): allowed, it cannot be held yet.
#   - bulk tools judge per product: the held ones are refused and listed (held_as_draft), the others go ahead.
# Asked in two places: the tools that make products live check first (a clean "NOT WRITTEN" before anything is sent),
# and _request / _graphql judge every request themselves (the floor: a path nobody listed is caught too).
# A good read is reused for HOLD_CACHE_SECONDS (<= 60 s), a failed one is remembered HOLD_FAIL_SECONDS and never as a
# pass. The key is never logged or put in an answer. ETO_DRAFT_HOLD_CHECK=off turns the check off for this one
# service (only for a store that is not in EcomTakeover at all); it is logged at start. At start the list is read once
# and the outcome logged (ok, or the reason), so a wrong key or store shows in the service log at once.
# ---------------------------------------------------------------------------

import re as _re_hold

ETO_APP_URL_DEFAULT = "https://www.ecomtakeover.com"
HOLD_CACHE_SECONDS = 30.0
HOLD_FAIL_SECONDS = 5.0
HOLD_READ_TIMEOUT = 8.0
HOLD_PATH = "/api/products/draft-holds/by-shop"

HELD_SENTENCE = "Held as draft in EcomTakeover: release the hold there first"
UNREADABLE_SENTENCE = "Not made live: the EcomTakeover hold as draft could not be checked"
NO_ID_SENTENCE = ("This store has products held as draft in EcomTakeover, and this write does not name the product by "
                  "its id, so it was not sent. Name the product by its id, or release the holds in EcomTakeover first")
INACTIVE_SENTENCE = "draft-hold check inactive: ETO_AGENT_KEY not set"
OTHER_WRITES_WORK = "Titles, descriptions, tags, prices, draft and archive still work; only making products live waits."

_LIVE_STATUSES = {"ACTIVE", "UNLISTED"}
_PRODUCT_GID = _re_hold.compile(r"gid://shopify/Product/(\d{1,20})")
# Mutation names are matched as words, never with a "(" after them: a comma, comment or newline may sit between
# the name and its arguments (reviewer 14-12-2026).
_STATUS_FIELDS = _re_hold.compile(r"\b(productUpdate|productSet|productCreate|productChangeStatus)\b")
_PUBLISH_FIELDS = _re_hold.compile(r"\b(publishablePublish|publishablePublishToCurrentChannel|productPublish)\b")
_DUPLICATE_FIELD = _re_hold.compile(r"\bproductDuplicate\b")
_PUBLICATION_UPDATE = _re_hold.compile(r"\bpublicationUpdate\b")
_BULK_FIELD = _re_hold.compile(r"\bbulkOperationRunMutation\b")
_LIVE_WORD = _re_hold.compile(r"\b(ACTIVE|UNLISTED)\b", _re_hold.IGNORECASE)
_NOT_PUBLISHED = {"", "false", "0", "null", "none"}
_BULK_LIVE = _re_hold.compile(r"\b(productUpdate|productSet|productCreate|productChangeStatus|productDuplicate|"
                              r"publishablePublish|publishablePublishToCurrentChannel|productPublish|publicationUpdate)\b")
_INLINE_NEW_STATUS = _re_hold.compile(r"\bnewStatus\s*:\s*([A-Za-z_]+)", _re_hold.IGNORECASE)
# A variable passed as a status: `status: $s`, `newStatus: $n` (read on the query with its strings and comments removed).
_STATUS_VAR_REF = _re_hold.compile(r"\b(?:status|newStatus)\s*:\s*\$([A-Za-z_][A-Za-z0-9_]*)", _re_hold.IGNORECASE)
_STATUS_KEYS = {"status", "newstatus"}


class DraftHoldRefused(RuntimeError):
    """A write that would make a product live was not sent: the product is held as draft, or the hold could not be
    checked. Its message is the whole answer (the _error helper passes a RuntimeError's text through)."""


class _HoldUnreadable(Exception):
    """The hold list could not be read; the text says why (never the key)."""


_hold_cache: Dict[str, Any] = {"held": None, "at": 0.0, "error": None, "err_at": 0.0}
_hold_lock: Optional[asyncio.Lock] = None


def _hold_check_on() -> bool:
    return os.environ.get("ETO_DRAFT_HOLD_CHECK", "on").strip().lower() not in ("off", "0", "false", "no")


def _hold_key_set() -> bool:
    return bool(os.environ.get("ETO_AGENT_KEY", "").strip())


def _shop_host() -> str:
    s = (SHOPIFY_STORE or "").strip().lower()
    s = _re_hold.sub(r"^https?://", "", s).split("/")[0]
    return s if "." in s else (f"{s}.myshopify.com" if s else "")


def _digits(v: Any) -> Optional[str]:
    s = str(v if v is not None else "").strip()
    m = _re_hold.fullmatch(r"gid://shopify/Product/(\d{1,20})", s)
    if m:
        return m.group(1)
    return s if _re_hold.fullmatch(r"\d{1,20}", s) else None


async def _fetch_hold_list() -> frozenset:
    """The shop's open holds as the app answers them (product ids). Raises _HoldUnreadable with the reason."""
    key = os.environ.get("ETO_AGENT_KEY", "").strip()
    url = (os.environ.get("ETO_APP_URL", "").strip() or ETO_APP_URL_DEFAULT).rstrip("/")
    if not key:
        raise _HoldUnreadable("ETO_AGENT_KEY is not set on this MCP server")
    host = _shop_host()
    if not host:
        raise _HoldUnreadable("SHOPIFY_STORE is not set")
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get(f"{url}{HOLD_PATH}", params={"shop": host},
                                    headers={"X-Agent-Key": key, "Accept": "application/json"},
                                    timeout=HOLD_READ_TIMEOUT)
    except httpx.TimeoutException:
        raise _HoldUnreadable("the app did not answer in time")
    except Exception as e:
        raise _HoldUnreadable(f"the app could not be reached ({type(e).__name__})")
    if resp.status_code == 401:
        raise _HoldUnreadable("the app refused ETO_AGENT_KEY (expired or revoked: make a new read key in the app)")
    if resp.status_code == 403:
        raise _HoldUnreadable("the app refused the read for this store (the key's account may not read its holds)")
    if resp.status_code != 200:
        raise _HoldUnreadable(f"the app answered HTTP {resp.status_code}")
    try:
        data = resp.json()
    except Exception:
        raise _HoldUnreadable("the app's answer was not JSON")
    if not isinstance(data, dict):
        raise _HoldUnreadable("the app's answer was not a hold list")
    if data.get("storeFound") is not True:
        raise _HoldUnreadable(f"{host} is not a store of the EcomTakeover account behind ETO_AGENT_KEY")
    if str(data.get("shop") or "").lower() != host:
        raise _HoldUnreadable("the app answered for another shop")
    if data.get("complete") is not True:
        raise _HoldUnreadable("the app's hold list was not complete")
    held = data.get("held")
    if not isinstance(held, list) or not all(isinstance(x, str) and _re_hold.fullmatch(r"\d{1,20}", x) for x in held):
        raise _HoldUnreadable("the app's hold list was malformed")
    return frozenset(held)


async def _held_now() -> frozenset:
    """The open holds, from the cache when a good read is younger than HOLD_CACHE_SECONDS. One read at a time (a bulk
    call of 100 products asks once). Raises _HoldUnreadable; a failure is never kept as a pass."""
    global _hold_lock
    c = _hold_cache

    def cached() -> Optional[frozenset]:
        now = time.monotonic()
        if c["held"] is not None and now - c["at"] < HOLD_CACHE_SECONDS:
            return c["held"]
        if c["error"] and now - c["err_at"] < HOLD_FAIL_SECONDS:
            raise _HoldUnreadable(c["error"])
        return None

    hit = cached()
    if hit is not None:
        return hit
    if _hold_lock is None:
        _hold_lock = asyncio.Lock()
    async with _hold_lock:
        hit = cached()
        if hit is not None:
            return hit
        try:
            held = await _fetch_hold_list()
        except _HoldUnreadable as e:
            c.update(held=None, error=str(e), err_at=time.monotonic())
            logger.warning(f"Draft-hold check: list not readable: {e}")
            raise
        except Exception as e:  # anything unforeseen is a failed read, never a pass
            why = f"the hold list could not be read ({type(e).__name__})"
            c.update(held=None, error=why, err_at=time.monotonic())
            logger.warning(f"Draft-hold check: {why}")
            raise _HoldUnreadable(why)
        c.update(held=held, at=time.monotonic(), error=None)
        return held


async def _refuse_if_held(product_ids: Any, unknown_target: bool = False) -> None:
    """Raise DraftHoldRefused when a write that makes these products live may not be sent."""
    ids = {d for d in (_digits(x) for x in (product_ids or [])) if d}
    if not ids and not unknown_target:
        return
    if not _hold_check_on():
        return
    if not _hold_key_set():
        what = ", ".join(sorted(ids, key=int)) if ids else "a product not named by id"
        logger.warning(f"{INACTIVE_SENTENCE}: a live-making write for {what} was sent without checking holds.")
        return
    try:
        held = await _held_now()
    except _HoldUnreadable as e:
        raise DraftHoldRefused(f"{UNREADABLE_SENTENCE} ({e}). Nothing in this write was sent. {OTHER_WRITES_WORK}")
    if unknown_target and held:
        raise DraftHoldRefused(f"{NO_ID_SENTENCE}.")
    hit = sorted(ids & held, key=int)
    if hit:
        raise DraftHoldRefused(f"{HELD_SENTENCE}: product {', '.join(hit)} was not made live "
                               f"(nothing in this write was sent).")


async def _hold_refusal(product_ids: Any) -> Optional[str]:
    """For a tool's own check before it writes: the refusal text, or None when the write may go."""
    try:
        await _refuse_if_held(product_ids)
    except DraftHoldRefused as e:
        return str(e)
    return None


def _strings(v: Any, out: list, seen: Optional[set] = None) -> list:
    """Every string anywhere in v (dict values, list items, any depth)."""
    seen = seen if seen is not None else set()
    if isinstance(v, str):
        out.append(v)
    elif isinstance(v, (dict, list)):
        if id(v) in seen:
            return out
        seen.add(id(v))
        for x in (v.values() if isinstance(v, dict) else v):
            _strings(x, out, seen)
    return out


def _gql_code_only(q: str) -> str:
    """The query with its string literals ("...", \"\"\"...\"\"\") and comments (# to the end of the line) blanked: what is
    left is GraphQL code, where a status is an enum word (an inline value or a variable's default). A title, a
    description or a comment that says ACTIVE is not a status (re-review 14-12-2026)."""
    out: list = []
    i, n = 0, len(q)
    while i < n:
        c = q[i]
        if q.startswith('"""', i):
            j = i + 3
            while j < n and not q.startswith('"""', j):
                j += 2 if q[j] == "\\" else 1
            i = j + 3
            out.append(" ")
        elif c == '"':
            j = i + 1
            while j < n and q[j] != '"' and q[j] != "\n":
                j += 2 if q[j] == "\\" else 1
            i = j + 1
            out.append(" ")
        elif c == "#":
            j = q.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
        else:
            out.append(c)
            i += 1
    return "".join(out)


def _status_live_in_variables(code: str, variables: Any) -> bool:
    """A live status in the variables: any string under a key named status / newStatus (any depth, any case), or a
    variable the query passes as a status (`status: $s`). Any other value (a tag, a title, a vendor, a metafield or
    option value) is not a status, whatever it says."""
    if _any_live_string(_keys_with(variables, _STATUS_KEYS, [])):
        return True
    if isinstance(variables, dict):
        for name in _STATUS_VAR_REF.findall(code):
            if name in variables and _any_live_string(variables[name]):
                return True
    return False


def _any_live_string(v: Any) -> bool:
    """Any string value anywhere in v equal to active / unlisted, whatever key it sits under."""
    return any(x.strip().upper() in _LIVE_STATUSES for x in _strings(v, []))


def _published_is_live(v: Any) -> bool:
    """REST `published`: anything but false / 0 / "" / null (and their spellings) makes the product live."""
    if v is None or v is False or v == 0:
        return False
    return str(v).strip().lower() not in _NOT_PUBLISHED


def _rest_live_targets(method: str, path: str, body: Any, params: Any = None) -> "tuple[set, bool]":
    """Which products a REST request makes live: PUT/POST products/{id}(.json) with a live status, a published value
    that is not false/0/""/null, or a published_at; PUT/POST product_listings/{id}(.json) (a channel publish). Read
    from the body, the body's "product", the params and the path's own query string. A POST graphql.json is judged as
    GraphQL. A create (POST products.json) makes a new product, which cannot be held."""
    m = str(method or "").upper()
    raw = str(path or "").strip()
    p, _, qs = raw.partition("?")
    p = p.strip("/")
    if m not in ("PUT", "POST", "PATCH"):
        return set(), False
    if _re_hold.search(r"(?:^|/)graphql(?:\.json)?$", p) and isinstance(body, dict):
        return _graphql_live_targets(str(body.get("query") or ""), body.get("variables"))
    listing = _re_hold.search(r"(?:^|/)product_listings/(\d{1,20})(?:\.json)?$", p)
    if listing:
        return {listing.group(1)}, False
    upd = _re_hold.search(r"(?:^|/)products/(\d{1,20})(?:\.json)?$", p)
    if not upd:
        return set(), False
    parts: list = []
    if isinstance(body, dict):
        parts += [body.get("product"), body]
    parts.append(params)
    if qs:
        from urllib.parse import parse_qsl
        parts.append(dict(parse_qsl(qs, keep_blank_values=True)))
    for part in parts:
        if not isinstance(part, dict):
            continue
        for k, v in part.items():
            key = str(k).strip().lower()
            if key == "status" and _any_live_string(v):
                return {upd.group(1)}, False
            if key == "published" and _published_is_live(v):
                return {upd.group(1)}, False
            if key == "published_at" and _published_is_live(v):
                return {upd.group(1)}, False
    return set(), False


def _keys_with(v: Any, names: set, out: list, seen: Optional[set] = None) -> list:
    """Every value under a key named in `names` (any depth, case-insensitive)."""
    seen = seen if seen is not None else set()
    if isinstance(v, (dict, list)):
        if id(v) in seen:
            return out
        seen.add(id(v))
    if isinstance(v, dict):
        for k, x in v.items():
            if str(k).lower() in names:
                out.append(x)
            _keys_with(x, names, out, seen)
    elif isinstance(v, list):
        for x in v:
            _keys_with(x, names, out, seen)
    return out


def _graphql_live_targets(query: str, variables: Any) -> "tuple[set, bool]":
    """Which products a GraphQL mutation makes live, and whether it makes live a product it does not name by id.
    A product mutation is live when ACTIVE/UNLISTED appears in the query's code (strings and comments removed, any
    case: an inline value, a variable's default), or a status value in the variables is active/unlisted (a key named
    status / newStatus at any depth, or a variable the query passes as `status: $s` / `newStatus: $n`). A tag, title,
    vendor, metafield or option value that says "active" is not a status (re-review 14-12-2026). Every Product id in
    the query or the variables counts."""
    q = str(query or "")
    if not _re_hold.search(r"\bmutation\b", q, _re_hold.IGNORECASE):
        return set(), False
    var_text = json.dumps(variables, default=str) if variables else ""
    ids = set(_PRODUCT_GID.findall(q)) | set(_PRODUCT_GID.findall(var_text))
    code = _gql_code_only(q)
    live_value = bool(_LIVE_WORD.search(code)) or _status_live_in_variables(code, variables)
    live = False
    creates_only = False
    if _PUBLISH_FIELDS.search(q):
        live = True
    if _PUBLICATION_UPDATE.search(q) and (_re_hold.search(r"publishablesToAdd", q, _re_hold.IGNORECASE)
                                          or _keys_with(variables, {"publishablestoadd"}, [])):
        live = True
    if _STATUS_FIELDS.search(code) and live_value:
        live = True
        # A create (productCreate, or productSet with neither a product id nor an identifier): a new product.
        names = set(m.group(1) for m in _STATUS_FIELDS.finditer(q))
        has_identifier = bool(_re_hold.search(r"identifier", q, _re_hold.IGNORECASE)
                              or _keys_with(variables, {"identifier"}, []))
        if not ids and not has_identifier and names <= {"productCreate", "productSet"}:
            creates_only = True
    if _DUPLICATE_FIELD.search(q):
        ns = [str(x).strip().upper() for x in _keys_with(variables, {"newstatus"}, []) if isinstance(x, str)]
        ns += [m.group(1).upper() for m in _INLINE_NEW_STATUS.finditer(code)]
        ns += [str(variables[v]).strip().upper() for v in _re_hold.findall(r"\bnewStatus\s*:\s*\$([A-Za-z_][A-Za-z0-9_]*)", code, _re_hold.IGNORECASE)
               if isinstance(variables, dict) and isinstance(variables.get(v), str)]
        if live_value or not ns or any(x not in ("DRAFT", "ARCHIVED") for x in ns):
            live = True
            creates_only = False
    unknown = False
    if _BULK_FIELD.search(q) and (_BULK_LIVE.search(var_text) or _BULK_LIVE.search(_BULK_FIELD.split(q, 1)[-1])):
        live, unknown, creates_only = True, True, False
    if not live or creates_only:
        return set(), False
    if not ids and _STATUS_FIELDS.search(q) and not unknown:
        # A live status for a product named some other way (productSet identifier: {handle}): unknown.
        unknown = True
    return ids, unknown


def _makes_live(status: Any, published_at: Any) -> bool:
    """A tool's own question: does this status / publish date make the product live?"""
    return (str(status or "").strip().upper() in _LIVE_STATUSES
            or (published_at is not None and str(published_at).strip() != ""))


def _hold_summary(failed: List[Dict[str, Any]]) -> Dict[str, Any]:
    """A bulk result's lists: every product refused because it is held, and every one not made live because the
    hold could not be checked (complete, not cut at 20 like errors)."""
    held = [r["product_id"] for r in failed if str(r.get("error", "")).startswith(HELD_SENTENCE)]
    unchecked = [r["product_id"] for r in failed if str(r.get("error", "")).startswith(UNREADABLE_SENTENCE)]
    out: Dict[str, Any] = {}
    if held:
        out["held_as_draft"] = held
    if unchecked:
        out["hold_not_checked"] = unchecked
    return out


# ---------------------------------------------------------------------------
# VARIANT WRITES: never report success without a read-back
#
# Shopify's REST product endpoint returns at most 100 variants and refuses to
# write a product with more than 100. A tool that falls back to GraphQL for such
# a product may only say "done" for what it really wrote and read back
# (7-12-2026: shopify_update_product on a 100+ variant product answered success,
# dropped the title, description, option names and option values it was sent, and
# wrote nothing). Rules:
#   - every key a caller sends is either written or refused: never dropped;
#   - productVariantsBulkUpdate runs in chunks of VARIANT_BULK_CHUNK;
#   - after writing, every variant is read back and compared; a difference, or a
#     chunk that failed after others were written, is an error that says what
#     was and was not written.
# ---------------------------------------------------------------------------

REST_VARIANT_LIMIT = 100
VARIANT_BULK_CHUNK = 250

# Variant keys productVariantsBulkUpdate can write, by either spelling (REST snake_case or GraphQL camelCase).
_VARIANT_KEY_TO_GQL = {
    "price": "price",
    "compare_at_price": "compareAtPrice", "compareAtPrice": "compareAtPrice",
    "sku": "sku", "barcode": "barcode", "taxable": "taxable",
    "inventory_policy": "inventoryPolicy", "inventoryPolicy": "inventoryPolicy",
}

_PVBU_MUTATION = """
mutation productVariantsBulkUpdate($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
  productVariantsBulkUpdate(productId: $productId, variants: $variants) {
    product { id title }
    productVariants { id }
    userErrors { field message }
  }
}
"""

_VARIANT_READ_QUERY = """
query variantsReadBack($ids: [ID!]!) {
  nodes(ids: $ids) {
    ... on ProductVariant { id price compareAtPrice sku barcode taxable inventoryPolicy product { id } media(first: 1) { nodes { id } } }
  }
}
"""


class VariantWriteError(RuntimeError):
    """A variant write that did not (fully) land. The message says what was written and what was not."""


def _variant_gid(vid: Any) -> str:
    return f"gid://shopify/ProductVariant/{vid}"


def _variant_inputs(variants: List[Dict[str, Any]], zero_compare_clears: bool = False) -> "tuple[List[Dict[str, Any]], List[str]]":
    """Caller variant dicts -> ProductVariantsBulkInput, plus every key that cannot be written (never dropped).

    zero_compare_clears: a REST-style compare_at_price of "0.00"/0 means "no compare-at" (shopify_update_product's
    old fallback did the same)."""
    inputs: List[Dict[str, Any]] = []
    problems: List[str] = []
    seen: set = set()
    for i, v in enumerate(variants or []):
        if not isinstance(v, dict):
            problems.append(f"variants[{i}] is not an object")
            continue
        vid = v.get("id")
        if vid is None or not str(vid).strip().isdigit():
            problems.append(f"variants[{i}] has no numeric id")
            continue
        vid = int(str(vid).strip())
        if vid in seen:
            problems.append(f"variant {vid} is listed twice")
            continue
        seen.add(vid)
        entry: Dict[str, Any] = {"id": _variant_gid(vid)}
        for key, val in v.items():
            if key == "id":
                continue
            g = _VARIANT_KEY_TO_GQL.get(key)
            if g is None:
                problems.append(f"variant {vid}: {key}")
                continue
            if g == "price":
                if val is None or str(val).strip() == "":
                    problems.append(f"variant {vid}: price is empty")
                    continue
                val = str(val)
            elif g == "compareAtPrice":
                if val is None or val == "" or (zero_compare_clears and val in ("0.00", "0", 0, 0.0)):
                    val = None
                else:
                    val = str(val)
            elif g == "inventoryPolicy" and isinstance(val, str):
                val = val.upper()
            elif g in ("sku", "barcode") and val is not None:
                val = str(val)
            entry[g] = val
        if len(entry) == 1:
            problems.append(f"variant {vid}: nothing to write")
            continue
        inputs.append(entry)
    return inputs, problems


def _money_equal(want: Any, got: Any) -> bool:
    """Two money values (strings or numbers) equal to the cent; None and 0 both mean "none" for a compare-at."""
    def num(x: Any) -> Optional[float]:
        if x is None or x == "":
            return None
        try:
            return round(float(x), 2)
        except (TypeError, ValueError):
            return None
    a, b = num(want), num(got)
    if a in (None, 0.0) and b in (None, 0.0):
        return True
    return a is not None and b is not None and abs(a - b) < 0.005


def _variant_differences(want: Dict[str, Any], got: Optional[Dict[str, Any]], product_gid: str) -> List[str]:
    if not got or not got.get("id"):
        return ["not found on read-back"]
    if ((got.get("product") or {}).get("id")) != product_gid:
        return ["belongs to another product"]
    out = []
    for key, val in want.items():
        if key == "id":
            continue
        have = got.get(key)
        if key in ("price", "compareAtPrice"):
            ok = _money_equal(val, have)
        elif key == "inventoryPolicy":
            ok = str(val or "").upper() == str(have or "").upper()
        elif key in ("sku", "barcode"):
            ok = (val or "") == (have or "")
        elif key == "mediaId":
            have = next(iter(((got.get("media") or {}).get("nodes") or [])), {}).get("id")
            ok = val == have
        else:
            ok = val == have
        if not ok:
            out.append(f"{key} is {have!r}, sent {val!r}")
    return out


async def _read_back_variants(product_id: int, inputs: List[Dict[str, Any]]) -> List[str]:
    """Read every written variant back (nodes, VARIANT_BULK_CHUNK per query) and list what differs from what was sent."""
    product_gid = f"gid://shopify/Product/{product_id}"
    found: Dict[str, Dict[str, Any]] = {}
    ids = [e["id"] for e in inputs]
    for i in range(0, len(ids), VARIANT_BULK_CHUNK):
        d = await _graphql(_VARIANT_READ_QUERY, variables={"ids": ids[i:i + VARIANT_BULK_CHUNK]})
        for n in d.get("nodes") or []:
            if isinstance(n, dict) and n.get("id"):
                found[n["id"]] = n
    diffs = []
    for e in inputs:
        for d in _variant_differences(e, found.get(e["id"]), product_gid):
            diffs.append(f"{e['id'].rsplit('/', 1)[-1]}: {d}")
    return diffs


async def _chunk_landed(product_id: int, chunk: List[Dict[str, Any]]) -> Optional[int]:
    """How many variants of one chunk read back with the values that were sent (None: the read-back failed)."""
    try:
        diffs = await _read_back_variants(product_id, chunk)
    except Exception as e:
        logger.warning(f"read-back of a failed chunk on product {product_id} failed: {e}")
        return None
    off = {d.split(":", 1)[0] for d in diffs}
    return sum(1 for e in chunk if e["id"].rsplit("/", 1)[-1] not in off)


async def _write_variants_verified(product_id: int, inputs: List[Dict[str, Any]]) -> Dict[str, Any]:
    """productVariantsBulkUpdate in chunks of VARIANT_BULK_CHUNK, then a read-back of every variant.

    Raises VariantWriteError when a chunk fails (saying how many variants show the new values, as read back; a
    count is never taken from Shopify's confirmation alone) or when the read-back differs from what was sent. A chunk whose call failed in transit (time-out, 5xx, a short confirmation)
    may still have landed, so it is read back before anything is said: all its variants show the new values -> it
    counts as written and the run goes on; none -> not written; some -> partly; the read-back fails -> UNKNOWN."""
    product_gid = f"gid://shopify/Product/{product_id}"
    chunks = [inputs[i:i + VARIANT_BULK_CHUNK] for i in range(0, len(inputs), VARIANT_BULK_CHUNK)]
    written = 0
    recovered: List[int] = []

    async def stop(n: int, why: str, landed: Optional[int]) -> VariantWriteError:
        """The failure message. Every count in it comes from a read-back, never from Shopify's confirmation alone:
        a chunk Shopify confirmed may still have stored nothing, so the chunks before the failed one are read back
        here too. A read-back that fails makes the answer UNKNOWN."""
        size = len(chunks[n - 1])
        earlier: Optional[int] = 0
        parts = []
        if written:
            earlier = await _chunk_landed(product_id, inputs[:written])
            if earlier is None:
                parts.append(f"chunks 1-{n - 1} ({written} variants): Shopify confirmed them, NOT read back (the "
                             f"read-back failed): treat as UNKNOWN")
            else:
                parts.append(f"chunks 1-{n - 1}: Shopify confirmed {written} variants, the read-back shows {earlier} "
                             f"of them with the new values")
        if landed is None:
            parts.append(f"whether chunk {n} landed is unknown (its read-back failed too)")
        else:
            parts.append(f"chunk {n} was read back: {landed} of its {size} variants show the new values, "
                         f"{size - landed} do not")
        if earlier is None or landed is None:
            head, total = "UNKNOWN", "Check the product before relying on it."
        else:
            seen = earlier + landed
            head = "NOT WRITTEN" if seen == 0 else "PARTIALLY WRITTEN"
            total = f"In all {seen} of {len(inputs)} variants show the new values."
        return VariantWriteError(
            f"{head}: product {product_id}: chunk {n} of {len(chunks)} ({size} variants) failed: {why}; "
            f"{'; '.join(parts)}. {total} Nothing after chunk {n} was sent.")

    for n, chunk in enumerate(chunks, 1):
        try:
            d = await _graphql(_PVBU_MUTATION, variables={"productId": product_gid, "variants": chunk})
        except Exception as e:
            # The call failed in transit: Shopify may have applied it anyway. Read it back before saying anything.
            landed = await _chunk_landed(product_id, chunk)
            if landed == len(chunk):
                written += len(chunk)
                recovered.append(n)
                continue
            raise await stop(n, str(e)[:300], landed)
        res = d.get("productVariantsBulkUpdate") or {}
        if res.get("userErrors"):
            # A userError is Shopify refusing the input; it should write none of the chunk, but the answer still
            # comes from a read-back, not from that expectation.
            raise await stop(n, json.dumps(res["userErrors"])[:300], await _chunk_landed(product_id, chunk))
        got = res.get("productVariants")
        if not isinstance(got, list) or len(got) != len(chunk):
            landed = await _chunk_landed(product_id, chunk)
            if landed == len(chunk):
                written += len(chunk)
                recovered.append(n)
                continue
            raise await stop(n, f"Shopify confirmed {len(got) if isinstance(got, list) else 'no'} of {len(chunk)} variants", landed)
        written += len(chunk)

    try:
        diffs = await _read_back_variants(product_id, inputs)
    except Exception as e:
        raise VariantWriteError(
            f"UNVERIFIED: product {product_id}: {written} variants were sent and Shopify accepted them, but the "
            f"read-back failed ({str(e)[:200]}). Check the product before relying on it.")
    if diffs:
        raise VariantWriteError(
            f"WRITE DID NOT LAND: product {product_id}: {written} variants were sent, but the read-back differs for "
            f"{len(diffs)}: {'; '.join(diffs[:10])}{' ...' if len(diffs) > 10 else ''}")
    out: Dict[str, Any] = {"updated_variants": written, "chunks": len(chunks), "verified": True}
    if recovered:
        out["_recovered_chunks"] = recovered
        out["_note"] = "These chunks answered with an error but the read-back shows every variant written."
    return out


# ---------------------------------------------------------------------------
# PRODUCTS WITH MORE THAN 100 VARIANTS: full reads and product-level writes through GraphQL (7-12-2026, round 4).
# Push 35 on a 150-variant product: every REST read showed 100 variants, so a plan built from it covered 100 of 150,
# and the connector refused the whole push. Reads now give all variants (paginated, cross-checked against REST);
# writes check the whole call against a full read first, then write what differs in three steps, each read back.
# ---------------------------------------------------------------------------

_BIG_VARIANT_FIELDS = """
  id title price compareAtPrice sku barcode taxable inventoryPolicy inventoryQuantity position
  product { id } selectedOptions { name value } media(first: 1) { nodes { id } } image { id }
"""

_PRODUCT_FULL_QUERY = """
query productFull($id: ID!) {
  product(id: $id) {
    id title descriptionHtml vendor productType tags
    seo { title description }
    variantsCount { count }
    options { id name position optionValues { id name } }
    media(first: 250) { pageInfo { hasNextPage } nodes { id ... on MediaImage { image { id url } } } }
    variants(first: 250) { pageInfo { hasNextPage endCursor } nodes { %s } }
  }
}
""" % _BIG_VARIANT_FIELDS

_VARIANTS_PAGE_QUERY = """
query productVariantsPage($id: ID!, $after: String) {
  product(id: $id) {
    variants(first: 250, after: $after) { pageInfo { hasNextPage endCursor } nodes { %s } }
  }
}
""" % _BIG_VARIANT_FIELDS

_PRODUCT_UPDATE_MUTATION = """
mutation productUpdate($product: ProductUpdateInput!) {
  productUpdate(product: $product) { product { id } userErrors { field message } }
}
"""

_OPTION_UPDATE_MUTATION = """
mutation productOptionUpdate($productId: ID!, $option: OptionUpdateInput!, $optionValuesToUpdate: [OptionValueUpdateInput!]) {
  productOptionUpdate(productId: $productId, option: $option, optionValuesToUpdate: $optionValuesToUpdate,
                      variantStrategy: LEAVE_AS_IS) {
    product { id }
    userErrors { field message }
  }
}
"""


_VARIANT_GUARD_QUERY = """
query variantGuard($id: ID!, $after: String) {
  product(id: $id) {
    variantsCount { count }
    options { name position }
    variants(first: 100, after: $after) {
      pageInfo { hasNextPage endCursor }
      nodes { id inventoryPolicy inventoryItem { tracked } selectedOptions { name value } }
    }
  }
}
"""


def _opt_key(v: Any) -> Optional[str]:
    """An option value as compared: trimmed, case ignored; empty is None."""
    v = str(v).strip().casefold() if v is not None else ""
    return v or None


async def _read_variant_ids(product_id: int) -> List[Dict[str, Any]]:
    """Every variant of the product (id, inventory policy, tracked, option values by position), paginated, checked
    against Shopify's own count. Raises when the read is incomplete."""
    gid = f"gid://shopify/Product/{product_id}"
    nodes: List[Dict[str, Any]] = []
    after = None
    total = None
    pos_of: Dict[str, int] = {}
    for _ in range(30):
        d = await _graphql(_VARIANT_GUARD_QUERY, variables={"id": gid, "after": after})
        prod = d.get("product")
        if not isinstance(prod, dict):
            raise RuntimeError(f"product {product_id} not found")
        total = (prod.get("variantsCount") or {}).get("count")
        for o in prod.get("options") or []:
            if o.get("name") is not None and isinstance(o.get("position"), int):
                pos_of[str(o["name"])] = o["position"]
        conn = prod.get("variants") or {}
        nodes += list(conn.get("nodes") or [])
        page = conn.get("pageInfo") or {}
        if not page.get("hasNextPage"):
            break
        after = page.get("endCursor")
    else:
        raise RuntimeError("more than 30 variant pages")
    if not isinstance(total, int) or total != len(nodes):
        raise RuntimeError(f"read {len(nodes)} variants but Shopify counts {total}")
    out = []
    for n in nodes:
        opts: List[Optional[str]] = [None, None, None]
        for k, so in enumerate(n.get("selectedOptions") or []):
            pos = pos_of.get(str(so.get("name")), k + 1)
            if 1 <= pos <= 3:
                opts[pos - 1] = _opt_key(so.get("value"))
        out.append({"num": int(str(n["id"]).rsplit("/", 1)[-1]),
                    "policy": str(n.get("inventoryPolicy") or "").lower() or None,
                    "tracked": bool((n.get("inventoryItem") or {}).get("tracked")),
                    "opts": tuple(opts), "n_opts": len(pos_of) or len(n.get("selectedOptions") or [])})
    return out


async def _guard_variant_list(pid: int, variants: List[Dict[str, Any]], delete_missing: bool):
    """Check a variants list BEFORE a REST product PUT, which REPLACES the list: every variant left out is deleted, a
    new one is created tracked with 0 stock. Returns (refusal, plan). refusal is a "NOT WRITTEN" text or None. plan:
    big (the product is over REST's limit: no REST PUT with variants), variants (the list to send, new variants with
    their siblings' inventory settings), keep (ids that must still be there), delete (ids that must be gone),
    new (how many new variants), new_tracked (what the new ones must show)."""
    head = f"Error: NOT WRITTEN: product {pid}: nothing was written"
    if not variants:
        return (f"{head}: an empty variants list would delete every variant. Leave variants out to keep them."), None
    try:
        have = await _read_variant_ids(pid)
    except Exception as e:
        return (f"{head}: its variants could not be read to check the list against ({str(e)[:200]}); a REST product "
                f"write REPLACES the variant list, so it is not sent without that check."), None
    have_ids = [h["num"] for h in have]
    have_set = set(have_ids)
    sent: List[int] = []
    problems: List[str] = []
    new_entries = []
    for i, v in enumerate(variants):
        if not isinstance(v, dict):
            problems.append(f"variants[{i}] is not an object")
            continue
        raw = v.get("id")
        if raw in (None, ""):
            new_entries.append(i)
            continue
        if not str(raw).strip().isdigit():
            problems.append(f"variants[{i}] id {raw!r} is not a number")
            continue
        num = int(str(raw).strip())
        if num in sent:
            problems.append(f"variant {num} is listed twice")
        elif num not in have_set:
            problems.append(f"variant {num} is not on this product")
        sent.append(num)
    # An entry without an id is CREATED as a new variant; when it has the options of a variant the product already
    # has, the caller meant that variant (with delete_missing_variants it would be deleted and created again: stock,
    # order and feed links lost). Refused, pointing at the variant.
    n_opts = max([h.get("n_opts") or 0 for h in have] + [0])
    by_opts: Dict[tuple, int] = {}
    for h in have:
        if any(h.get("opts") or ()):
            by_opts.setdefault(tuple(h["opts"]), h["num"])
    seen_new: Dict[tuple, int] = {}
    for i in new_entries:
        v = variants[i]
        key = [_opt_key(v.get(f"option{k}")) for k in (1, 2, 3)]
        if n_opts:
            key = key[:n_opts] + [None] * (3 - n_opts)
        key = tuple(key)
        shown = " / ".join(str(v.get(f"option{k}")).strip() for k in (1, 2, 3) if _opt_key(v.get(f"option{k}")))
        if not any(key):
            problems.append(f"variants[{i}] has no id and no option values; to change a variant send its id")
        elif key in by_opts:
            problems.append(f"variants[{i}] ({shown}) is variant {by_opts[key]} - send its id (\"id\": {by_opts[key]}); "
                            f"without an id it is created as a new variant")
        elif key in seen_new:
            problems.append(f"variants[{i}] ({shown}) has the same options as variants[{seen_new[key]}]")
        else:
            seen_new[key] = i
    missing = [n for n in have_ids if n not in set(sent)]
    big = len(have_ids) > REST_VARIANT_LIMIT
    if problems:
        return f"{head}: {'; '.join(problems[:15])}.", None
    if missing and (big or not delete_missing):
        shown = ", ".join(str(n) for n in missing[:30]) + (f" (+{len(missing) - 30} more)" if len(missing) > 30 else "")
        why = (f"the product has {len(have_ids)} variants and this list leaves out {len(missing)}: {shown}. "
               f"update_product sends the list as the product's COMPLETE variant list, so the ones left out would be "
               f"deleted")
        if big:
            how = (" This product is over REST's limit of 100 variants (REST shows only the first 100: read the "
                   "product with shopify_get_product, which lists them all). Deleting is not possible here. To change "
                   "some variants only, use shopify_bulk_update_variants.")
        else:
            how = (" Send the ids of these variants in the list too (with only the fields to change, or just the id), "
                   "or use shopify_bulk_update_variants to change some variants only. Only if you really want to "
                   "DELETE these variants: delete_missing_variants: true.")
        return f"{head}: {why}.{how}", None
    if big and new_entries:
        return (f"{head}: the product is over REST's limit of 100 variants; new variants cannot be added through "
                f"update_product."), None
    out_variants = [dict(v) for v in variants]
    new_tracked = None
    if new_entries:
        tracked = {h["tracked"] for h in have}
        policies = {h["policy"] for h in have}
        for i in new_entries:
            e = out_variants[i]
            if "inventory_management" not in e:
                if len(tracked) != 1:
                    return (f"{head}: variants[{i}] is new and its siblings do not agree on inventory tracking; send "
                            f"inventory_management for it (\"shopify\" or null)."), None
                e["inventory_management"] = "shopify" if next(iter(tracked)) else None
            if "inventory_policy" not in e:
                if len(policies) != 1 or None in policies:
                    return (f"{head}: variants[{i}] is new and its siblings do not agree on the inventory policy; "
                            f"send inventory_policy for it (deny or continue)."), None
                e["inventory_policy"] = next(iter(policies))
        new_tracked = [out_variants[i].get("inventory_management") == "shopify" for i in new_entries]
    return None, {"big": big, "variants": out_variants, "keep": sent, "delete": missing if delete_missing else [],
                  "new": len(new_entries), "new_tracked": new_tracked, "before": have_ids}


async def _check_variant_list_after(pid: int, plan: Dict[str, Any]) -> Optional[str]:
    """After a REST PUT that held variants: read the variants back. None when the product shows exactly what was
    sent (every kept variant there, every deleted one gone, the new ones with their inventory settings), else the text
    of what differs."""
    try:
        after = await _read_variant_ids(pid)
    except Exception as e:
        return (f"UNKNOWN: product {pid}: the PUT was accepted, but its variants could not be read back "
                f"({str(e)[:150]}); check the product before writing again.")
    ids = [a["num"] for a in after]
    before = set(plan.get("before") or plan["keep"])
    issues = []
    gone = [n for n in plan["keep"] if n not in ids]
    if gone:
        issues.append(f"variants {', '.join(map(str, gone[:20]))} are gone")
    still = [n for n in plan["delete"] if n in ids]
    if still:
        issues.append(f"variants {', '.join(map(str, still[:20]))} were to be deleted and are still there")
    vanished = [n for n in before if n not in set(plan["keep"]) and n not in set(plan["delete"]) and n not in ids]
    if vanished:
        issues.append(f"variants {', '.join(map(str, vanished[:20]))} were not in the call and are gone")
    new = [a for a in after if a["num"] not in before]
    if len(new) != plan["new"]:
        issues.append(f"{len(new)} new variants, {plan['new']} sent")
    elif plan["new_tracked"] is not None and sorted(a["tracked"] for a in new) != sorted(plan["new_tracked"]):
        issues.append("the new variants' inventory tracking is not what was sent "
                      f"({sum(1 for a in new if a['tracked'])} of {len(new)} tracked)")
    if issues:
        return f"WRITTEN, BUT NOT AS SENT: product {pid}: {'; '.join(issues)}."
    return None


async def _recheck_variants_before_put(pid: int, plan: Dict[str, Any]) -> Optional[str]:
    """Right before the REST PUT: read the variant ids again. The list was checked against the first read; a variant
    added since (by an app, an import, a person) is not in the list and the PUT would delete it. None when nothing
    changed, else the reason not to send the PUT."""
    try:
        now = [h["num"] for h in await _read_variant_ids(pid)]
    except Exception as e:
        return f"its variants could not be read again right before the write ({str(e)[:150]})"
    before = set(plan["before"])
    added = [n for n in now if n not in before]
    removed = [n for n in plan["before"] if n not in set(now)]
    if added or removed:
        parts = []
        if added:
            parts.append(f"added {', '.join(map(str, added[:20]))}")
        if removed:
            parts.append(f"removed {', '.join(map(str, removed[:20]))}")
        return (f"its variants changed during this call ({'; '.join(parts)}); the list sent no longer covers them. "
                f"Read the product again and send the complete list")
    return None


# Shopify answered and refused the request: nothing of the PUT was written. Anything else (a timeout, a 5xx, a
# dropped connection) may have landed.
_REFUSED_STATUSES = {400, 401, 403, 404, 422, 429}


def _shopify_refused(err: Exception) -> bool:
    return isinstance(err, httpx.HTTPStatusError) and err.response.status_code in _REFUSED_STATUSES


def _put_err_text(err: Exception) -> str:
    return ("the request timed out" if isinstance(err, httpx.TimeoutException) else _error(err))[:200]


# ---------------------------------------------------------------------------
# FRESH READS (8-12-2026). Shopify's REST product read can serve an OLD version of a product right after a REST PUT:
# Harlow 79/103, Involts 13/32/46/103/169/299/302/303, Lavirel 21, Rose & Robb 70, Henecke 59/63/64 kept their old
# title and updated_at in REST GET while GraphQL already showed the new title; REST only caught up after the app wrote
# the product again. So neither REST's echo of a PUT nor a REST GET is proof of a write. A read-back, and the product
# fields shopify_get_product returns, come from GraphQL.
# ---------------------------------------------------------------------------

_PRODUCT_FRESH_QUERY = """
query productFresh($id: ID!) {
  product(id: $id) {
    id title descriptionHtml vendor productType tags status handle updatedAt
    seo { title description }
    options { id name position }
    variantsCount { count }
    variants(first: 100) {
      pageInfo { hasNextPage }
      nodes { id price compareAtPrice sku barcode inventoryPolicy image { id } selectedOptions { name value } }
    }
  }
}
"""

# Seconds to wait before the one extra read when a read-back differs (Shopify can lag a moment behind its own write).
READ_BACK_RETRY_DELAY = 1.5

# REST product field -> how the fresh read names it (in fresh["fields"]).
_FRESH_PRODUCT_FIELDS = ("title", "body_html", "vendor", "product_type", "tags", "status", "handle")
_FRESH_SEO_FIELDS = {"metafields_global_title_tag": "title", "metafields_global_description_tag": "description"}
_FRESH_VARIANT_FIELDS = ("option1", "option2", "option3", "price", "compare_at_price", "sku", "barcode",
                         "inventory_policy", "image_id")


def _handleize(h: Any) -> str:
    """A handle as Shopify stores it: accents folded, lower case, quotes dropped, every other run of characters that
    are not letters or digits one dash, no dash at either end."""
    import re as _re
    import unicodedata
    t = unicodedata.normalize("NFKD", str(h or ""))
    t = "".join(c for c in t if not unicodedata.combining(c)).lower()
    t = _re.sub(r"[\'\"`\u2019\u2018]", "", t)
    t = _re.sub(r"[^\w]+|_+", "-", t)
    return _re.sub(r"-{2,}", "-", t).strip("-")


def _num_of(gid: Any) -> Optional[int]:
    t = str(gid or "").rsplit("/", 1)[-1]
    return int(t) if t.isdigit() else None


async def _read_fresh(pid: int) -> Dict[str, Any]:
    """The product as Shopify keeps it (GraphQL), in REST's field names. Raises when it cannot be read.
    variants: {id: {option1-3, price, compare_at_price, sku, barcode}} for the first 100; variants_complete tells
    whether that is every variant."""
    d = await _graphql(_PRODUCT_FRESH_QUERY, variables={"id": f"gid://shopify/Product/{pid}"})
    p = d.get("product")
    if not isinstance(p, dict) or not p.get("id"):
        raise RuntimeError(f"product {pid} not found through GraphQL")
    options = []
    pos_of: Dict[str, int] = {}
    for o in p.get("options") or []:
        num = _num_of(o.get("id"))
        if num is not None:
            options.append({"id": num, "name": o.get("name"), "position": o.get("position")})
        if o.get("name") is not None and isinstance(o.get("position"), int):
            pos_of[str(o["name"])] = o["position"]
    conn = p.get("variants") or {}
    nodes = conn.get("nodes") or []
    variants: Dict[int, Dict[str, Any]] = {}
    for n in nodes:
        num = _num_of(n.get("id"))
        if num is None:
            continue
        rec: Dict[str, Any] = {"option1": None, "option2": None, "option3": None, "price": n.get("price"),
                               "compare_at_price": n.get("compareAtPrice"), "sku": n.get("sku"),
                               "barcode": n.get("barcode"),
                               "inventory_policy": str(n.get("inventoryPolicy") or "").lower() or None,
                               # None: Shopify gave no image id for the variant (not proof of "no image": a big
                               # product's live read showed none where REST had one, 7-12-2026).
                               "image_id": _image_num((n.get("image") or {}).get("id"))}
        for k, so in enumerate(n.get("selectedOptions") or []):
            pos = pos_of.get(str(so.get("name")), k + 1)
            if 1 <= pos <= 3:
                rec[f"option{pos}"] = so.get("value")
        variants[num] = rec
    count = (p.get("variantsCount") or {}).get("count")
    tags = p.get("tags")
    return {
        "fields": {"title": p.get("title"), "body_html": p.get("descriptionHtml"), "vendor": p.get("vendor"),
                   "product_type": p.get("productType"),
                   "tags": ", ".join(str(t) for t in tags) if isinstance(tags, list) else tags,
                   "status": str(p.get("status") or "").lower() or None, "handle": p.get("handle")},
        "updated_at": p.get("updatedAt"),
        "seo": {"title": (p.get("seo") or {}).get("title"), "description": (p.get("seo") or {}).get("description")},
        "options": options,
        "count": count,
        "variants": variants,
        "variants_complete": isinstance(count, int) and count == len(variants)
                             and not (conn.get("pageInfo") or {}).get("hasNextPage"),
    }


def _fresh_equal(key: str, a: Any, b: Any) -> bool:
    """A sent/REST value and a fresh value: the same for Shopify? (HTML evened out, tags as a set, money to the cent,
    status without case, text trimmed; empty and None alike.)"""
    if key == "body_html":
        return _html_equal(a, b)
    if key == "tags":
        return {t.lower() for t in _tag_list(a)} == {t.lower() for t in _tag_list(b)}
    if key in ("price", "compare_at_price"):
        return _money_equal(a, b)
    if key in ("status", "inventory_policy"):
        return str(a or "").strip().lower() == str(b or "").strip().lower()
    if key == "handle":
        return _handleize(a) == _handleize(b)
    if key == "image_id":
        return _num_of(a) == _num_of(b)
    return ("" if a is None else str(a).strip()) == ("" if b is None else str(b).strip())


def _same_instant(a: Any, b: Any) -> bool:
    from datetime import datetime
    try:
        return datetime.fromisoformat(str(a).replace("Z", "+00:00")) == datetime.fromisoformat(str(b).replace("Z", "+00:00"))
    except Exception:
        return str(a) == str(b)


def _apply_fresh(prod: Dict[str, Any], fresh: Dict[str, Any]) -> List[str]:
    """Put the fresh values into a REST product dict (in place). Returns the fields where REST was behind."""
    stale: List[str] = []
    for k in _FRESH_PRODUCT_FIELDS:
        if k in fresh["fields"] and (k not in prod or not _fresh_equal(k, prod.get(k), fresh["fields"][k])):
            if k in prod:
                stale.append(k)
            prod[k] = fresh["fields"][k]
    if fresh.get("updated_at") and not _same_instant(prod.get("updated_at"), fresh["updated_at"]):
        stale.append("updated_at")
        prod["updated_at"] = fresh["updated_at"]
    names = {o["id"]: o["name"] for o in fresh["options"]}
    for o in prod.get("options") or []:
        num = _num_of(o.get("id"))
        if num in names and names[num] != o.get("name"):
            o["name"] = names[num]
            if "options" not in stale:
                stale.append("options")
    rest_vars = prod.get("variants") or []
    if isinstance(rest_vars, list) and len(rest_vars) <= REST_VARIANT_LIMIT and fresh["variants_complete"]:
        rest_ids = {_num_of(v.get("id")) for v in rest_vars}
        moved = rest_ids != set(fresh["variants"])
        for v in rest_vars:
            fv = fresh["variants"].get(_num_of(v.get("id")))
            if fv is None:
                continue
            for k in _FRESH_VARIANT_FIELDS:
                if k == "image_id" and fv.get(k) is None:
                    continue  # no image id from GraphQL is no proof: keep REST's
                if k in v and not _fresh_equal(k, v.get(k), fv.get(k)):
                    v[k] = fv.get(k)
                    moved = True
        # options[].values from the variants Shopify keeps (REST's list can be as old as its variants).
        for o in prod.get("options") or []:
            pos = o.get("position")
            if not isinstance(pos, int) or not 1 <= pos <= 3 or not isinstance(o.get("values"), list):
                continue
            seen: List[Any] = []
            for fv in fresh["variants"].values():
                val = fv.get(f"option{pos}")
                if val is not None and val not in seen:
                    seen.append(val)
            if set(seen) != set(o["values"]):
                o["values"] = [x for x in o["values"] if x in seen] + [x for x in seen if x not in o["values"]]
                moved = True
        if moved:
            stale.append("variants")
            if rest_ids != set(fresh["variants"]):
                prod["_variants_stale"] = True
                prod["_variants_note"] = (f"REST lists other variant ids than Shopify keeps (REST {len(rest_ids)}, "
                                          f"Shopify {len(fresh['variants'])}): do not plan a write from this list; "
                                          f"read the product again.")
    prod["_seo"] = dict(fresh["seo"])
    return stale


async def _freshen_product(prod: Dict[str, Any], pid: int) -> None:
    """shopify_get_product: cross-check the REST product against a fresh GraphQL read (in place)."""
    rest_updated = prod.get("updated_at")
    try:
        fresh = await _read_fresh(pid)
    except Exception as e:
        prod["_fresh_check"] = (f"failed ({str(e)[:150]}): the fields above come from REST alone, which can show an "
                                f"older version of the product right after a write. Do not use them as a read-back.")
        return
    stale = _apply_fresh(prod, fresh)
    prod["_fresh_check"] = "ok"
    if stale:
        prod["_rest_stale"] = {
            "fields": stale, "rest_updated_at": rest_updated,
            "note": ("Shopify's REST read returned an older version of this product; the fields listed come from a "
                     "fresh GraphQL read (what Shopify keeps)."),
        }


async def _verify_sent(pid: int, body: Dict[str, Any], fresh: Optional[Dict[str, Any]] = None):
    """Compare every field of a product PUT body with a fresh GraphQL read.
    Returns (as_sent, not_as_sent, not_read, fresh): field names; not_as_sent entries carry what Shopify shows.
    Raises when the read fails."""
    if fresh is None:
        fresh = await _read_fresh(pid)
    as_sent: List[str] = []
    not_as: List[str] = []
    not_read: List[str] = []

    def cmp(name: str, key: str, sent: Any, got: Any) -> None:
        if _fresh_equal(key, sent, got):
            as_sent.append(name)
        else:
            shown = str(got)[:80] + ("..." if got is not None and len(str(got)) > 80 else "")
            sent_s = str(sent)[:80] + ("..." if sent is not None and len(str(sent)) > 80 else "")
            not_as.append(f"{name} (is {shown!r}, sent {sent_s!r})")

    opt_names = {o["id"]: o["name"] for o in fresh["options"]}
    for k, v in body.items():
        if k == "variants":
            continue
        if k in _FRESH_PRODUCT_FIELDS:
            cmp(k, k, v, fresh["fields"].get(k))
        elif k in _FRESH_SEO_FIELDS:
            cmp(k, "seo", v, fresh["seo"].get(_FRESH_SEO_FIELDS[k]))
        elif k == "options" and isinstance(v, list):
            for i, o in enumerate(v):
                num = _num_of(o.get("id")) if isinstance(o, dict) else None
                if num is None or "name" not in o:
                    not_read.append(f"options[{i}]")
                elif num not in opt_names:
                    not_as.append(f"option {num} (not on the product any more)")
                else:
                    cmp(f"option {num} name", "name", o["name"], opt_names[num])
        else:
            not_read.append(k)
    for e in body.get("variants") or []:
        raw = e.get("id") if isinstance(e, dict) else None
        if raw in (None, ""):
            continue  # new variants: counted by the id check
        vid = int(str(raw).strip())
        got = fresh["variants"].get(vid)
        for k, v in e.items():
            if k == "id":
                continue
            name = f"variant {vid} {k}"
            if k not in _FRESH_VARIANT_FIELDS or (got is None and not fresh["variants_complete"]) \
                    or (k == "image_id" and got is not None and got.get("image_id") is None and v is not None):
                not_read.append(name)
            elif got is None:
                not_as.append(f"variant {vid} (not on the product)")
            else:
                cmp(name, k, v, got.get(k))
    return as_sent, not_as, not_read, fresh


async def _read_back_sent_fields(pid: int, body: Dict[str, Any]):
    """Read the product fresh (GraphQL, never REST: REST can be stale) and compare every field of the PUT body with
    what it shows. Returns (as_sent, not_as_sent, not_read): field names. Raises when the read fails."""
    as_sent, not_as, not_read, _ = await _verify_sent(pid, body)
    return as_sent, not_as, not_read


async def _built_from_read_back(pid: int, body: Dict[str, Any], put_answer: Dict[str, Any], mf_note: str = ""):
    """After a REST PUT that Shopify accepted: the answer, built from a fresh read. Returns (product, None) when every
    field that can be read back shows what was sent, else (None, the error text). REST's own answer (put_answer) only
    lends the structure (variants, images); every product field, option name and variant field in it is replaced by
    what Shopify keeps. A read that differs or fails gets ONE more read after READ_BACK_RETRY_DELAY seconds; only what
    still differs is an error."""
    err = None
    result = None
    for attempt in range(2):
        if attempt:
            await asyncio.sleep(READ_BACK_RETRY_DELAY)
        try:
            result = await _verify_sent(pid, body)
            err = None
        except Exception as e:
            result, err = None, e
            continue
        if not result[1]:
            break
    if result is None:
        return None, (f"Error: UNKNOWN: product {pid}: Shopify accepted the write (HTTP 200), but it could not be read "
                      f"back, twice ({str(err)[:150]}). Shopify's answer to a write is no proof (8-12-2026: answers "
                      f"showed values Shopify's reads did not). Read the product with shopify_get_product before "
                      f"writing again.{mf_note}")
    as_sent, not_as, not_read, fresh = result
    if not_as:
        return None, (f"Error: NOT AS SENT: product {pid}: Shopify accepted the write (HTTP 200), but read back "
                      f"afterwards (twice) these fields do not show what was sent: {'; '.join(not_as[:15])}"
                      + (f" (+{len(not_as) - 15} more)" if len(not_as) > 15 else "")
                      + (f". {len(as_sent)} other fields do." if as_sent else ".")
                      + f" Read the product with shopify_get_product before writing again.{mf_note}")
    prod = dict(put_answer) if isinstance(put_answer, dict) else {"id": pid}
    _apply_fresh(prod, fresh)
    prod["_read_back"] = {"source": "GraphQL, read after the write", "checked": len(as_sent), "differs": [],
                          "not_checked": not_read[:40] + ([f"+{len(not_read) - 40} more"] if len(not_read) > 40 else [])}
    return prod, None


async def _report_failed_put(pid: int, plan: Dict[str, Any], err: Exception,
                             body: Optional[Dict[str, Any]] = None) -> str:
    """The REST PUT with a variants list errored without Shopify refusing it (a timeout, a 5xx, a dropped connection):
    it may have landed in full, in part or not at all. Read the variants and the sent fields and say what is there;
    never "try again" blindly (a repeat after a delete that landed is not the same call), and never "written" for a
    field that was not read back."""
    err_txt = _put_err_text(err)
    try:
        after = [h["num"] for h in await _read_variant_ids(pid)]
    except Exception as e:
        return (f"Error: UNKNOWN: product {pid}: the write errored ({err_txt}) and its variants could not be read "
                f"afterwards ({str(e)[:150]}). It may have landed, in full or in part: read the product before "
                f"writing again.")
    before = list(plan.get("before") or plan["keep"])
    if set(after) == set(before) and (plan["delete"] or plan["new"]):
        return (f"Error: NOT WRITTEN (as far as the variants show): product {pid}: the write errored ({err_txt}); "
                f"the product still has the same {len(after)} variants, unchanged in number and ids. Whether other "
                f"fields landed is not known: read the product before writing again.")
    bad = await _check_variant_list_after(pid, plan)
    if bad is not None:
        return f"Error: {bad} The write itself errored ({err_txt}). Read the product before writing again."
    what = []
    if plan["delete"]:
        what.append(f"deleted {', '.join(map(str, plan['delete'][:30]))}")
    if plan["new"]:
        what.append(f"created {plan['new']}")
    ids_txt = ("the variant list is as sent (" + "; ".join(what) + ")") if what else "the variant ids are unchanged, as sent"
    try:
        as_sent, not_as, not_read = await _read_back_sent_fields(pid, body or {})
    except Exception as e:
        return (f"Error: UNKNOWN (fields not read back): product {pid}: the write errored ({err_txt}); {ids_txt}, but "
                f"the fields sent could not be read back ({str(e)[:120]}). Read the product before writing again; do "
                f"not repeat this call as is.")
    if not_as:
        return (f"Error: UNKNOWN: product {pid}: the write errored ({err_txt}); {ids_txt}, but read back these fields "
                f"do not show what was sent: {', '.join(not_as[:20])}" + (f" (+{len(not_as) - 20} more)" if len(not_as) > 20 else "")
                + (f"; {len(as_sent)} do" if as_sent else "") + ". Read the product before writing again.")
    if not_read:
        return (f"Error: UNKNOWN (fields not read back: {', '.join(not_read[:20])}): product {pid}: the write errored "
                f"({err_txt}); {ids_txt}" + (f", and the {len(as_sent)} other fields read back as sent" if as_sent else "")
                + ". Read the product before writing again; do not repeat this call as is.")
    return (f"Error: WRITTEN, BUT THE ANSWER WAS LOST: product {pid}: the write errored ({err_txt}); read back "
            f"afterwards, {ids_txt} and all {len(as_sent)} fields sent show what was sent. Do not repeat this call.")


async def _options_replaced_report(pid: int, oplan: Dict[str, Any]):
    """After a write with replace_options: read the variants and say which were removed and created.
    Returns (report, None) or (None, an UNKNOWN error text when the read fails)."""
    try:
        now = [h["num"] for h in await _read_variant_ids(pid)]
    except Exception as e:
        return None, (f"Error: UNKNOWN: product {pid}: the options were sent, but its variants could not be read back "
                      f"({str(e)[:150]}); check the product before writing again.")
    removed = [n for n in oplan["before"] if n not in set(now)]
    created = [n for n in now if n not in set(oplan["before"])]
    return {"variants_before": len(oplan["before"]), "variants_after": len(now), "removed": removed,
            "created": created,
            "note": (f"{len(removed)} variants were removed and {len(created)} created by the option replace (stock, "
                     f"order and feed links of the removed ones are gone)" if removed else "no variant was removed")}, None


_OPTION_GUARD_QUERY = """
query optionGuard($id: ID!) {
  product(id: $id) {
    variantsCount { count }
    options { id name position }
  }
}
"""


async def _check_option_list(pid: int, options: List[Dict[str, Any]]) -> Optional[str]:
    """An options list where every entry has an id (checked by _risky_options first): every id must be on this
    product, and on a product REST writes (100 variants or fewer) the list must hold every option; a REST write with
    a shorter list can drop the options left out and rebuild the variants. None when fine, else the reason."""
    try:
        d = await _graphql(_OPTION_GUARD_QUERY, variables={"id": f"gid://shopify/Product/{pid}"})
        prod = d.get("product")
        if not isinstance(prod, dict) or not isinstance(prod.get("options"), list):
            raise RuntimeError("product or its options not found")
        count = (prod.get("variantsCount") or {}).get("count")
        have = {int(str(o["id"]).rsplit("/", 1)[-1]): o.get("name") for o in prod["options"]}
    except Exception as e:
        return f"its options could not be read to check the list against ({str(e)[:150]})"
    sent = []
    for o in options:
        raw = str(o.get("id")).strip().rsplit("/", 1)[-1]
        if not raw.isdigit() or int(raw) not in have:
            return (f"option {o.get('id')} is not on this product (its options: "
                    f"{', '.join(f'{n} ({i})' for i, n in have.items())})")
        sent.append(int(raw))
    left = [f"{n} ({i})" for i, n in have.items() if i not in sent]
    if left and isinstance(count, int) and count <= REST_VARIANT_LIMIT:
        return (f"the options list leaves out {', '.join(left)}; a product write with a shorter options list can drop "
                f"the options left out and rebuild the variants. Send every option (id and name), or only if you "
                f"really want to REPLACE the options: replace_options: true")
    return None


def _risky_options(options: List[Any]) -> List[str]:
    """Option entries a REST product write would treat as a NEW option set (no id, or a values list): Shopify then
    rebuilds the options and can delete and recreate every variant."""
    out = []
    for i, o in enumerate(options):
        if not isinstance(o, dict):
            out.append(f"options[{i}] is not an object")
        elif not str(o.get("id") or "").strip():
            out.append(f"options[{i}] has no id")
        elif "values" in o:
            out.append(f"options[{i}] carries a values list")
    return out


def _url_key(u: Any) -> Optional[str]:
    """A CDN file URL without its query string (?v=...), to match a REST image to a GraphQL media by its file."""
    u = str(u or "").split("?", 1)[0].strip().lower()
    return u or None


def _image_num(gid: Any) -> Optional[int]:
    """The REST image id inside a gid://shopify/ProductImage/<n>, else None."""
    g = str(gid or "")
    if g.startswith("gid://shopify/ProductImage/") and g.rsplit("/", 1)[-1].isdigit():
        return int(g.rsplit("/", 1)[-1])
    return None


async def _read_full_product(product_id: int, rest_images: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Every variant of a product (paginated), its options, its fields and its image <-> media map. Raises when the
    read is incomplete: fewer variants than Shopify counts, more than 250 media, a missing product.

    The image <-> media map is built only from proofs, each of which names both ids: the media's own image id when it
    is a ProductImage id, the media's file URL equal to a REST image's file URL, and a variant that shows both an
    image id and a media id. A media or image that two proofs give different partners is left out of the map
    (`map_conflicts`): a write that needs it is refused, never guessed."""
    gid = f"gid://shopify/Product/{product_id}"
    d = await _graphql(_PRODUCT_FULL_QUERY, variables={"id": gid})
    p = d.get("product")
    if not isinstance(p, dict):
        raise RuntimeError(f"product {product_id} not found")
    media = p.get("media") or {}
    if (media.get("pageInfo") or {}).get("hasNextPage"):
        raise RuntimeError("the product has more than 250 media; their image ids cannot all be mapped")
    conn = p.get("variants") or {}
    nodes = list(conn.get("nodes") or [])
    page = conn.get("pageInfo") or {}
    pages = 0
    while page.get("hasNextPage"):
        pages += 1
        if pages > 20:
            raise RuntimeError("more than 20 variant pages")
        d2 = await _graphql(_VARIANTS_PAGE_QUERY, variables={"id": gid, "after": page.get("endCursor")})
        c2 = ((d2.get("product") or {}).get("variants")) or {}
        nodes += list(c2.get("nodes") or [])
        page = c2.get("pageInfo") or {}
    total = (p.get("variantsCount") or {}).get("count")
    if not isinstance(total, int) or total != len(nodes):
        raise RuntimeError(f"read {len(nodes)} variants but Shopify counts {total}")
    if rest_images is None:
        try:
            rest_images = list((await _request("GET", f"products/{product_id}/images.json")).get("images") or [])
        except Exception as e:
            logger.warning(f"images of product {product_id} could not be read for the image map: {e}")
            rest_images = []
    pairs: List[tuple] = []
    by_url = {}
    for im in rest_images or []:
        k = _url_key((im or {}).get("src"))
        if k and isinstance(im.get("id"), int):
            by_url.setdefault(k, set()).add(im["id"])
    for m in media.get("nodes") or []:
        mid = (m or {}).get("id")
        if not mid:
            continue
        image = (m or {}).get("image") or {}
        n = _image_num(image.get("id"))
        if n is not None:
            pairs.append((mid, n))
        found = by_url.get(_url_key(image.get("url")) or "", set())
        if len(found) == 1:
            pairs.append((mid, next(iter(found))))
    options = sorted(p.get("options") or [], key=lambda o: o.get("position") or 0)
    names = [o.get("name") for o in options]
    variants = []
    for v in nodes:
        sel = {x.get("name"): x.get("value") for x in v.get("selectedOptions") or []}
        mids = [m.get("id") for m in ((v.get("media") or {}).get("nodes") or []) if m.get("id")]
        own = _image_num((v.get("image") or {}).get("id"))
        if mids and own is not None:
            pairs.append((mids[0], own))
        variants.append({**v, "_num": int(str(v["id"]).rsplit("/", 1)[-1]), "_opts": [sel.get(n) for n in names],
                         "_media": mids[0] if mids else None, "_own_img": own})
    m2i: Dict[str, set] = {}
    i2m: Dict[int, set] = {}
    for mid, n in pairs:
        m2i.setdefault(mid, set()).add(n)
        i2m.setdefault(n, set()).add(mid)
    media_to_image: Dict[str, int] = {}
    image_to_media: Dict[int, str] = {}
    conflicts: List[str] = []
    for mid, ns in m2i.items():
        n = next(iter(ns))
        if len(ns) == 1 and len(i2m[n]) == 1:
            media_to_image[mid] = n
            image_to_media[n] = mid
        else:
            conflicts.append(f"{mid} -> {sorted(ns)}")
    for v in variants:
        # The variant's image: its own image id when Shopify gives one, else its media through the proven map.
        v["_img"] = v["_own_img"] if v["_own_img"] is not None else media_to_image.get(v["_media"]) if v["_media"] else None
    return {"gid": gid, "p": p, "options": options, "variants": variants,
            "media_to_image": media_to_image, "image_to_media": image_to_media, "map_conflicts": conflicts,
            "media_count": len(media.get("nodes") or [])}


def _rest_variant(product_id: int, v: Dict[str, Any], full: Dict[str, Any]) -> Dict[str, Any]:
    """A GraphQL variant in REST's shape (the fields both APIs have)."""
    o = list(v.get("_opts") or []) + [None, None, None]
    pol = v.get("inventoryPolicy")
    return {"id": v["_num"], "product_id": product_id, "title": v.get("title"), "price": v.get("price"),
            "compare_at_price": v.get("compareAtPrice"), "sku": v.get("sku"), "barcode": v.get("barcode"),
            "taxable": v.get("taxable"), "inventory_policy": str(pol).lower() if pol else None,
            "inventory_quantity": v.get("inventoryQuantity"), "position": v.get("position"),
            "option1": o[0], "option2": o[1], "option3": o[2],
            "image_id": v.get("_img"),
            "admin_graphql_api_id": v.get("id")}


def _cross_check_rest(rest_variants: List[Dict[str, Any]], full: Dict[str, Any]) -> List[str]:
    """Where REST's variants and the GraphQL read differ (id, price, sku, option values, image). Empty: they agree,
    which also proves the image <-> media map on this product."""
    by_id = {v["_num"]: v for v in full["variants"]}
    out = []
    for r in rest_variants:
        g = by_id.get(r.get("id"))
        if g is None:
            out.append(f"variant {r.get('id')} is not in the GraphQL read")
            continue
        mine = _rest_variant(0, g, full)
        if not _money_equal(r.get("price"), mine["price"]):
            out.append(f"variant {r.get('id')} price {r.get('price')} vs {mine['price']}")
        if (r.get("sku") or "") != (mine["sku"] or ""):
            out.append(f"variant {r.get('id')} sku")
        for k in ("option1", "option2", "option3"):
            if (r.get(k) or None) != (mine[k] or None):
                out.append(f"variant {r.get('id')} {k} {r.get(k)!r} vs {mine[k]!r}")
        if (r.get("image_id") or None) != (mine["image_id"] or None):
            out.append(f"variant {r.get('id')} image_id {r.get('image_id')} vs {mine['image_id']}")
    return out


async def _flag_cut_variant_lists(products: List[Dict[str, Any]]) -> None:
    """A list read (REST) shows at most 100 variants per product: flag each product that has more."""
    big = [p for p in products if isinstance(p, dict) and p.get("id") and isinstance(p.get("variants"), list)
           and len(p["variants"]) >= REST_VARIANT_LIMIT]
    if not big:
        return
    counts: Dict[str, Any] = {}
    try:
        d = await _graphql(
            "query productsVariantsCount($ids: [ID!]!) { nodes(ids: $ids) { id ... on Product { variantsCount { count } } } }",
            variables={"ids": [f"gid://shopify/Product/{p['id']}" for p in big]})
        for n in d.get("nodes") or []:
            if isinstance(n, dict) and n.get("id"):
                counts[n["id"]] = (n.get("variantsCount") or {}).get("count")
    except Exception as e:
        logger.warning(f"variant counts for a product list could not be read: {e}")
    for p in big:
        c = counts.get(f"gid://shopify/Product/{p['id']}")
        if not isinstance(c, int):
            p["_variants_truncated"] = "unknown"
            p["_variants_note"] = (f"REST lists at most {REST_VARIANT_LIMIT} variants and the total could not be read: "
                                   "use shopify_get_product for all of them.")
        elif c > len(p["variants"]):
            p["_variants_truncated"] = True
            p["_variants_total"] = c
            p["_variants_note"] = (f"Only {len(p['variants'])} of {c} variants are listed (REST limit): use "
                                   "shopify_get_product for all of them.")


def _html_norm(x: Any) -> str:
    """HTML as Shopify may store it: entities decoded, tag names lower case, <br/> and <br /> as <br>, quotes and
    whitespace between tags evened out."""
    import html as _html
    import re as _re
    t = _html.unescape(str(x or ""))
    t = _re.sub(r"<\s*(/?)\s*([a-zA-Z0-9]+)", lambda m: "<" + m.group(1) + m.group(2).lower(), t)
    t = _re.sub(r"\s*/\s*>", ">", t)
    t = t.replace("'", '"')
    t = _re.sub(r">\s+<", "><", t)
    return _re.sub(r"\s+", " ", t).strip()


def _html_equal(a: Any, b: Any) -> bool:
    return _html_norm(a) == _html_norm(b)


# REST field -> productUpdate field
_BIG_PRODUCT_FIELDS = {"title": "title", "body_html": "descriptionHtml", "vendor": "vendor", "product_type": "productType"}
_BIG_SEO_FIELDS = {"metafields_global_title_tag": "title", "metafields_global_description_tag": "description"}
_BIG_WRITABLE = set(_BIG_PRODUCT_FIELDS) | set(_BIG_SEO_FIELDS) | {"tags", "options", "variants"}


def _tag_list(tags: Any) -> List[str]:
    """Tags trimmed, empty ones dropped, and one of each ignoring case (Shopify keeps one of "sale, Sale")."""
    raw = [str(t) for t in tags] if isinstance(tags, list) else str(tags or "").split(",")
    out: List[str] = []
    seen: set = set()
    for t in raw:
        t = t.strip()
        if t and t.lower() not in seen:
            seen.add(t.lower())
            out.append(t)
    return out


def _product_field_diffs(want: Dict[str, Any], p: Dict[str, Any]) -> List[str]:
    """Which productUpdate fields of `want` the product `p` does not show."""
    out = []
    for k, val in want.items():
        if k == "descriptionHtml":
            ok = _html_equal(val, p.get(k))
        elif k == "tags":
            ok = sorted(t.lower() for t in _tag_list(val)) == sorted(t.lower() for t in _tag_list(p.get("tags")))
        elif k == "seo":
            have = p.get("seo") or {}
            ok = all(str(val.get(x) or "").strip() == str(have.get(x) or "").strip() for x in val)
        else:
            ok = str(val or "").strip() == str(p.get(k) or "").strip()
        if not ok:
            out.append(k)
    return out


async def _write_big_product(pid: int, fields: Dict[str, Any], schedule: bool, mf_note: str = "",
                             rename_whole_value: bool = False) -> str:
    """Write a product REST will not write (more than REST_VARIANT_LIMIT variants) through GraphQL.

    Everything in the call is checked against a full read first; what cannot be written refuses the whole call.
    Then, only what differs: (1) productUpdate (title, body, vendor, type, tags, SEO), (2) productOptionUpdate
    (option names, value renames), (3) productVariantsBulkUpdate (variant fields, image links as mediaId). Each step
    is read back before the next; a failed step stops the run and the answer says, from the read-backs, what landed."""
    lim = f"product {pid} has more than {REST_VARIANT_LIMIT} variants (Shopify's REST product endpoint refuses it)"
    bad = [k for k in fields if k not in _BIG_WRITABLE]
    if schedule:
        bad = [k for k in bad if k != "status"] + ["status + scheduled publish (published_at)"]
    if bad:
        return (f"Error: NOT WRITTEN: {lim}, and this connector cannot write {', '.join(bad)} on such a product. "
                f"Nothing was written. Title, body, vendor, type, tags, SEO, option names, option value renames, "
                f"variant fields and image links can be: send them without the rest.{mf_note}")
    try:
        full = await _read_full_product(pid)
    except Exception as e:
        return (f"Error: NOT WRITTEN: {lim}; the product could not be read to plan the write ({str(e)[:200]}). "
                f"Nothing was written.{mf_note}")
    p, options, gid = full["p"], full["options"], full["gid"]
    by_num = {v["_num"]: v for v in full["variants"]}
    refuse: List[str] = []

    # (1) product fields that differ
    pf: Dict[str, Any] = {}
    for k, g in _BIG_PRODUCT_FIELDS.items():
        if k in fields and fields[k] is not None:
            pf[g] = fields[k].strip() if isinstance(fields[k], str) else fields[k]
    if "tags" in fields and fields["tags"] is not None:
        pf["tags"] = _tag_list(fields["tags"])
    seo_want = {g: str(fields[k]).strip() for k, g in _BIG_SEO_FIELDS.items() if k in fields and fields[k] is not None}
    if seo_want:
        have = p.get("seo") or {}
        pf["seo"] = {"title": seo_want.get("title", have.get("title")),
                     "description": seo_want.get("description", have.get("description"))}
    pf = {k: v for k, v in pf.items() if k in _product_field_diffs({k: v}, p)}

    # (2a) option name renames
    opt_by_num = {int(str(o["id"]).rsplit("/", 1)[-1]): o for o in options}
    name_changes: Dict[str, str] = {}
    for i, o in enumerate(fields.get("options") or []):
        if not isinstance(o, dict) or not str(o.get("id", "")).isdigit() or not o.get("name"):
            refuse.append(f"options[{i}] needs an existing option id and a name (options cannot be replaced on such a product)")
            continue
        extra = [k for k in o if k not in ("id", "name", "position")]
        if extra:
            refuse.append(f"options[{i}] {', '.join(extra)} (rename option values through the variants' option1-3)")
            continue
        cur = opt_by_num.get(int(o["id"]))
        if cur is None:
            refuse.append(f"option {o['id']} is not on this product")
        elif str(o["name"]).strip() != cur["name"]:
            if any(x["name"] == str(o["name"]).strip() for x in options if x is not cur):
                refuse.append(f"option name {o['name']!r} is already another option's")
            else:
                name_changes[cur["id"]] = str(o["name"]).strip()

    # (2b) option value renames and (3) variant fields, from the variants
    targets: List[Dict[str, set]] = [dict() for _ in options]
    listed: List[Dict[str, int]] = [dict() for _ in options]
    var_entries: List[Dict[str, Any]] = []
    seen: set = set()
    for i, v in enumerate(fields.get("variants") or []):
        if not isinstance(v, dict) or not str(v.get("id", "")).strip().isdigit():
            refuse.append(f"variants[{i}] has no numeric id")
            continue
        num = int(str(v["id"]).strip())
        if num in seen:
            refuse.append(f"variant {num} is listed twice")
            continue
        seen.add(num)
        cur = by_num.get(num)
        if cur is None:
            refuse.append(f"variant {num} is not on this product")
            continue
        basic = {k: val for k, val in v.items() if k in _VARIANT_KEY_TO_GQL}
        other = [k for k in v if k != "id" and k not in _VARIANT_KEY_TO_GQL]
        entry: Dict[str, Any] = {"id": cur["id"]}
        if basic:
            ins, probs = _variant_inputs([{"id": num, **basic}], zero_compare_clears=True)
            refuse.extend(probs)
            if ins and _variant_differences(ins[0], {**cur, "product": {"id": gid}}, gid):
                entry.update({k: val for k, val in ins[0].items() if k != "id"})
        for k in other:
            if k in ("option1", "option2", "option3"):
                pos = int(k[-1]) - 1
                if pos >= len(options):
                    refuse.append(f"variant {num} {k}: the product has no option {pos + 1}")
                    continue
                old, new = cur["_opts"][pos], v[k]
                if not isinstance(new, str) or not new.strip():
                    refuse.append(f"variant {num} {k} is empty")
                    continue
                new = new.strip()
                targets[pos].setdefault(old, set()).add(new)
                listed[pos][old] = listed[pos].get(old, 0) + 1
            elif k == "image_id":
                want = v[k]
                if want is None:
                    if cur["_media"] or cur["_img"] is not None:
                        refuse.append(f"variant {num} image_id null (unlinking an image cannot be written on such a product)")
                    continue
                if str(want).isdigit() and cur["_img"] == int(want):
                    continue  # already shows that image: nothing to write, no media needed
                if not str(want).isdigit() or int(want) not in full["image_to_media"]:
                    refuse.append(f"variant {num} image_id {want} is not an image of this product whose media is proven")
                    continue
                entry["mediaId"] = full["image_to_media"][int(want)]
            else:
                refuse.append(f"variant {num} {k}")
        if len(entry) > 1:
            var_entries.append(entry)

    value_renames: List[Dict[str, Any]] = []
    for pos, tmap in enumerate(targets):
        values = [x["name"] for x in options[pos].get("optionValues") or []]
        into: Dict[str, str] = {}
        for old, news in tmap.items():
            if len(news) > 1:
                refuse.append(f"the listed variants with {options[pos]['name']} {old!r} ask for different values "
                              f"({', '.join(sorted(news))}): only a rename of the whole value can be written")
                continue
            new = next(iter(news))
            if new == old:
                continue
            if new in values:
                refuse.append(f"{options[pos]['name']} {old!r} -> {new!r}: {new!r} is already a value, this would "
                              f"merge two values")
                continue
            if new in into:
                refuse.append(f"{options[pos]['name']} {into[new]!r} and {old!r} -> {new!r}: two values into one")
                continue
            into[new] = old
            vid_ = next((x["id"] for x in options[pos].get("optionValues") or [] if x["name"] == old), None)
            if vid_ is None:
                refuse.append(f"{options[pos]['name']} value {old!r} not found")
                continue
            n_all = sum(1 for x in full["variants"] if x["_opts"][pos] == old)
            n_listed = listed[pos].get(old, 0)
            if n_listed < n_all and not rename_whole_value:
                refuse.append(f"{options[pos]['name']} {old!r} -> {new!r}: {n_all} variants have {old!r} and only "
                              f"{n_listed} of them are in this call; a value is renamed on every variant that has it. "
                              f"Send them all, or rename_whole_value: true")
                continue
            value_renames.append({"pos": pos, "option": options[pos], "old": old, "new": new, "value_id": vid_,
                                  "count": n_all, "unlisted": n_all - listed[pos].get(old, 0)})

    if refuse:
        shown = refuse[:15]
        more = f" (+{len(refuse) - 15} more)" if len(refuse) > 15 else ""
        return (f"Error: NOT WRITTEN: {lim}; nothing was written, because this call holds what cannot be written: "
                f"{'; '.join(shown)}{more}.{mf_note}")

    opt_steps: Dict[str, Dict[str, Any]] = {}
    for oid, name in name_changes.items():
        opt_steps.setdefault(oid, {"name": None, "values": []})["name"] = name
    for r in value_renames:
        opt_steps.setdefault(r["option"]["id"], {"name": None, "values": []})["values"].append(r)

    done: List[str] = []
    base = {"product_id": pid, "_fallback": f"GraphQL: the product has {len(full['variants'])} variants, more than "
                                            f"REST's {REST_VARIANT_LIMIT}"}
    if not pf and not opt_steps and not var_entries:
        return _fmt({**base, "changed": [], "verified": True,
                     "_note": "Everything in this call already had these values (read); nothing was sent."})

    def fail(step: str, landed: Optional[bool], why: str, left: List[str]) -> str:
        if landed is None:
            head = "UNKNOWN"
        else:
            head = "PARTIALLY WRITTEN" if done else "NOT WRITTEN"
        before = f"written and read back: {'; '.join(done)}. " if done else ""
        after = f" Not sent: {', '.join(left)}." if left else ""
        return f"Error: {head}: product {pid}: {before}{step}: {why}.{after}{mf_note}"

    out: Dict[str, Any] = dict(base)
    # (1) productUpdate
    if pf:
        left = (["option changes"] if opt_steps else []) + (["variant fields"] if var_entries else [])
        err = None
        try:
            d = await _graphql(_PRODUCT_UPDATE_MUTATION, variables={"product": {"id": gid, **pf}})
            ue = (d.get("productUpdate") or {}).get("userErrors")
            if ue:
                err = f"Shopify refused it: {json.dumps(ue)[:300]}"
        except Exception as e:
            err = str(e)[:300]
        try:
            full = await _read_full_product(pid)
        except Exception as e:
            return fail(f"product fields ({', '.join(pf)})", None, f"{err or 'sent'}; the read-back failed ({str(e)[:150]})", left)
        diffs = _product_field_diffs(pf, full["p"])
        if diffs:
            landed = [k for k in pf if k not in diffs]
            if landed:
                done.append(f"product fields ({', '.join(landed)})")
            return fail(f"product fields ({', '.join(diffs)})", False,
                        f"{err + '; ' if err else ''}the read-back shows {', '.join(diffs)} not as sent", left)
        done.append(f"product fields ({', '.join(pf)})")
        out["product_fields"] = list(pf)
    # (2) productOptionUpdate, one option at a time
    for n, (oid, step) in enumerate(opt_steps.items()):
        label = f"option {step['values'][0]['option']['name'] if step['values'] else oid}: " + ", ".join(
            ([f"name -> {step['name']!r}"] if step["name"] else [])
            + [f"{r['old']!r} -> {r['new']!r}" for r in step["values"]])
        left = (["the next option changes"] if n + 1 < len(opt_steps) else []) + (["variant fields"] if var_entries else [])
        option_in: Dict[str, Any] = {"id": oid}
        if step["name"]:
            option_in["name"] = step["name"]
        variables = {"productId": gid, "option": option_in,
                     "optionValuesToUpdate": [{"id": r["value_id"], "name": r["new"]} for r in step["values"]]}
        err = None
        try:
            d = await _graphql(_OPTION_UPDATE_MUTATION, variables=variables)
            ue = (d.get("productOptionUpdate") or {}).get("userErrors")
            if ue:
                err = f"Shopify refused it: {json.dumps(ue)[:300]}"
        except Exception as e:
            err = str(e)[:300]
        try:
            after = await _read_full_product(pid)
        except Exception as e:
            return fail(label, None, f"{err or 'sent'}; the read-back failed ({str(e)[:150]})", left)
        o2 = next((x for x in after["options"] if x["id"] == oid), None)
        missing = []
        if o2 is None:
            missing.append("the option is gone")
        else:
            if step["name"] and o2["name"] != step["name"]:
                missing.append(f"name is {o2['name']!r}")
            names = [x["name"] for x in o2.get("optionValues") or []]
            pos = after["options"].index(o2)
            for r in step["values"]:
                n_new = sum(1 for x in after["variants"] if x["_opts"][pos] == r["new"])
                if r["old"] in names or r["new"] not in names or n_new != r["count"]:
                    missing.append(f"{r['old']!r} -> {r['new']!r} shows on {n_new} of {r['count']} variants")
        if missing:
            return fail(label, False, f"{err + '; ' if err else ''}the read-back shows {'; '.join(missing)}", left)
        done.append(label)
        full = after
        if step["name"]:
            out.setdefault("option_names", []).append(f"{oid}: -> {step['name']!r}")
        for r in step["values"]:
            note = f" ({r['unlisted']} of them were not in this call: a value is renamed on every variant that has it)" if r["unlisted"] else ""
            out.setdefault("option_values", []).append(
                f"{r['option']['name']}: {r['old']!r} -> {r['new']!r} on {r['count']} variants{note}")
    # (3) variant fields and image links
    if var_entries:
        try:
            res = await _write_variants_verified(pid, var_entries)
        except VariantWriteError as e:
            if not done:
                return f"Error: {e}{mf_note}"
            return f"Error: PARTIALLY WRITTEN: product {pid}: written and read back: {'; '.join(done)}. Variants: {e}{mf_note}"
        out["variants"] = res
        out["images_linked"] = sum(1 for e in var_entries if "mediaId" in e)
    out["verified"] = True
    return _fmt(out)


def _is_rest_variant_limit(err: Exception) -> bool:
    """Shopify's REST refusal for a product with more than 100 variants."""
    body = str(err)
    if isinstance(err, httpx.HTTPStatusError):
        try:
            body = json.dumps(err.response.json())
        except Exception:
            body = err.response.text
    return "more than 100 variants" in body or "2024-04 or later" in body


# ═══════════════════════════════════════════════════════════════════════════
# PRODUCTS
# ═══════════════════════════════════════════════════════════════════════════

class ListProductsInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    limit:          Optional[int]  = Field(default=50, ge=1, le=250, description="Max products to return (1-250)")
    status:         Optional[str]  = Field(default=None, description="Filter by status: active, archived, draft")
    product_type:   Optional[str]  = Field(default=None, description="Filter by product type")
    vendor:         Optional[str]  = Field(default=None, description="Filter by vendor name")
    collection_id:  Optional[int]  = Field(default=None, description="Filter by collection ID")
    since_id:       Optional[int]  = Field(default=None, description="Pagination: return products after this ID")
    fields:         Optional[str]  = Field(default=None, description="Comma-separated fields to include")


@mcp.tool(
    name="shopify_list_products",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_products(params: ListProductsInput) -> str:
    """List products from the Shopify store with optional filters."""
    try:
        p: Dict[str, Any] = {"limit": params.limit}
        for field in ["status", "product_type", "vendor", "collection_id", "since_id", "fields"]:
            val = getattr(params, field)
            if val is not None:
                p[field] = val
        data     = await _request("GET", "products.json", params=p)
        products = data.get("products", [])
        await _flag_cut_variant_lists(products)
        return _fmt({"count": len(products), "products": products})
    except Exception as e:
        return _error(e)


class GetProductInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: int = Field(..., description="The Shopify product ID")


@mcp.tool(
    name="shopify_get_product",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_product(params: GetProductInput) -> str:
    """Retrieve a single product by ID, with ALL its variants and its images.

    The product fields, option names and variant values are cross-checked against a fresh GraphQL read: REST can serve
    an older version right after a write. Fields where REST was behind come from GraphQL and are named in
    `_rest_stale`; `_fresh_check` says whether the check ran; `_seo` holds the SEO title and description.

    REST lists at most 100 variants. When a product has more, they are all read through GraphQL (paginated) and the
    first 100 are cross-checked against REST's: `_variants_total`, `_variants_truncated: false`, `_variants_source`.
    When that cannot be done, the REST 100 come back flagged `_variants_truncated` (true, or "unknown" when the total
    could not be read): never plan a write from such a list."""
    try:
        data = await _request("GET", f"products/{params.product_id}.json")
        prod = data.get("product", data)
        variants = prod.get("variants") if isinstance(prod, dict) else None
        if isinstance(variants, list) and len(variants) >= REST_VARIANT_LIMIT:
            total = None
            try:
                d = await _graphql(
                    "query variantsCount($id: ID!) { product(id: $id) { variantsCount { count } } }",
                    variables={"id": f"gid://shopify/Product/{params.product_id}"},
                )
                total = (((d.get("product") or {}).get("variantsCount")) or {}).get("count")
            except Exception as e:
                logger.warning(f"variantsCount for product {params.product_id} could not be read: {e}")
            if not isinstance(total, int):
                prod["_variants_truncated"] = "unknown"
                prod["_variants_note"] = (
                    f"REST lists at most {REST_VARIANT_LIMIT} variants and the total could not be read: this list may be "
                    "incomplete. Do not plan a write from it.")
            elif total > len(variants):
                why = None
                try:
                    full = await _read_full_product(params.product_id, prod.get("images"))
                    bad = _cross_check_rest(variants, full)
                    if bad:
                        fv = full["variants"]
                        seen = (f"GraphQL showed an image id on {sum(1 for x in fv if x['_own_img'] is not None)} and a "
                                f"media on {sum(1 for x in fv if x['_media'])} of {len(fv)} variants; "
                                f"{len(full['media_to_image'])} of {full['media_count']} media mapped to an image"
                                + (f"; conflicting proofs: {'; '.join(full['map_conflicts'][:3])}" if full["map_conflicts"] else ""))
                        why = f"the cross-check against REST failed ({'; '.join(bad[:5])}; {seen})"
                except Exception as e:
                    why = f"the full read through GraphQL failed ({str(e)[:200]})"
                if why is None:
                    # REST's own records for the variants it lists (all their fields), GraphQL's for the rest.
                    rest_ids = {r.get("id") for r in variants}
                    prod["variants"] = list(variants) + [_rest_variant(params.product_id, v, full)
                                                         for v in full["variants"] if v["_num"] not in rest_ids]
                    prod["_variants_truncated"] = False
                    prod["_variants_total"] = len(full["variants"])
                    prod["_variants_source"] = (f"GraphQL: all {len(full['variants'])} variants (REST lists at most "
                                                f"{REST_VARIANT_LIMIT}); REST's first {len(variants)} cross-checked; "
                                                f"{len(full['media_to_image'])} of {full['media_count']} media proven "
                                                f"to an image (an image link can be written only to those)")
                    prod["_variants_note"] = (f"The first {len(variants)} are REST's records; variants "
                                              f"{len(variants) + 1}-{len(full['variants'])} were read through GraphQL "
                                              "and lack inventory_item_id, inventory_management, requires_shipping, "
                                              "weight, weight_unit, grams, old_inventory_quantity, fulfillment_service, "
                                              "created_at and updated_at.")
                else:
                    prod["_variants_truncated"] = True
                    prod["_variants_total"] = total
                    prod["_variants_note"] = (
                        f"Only the first {len(variants)} of {total} variants are listed: {why}. Do not plan a write "
                        f"from this list.")
            else:
                prod["_variants_total"] = total
        if isinstance(prod, dict) and prod.get("id"):
            # REST can serve an older version right after a write (8-12-2026): cross-check against GraphQL.
            await _freshen_product(prod, params.product_id)
        return _fmt(prod)
    except Exception as e:
        return _error(e)


class CreateProductInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    title:        str                        = Field(..., min_length=1, description="Product title")
    body_html:    Optional[str]              = Field(default=None, description="HTML description")
    vendor:       Optional[str]              = Field(default=None)
    product_type: Optional[str]              = Field(default=None)
    tags:         Optional[str]              = Field(default=None, description="Comma-separated tags")
    status:       Optional[str]              = Field(default="draft", description="active, archived, or draft")
    variants:     Optional[List[Dict[str, Any]]] = Field(default=None, description="Variant objects with price, sku, etc.")
    options:      Optional[List[Dict[str, Any]]] = Field(default=None, description="Product options (Size, Color, etc.)")
    images:       Optional[List[Dict[str, Any]]] = Field(default=None, description="Image objects with src URL")


@mcp.tool(
    name="shopify_create_product",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_product(params: CreateProductInput) -> str:
    """Create a new product in the Shopify store."""
    try:
        product: Dict[str, Any] = {"title": params.title}
        for field in ["body_html", "vendor", "product_type", "tags", "status", "variants", "options", "images"]:
            val = getattr(params, field)
            if val is not None:
                product[field] = val
        data = await _request("POST", "products.json", body={"product": product})
        return _fmt(data.get("product", data))
    except Exception as e:
        return _error(e)


class UpdateProductInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    product_id:   int            = Field(..., description="Product ID to update")
    title:        Optional[str]  = Field(default=None)
    body_html:    Optional[str]  = Field(default=None)
    vendor:       Optional[str]  = Field(default=None)
    product_type: Optional[str]  = Field(default=None)
    tags:         Optional[str]  = Field(default=None)
    status:       Optional[str]  = Field(default=None, description="active, archived, or draft")
    variants:     Optional[List[Dict[str, Any]]] = Field(default=None, description="Variant objects with id, price, option1/option2/option3, etc.")
    options:      Optional[List[Dict[str, Any]]] = Field(default=None, description="Product options with id and name (e.g. to rename 'Color' to 'Colour'). Entries without an id or with values are refused unless replace_options is true.")
    images:       Optional[List[Dict[str, Any]]] = Field(default=None, description="Image objects with src URL")
    handle:       Optional[str]  = Field(default=None, description="URL handle / slug for the product")
    published_at: Optional[str]  = Field(default=None, description="ISO 8601 publish date (e.g. '2026-04-21T09:00:00Z'). Combined with status='active', schedules future publication. Set to null to unpublish.")
    metafields_global_title_tag:       Optional[str] = Field(default=None, description="SEO title tag")
    metafields_global_description_tag: Optional[str] = Field(default=None, description="SEO meta description")
    delete_missing_variants: Optional[bool] = Field(default=None, description="With variants: the list is the product's COMPLETE variant list, and a variant left out is deleted. Without this flag such a list is refused (nothing written). Never on a product over 100 variants.")
    rename_whole_value: Optional[bool] = Field(default=None, description="On a product over 100 variants an option value is renamed on EVERY variant that has it. Without this flag, a rename where some of those variants are not in the call is refused.")
    replace_options: Optional[bool] = Field(default=None, description="Allows an options list with entries without an id or with a values list. Shopify then REBUILDS the options and can delete and recreate every variant (stock, order and feed links lost). Without this flag such options are refused. To rename an option send its id and name only.")
    metafields: Optional[List[Dict[str, Any]]] = Field(default=None, description="Product metafields for Google Shopping. Each dict needs: namespace, key, value, type. Example: [{\"namespace\": \"shopify\", \"key\": \"target-gender\", \"value\": \"Female\", \"type\": \"string\"}, {\"namespace\": \"shopify\", \"key\": \"dress-occasion\", \"value\": \"Wedding\", \"type\": \"string\"}]. Common keys: age-group, color-pattern, dress-occasion, dress-style, fabric, neckline, skirt-dress-length-type, sleeve-length-type, target-gender, fit.")

async def _get_online_store_publication_id() -> Optional[str]:
    """Fetch the Online Store publication GID via GraphQL. Cached implicitly per-request."""
    query = """
    query { publications(first: 25) { nodes { id name } } }
    """
    data = await _graphql(query)
    for pub in data.get("publications", {}).get("nodes", []):
        if "online store" in (pub.get("name") or "").lower():
            return pub["id"]
    # Fallback: first publication
    pubs = data.get("publications", {}).get("nodes", [])
    return pubs[0]["id"] if pubs else None


@mcp.tool(
    name="shopify_update_product",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_product(params: UpdateProductInput) -> str:
    """Update an existing product. Only provided fields are changed.

    To rename a variant option (e.g. 'Color' to 'Colour'), include the options array with the existing option id and new name:
        options=[{"id": 10240203915373, "name": "Colour"}]

    To schedule future publication: pass status='active' + published_at=<future ISO date>.
    This uses GraphQL publishablePublish internally since REST cannot schedule.

    The answer is built from a fresh GraphQL read AFTER the write (`_read_back`), never from REST's echo or from the
    input: a sent field that does not read back is an error (NOT AS SENT), a read-back that fails is UNKNOWN.
    `_read_back.not_checked` lists what cannot be read back this way (e.g. image_id, published_at).
    """
    try:
        # Hold as draft: a status that makes the product live, or a publish date, is checked before anything is sent.
        if _makes_live(params.status, params.published_at):
            why = await _hold_refusal([params.product_id])
            if why:
                return f"Error: NOT WRITTEN: product {params.product_id}: {why}"
        # A REST product PUT REPLACES the variant list: check the list against the product's real variants BEFORE
        # anything is written (metafields included). Iris incident 7-12-2026: 104 variants read as 100, 4 deleted.
        vplan = None
        if params.variants is not None:
            refusal, vplan = await _guard_variant_list(params.product_id, params.variants, bool(params.delete_missing_variants))
            if refusal:
                return refusal
        elif params.delete_missing_variants:
            return f"Error: NOT WRITTEN: product {params.product_id}: delete_missing_variants needs the variants list."
        # options without an id or with a values list make Shopify rebuild the options, and with them the variants.
        oplan = None
        risky = _risky_options(params.options or [])
        if params.replace_options and not params.options:
            return f"Error: NOT WRITTEN: product {params.product_id}: replace_options needs the options list."
        if risky and not params.replace_options:
            return (f"Error: NOT WRITTEN: product {params.product_id}: nothing was written: {'; '.join(risky[:10])}. "
                    f"A product write with such options makes Shopify rebuild the options, and it can delete and "
                    f"create again every variant (stock, order and feed links lost). To rename an option send its id "
                    f"and the new name only; to rename a value send the variants (with ids) with the new option1-3. "
                    f"Only if you really want to REPLACE the options: replace_options: true.")
        if params.options and not params.replace_options:
            why = await _check_option_list(params.product_id, params.options)
            if why:
                return f"Error: NOT WRITTEN: product {params.product_id}: nothing was written: {why}."
        if params.replace_options:
            try:
                oplan = {"before": [h["num"] for h in await _read_variant_ids(params.product_id)]}
            except Exception as e:
                return (f"Error: NOT WRITTEN: product {params.product_id}: its variants could not be read before "
                        f"replacing the options ({str(e)[:150]}); nothing was written.")

        # Detect scheduling intent: future published_at means "schedule" not "publish now"
        schedule_date = None
        if params.published_at:
            try:
                from datetime import datetime, timezone
                pub_dt = datetime.fromisoformat(params.published_at.replace("Z", "+00:00"))
                now = datetime.now(timezone.utc)
                if pub_dt > now:
                    schedule_date = params.published_at
            except Exception:
                pass  # If we can't parse, fall through to REST behaviour

        # Build REST update payload — exclude published_at when scheduling (REST can't honour future dates)
        product: Dict[str, Any] = {}
        for field in ["title", "body_html", "vendor", "product_type", "tags", "status", "variants", "options", "images", "handle", "metafields_global_title_tag", "metafields_global_description_tag"]:
            val = getattr(params, field)
            if val is not None:
                product[field] = val
        if params.published_at is not None and not schedule_date:
            product["published_at"] = params.published_at
        if vplan is not None:
            product["variants"] = vplan["variants"]

        # Handle metafields via GraphQL metafieldsSet
        metafields_result = None
        if params.metafields:
            shopify_mfs = [mf for mf in params.metafields if mf.get("namespace", "shopify") == "shopify" and "type" not in mf]
            custom_mfs = [mf for mf in params.metafields if mf.get("namespace", "shopify") != "shopify" or "type" in mf]
            gql_metafields = []

            # Standard Shopify category metafields (list.metaobject_reference)
            # Need to: 1) get metafield definition 2) find metaobject type 3) lookup GID by name
            # Group by key first (e.g. multiple size values → one metafield with multiple GIDs)
            from collections import defaultdict
            grouped_shopify_mfs = defaultdict(list)
            for mf in shopify_mfs:
                grouped_shopify_mfs[mf["key"]].append(mf["value"])
            # Convert back: each key gets all its values
            shopify_mfs_grouped = [{"key": k, "values": v} for k, v in grouped_shopify_mfs.items()]
            if shopify_mfs_grouped:
                for mf_group in shopify_mfs_grouped:
                    key = mf_group["key"]
                    value_names = mf_group["values"]
                    try:
                        # Step 1: Get metafield definition to find the validation metaobject type
                        def_query = """
                        query getMfDef($ns: String!, $key: String!) {
                          metafieldDefinitions(ownerType: PRODUCT, namespace: $ns, key: $key, first: 1) {
                            nodes {
                              type { name }
                              validations { name value }
                            }
                          }
                        }
                        """
                        def_data = await _graphql(def_query, variables={"ns": "shopify", "key": key})
                        def_nodes = def_data.get("metafieldDefinitions", {}).get("nodes", [])
                        if not def_nodes:
                            if not metafields_result:
                                metafields_result = {"metafields_warnings": []}
                            metafields_result.setdefault("metafields_warnings", []).append(
                                f"No metafield definition found for shopify.{key}"
                            )
                            continue

                        mf_def = def_nodes[0]
                        mf_type = mf_def.get("type", {}).get("name", "")

                        # Step 2: Find metaobject type from validations
                        mo_type = None
                        for v in mf_def.get("validations", []):
                            if v.get("name") == "metaobject_definition_id":
                                mo_def_gid = v.get("value", "")
                                if mo_def_gid:
                                    mo_def_query = """
                                    query getMoDef($id: ID!) {
                                      node(id: $id) {
                                        ... on MetaobjectDefinition { type }
                                      }
                                    }
                                    """
                                    mo_def_data = await _graphql(mo_def_query, variables={"id": mo_def_gid})
                                    mo_type = mo_def_data.get("node", {}).get("type")

                        if not mo_type:
                            if not metafields_result:
                                metafields_result = {"metafields_warnings": []}
                            metafields_result.setdefault("metafields_warnings", []).append(
                                f"Could not determine metaobject type for shopify.{key}. Type: {mf_type}"
                            )
                            continue

                        # Step 3: Search metaobjects for ALL values, collect GIDs
                        mo_query = """
                        query findMO($type: String!, $q: String) {
                          metaobjects(type: $type, first: 50, query: $q) {
                            nodes { id displayName }
                          }
                        }
                        """
                        all_gids = []
                        missing = []
                        for value_name in value_names:
                            # First try: search with query parameter
                            mo_data = await _graphql(mo_query, variables={"type": mo_type, "q": value_name})
                            mo_nodes = mo_data.get("metaobjects", {}).get("nodes", [])
                            matched_gid = None
                            # Exact match on displayName (case-insensitive)
                            for mo in mo_nodes:
                                if mo.get("displayName", "").lower().strip() == value_name.lower().strip():
                                    matched_gid = mo.get("id")
                                    break
                            # If no exact match, try contains match
                            if not matched_gid:
                                for mo in mo_nodes:
                                    dn = mo.get("displayName", "").lower().strip()
                                    vn = value_name.lower().strip()
                                    if vn in dn or dn in vn:
                                        matched_gid = mo.get("id")
                                        break
                            # If still no match, fetch ALL metaobjects of this type and search
                            if not matched_gid:
                                mo_all = await _graphql(mo_query, variables={"type": mo_type, "q": None})
                                mo_all_nodes = mo_all.get("metaobjects", {}).get("nodes", [])
                                for mo in mo_all_nodes:
                                    if mo.get("displayName", "").lower().strip() == value_name.lower().strip():
                                        matched_gid = mo.get("id")
                                        break
                                # Contains fallback on full list
                                if not matched_gid:
                                    for mo in mo_all_nodes:
                                        dn = mo.get("displayName", "").lower().strip()
                                        vn = value_name.lower().strip()
                                        if vn in dn or dn in vn:
                                            matched_gid = mo.get("id")
                                            break
                            # NEVER fall back to first random result
                            if matched_gid:
                                all_gids.append(matched_gid)
                            else:
                                # Report available values so caller knows what to use
                                avail = [mo.get("displayName") for mo in mo_nodes[:20]]
                                missing.append(f"{value_name} (available: {avail})")

                        if all_gids:
                            gql_metafields.append({
                                "ownerId": f"gid://shopify/Product/{params.product_id}",
                                "namespace": "shopify",
                                "key": key,
                                "value": json.dumps(all_gids),
                                "type": mf_type,
                            })
                        if missing:
                            if not metafields_result:
                                metafields_result = {"metafields_warnings": []}
                            metafields_result.setdefault("metafields_warnings", []).append(
                                f"Values not found for shopify.{key}: {missing}"
                            )
                    except Exception as mf_err:
                        # An error from Shopify is an error, not a side note: nothing of the call is written yet.
                        return (f"Error: NOT WRITTEN: product {params.product_id}: looking up metafield shopify.{key} "
                                f"failed ({str(mf_err)[:200]}). Nothing in this call was written.")

            # Custom metafields (non-shopify namespace or explicit type)
            for mf in custom_mfs:
                entry = {
                    "ownerId": f"gid://shopify/Product/{params.product_id}",
                    "namespace": mf.get("namespace", "custom"),
                    "key": mf["key"],
                    "value": mf["value"],
                }
                if "type" in mf:
                    entry["type"] = mf["type"]
                gql_metafields.append(entry)

            if gql_metafields:
                gql_query = """
                mutation metafieldsSet($metafields: [MetafieldsSetInput!]!) {
                  metafieldsSet(metafields: $metafields) {
                    metafields { id namespace key value type }
                    userErrors { field message }
                  }
                }
                """
                try:
                    gql_data = await _graphql(gql_query, variables={"metafields": gql_metafields})
                except Exception as mf_err:
                    return (f"Error: UNKNOWN: product {params.product_id}: writing the metafields errored "
                            f"({str(mf_err)[:200]}); they may or may not have landed. The product fields in this "
                            f"call were NOT written. Read the product's metafields before writing again.")
                user_errors = (gql_data.get("metafieldsSet") or {}).get("userErrors") or []
                if user_errors:
                    # Shopify refused: an error (it used to be a side note in a success answer).
                    return (f"Error: METAFIELDS REFUSED: product {params.product_id}: Shopify answered with userErrors: "
                            f"{json.dumps(user_errors)[:400]}. The product fields in this call were NOT written. "
                            f"Read the product's metafields before writing again.")
                else:
                    set_mfs = gql_data.get("metafieldsSet", {}).get("metafields", [])
                    if not metafields_result:
                        metafields_result = {}
                    metafields_result["metafields_set"] = len(set_mfs)
                    metafields_result["metafields"] = set_mfs

        # When scheduling: keep status as draft via REST so product stays hidden until publishDate
        if schedule_date:
            product["status"] = "draft"

        # If only metafields were provided (no product fields), skip REST call
        if not product and metafields_result is not None:
            return _fmt({"id": params.product_id, "_metafields": metafields_result})

        if vplan is not None and vplan["big"]:
            # Over REST's limit: never a REST PUT with variants (REST shows 100, the rest would be at risk).
            return await _update_over_variant_limit(params, product, schedule_date, metafields_result)
        if vplan is not None:
            # The list was checked against the variants read at the start; metafields may have taken a while since.
            changed = await _recheck_variants_before_put(params.product_id, vplan)
            if changed:
                mf_note = ""
                if metafields_result and metafields_result.get("metafields_set"):
                    mf_note = (f" The metafields in this call were already set ({metafields_result['metafields_set']}); "
                               f"the product fields and variants were not.")
                return f"Error: NOT WRITTEN: product {params.product_id}: {changed}.{mf_note}"
        try:
            data = await _request("PUT", f"products/{params.product_id}.json", body={"product": product})
        except Exception as rest_err:
            if not _is_rest_variant_limit(rest_err):
                if (vplan is not None or oplan is not None) and _shopify_refused(rest_err):
                    mf_note = ""
                    if metafields_result and metafields_result.get("metafields_set"):
                        mf_note = (f" The metafields in this call were already set "
                                   f"({metafields_result['metafields_set']}).")
                    return (f"Error: NOT WRITTEN: Shopify refused ({_put_err_text(rest_err)}): product "
                            f"{params.product_id}: the product fields and variants were not written.{mf_note}")
                if vplan is not None:
                    return await _report_failed_put(params.product_id, vplan, rest_err, product)
                if oplan is not None:
                    rep_, err_ = await _options_replaced_report(params.product_id, oplan)
                    err_txt = _put_err_text(rest_err)
                    if err_:
                        return f"{err_} The write itself errored ({err_txt})."
                    return (f"Error: THE WRITE ERRORED ({err_txt}); it may have landed. The variants read afterwards: "
                            f"{json.dumps(rep_)}. Read the product before writing again.")
                raise
            # Shopify's REST product endpoint refuses a product with more than 100 variants, and it refuses the WHOLE
            # PUT, so nothing of it was written. The only part this connector can write another way is the variant
            # fields productVariantsBulkUpdate knows (price, compare-at, sku, barcode, taxable, inventory policy).
            # Anything else in the call (title, body, options, option1-3, image_id, a status, a schedule) is NOT
            # silently dropped: then nothing is written and the answer names what could not be (7-12-2026: a push
            # of title + body + options + variant option1/image_id on a 101+ variant product came back "updated"
            # while not one field had changed).
            return await _update_over_variant_limit(params, product, schedule_date, metafields_result)

        # If scheduling, now fire the GraphQL publishablePublish with publishDate
        if schedule_date:
            pub_id = await _get_online_store_publication_id()
            if not pub_id:
                return _error(Exception("No publication found to schedule product"))

            mutation = """
            mutation publishablePublish($id: ID!, $input: [PublicationInput!]!) {
              publishablePublish(id: $id, input: $input) {
                publishable { ... on Product { id title status } }
                userErrors { field message }
              }
            }
            """
            product_gid = f"gid://shopify/Product/{params.product_id}"
            pub_input = {"publicationId": pub_id, "publishDate": schedule_date}
            gql_data = await _graphql(mutation, variables={"id": product_gid, "input": [pub_input]})
            gql_result = gql_data.get("publishablePublish", {})
            if gql_result.get("userErrors"):
                return (f"Error: SCHEDULE REFUSED: product {params.product_id}: the product fields were written (as "
                        f"draft), but Shopify refused the scheduled publish: {json.dumps(gql_result['userErrors'])[:300]}. "
                        f"Read the product before writing again.")
            if oplan is not None:
                rep_, err_ = await _options_replaced_report(params.product_id, oplan)
                if err_:
                    return err_
            if vplan is not None:
                bad = await _check_variant_list_after(params.product_id, vplan)
                if bad:
                    return f"Error: {bad}"
            # The answer comes from a fresh read after the write, never from REST's echo or from the input.
            prod, err_ = await _built_from_read_back(params.product_id, product, data.get("product", data),
                                                     (f" The metafields in this call were set before the product write ({metafields_result['metafields_set']})."
                     if metafields_result and metafields_result.get("metafields_set") else ""))
            if err_:
                return err_
            prod["_scheduled"] = {"publishDate": schedule_date, "publicationId": pub_id}
            if oplan is not None:
                prod["_options_replaced"] = rep_
            if metafields_result:
                prod["_metafields"] = metafields_result
            return _fmt(prod)

        rep_ = None
        if oplan is not None:
            rep_, err_ = await _options_replaced_report(params.product_id, oplan)
            if err_:
                return err_
        if vplan is not None:
            bad = await _check_variant_list_after(params.product_id, vplan)
            if bad:
                return f"Error: {bad}"
        # The answer comes from a fresh read after the write, never from REST's echo or from the input
        # (8-12-2026: REST answered and read the old title while the write had landed, and the reverse can happen).
        result, err_ = await _built_from_read_back(params.product_id, product, data.get("product", data),
                                                   (f" The metafields in this call were set before the product write ({metafields_result['metafields_set']})."
                     if metafields_result and metafields_result.get("metafields_set") else ""))
        if err_:
            return err_
        if metafields_result:
            result["_metafields"] = metafields_result
        if oplan is not None:
            result["_options_replaced"] = rep_
        if vplan is not None:
            result["_variants_check"] = {"verified": True, "variants": len(vplan["keep"]) + vplan["new"],
                                         "deleted": len(vplan["delete"]), "created": vplan["new"]}
        return _fmt(result)
    except Exception as e:
        # Always an error the caller can see as one (a bare "Validation error: ..." read like a message).
        return f"Error: {_error(e)}"


async def _update_over_variant_limit(params: "UpdateProductInput", product: Dict[str, Any],
                                     schedule_date: Optional[str], metafields_result: Optional[Dict[str, Any]]) -> str:
    """shopify_update_product on a product REST will not write (more than REST_VARIANT_LIMIT variants).

    A call with only the basic variant fields goes straight to productVariantsBulkUpdate (chunked, read back);
    anything else goes through _write_big_product (checked against a full read, written in steps, read back)."""
    pid = params.product_id
    mf_note = ""
    if metafields_result:
        mf_note = (" The metafields in this call were handled BEFORE this (see _metafields): "
                   + json.dumps(metafields_result, default=str)[:300])
    only_variants = set(product) <= {"variants"} and not schedule_date and bool(params.variants)
    if only_variants:
        inputs, problems = _variant_inputs(params.variants or [], zero_compare_clears=True)
        basic_only = all(isinstance(v, dict) and all(k == "id" or k in _VARIANT_KEY_TO_GQL for k in v)
                         for v in params.variants or [])
        if problems and basic_only:
            # Only basic variant fields, but some cannot be written (no id, listed twice, empty): refuse, nothing sent.
            return (f"Error: NOT WRITTEN: product {pid}: {'; '.join(problems[:15])}"
                    f"{' ...' if len(problems) > 15 else ''}. Nothing was written.{mf_note}")
        if not problems:
            try:
                res = await _write_variants_verified(pid, inputs)
            except VariantWriteError as e:
                return f"Error: {e}{mf_note}"
            out: Dict[str, Any] = {
                "product_id": pid,
                "_fallback": f"productVariantsBulkUpdate (REST {REST_VARIANT_LIMIT}-variant limit), read back",
                **res,
            }
            if metafields_result:
                out["_metafields"] = metafields_result
            return _fmt(out)
    if not product and not schedule_date:
        return (f"Error: NOT WRITTEN: product {pid} has more than {REST_VARIANT_LIMIT} variants and Shopify's REST "
                f"product endpoint refuses to write it; nothing was sent.{mf_note}")
    res_text = await _write_big_product(pid, product, bool(schedule_date), mf_note, bool(params.rename_whole_value))
    if metafields_result and not res_text.startswith("Error"):
        res = json.loads(res_text)
        res["_metafields"] = metafields_result
        return _fmt(res)
    return res_text


class DeleteProductInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: int = Field(..., description="Product ID to delete")


@mcp.tool(
    name="shopify_delete_product",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_delete_product(params: DeleteProductInput) -> str:
    """Permanently delete a product. This cannot be undone."""
    try:
        await _request("DELETE", f"products/{params.product_id}.json")
        return f"Product {params.product_id} deleted."
    except Exception as e:
        return _error(e)


_IMAGE_LINKS_QUERY = """
query imageLinks($id: ID!, $after: String) {
  product(id: $id) {
    variantsCount { count }
    variants(first: 100, after: $after) {
      pageInfo { hasNextPage endCursor }
      nodes { id image { id } }
    }
  }
}
"""


async def _read_image_links(product_id: int) -> Dict[int, int]:
    """variant id -> the REST image id it shows, for EVERY variant (GraphQL, past REST's 100), checked against
    Shopify's own count. Raises when the read is incomplete or a link cannot be understood."""
    gid = f"gid://shopify/Product/{product_id}"
    links: Dict[int, int] = {}
    seen = 0
    after = None
    total = None
    for _ in range(30):
        d = await _graphql(_IMAGE_LINKS_QUERY, variables={"id": gid, "after": after})
        prod = d.get("product")
        if not isinstance(prod, dict):
            raise RuntimeError(f"product {product_id} not found")
        total = (prod.get("variantsCount") or {}).get("count")
        conn = prod.get("variants") or {}
        for n in conn.get("nodes") or []:
            seen += 1
            img = (n.get("image") or {}).get("id")
            if img:
                num = _image_num(img)
                if num is None:
                    raise RuntimeError(f"variant {n.get('id')} shows an image id that is not a product image: {img}")
                links[int(str(n["id"]).rsplit("/", 1)[-1])] = num
        page = conn.get("pageInfo") or {}
        if not page.get("hasNextPage"):
            break
        after = page.get("endCursor")
    else:
        raise RuntimeError("more than 30 variant pages")
    if not isinstance(total, int) or total != seen:
        raise RuntimeError(f"read {seen} variants but Shopify counts {total}")
    return links


async def _read_product_images(product_id: int) -> List[Dict[str, Any]]:
    """The product's images (REST images.json), in position order."""
    imgs = list((await _request("GET", f"products/{product_id}/images.json")).get("images") or [])
    return sorted(imgs, key=lambda im: (im.get("position") or 0, im.get("id") or 0))


class DeleteProductImageInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: int = Field(..., description="Product ID the image belongs to")
    image_id: int = Field(..., description="The REST image id to delete (as shopify_get_product lists it under images)")
    unlink_variants: Optional[bool] = Field(default=False, description="The image is linked to variants: delete it anyway (those variants are left without an image). Without this flag such an image is not deleted.")
    dry_run: Optional[bool] = Field(default=False, description="Only report what would happen (the image, its linked variants, the image count before/after, or why it would be refused); nothing is deleted.")


@mcp.tool(
    name="shopify_delete_product_image",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_delete_product_image(params: DeleteProductImageInput) -> str:
    """Delete ONE image of a product (a single REST DELETE of that image, never an image list).

    Before: the image must be on the product, and the variants linked to it are read (REST and GraphQL, every
    variant); linked variants refuse the delete unless unlink_variants is true. dry_run only reports. After: the
    images are read back (that image gone, one fewer, every other image unchanged in id, file and order)."""
    pid, iid = params.product_id, params.image_id
    head = f"Error: NOT DELETED: product {pid}, image {iid}: nothing was deleted"
    try:
        images = await _read_product_images(pid)
    except Exception as e:
        return f"{head}: its images could not be read ({str(e)[:200]})."
    target = next((im for im in images if im.get("id") == iid), None)
    if target is None:
        shown = ", ".join(str(im.get("id")) for im in images[:30])
        return f"{head}: image {iid} is not on product {pid} (its images: {shown or 'none'})."
    try:
        links = await _read_image_links(pid)
    except Exception as e:
        return (f"{head}: the variants linked to the image could not be read ({str(e)[:200]}); without that read it "
                f"is not known which variants would lose their image.")
    linked = sorted({int(v) for v in target.get("variant_ids") or []} | {v for v, i in links.items() if i == iid})
    refusal = None
    if linked and not params.unlink_variants:
        refusal = (f"{head}: {len(linked)} variants show this image ({', '.join(map(str, linked[:30]))}"
                   + (f" +{len(linked) - 30} more" if len(linked) > 30 else "")
                   + "); deleting it leaves them without an image. Link them to another image first, or only if they "
                     "may lose it: unlink_variants: true.")
    plan = {"product_id": pid, "image_id": iid, "position": target.get("position"), "src": target.get("src"),
            "alt": target.get("alt"), "images_before": len(images), "images_after": len(images) - 1,
            "linked_variants": linked}
    if params.dry_run:
        return _fmt({"dry_run": True, "would_delete": refusal is None, "refusal": refusal, **plan})
    if refusal:
        return refusal

    err = None
    try:
        await _request("DELETE", f"products/{pid}/images/{iid}.json")
    except Exception as e:
        if _shopify_refused(e) and not (isinstance(e, httpx.HTTPStatusError) and e.response.status_code == 404):
            return f"Error: NOT DELETED: Shopify refused ({_put_err_text(e)}): product {pid}, image {iid}."
        err = e  # a timeout, a 5xx, a 404 (gone already?): the read-back says what is there

    err_note = f" The delete itself errored ({_put_err_text(err)})." if err is not None else ""
    try:
        after = await _read_product_images(pid)
    except Exception as e:
        return (f"Error: UNKNOWN: product {pid}, image {iid}: the delete was sent, but the images could not be read "
                f"back ({str(e)[:150]}).{err_note} Check the product before deleting again.")
    ids_after = [im.get("id") for im in after]
    if iid in ids_after:
        why = "the delete errored and" if err is not None else "Shopify answered OK, but"
        return (f"{head}: {why} the image is still there ({len(after)} images).{err_note}")
    others_before = [im for im in images if im.get("id") != iid]
    before_ids = [im.get("id") for im in others_before]
    gone = [i for i in before_ids if i not in ids_after]
    extra = [i for i in ids_after if i not in before_ids]
    problems = []
    if gone:
        problems.append(f"images {', '.join(map(str, gone[:20]))} are gone too")
    if extra:
        problems.append(f"images {', '.join(map(str, extra[:20]))} are new")
    if not gone and not extra and before_ids != ids_after:
        problems.append(f"the order of the other images changed (before {before_ids[:20]}, after {ids_after[:20]})")
    src_before = {im.get("id"): _url_key(im.get("src")) for im in others_before}
    changed = [im.get("id") for im in after if im.get("id") in src_before and _url_key(im.get("src")) != src_before[im.get("id")]]
    if changed:
        problems.append(f"images {', '.join(map(str, changed[:20]))} show another file")
    if problems:
        return (f"Error: DELETED, BUT THE OTHER IMAGES CHANGED: product {pid}: image {iid} is gone "
                f"({len(images)} -> {len(after)} images), and {'; '.join(problems)}.{err_note}")
    result = {"deleted": iid, "product_id": pid, "images_before": len(images), "images_after": len(after),
              "others_unchanged": True, "unlinked_variants": linked}
    if err is not None:
        return (f"Error: DELETED, BUT THE ANSWER WAS LOST: the delete errored ({_put_err_text(err)}); read back, the "
                f"image is gone and the other images are unchanged: {json.dumps(result)}. Do not repeat this call.")
    return _fmt(result)


# ---------------------------------------------------------------------------
# VARIANT BULK OPERATIONS (GraphQL) — works on products with 100+ variants
# REST variant/product endpoints fail on products with >= 100 variants; these
# GraphQL-based tools work regardless.
# ---------------------------------------------------------------------------


class BulkUpdateVariantsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: int = Field(..., description="Product ID (numeric)")
    variants: List[Dict[str, Any]] = Field(
        ...,
        description=(
            "List of variant updates. Each item must have 'id' (numeric variant id). "
            "Supported fields: price (str), compareAtPrice (str or null to clear), "
            "barcode, sku, taxable, inventoryPolicy."
        ),
    )


@mcp.tool(
    name="shopify_bulk_update_variants",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_bulk_update_variants(params: BulkUpdateVariantsInput) -> str:
    """Bulk update variants on a product using GraphQL productVariantsBulkUpdate.

    Example: remove compareAtPrice on all variants:
      variants=[{"id": 123, "compareAtPrice": null}, {"id": 456, "compareAtPrice": null}, ...]

    Works on products with any number of variants (unlike REST which fails at 100+): sent in chunks of 250
    (Shopify's maximum per call) and every variant is read back. A key it cannot write (option1, image_id, ...)
    refuses the whole call instead of being dropped; a chunk that fails says what was already written.
    """
    try:
        inputs, problems = _variant_inputs(params.variants)
        if problems:
            return (f"Error: NOT WRITTEN: product {params.product_id}: these cannot be written by this tool "
                    f"(supported: price, compareAtPrice, sku, barcode, taxable, inventoryPolicy): "
                    f"{'; '.join(problems[:15])}{' ...' if len(problems) > 15 else ''}. Nothing was written.")
        if not inputs:
            return f"Error: NOT WRITTEN: product {params.product_id}: no variants were given."
        try:
            res = await _write_variants_verified(params.product_id, inputs)
        except VariantWriteError as e:
            return f"Error: {e}"
        return _fmt({"product_id": params.product_id, **res})
    except Exception as e:
        return _error(e)


class BulkDeleteVariantsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: int = Field(..., description="Product ID (numeric)")
    variant_ids: List[int] = Field(..., description="List of numeric variant IDs to delete")


@mcp.tool(
    name="shopify_bulk_delete_variants",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_bulk_delete_variants(params: BulkDeleteVariantsInput) -> str:
    """Bulk delete variants on a product using GraphQL productVariantsBulkDelete.

    Works on products with any number of variants (unlike REST which fails at 100+).
    Useful for reducing variant count below 100 to restore REST editability.
    """
    try:
        product_gid = f"gid://shopify/Product/{params.product_id}"
        variant_gids = [f"gid://shopify/ProductVariant/{vid}" for vid in params.variant_ids]

        mutation = """
        mutation productVariantsBulkDelete($productId: ID!, $variantsIds: [ID!]!) {
          productVariantsBulkDelete(productId: $productId, variantsIds: $variantsIds) {
            product { id title }
            userErrors { field message }
          }
        }
        """
        data = await _graphql(mutation, variables={"productId": product_gid, "variantsIds": variant_gids})
        result = data.get("productVariantsBulkDelete", {})
        if result.get("userErrors"):
            return _error(Exception(f"Bulk delete errors: {json.dumps(result['userErrors'])}"))
        return _fmt({
            "product_id": params.product_id,
            "deleted_count": len(variant_gids),
            "product": result.get("product"),
        })
    except Exception as e:
        return _error(e)


class BulkProductEditItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: int = Field(..., description="Numeric product ID")
    title:        Optional[str] = Field(default=None)
    body_html:    Optional[str] = Field(default=None)
    vendor:       Optional[str] = Field(default=None)
    product_type: Optional[str] = Field(default=None)
    tags:         Optional[str] = Field(default=None, description="Comma-separated tags (replaces all)")
    status:       Optional[str] = Field(default=None, description="active | draft | archived")
    handle:       Optional[str] = Field(default=None)
    metafields_global_title_tag:       Optional[str] = Field(default=None, description="SEO title")
    metafields_global_description_tag: Optional[str] = Field(default=None, description="SEO description")
    variants:     Optional[List[Dict[str, Any]]] = Field(default=None, description="Variant updates [{id, price, compareAtPrice, sku, barcode, taxable, inventoryPolicy}] via GraphQL productVariantsBulkUpdate")
    rename_whole_value: Optional[bool] = Field(default=None, description="See shopify_update_product")


class BulkEditProductsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    edits: List[BulkProductEditItem] = Field(..., description="Per-product edits, applied concurrently server-side")
    concurrency: int = Field(default=8, ge=1, le=20, description="Max products edited in parallel")


@mcp.tool(
    name="shopify_bulk_edit_products",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_bulk_edit_products(params: BulkEditProductsInput) -> str:
    """Edit MANY products in ONE call — applied CONCURRENTLY server-side with automatic
    rate-limit backoff. Use this instead of calling shopify_update_product once per product:
    a batch of dozens/hundreds runs near the Shopify rate limit instead of one slow call at a
    time.

    Each edit: scalar fields (title, body_html, vendor, product_type, tags, status, handle,
    SEO title/description) are sent in one REST product PUT; optional `variants` go through
    GraphQL productVariantsBulkUpdate. (For complex category/metaobject metafields, use
    shopify_update_product per product.)

    Example — set 50 products to draft:
      edits=[{"product_id": 111, "status": "draft"}, {"product_id": 222, "status": "draft"}, ...]

    An edit that sets status active of a product held as draft in EcomTakeover is refused whole (nothing
    sent for that product, listed in held_as_draft); the other edits go ahead. Draft, archive and every
    other field never ask about holds.
    """
    SCALAR = ["title", "body_html", "vendor", "product_type", "tags", "status", "handle",
              "metafields_global_title_tag", "metafields_global_description_tag"]
    sem = asyncio.Semaphore(params.concurrency)

    async def apply_one(item: BulkProductEditItem) -> Dict[str, Any]:
        async with sem:
            try:
                # Hold as draft: this product's edit is refused whole (nothing sent) when it would make it live.
                if _makes_live(item.status, None):
                    why = await _hold_refusal([item.product_id])
                    if why:
                        return {"product_id": item.product_id, "ok": False, "written": False, "error": why}
                product: Dict[str, Any] = {}
                for f in SCALAR:
                    v = getattr(item, f)
                    if v is not None:
                        product[f] = v
                # Variants are checked BEFORE anything is sent: a key that cannot be written refuses this product's
                # edit instead of being dropped after its scalar fields were already written.
                inputs: List[Dict[str, Any]] = []
                if item.variants:
                    inputs, problems = _variant_inputs(item.variants)
                    if problems:
                        return {"product_id": item.product_id, "ok": False, "written": False,
                                "error": ("NOT WRITTEN: cannot write " + "; ".join(problems[:10])
                                          + " (supported: price, compareAtPrice, sku, barcode, taxable, inventoryPolicy)")[:400]}
                if product:
                    try:
                        await _request("PUT", f"products/{item.product_id}.json",
                                       body={"product": {"id": item.product_id, **product}})
                    except Exception as rest_err:
                        if _is_rest_variant_limit(rest_err):
                            # REST wrote nothing: write the whole edit (fields + variants) through GraphQL instead.
                            text = await _write_big_product(
                                item.product_id, {**product, **({"variants": item.variants} if item.variants else {})}, False,
                                rename_whole_value=bool(item.rename_whole_value))
                            if text.startswith("Error"):
                                return {"product_id": item.product_id, "ok": False, "error": text[7:][:500]}
                            return {"product_id": item.product_id, "ok": True, "graphql": json.loads(text)}
                        raise
                if inputs:
                    try:
                        res = await _write_variants_verified(item.product_id, inputs)
                    except VariantWriteError as e:
                        pre = f"product fields ({', '.join(product)}) WERE written; variants: " if product else ""
                        return {"product_id": item.product_id, "ok": False, "error": (pre + str(e))[:500]}
                    return {"product_id": item.product_id, "ok": True, "variants": res}
                return {"product_id": item.product_id, "ok": True}
            except Exception as e:
                return {"product_id": item.product_id, "ok": False, "error": str(e)[:300]}

    results = await asyncio.gather(*[apply_one(e) for e in params.edits])
    failed = [r for r in results if not r.get("ok")]
    return _fmt({
        "total": len(results),
        "succeeded": len(results) - len(failed),
        "failed": len(failed),
        "errors": failed[:20],
        **_hold_summary(failed),
    })


# ---------------------------------------------------------------------------
# PRODUCT PUBLISHING / SCHEDULING (GraphQL Admin API)
# Use these to schedule a product to auto-publish at a future date.
# Flow: (1) list_publications to find the Online Store publication id once,
#       (2) schedule_product with that id + future publishDate.
# ---------------------------------------------------------------------------


class ListPublicationsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = Field(default=25, ge=1, le=100, description="Max publications to return")


@mcp.tool(
    name="shopify_list_publications",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_publications(params: ListPublicationsInput) -> str:
    """List all sales channel publications (Online Store, POS, etc.). Use the id with shopify_schedule_product."""
    try:
        query = """
        query listPublications($first: Int!) {
          publications(first: $first) {
            nodes {
              id
              name
            }
          }
        }
        """
        data = await _graphql(query, variables={"first": params.limit})
        pubs = data.get("publications", {}).get("nodes", [])
        return _fmt({"count": len(pubs), "publications": pubs})
    except Exception as e:
        return _error(e)


class ScheduleProductInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id:     int  = Field(..., description="Numeric product ID (e.g. 8049138073709)")
    publication_id: str  = Field(..., description="Publication GID from shopify_list_publications (e.g. 'gid://shopify/Publication/12345')")
    publish_date:   Optional[str] = Field(default=None, description="ISO 8601 datetime to publish (e.g. '2026-04-25T09:00:00Z'). Omit to publish immediately.")


@mcp.tool(
    name="shopify_schedule_product",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_schedule_product(params: ScheduleProductInput) -> str:
    """Schedule (or immediately publish) a product on a given publication/channel. Uses GraphQL publishablePublish mutation.

    To schedule: provide a future publish_date (ISO 8601). The product will auto-publish at that time.
    To publish now: omit publish_date.
    Product status must be 'active' (not 'draft') — set via shopify_update_product first if needed.
    A product held as draft in EcomTakeover is refused (nothing sent): release the hold in the app first.
    """
    try:
        why = await _hold_refusal([params.product_id])
        if why:
            return f"Error: NOT WRITTEN: product {params.product_id}: {why}"
        pub_input: Dict[str, Any] = {"publicationId": params.publication_id}
        if params.publish_date is not None:
            pub_input["publishDate"] = params.publish_date

        mutation = """
        mutation publishablePublish($id: ID!, $input: [PublicationInput!]!) {
          publishablePublish(id: $id, input: $input) {
            publishable {
              ... on Product {
                id
                title
                status
                publishedOnPublication(publicationId: "%s")
              }
            }
            userErrors {
              field
              message
            }
          }
        }
        """ % params.publication_id

        product_gid = f"gid://shopify/Product/{params.product_id}"
        data = await _graphql(mutation, variables={"id": product_gid, "input": [pub_input]})
        result = data.get("publishablePublish", {})

        if result.get("userErrors"):
            return _error(Exception(f"Publish errors: {json.dumps(result['userErrors'])}"))

        return _fmt(result.get("publishable", result))
    except Exception as e:
        return _error(e)


class BulkPublishProductsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_ids:    List[int] = Field(..., description="Numeric product IDs to publish/schedule")
    publish_date:   Optional[str] = Field(default=None, description="ISO 8601 datetime to schedule (e.g. '2026-04-25T09:00:00Z'). Omit to publish NOW.")
    publication_id: Optional[str] = Field(default=None, description="Publication GID. Omit to auto-resolve the Online Store channel.")
    set_active:     bool = Field(default=True, description="Set each product status=active first (required to publish drafts).")
    concurrency:    int = Field(default=8, ge=1, le=20, description="Max products published in parallel")


@mcp.tool(
    name="shopify_bulk_publish_products",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_bulk_publish_products(params: BulkPublishProductsInput) -> str:
    """Publish or SCHEDULE MANY products in ONE call — applied CONCURRENTLY server-side with
    rate-limit backoff. Use this for "publish/schedule all draft products" instead of calling
    shopify_schedule_product once per product (which is one slow round-trip each).

    - Publish now: omit publish_date.
    - Schedule: set publish_date to a future ISO datetime (product goes active now but only
      appears on the channel at that date).
    The Online Store publication is auto-resolved once; set_active=True flips drafts to active
    first (required before publishing). Per-product errors are returned, not fatal.
    A product held as draft in EcomTakeover is refused on its own (nothing sent for it, listed in
    held_as_draft); the others go ahead. When the holds cannot be checked, no product is made live
    (listed in hold_not_checked).
    """
    try:
        pub_id = params.publication_id
        if not pub_id:
            d = await _graphql("query { publications(first: 25) { nodes { id name } } }")
            nodes = (d.get("publications") or {}).get("nodes") or []
            online = next((n for n in nodes if "online store" in str(n.get("name", "")).lower()), None)
            chosen = online or (nodes[0] if nodes else None)
            if not chosen:
                return _error(Exception("No sales-channel publication found to publish to."))
            pub_id = chosen["id"]
    except Exception as e:
        return _error(e)

    pub_input: Dict[str, Any] = {"publicationId": pub_id}
    if params.publish_date is not None:
        pub_input["publishDate"] = params.publish_date
    mutation = """
    mutation pub($id: ID!, $input: [PublicationInput!]!) {
      publishablePublish(id: $id, input: $input) {
        userErrors { field message }
      }
    }
    """
    sem = asyncio.Semaphore(params.concurrency)

    async def publish_one(pid: int) -> Dict[str, Any]:
        async with sem:
            try:
                # Hold as draft: a held product is neither set active nor published (nothing sent for it).
                why = await _hold_refusal([pid])
                if why:
                    return {"product_id": pid, "ok": False, "written": False, "error": why}
                if params.set_active:
                    await _request("PUT", f"products/{pid}.json", body={"product": {"id": pid, "status": "active"}})
                d = await _graphql(mutation, variables={"id": f"gid://shopify/Product/{pid}", "input": [pub_input]})
                ue = (d.get("publishablePublish") or {}).get("userErrors") or []
                if ue:
                    return {"product_id": pid, "ok": False, "error": json.dumps(ue)[:300]}
                return {"product_id": pid, "ok": True}
            except Exception as e:
                return {"product_id": pid, "ok": False, "error": str(e)[:300]}

    results = await asyncio.gather(*[publish_one(p) for p in params.product_ids])
    failed = [r for r in results if not r.get("ok")]
    return _fmt({
        "total": len(results),
        "succeeded": len(results) - len(failed),
        "failed": len(failed),
        "publication_id": pub_id,
        "scheduled_for": params.publish_date or "now",
        "errors": failed[:20],
        **_hold_summary(failed),
    })


class ProductCountInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    status:       Optional[str] = Field(default=None, description="active, archived, or draft")
    vendor:       Optional[str] = Field(default=None)
    product_type: Optional[str] = Field(default=None)


@mcp.tool(
    name="shopify_count_products",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_count_products(params: ProductCountInput) -> str:
    """Get the total count of products, optionally filtered."""
    try:
        p: Dict[str, Any] = {}
        for field in ["status", "vendor", "product_type"]:
            val = getattr(params, field)
            if val is not None:
                p[field] = val
        data = await _request("GET", "products/count.json", params=p)
        return _fmt(data)
    except Exception as e:
        return _error(e)


# ═══════════════════════════════════════════════════════════════════════════
# ORDERS
# ═══════════════════════════════════════════════════════════════════════════

class ListOrdersInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    limit:               Optional[int] = Field(default=50, ge=1, le=250)
    status:              Optional[str] = Field(default="any", description="open, closed, cancelled, any")
    financial_status:    Optional[str] = Field(default=None, description="authorized, pending, paid, refunded, voided, any")
    fulfillment_status:  Optional[str] = Field(default=None, description="shipped, partial, unshipped, unfulfilled, any")
    since_id:            Optional[int] = Field(default=None)
    created_at_min:      Optional[str] = Field(default=None, description="ISO 8601 date, e.g. 2024-01-01T00:00:00Z")
    created_at_max:      Optional[str] = Field(default=None)
    fields:              Optional[str] = Field(default=None)


@mcp.tool(
    name="shopify_list_orders",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_orders(params: ListOrdersInput) -> str:
    """List orders with optional filters for status, financial/fulfillment status, and date range."""
    try:
        p: Dict[str, Any] = {"limit": params.limit, "status": params.status}
        for field in ["financial_status", "fulfillment_status", "since_id", "created_at_min", "created_at_max", "fields"]:
            val = getattr(params, field)
            if val is not None:
                p[field] = val
        data   = await _request("GET", "orders.json", params=p)
        orders = data.get("orders", [])
        return _fmt({"count": len(orders), "orders": orders})
    except Exception as e:
        return _error(e)


class GetOrderInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    order_id: int = Field(..., description="The Shopify order ID")


@mcp.tool(
    name="shopify_get_order",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_order(params: GetOrderInput) -> str:
    """Retrieve a single order by ID with full details."""
    try:
        data = await _request("GET", f"orders/{params.order_id}.json")
        return _fmt(data.get("order", data))
    except Exception as e:
        return _error(e)


class OrderCountInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    status:             Optional[str] = Field(default="any")
    financial_status:   Optional[str] = Field(default=None)
    fulfillment_status: Optional[str] = Field(default=None)


@mcp.tool(
    name="shopify_count_orders",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_count_orders(params: OrderCountInput) -> str:
    """Get total order count, optionally filtered."""
    try:
        p: Dict[str, Any] = {"status": params.status}
        for field in ["financial_status", "fulfillment_status"]:
            val = getattr(params, field)
            if val is not None:
                p[field] = val
        data = await _request("GET", "orders/count.json", params=p)
        return _fmt(data)
    except Exception as e:
        return _error(e)


class CloseOrderInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    order_id: int = Field(..., description="Order ID to close")


@mcp.tool(
    name="shopify_close_order",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_close_order(params: CloseOrderInput) -> str:
    """Close an order (marks it as completed)."""
    try:
        data = await _request("POST", f"orders/{params.order_id}/close.json")
        return _fmt(data.get("order", data))
    except Exception as e:
        return _error(e)


class CancelOrderInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    order_id: int            = Field(..., description="Order ID to cancel")
    reason:   Optional[str]  = Field(default=None, description="customer, fraud, inventory, declined, other")
    email:    Optional[bool] = Field(default=True,  description="Send cancellation email to customer")
    restock:  Optional[bool] = Field(default=False, description="Restock line items")


@mcp.tool(
    name="shopify_cancel_order",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_cancel_order(params: CancelOrderInput) -> str:
    """Cancel an order. Optionally restock items and notify the customer."""
    try:
        body: Dict[str, Any] = {}
        for field in ["reason", "email", "restock"]:
            val = getattr(params, field)
            if val is not None:
                body[field] = val
        data = await _request("POST", f"orders/{params.order_id}/cancel.json", body=body)
        return _fmt(data.get("order", data))
    except Exception as e:
        return _error(e)


# ═══════════════════════════════════════════════════════════════════════════
# CUSTOMERS
# ═══════════════════════════════════════════════════════════════════════════

class ListCustomersInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    limit:          Optional[int] = Field(default=50, ge=1, le=250)
    since_id:       Optional[int] = Field(default=None)
    created_at_min: Optional[str] = Field(default=None, description="ISO 8601 date")
    created_at_max: Optional[str] = Field(default=None)
    fields:         Optional[str] = Field(default=None)


@mcp.tool(
    name="shopify_list_customers",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_customers(params: ListCustomersInput) -> str:
    """List customers from the store."""
    try:
        p: Dict[str, Any] = {"limit": params.limit}
        for f in ["since_id", "created_at_min", "created_at_max", "fields"]:
            val = getattr(params, f)
            if val is not None:
                p[f] = val
        data      = await _request("GET", "customers.json", params=p)
        customers = data.get("customers", [])
        return _fmt({"count": len(customers), "customers": customers})
    except Exception as e:
        return _error(e)


class SearchCustomersInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    query: str           = Field(..., min_length=1, description="Search query (name, email, etc.)")
    limit: Optional[int] = Field(default=50, ge=1, le=250)


@mcp.tool(
    name="shopify_search_customers",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_search_customers(params: SearchCustomersInput) -> str:
    """Search customers by name, email, or other fields."""
    try:
        p         = {"query": params.query, "limit": params.limit}
        data      = await _request("GET", "customers/search.json", params=p)
        customers = data.get("customers", [])
        return _fmt({"count": len(customers), "customers": customers})
    except Exception as e:
        return _error(e)


class GetCustomerInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    customer_id: int = Field(..., description="Shopify customer ID")


@mcp.tool(
    name="shopify_get_customer",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_customer(params: GetCustomerInput) -> str:
    """Retrieve a single customer by ID."""
    try:
        data = await _request("GET", f"customers/{params.customer_id}.json")
        return _fmt(data.get("customer", data))
    except Exception as e:
        return _error(e)


class CreateCustomerInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    first_name:         Optional[str]  = Field(default=None)
    last_name:          Optional[str]  = Field(default=None)
    email:              Optional[str]  = Field(default=None)
    phone:              Optional[str]  = Field(default=None)
    tags:               Optional[str]  = Field(default=None)
    note:               Optional[str]  = Field(default=None)
    addresses:          Optional[List[Dict[str, Any]]] = Field(default=None)
    send_email_invite:  Optional[bool] = Field(default=False)


@mcp.tool(
    name="shopify_create_customer",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_customer(params: CreateCustomerInput) -> str:
    """Create a new customer."""
    try:
        customer: Dict[str, Any] = {}
        for field in ["first_name", "last_name", "email", "phone", "tags", "note", "addresses", "send_email_invite"]:
            val = getattr(params, field)
            if val is not None:
                customer[field] = val
        data = await _request("POST", "customers.json", body={"customer": customer})
        return _fmt(data.get("customer", data))
    except Exception as e:
        return _error(e)


class UpdateCustomerInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    customer_id: int           = Field(..., description="Customer ID to update")
    first_name:  Optional[str] = Field(default=None)
    last_name:   Optional[str] = Field(default=None)
    email:       Optional[str] = Field(default=None)
    phone:       Optional[str] = Field(default=None)
    tags:        Optional[str] = Field(default=None)
    note:        Optional[str] = Field(default=None)


@mcp.tool(
    name="shopify_update_customer",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_customer(params: UpdateCustomerInput) -> str:
    """Update an existing customer. Only provided fields are changed."""
    try:
        customer: Dict[str, Any] = {}
        for field in ["first_name", "last_name", "email", "phone", "tags", "note"]:
            val = getattr(params, field)
            if val is not None:
                customer[field] = val
        data = await _request("PUT", f"customers/{params.customer_id}.json", body={"customer": customer})
        return _fmt(data.get("customer", data))
    except Exception as e:
        return _error(e)


class CustomerOrdersInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    customer_id: int           = Field(..., description="Customer ID")
    limit:       Optional[int] = Field(default=50, ge=1, le=250)
    status:      Optional[str] = Field(default="any")


@mcp.tool(
    name="shopify_get_customer_orders",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_customer_orders(params: CustomerOrdersInput) -> str:
    """Get all orders for a specific customer."""
    try:
        p      = {"limit": params.limit, "status": params.status}
        data   = await _request("GET", f"customers/{params.customer_id}/orders.json", params=p)
        orders = data.get("orders", [])
        return _fmt({"count": len(orders), "orders": orders})
    except Exception as e:
        return _error(e)


# ═══════════════════════════════════════════════════════════════════════════
# COLLECTIONS (Custom + Smart)
# ═══════════════════════════════════════════════════════════════════════════

class ListCollectionsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit:           Optional[int] = Field(default=50, ge=1, le=250)
    since_id:        Optional[int] = Field(default=None)
    collection_type: Optional[str] = Field(default="custom", description="'custom' or 'smart'")


@mcp.tool(
    name="shopify_list_collections",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_collections(params: ListCollectionsInput) -> str:
    """List custom or smart collections."""
    try:
        endpoint = "custom_collections.json" if params.collection_type == "custom" else "smart_collections.json"
        p: Dict[str, Any] = {"limit": params.limit}
        if params.since_id:
            p["since_id"] = params.since_id
        data = await _request("GET", endpoint, params=p)
        key  = "custom_collections" if params.collection_type == "custom" else "smart_collections"
        collections = data.get(key, [])
        return _fmt({"count": len(collections), "collections": collections})
    except Exception as e:
        return _error(e)


class GetCollectionProductsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    collection_id: int           = Field(..., description="Collection ID")
    limit:         Optional[int] = Field(default=50, ge=1, le=250)


@mcp.tool(
    name="shopify_get_collection_products",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_collection_products(params: GetCollectionProductsInput) -> str:
    """Get all products in a specific collection."""
    try:
        p        = {"limit": params.limit, "collection_id": params.collection_id}
        data     = await _request("GET", "products.json", params=p)
        products = data.get("products", [])
        await _flag_cut_variant_lists(products)
        return _fmt({"count": len(products), "products": products})
    except Exception as e:
        return _error(e)


class UpdateCollectionInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    collection_id:   int            = Field(..., description="Collection ID (numeric) to update")
    title:           Optional[str]  = Field(default=None, description="Collection title")
    body_html:       Optional[str]  = Field(default=None, description="Collection description (HTML)")
    seo_title:       Optional[str]  = Field(default=None, description="SEO page title shown in search engine results")
    seo_description: Optional[str]  = Field(default=None, description="SEO meta description shown in search engine snippets")


@mcp.tool(
    name="shopify_update_collection",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_collection(params: UpdateCollectionInput) -> str:
    """Update a collection's title, description, or SEO fields (seo_title + seo_description).
    Uses GraphQL collectionUpdate mutation — works for both custom and smart collections.
    Only provided fields are changed."""
    try:
        gid = f"gid://shopify/Collection/{params.collection_id}"
        input_obj: Dict[str, Any] = {"id": gid}

        if params.title is not None:
            input_obj["title"] = params.title
        if params.body_html is not None:
            input_obj["descriptionHtml"] = params.body_html

        seo: Dict[str, str] = {}
        if params.seo_title is not None:
            seo["title"] = params.seo_title
        if params.seo_description is not None:
            seo["description"] = params.seo_description
        if seo:
            input_obj["seo"] = seo

        query = """
        mutation collectionUpdate($input: CollectionInput!) {
          collectionUpdate(input: $input) {
            collection {
              id
              title
              seo { title description }
            }
            userErrors { field message }
          }
        }
        """
        data = await _graphql(query, variables={"input": input_obj})
        result = data.get("collectionUpdate", {})
        errors = result.get("userErrors", [])
        if errors:
            return _fmt({"error": errors})
        return _fmt(result.get("collection", {}))
    except Exception as e:
        return _error(e)


class DeleteCollectionInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    collection_id: int = Field(..., description="Collection ID (numeric) to delete")


@mcp.tool(
    name="shopify_delete_collection",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_delete_collection(params: DeleteCollectionInput) -> str:
    """Delete a collection (custom or smart) by its numeric ID.

    WARNING: destructive and cannot be undone. If the collection was published,
    its /collections/<handle> URL will start returning 404 — set up a redirect first
    if the URL may be indexed or used in ads.
    """
    try:
        gid = f"gid://shopify/Collection/{params.collection_id}"
        query = """
        mutation collectionDelete($input: CollectionDeleteInput!) {
          collectionDelete(input: $input) {
            deletedCollectionId
            userErrors { field message }
          }
        }
        """
        data = await _graphql(query, variables={"input": {"id": gid}})
        result = data.get("collectionDelete", {})
        errors = result.get("userErrors", [])
        if errors:
            return _fmt({"error": errors})
        return _fmt({"deleted": True, "collection_id": params.collection_id,
                     "deleted_gid": result.get("deletedCollectionId")})
    except Exception as e:
        return _error(e)


class SetCollectionsPublishedInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    collection_ids: List[int] = Field(..., min_length=1, max_length=250, description="Numeric collection IDs")
    published: bool = Field(..., description="false = take offline in the Online Store (reversible), true = publish again")


@mcp.tool(
    name="shopify_set_collections_published",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_set_collections_published(params: SetCollectionsPublishedInput) -> str:
    """Publish or unpublish many collections on the Online Store channel in one call.

    Unpublishing is the reversible alternative to deleting: the collection and its
    rules stay in the admin, but /collections/<handle> returns 404 and it drops out
    of the sitemap and search. Publish again with published=true. Runs one by one and
    reports per collection.
    """
    try:
        pub_id = await _get_online_store_publication_id()
        if not pub_id:
            return _fmt({"error": "Online Store publication not found"})
        name = "publishablePublish" if params.published else "publishableUnpublish"
        mutation = """
        mutation %s($id: ID!, $input: [PublicationInput!]!) {
          %s(id: $id, input: $input) { userErrors { field message } }
        }
        """ % (name, name)
        results = []
        for cid in params.collection_ids:
            try:
                data = await _graphql(mutation, variables={
                    "id": f"gid://shopify/Collection/{cid}", "input": [{"publicationId": pub_id}]})
                errors = (data.get(name) or {}).get("userErrors", [])
                results.append({"collection_id": cid, "ok": not errors, "errors": errors or None})
            except Exception as e:
                results.append({"collection_id": cid, "ok": False, "errors": _error(e)})
        ok = sum(1 for r in results if r["ok"])
        return _fmt({"published": params.published, "total": len(results), "succeeded": ok,
                     "failed": len(results) - ok, "results": [r for r in results if not r["ok"]] or "all ok"})
    except Exception as e:
        return _error(e)


# ═══════════════════════════════════════════════════════════════════════════
# INVENTORY
# ═══════════════════════════════════════════════════════════════════════════

class ListInventoryLocationsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")


@mcp.tool(
    name="shopify_list_locations",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_locations(params: ListInventoryLocationsInput) -> str:
    """List all inventory locations for the store."""
    try:
        data      = await _request("GET", "locations.json")
        locations = data.get("locations", [])
        return _fmt({"count": len(locations), "locations": locations})
    except Exception as e:
        return _error(e)


class GetInventoryLevelsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    location_id:         Optional[int] = Field(default=None, description="Filter by location ID")
    inventory_item_ids:  Optional[str] = Field(default=None, description="Comma-separated inventory item IDs")


@mcp.tool(
    name="shopify_get_inventory_levels",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_inventory_levels(params: GetInventoryLevelsInput) -> str:
    """Get inventory levels for specific locations or inventory items."""
    try:
        p: Dict[str, Any] = {}
        if params.location_id:
            p["location_ids"] = params.location_id
        if params.inventory_item_ids:
            p["inventory_item_ids"] = params.inventory_item_ids
        data   = await _request("GET", "inventory_levels.json", params=p)
        levels = data.get("inventory_levels", [])
        return _fmt({"count": len(levels), "inventory_levels": levels})
    except Exception as e:
        return _error(e)


class SetInventoryLevelInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    inventory_item_id: int = Field(..., description="Inventory item ID")
    location_id:       int = Field(..., description="Location ID")
    available:         int = Field(..., description="Available quantity to set")


@mcp.tool(
    name="shopify_set_inventory_level",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_set_inventory_level(params: SetInventoryLevelInput) -> str:
    """Set the available inventory for an item at a location."""
    try:
        body = {
            "inventory_item_id": params.inventory_item_id,
            "location_id":       params.location_id,
            "available":         params.available,
        }
        data = await _request("POST", "inventory_levels/set.json", body=body)
        return _fmt(data.get("inventory_level", data))
    except Exception as e:
        return _error(e)


# ═══════════════════════════════════════════════════════════════════════════
# FULFILLMENTS
# ═══════════════════════════════════════════════════════════════════════════

class ListFulfillmentsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    order_id: int           = Field(..., description="Order ID")
    limit:    Optional[int] = Field(default=50, ge=1, le=250)


@mcp.tool(
    name="shopify_list_fulfillments",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_fulfillments(params: ListFulfillmentsInput) -> str:
    """List fulfillments for a specific order."""
    try:
        p            = {"limit": params.limit}
        data         = await _request("GET", f"orders/{params.order_id}/fulfillments.json", params=p)
        fulfillments = data.get("fulfillments", [])
        return _fmt({"count": len(fulfillments), "fulfillments": fulfillments})
    except Exception as e:
        return _error(e)


class CreateFulfillmentInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    order_id:         int                        = Field(..., description="Order ID to fulfill")
    location_id:      int                        = Field(..., description="Location ID fulfilling from")
    tracking_number:  Optional[str]              = Field(default=None)
    tracking_company: Optional[str]              = Field(default=None, description="e.g. UPS, FedEx, USPS")
    tracking_url:     Optional[str]              = Field(default=None)
    line_items:       Optional[List[Dict[str, Any]]] = Field(default=None, description="Specific line items (omit for all)")
    notify_customer:  Optional[bool]             = Field(default=True, description="Send shipping notification email")


@mcp.tool(
    name="shopify_create_fulfillment",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_fulfillment(params: CreateFulfillmentInput) -> str:
    """Create a fulfillment for an order (ship items)."""
    try:
        fulfillment: Dict[str, Any] = {"location_id": params.location_id}
        for field in ["tracking_number", "tracking_company", "tracking_url", "line_items", "notify_customer"]:
            val = getattr(params, field)
            if val is not None:
                fulfillment[field] = val
        data = await _request(
            "POST",
            f"orders/{params.order_id}/fulfillments.json",
            body={"fulfillment": fulfillment},
        )
        return _fmt(data.get("fulfillment", data))
    except Exception as e:
        return _error(e)


# ═══════════════════════════════════════════════════════════════════════════
# SHOP INFO
# ═══════════════════════════════════════════════════════════════════════════

class EmptyInput(BaseModel):
    model_config = ConfigDict(extra="forbid")


@mcp.tool(
    name="shopify_get_shop",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_shop(params: EmptyInput) -> str:
    """Get store information: name, domain, plan, currency, timezone, etc."""
    try:
        data = await _request("GET", "shop.json")
        return _fmt(data.get("shop", data))
    except Exception as e:
        return _error(e)


# ═══════════════════════════════════════════════════════════════════════════
# WEBHOOKS
# ═══════════════════════════════════════════════════════════════════════════

class ListWebhooksInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: Optional[int] = Field(default=50, ge=1, le=250)
    topic: Optional[str] = Field(default=None, description="Filter by topic, e.g. orders/create")


@mcp.tool(
    name="shopify_list_webhooks",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_webhooks(params: ListWebhooksInput) -> str:
    """List configured webhooks."""
    try:
        p: Dict[str, Any] = {"limit": params.limit}
        if params.topic:
            p["topic"] = params.topic
        data     = await _request("GET", "webhooks.json", params=p)
        webhooks = data.get("webhooks", [])
        return _fmt({"count": len(webhooks), "webhooks": webhooks})
    except Exception as e:
        return _error(e)


class CreateWebhookInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    topic:   str           = Field(..., description="Webhook topic, e.g. orders/create, products/update")
    address: str           = Field(..., description="URL to receive the webhook POST")
    format:  Optional[str] = Field(default="json", description="json or xml")


@mcp.tool(
    name="shopify_create_webhook",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_webhook(params: CreateWebhookInput) -> str:
    """Create a new webhook subscription."""
    try:
        webhook = {"topic": params.topic, "address": params.address, "format": params.format}
        data    = await _request("POST", "webhooks.json", body={"webhook": webhook})
        return _fmt(data.get("webhook", data))
    except Exception as e:
        return _error(e)

class CreateDiscountCodeInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    code: str = Field(..., description="The discount code, e.g. WELCOME10")
    discount_type: str = Field(..., description="percentage or fixed_amount")
    value: float = Field(..., description="Discount value (e.g. 10 for 10%)")
    usage_limit: Optional[int] = Field(default=1, description="Max total uses (None = unlimited)")
    once_per_customer: bool = Field(default=True, description="Limit to one use per customer")
    starts_at: Optional[str] = Field(default=None, description="ISO 8601 start date, e.g. 2025-01-01T00:00:00Z")
    ends_at: Optional[str] = Field(default=None, description="ISO 8601 expiry date")

@mcp.tool(
    name="shopify_create_discount_code",
    annotations={"readOnlyHint": False, "destructiveHint": False,
                 "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_discount_code(params: CreateDiscountCodeInput) -> str:
    """Create a discount code with a price rule. Handles both percentage and fixed amount discounts."""
    try:
        price_rule_body = {
            "price_rule": {
                "title": params.code,
                "target_type": "line_item",
                "target_selection": "all",
                "allocation_method": "across",
                "value_type": params.discount_type,
                "value": f"-{abs(params.value)}",
                "customer_selection": "all",
                "usage_limit": params.usage_limit,
                "once_per_customer": params.once_per_customer,
                "starts_at": params.starts_at or "2020-01-01T00:00:00Z",
                **({"ends_at": params.ends_at} if params.ends_at else {}),
            }
        }
        rule = await _request("POST", "price_rules.json", body=price_rule_body)
        rule_id = rule["price_rule"]["id"]

        code_body = {"discount_code": {"code": params.code}}
        code = await _request("POST", f"price_rules/{rule_id}/discount_codes.json", body=code_body)
        return _fmt({"price_rule": rule["price_rule"], "discount_code": code["discount_code"]})
    except Exception as e:
        return _error(e)


# ═══════════════════════════════════════════════════════════════════════════
# THEMES
# ═══════════════════════════════════════════════════════════════════════════

class ListThemesInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fields: Optional[str] = Field(default=None, description="Comma-separated fields to include, e.g. id,name,role")


@mcp.tool(
    name="shopify_list_themes",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_themes(params: ListThemesInput) -> str:
    """List all themes in the store. The theme with role 'main' is the published theme."""
    try:
        p: Dict[str, Any] = {}
        if params.fields:
            p["fields"] = params.fields
        data = await _request("GET", "themes.json", params=p)
        themes = data.get("themes", [])
        return _fmt({"count": len(themes), "themes": themes})
    except Exception as e:
        return _error(e)


class GetThemeInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    theme_id: int = Field(..., description="The theme ID")


@mcp.tool(
    name="shopify_get_theme",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_theme(params: GetThemeInput) -> str:
    """Get a single theme by ID."""
    try:
        data = await _request("GET", f"themes/{params.theme_id}.json")
        return _fmt(data.get("theme", data))
    except Exception as e:
        return _error(e)


class ListThemeAssetsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    theme_id: int = Field(..., description="The theme ID")


@mcp.tool(
    name="shopify_list_theme_assets",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_theme_assets(params: ListThemeAssetsInput) -> str:
    """List all asset keys (file paths) in a theme. Returns keys like templates/index.json, sections/header.liquid, etc."""
    try:
        data = await _request("GET", f"themes/{params.theme_id}/assets.json")
        assets = data.get("assets", [])
        return _fmt({"count": len(assets), "assets": assets})
    except Exception as e:
        return _error(e)


class GetThemeAssetInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    theme_id: int = Field(..., description="The theme ID")
    asset_key: str = Field(..., description="Asset key path, e.g. templates/index.json, sections/header.liquid, config/settings_data.json")


@mcp.tool(
    name="shopify_get_theme_asset",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_theme_asset(params: GetThemeAssetInput) -> str:
    """Read a single theme file by its asset key. Returns the file content."""
    try:
        data = await _request("GET", f"themes/{params.theme_id}/assets.json", params={"asset[key]": params.asset_key})
        return _fmt(data.get("asset", data))
    except Exception as e:
        return _error(e)


class UpdateThemeAssetInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    theme_id: int = Field(..., description="The theme ID")
    asset_key: str = Field(..., description="Asset key path, e.g. templates/product.liquid, sections/header.liquid")
    value: Optional[str] = Field(default=None, description="The asset content (Liquid, JSON, CSS, JS, etc.)")
    src: Optional[str] = Field(default=None, description="URL source for the asset (for images/binary files)")


@mcp.tool(
    name="shopify_update_theme_asset",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_theme_asset(params: UpdateThemeAssetInput) -> str:
    """Create or update a theme asset (file). Use 'value' for text content (Liquid, JSON, CSS, JS) or 'src' for a URL to an image/binary file."""
    try:
        asset: Dict[str, Any] = {"key": params.asset_key}
        if params.value is not None:
            asset["value"] = params.value
        elif params.src is not None:
            asset["src"] = params.src
        else:
            return "Error: provide either 'value' (file content) or 'src' (URL)."
        data = await _request("PUT", f"themes/{params.theme_id}/assets.json", body={"asset": asset})
        return _fmt(data.get("asset", data))
    except Exception as e:
        return _error(e)


class DeleteThemeAssetInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    theme_id: int = Field(..., description="The theme ID")
    asset_key: str = Field(..., description="Asset key path to delete")


@mcp.tool(
    name="shopify_delete_theme_asset",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_delete_theme_asset(params: DeleteThemeAssetInput) -> str:
    """Delete a theme asset (file). WARNING: this is destructive and cannot be undone."""
    try:
        await _request("DELETE", f"themes/{params.theme_id}/assets.json", params={"asset[key]": params.asset_key})
        return _fmt({"deleted": params.asset_key})
    except Exception as e:
        return _error(e)


# ---------------------------------------------------------------------------
# FILES (Content > Files, GraphQL Admin API)
# Requires scopes: read_files, write_files
#
# Uploading a local file takes three steps, so the file bytes never pass
# through the MCP call:
#   1. shopify_create_staged_upload  -> returns a one-time upload URL + form fields
#   2. POST the file yourself (multipart: every returned parameter as a form
#      field, then the file as field "file") to that URL
#   3. shopify_create_file with original_source = the returned resource_url
# shopify_create_file also accepts any public https URL as original_source.
# Theme image settings reference a file as shopify://shop_images/<filename>.
# ---------------------------------------------------------------------------

class StagedUploadResource(str, Enum):
    IMAGE = "IMAGE"
    FILE = "FILE"
    VIDEO = "VIDEO"


class CreateStagedUploadInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    filename: str = Field(..., description="File name as it should appear in Shopify Files, e.g. hero-autumn.jpg")
    mime_type: str = Field(..., description="MIME type, e.g. image/jpeg, image/png, image/webp")
    file_size: Optional[int] = Field(default=None, ge=1, description="Size in bytes (required for VIDEO)")
    resource: StagedUploadResource = Field(default=StagedUploadResource.IMAGE, description="IMAGE, FILE or VIDEO")


@mcp.tool(
    name="shopify_create_staged_upload",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_staged_upload(params: CreateStagedUploadInput) -> str:
    """Step 1 of uploading a local file to Shopify Files: get a one-time upload target.

    Returns url, resource_url and parameters. Upload the file with an HTTP POST
    (multipart/form-data) to url: send every parameter as a form field in the
    given order, then the file itself as the field named "file". Then call
    shopify_create_file with original_source = resource_url.
    """
    try:
        query = """
        mutation stagedUploadsCreate($input: [StagedUploadInput!]!) {
          stagedUploadsCreate(input: $input) {
            stagedTargets { url resourceUrl parameters { name value } }
            userErrors { field message }
          }
        }
        """
        item: Dict[str, Any] = {
            "filename": params.filename,
            "mimeType": params.mime_type,
            "resource": params.resource.value,
            "httpMethod": "POST",
        }
        if params.file_size is not None:
            item["fileSize"] = str(params.file_size)
        data = await _graphql(query, variables={"input": [item]})
        result = data.get("stagedUploadsCreate", {})
        errors = result.get("userErrors", [])
        if errors:
            return _fmt({"error": errors})
        targets = result.get("stagedTargets") or []
        if not targets:
            return _fmt({"error": "No staged target returned"})
        t = targets[0]
        return _fmt({
            "url": t.get("url"),
            "resource_url": t.get("resourceUrl"),
            "parameters": t.get("parameters", []),
            "next": "POST multipart to url (parameters first, then field 'file'); then shopify_create_file(original_source=resource_url)",
        })
    except Exception as e:
        return _error(e)


class FileContentType(str, Enum):
    IMAGE = "IMAGE"
    FILE = "FILE"
    VIDEO = "VIDEO"


class CreateFileInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    original_source: str = Field(..., description="resource_url from shopify_create_staged_upload, or a public https URL")
    content_type: FileContentType = Field(default=FileContentType.IMAGE, description="IMAGE, FILE or VIDEO")
    alt: Optional[str] = Field(default=None, description="Alt text")
    wait_seconds: int = Field(default=30, ge=0, le=120, description="Wait up to this long for status READY")

    @field_validator("original_source")
    @classmethod
    def _https(cls, v: str) -> str:
        if not v.startswith("https://"):
            raise ValueError("original_source must be an https URL")
        return v


_FILE_FIELDS = """
  id
  alt
  fileStatus
  createdAt
  fileErrors { code message details }
  preview { image { url width height } }
  ... on MediaImage { image { url width height } }
  ... on GenericFile { url }
  ... on Video { sources { url mimeType } }
"""


def _file_summary(node: dict) -> dict:
    img = node.get("image") or (node.get("preview") or {}).get("image") or {}
    src = ((node.get("sources") or [{}])[0] or {}).get("url")
    url = src or img.get("url") or node.get("url") or ""
    name = url.split("?")[0].rsplit("/", 1)[-1] if url else None
    out = {
        "id": node.get("id"),
        "status": node.get("fileStatus"),
        "alt": node.get("alt"),
        "url": url or None,
        "width": img.get("width"),
        "height": img.get("height"),
        "filename": name,
        "theme_reference": f"shopify://shop_images/{name}" if name and node.get("image") else None,
    }
    if node.get("fileErrors"):
        out["errors"] = node["fileErrors"]
    return out


@mcp.tool(
    name="shopify_create_file",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_file(params: CreateFileInput) -> str:
    """Create a file in Shopify Files (Content > Files) from a staged upload or a public URL.

    Waits until the file is READY (or wait_seconds passes) and returns its id, CDN
    url, size, file name and, for images, the theme reference
    shopify://shop_images/<filename>. If a file with the same name already exists,
    Shopify adds a suffix to the new name; always use the returned filename.
    """
    try:
        mutation = """
        mutation fileCreate($files: [FileCreateInput!]!) {
          fileCreate(files: $files) {
            files { %s }
            userErrors { field message code }
          }
        }
        """ % _FILE_FIELDS
        file_input: Dict[str, Any] = {
            "originalSource": params.original_source,
            "contentType": params.content_type.value,
        }
        if params.alt is not None:
            file_input["alt"] = params.alt
        data = await _graphql(mutation, variables={"files": [file_input]})
        result = data.get("fileCreate", {})
        errors = result.get("userErrors", [])
        if errors:
            return _fmt({"error": errors})
        files = result.get("files") or []
        if not files:
            return _fmt({"error": "No file returned"})
        node = files[0]
        file_id = node.get("id")

        query = "query fileNode($id: ID!) { node(id: $id) { ... on File { %s } } }" % _FILE_FIELDS
        deadline = time.time() + params.wait_seconds
        try:
            while node.get("fileStatus") not in ("READY", "FAILED") and time.time() < deadline:
                await asyncio.sleep(2)
                d = await _graphql(query, variables={"id": file_id})
                node = d.get("node") or node
        except Exception as e:
            out = _file_summary(node)
            out["warning"] = (f"File was created; status check failed ({e}). "
                              "Check it with shopify_list_files, do not create it again.")
            return _fmt(out)
        return _fmt(_file_summary(node))
    except Exception as e:
        return _error(e)


class ListFilesInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    query: Optional[str] = Field(default=None, description="Shopify search syntax, e.g. 'filename:hero*' or 'media_type:IMAGE'")
    limit: int = Field(default=50, ge=1, le=250, description="Max files to return")


@mcp.tool(
    name="shopify_list_files",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_files(params: ListFilesInput) -> str:
    """List files in Shopify Files (Content > Files), newest first, with status, CDN url,
    size and (for images) the theme reference shopify://shop_images/<filename>."""
    try:
        query = """
        query files($first: Int!, $query: String) {
          files(first: $first, query: $query, sortKey: CREATED_AT, reverse: true) {
            nodes { %s }
          }
        }
        """ % _FILE_FIELDS
        data = await _graphql(query, variables={"first": params.limit, "query": params.query})
        nodes = (data.get("files") or {}).get("nodes", [])
        return _fmt({"count": len(nodes), "files": [_file_summary(n) for n in nodes]})
    except Exception as e:
        return _error(e)


# ---------------------------------------------------------------------------
# NAVIGATION / MENUS (GraphQL Admin API)
# Requires scopes: read_online_store_navigation, write_online_store_navigation
# ---------------------------------------------------------------------------

class ListMenusInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = Field(default=25, ge=1, le=100, description="Max menus to return")


@mcp.tool(
    name="shopify_list_menus",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_menus(params: ListMenusInput) -> str:
    """List all navigation menus in the online store."""
    try:
        query = """
        query listMenus($first: Int!) {
          menus(first: $first) {
            edges {
              node {
                id
                title
                handle
              }
            }
          }
        }
        """
        data = await _graphql(query, variables={"first": params.limit})
        menus = [edge["node"] for edge in data.get("menus", {}).get("edges", [])]
        return _fmt({"count": len(menus), "menus": menus})
    except Exception as e:
        return _error(e)


class GetMenuInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(..., description="Menu GID (e.g. 'gid://shopify/Menu/270336983233') — get from shopify_list_menus")


@mcp.tool(
    name="shopify_get_menu",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_menu(params: GetMenuInput) -> str:
    """Get a navigation menu by ID, including all items and nested sub-items."""
    try:
        query = """
        query getMenu($id: ID!) {
          menu(id: $id) {
            id
            title
            handle
            items {
              id
              title
              type
              url
              resourceId
              tags
              items {
                id
                title
                type
                url
                resourceId
                tags
                items {
                  id
                  title
                  type
                  url
                  resourceId
                  tags
                }
              }
            }
          }
        }
        """
        data = await _graphql(query, variables={"id": params.id})
        menu = data.get("menu")
        if not menu:
            return _fmt({"error": f"Menu '{params.id}' not found"})
        return _fmt(menu)
    except Exception as e:
        return _error(e)


class MenuItemInput(BaseModel):
    """A single menu item (can include nested sub-items for dropdowns)."""
    model_config = ConfigDict(extra="forbid")
    title: str = Field(..., description="Display text for the menu item")
    type: str = Field(default="HTTP", description="Item type: HTTP, COLLECTION, PRODUCT, PAGE, BLOG, SHOP_POLICY, CATALOG")
    url: Optional[str] = Field(default=None, description="URL for HTTP type items (e.g. '/collections/dresses')")
    resource_id: Optional[str] = Field(default=None, description="Shopify GID for resource types (e.g. 'gid://shopify/Collection/12345')")
    items: Optional[List["MenuItemInput"]] = Field(default=None, description="Nested sub-items for dropdown menus")


MenuItemInput.model_rebuild()


class CreateMenuInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str = Field(..., description="Menu title (e.g. 'Main menu')")
    handle: str = Field(..., description="Menu handle (e.g. 'main-menu')")
    items: List[MenuItemInput] = Field(..., description="Menu items to create")


def _build_menu_items(items: List[MenuItemInput]) -> List[dict]:
    """Convert Pydantic menu items to GraphQL MenuItemCreateInput format."""
    result = []
    for item in items:
        entry: Dict[str, Any] = {"title": item.title, "type": item.type}
        if item.url:
            entry["url"] = item.url
        if item.resource_id:
            entry["resourceId"] = item.resource_id
        if item.items:
            entry["items"] = _build_menu_items(item.items)
        result.append(entry)
    return result


@mcp.tool(
    name="shopify_create_menu",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_menu(params: CreateMenuInput) -> str:
    """Create a new navigation menu with items. Supports nested items for dropdown menus.

    Item types:
      - HTTP: custom URL (provide 'url' field, e.g. '/collections/dresses')
      - COLLECTION: link to a collection (provide 'resource_id' as GID)
      - PRODUCT: link to a product (provide 'resource_id' as GID)
      - PAGE: link to a page (provide 'resource_id' as GID)
      - BLOG: link to a blog (provide 'resource_id' as GID)
      - CATALOG: link to a catalog

    For dropdown menus, nest items inside a parent item's 'items' array.
    """
    try:
        mutation = """
        mutation menuCreate($title: String!, $handle: String!, $items: [MenuItemCreateInput!]!) {
          menuCreate(title: $title, handle: $handle, items: $items) {
            menu {
              id
              title
              handle
              items {
                id
                title
                type
                url
                items {
                  id
                  title
                  type
                  url
                }
              }
            }
            userErrors {
              field
              message
            }
          }
        }
        """
        variables = {
            "title": params.title,
            "handle": params.handle,
            "items": _build_menu_items(params.items),
        }
        data = await _graphql(mutation, variables=variables)
        result = data.get("menuCreate", {})
        if result.get("userErrors"):
            return _fmt({"errors": result["userErrors"]})
        return _fmt(result.get("menu", result))
    except Exception as e:
        return _error(e)


class UpdateMenuInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(..., description="Menu GID (e.g. 'gid://shopify/Menu/12345')")
    title: Optional[str] = Field(default=None, description="New menu title")
    items: Optional[List[MenuItemInput]] = Field(default=None, description="Complete list of menu items (replaces existing)")


@mcp.tool(
    name="shopify_update_menu",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_menu(params: UpdateMenuInput) -> str:
    """Update an existing navigation menu. Pass items to replace all menu items.
    Note: items array replaces ALL existing items — include all items you want to keep.
    """
    try:
        mutation = """
        mutation menuUpdate($id: ID!, $title: String!, $items: [MenuItemUpdateInput!]!) {
          menuUpdate(id: $id, title: $title, items: $items) {
            menu {
              id
              title
              handle
              items {
                id
                title
                type
                url
                items {
                  id
                  title
                  type
                  url
                }
              }
            }
            userErrors {
              field
              message
            }
          }
        }
        """
        variables: Dict[str, Any] = {"id": params.id}
        variables["title"] = params.title if params.title else "Main menu"
        variables["items"] = _build_menu_items(params.items) if params.items else []

        data = await _graphql(mutation, variables=variables)
        result = data.get("menuUpdate", {})
        if result.get("userErrors"):
            return _fmt({"errors": result["userErrors"]})
        return _fmt(result.get("menu", result))
    except Exception as e:
        return _error(e)


class DeleteMenuInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(..., description="Menu GID to delete (e.g. 'gid://shopify/Menu/12345')")


@mcp.tool(
    name="shopify_delete_menu",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_delete_menu(params: DeleteMenuInput) -> str:
    """Delete a navigation menu. WARNING: this is destructive and cannot be undone."""
    try:
        mutation = """
        mutation menuDelete($id: ID!) {
          menuDelete(id: $id) {
            deletedMenuId
            userErrors {
              field
              message
            }
          }
        }
        """
        data = await _graphql(mutation, variables={"id": params.id})
        result = data.get("menuDelete", {})
        if result.get("userErrors"):
            return _fmt({"errors": result["userErrors"]})
        return _fmt({"deleted": result.get("deletedMenuId")})
    except Exception as e:
        return _error(e)


# ---------------------------------------------------------------------------
# Pages  (REST — requires read_online_store_pages / write_online_store_pages)
# ---------------------------------------------------------------------------

class ListPagesInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = Field(50, ge=1, le=250, description="Max pages to return (1-250)")
    since_id: Optional[int] = Field(None, description="Restrict results to after this ID")
    title: Optional[str] = Field(None, description="Filter by page title")
    published_status: Optional[str] = Field(None, description="Filter: 'published', 'unpublished', or 'any'")


@mcp.tool(
    name="shopify_list_pages",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_pages(params: ListPagesInput) -> str:
    """List store pages (About, Contact, FAQ, etc.)."""
    try:
        qp: Dict[str, Any] = {"limit": params.limit}
        if params.since_id:
            qp["since_id"] = params.since_id
        if params.title:
            qp["title"] = params.title
        if params.published_status:
            qp["published_status"] = params.published_status
        data = await _request("GET", "pages.json", params=qp)
        return _fmt(data)
    except Exception as e:
        return _error(e)


class GetPageInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    page_id: int = Field(..., description="Page ID")


@mcp.tool(
    name="shopify_get_page",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_page(params: GetPageInput) -> str:
    """Get a single page by ID with full HTML body."""
    try:
        data = await _request("GET", f"pages/{params.page_id}.json")
        return _fmt(data)
    except Exception as e:
        return _error(e)


class CreatePageInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str = Field(..., description="Page title")
    body_html: Optional[str] = Field(None, description="HTML content of the page")
    published: bool = Field(True, description="Whether the page is visible (default true)")
    template_suffix: Optional[str] = Field(None, description="Liquid template suffix (e.g. 'contact')")
    handle: Optional[str] = Field(None, description="URL handle (auto-generated from title if omitted)")


@mcp.tool(
    name="shopify_create_page",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_page(params: CreatePageInput) -> str:
    """Create a new page (About, Contact, FAQ, etc.)."""
    try:
        page: Dict[str, Any] = {"title": params.title, "published": params.published}
        if params.body_html is not None:
            page["body_html"] = params.body_html
        if params.template_suffix:
            page["template_suffix"] = params.template_suffix
        if params.handle:
            page["handle"] = params.handle
        data = await _request("POST", "pages.json", body={"page": page})
        return _fmt(data)
    except Exception as e:
        return _error(e)


class UpdatePageInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    page_id: int = Field(..., description="Page ID to update")
    title: Optional[str] = Field(None, description="New title")
    body_html: Optional[str] = Field(None, description="New HTML content")
    published: Optional[bool] = Field(None, description="Published status")
    template_suffix: Optional[str] = Field(None, description="Liquid template suffix")
    handle: Optional[str] = Field(None, description="URL handle")


@mcp.tool(
    name="shopify_update_page",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_page(params: UpdatePageInput) -> str:
    """Update an existing page's title, body, or published status."""
    try:
        page: Dict[str, Any] = {}
        if params.title is not None:
            page["title"] = params.title
        if params.body_html is not None:
            page["body_html"] = params.body_html
        if params.published is not None:
            page["published"] = params.published
        if params.template_suffix is not None:
            page["template_suffix"] = params.template_suffix
        if params.handle is not None:
            page["handle"] = params.handle
        if not page:
            return _fmt({"error": "No fields to update"})
        data = await _request("PUT", f"pages/{params.page_id}.json", body={"page": page})
        return _fmt(data)
    except Exception as e:
        return _error(e)


class DeletePageInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    page_id: int = Field(..., description="Page ID to delete")


@mcp.tool(
    name="shopify_delete_page",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_delete_page(params: DeletePageInput) -> str:
    """Delete a page. WARNING: this is destructive and cannot be undone."""
    try:
        await _request("DELETE", f"pages/{params.page_id}.json")
        return _fmt({"deleted": True, "page_id": params.page_id})
    except Exception as e:
        return _error(e)


# ---------------------------------------------------------------------------
# Blogs & Articles  (REST — requires read_content / write_content)
# ---------------------------------------------------------------------------

class ListBlogsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = Field(50, ge=1, le=250, description="Max blogs to return")


@mcp.tool(
    name="shopify_list_blogs",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_blogs(params: ListBlogsInput) -> str:
    """List all blogs (e.g. 'News', 'Stories')."""
    try:
        data = await _request("GET", "blogs.json", params={"limit": params.limit})
        return _fmt(data)
    except Exception as e:
        return _error(e)


class ListArticlesInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    blog_id: int = Field(..., description="Blog ID to list articles from")
    limit: int = Field(50, ge=1, le=250, description="Max articles to return")
    published_status: Optional[str] = Field(None, description="Filter: 'published', 'unpublished', or 'any'")


@mcp.tool(
    name="shopify_list_articles",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_articles(params: ListArticlesInput) -> str:
    """List articles in a blog."""
    try:
        qp: Dict[str, Any] = {"limit": params.limit}
        if params.published_status:
            qp["published_status"] = params.published_status
        data = await _request("GET", f"blogs/{params.blog_id}/articles.json", params=qp)
        return _fmt(data)
    except Exception as e:
        return _error(e)


class GetArticleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    blog_id: int = Field(..., description="Blog ID")
    article_id: int = Field(..., description="Article ID")


@mcp.tool(
    name="shopify_get_article",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_article(params: GetArticleInput) -> str:
    """Get a single blog article with full body."""
    try:
        data = await _request("GET", f"blogs/{params.blog_id}/articles/{params.article_id}.json")
        return _fmt(data)
    except Exception as e:
        return _error(e)


class CreateArticleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    blog_id: int = Field(..., description="Blog ID to create the article in")
    title: str = Field(..., description="Article title")
    body_html: Optional[str] = Field(None, description="HTML content")
    author: Optional[str] = Field(None, description="Author name")
    tags: Optional[str] = Field(None, description="Comma-separated tags")
    summary_html: Optional[str] = Field(None, description="Short summary/excerpt HTML")
    published: bool = Field(True, description="Whether the article is visible")
    handle: Optional[str] = Field(None, description="URL handle")


@mcp.tool(
    name="shopify_create_article",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_article(params: CreateArticleInput) -> str:
    """Create a new blog article."""
    try:
        article: Dict[str, Any] = {"title": params.title, "published": params.published}
        if params.body_html is not None:
            article["body_html"] = params.body_html
        if params.author:
            article["author"] = params.author
        if params.tags:
            article["tags"] = params.tags
        if params.summary_html:
            article["summary_html"] = params.summary_html
        if params.handle:
            article["handle"] = params.handle
        data = await _request("POST", f"blogs/{params.blog_id}/articles.json", body={"article": article})
        return _fmt(data)
    except Exception as e:
        return _error(e)


class UpdateArticleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    blog_id: int = Field(..., description="Blog ID")
    article_id: int = Field(..., description="Article ID to update")
    title: Optional[str] = Field(None, description="New title")
    body_html: Optional[str] = Field(None, description="New HTML content")
    author: Optional[str] = Field(None, description="Author name")
    tags: Optional[str] = Field(None, description="Comma-separated tags")
    summary_html: Optional[str] = Field(None, description="Short summary/excerpt HTML")
    published: Optional[bool] = Field(None, description="Published status")
    handle: Optional[str] = Field(None, description="URL handle")


@mcp.tool(
    name="shopify_update_article",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_article(params: UpdateArticleInput) -> str:
    """Update an existing blog article."""
    try:
        article: Dict[str, Any] = {}
        if params.title is not None:
            article["title"] = params.title
        if params.body_html is not None:
            article["body_html"] = params.body_html
        if params.author is not None:
            article["author"] = params.author
        if params.tags is not None:
            article["tags"] = params.tags
        if params.summary_html is not None:
            article["summary_html"] = params.summary_html
        if params.published is not None:
            article["published"] = params.published
        if params.handle is not None:
            article["handle"] = params.handle
        if not article:
            return _fmt({"error": "No fields to update"})
        data = await _request("PUT", f"blogs/{params.blog_id}/articles/{params.article_id}.json", body={"article": article})
        return _fmt(data)
    except Exception as e:
        return _error(e)


class DeleteArticleInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    blog_id: int = Field(..., description="Blog ID")
    article_id: int = Field(..., description="Article ID to delete")


@mcp.tool(
    name="shopify_delete_article",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_delete_article(params: DeleteArticleInput) -> str:
    """Delete a blog article. WARNING: destructive and cannot be undone."""
    try:
        await _request("DELETE", f"blogs/{params.blog_id}/articles/{params.article_id}.json")
        return _fmt({"deleted": True, "blog_id": params.blog_id, "article_id": params.article_id})
    except Exception as e:
        return _error(e)


class DeleteBlogInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    blog_id: int = Field(..., description="Blog ID to delete (see shopify_list_blogs)")
    allow_with_articles: bool = Field(
        False,
        description="Safety lock: by default the delete is refused if the blog still has articles "
                    "(deleting a blog deletes all its articles). Set True only after explicit approval.",
    )


@mcp.tool(
    name="shopify_delete_blog",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_delete_blog(params: DeleteBlogInput) -> str:
    """Delete a whole blog (e.g. an empty 'News' blog that still renders an empty /blogs/news page and sits in the sitemap).
    Refuses when the blog still has articles unless allow_with_articles=True. WARNING: destructive and cannot be undone."""
    try:
        cnt = await _request("GET", f"blogs/{params.blog_id}/articles/count.json", params={"published_status": "any"})
        n = int((cnt or {}).get("count", 0))
        if n > 0 and not params.allow_with_articles:
            return _fmt({"deleted": False, "blog_id": params.blog_id, "articles": n,
                         "reason": "blog still has articles; pass allow_with_articles=true only after explicit approval"})
        await _request("DELETE", f"blogs/{params.blog_id}.json")
        return _fmt({"deleted": True, "blog_id": params.blog_id, "articles_deleted": n})
    except Exception as e:
        return _error(e)


# ---------------------------------------------------------------------------
# Policies  (REST read + GraphQL update — requires read/write_legal_policies)
# ---------------------------------------------------------------------------

class ListPoliciesInput(BaseModel):
    model_config = ConfigDict(extra="forbid")


@mcp.tool(
    name="shopify_list_policies",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_policies(params: ListPoliciesInput) -> str:
    """List all store legal policies (privacy, refund, terms, shipping, etc.)."""
    try:
        data = await _request("GET", "policies.json")
        return _fmt(data)
    except Exception as e:
        return _error(e)


class UpdatePolicyInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: str = Field(
        ...,
        description=(
            "Policy type: REFUND_POLICY, PRIVACY_POLICY, TERMS_OF_SERVICE, "
            "SHIPPING_POLICY, LEGAL_NOTICE, SUBSCRIPTION_POLICY, CONTACT_INFORMATION"
        ),
    )
    body: str = Field(..., description="HTML content of the policy")


@mcp.tool(
    name="shopify_update_policy",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_policy(params: UpdatePolicyInput) -> str:
    """Update a store legal policy (privacy, refund, terms, etc.) via GraphQL."""
    try:
        mutation = """
        mutation shopPolicyUpdate($shopPolicy: ShopPolicyInput!) {
          shopPolicyUpdate(shopPolicy: $shopPolicy) {
            shopPolicy {
              id
              type
              body
              url
            }
            userErrors {
              field
              message
            }
          }
        }
        """
        variables = {
            "shopPolicy": {
                "type": params.type,
                "body": params.body,
            }
        }
        data = await _graphql(mutation, variables=variables)
        result = data.get("shopPolicyUpdate", {})
        if result.get("userErrors"):
            return _fmt({"errors": result["userErrors"]})
        return _fmt(result.get("shopPolicy", result))
    except Exception as e:
        return _error(e)


# ---------------------------------------------------------------------------
# Markets  (REST — requires read_markets / write_markets)
# ---------------------------------------------------------------------------

class ListMarketsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")


@mcp.tool(
    name="shopify_list_markets",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_markets(params: ListMarketsInput) -> str:
    """List all markets (regions/countries the store sells to)."""
    try:
        data = await _request("GET", "markets.json")
        return _fmt(data)
    except Exception as e:
        return _error(e)


class GetMarketInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    market_id: int = Field(..., description="Market ID")


@mcp.tool(
    name="shopify_get_market",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_market(params: GetMarketInput) -> str:
    """Get a single market by ID (regions, currencies, domains)."""
    try:
        data = await _request("GET", f"markets/{params.market_id}.json")
        return _fmt(data)
    except Exception as e:
        return _error(e)


class UpdateMarketInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    market_id: int = Field(..., description="Market ID to update")
    name: Optional[str] = Field(None, description="Market name")
    enabled: Optional[bool] = Field(None, description="Enable or disable the market")


@mcp.tool(
    name="shopify_update_market",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_update_market(params: UpdateMarketInput) -> str:
    """Update a market's name or enabled status."""
    try:
        market: Dict[str, Any] = {}
        if params.name is not None:
            market["name"] = params.name
        if params.enabled is not None:
            market["enabled"] = params.enabled
        if not market:
            return _fmt({"error": "No fields to update"})
        data = await _request("PUT", f"markets/{params.market_id}.json", body={"market": market})
        return _fmt(data)
    except Exception as e:
        return _error(e)


# ---------------------------------------------------------------------------
# Redirects  (REST — requires read_content / write_content)
# ---------------------------------------------------------------------------

class ListRedirectsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = Field(50, ge=1, le=250, description="Max redirects to return")
    path: Optional[str] = Field(None, description="Filter by source path")
    target: Optional[str] = Field(None, description="Filter by target path")


@mcp.tool(
    name="shopify_list_redirects",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_list_redirects(params: ListRedirectsInput) -> str:
    """List URL redirects (301 redirects for SEO)."""
    try:
        qp: Dict[str, Any] = {"limit": params.limit}
        if params.path:
            qp["path"] = params.path
        if params.target:
            qp["target"] = params.target
        data = await _request("GET", "redirects.json", params=qp)
        return _fmt(data)
    except Exception as e:
        return _error(e)


class CreateRedirectInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    path: str = Field(..., description="Source path (e.g. '/old-page')")
    target: str = Field(..., description="Target path or full URL (e.g. '/new-page')")


@mcp.tool(
    name="shopify_create_redirect",
    annotations={"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_create_redirect(params: CreateRedirectInput) -> str:
    """Create a URL redirect (301) for SEO."""
    try:
        data = await _request("POST", "redirects.json", body={
            "redirect": {"path": params.path, "target": params.target}
        })
        return _fmt(data)
    except Exception as e:
        return _error(e)


class DeleteRedirectInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    redirect_id: int = Field(..., description="Redirect ID to delete")


@mcp.tool(
    name="shopify_delete_redirect",
    annotations={"readOnlyHint": False, "destructiveHint": True, "idempotentHint": False, "openWorldHint": True},
)
async def shopify_delete_redirect(params: DeleteRedirectInput) -> str:
    """Delete a URL redirect. WARNING: destructive."""
    try:
        await _request("DELETE", f"redirects/{params.redirect_id}.json")
        return _fmt({"deleted": True, "redirect_id": params.redirect_id})
    except Exception as e:
        return _error(e)


# ---------------------------------------------------------------------------
# Product Metafields via GraphQL (Category Metafields for Google Shopping)
# ---------------------------------------------------------------------------
# Shopify category metafields use taxonomy references (metaobject GIDs).
# We use GraphQL metafieldsSet + taxonomy lookup for standard metafields.

class TaxonomyLookupInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    category_id: str = Field(..., description="Product category taxonomy GID, e.g. 'gid://shopify/TaxonomyCategory/1234'. Get from product.productCategory via GraphQL.")
    attribute_name: Optional[str] = Field(default=None, description="Filter by attribute name, e.g. 'Neckline', 'Target gender', 'Dress occasion'. Leave empty to list all attributes.")

@mcp.tool(
    name="shopify_lookup_taxonomy",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_lookup_taxonomy(params: TaxonomyLookupInput) -> str:
    """Look up available taxonomy attribute values for a product category.

    First get the category GID from a product via GraphQL, then use this tool
    to find valid values (with their GIDs) for metafields like target-gender,
    dress-occasion, neckline, etc.

    Returns attribute names and their valid values with GIDs.
    """
    try:
        query = """
        query getTaxonomy($id: ID!) {
          node(id: $id) {
            ... on TaxonomyCategory {
              id
              name
              attributes(first: 50) {
                nodes {
                  id
                  name
                  values(first: 100) {
                    nodes {
                      id
                      name
                    }
                  }
                }
              }
            }
          }
        }
        """
        data = await _graphql(query, variables={"id": params.category_id})
        cat = data.get("node", {})
        if not cat:
            return _error(Exception(f"Category {params.category_id} not found"))

        result = {"category": cat.get("name"), "id": cat.get("id"), "attributes": []}
        for attr in cat.get("attributes", {}).get("nodes", []):
            if params.attribute_name and params.attribute_name.lower() not in attr.get("name", "").lower():
                continue
            result["attributes"].append({
                "name": attr.get("name"),
                "id": attr.get("id"),
                "values": [{"name": v.get("name"), "id": v.get("id")} for v in attr.get("values", {}).get("nodes", [])]
            })
        return _fmt(result)
    except Exception as e:
        return _error(e)

class GetProductCategoryInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    product_id: int = Field(..., description="The Shopify product ID")

@mcp.tool(
    name="shopify_get_product_category",
    annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True},
)
async def shopify_get_product_category(params: GetProductCategoryInput) -> str:
    """Get a product's category (taxonomy) and its current metafields.
    Returns the category GID (needed for taxonomy lookup) and current metafield values."""
    try:
        query = """
        query getProduct($id: ID!) {
          product(id: $id) {
            id
            title
            productCategory {
              productTaxonomyNode {
                id
                name
                fullName
              }
            }
            metafields(first: 30) {
              nodes {
                namespace
                key
                value
                type
              }
            }
          }
        }
        """
        data = await _graphql(query, variables={"id": f"gid://shopify/Product/{params.product_id}"})
        return _fmt(data.get("product", data))
    except Exception as e:
        return _error(e)


def _startup_hold_selfcheck() -> str:
    """Read the hold list once at start and log the outcome. Never stops the server and never fills the cache (the
    first real write reads again). Returns the logged line (for the probes)."""
    if not _hold_check_on():
        line = ("Draft-hold check: OFF for this service (ETO_DRAFT_HOLD_CHECK=off): products held as draft in "
                "EcomTakeover can be made live through this server.")
        logger.warning(line)
        return line
    if not _hold_key_set():
        line = (f"{INACTIVE_SENTENCE}: products held as draft in EcomTakeover can be made live through this server "
                f"until ETO_AGENT_KEY (a read key from the app) is set on this service.")
        logger.warning(line)
        return line
    where = f"{_shop_host()} via {(os.environ.get('ETO_APP_URL', '').strip() or ETO_APP_URL_DEFAULT)}"
    try:
        held = asyncio.run(_fetch_hold_list())
        line = f"Draft-hold check: on, start read ok ({where}: {len(held)} product(s) held as draft)"
        logger.info(line)
    except Exception as e:
        why = str(e) if isinstance(e, _HoldUnreadable) else f"the hold list could not be read ({type(e).__name__})"
        line = (f"Draft-hold check: on, start read FAILED ({where}: {why}). Making products live is refused while "
                f"the list cannot be read; every other write works.")
        logger.warning(line)
    return line


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    _startup_hold_selfcheck()
    logger.info("MCP route: %s", "on (secret path)" if SECRET_USABLE else "OFF, MCP_PATH_SECRET not set")
    import uvicorn
    app = mcp.sse_app() if MCP_TRANSPORT == "sse" else mcp.streamable_http_app()
    # No 307 to "/mcp/<secret>": behind Railway's proxy the Location would be http://,
    # so a client following it would send the secret in clear text.
    app.router.redirect_slashes = False
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")
