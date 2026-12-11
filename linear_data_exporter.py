#!/usr/bin/env python3
"""
Linear full workspace export.

Reads everything the API key's user can see through Linear's GraphQL API and
saves the raw responses, one file per page, to a local folder and to S3.
Files uploaded to Linear (images and attachments on uploads.linear.app) are
streamed straight into S3.

Settings, read from the environment or from a .env file (in the current folder
or next to this script; values already in the environment win):
    LINEAR_API_KEY   personal API key, lin_api_... (Settings > Account >
                     Security & access > Personal API keys). Read permission.
    S3_URI           where to upload, e.g. s3://my-bucket, s3://my-bucket/exports or
                     s3://arn:aws:s3:ap-south-1:123456789012:accesspoint/my-ap
                     Everything goes into a linear/ folder created inside it.
                     (not needed with --local-only or --check)

See README.md for setup, rate limits, and how to restart a run.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import logging
import math
import os
import queue
import random
import re
import signal
import sys
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote, urlparse

import requests

# ---------------------------------------------------------------------------
# Limits. These are Linear's documented limits, not settings:
# https://linear.app/developers/rate-limiting
#   API key: 2,500 requests and 3,000,000 complexity points per hour, per user
#   (every key of the same user shares them). Business x2, Enterprise x5.
#   One query may not exceed 10,000 complexity points.
# The real limits are read from the X-RateLimit-* headers of the first
# response, so a bigger plan runs faster without any setting.
# ---------------------------------------------------------------------------
DEFAULT_REQ_LIMIT = 2_500          # per hour, until the first response says otherwise
DEFAULT_CX_LIMIT = 3_000_000       # per hour
PACE = 0.95                        # use 95% of each limit, evenly spaced
MAX_QUERY_CX = 10_000              # Linear rejects a single query above this
TARGET_CX = 8_000                  # what we aim for per query: a margin under 10,000
MAX_PAGE = 250                     # largest `first` we ask for (Linear does not document a maximum)
LOW_REMAINING = 0.05               # if Linear says less than 5% is left, wait for it to refill to 10%
SLOWDOWN_FACTOR = 0.8              # after a 429: run at 80% speed ...
SLOWDOWN_SECONDS = 600             # ... for 10 minutes
BOOK_AHEAD_S = 0.5                 # a request books its send time at most this far ahead, so a
                                   # correction from Linear's X-Complexity applies to the next one
DEFAULT_RETRY_AFTER = 60           # if a 429 has no Retry-After header
# Threads, derived from the pace: enough that one request can leave on time
# even when Linear takes SLOW_RESPONSE_S to answer. More threads would only
# wait for the pacer.
SLOW_RESPONSE_S = 3.0
MAX_API_WORKERS = 16
FILE_WORKERS = 8                   # parallel file downloads (large files are slow)
FILE_MIN_INTERVAL_S = 0.1          # at most 10 file downloads started per second
CHILD_FIRST = 20                   # first page of nested lists (issue history, ...) per parent
CHILD_FIRST_IDS = 50               # same, when only ids are asked for (subscribers, members)
MAX_ALIASES = 50                   # parents per batched request
PLAIN_LIST_GUESS = 10              # assumed items in a plain list, for the complexity estimate
MAX_EMBED_DEPTH = 2                # how deep objects that are not exported on their own are embedded
MAX_RETRIES = 5
MAX_HEAL = 20                      # fields dropped and retried per query before giving up
HTTP_TIMEOUT = (10, 120)           # seconds: connect, read
CHUNK_SIZE = 8 * 1024 * 1024       # files are streamed to S3 in 8 MB parts
STATUS_EVERY_S = 60
EXPORT_FOLDER = "linear"           # created inside S3_URI; every uploaded file goes under it

# Overridable only for testing against a local mock of the API.
API_URL = os.environ.get("LINEAR_API_URL", "https://api.linear.app/graphql")
FILE_HOSTS = {"uploads.linear.app"} | {
    h.strip().lower() for h in os.environ.get("LINEAR_FILE_HOSTS", "").split(",") if h.strip()}
SCHEMA_SDL_URL = "https://raw.githubusercontent.com/linear/linear/master/packages/sdk/src/schema.graphql"

# ---------------------------------------------------------------------------
# What is exported. Each step is a list of root queries. Every list query is
# asked with includeArchived: true, includeDisabled: true and orderBy: createdAt
# where it accepts them. The fields of each query are not listed here: they are
# built from Linear's schema at start-up, so new fields are picked up by
# themselves.
# ---------------------------------------------------------------------------
STEPS = ["org", "users", "teams", "workflow", "issues", "issue_relations", "comments",
         "attachments", "cycles", "projects", "initiatives", "documents", "releases",
         "customers", "views", "integrations", "webhooks", "ai_agents", "emojis", "misc",
         "admin", "audit_log", "nested", "files", "catch_up", "upload"]
ROOT = {
    "org": ["organization", "viewer", "rateLimitStatus", "userSettings"],
    "users": ["users", "externalUsers", "organizationInvites"],
    "teams": ["teams", "teamMemberships"],
    "workflow": ["workflowStates", "issueLabels", "templates", "issuePriorityValues"],
    "issues": ["issues"],
    "issue_relations": ["issueRelations"],
    "comments": ["comments"],
    "attachments": ["attachments"],
    "cycles": ["cycles"],
    "projects": ["projects", "projectLabels", "projectMilestones", "projectUpdates",
                 "projectStatuses", "projectRelations"],
    "initiatives": ["initiatives", "initiativeUpdates", "initiativeToProjects",
                    "initiativeRelations", "initiativeLabels"],
    "documents": ["documents"],
    "releases": ["releases", "releasePipelines", "releaseStages", "releaseNotes", "issueToReleases"],
    "customers": ["customers", "customerNeeds", "customerTiers", "customerStatuses"],
    "views": ["customViews", "favorites", "workspacePinnedResources", "workspaceResourceSections",
              "teamPinnedResources", "teamResourceSections"],
    "integrations": ["integrations", "integrationTemplates", "archivedIntegrations", "jiraProjects",
                     "emailIntakeAddresses", "oauthApplications"],
    "webhooks": ["webhooks"],
    "ai_agents": ["agentSessions", "agentActivities", "agentSkills"],
    "emojis": ["emojis"],
    "misc": ["timeSchedules", "triageResponsibilities", "slaConfigurations"],
    "admin": ["quotas", "usageAlerts", "authenticationSessions", "userSessions"],
    "audit_log": ["auditEntries", "auditEntryTypes"],
}
# Root queries that take one id each: (argument, list the ids come from).
PER_PARENT = {
    "teamPinnedResources": ("teamId", "teams"),
    "teamResourceSections": ("teamId", "teams"),
    "slaConfigurations": ("teamId", "teams"),
    "userSessions": ("id", "users"),
}
# Lists that only exist inside a parent (no root query): parent list -> (getter, child fields).
# Fetched for many parents per request, with aliases.
NESTED = {
    "issues": ("issue", ["history", "stateHistory", "subscribers"]),
    "projects": ("project", ["history", "members", "teams", "externalLinks", "attachments"]),
    "initiatives": ("initiative", ["history", "links"]),
    "documents": ("document", ["subscribers"]),
    "teams": ("team", ["gitAutomationStates", "loops"]),
    "releases": ("release", ["history", "links"]),
    "cycles": ("cycle", ["uncompletedIssuesUponClose"]),
}
# Root list queries left out on purpose (see README). Any other list query in the
# schema that no step covers is reported as NOT_EXPORTED.
DELIBERATE_SKIP = {
    "roadmaps": "deprecated, always empty (replaced by initiatives)",
    "roadmapToProjects": "deprecated, always empty",
    "notifications": "only the key owner's own notifications",
    "inboxNotifications": "only the key owner's own inbox",
    "notificationSubscriptions": "only the key owner's own subscriptions",
    "administrableTeams": "a subset of teams",
    "issueSearch": "search helper, deprecated",
    "attachmentsForURL": "lookup helper (needs a URL)",
    "issueFigmaFileKeySearch": "lookup helper (needs a Figma key)",
}
# Fields never asked for, whatever type they are on (e.g. Webhook.secret).
SECRET_FIELD = re.compile(r"secret|token|password|private_?key|signing_?key", re.I)

SCALAR_KINDS = ("SCALAR", "ENUM")
OBJECT_KINDS = ("OBJECT", "INTERFACE", "UNION")

log = logging.getLogger("linear")
STOP = threading.Event()
API_KEY = ""


class Stopped(Exception):
    pass


class FatalError(Exception):
    pass


class ApiError(Exception):
    def __init__(self, msg, errors=None, code=""):
        super().__init__(msg)
        self.errors = errors or []
        self.code = code


class Forbidden(ApiError):
    """The key's user may not read this, or the plan lacks the feature."""


class TooComplex(ApiError):
    """Query over Linear's complexity cap, or a page size Linear refuses."""


class SchemaMismatch(ApiError):
    def __init__(self, msg, type_name, field):
        super().__init__(msg)
        self.type_name, self.field = type_name, field


def utcnow():
    return datetime.now(timezone.utc)


def sleep_or_stop(seconds):
    if seconds > 0 and STOP.wait(seconds):
        raise Stopped()
    if STOP.is_set():
        raise Stopped()


_KEY_RE = re.compile(r"lin_(?:api|oauth)_[A-Za-z0-9]+")


def redact(text):
    text = str(text)
    if API_KEY:
        text = text.replace(API_KEY, "lin_***")
    return _KEY_RE.sub("lin_***", text)


class RedactFilter(logging.Filter):
    def filter(self, record):
        record.msg = redact(record.getMessage())
        record.args = ()
        return True


def human_size(n):
    for unit in ("bytes", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n} bytes" if unit == "bytes" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def error_code(err):
    ext = err.get("extensions") or {}
    code = ext.get("code") or ext.get("type") or ""
    return str(code).upper().replace(" ", "_")


def describe_errors(errors):
    out = []
    for e in errors or []:
        msg = e.get("message", "")
        ext = e.get("extensions") or {}
        if ext.get("userPresentableMessage") and ext["userPresentableMessage"] != msg:
            msg += f" ({ext['userPresentableMessage']})"
        code = error_code(e)
        path = ".".join(str(p) for p in e.get("path") or [])
        out.append(" ".join(x for x in (code and f"[{code}]", path and f"at {path}:", msg) if x))
    return "; ".join(out)[:800]


_NO_ACCESS = re.compile(r"forbidden|permission|not authori[sz]ed|not allowed|admin|owner|access", re.I)
_NOT_ON_PLAN = re.compile(r"\bplan\b|upgrade|enterprise|not enabled|feature", re.I)
_COMPLEX = re.compile(r"complex", re.I)
_CANNOT_QUERY = re.compile(r'Cannot query field "([^"]+)" on type "([^"]+)"')


# ---------------------------------------------------------------------------
# Rate limiting: one limiter for every API call, since every query spends the
# same two budgets of the same user.
# ---------------------------------------------------------------------------
class Limiter:
    def __init__(self, events):
        self.events = events
        self.lock = threading.Lock()
        self.req_limit, self.cx_limit = DEFAULT_REQ_LIMIT, DEFAULT_CX_LIMIT
        self.limits_known = False
        self.vclock = 0.0           # monotonic time the next request may leave
        self.pause_until = 0.0
        self.slow_until = 0.0
        self.req_remaining = self.cx_remaining = None
        self.sent = 0
        self.cx_used = 0
        self.rate_limited = 0
        self.refill_waits = 0
        self.ratio = 1.0            # Linear's real cost / our estimate, learned from X-Complexity

    def rates(self, now):
        f = PACE * (SLOWDOWN_FACTOR if now < self.slow_until else 1.0)
        return self.req_limit * f / 3600, self.cx_limit * f / 3600

    def workers(self):
        rps = self.req_limit * PACE / 3600
        return max(2, min(MAX_API_WORKERS, math.ceil(rps * SLOW_RESPONSE_S) + 1))

    def calibrated(self, est_cost):
        with self.lock:
            return est_cost * self.ratio

    def acquire(self, est_cost):
        """Wait until there is room for one request of est_cost complexity points
        (our estimate, scaled by what Linear has really been charging). Returns the
        scaled cost that was booked."""
        while True:
            if STOP.is_set():
                raise Stopped()
            with self.lock:
                now = time.monotonic()
                slot = max(now, self.vclock)
                if self.pause_until > now:
                    wait, reserved = min(self.pause_until - now, 5.0), False
                elif slot - now > BOOK_AHEAD_S:
                    wait, reserved = min(slot - now - BOOK_AHEAD_S, 5.0), False
                else:
                    rr, cr = self.rates(now)
                    booked = max(est_cost, 1) * self.ratio
                    self.vclock = slot + max(1.0 / rr, booked / cr)
                    wait, reserved = slot - now, True
            sleep_or_stop(wait)
            if reserved:
                with self.lock:
                    if self.pause_until > time.monotonic():
                        continue        # a 429 arrived while we waited: wait for that instead
                    self.sent += 1
                return booked

    def update(self, headers, est_cost, booked=None):
        def num(name):
            v = headers.get(name)
            try:
                return float(v) if v is not None else None
            except ValueError:
                return None

        rl, cl = num("X-RateLimit-Requests-Limit"), num("X-RateLimit-Complexity-Limit")
        rr, cr = num("X-RateLimit-Requests-Remaining"), num("X-RateLimit-Complexity-Remaining")
        xc = num("X-Complexity")
        msg = None
        with self.lock:
            now = time.monotonic()
            if rl and cl and ((int(rl), int(cl)) != (self.req_limit, self.cx_limit) or not self.limits_known):
                changed = self.limits_known
                self.req_limit, self.cx_limit, self.limits_known = int(rl), int(cl), True
                msg = ("limits changed" if changed else "limits") + (
                    f": {self.req_limit:,} requests and {self.cx_limit:,} complexity points per hour "
                    f"(x{self.req_limit / DEFAULT_REQ_LIMIT:g} of the standard API-key limit)")
            if xc is not None:
                self.cx_used += int(xc)
                _, crate = self.rates(now)
                extra = (xc - (booked if booked is not None else max(est_cost, 1))) / crate
                if extra > 0:           # we under-estimated: push later requests back
                    self.vclock = max(self.vclock, now) + extra
                if est_cost >= 20 and xc > 0:   # learn how far off our formula is (small queries are noise)
                    self.ratio = min(5.0, max(0.3, 0.8 * self.ratio + 0.2 * (xc / est_cost)))
            self.req_remaining = rr if rr is not None else self.req_remaining
            self.cx_remaining = cr if cr is not None else self.cx_remaining
            wait = 0.0
            for remaining, limit, what in ((rr, self.req_limit, "requests"), (cr, self.cx_limit, "complexity")):
                if remaining is not None and remaining < limit * LOW_REMAINING:
                    secs = (limit * 0.10 - remaining) / (limit / 3600)
                    if secs > wait:
                        wait, low = secs, (what, remaining, limit)
            if wait and now + wait > self.pause_until:
                self.pause_until = now + wait
                self.refill_waits += 1
            else:
                wait = 0.0
        if msg:
            log.info("[api] %s", msg)
        if wait:
            what, remaining, limit = low
            self.events.emit("WAITING_FOR_REFILL", "api", what,
                             f"only {remaining:,.0f} of {limit:,} {what} left this hour (someone else "
                             f"may be using this user's API quota); waiting {wait:.0f} s")

    def on_429(self, retry_after, what):
        wait = retry_after if retry_after and retry_after > 0 else DEFAULT_RETRY_AFTER
        with self.lock:
            now = time.monotonic()
            self.pause_until = max(self.pause_until, now + wait)
            self.slow_until = now + wait + SLOWDOWN_SECONDS
            self.rate_limited += 1
        self.events.emit("RATE_LIMITED", "api", what,
                         f"Linear returned 429; all API workers pause {wait:.0f} s, then run at "
                         f"{SLOWDOWN_FACTOR:.0%} speed for {SLOWDOWN_SECONDS // 60} min. The request is retried.")

    def snapshot(self):
        with self.lock:
            now = time.monotonic()
            st = "paused" if self.pause_until > now else ("slowed" if self.slow_until > now else "running")
            return {
                "state": st,
                "pause_s": max(0, round(self.pause_until - now)),
                "requests_limit_per_hour": self.req_limit,
                "complexity_limit_per_hour": self.cx_limit,
                "requests_remaining": self.req_remaining,
                "complexity_remaining": self.cx_remaining,
                "requests_sent_this_run": self.sent,
                "complexity_used_this_run": self.cx_used,
                "rate_limited_429s": self.rate_limited,
                "refill_waits": self.refill_waits,
            }


# ---------------------------------------------------------------------------
# GraphQL client
# ---------------------------------------------------------------------------
_tls = threading.local()


def api_session():
    s = getattr(_tls, "api", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"Authorization": API_KEY, "Content-Type": "application/json",
                          "Accept": "application/json", "User-Agent": "linear-data-exporter/1.0"})
        _tls.api = s
    return s


def file_session():
    s = getattr(_tls, "files", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"User-Agent": "linear-data-exporter/1.0"})
        _tls.files = s
    return s


def retry_after_seconds(headers):
    v = headers.get("Retry-After")
    try:
        return float(v) if v is not None else None
    except ValueError:
        return None


def retry_wait(attempt, step, what, reason, events):
    wait = min(60, 2 ** attempt) + random.uniform(0, 1)
    events.emit("RETRY", step, what, f"{reason}; attempt {attempt}/{MAX_RETRIES}, waiting {wait:.0f} s")
    sleep_or_stop(wait)


class Client:
    def __init__(self, limiter, events):
        self.limiter, self.events = limiter, events

    def query(self, text, variables=None, est=1.0, step="api", what=""):
        """One paced GraphQL request. Returns (raw response text, parsed JSON).

        Rate limits wait and retry without limit; network errors and server
        errors retry MAX_RETRIES times. GraphQL errors are sorted into the
        exception types above. A response with data and some errors (partial)
        is returned; the caller looks at parsed["errors"]."""
        body = json.dumps({"query": text, "variables": variables or {}})
        attempt = 0
        while True:
            booked = self.limiter.acquire(est)
            try:
                r = api_session().post(API_URL, data=body, timeout=HTTP_TIMEOUT)
            except requests.RequestException as e:
                attempt += 1
                if attempt > MAX_RETRIES:
                    raise ApiError(f"network error after {MAX_RETRIES} retries: {e}")
                retry_wait(attempt, step, what, f"network error: {e}", self.events)
                continue
            self.limiter.update(r.headers, est, booked)
            try:
                _tls.last_xc = float(r.headers.get("X-Complexity"))
            except (TypeError, ValueError):
                _tls.last_xc = None
            try:
                parsed = r.json()
            except ValueError:
                parsed = None
            if parsed is not None and not isinstance(parsed, dict):
                parsed = None
            errors = (parsed or {}).get("errors") or []
            codes = {error_code(e) for e in errors}
            if r.status_code == 429 or "RATELIMITED" in codes:
                self.limiter.on_429(retry_after_seconds(r.headers), f"{step} {what}".strip())
                continue
            if r.status_code == 401 or "AUTHENTICATION_ERROR" in codes:
                raise FatalError("Linear rejected the API key (authentication error). Check LINEAR_API_KEY: "
                                 f"it may be wrong, revoked or expired. {describe_errors(errors) or r.text[:200]}")
            data = (parsed or {}).get("data")
            server_error = r.status_code >= 500 or (
                errors and not data and codes & {"INTERNAL_SERVER_ERROR", "INTERNAL_ERROR", "TIMEOUT"})
            if server_error:
                attempt += 1
                if attempt > MAX_RETRIES:
                    raise ApiError(f"HTTP {r.status_code} after {MAX_RETRIES} retries: "
                                   f"{describe_errors(errors) or r.text[:300]}", errors)
                retry_wait(attempt, step, what, f"HTTP {r.status_code} {describe_errors(errors)[:200]}",
                           self.events)
                continue
            if parsed is None:
                raise ApiError(f"HTTP {r.status_code}, response is not JSON: {r.text[:300]}")
            if errors:
                msg = describe_errors(errors)
                if any(_COMPLEX.search(e.get("message", "")) for e in errors) or "QUERY_TOO_COMPLEX" in codes:
                    raise TooComplex(msg, errors)
                m = _CANNOT_QUERY.search(msg)
                if m:
                    raise SchemaMismatch(msg, m.group(2), m.group(1))
                if "INVALID_INPUT" in codes and re.search(r"\bfirst\b", msg):
                    raise TooComplex(msg, errors)
                empty = not isinstance(data, dict) or all(v is None for v in data.values())
                if empty:
                    if "FORBIDDEN" in codes or _NO_ACCESS.search(msg) or _NOT_ON_PLAN.search(msg):
                        raise Forbidden(msg, errors)
                    raise ApiError(msg, errors, ",".join(sorted(codes)))
            elif r.status_code >= 400 or not isinstance(data, dict):
                raise ApiError(f"HTTP {r.status_code}, unexpected response: {r.text[:300]}")
            return r.text, parsed


# ---------------------------------------------------------------------------
# Schema: read from Linear at start-up, used to build every query
# ---------------------------------------------------------------------------
INTROSPECTION = """
query IntrospectionQuery {
  __schema {
    queryType { name }
    types {
      kind name description
      fields(includeDeprecated: true) {
        name description isDeprecated deprecationReason
        args { name defaultValue type { ...TypeRef } }
        type { ...TypeRef }
      }
      inputFields { name type { ...TypeRef } }
      possibleTypes { name }
      enumValues(includeDeprecated: true) { name }
    }
  }
}
fragment TypeRef on __Type {
  kind name ofType { kind name ofType { kind name ofType { kind name ofType {
  kind name ofType { kind name ofType { kind name ofType { kind name } } } } } } }
}
"""


def unwrap(t):
    is_list = False
    while t and t.get("kind") in ("NON_NULL", "LIST"):
        is_list = is_list or t["kind"] == "LIST"
        t = t.get("ofType")
    return (t or {}).get("name"), (t or {}).get("kind"), is_list


def type_str(t):
    if t["kind"] == "NON_NULL":
        return type_str(t["ofType"]) + "!"
    if t["kind"] == "LIST":
        return "[" + type_str(t["ofType"]) + "]"
    return t["name"]


class Schema:
    def __init__(self, introspection):
        sch = introspection["__schema"]
        self.query_type = sch["queryType"]["name"]
        self.types = {t["name"]: t for t in sch["types"]}
        self.fields = {t["name"]: {f["name"]: f for f in (t.get("fields") or [])} for t in sch["types"]}
        self.lock = threading.RLock()
        self.dropped = {}       # (type, field) -> reason
        self.omitted = set()    # "Type.field" left out because the name looks secret
        self.cache = {}
        self.root_types = {"Organization", "User"}

    def field(self, tname, fname):
        return self.fields.get(tname, {}).get(fname)

    def root(self, q):
        return self.field(self.query_type, q)

    def is_connection(self, tname):
        return bool(tname and tname.endswith("Connection") and self.field(tname, "nodes"))

    def node_type(self, conn):
        return unwrap(self.field(conn, "nodes")["type"])[0]

    def has_id(self, tname):
        t = self.types.get(tname) or {}
        if t.get("kind") == "UNION":
            return False
        return self.field(tname, "id") is not None

    def arg_names(self, f):
        return {a["name"] for a in f.get("args") or []}

    def arg(self, f, name):
        return next((a for a in f.get("args") or [] if a["name"] == name), None)

    def required_args(self, f):
        return [a["name"] for a in f.get("args") or []
                if a["type"]["kind"] == "NON_NULL" and a.get("defaultValue") is None]

    def input_has(self, tname, field):
        return any(f["name"] == field for f in (self.types.get(tname) or {}).get("inputFields") or [])

    def kind_of_root(self, q):
        """connection | plain | per_parent | missing | needs_args"""
        f = self.root(q)
        if not f:
            return "missing"
        if q in PER_PARENT:
            return "per_parent"
        if self.required_args(f):
            return "needs_args"
        name, _, _ = unwrap(f["type"])
        return "connection" if self.is_connection(name) else "plain"

    def item_type(self, q):
        name, _, _ = unwrap(self.root(q)["type"])
        return self.node_type(name) if self.is_connection(name) else name

    def drop(self, tname, fname, reason):
        with self.lock:
            if (tname, fname) in self.dropped:
                return False
            self.dropped[(tname, fname)] = reason
            self.cache.clear()
            return True

    def selection(self, tname, depth=0):
        """Every field of the type: scalars as they are, objects exported on their
        own as { id }, other objects embedded (up to MAX_EMBED_DEPTH). Lists that
        are connections are left out: they are fetched by their own query.
        Returns (selection text, estimated complexity of one item)."""
        with self.lock:
            key = (tname, depth)
            if key not in self.cache:
                self.cache[key] = self._selection(tname, depth)
            return self.cache[key]

    def _selection(self, tname, depth):
        t = self.types.get(tname) or {}
        if t.get("kind") == "UNION":
            parts, cost = ["__typename"], 0.1
            for pt in t.get("possibleTypes") or []:
                sub, c = self.selection(pt["name"], depth)
                if sub:
                    parts.append(f"... on {pt['name']} {{ {sub} }}")
                    cost = max(cost, c + 0.1)
            return " ".join(parts), cost
        parts, cost = [], 0.0
        if t.get("kind") == "INTERFACE":
            parts.append("__typename")
            cost += 0.1
        for f in t.get("fields") or []:
            name = f["name"]
            if f.get("isDeprecated") or (tname, name) in self.dropped or self.required_args(f):
                continue
            nt, nk, is_list = unwrap(f["type"])
            if SECRET_FIELD.search(name) and nt in ("String", "JSON", "JSONObject"):
                self.omitted.add(f"{tname}.{name}")
                continue
            if nk in SCALAR_KINDS:
                parts.append(name)
                cost += 0.1
            elif nk in OBJECT_KINDS and not self.is_connection(nt):
                if nt in self.root_types and self.has_id(nt):
                    # the same id is already there as a plain field (fromState -> fromStateId,
                    # addedLabels -> addedLabelIds): asking for the object too only costs points
                    twin = (name[:-1] + "Ids") if is_list and name.endswith("s") else name + "Id"
                    tf = self.fields.get(tname, {}).get(twin)
                    if tf and unwrap(tf["type"])[1] in SCALAR_KINDS and not tf.get("isDeprecated") \
                            and (tname, twin) not in self.dropped:
                        continue
                    parts.append(f"{name} {{ id }}")
                    cost += 1.1
                elif depth < MAX_EMBED_DEPTH:
                    sub, c = self.selection(nt, depth + 1)
                    if sub:
                        parts.append(f"{name} {{ {sub} }}")
                        cost += 1 + c
                elif self.has_id(nt):
                    parts.append(f"{name} {{ id }}")
                    cost += 1.1
        return " ".join(parts), cost

    def node_selection(self, tname, ids_only=False):
        if ids_only and self.has_id(tname):
            return "id", 0.1
        return self.selection(tname)

    def resolve(self, path, aliases=None):
        """(type, field) a GraphQL error path points at, or None."""
        t, last = self.query_type, None
        for el in path or []:
            if isinstance(el, int):
                continue
            name = (aliases or {}).get(el, el) if t == self.query_type else el
            f = self.field(t, name)
            if not f:
                return last
            last = (t, name)
            t = unwrap(f["type"])[0]
        return last

    def connection_args(self, f, filt=False):
        """Literal arguments for a list field, plus the variable declarations."""
        names = self.arg_names(f)
        args, decl = [], []
        if "first" in names:
            args.append("first: $first")
            decl.append("$first: Int")
        if "after" in names:
            args.append("after: $after")
            decl.append("$after: String")
        if "includeArchived" in names:
            args.append("includeArchived: true")
        if "includeDisabled" in names:
            args.append("includeDisabled: true")
        if "orderBy" in names:
            args.append("orderBy: createdAt")
        if filt:
            a = self.arg(f, "filter")
            args.append("filter: $filter")
            decl.append(f"$filter: {type_str(a['type'])}")
        return ", ".join(args), ", ".join(decl)

    def updated_filter_ok(self, f):
        a = self.arg(f, "filter")
        return bool(a) and self.input_has(unwrap(a["type"])[0], "updatedAt")

    def uncovered_lists(self):
        covered = {q for qs in ROOT.values() for q in qs}
        out = []
        for name, f in sorted(self.fields[self.query_type].items()):
            if name in covered or name in DELIBERATE_SKIP or f.get("isDeprecated"):
                continue
            nt, _, _ = unwrap(f["type"])
            if self.is_connection(nt) and not self.required_args(f):
                out.append(name)
        return out


def load_schema_from_github():
    """Fallback when live introspection is refused: Linear's public SDL, converted
    with graphql-core. No API key is sent."""
    try:
        from graphql import build_schema, introspection_from_schema
    except ImportError as e:
        raise FatalError("live schema introspection failed and graphql-core is not installed "
                         "for the fallback") from e
    r = requests.get(SCHEMA_SDL_URL, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    return introspection_from_schema(build_schema(r.text)), r.text


# ---------------------------------------------------------------------------
# Storage: local folder (the checkpoint) mirrored to S3
# ---------------------------------------------------------------------------
def s3_fatal(e):
    code = getattr(e, "response", {}).get("Error", {}).get("Code", "")
    return type(e).__name__ in ("NoCredentialsError", "PartialCredentialsError") or code in (
        "AccessDenied", "NoSuchBucket", "InvalidAccessKeyId", "SignatureDoesNotMatch", "AllAccessDisabled")


_ACCESS_POINT_ARN = re.compile(
    r"^(arn:aws[a-z-]*:s3:([a-z0-9-]+):\d{12}:accesspoint[/:][A-Za-z0-9.-]+)(?:/(.*))?$")


def parse_s3_uri(uri):
    """S3_URI -> (bucket or access point ARN, key prefix, region or None)."""
    u = uri.strip()
    if u.lower().startswith("s3://"):
        u = u[5:]
    m = _ACCESS_POINT_ARN.match(u)
    if m:
        return m.group(1), (m.group(3) or "").strip("/"), m.group(2)
    if u.startswith("arn:"):
        raise ValueError(f"not an S3 access point ARN: {uri}")
    bucket, _, prefix = u.partition("/")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError(f"not a valid bucket name: {bucket!r}")
    return bucket, prefix.strip("/"), None


class Store:
    def __init__(self, root, bucket, prefix, region=None):
        self.root = Path(root).resolve()
        self.bucket = bucket
        self.prefix = (prefix or "").strip("/")
        self.s3 = None
        self.stats_lock = threading.Lock()
        self.sent_files = self.sent_bytes = self.sent_blobs = self.blob_bytes = 0
        self.failed_uploads = 0
        self.unsent = set()
        self.final_check_ran = False
        if bucket:
            import boto3
            from boto3.s3.transfer import TransferConfig
            self.s3 = boto3.client("s3", region_name=region) if region else boto3.client("s3")
            self.transfer = TransferConfig(multipart_threshold=CHUNK_SIZE,
                                           multipart_chunksize=CHUNK_SIZE, use_threads=False)

    def p(self, rel):
        return self.root / rel

    def key(self, rel):
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def where(self, rel):
        return f"s3://{self.bucket}/{self.key(rel)}" if self.s3 else str(self.p(rel))

    def exists(self, rel):
        return self.p(rel).exists()

    def read_json(self, rel):
        return json.loads(self.p(rel).read_text(encoding="utf-8"))

    def write_text(self, rel, text, upload=True):
        path = self.p(rel)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + f".{threading.get_ident()}.tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)
        if upload:
            self.upload(rel)

    def write_json(self, rel, obj, upload=True):
        self.write_text(rel, json.dumps(obj, ensure_ascii=False, indent=2), upload)

    def upload(self, rel):
        if not self.s3:
            return True
        try:
            size = self.p(rel).stat().st_size
            self.s3.upload_file(str(self.p(rel)), self.bucket, self.key(rel))
        except Exception as e:  # noqa: BLE001
            with self.stats_lock:
                self.failed_uploads += 1
                self.unsent.add(rel)
            if s3_fatal(e):
                raise FatalError(f"S3 upload to s3://{self.bucket}/{self.key(rel)} failed: {e}")
            log.warning("S3 upload of %s failed (%s); the final upload step retries it", rel, e)
            return False
        with self.stats_lock:
            self.sent_files += 1
            self.sent_bytes += size
            self.unsent.discard(rel)
        return True

    def put_stream(self, rel, fileobj, content_type, metadata):
        """Stream a download into S3 in CHUNK_SIZE parts without touching the disk.
        With --local-only, write it to the local folder instead."""
        if self.s3:
            self.s3.upload_fileobj(fileobj, self.bucket, self.key(rel), Config=self.transfer,
                                   ExtraArgs={"ContentType": content_type, "Metadata": metadata})
            with self.stats_lock:
                self.sent_files += 1
                self.sent_bytes += fileobj.size
                self.sent_blobs += 1
                self.blob_bytes += fileobj.size
            return
        path = self.p(rel)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + f".{threading.get_ident()}.tmp")
        with open(tmp, "wb") as f:
            while True:
                chunk = fileobj.read(CHUNK_SIZE)
                if not chunk:
                    break
                f.write(chunk)
        os.replace(tmp, path)

    def sync_up(self):
        """Upload every local file that is missing in S3 or has a different size."""
        if not self.s3:
            return 0
        self.final_check_ran = True
        remote = {}
        pag = self.s3.get_paginator("list_objects_v2")
        for page in pag.paginate(Bucket=self.bucket, Prefix=f"{self.prefix}/" if self.prefix else ""):
            for o in page.get("Contents", []):
                remote[o["Key"]] = o["Size"]
        n = 0
        for f in sorted(self.root.rglob("*")):
            if not f.is_file() or f.name.endswith(".tmp") or f.name == "run.lock":
                continue
            rel = f.relative_to(self.root).as_posix()
            if rel.startswith("logs/"):
                continue        # the current log is uploaded last, by main()
            if remote.get(self.key(rel)) != f.stat().st_size and self.upload(rel):
                n += 1
        return n

    def log_summary(self):
        if not self.s3:
            return True
        with self.stats_lock:
            unsent = sorted(self.unsent)
            log.info("[s3] this run uploaded %d file(s), %s, to %s (Linear files: %d, %s); "
                     "%d upload attempt(s) failed", self.sent_files, human_size(self.sent_bytes),
                     self.where(""), self.sent_blobs, human_size(self.blob_bytes), self.failed_uploads)
        if unsent:
            log.warning("[s3] %d file(s) are only on this machine, not in S3: %s%s. Run again with "
                        "--steps upload to send them.", len(unsent), ", ".join(unsent[:10]),
                        " ..." if len(unsent) > 10 else "")
            return False
        return True


class HashingReader:
    """Wraps a download stream: counts bytes and computes sha256 on the way to S3."""

    def __init__(self, raw):
        self.raw = raw
        self.size = 0
        self.sha = hashlib.sha256()

    def read(self, n=-1):
        if STOP.is_set():
            raise Stopped()
        b = self.raw.read(n) if n and n > 0 else self.raw.read()
        self.size += len(b)
        self.sha.update(b)
        return b


class IdSet:
    """A set of ids kept in a text file, one per line, appended as they finish.
    Survives a crash: a line cut off halfway is ignored and that id redone."""

    def __init__(self, store, rel):
        self.store, self.rel = store, rel
        self.lock = threading.Lock()
        self.ids = set()
        path = store.p(rel)
        if path.exists():
            self.ids = {ln.strip() for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()}

    def __contains__(self, k):
        with self.lock:
            return k in self.ids

    def __len__(self):
        with self.lock:
            return len(self.ids)

    def add(self, ids):
        ids = [i for i in ids if i]
        if not ids:
            return
        with self.lock:
            path = self.store.p(self.rel)
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "a", encoding="utf-8") as f:
                f.write("".join(f"{i}\n" for i in ids))
                f.flush()
                os.fsync(f.fileno())
            self.ids.update(ids)


class Counter_:
    """Next free number for page/batch files in a folder (thread-safe)."""

    def __init__(self, store, rel_dir, prefix):
        self.lock = threading.Lock()
        n = 0
        d = store.p(rel_dir)
        if d.exists():
            for f in d.glob(f"{prefix}-*.json"):
                try:
                    n = max(n, int(f.stem.split("-")[-1]))
                except ValueError:
                    pass
        self.n = n

    def next(self):
        with self.lock:
            self.n += 1
            return self.n


# ---------------------------------------------------------------------------
# Logging of every state: log file + state/events.jsonl
# ---------------------------------------------------------------------------
STATE_LEVEL = {
    "STARTED": logging.INFO, "RESUMED": logging.INFO, "SUCCESS": logging.INFO,
    "SKIPPED_DONE": logging.INFO, "SKIPPED_NO_ACCESS": logging.WARNING,
    "SKIPPED_NOT_ON_PLAN": logging.INFO, "SKIPPED_NOT_IN_API": logging.WARNING,
    "SKIPPED_NO_PARENTS": logging.INFO, "NO_DATA": logging.INFO, "RATE_LIMITED": logging.WARNING,
    "WAITING_FOR_REFILL": logging.INFO, "RETRY": logging.WARNING, "FIELD_DROPPED": logging.WARNING,
    "SMALLER_PAGE": logging.WARNING, "FAILED": logging.ERROR, "FATAL": logging.CRITICAL,
    "UPLOADED": logging.INFO, "MISSING": logging.INFO, "DONE": logging.INFO,
    "TRIAL_LIMIT": logging.INFO, "NOT_EXPORTED": logging.WARNING,
}


class Events:
    def __init__(self, store, run_id):
        self.store, self.run_id = store, run_id
        self.lock = threading.Lock()
        self.counts = defaultdict(Counter)
        self.path = None
        if store:
            self.path = store.p("state/events.jsonl")
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def emit(self, state, step, unit="", msg="", **data):
        line = f"[{step}] {state:<19} {unit}" + (f" | {msg}" if msg else "")
        log.log(STATE_LEVEL.get(state, logging.INFO), "%s", line.rstrip())
        with self.lock:
            self.counts[step][state] += 1
            if self.path:
                rec = {"at": utcnow().isoformat(timespec="seconds"), "run": self.run_id, "state": state,
                       "step": step, "unit": unit, "msg": redact(msg)[:1000], **data}
                with open(self.path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


class Failures:
    REL = "state/failures.jsonl"

    def __init__(self, store, run_id, events):
        self.store, self.run_id, self.events = store, run_id, events
        self.lock = threading.Lock()
        self.count = 0

    def record(self, step, unit, err):
        self.events.emit("FAILED", step, unit, redact(err)[:800])
        with self.lock:
            self.count += 1
            if not self.store:
                return
            path = self.store.p(self.REL)
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps({"run": self.run_id, "step": step, "unit": unit,
                                    "error": redact(err)[:1000],
                                    "at": utcnow().isoformat(timespec="seconds")}) + "\n")


# ---------------------------------------------------------------------------
# Work lanes: a queue and a fixed number of threads
# ---------------------------------------------------------------------------
class Lane:
    def __init__(self, name, workers, failures):
        self.name, self.failures = name, failures
        self.q = queue.Queue()
        self.cv = threading.Condition()
        self.outstanding = self.busy = 0
        self.fatal = None
        self.threads = [threading.Thread(target=self._work, name=f"{name}-{i + 1}", daemon=True)
                        for i in range(workers)]
        for t in self.threads:
            t.start()

    def submit(self, fn, *args):
        if STOP.is_set():
            return
        with self.cv:
            self.outstanding += 1
        self.q.put((fn, args))

    def _work(self):
        while True:
            fn, args = self.q.get()
            if fn is None:
                return
            with self.cv:
                self.busy += 1
            try:
                if not STOP.is_set():
                    fn(*args)
            except Stopped:
                pass
            except FatalError as e:
                self.fatal = self.fatal or e
                STOP.set()
            except Exception as e:  # noqa: BLE001 - a bug: record it, keep the rest going
                log.exception("unexpected error in %s", getattr(fn, "__name__", "task"))
                self.failures.record(self.name, getattr(fn, "__name__", "task"), f"unexpected error: {e!r}")
            finally:
                with self.cv:
                    self.busy -= 1
                    self.outstanding -= 1
                    self.cv.notify_all()

    def join(self):
        with self.cv:
            while self.outstanding > 0:
                self.cv.wait(1.0)

    def close(self):
        for _ in self.threads:
            self.q.put((None, None))


class FilePacer:
    def __init__(self):
        self.lock = threading.Lock()
        self.next = 0.0
        self.pause_until = 0.0

    def acquire(self):
        while True:
            with self.lock:
                now = time.monotonic()
                if self.pause_until > now:
                    wait, reserved = min(self.pause_until - now, 5.0), False
                else:
                    slot = max(now, self.next)
                    self.next = slot + FILE_MIN_INTERVAL_S
                    wait, reserved = slot - now, True
            sleep_or_stop(wait)
            if reserved:
                return

    def pause(self, seconds):
        with self.lock:
            self.pause_until = max(self.pause_until, time.monotonic() + seconds)


class Ctx:
    """Where a pass writes: the main export, or one catch-up pass."""

    def __init__(self, name, raw, state, since=None):
        self.name, self.raw, self.state, self.since = name, raw, state, since


# ---------------------------------------------------------------------------
# The exporter
# ---------------------------------------------------------------------------
class Exporter:
    def __init__(self, args, store, run_id):
        self.args, self.store, self.run_id = args, store, run_id
        self.events = Events(store, run_id)
        self.failures = Failures(store, run_id, self.events)
        self.limiter = Limiter(self.events)
        self.client = Client(self.limiter, self.events)
        self.schema = None
        self.api = self.files_lane = None
        self.summary = defaultdict(dict)        # ctx name -> query -> info
        self.summary_lock = threading.Lock()
        self.files_seen = set()
        self.files_lock = threading.Lock()
        self.file_stats = Counter()
        self.file_auth = "raw"                  # or "bearer"; whichever uploads.linear.app accepts
        self.file_pacer = FilePacer()
        self.status_stop = threading.Event()
        self.viewer = {}
        self.org = {}

    # -- small helpers -------------------------------------------------------
    def note(self, ctx, q, **info):
        with self.summary_lock:
            self.summary[ctx.name].setdefault(q, {}).update(info)

    def skip_reason(self, err):
        return "SKIPPED_NOT_ON_PLAN" if _NOT_ON_PLAN.search(str(err)) and not re.search(
            r"admin|owner|permission", str(err), re.I) else "SKIPPED_NO_ACCESS"

    def heal(self, err, step, unit, aliases=None):
        """A field the key may not read, or one Linear removed: drop it from every
        query for the rest of the run and say so. True if something was dropped."""
        if isinstance(err, SchemaMismatch):
            if self.schema.drop(err.type_name, err.field, "not in the API any more"):
                self.events.emit("FIELD_DROPPED", step, unit,
                                 f"{err.type_name}.{err.field} is not in Linear's API any more; asking without it")
                return True
            return False
        dropped = False
        for e in getattr(err, "errors", []) or []:
            tf = self.schema.resolve(e.get("path"), aliases)
            if not tf or tf[0] == self.schema.query_type:
                continue
            msg = e.get("message", "")
            code = error_code(e)
            if code in ("FORBIDDEN", "INVALID_INPUT", "GRAPHQL_VALIDATION_FAILED") or _NO_ACCESS.search(msg) \
                    or _NOT_ON_PLAN.search(msg):
                if self.schema.drop(tf[0], tf[1], msg[:200]):
                    self.events.emit("FIELD_DROPPED", step, unit,
                                     f"{tf[0]}.{tf[1]}: {msg[:200]}; asking without this field from now on")
                    dropped = True
        return dropped

    def partial_errors(self, parsed, step, unit, aliases=None):
        errors = parsed.get("errors") or []
        if not errors:
            return
        self.heal(ApiError("", errors), step, unit, aliases)
        rest = [e for e in errors if self.schema.resolve(e.get("path"), aliases) not in self.schema.dropped]
        if rest:
            self.failures.record(step, unit, "saved with errors on some fields: " + describe_errors(rest))

    # -- start-up ------------------------------------------------------------
    def startup(self):
        text, parsed = self.client.query(
            "query KeyCheck { viewer { id name email admin owner guest } organization { id name urlKey } }",
            est=5, step="check", what="API key")
        d = parsed["data"]
        self.viewer, self.org = d.get("viewer") or {}, d.get("organization") or {}
        role = "owner" if self.viewer.get("owner") else "admin" if self.viewer.get("admin") else \
            "guest" if self.viewer.get("guest") else "member"
        log.info("[check] key belongs to %s <%s>, role %s, workspace %s (%s)", self.viewer.get("name"),
                 self.viewer.get("email"), role, self.org.get("name"), self.org.get("urlKey"))
        if role not in ("owner", "admin"):
            log.warning("[check] the key's user is not an admin: admin-only steps will be skipped, and only "
                        "what this user can see is exported. See README step 2.")
        self.load_schema()

    def load_schema(self):
        try:
            text, parsed = self.client.query(INTROSPECTION, est=50, step="schema", what="introspection")
            data = parsed["data"]
            source = "live introspection"
        except (ApiError, KeyError) as e:
            log.warning("[schema] live introspection failed (%s); using Linear's published schema instead", e)
            data, sdl = load_schema_from_github()
            text = json.dumps({"data": data})
            source = SCHEMA_SDL_URL
            if self.store:
                self.store.write_text("schema/schema.graphql", sdl)
        self.schema = Schema(data)
        for qs in ROOT.values():
            for q in qs:
                if self.schema.root(q):
                    self.schema.root_types.add(self.schema.item_type(q))
        if self.store:
            self.store.write_text("schema/introspection.json", text)
        log.info("[schema] %d types, %d root queries (%s)", len(self.schema.types),
                 len(self.schema.fields[self.schema.query_type]), source)

    # -- root lists (paginated) ----------------------------------------------
    def list_query(self, ctx, q):
        f = self.schema.root(q)
        conn = unwrap(f["type"])[0]
        node = self.schema.node_type(conn)
        filt = bool(ctx.since) and self.schema.updated_filter_ok(f)
        sel, node_cost = self.schema.selection(node)
        args, decl = self.schema.connection_args(f, filt)
        text = (f"query Export({decl}) {{ {q}({args}) {{ nodes {{ {sel} }} "
                f"pageInfo {{ hasNextPage endCursor }} }} }}")
        return text, node_cost, filt

    def start_list(self, ctx, step, q):
        done_rel = f"{ctx.raw}/{q}/_DONE.json"
        if self.store.exists(done_rel):
            info = self.store.read_json(done_rel)
            self.note(ctx, q, step=step, status="done", rows=info.get("rows"), pages=info.get("pages"))
            self.events.emit("SKIPPED_DONE", step, q, f"finished in an earlier run ({info.get('rows')} rows)")
            return
        cur_rel = f"{ctx.state}/cursors/{q}.json"
        cur = self.store.read_json(cur_rel) if self.store.exists(cur_rel) else \
            {"page": 1, "after": None, "rows": 0, "first": None}
        if cur["page"] > 1:
            self.events.emit("RESUMED", step, q, f"continuing at page {cur['page']} ({cur['rows']} rows saved)")
        else:
            self.events.emit("STARTED", step, q, "updated since " + ctx.since if ctx.since else "")
        cur["heals"] = 0
        self.api.submit(self.list_page, ctx, step, q, cur)

    def list_page(self, ctx, step, q, cur):
        if self.args.max_pages and cur["page"] > self.args.max_pages:
            self.note(ctx, q, step=step, status="trial-limit", rows=cur["rows"], pages=cur["page"] - 1)
            self.events.emit("TRIAL_LIMIT", step, q, f"stopped after {self.args.max_pages} page(s) (--max-pages)")
            return
        text, node_cost, filt = self.list_query(ctx, q)
        first = cur.get("first") or max(1, min(MAX_PAGE, int((TARGET_CX - 5) / self.limiter.calibrated(1 + node_cost))))
        unit = f"{q} page {cur['page']}"
        variables = {"first": first, "after": cur["after"]}
        if filt:
            variables["filter"] = {"updatedAt": {"gt": ctx.since}}
        est = first * (1 + node_cost) + 2
        try:
            raw, parsed = self.client.query(text, variables, est, step, unit)
        except TooComplex as e:
            if first <= 1:
                self.failures.record(step, unit, f"too complex even with one row per page: {e}")
                self.note(ctx, q, step=step, status="failed")
                return
            cur["first"] = max(1, first // 2)
            self.events.emit("SMALLER_PAGE", step, unit, f"{e}; asking for {cur['first']} rows per page")
            self.api.submit(self.list_page, ctx, step, q, cur)
            return
        except Forbidden as e:
            if cur["heals"] < MAX_HEAL and self.heal(e, step, unit):
                cur["heals"] += 1
                self.api.submit(self.list_page, ctx, step, q, cur)
                return
            state = self.skip_reason(e)
            self.events.emit(state, step, q, str(e))
            self.note(ctx, q, step=step, status=state.lower(), reason=str(e)[:300], rows=cur["rows"])
            return
        except ApiError as e:
            if cur["heals"] < MAX_HEAL and self.heal(e, step, unit):
                cur["heals"] += 1
                self.api.submit(self.list_page, ctx, step, q, cur)
                return
            self.failures.record(step, unit, str(e))
            self.note(ctx, q, step=step, status="failed", rows=cur["rows"], reason=str(e)[:300])
            return
        conn = (parsed.get("data") or {}).get(q)
        if not isinstance(conn, dict) or not isinstance(conn.get("nodes"), list) \
                or not isinstance(conn.get("pageInfo"), dict):
            self.failures.record(step, unit, f"unexpected response shape: {raw[:300]}")
            self.note(ctx, q, step=step, status="failed", rows=cur["rows"])
            return
        nodes, pi = conn["nodes"], conn["pageInfo"]
        self.store.write_text(f"{ctx.raw}/{q}/page-{cur['page']:05d}.json", raw)
        self.partial_errors(parsed, step, unit)
        cur["rows"] += len(nodes)
        xc = getattr(_tls, "last_xc", None)
        self.events.emit("SUCCESS", step, unit, f"{len(nodes)} rows ({cur['rows']} so far)",
                         rows=len(nodes), first=first, complexity=xc)
        # next page: as many rows as fit in TARGET_CX, using what Linear says this page cost
        cur["first"] = first
        if xc and xc > 2:
            per_row = (xc - 2) / first
            cur["first"] = max(1, min(MAX_PAGE, int((TARGET_CX - 5) / per_row)))
        if pi.get("hasNextPage"):
            nxt = pi.get("endCursor")
            if not nxt or nxt == cur["after"]:
                self.failures.record(step, unit, "pagination did not advance (same or empty endCursor)")
                self.note(ctx, q, step=step, status="failed", rows=cur["rows"])
                return
            cur.update(page=cur["page"] + 1, after=nxt, heals=0)
            self.store.write_json(f"{ctx.state}/cursors/{q}.json",
                                  {k: v for k, v in cur.items() if k != "heals"}, upload=False)
            self.api.submit(self.list_page, ctx, step, q, cur)
            return
        info = {"rows": cur["rows"], "pages": cur["page"], "run": self.run_id,
                "finished_at": utcnow().isoformat(timespec="seconds")}
        if ctx.since:
            info["updated_since"] = ctx.since if filt else None
        self.store.write_json(f"{ctx.raw}/{q}/_DONE.json", info)
        self.note(ctx, q, step=step, status="done", rows=cur["rows"], pages=cur["page"])
        if cur["rows"] == 0:
            self.events.emit("NO_DATA", step, q, "the list is empty")
        self.events.emit("DONE", step, q, f"{cur['rows']} rows in {cur['page']} page(s)")

    # -- plain (unpaginated) root queries ------------------------------------
    def run_plain(self, ctx, step, q, heals=0):
        f = self.schema.root(q)
        t = unwrap(f["type"])[0]
        sel, cost = self.schema.selection(t)
        if not sel:
            self.events.emit("SKIPPED_NOT_IN_API", step, q, "no readable fields")
            return
        _, kind, is_list = unwrap(f["type"])
        text = f"query Export {{ {q} {{ {sel} }} }}" if kind in OBJECT_KINDS else f"query Export {{ {q} }}"
        est = (1 + cost) * (PLAIN_LIST_GUESS if is_list else 1) + 1
        try:
            raw, parsed = self.client.query(text, None, est, step, q)
        except Forbidden as e:
            if heals < MAX_HEAL and self.heal(e, step, q):
                return self.api.submit(self.run_plain, ctx, step, q, heals + 1)
            state = self.skip_reason(e)
            self.events.emit(state, step, q, str(e))
            self.note(ctx, q, step=step, status=state.lower(), reason=str(e)[:300])
            return
        except ApiError as e:
            if heals < MAX_HEAL and self.heal(e, step, q):
                return self.api.submit(self.run_plain, ctx, step, q, heals + 1)
            self.failures.record(step, q, str(e))
            self.note(ctx, q, step=step, status="failed", reason=str(e)[:300])
            return
        self.store.write_text(f"{ctx.raw}/{q}.json", raw)
        self.partial_errors(parsed, step, q)
        val = (parsed.get("data") or {}).get(q)
        rows = len(val) if isinstance(val, list) else (1 if val else 0)
        self.note(ctx, q, step=step, status="done", rows=rows)
        if rows == 0:
            self.events.emit("NO_DATA", step, q, "empty")
        self.events.emit("SUCCESS", step, q, f"{rows} row(s)", rows=rows)

    # -- parent ids from saved pages -----------------------------------------
    def saved_ids(self, ctx, list_name, full_ctx=None):
        ids = []
        seen = set()
        for c in [ctx] + ([full_ctx] if full_ctx else []):
            d = self.store.p(f"{c.raw}/{list_name}")
            for f in sorted(d.glob("page-*.json")) if d.exists() else []:
                try:
                    nodes = json.loads(f.read_text(encoding="utf-8"))["data"][list_name]["nodes"]
                except (ValueError, KeyError, TypeError):
                    continue
                for n in nodes:
                    i = (n or {}).get("id")
                    if i and i not in seen:
                        seen.add(i)
                        ids.append(i)
        return ids

    def list_finished(self, ctx, list_name):
        return self.store.exists(f"{ctx.raw}/{list_name}/_DONE.json")

    # -- root queries that take one id each (per team / per user) -----------
    def start_per_parent(self, ctx, step, q):
        argname, parent_list = PER_PARENT[q]
        f = self.schema.root(q)
        if not f:
            self.events.emit("SKIPPED_NOT_IN_API", step, q, "Linear's API has no such query any more")
            return
        if not self.list_finished(ctx, parent_list):
            self.events.emit("SKIPPED_NO_PARENTS", step, q,
                             f"needs the full list of {parent_list} first; run the {parent_list} step")
            self.note(ctx, q, step=step, status="skipped_no_parents")
            return
        done = IdSet(self.store, f"{ctx.state}/per_parent/{q}.done")
        ids = [i for i in self.saved_ids(ctx, parent_list) if i not in done]
        t = unwrap(f["type"])[0]
        sel, cost = self.schema.selection(t)
        per = (1 + cost) * PLAIN_LIST_GUESS + 1
        size = max(1, min(MAX_ALIASES, int(TARGET_CX / per)))
        counter = Counter_(self.store, f"{ctx.raw}/{q}", "batch")
        state = {"skip": None, "rows": 0}
        self.note(ctx, q, step=step, status="running", parents=len(ids) + len(done))
        if not ids:
            self.note(ctx, q, status="done")
            self.events.emit("SKIPPED_DONE", step, q, f"all {len(done)} {parent_list} done in an earlier run")
            return
        self.events.emit("STARTED", step, q, f"{len(ids)} {parent_list} to do, {len(done)} done earlier")
        batches = [ids[i:i + size] for i in range(0, len(ids), size)]
        if self.args.max_pages:
            batches = batches[: self.args.max_pages]
        for b in batches:
            self.api.submit(self.per_parent_batch, ctx, step, q, argname, b, done, counter, state, 0)

    def per_parent_batch(self, ctx, step, q, argname, ids, done, counter, state, heals):
        if state["skip"]:
            return
        f = self.schema.root(q)
        t = unwrap(f["type"])[0]
        sel, cost = self.schema.selection(t)
        aliases = {f"a{i}": q for i in range(len(ids))}
        parts = [f"a{i}: {q}({argname}: {json.dumps(pid)}) {{ {sel} }}" for i, pid in enumerate(ids)]
        text = "query Export { " + " ".join(parts) + " }"
        est = len(ids) * ((1 + cost) * PLAIN_LIST_GUESS + 1)
        unit = f"{q} x{len(ids)}"
        try:
            raw, parsed = self.client.query(text, None, est, step, unit)
        except TooComplex as e:
            if len(ids) == 1:
                self.failures.record(step, f"{q} {ids[0]}", str(e))
                return
            half = len(ids) // 2
            self.events.emit("SMALLER_PAGE", step, unit, "too complex; splitting the batch in two")
            for part in (ids[:half], ids[half:]):
                self.api.submit(self.per_parent_batch, ctx, step, q, argname, part, done, counter, state, heals)
            return
        except (Forbidden, ApiError) as e:
            if heals < MAX_HEAL and self.heal(e, step, unit, aliases):
                return self.api.submit(self.per_parent_batch, ctx, step, q, argname, ids, done, counter,
                                       state, heals + 1)
            if isinstance(e, Forbidden):
                if not state["skip"]:
                    state["skip"] = self.skip_reason(e)
                    self.events.emit(state["skip"], step, q, str(e))
                    self.note(ctx, q, status=state["skip"].lower(), reason=str(e)[:300])
                return
            self.failures.record(step, f"{unit} ({', '.join(ids[:3])}...)", str(e))
            self.note(ctx, q, status="failed")
            return
        n = counter.next()
        self.store.write_text(f"{ctx.raw}/{q}/batch-{n:05d}.json", raw)
        self.partial_errors(parsed, step, unit, aliases)
        data = parsed.get("data") or {}
        ok = [pid for i, pid in enumerate(ids) if data.get(f"a{i}") is not None]
        rows = sum(len(data[f"a{i}"]) for i in range(len(ids)) if isinstance(data.get(f"a{i}"), list))
        done.add(ok)
        with self.summary_lock:
            state["rows"] += rows
        self.note(ctx, q, rows=state["rows"], done=len(done))
        self.events.emit("SUCCESS", step, f"{q} batch {n}", f"{len(ok)}/{len(ids)} parents, {rows} rows")

    # -- nested lists (issue history, subscribers, ...) ----------------------
    def child_fields(self, list_name):
        getter, names = NESTED[list_name]
        parent_type = self.schema.item_type(list_name)
        out = []
        for fname in names:
            f = self.schema.field(parent_type, fname)
            if not f or f.get("isDeprecated"):
                log.warning("[nested] %s.%s is not in Linear's API any more; skipped", parent_type, fname)
                continue
            conn = unwrap(f["type"])[0]
            if not self.schema.is_connection(conn):
                continue
            node = self.schema.node_type(conn)
            ids_only = node in self.schema.root_types
            out.append({"name": fname, "node": node, "ids_only": ids_only,
                        "first": CHILD_FIRST_IDS if ids_only else CHILD_FIRST})
        return getter, parent_type, out

    def start_nested(self, ctx, list_name, parent_ctx_ids=None):
        step = "nested"
        key = f"{list_name}.nested"
        if not self.schema.root(list_name):
            return
        getter, parent_type, fields = self.child_fields(list_name)
        if not self.schema.root(getter) or not fields:
            self.events.emit("SKIPPED_NOT_IN_API", step, key, f"no {getter}(id) query or no nested lists")
            return
        if not self.list_finished(ctx, list_name):
            self.events.emit("SKIPPED_NO_PARENTS", step, key,
                             f"the {list_name} list is not finished yet; nested lists follow once it is")
            self.note(ctx, key, step=step, status="skipped_no_parents")
            return
        done = IdSet(self.store, f"{ctx.state}/nested/{list_name}.done")
        all_ids = parent_ctx_ids if parent_ctx_ids is not None else self.saved_ids(ctx, list_name)
        ids = [i for i in all_ids if i not in done]
        job = {
            "ctx": ctx, "list": list_name, "getter": getter, "parent_type": parent_type,
            "fields": {fd["name"]: fd for fd in fields}, "done": done,
            "counter": Counter_(self.store, f"{ctx.raw}/nested/{list_name}", "batch"),
            "pending": {}, "failed": set(), "lock": threading.Lock(), "skip": None,
            "rows": Counter(), "batches": 0, "ratio": 1.0, "ratio_seen": 0,
        }
        self.note(ctx, key, step=step, status="running", parents=len(all_ids),
                  fields=[fd["name"] for fd in fields])
        if not ids:
            self.note(ctx, key, status="done", done=len(done))
            if done:
                self.events.emit("SKIPPED_DONE", step, key, f"all {len(done)} {list_name} done in an earlier run")
            else:
                self.events.emit("NO_DATA", step, key, f"no {list_name} to fetch nested lists for")
            return
        self.events.emit("STARTED", step, key,
                         f"{', '.join(fd['name'] for fd in fields)} for {len(ids)} {list_name} "
                         f"({len(done)} done earlier)")
        units = [(pid, [(fd["name"], None, fd["first"]) for fd in fields]) for pid in ids]
        with job["lock"]:
            for pid in ids:
                job["pending"][pid] = 1
        batches = self.pack(job, units)
        if self.args.max_pages:
            batches = batches[: self.args.max_pages]
        for b in batches:
            self.api.submit(self.nested_batch, job, b, 0)

    def unit_cost(self, job, unit, calibrated=True):
        """Estimated points for one parent's part of a batch; with calibrated, scaled by
        what Linear actually charged for earlier batches of this list."""
        cost = 1.1
        for fname, _after, first in unit[1]:
            fd = job["fields"][fname]
            _, nc = self.schema.node_selection(fd["node"], fd["ids_only"])
            cost += 2 + first * (1 + nc)
        return cost * (job.get("ratio", 1.0) if calibrated else 1.0)

    def pack(self, job, units):
        batches, cur, cost = [], [], 0.0
        for u in units:
            c = self.unit_cost(job, u)
            if cur and (cost + c > TARGET_CX or len(cur) >= MAX_ALIASES):
                batches.append(cur)
                cur, cost = [], 0.0
            cur.append(u)
            cost += c
        if cur:
            batches.append(cur)
        return batches

    def nested_batch(self, job, units, heals):
        if job["skip"] or STOP.is_set():
            return
        if len(units) > 1 and sum(self.unit_cost(job, u) for u in units) > TARGET_CX * 1.05:
            for b in self.pack(job, units):     # Linear charges more than estimated: smaller batches
                self.api.submit(self.nested_batch, job, b, heals)
            return
        ctx, step = job["ctx"], "nested"
        getter = job["getter"]
        aliases = {f"a{i}": getter for i in range(len(units))}
        parts = []
        for i, (pid, flds) in enumerate(units):
            inner = ["id"]
            for fname, after, first in flds:
                fd = job["fields"][fname]
                f = self.schema.field(job["parent_type"], fname)
                sel, _ = self.schema.node_selection(fd["node"], fd["ids_only"])
                args = [f"first: {first}"]
                if after:
                    args.append(f"after: {json.dumps(after)}")
                names = self.schema.arg_names(f)
                for a, v in (("includeArchived", "true"), ("includeDisabled", "true"), ("orderBy", "createdAt")):
                    if a in names:
                        args.append(f"{a}: {v}")
                inner.append(f"{fname}({', '.join(args)}) {{ nodes {{ {sel} }} pageInfo {{ hasNextPage endCursor }} }}")
            parts.append(f"a{i}: {getter}(id: {json.dumps(pid)}) {{ {' '.join(inner)} }}")
        text = "query Export { " + " ".join(parts) + " }"
        raw_est = sum(self.unit_cost(job, u, calibrated=False) for u in units)
        unit = f"{job['list']} x{len(units)}"
        try:
            # the limiter applies its own learned ratio, so it gets the uncalibrated estimate
            raw, parsed = self.client.query(text, None, raw_est, step, unit)
        except TooComplex as e:
            if raw_est > 0:
                with job["lock"]:     # Linear refused it, so the real cost is above its cap: size later batches for that
                    job["ratio"] = max(job["ratio"], 1.1 * MAX_QUERY_CX / raw_est)
            if len(units) > 1:
                half = len(units) // 2
                self.events.emit("SMALLER_PAGE", step, unit, "too complex; splitting the batch in two")
                for part in (units[:half], units[half:]):
                    self.api.submit(self.nested_batch, job, part, heals)
                return
            pid, flds = units[0]
            smaller = [(n, a, max(1, fi // 2)) for n, a, fi in flds]
            if smaller == flds:
                return self.nested_fail(job, [pid], unit, f"too complex: {e}")
            self.events.emit("SMALLER_PAGE", step, unit, "too complex; asking for smaller pages")
            return self.api.submit(self.nested_batch, job, [(pid, smaller)], heals)
        except (Forbidden, ApiError) as e:
            if heals < MAX_HEAL and self.heal(e, step, unit, aliases):
                return self.api.submit(self.nested_batch, job, units, heals + 1)
            if isinstance(e, Forbidden) and not job["skip"]:
                job["skip"] = self.skip_reason(e)
                self.events.emit(job["skip"], step, f"{job['list']}.nested", str(e))
                self.note(ctx, f"{job['list']}.nested", status=job["skip"].lower(), reason=str(e)[:300])
                return
            return self.nested_fail(job, [u[0] for u in units], unit, str(e))
        xc = getattr(_tls, "last_xc", None)
        if xc and raw_est > 0:
            with job["lock"]:     # smoothed ratio of real to estimated cost, used to size later batches
                r = xc / raw_est
                job["ratio"] = r if not job["ratio_seen"] else 0.7 * job["ratio"] + 0.3 * r
                job["ratio_seen"] += 1
        n = job["counter"].next()
        self.store.write_text(f"{ctx.raw}/nested/{job['list']}/batch-{n:06d}.json", raw)
        data = parsed.get("data") or {}
        errors_by_alias = defaultdict(list)
        for e in parsed.get("errors") or []:
            p = e.get("path") or []
            errors_by_alias[p[0] if p else ""].append(e)
        self.partial_errors({"errors": errors_by_alias.get("", [])}, step, unit, aliases)
        follow, finished, failed, redo, rows = [], [], [], [], 0
        for i, (pid, flds) in enumerate(units):
            node = data.get(f"a{i}")
            errs = errors_by_alias.get(f"a{i}", [])
            if errs:
                if heals < MAX_HEAL and self.heal(ApiError("", errs), step, unit, aliases):
                    redo.append((pid, flds))        # asked again below, without the dropped field
                else:
                    failed.append((pid, describe_errors(errs)))
                continue
            if node is None:
                finished.append(pid)        # deleted since the list was read: nothing to fetch
                self.events.emit("NO_DATA", step, f"{getter} {pid}", "not found (deleted?)")
                continue
            new, problem = [], None
            for fname, after, first in flds:
                conn = node.get(fname)
                if not isinstance(conn, dict) or not isinstance(conn.get("nodes"), list):
                    problem = f"{fname}: unexpected response shape"
                    break
                rows += len(conn["nodes"])
                with job["lock"]:
                    job["rows"][fname] += len(conn["nodes"])
                pi = conn.get("pageInfo") or {}
                if pi.get("hasNextPage"):
                    nxt = pi.get("endCursor")
                    if not nxt or nxt == after:
                        problem = f"{fname}: pagination did not advance"
                        break
                    fd = job["fields"][fname]
                    _, nc = self.schema.node_selection(fd["node"], fd["ids_only"])
                    big = max(1, min(MAX_PAGE, int((TARGET_CX - 10) / (1 + nc))))
                    new.append((pid, [(fname, nxt, big)]))
            if problem:
                failed.append((pid, problem))
                continue
            follow.extend(new)
            with job["lock"]:
                job["pending"][pid] = job["pending"].get(pid, 1) - 1 + len(new)
                if job["pending"][pid] == 0 and pid not in job["failed"]:
                    finished.append(pid)
        # parents that failed are retried on the next run (they never reach the done file)
        for pid, why in failed:
            with job["lock"]:
                job["failed"].add(pid)
                job["pending"][pid] = 0
            self.failures.record(step, f"{getter} {pid}", why)
        job["done"].add([p for p in finished if p not in job["failed"]])
        with job["lock"]:
            job["batches"] += 1
        self.note(ctx, f"{job['list']}.nested", done=len(job["done"]), rows=dict(job["rows"]))
        self.events.emit("SUCCESS", step, f"{job['list']} batch {n}",
                         f"{len(units)} parents, {rows} rows, {len(follow)} more page(s) to fetch")
        for b in self.pack(job, follow):
            self.api.submit(self.nested_batch, job, b, 0)
        for b in self.pack(job, [(pid, [(n, a, fi) for n, a, fi in flds if (job["parent_type"], n) not in
                                        self.schema.dropped]) for pid, flds in redo]):
            self.api.submit(self.nested_batch, job, b, heals + 1)

    def nested_fail(self, job, pids, unit, why):
        with job["lock"]:
            for pid in pids:
                job["failed"].add(pid)
                job["pending"][pid] = 0
        self.failures.record("nested", f"{unit} ({', '.join(pids[:3])}{'...' if len(pids) > 3 else ''})", why)

    # -- files on uploads.linear.app -----------------------------------------
    def file_url_re(self):
        hosts = "|".join(re.escape(h) for h in sorted(FILE_HOSTS))
        return re.compile(r"https?://(?:" + hosts + r")(?::\d+)?/[^\s\"'<>()\[\]\\`]+", re.I)

    def scan_files(self, rel_dir):
        """Find every file URL in the saved JSON and queue the ones not done yet."""
        rx = self.file_url_re()
        manifest = self.manifest_done()
        base = self.store.p(rel_dir)
        if not base.exists():
            return 0
        n = 0
        for path in sorted(base.rglob("*.json")):
            if path.name.startswith("_"):
                continue
            entity = path.relative_to(self.store.p("raw")).parts[0]
            if entity in ("nested", "updates"):
                entity = "/".join(path.relative_to(self.store.p("raw")).parts[:2])
            try:
                obj = json.loads(path.read_text(encoding="utf-8"))
            except ValueError:
                continue
            for url, parent in self.walk_urls(obj, None, rx):
                with self.files_lock:
                    if url in self.files_seen or url in manifest:
                        continue
                    self.files_seen.add(url)
                n += 1
                self.files_lane.submit(self.download_file, url, entity, parent)
        return n

    def walk_urls(self, obj, parent, rx):
        stack = [(obj, parent)]
        while stack:
            o, p = stack.pop()
            if isinstance(o, dict):
                pid = o.get("id") if isinstance(o.get("id"), str) else p
                stack.extend((v, pid) for v in o.values())
            elif isinstance(o, list):
                stack.extend((v, p) for v in o)
            elif isinstance(o, str) and "://" in o:
                for m in rx.finditer(o):
                    url = m.group(0).split("?")[0].split("#")[0].rstrip(".,;:!*_~")
                    yield url, p

    def manifest_done(self):
        if not hasattr(self, "_manifest_done"):
            done = set()
            path = self.store.p("manifests/files.jsonl")
            if path.exists():
                for line in path.read_text(encoding="utf-8").splitlines():
                    try:
                        e = json.loads(line)
                    except ValueError:
                        continue
                    if e.get("status") in ("uploaded", "missing"):
                        done.add(e["url"])
            self._manifest_done = done
            self.manifest_lock = threading.Lock()
        return self._manifest_done

    def manifest_add(self, entry):
        line = json.dumps(entry, ensure_ascii=False)
        with self.manifest_lock:
            path = self.store.p("manifests/files.jsonl")
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "a", encoding="utf-8") as f:
                f.write(line + "\n")
                f.flush()
                os.fsync(f.fileno())
            self._manifest_done.add(entry["url"])

    @staticmethod
    def file_rel(url):
        u = urlparse(url)
        parts = [re.sub(r"[^A-Za-z0-9._-]", "_", p)[:150] for p in u.path.split("/") if p and p not in (".", "..")]
        return "files/" + "/".join(parts or [hashlib.sha1(url.encode()).hexdigest()])

    def download_file(self, url, entity, parent):
        step = "files"
        rel = self.file_rel(url)
        attempt = 0
        tried_other_auth = False
        while True:
            self.file_pacer.acquire()
            auth = API_KEY if self.file_auth == "raw" else f"Bearer {API_KEY}"
            try:
                r = file_session().get(url, headers={"Authorization": auth}, stream=True, timeout=HTTP_TIMEOUT)
            except requests.RequestException as e:
                attempt += 1
                if attempt > MAX_RETRIES:
                    self.file_stats["failed"] += 1
                    return self.failures.record(step, url, f"network error after {MAX_RETRIES} retries: {e}")
                retry_wait(attempt, step, url, f"network error: {e}", self.events)
                continue
            with r:
                if r.status_code == 429:
                    wait = retry_after_seconds(r.headers) or DEFAULT_RETRY_AFTER
                    self.file_pacer.pause(wait)
                    self.events.emit("RATE_LIMITED", step, url, f"429 from the file host; file downloads pause {wait:.0f} s")
                    continue
                if r.status_code in (401, 403):
                    if not tried_other_auth:
                        tried_other_auth = True
                        self.file_auth = "bearer" if self.file_auth == "raw" else "raw"
                        continue
                    self.file_stats["failed"] += 1
                    return self.failures.record(step, url, f"HTTP {r.status_code}: the file host refused the key")
                if r.status_code in (404, 410):
                    self.file_stats["missing"] += 1
                    self.manifest_add({"url": url, "key": rel, "status": "missing", "http": r.status_code,
                                       "entity": entity, "parent_id": parent,
                                       "at": utcnow().isoformat(timespec="seconds")})
                    self.events.emit("MISSING", step, url, f"HTTP {r.status_code}: deleted from Linear")
                    return
                if r.status_code >= 500:
                    attempt += 1
                    if attempt > MAX_RETRIES:
                        self.file_stats["failed"] += 1
                        return self.failures.record(step, url, f"HTTP {r.status_code} after {MAX_RETRIES} retries")
                    retry_wait(attempt, step, url, f"HTTP {r.status_code}", self.events)
                    continue
                if r.status_code >= 400:
                    self.file_stats["failed"] += 1
                    return self.failures.record(step, url, f"HTTP {r.status_code}: {r.text[:200]}")
                ctype = (r.headers.get("Content-Type") or "application/octet-stream").split(";")[0].strip()
                if ctype == "text/html":
                    self.file_stats["failed"] += 1
                    return self.failures.record(step, url, "got an HTML page instead of a file (sign-in page?)")
                r.raw.decode_content = True
                reader = HashingReader(r.raw)
                meta = {"source-url": quote(url, safe=":/"), "linear-entity": quote(entity),
                        "linear-parent-id": quote(parent or "")}
                try:
                    self.store.put_stream(rel, reader, ctype, meta)
                except Stopped:
                    raise
                except (requests.RequestException, OSError) as e:
                    attempt += 1
                    if attempt > MAX_RETRIES:
                        self.file_stats["failed"] += 1
                        return self.failures.record(step, url, f"download cut off: {e}")
                    retry_wait(attempt, step, url, f"download cut off: {e}", self.events)
                    continue
                except Exception as e:  # noqa: BLE001 - S3 errors
                    if s3_fatal(e):
                        raise FatalError(f"S3 upload of {rel} failed: {e}")
                    self.file_stats["failed"] += 1
                    return self.failures.record(step, url, f"S3 upload failed: {e}")
            self.file_stats["uploaded"] += 1
            self.file_stats["bytes"] += reader.size
            self.manifest_add({"url": url, "key": rel, "status": "uploaded", "size": reader.size,
                               "sha256": reader.sha.hexdigest(), "content_type": ctype, "entity": entity,
                               "parent_id": parent, "at": utcnow().isoformat(timespec="seconds")})
            self.events.emit("UPLOADED", step, rel, f"{human_size(reader.size)} {ctype} (from {entity} {parent})")
            return

    # -- catch-up: what changed while the export ran -------------------------
    def export_state(self):
        rel = "state/export.json"
        return self.store.read_json(rel) if self.store.exists(rel) else {}

    def catch_up(self, steps, full):
        st = self.export_state()
        since = st.get("catch_up_from") or st.get("started_at")
        if not since:
            return
        stamp = since.replace("-", "").replace(":", "").split(".")[0].replace("+0000", "Z")
        ctx = Ctx(f"updates-{stamp}", f"raw/updates/{stamp}", f"state/updates/{stamp}", since)
        started = utcnow()
        log.info("[catch_up] fetching everything created or changed since %s into %s/", since, ctx.raw)
        before = self.failures.count
        lists = []
        for step in STEPS:
            if step not in ROOT or step not in steps:
                continue
            for q in ROOT[step]:
                kind = self.schema.kind_of_root(q)
                if kind == "connection" and self.list_finished(full, q):
                    lists.append(q)
                    self.start_list(ctx, "catch_up", q)
                elif kind == "plain":
                    self.api.submit(self.run_plain, ctx, "catch_up", q)
        self.api.join()
        if "nested" in steps and not STOP.is_set():
            for list_name in NESTED:
                if list_name in lists and self.list_finished(ctx, list_name):
                    ids = self.saved_ids(ctx, list_name)
                    self.start_nested(ctx, list_name, ids)
            self.api.join()
        if STOP.is_set() or self.failures.count > before:
            log.warning("[catch_up] not complete; the next run repeats it from %s", since)
            return ctx
        st["catch_up_from"] = (started - timedelta(minutes=5)).isoformat(timespec="seconds")
        st.setdefault("catch_ups", []).append({"since": since, "folder": ctx.raw, "run": self.run_id})
        self.store.write_json("state/export.json", st)
        log.info("[catch_up] done; the next run fetches changes since %s", st["catch_up_from"])
        return ctx

    # -- status line every minute --------------------------------------------
    def status_loop(self):
        while not self.status_stop.wait(STATUS_EVERY_S):
            self.log_status()

    def log_status(self):
        s = self.limiter.snapshot()
        rq = f"{s['requests_remaining']:,.0f}" if s["requests_remaining"] is not None else "?"
        cx = f"{s['complexity_remaining'] / 1e6:.2f}M" if s["complexity_remaining"] is not None else "?"
        api = self.api
        log.info("[status] api %s%s | left this hour: %s/%s requests, %s/%.2fM complexity | sent %d, 429s %d | "
                 "workers %d/%d busy, %d queued", s["state"], f" {s['pause_s']} s" if s["pause_s"] else "",
                 rq, f"{s['requests_limit_per_hour']:,}", cx, s["complexity_limit_per_hour"] / 1e6,
                 s["requests_sent_this_run"], s["rate_limited_429s"],
                 api.busy if api else 0, len(api.threads) if api else 0, api.q.qsize() if api else 0)
        with self.events.lock:
            counts = {k: dict(v) for k, v in self.events.counts.items()}
        parts = []
        for step, c in counts.items():
            if step in ("api",):
                continue
            ok = c.get("SUCCESS", 0) + c.get("UPLOADED", 0)
            bits = [f"{ok} ok"]
            for k, label in (("FAILED", "failed"), ("SKIPPED_DONE", "skipped-done"),
                             ("SKIPPED_NO_ACCESS", "no-access"), ("SKIPPED_NOT_ON_PLAN", "not-on-plan"),
                             ("RETRY", "retries"), ("MISSING", "missing")):
                if c.get(k):
                    bits.append(f"{c[k]} {label}")
            parts.append(f"{step}: {', '.join(bits)}")
        if self.files_lane:
            parts.append(f"files queued {self.files_lane.q.qsize()}")
        log.info("[status] %s", " | ".join(parts) or "starting")
        if self.store:
            self.store.write_json("state/ratelimit.json", {**s, "at": utcnow().isoformat(timespec="seconds")},
                                  upload=False)

    # -- the run -------------------------------------------------------------
    def run(self, steps):
        self.startup()
        st = self.export_state()
        if not st.get("started_at"):
            st["started_at"] = utcnow().isoformat(timespec="seconds")
            st["workspace"] = self.org.get("urlKey")
            self.store.write_json("state/export.json", st)
        elif st.get("workspace") and st["workspace"] != self.org.get("urlKey"):
            raise FatalError(f"{self.store.root} holds an export of workspace {st['workspace']!r}, but this key "
                             f"belongs to {self.org.get('urlKey')!r}. Use another --out folder.")
        workers = self.limiter.workers()
        log.info("[api] pacing at %d%% of the limits: one request every %.2f s at most, %d complexity points/s; "
                 "%d API workers (= ceil(%.2f requests/s x %.0f s slow response) + 1), %d file workers",
                 PACE * 100, 3600 / (self.limiter.req_limit * PACE), self.limiter.cx_limit * PACE / 3600,
                 workers, self.limiter.req_limit * PACE / 3600, SLOW_RESPONSE_S, FILE_WORKERS)
        self.api = Lane("api", workers, self.failures)
        if "files" in steps:
            self.files_lane = Lane("files", FILE_WORKERS, self.failures)
        threading.Thread(target=self.status_loop, name="status", daemon=True).start()

        full = Ctx("full", "raw", "state")
        for name in self.schema.uncovered_lists():
            self.events.emit("NOT_EXPORTED", "schema", name,
                             "a list query in Linear's API that no step covers; tell the maintainer")
        # 1. every root list and plain query, in parallel on the one API lane
        for step in STEPS:
            if step not in ROOT or step not in steps:
                continue
            for q in ROOT[step]:
                kind = self.schema.kind_of_root(q)
                if kind == "missing":
                    self.events.emit("SKIPPED_NOT_IN_API", step, q, "Linear's API has no such query any more")
                    self.note(full, q, step=step, status="not_in_api")
                elif kind == "needs_args":
                    self.events.emit("SKIPPED_NOT_IN_API", step, q, "now needs arguments; tell the maintainer")
                elif kind == "connection":
                    self.start_list(full, step, q)
                elif kind == "plain":
                    self.api.submit(self.run_plain, full, step, q)
        self.api.join()
        self.check_fatal()
        if self.files_lane and not STOP.is_set():
            n = self.scan_files("raw")
            log.info("[files] %d file(s) found in the saved data and queued", n)
        # 2. queries per team/user, and nested lists per parent
        if not STOP.is_set():
            for step in STEPS:
                for q in ROOT.get(step, []):
                    if step in steps and q in PER_PARENT:
                        self.start_per_parent(full, step, q)
            if "nested" in steps:
                for list_name in NESTED:
                    self.start_nested(full, list_name)
            self.api.join()
            self.check_fatal()
        if self.files_lane and not STOP.is_set():
            n = self.scan_files("raw")
            log.info("[files] %d more file(s) found in nested data and queued", n)
        # 3. what changed while this ran
        if "catch_up" in steps and not STOP.is_set() and not self.args.max_pages:
            self.catch_up(steps, full)
            self.check_fatal()
            if self.files_lane and not STOP.is_set():
                self.scan_files("raw/updates")
        if self.files_lane:
            self.files_lane.join()
            self.check_fatal()
        self.status_stop.set()
        self.log_status()
        self.write_summary(steps)
        if "upload" in steps and self.store.s3 and not STOP.is_set():
            n = self.store.sync_up()
            log.info("[upload] %d local file(s) uploaded that were missing in S3", n)

    def check_fatal(self):
        for lane in (self.api, self.files_lane):
            if lane and lane.fatal:
                raise lane.fatal

    def write_summary(self, steps):
        if not self.store:
            return
        with self.summary_lock:
            for lists in self.summary.values():
                for info in lists.values():
                    if info.get("status") == "running":
                        complete = info.get("done", 0) >= info.get("parents", 0) and not STOP.is_set()
                        info["status"] = "done" if complete else "incomplete"
        summ = {
            "run": self.run_id,
            "workspace": {k: self.org.get(k) for k in ("id", "name", "urlKey")},
            "key_owner": {k: self.viewer.get(k) for k in ("name", "email", "admin", "owner")},
            "finished_at": utcnow().isoformat(timespec="seconds"),
            "stopped_early": STOP.is_set(),
            "failures_this_run": self.failures.count,
            "rate_limits": self.limiter.snapshot(),
            "lists": dict(self.summary),
            "files": dict(self.file_stats),
            "fields_dropped": {f"{t}.{f}": r for (t, f), r in (self.schema.dropped.items() if self.schema else [])},
            "fields_left_out_as_secret": sorted(self.schema.omitted) if self.schema else [],
            "not_exported_list_queries": self.schema.uncovered_lists() if self.schema else [],
            "deliberately_skipped": DELIBERATE_SKIP,
        }
        self.store.write_json("summary.json", summ)
        prev = self.store.read_json("state/last-run.json") if self.store.exists("state/last-run.json") else {}
        prev.update(run=self.run_id, steps=sorted(steps), finished_at=summ["finished_at"],
                    stopped_early=STOP.is_set(), failures=self.failures.count)
        self.store.write_json("state/last-run.json", prev)

    # -- --check -------------------------------------------------------------
    def check(self):
        self.startup()
        s = self.limiter
        log.info("[check] limits: %s requests and %s complexity points per hour", f"{s.req_limit:,}",
                 f"{s.cx_limit:,}")
        _, parsed = self.client.query(
            "query Teams { organization { userCount createdIssueCount } "
            "teams(first: 250, includeArchived: true) { nodes { id key name issueCount(includeArchived: true) } } }",
            est=250 * 1.5 + 5, step="check", what="teams")
        teams = parsed["data"]["teams"]["nodes"]
        issues = sum(t.get("issueCount") or 0 for t in teams)
        org = parsed["data"]["organization"]
        log.info("[check] %d users, %d teams visible to this key: %s", org.get("userCount", 0), len(teams),
                 ", ".join(f"{t['key']} ({t['issueCount']} issues)" for t in teams))
        log.info("[check] Linear says %s issues were ever created; this key sees %d (incl. archived). "
                 "A big gap means private teams this user is not in.", f"{org.get('createdIssueCount', 0):,}",
                 issues)
        _, ic = self.schema.selection(self.schema.item_type("issues"))
        _, cc = self.schema.selection(self.schema.item_type("comments"))
        getter, ptype, fields = self.child_fields("issues")
        job = {"fields": {fd["name"]: fd for fd in fields}}
        bundle = self.unit_cost(job, ("x", [(fd["name"], None, fd["first"]) for fd in fields]))
        cx = issues * (1 + ic) + issues * 3 * (1 + cc) + issues * bundle
        req = issues / max(1, int(TARGET_CX / (1 + ic))) + issues * 3 / max(1, int(TARGET_CX / (1 + cc))) + \
            issues / max(1, int(TARGET_CX / bundle)) + 300
        hours = max(cx / (s.cx_limit * PACE), req / (s.req_limit * PACE))
        log.info("[check] rough estimate (assuming 3 comments per issue): %s complexity points, %s requests "
                 "-> about %.1f hours, plus file downloads in parallel", f"{cx:,.0f}", f"{req:,.0f}", hours)
        for t in sorted(self.schema.root_types):
            self.schema.selection(t)
        for name in self.schema.uncovered_lists():
            log.warning("[check] NOT_EXPORTED: %s is a list in Linear's API that no step covers", name)
        log.info("[check] key works. Fields left out because they look secret: %s",
                 ", ".join(sorted(self.schema.omitted)) or "none")


# ---------------------------------------------------------------------------
def setup_logging(log_dir, run_id):
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(threadName)-10s %(message)s")
    handlers = [logging.StreamHandler(sys.stdout)]
    path = None
    if log_dir:
        log_dir.mkdir(parents=True, exist_ok=True)
        path = log_dir / f"export-{run_id}.log"
        handlers.append(logging.FileHandler(path, encoding="utf-8"))
    for h in handlers:
        h.setFormatter(fmt)
        h.addFilter(RedactFilter())
        log.addHandler(h)
    log.setLevel(logging.INFO)
    for noisy in ("botocore", "boto3", "urllib3", "s3transfer"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return path


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Export everything from a Linear workspace to S3. See README.md.")
    ap.add_argument("--steps", default="all", help=f"comma-separated steps to run (default: all): {','.join(STEPS)}")
    ap.add_argument("--out", default="./export-data",
                    help="local folder for raw data, progress and logs (default: ./export-data)")
    ap.add_argument("--local-only", action="store_true", help="do not upload to S3 (for a trial run)")
    ap.add_argument("--check", action="store_true",
                    help="check the key, show limits, visible teams and a time estimate; export nothing")
    ap.add_argument("--max-pages", type=int, default=0,
                    help="trial runs only: stop each list after this many pages (lists are not marked done)")
    args = ap.parse_args(argv)
    if args.steps == "all":
        args.steps = set(STEPS)
    else:
        args.steps = {s.strip() for s in args.steps.split(",") if s.strip()}
        bad = args.steps - set(STEPS)
        if bad:
            ap.error(f"unknown step(s): {', '.join(sorted(bad))}. Valid: {', '.join(STEPS)}")
    return args


def load_dotenv(*paths):
    """Minimal .env reader: KEY=VALUE lines, # comments, optional quotes and
    `export`. Variables already in the environment win."""
    loaded = []
    for path in paths:
        path = Path(path)
        if not path.is_file() or path in loaded:
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            if k.startswith("export "):
                k = k[7:].strip()
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in "'\"":
                v = v[1:-1]
            else:
                v = v.split(" #", 1)[0].strip()
            if k and k not in os.environ:
                os.environ[k] = v
        loaded.append(path)
    return loaded


def main(argv=None):
    global API_KEY
    args = parse_args(argv)
    env_files = load_dotenv(Path.cwd() / ".env", Path(__file__).resolve().parent / ".env")
    API_KEY = os.environ.get("LINEAR_API_KEY", "").strip()
    if not API_KEY:
        sys.exit("LINEAR_API_KEY is not set. Add it to .env (see .env.example) or export it.")
    if API_KEY.lower().startswith("bearer "):
        sys.exit("LINEAR_API_KEY should be the key alone (lin_api_...), without 'Bearer'.")
    run_id = utcnow().strftime("%Y%m%dT%H%M%SZ")

    if args.check:
        setup_logging(None, run_id)
        ex = Exporter(args, None, run_id)
        try:
            ex.check()
        except FatalError as e:
            log.error("FATAL: %s", e)
            return 2
        except ApiError as e:
            log.error("check failed: %s", e)
            return 1
        return 0

    bucket = prefix = region = None
    if not args.local_only:
        s3_uri = os.environ.get("S3_URI", "").strip()
        if not s3_uri:
            sys.exit("S3_URI is not set. Add it to .env (see .env.example), or use --local-only for a trial run.")
        try:
            bucket, prefix, region = parse_s3_uri(s3_uri)
        except ValueError as e:
            sys.exit(f"S3_URI is not valid: {e}")
        prefix = f"{prefix}/{EXPORT_FOLDER}" if prefix else EXPORT_FOLDER

    root = Path(args.out).resolve()
    root.mkdir(parents=True, exist_ok=True)
    lock_file = open(root / "run.lock", "w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"another export is already running on {root}. Run only one at a time: "
                 "both would use the same Linear rate limit.")

    log_path = setup_logging(root / "logs", run_id)
    threading.excepthook = lambda a: log.error(
        "thread %s crashed", a.thread.name if a.thread else "?",
        exc_info=(a.exc_type, a.exc_value, a.exc_traceback))
    store = Store(root, bucket, prefix, region)
    if env_files:
        log.info("settings read from %s", ", ".join(str(p) for p in env_files))
    log.info("Linear export %s | steps: %s | data: %s | upload to: %s | log: %s", run_id,
             ",".join(s for s in STEPS if s in args.steps), root,
             store.where("") if store.s3 else "nowhere (--local-only)", log_path)
    if args.max_pages:
        log.info("trial: at most %d page(s) per list (--max-pages); lists are not marked finished",
                 args.max_pages)

    def on_signal(signum, _frame):
        if STOP.is_set():
            log.error("second stop signal: exiting immediately")
            os._exit(130)
        log.warning("stop requested: finishing in-flight requests and saving progress "
                    "(send again to exit immediately)")
        STOP.set()

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    ex = Exporter(args, store, run_id)
    code = 0
    try:
        ex.run(args.steps)
    except FatalError as e:
        STOP.set()
        ex.events.emit("FATAL", "run", "", str(e))
        code = 2
    except Stopped:
        pass
    except Exception:  # noqa: BLE001 - an unexpected bug must still reach the log file
        STOP.set()
        log.exception("FATAL: the export crashed unexpectedly. Progress so far is saved; "
                      "fix the cause and run the same command again to continue.")
        code = 2
    finally:
        ex.status_stop.set()
        if code:
            try:
                ex.write_summary(args.steps)
            except Exception:  # noqa: BLE001
                log.exception("could not write summary.json")
    s3_complete = store.log_summary()
    if code == 0 and STOP.is_set():
        log.warning("stopped before finishing. Run the same command again to continue.")
        code = 130
    elif code == 0 and ex.failures.count:
        log.warning("finished with %d failure(s), listed in state/failures.jsonl and above. "
                    "Run the same command again to retry them.", ex.failures.count)
        code = 1
    elif code == 0 and not s3_complete:
        log.warning("finished, but some files did not reach S3 (listed above)")
        code = 1
    elif code == 0:
        log.info("finished: everything exported. Coverage report: %s", store.where("summary.json"))
    if store.s3:
        try:
            sent = store.upload(f"logs/{log_path.name}")
        except FatalError as e:
            log.warning("%s", e)
            sent = False
        if sent:
            print(f"log uploaded to {store.where(f'logs/{log_path.name}')}", file=sys.stderr)
        else:
            log.error("could not upload this log to S3; it is only at %s", log_path)
            code = code or 1
    return code


if __name__ == "__main__":
    sys.exit(main())
