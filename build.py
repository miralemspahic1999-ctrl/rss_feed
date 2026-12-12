#!/usr/bin/env python3
"""AI Radar: merge, dedupe and rank AI / AI-safety sources into clean Atom feeds.

Sources (RSS, arXiv, Hugging Face Daily Papers, Bluesky people/lists/starter
packs, Hacker News, optional X via RSSHub) are fetched in parallel, normalised
into items, deduplicated across sources (URL, arXiv id, title), scored per topic
with weighted keywords plus a social-signal boost, and written out as:

  public/<topic>.xml   one Atom feed per topic
  public/all.xml       everything that passed any topic
  public/digest.xml    one entry per finished day with the top items
  public/sources.opml  the raw sources, for importing into a reader
  public/index.html    landing page with subscribe links and source health
  public/health.json   machine-readable source status

State (seen items, HTTP validators, health) lives in .state/ so each run only
does conditional GETs and items keep stable ids and first-seen times.
"""
from __future__ import annotations

import argparse
import calendar
import concurrent.futures as cf
import datetime as dt
import hashlib
import html
import json
import logging
import math
import os
import re
import sys
import threading
import time
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass, field
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import feedparser
import requests
import yaml

log = logging.getLogger("radar")
UTC = dt.timezone.utc
BSKY_API = "https://public.api.bsky.app/xrpc"
HF_API = "https://huggingface.co/api/daily_papers"
SOCIAL_KINDS = {"social", "discussion"}
ATOM_NS = "http://www.w3.org/2005/Atom"


# --------------------------------------------------------------------------- utils

def now_utc() -> dt.datetime:
    return dt.datetime.now(UTC).replace(microsecond=0)


def iso(d: dt.datetime) -> str:
    return d.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s: str | None) -> dt.datetime | None:
    if not s:
        return None
    try:
        d = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    return d if d.tzinfo else d.replace(tzinfo=UTC)


def struct_to_dt(t) -> dt.datetime | None:
    return dt.datetime.fromtimestamp(calendar.timegm(t), UTC) if t else None


TAG_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")


def clean_text(s: str | None, limit: int = 600) -> str:
    s = html.unescape(TAG_RE.sub(" ", s or ""))
    s = WS_RE.sub(" ", s).strip()
    if len(s) > limit:
        s = s[:limit].rsplit(" ", 1)[0] + "…"
    return s


# ------------------------------------------------------------ URL canonicalisation

ARXIV_RE = re.compile(
    r"(?:arxiv\.org/(?:abs|pdf|html)|huggingface\.co/papers|alphaxiv\.org(?:/abs)?)/(\d{4}\.\d{4,5})(?:v\d+)?",
    re.I,
)
TRACKING_PARAMS = re.compile(
    r"^(utm_.*|ref|ref_src|ref_url|fbclid|gclid|mc_cid|mc_eid|igshid|si|source|cmpid|campaign)$", re.I
)


def canonical_url(url: str) -> str:
    parts = urlsplit(url.strip())
    host = parts.netloc.lower().removeprefix("www.").removeprefix("m.")
    path = re.sub(r"/+$", "", parts.path) or "/"
    query = []
    for k, v in parse_qsl(parts.query, keep_blank_values=True):
        if TRACKING_PARAMS.match(k):
            continue
        if k == "r" and "/p/" in path:  # Substack referral codes
            continue
        query.append((k, v))
    return urlunsplit(("https", host, path, urlencode(sorted(query)), ""))


def clean_url(url: str) -> str:
    """Strip tracking parameters but otherwise keep the URL as published."""
    parts = urlsplit(url.strip())
    q = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
         if not TRACKING_PARAMS.match(k) and not (k == "r" and "/p/" in parts.path)]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(q), parts.fragment))


def url_key(url: str) -> str:
    m = ARXIV_RE.search(url or "")
    if m:
        return f"arxiv:{m.group(1)}"
    return "url:" + canonical_url(url)


STOP = {"a", "an", "the", "of", "and", "for", "to", "in", "on", "with", "is", "are", "via", "by"}


def title_tokens(title: str) -> list[str]:
    t = re.sub(r"^\s*(\[[^\]]*\]|ainews|arxiv:\S+)\s*", "", title.lower())
    return [w for w in re.findall(r"[a-z0-9]+", t) if w not in STOP]


def jaccard(a: set, b: set) -> float:
    return len(a & b) / len(a | b) if a and b else 0.0


# ------------------------------------------------------------------------- model

@dataclass
class Item:
    key: str
    title: str
    url: str
    kind: str                      # article | paper | social | discussion
    sources: list[str]
    published: str
    first_seen: str = ""
    summary: str = ""
    author: str = ""
    links: list[str] = field(default_factory=list)       # outbound link keys (social posts)
    signals: dict[str, float] = field(default_factory=dict)  # source -> engagement
    mentions: dict[str, dict] = field(default_factory=dict)  # post url -> mention
    aliases: list[str] = field(default_factory=list)         # other keys merged into this item


# -------------------------------------------------------------------------- http

class Http:
    """requests wrapper with retries and ETag / Last-Modified caching."""

    def __init__(self, meta_path: Path, timeout: float = 20, retries: int = 2, user_agent: str = "ai-radar/1.0"):
        self.meta_path = meta_path
        self.meta: dict = json.loads(meta_path.read_text()) if meta_path.exists() else {}
        self.timeout, self.retries = timeout, retries
        self.lock = threading.Lock()
        self.session = requests.Session()
        self.session.headers["User-Agent"] = user_agent

    def _request(self, url: str, params: dict | None, headers: dict) -> requests.Response:
        return self.session.get(url, params=params, headers=headers, timeout=self.timeout)

    def get(self, url: str, params: dict | None = None, conditional: bool = False) -> tuple[int, bytes | None]:
        headers = {}
        if conditional:
            with self.lock:
                m = self.meta.get(url, {})
            if m.get("etag"):
                headers["If-None-Match"] = m["etag"]
            if m.get("last_modified"):
                headers["If-Modified-Since"] = m["last_modified"]
        for attempt in range(self.retries + 1):
            try:
                r = self._request(url, params, headers)
                if r.status_code == 304:
                    return 304, None
                if r.status_code in (429, 500, 502, 503, 504) and attempt < self.retries:
                    time.sleep(2 * 2 ** attempt)
                    continue
                r.raise_for_status()
                if conditional:
                    with self.lock:
                        self.meta[url] = {
                            "etag": r.headers.get("ETag"),
                            "last_modified": r.headers.get("Last-Modified"),
                        }
                return r.status_code, r.content
            except requests.RequestException:
                if attempt >= self.retries:
                    raise
                time.sleep(2 ** attempt)
        raise RuntimeError("unreachable")

    def get_json(self, url: str, **params):
        _, body = self.get(url, params=params or None)
        return json.loads(body)

    def forget(self, url: str):
        with self.lock:
            self.meta.pop(url, None)

    def save(self):
        self.meta_path.write_text(json.dumps(self.meta, indent=1, sort_keys=True))


# ---------------------------------------------------------------------- fetchers

class Skip(Exception):
    """Source deliberately not fetched (e.g. missing credentials)."""


def fetch_rss(src: dict, http: Http, ctx: dict) -> list[Item]:
    url = src["url"]
    status, body = http.get(url, conditional=True)
    if status == 304:
        ctx["status"] = "not-modified"
        return []
    fp = feedparser.parse(body)
    if fp.bozo and not fp.entries:
        http.forget(url)  # don't let a cached validator hide a broken feed
        raise ValueError(f"unparseable feed: {fp.bozo_exception}")
    entries = []
    for e in fp.entries:
        d = struct_to_dt(e.get("published_parsed") or e.get("updated_parsed"))
        entries.append((d or now_utc(), e))
    entries.sort(key=lambda x: x[0], reverse=True)

    items = []
    kind = src.get("kind", "article")
    is_hn = "hnrss" in url
    for d, e in entries[: src.get("max_items", 30)]:
        link = clean_url(e.get("link") or "")
        title = clean_text(e.get("title"), 300)
        if not link or not title:
            continue
        raw = e.get("summary") or (e.get("content") or [{}])[0].get("value", "")
        hrefs = re.findall(r'href=["\']([^"\']+)', raw)
        # arXiv: drop re-announcements of revised papers
        ann = e.get("arxiv_announce_type") or (re.search(r"Announce Type:\s*(\S+)", raw) or [None, None])[1]
        if src.get("skip_replacements", True) and ann and ann.startswith("replace"):
            continue
        raw = re.sub(r"^.*?Announce Type:\s*\S+\s*(Abstract:)?\s*", "", raw, flags=re.S) if ann else raw
        signals = {}
        if is_hn:
            pts = re.search(r"Points:\s*(\d+)", raw)
            cmts = re.search(r"Comments:\s*(\d+)", raw)
            signals[src["name"]] = int(pts.group(1)) if pts else 0
            if cmts:
                signals[src["name"]] += int(cmts.group(1)) / 2
            raw = ""
        it = Item(
            key=url_key(link), title=title, url=link, kind=kind, sources=[src["name"]],
            published=iso(d), summary=clean_text(raw), author=clean_text(e.get("author"), 120),
            signals=signals,
        )
        if kind in SOCIAL_KINDS:
            own = urlsplit(link).netloc
            it.links = list(dict.fromkeys(
                [url_key(link)] + [url_key(h) for h in hrefs if h.startswith("http") and urlsplit(h).netloc != own]))
            if is_hn and e.get("comments"):
                it.url, it.key = e["comments"], url_key(e["comments"])
        items.append(it)
    return items


def fetch_hf_daily(src: dict, http: Http, ctx: dict) -> list[Item]:
    data = http.get_json(HF_API, limit=src.get("max_items", 100))
    min_up = src.get("min_upvotes", 0)
    items = []
    for e in data:
        p = e.get("paper", {})
        pid, up = p.get("id"), p.get("upvotes", 0) or 0
        if not pid or up < min_up:
            continue
        d = parse_iso(e.get("publishedAt") or p.get("publishedAt")) or now_utc()
        url = f"https://huggingface.co/papers/{pid}"
        items.append(Item(
            key=url_key(url), title=clean_text(p.get("title") or e.get("title"), 300), url=url,
            kind="paper", sources=[src["name"]], published=iso(d),
            summary=clean_text(p.get("ai_summary") or p.get("summary") or e.get("summary")),
            author=", ".join(a.get("name", "") for a in (p.get("authors") or [])[:4]),
            signals={src["name"]: up},
        ))
    return items


def _bsky_did(http: Http, handle: str) -> str:
    if handle.startswith("did:"):
        return handle
    return http.get_json(f"{BSKY_API}/com.atproto.identity.resolveHandle", handle=handle)["did"]


def _bsky_list_uri(http: Http, src: dict) -> str:
    if "starter_pack" in src:
        m = re.search(r"/starter-pack/([^/]+)/([^/?#]+)", src["starter_pack"])
        if not m:
            raise ValueError(f"bad starter pack url: {src['starter_pack']}")
        sp = f"at://{_bsky_did(http, m.group(1))}/app.bsky.graph.starterpack/{m.group(2)}"
        return http.get_json(f"{BSKY_API}/app.bsky.graph.getStarterPack", starterPack=sp)["starterPack"]["list"]["uri"]
    m = re.search(r"/profile/([^/]+)/lists/([^/?#]+)", src["list"])
    if not m:
        raise ValueError(f"bad list url: {src['list']}")
    return f"at://{_bsky_did(http, m.group(1))}/app.bsky.graph.list/{m.group(2)}"


def _bsky_post_links(post: dict) -> list[str]:
    urls = []
    for f in (post.get("record") or {}).get("facets") or []:
        for feat in f.get("features") or []:
            if feat.get("uri"):
                urls.append(feat["uri"])
    emb = post.get("embed") or {}
    for e in (emb, emb.get("media") or {}):
        ext = e.get("external") or {}
        if ext.get("uri"):
            urls.append(ext["uri"])
    return list(dict.fromkeys(url_key(u) for u in urls))


def _bsky_items(feed: list, src: dict) -> list[Item]:
    items = []
    for fv in feed:
        if fv.get("reason"):                      # repost
            continue
        if "reply" in fv and src.get("skip_replies", True):
            continue
        p = fv["post"]
        rec = p.get("record") or {}
        text = rec.get("text") or ""
        eng = (p.get("likeCount") or 0) + 2 * (p.get("repostCount") or 0) + 2 * (p.get("quoteCount") or 0)
        if (p.get("likeCount") or 0) < src.get("min_likes", 0) or not text.strip():
            continue
        a = p.get("author") or {}
        handle = a.get("handle", "unknown")
        name = a.get("displayName") or handle
        url = f"https://bsky.app/profile/{handle}/post/{p['uri'].rsplit('/', 1)[-1]}"
        first = clean_text(text.split("\n", 1)[0], 110)
        ext = ((p.get("embed") or {}).get("external") or {})
        summary = clean_text(text, 1000)
        if ext.get("title"):
            summary += f" [link: {clean_text(ext['title'], 200)}]"
        items.append(Item(
            key=url_key(url), title=f"{name}: {first}", url=url, kind="social", sources=[src["name"]],
            published=iso(parse_iso(rec.get("createdAt")) or now_utc()), summary=summary,
            author=f"@{handle}", links=_bsky_post_links(p), signals={src["name"]: eng},
        ))
    return items


def fetch_bluesky(src: dict, http: Http, ctx: dict) -> list[Item]:
    limit = min(100, src.get("max_items", 100))
    if "handles" in src:
        items, errors = [], []
        for h in src["handles"]:
            try:
                data = http.get_json(f"{BSKY_API}/app.bsky.feed.getAuthorFeed",
                                     actor=h, limit=min(limit, 30), filter="posts_no_replies")
                items += _bsky_items(data.get("feed", []), src)
            except Exception as e:  # one dead handle shouldn't sink the group
                errors.append(f"{h}: {e}")
        if errors:
            ctx["warnings"] = errors
            if len(errors) == len(src["handles"]):
                raise RuntimeError("; ".join(errors))
        return items
    data = http.get_json(f"{BSKY_API}/app.bsky.feed.getListFeed", list=_bsky_list_uri(http, src), limit=limit)
    return _bsky_items(data.get("feed", []), src)


def fetch_x_rsshub(src: dict, http: Http, ctx: dict) -> list[Item]:
    base = os.path.expandvars(src.get("rsshub_base", "${RSSHUB_BASE}")).rstrip("/")
    if not base or "$" in base:
        raise Skip("RSSHUB_BASE not set")
    items = []
    for h in src["handles"]:
        sub = dict(src, url=f"{base}/twitter/user/{h}", kind="social")
        for it in fetch_rss(sub, http, {}):
            it.author = f"@{h}"
            it.title = f"@{h}: {it.title}"
            items.append(it)
    return items


FETCHERS = {"rss": fetch_rss, "hf_daily_papers": fetch_hf_daily, "bluesky": fetch_bluesky, "x_rsshub": fetch_x_rsshub}


# ----------------------------------------------------------------------- scoring

def keyword_label(pattern: str) -> str:
    """Readable label for a keyword regex: its first alternative without regex syntax."""
    first = re.split(r"\|(?![^(]*\))", pattern)[0]
    first = re.sub(r"\\w\*|\\d|\?|\\b|[()]", "", first).replace("[- ]", " ").replace("\\", "")
    return re.sub(r"\[.*?\]", "", first).strip() or pattern


class Scorer:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.topics = {}
        for name, t in cfg["topics"].items():
            pats = [(re.compile(rf"(?<![\w-])(?:{p})(?![\w-])", re.I), float(w), keyword_label(p))
                    for p, w in t["keywords"].items()]
            self.topics[name] = {**t, "patterns": pats}
        self.exclude = [re.compile(p, re.I) for p in cfg.get("exclude", [])]
        self.sources = {s["name"]: s for s in cfg["sources"]}
        sc = cfg.get("scoring", {})
        self.home_bonus = sc.get("home_topic_bonus", 3.0)
        self.social_weight = sc.get("social_weight", 0.6)
        self.social_cap = sc.get("social_boost_cap", 4.0)
        self.mention_bonus = sc.get("mention_bonus", 5)

    def excluded(self, it: Item) -> bool:
        src_ex = [re.compile(p, re.I) for s in it.sources for p in self.sources.get(s, {}).get("exclude", [])]
        return any(p.search(it.title) for p in self.exclude + src_ex)

    def weight(self, it: Item) -> float:
        return max((self.sources.get(s, {}).get("weight", 1.0) for s in it.sources), default=1.0)

    def boost(self, it: Item) -> float:
        total = sum(it.signals.values()) + sum(m.get("eng", 0) + self.mention_bonus for m in it.mentions.values())
        return min(self.social_cap, self.social_weight * math.log2(1 + total))

    def evaluate(self, it: Item) -> dict[str, dict]:
        """topic -> {rank, kw, matched} for each topic the item qualifies for."""
        srcs = [self.sources[s] for s in it.sources if s in self.sources]
        if not srcs:
            return {}
        body = it.summary + " " + " ".join(m.get("text", "") for m in it.mentions.values())
        boost, weight = self.boost(it), self.weight(it)
        out = {}
        for name, t in self.topics.items():
            kw, matched = 0.0, []
            for rx, w, label in t["patterns"]:
                m = rx.search(it.title)
                if m:
                    kw += 2 * w
                else:
                    m = rx.search(body)
                    if m:
                        kw += w
                if m:
                    word = m.group(0).strip()
                    if word.lower() not in (x.lower() for x in matched):
                        matched.append(word)
            home = any(name in s.get("topics", []) and not s.get("require_match") for s in srcs)
            threshold = min(s.get("min_score", t["min_score"]) for s in srcs)
            score = kw + (self.home_bonus if home else 0) + boost
            if (kw > 0 or home) and score >= threshold:
                out[name] = {"rank": round(score * weight, 2), "kw": kw, "matched": matched[:6]}
        return out


# ------------------------------------------------------------------------- store

class Store:
    def __init__(self, path: Path, scorer: Scorer):
        self.path, self.scorer = path, scorer
        raw = json.loads(path.read_text()) if path.exists() else {}
        self.items: dict[str, Item] = {k: Item(**v) for k, v in raw.items()}
        self._reindex()

    def _reindex(self):
        self.alias: dict[str, str] = {}
        self.titles: dict[str, str] = {}
        self.link_owner: dict[str, str] = {}
        for k, it in self.items.items():
            self._index(it)

    def _index(self, it: Item):
        self.alias[it.key] = it.key
        for a in it.aliases:
            self.alias.setdefault(a, it.key)
        if it.kind not in SOCIAL_KINDS:
            toks = title_tokens(it.title)
            if len(toks) >= 4:
                self.titles[" ".join(toks)] = it.key
        else:
            for lk in it.links:
                self.link_owner.setdefault(lk, it.key)

    def _find(self, it: Item) -> str | None:
        if it.key in self.alias:
            return self.alias[it.key]
        if it.kind in SOCIAL_KINDS:
            for lk in it.links:
                if lk in self.alias and self.items[self.alias[lk]].kind not in SOCIAL_KINDS:
                    return self.alias[lk]
                if lk in self.link_owner:
                    return self.link_owner[lk]
            return None
        toks = title_tokens(it.title)
        if len(toks) >= 4:
            hit = self.titles.get(" ".join(toks))
            if hit:
                return hit
            if len(toks) >= 6:
                ts = set(toks)
                for t, k in self.titles.items():
                    if abs(len(t) - len(" ".join(toks))) < 40 and jaccard(ts, set(t.split())) >= 0.85:
                        return k
        return None

    def _as_mention(self, it: Item) -> dict:
        label = self.scorer.sources.get(it.sources[0], {}).get("label", it.sources[0])
        who = f"{it.author} on {label}" if it.author and not it.author.startswith("@") else (it.author or label)
        return {"who": who, "text": (it.summary or it.title)[:280], "url": it.url,
                "eng": sum(it.signals.values()), "source": it.sources[0]}

    def _merge(self, target: Item, it: Item):
        if it.key != target.key and it.key not in target.aliases:
            target.aliases.append(it.key)
        if it.kind in SOCIAL_KINDS and target.kind not in SOCIAL_KINDS:
            target.mentions[it.url] = self._as_mention(it)
            self.alias[it.key] = target.key
            return
        if it.kind in SOCIAL_KINDS and target.kind in SOCIAL_KINDS and it.key != target.key:
            target.mentions[it.url] = self._as_mention(it)   # second post sharing the same link
            self.alias[it.key] = target.key
            return
        # same item seen again, or the same article/paper from another source
        target.signals.update(it.signals)
        for s in it.sources:
            if s not in target.sources:
                target.sources.append(s)
        target.mentions.update(it.mentions)
        if it.key != target.key and self.scorer.weight(it) > self.scorer.weight(target):
            target.title, target.url = it.title, it.url
        if len(it.summary) > len(target.summary):
            target.summary = it.summary
        target.published = min(target.published, it.published)
        self.alias[it.key] = target.key

    def _adopt_orphan_posts(self, it: Item):
        """A primary item arrived that earlier social posts already linked to."""
        owner = self.link_owner.get(it.key)
        if not owner or owner not in self.items:
            return
        post = self.items.pop(owner)
        it.mentions[post.url] = self._as_mention(post)
        it.mentions.update(post.mentions)
        it.aliases += [owner] + post.aliases
        self.alias[owner] = it.key
        for lk in post.links:
            if self.link_owner.get(lk) == owner:
                self.link_owner.pop(lk)

    def ingest(self, new: list[Item], now: dt.datetime, max_age_days: int) -> int:
        cutoff = iso(now - dt.timedelta(days=max_age_days))
        added = 0
        new = [i for i in new if i.published >= cutoff and not self.scorer.excluded(i)]
        new.sort(key=lambda i: (i.kind in SOCIAL_KINDS, -self.scorer.weight(i)))
        for it in new:
            hit = self._find(it)
            if hit and hit in self.items:
                self._merge(self.items[hit], it)
                continue
            it.first_seen = iso(now)
            if it.kind not in SOCIAL_KINDS:
                self._adopt_orphan_posts(it)
            self.items[it.key] = it
            self._index(it)
            added += 1
        return added

    def prune(self, now: dt.datetime, keep_days: int):
        cutoff = iso(now - dt.timedelta(days=keep_days))
        self.items = {k: v for k, v in self.items.items() if v.first_seen >= cutoff}
        self._reindex()

    def save(self):
        self.path.write_text(json.dumps({k: asdict(v) for k, v in self.items.items()}, indent=0))


# ------------------------------------------------------------------------ output

def entry_id(key: str) -> str:
    return "urn:sha1:" + hashlib.sha1(key.encode()).hexdigest()


def item_html(it: Item, ev: dict, sources: dict) -> str:
    e = html.escape
    names = ", ".join(e(sources.get(s, {}).get("label", s)) for s in it.sources)
    topics = " · ".join(f"{e(t)} {v['rank']:.1f}" for t, v in sorted(ev.items(), key=lambda x: -x[1]["rank"]))
    parts = [f"<p><b>{names}</b> — {e(it.kind)} — <i>{topics}</i></p>"]
    if it.author:
        parts.append(f"<p>By {e(it.author)}</p>")
    if it.summary:
        parts.append(f"<p>{e(it.summary)}</p>")
    matched = sorted({m for v in ev.values() for m in v["matched"]})
    if matched:
        parts.append(f"<p><small>Matched: {e(', '.join(matched))}</small></p>")
    if it.mentions:
        ms = sorted(it.mentions.values(), key=lambda m: -m.get("eng", 0))[:8]
        li = "".join(
            f'<li><a href="{e(m["url"])}">{e(m["who"])}</a> ({int(m.get("eng", 0))}): {e(m.get("text", "")[:200])}</li>'
            for m in ms)
        parts.append(f"<p>Discussed by {len(it.mentions)}:</p><ul>{li}</ul>")
    return "".join(parts)


def sub(parent, tag, _text=None, **attrs):
    el = ET.SubElement(parent, tag, {k.rstrip("_"): v for k, v in attrs.items()})
    if _text is not None:
        el.text = _text
    return el


PAGE_CSS = """
:root{--bg:#f6f4ef;--card:#fffdf8;--text:#2b2a27;--muted:#6d6b66;--faint:#9b9891;--line:#e7e2d8;
--accent:#2d5b86;--chip1:#e3eee4;--chip1t:#2e6338;--chip2:#e2ebf5;--chip2t:#2a4f7a;--chip3:#f1e8dc;--chip3t:#7a5527;
--serif:Charter,"Bitstream Charter","Iowan Old Style","Sitka Text",Cambria,Georgia,serif;
--sans:system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",sans-serif}
@media(prefers-color-scheme:dark){:root{--bg:#18191c;--card:#202125;--text:#dddcd6;--muted:#a4a29b;--faint:#7c7a74;
--line:#303136;--accent:#8db7e2;--chip1:#24342a;--chip1t:#9fcfaa;--chip2:#223042;--chip2t:#a6c5e8;--chip3:#3a3024;--chip3t:#dcbb8c}}
*{box-sizing:border-box}html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--text);font:17px/1.65 var(--sans);-webkit-font-smoothing:antialiased}
.wrap{max-width:720px;margin:0 auto;padding:2.2rem 1.25rem 4rem}
a{color:var(--accent);text-decoration:none}a:hover{text-decoration:underline;text-underline-offset:3px}
header .site{font-size:.8rem;letter-spacing:.08em;text-transform:uppercase;color:var(--faint);margin:0}
header .site a{color:inherit}
h1{font-family:var(--serif);font-weight:600;font-size:2rem;line-height:1.2;margin:.3rem 0 .4rem}
.lede{color:var(--muted);margin:0 0 1.3rem}
nav.tabs{display:flex;flex-wrap:wrap;gap:.4rem;margin:0 0 1rem}
nav.tabs a{font-size:.88rem;padding:.3rem .8rem;border-radius:999px;border:1px solid var(--line);color:var(--muted);background:var(--card)}
nav.tabs a:hover{text-decoration:none;color:var(--text)}
nav.tabs a.on{background:var(--text);border-color:var(--text);color:var(--bg)}
.tools{display:flex;gap:.6rem;align-items:center;margin-bottom:.8rem}
.filters{display:flex;flex-wrap:wrap;gap:.4rem;margin:0 0 1.4rem}
.filters .fchip{font-size:.8rem;padding:.28rem .75rem;border-radius:999px;border:1px solid var(--line);background:transparent;
color:var(--muted);cursor:pointer}.filters .fchip span{color:var(--faint);margin-left:.15rem}
.filters .fchip:hover{border-color:var(--faint);color:var(--text)}
.filters .fchip.on{background:var(--accent);border-color:var(--accent);color:var(--card)}.filters .fchip.on span{color:inherit;opacity:.75}
.tools input{flex:1;font:inherit;font-size:.95rem;padding:.55rem .85rem;border-radius:10px;border:1px solid var(--line);
background:var(--card);color:var(--text);outline:none}
.tools input:focus{border-color:var(--accent)}
.tools a{font-size:.85rem;white-space:nowrap;color:var(--muted)}
h2.day{font-size:.8rem;letter-spacing:.07em;text-transform:uppercase;color:var(--faint);font-weight:600;
margin:2.2rem 0 .6rem;padding-bottom:.4rem;border-bottom:1px solid var(--line)}
article{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:1.05rem 1.25rem;margin:.75rem 0}
article .meta{font-size:.8rem;color:var(--faint);display:flex;flex-wrap:wrap;gap:.35rem .5rem;align-items:center}
article .meta .src{color:var(--muted);font-weight:600}
.chip{font-size:.7rem;font-weight:600;padding:.08rem .5rem;border-radius:999px;background:var(--chip3);color:var(--chip3t)}
.chip.t0{background:var(--chip1);color:var(--chip1t)}.chip.t1{background:var(--chip2);color:var(--chip2t)}
article h3{font-family:var(--serif);font-size:1.22rem;line-height:1.35;font-weight:600;margin:.35rem 0 .35rem}
article h3 a{color:var(--text)}article h3 a:hover{color:var(--accent);text-decoration:none}
article .sum{color:var(--muted);margin:.2rem 0 0;font-size:.96rem}
details{margin-top:.6rem;font-size:.86rem;color:var(--muted)}
details summary{cursor:pointer;color:var(--faint);list-style:none}details summary::-webkit-details-marker{display:none}
details summary:hover{color:var(--accent)}
details ul{margin:.5rem 0 .2rem;padding-left:1.1rem}details li{margin:.25rem 0}
.why{color:var(--faint);font-size:.8rem;margin:.4rem 0 0}
ol.digest{padding-left:1.3rem}ol.digest li{margin:.9rem 0}ol.digest li a{font-family:var(--serif);font-size:1.08rem;
font-weight:600;color:var(--text)}ol.digest .meta{font-size:.78rem;color:var(--faint)}
ol.digest p{margin:.15rem 0 0;color:var(--muted);font-size:.93rem}
.feeds{display:grid;gap:.75rem}.feeds article{margin:0}.feeds article h3{margin-top:0}
.url{display:flex;gap:.5rem;align-items:center;margin-top:.55rem}
.url code{flex:1;font-size:.78rem;color:var(--muted);background:var(--bg);border:1px solid var(--line);border-radius:8px;
padding:.35rem .6rem;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
button{font:inherit;font-size:.78rem;padding:.35rem .75rem;border-radius:8px;border:1px solid var(--line);background:var(--card);
color:var(--muted);cursor:pointer}button:hover{color:var(--text);border-color:var(--faint)}
table{border-collapse:collapse;width:100%;font-size:.82rem;margin-top:.6rem}
td,th{border-bottom:1px solid var(--line);padding:.4rem .4rem;text-align:left;vertical-align:top}th{color:var(--faint);font-weight:600}
.st-error{color:#c0392b}.st-ok{color:#3a7d44}.st-skipped,.st-not-modified{color:var(--faint)}
.empty{color:var(--faint);text-align:center;padding:2rem 0}footer{margin-top:3rem;font-size:.78rem;color:var(--faint)}
"""

FILTER_JS = """<script>
(function(){
const q=document.getElementById('q'), none=document.getElementById('none');
const chips=[...document.querySelectorAll('.fchip[data-g]')], disc=document.querySelector('.fchip[data-disc]');
const reset=document.querySelector('.fchip[data-all]');
let st={g:[],d:false};
try{st=Object.assign(st,JSON.parse(localStorage.getItem('radar-filters')||'{}'))}catch(e){}
const avail=new Set(chips.map(c=>c.dataset.g));st.g=st.g.filter(g=>avail.has(g));
function save(){try{localStorage.setItem('radar-filters',JSON.stringify(st))}catch(e){}}
function apply(){
  const v=q?q.value.toLowerCase().trim():'';const gs=new Set(st.g);let shown=0;
  chips.forEach(c=>c.classList.toggle('on',gs.has(c.dataset.g)));
  if(disc)disc.classList.toggle('on',st.d);
  if(reset)reset.classList.toggle('on',!gs.size&&!st.d);
  document.querySelectorAll('[data-t]').forEach(a=>{
    const ok=(!v||a.dataset.t.includes(v))&&(!gs.size||(a.dataset.g||'').split(' ').some(g=>gs.has(g)))&&(!st.d||a.dataset.m==='1');
    a.hidden=!ok;if(ok)shown++;});
  document.querySelectorAll('section.day').forEach(s=>s.hidden=!s.querySelector('[data-t]:not([hidden])'));
  if(none)none.hidden=shown>0||!document.querySelector('[data-t]');
}
chips.forEach(c=>c.onclick=()=>{const g=c.dataset.g;st.g=st.g.includes(g)?st.g.filter(x=>x!==g):[...st.g,g];save();apply()});
if(disc)disc.onclick=()=>{st.d=!st.d;save();apply()};
if(reset)reset.onclick=()=>{st={g:[],d:false};if(q)q.value='';save();apply()};
q&&q.addEventListener('input',apply);apply();
document.querySelectorAll('button[data-copy]').forEach(b=>b.onclick=()=>{navigator.clipboard.writeText(b.dataset.copy)
.then(()=>{b.textContent='Copied';setTimeout(()=>b.textContent='Copy',1500)})});
})();
</script>"""


def slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def item_groups(it: Item, sources: dict) -> list[str]:
    """Filter categories for an item: its sources' groups, plus Papers for any paper."""
    gs = [sources.get(s, {}).get("group", "Other") for s in it.sources]
    if it.kind == "paper":
        gs.append("Papers")
    return list(dict.fromkeys(gs))


def filter_bar(cfg: dict, entries: list[tuple[Item, dict]], sources: dict) -> str:
    """Toggle chips for source categories present on the page, with counts."""
    e = html.escape
    order = list(dict.fromkeys([s.get("group", "Other") for s in cfg["sources"]] + ["Papers", "Other"]))
    counts: dict[str, int] = {}
    for it, _ in entries:
        for g in item_groups(it, sources):
            counts[g] = counts.get(g, 0) + 1
    if not entries:
        return ""
    btns = [f'<button class="fchip" data-all>All <span>{len(entries)}</span></button>']
    btns += [f'<button class="fchip" data-g="{slug(g)}">{e(g)} <span>{counts[g]}</span></button>'
             for g in order if counts.get(g)]
    n_disc = sum(1 for it, _ in entries if it.mentions)
    if n_disc:
        btns.append(f'<button class="fchip" data-disc>💬 Discussed <span>{n_disc}</span></button>')
    return f'<div class="filters" role="group" aria-label="Filter by type">{"".join(btns)}</div>'


def day_label(d: dt.date, today: dt.date) -> str:
    if d == today:
        return f"Today · {d:%a %d %b}"
    if d == today - dt.timedelta(days=1):
        return f"Yesterday · {d:%a %d %b}"
    return f"{d:%A %d %B}"


def page_shell(cfg: dict, title: str, lede: str, active: str, body: str, rss: str | None, now: dt.datetime,
               search: bool = True, filters: str = "") -> str:
    e = html.escape
    site = cfg["site"]["title"]
    tabs = [(f"{k}.html", v.get("short", k.replace("-", " ").title())) for k, v in cfg["topics"].items()]
    tabs += [("all.html", "Everything"), ("digest.html", "Daily digest"), ("index.html", "Feeds & setup")]
    nav = "".join(f'<a href="{h}"{" class=on" if h == active else ""}>{e(t)}</a>' for h, t in tabs)
    tools = ""
    if search:
        rss_link = f'<a href="{e(rss)}">RSS feed</a>' if rss else ""
        tools = f'<div class="tools"><input id="q" type="search" placeholder="Filter by word, source or person…" ' \
                f'aria-label="Filter">{rss_link}</div>'
    alt = f'<link rel="alternate" type="application/atom+xml" href="{e(rss)}">' if rss else ""
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>{e(title)} · {e(site)}</title>{alt}
<style>{PAGE_CSS}</style></head><body><div class="wrap">
<header><p class="site"><a href="index.html">{e(site)}</a></p><h1>{e(title)}</h1><p class="lede">{e(lede)}</p></header>
<nav class="tabs">{nav}</nav>{tools}{filters}<main>{body}{'<p id="none" class="empty" hidden>No items match these filters.</p>' if search else ''}</main>
<footer>Updated {now:%d %b %Y, %H:%M} UTC</footer></div>{FILTER_JS}</body></html>"""


def card_html(it: Item, ev: dict, sources: dict, topic_order: list[str], topic_names: dict) -> str:
    e = html.escape
    src = sources.get(it.sources[0], {}).get("label", it.sources[0])
    extra = f" +{len(it.sources) - 1}" if len(it.sources) > 1 else ""
    chips = "".join(f'<span class="chip t{topic_order.index(t) % 2 if t in topic_order else 9}">{e(topic_names.get(t, t))}</span>'
                    for t in sorted(ev, key=lambda t: -ev[t]["rank"]))
    author = f"<span>{e(it.author)}</span>" if it.author and it.kind != "social" else ""
    kind = '<span class="chip">paper</span>' if it.kind == "paper" else ""
    summary = it.summary
    if it.kind == "social" and summary.startswith(it.title.split(": ", 1)[-1].rstrip("…")):
        summary = summary[len(it.title.split(": ", 1)[-1].rstrip("…")):].strip()
    sum_html = f'<p class="sum">{e(summary[:420])}</p>' if summary else ""
    matched = sorted({m for v in ev.values() for m in v["matched"]})
    why = f'<p class="why">Why it\'s here: {e(", ".join(matched) or "trusted source")} · score ' \
          f'{max(v["rank"] for v in ev.values()):.0f} · via {e(", ".join(sources.get(s, {}).get("label", s) for s in it.sources))}</p>'
    if it.mentions:
        ms = sorted(it.mentions.values(), key=lambda m: -m.get("eng", 0))[:8]
        li = "".join(f'<li><a href="{e(m["url"])}">{e(m["who"])}</a>: {e(m.get("text", "")[:200])}</li>' for m in ms)
        n = len(it.mentions)
        details = f'<details><summary>💬 Discussed by {n} {"person" if n == 1 else "people"}</summary><ul>{li}</ul>{why}</details>'
    else:
        details = f'<details><summary>Why it\'s here</summary>{why}</details>'
    data = e(f"{it.title} {it.summary} {src} {it.author} " + " ".join(m["who"] for m in it.mentions.values()).lower(), quote=True).lower()
    g = " ".join(slug(x) for x in item_groups(it, sources))
    return (f'<article data-t="{data}" data-g="{g}" data-m="{1 if it.mentions else 0}"><div class="meta"><span class="src">{e(src)}{extra}</span>{author}{kind}{chips}</div>'
            f'<h3><a href="{e(it.url)}">{e(it.title)}</a></h3>{sum_html}{details}</article>')


def write_feed_page(path: Path, cfg: dict, title: str, lede: str, rss: str, entries: list[tuple[Item, dict]],
                    sources: dict, now: dt.datetime):
    tz = ZoneInfo(cfg.get("digest", {}).get("timezone", "UTC"))
    today = now.astimezone(tz).date()
    order = list(cfg["topics"])
    names = {k: v.get("short", k.title()) for k, v in cfg["topics"].items()}
    groups: dict[dt.date, list[str]] = {}
    for it, ev in entries:
        d = parse_iso(it.first_seen or it.published).astimezone(tz).date()
        groups.setdefault(d, []).append(card_html(it, ev, sources, order, names))
    body = "".join(f'<section class="day"><h2 class="day">{day_label(d, today)}</h2>{"".join(c)}</section>'
                   for d, c in sorted(groups.items(), reverse=True)) or '<p class="empty">Nothing here yet.</p>'
    path.write_text(page_shell(cfg, title, lede, path.name, body, rss, now,
                               filters=filter_bar(cfg, entries, sources)), encoding="utf-8")


def write_digest_page(path: Path, cfg: dict, days: list[tuple[dt.date, list]], sources: dict, now: dt.datetime):
    e = html.escape
    names = {k: v.get("short", k.title()) for k, v in cfg["topics"].items()}
    secs = []
    for d, top in days:
        lis = []
        for it, ev in top:
            src = sources.get(it.sources[0], {}).get("label", it.sources[0])
            disc = f" · 💬 {len(it.mentions)}" if it.mentions else ""
            tags = " · ".join(names.get(t, t) for t in sorted(ev, key=lambda t: -ev[t]["rank"]))
            data = e(f"{it.title} {it.summary} {src}".lower(), quote=True)
            g = " ".join(slug(x) for x in item_groups(it, sources))
            lis.append(f'<li data-t="{data}" data-g="{g}" data-m="{1 if it.mentions else 0}"><a href="{e(it.url)}">{e(it.title)}</a>'
                       f'<div class="meta">{e(src)} · {e(tags)}{disc}</div><p>{e(it.summary[:220])}</p></li>')
        secs.append(f'<section class="day"><h2 class="day">{d:%A %d %B}</h2><ol class="digest">{"".join(lis)}</ol></section>')
    body = "".join(secs) or '<p class="empty">The first digest appears after the first full day of collecting.</p>'
    path.write_text(page_shell(cfg, "Daily digest", "The day's most important items across all topics, one list per day.",
                               "digest.html", body, "digest.xml", now,
                               filters=filter_bar(cfg, [x for _, top in days for x in top], sources)), encoding="utf-8")


def write_atom(path: Path, title: str, subtitle: str, self_url: str, site_url: str,
               entries: list[tuple[Item, dict]], sources: dict, now: dt.datetime):
    ET.register_namespace("", ATOM_NS)
    feed = ET.Element("feed", {"xmlns": ATOM_NS})
    sub(feed, "title", title)
    sub(feed, "subtitle", subtitle)
    sub(feed, "id", self_url)
    sub(feed, "updated", iso(now))
    sub(feed, "link", rel="self", href=self_url)
    sub(feed, "link", rel="alternate", href=site_url)
    sub(feed, "generator", "ai-radar")
    for it, ev in entries:
        en = sub(feed, "entry")
        sub(en, "id", entry_id(it.key))
        sub(en, "title", it.title)
        sub(en, "link", rel="alternate", href=it.url)
        sub(en, "published", it.published)
        sub(en, "updated", it.first_seen or it.published)
        sub(sub(en, "author"), "name", it.author or sources.get(it.sources[0], {}).get("label", it.sources[0]))
        for t in ev:
            sub(en, "category", term=t)
        sub(en, "summary", it.summary[:400], type="text")
        sub(en, "content", item_html(it, ev, sources), type="html")
    tree = ET.ElementTree(feed)
    ET.indent(tree, space=" ")
    tree.write(path, encoding="utf-8", xml_declaration=True)


def write_digest(path: Path, cfg: dict, scored: list[tuple[Item, dict]], sources: dict, now: dt.datetime):
    dcfg = cfg.get("digest", {})
    tz = ZoneInfo(dcfg.get("timezone", "UTC"))
    days, per_day = dcfg.get("days", 7), dcfg.get("items_per_day", 20)
    today = now.astimezone(tz).date()
    by_day: dict[dt.date, list] = {}
    for it, ev in scored:
        d = parse_iso(it.first_seen).astimezone(tz).date()
        if today - dt.timedelta(days=days) <= d < today:   # finished days only, so entries never change
            by_day.setdefault(d, []).append((it, ev))
    ET.register_namespace("", ATOM_NS)
    site = cfg["site"]
    feed = ET.Element("feed", {"xmlns": ATOM_NS})
    sub(feed, "title", f"{site['title']} — Daily digest")
    self_url = f"{site['base_url'].rstrip('/')}/digest.xml"
    sub(feed, "id", self_url)
    sub(feed, "updated", iso(now))
    sub(feed, "link", rel="self", href=self_url)
    e = html.escape
    blocks = []
    for d in sorted(by_day, reverse=True):
        top = sorted(by_day[d], key=lambda x: -max(v["rank"] for v in x[1].values()))[:per_day]
        rows = []
        for it, ev in top:
            tags = ", ".join(sorted(ev))
            src = e(sources.get(it.sources[0], {}).get("label", it.sources[0]))
            disc = f" — {len(it.mentions)} mentions" if it.mentions else ""
            blurb = e(it.summary[:220])
            rows.append(f'<li><a href="{e(it.url)}"><b>{e(it.title)}</b></a> <small>[{e(tags)}] {src}{disc}</small>'
                        f'<br/>{blurb}</li>')
        en = sub(feed, "entry")
        sub(en, "id", f"{self_url}#{d.isoformat()}")
        sub(en, "title", f"Top {len(top)} for {d:%a %d %b %Y}")
        sub(en, "link", rel="alternate", href=site["base_url"])
        end = dt.datetime.combine(d + dt.timedelta(days=1), dt.time(), tz)
        sub(en, "updated", iso(end))
        sub(sub(en, "author"), "name", "ai-radar")
        sub(en, "content", "<ol>" + "".join(rows) + "</ol>", type="html")
        blocks.append((d, top))
    tree = ET.ElementTree(feed)
    ET.indent(tree, space=" ")
    tree.write(path, encoding="utf-8", xml_declaration=True)
    return blocks


def opml_urls(src: dict) -> list[tuple[str, str]]:
    t = src.get("type", "rss")
    if t == "rss":
        return [(src.get("label", src["name"]), src["url"])]
    if t == "bluesky" and "handles" in src:
        return [(f"@{h}", f"https://bsky.app/profile/{h}/rss") for h in src["handles"]]
    return []


def write_opml(path: Path, cfg: dict):
    root = ET.Element("opml", version="2.0")
    sub(sub(root, "head"), "title", cfg["site"]["title"] + " — sources")
    body = sub(root, "body")
    groups: dict[str, ET.Element] = {}
    for s in cfg["sources"]:
        if not s.get("enabled", True):
            continue
        g = s.get("group", "Other")
        if g not in groups:
            groups[g] = sub(body, "outline", text=g, title=g)
        for label, url in opml_urls(s):
            sub(groups[g], "outline", type="rss", text=label, title=label, xmlUrl=url)
    tree = ET.ElementTree(root)
    ET.indent(tree, space=" ")
    tree.write(path, encoding="utf-8", xml_declaration=True)


def write_index(path: Path, cfg: dict, feeds: list[tuple[str, str, int]], health: dict, now: dt.datetime):
    e = html.escape
    base = cfg["site"]["base_url"].rstrip("/")
    desc = {f"{k}.xml": v.get("description", "") for k, v in cfg["topics"].items()}
    desc["all.xml"] = "Every topic in one stream, without duplicates."
    desc["digest.xml"] = "One short list per day with the top items. The calmest option."
    cards = "".join(
        f'<article><h3><a href="{f[:-4]}.html">{e(t)}</a></h3><p class="sum">{e(desc.get(f, ""))} '
        f'<span style="color:var(--faint)">({n} {("day" if n == 1 else "days") if f == "digest.xml" else ("item" if n == 1 else "items")})</span></p>'
        f'<div class="url"><code>{e(base)}/{f}</code><button data-copy="{e(base)}/{f}">Copy</button></div></article>'
        for f, t, n in feeds)
    bad = [n for n, h in health.items() if h["status"] == "error"]
    okn = sum(h["status"] in ("ok", "not-modified") for h in health.values())
    hrows = "".join(
        f"<tr><td>{e(n)}</td><td class='st-{e(h['status'])}'>{e(h['status'])}</td><td>{h.get('items', 0)}</td>"
        f"<td>{e((h.get('last_ok') or '-')[:16].replace('T', ' '))}</td><td>{e((h.get('error') or '')[:140])}</td></tr>"
        for n, h in sorted(health.items(), key=lambda x: (x[1]["status"] in ("ok", "not-modified"), x[0])))
    summary = f"Source health: {okn} working" + (f", {len(bad)} with errors" if bad else "")
    body = f"""<div class="feeds">{cards}</div>
<p class="lede" style="margin-top:1.4rem">To subscribe, copy an address above into your RSS reader.
<a href="sources.opml">sources.opml</a> has the raw source list.</p>
<details{" open" if bad else ""}><summary>{e(summary)}</summary><table><tr><th>Source</th><th>Status</th><th>New</th>
<th>Last OK (UTC)</th><th>Error</th></tr>{hrows}</table></details>"""
    path.write_text(page_shell(cfg, "Your feeds", "Read in the browser, or subscribe in any RSS reader.",
                               "index.html", body, None, now, search=False), encoding="utf-8")


# -------------------------------------------------------------------------- main

def run(cfg: dict, http: Http, state_dir: Path, out_dir: Path, now: dt.datetime | None = None) -> dict:
    now = now or now_utc()
    state_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    site = cfg["site"]
    scorer = Scorer(cfg)
    store = Store(state_dir / "items.json", scorer)
    health_path = state_dir / "health.json"
    health = json.loads(health_path.read_text()) if health_path.exists() else {}

    sources = [s for s in cfg["sources"] if s.get("enabled", True)]
    results: list[Item] = []

    def work(src):
        ctx = {"status": "ok"}
        try:
            items = FETCHERS[src.get("type", "rss")](src, http, ctx)
            return src, items, ctx, None
        except Skip as e:
            return src, [], {"status": "skipped"}, str(e)
        except Exception as e:
            return src, [], {"status": "error"}, f"{type(e).__name__}: {e}"

    with cf.ThreadPoolExecutor(max_workers=site.get("concurrency", 8)) as pool:
        for src, items, ctx, err in pool.map(work, sources):
            h = health.get(src["name"], {})
            h.update(status=ctx["status"], items=len(items), error=err or "; ".join(ctx.get("warnings", [])))
            if ctx["status"] in ("ok", "not-modified"):
                h["last_ok"], h["failures"] = iso(now), 0
            elif ctx["status"] == "error":
                h["failures"] = h.get("failures", 0) + 1
                log.warning("%s failed (%d in a row): %s", src["name"], h["failures"], err)
            health[src["name"]] = h
            results += items
    for gone in set(health) - {s["name"] for s in sources}:
        health.pop(gone)

    max_age = site.get("max_age_days", 14)
    added = store.ingest(results, now, max_age)
    store.prune(now, max_age + 7)

    scored = []
    for it in store.items.values():
        if it.first_seen < iso(now - dt.timedelta(days=max_age)):
            continue
        ev = scorer.evaluate(it)
        if ev:
            scored.append((it, ev))

    base = site["base_url"].rstrip("/")
    cap = site.get("max_items_per_feed", 150)
    half_life = site.get("half_life_hours", 72)

    def decayed(it, rank):
        age_h = (now - parse_iso(it.first_seen)).total_seconds() / 3600
        return rank * 0.5 ** (age_h / half_life)

    feeds = []
    for name, t in cfg["topics"].items():
        sel = [(it, ev) for it, ev in scored if name in ev]
        sel = sorted(sel, key=lambda x: -decayed(x[0], x[1][name]["rank"]))[:cap]
        sel.sort(key=lambda x: x[0].first_seen, reverse=True)
        write_atom(out_dir / f"{name}.xml", f"{site['title']} — {t['title']}", t.get("description", ""),
                   f"{base}/{name}.xml", base, sel, scorer.sources, now)
        write_feed_page(out_dir / f"{name}.html", cfg, t["title"], t.get("description", ""), f"{name}.xml",
                        sel, scorer.sources, now)
        feeds.append((f"{name}.xml", t["title"], len(sel)))
    allsel = sorted(scored, key=lambda x: -decayed(x[0], max(v["rank"] for v in x[1].values())))[:cap]
    allsel.sort(key=lambda x: x[0].first_seen, reverse=True)
    write_atom(out_dir / "all.xml", f"{site['title']} — Everything", "All topics, deduplicated and ranked",
               f"{base}/all.xml", base, allsel, scorer.sources, now)
    write_feed_page(out_dir / "all.html", cfg, "Everything", "Every topic in one stream, without duplicates.",
                    "all.xml", allsel, scorer.sources, now)
    feeds.append(("all.xml", "Everything", len(allsel)))
    days = write_digest(out_dir / "digest.xml", cfg, scored, scorer.sources, now)
    write_digest_page(out_dir / "digest.html", cfg, days, scorer.sources, now)
    feeds.append(("digest.xml", "Daily digest", len(days)))
    write_opml(out_dir / "sources.opml", cfg)
    write_index(out_dir / "index.html", cfg, feeds, health, now)
    (out_dir / "health.json").write_text(json.dumps(health, indent=1, sort_keys=True))

    store.save()
    health_path.write_text(json.dumps(health, indent=1, sort_keys=True))
    http.save()
    summary = {"fetched": len(results), "new": added, "stored": len(store.items), "eligible": len(scored),
               "feeds": {f: n for f, _, n in feeds}, "errors": [n for n, h in health.items() if h["status"] == "error"]}
    log.info("summary: %s", json.dumps(summary))
    return summary


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--config", default="feeds.yaml")
    ap.add_argument("--state", default=".state")
    ap.add_argument("--out", default="public")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO, format="%(levelname)s %(message)s")
    cfg = yaml.safe_load(Path(a.config).read_text())
    names = [s["name"] for s in cfg["sources"]]
    dupes = {n for n in names if names.count(n) > 1}
    if dupes:
        sys.exit(f"duplicate source names: {dupes}")
    state = Path(a.state)
    state.mkdir(parents=True, exist_ok=True)
    http = Http(state / "http.json", user_agent=cfg["site"].get("user_agent", "ai-radar/1.0"))
    summary = run(cfg, http, state, Path(a.out))
    if summary["errors"] and len(summary["errors"]) == len([s for s in cfg["sources"] if s.get("enabled", True)]):
        sys.exit("every source failed")


if __name__ == "__main__":
    main()
