"""Offline end-to-end tests: fake HTTP responses for every source type."""
import datetime as dt
import json
import sys
from pathlib import Path
from urllib.parse import urlencode

import feedparser
import pytest
import requests
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import build  # noqa: E402

NOW1 = dt.datetime(2026, 12, 10, 12, 0, tzinfo=dt.timezone.utc)
NOW2 = dt.datetime(2026, 12, 11, 12, 0, tzinfo=dt.timezone.utc)


def rss(title, items):
    body = "".join(
        f"<item><title>{t}</title><link>{l}</link><description><![CDATA[{d}]]></description>"
        f"<pubDate>{p}</pubDate>{extra}</item>"
        for t, l, d, p, extra in items)
    return f'<?xml version="1.0"?><rss version="2.0" xmlns:arxiv="http://arxiv.org/schemas/atom"><channel><title>{title}</title>{body}</channel></rss>'


D1 = "Wed, 09 Dec 2026 10:00:00 GMT"
D2 = "Thu, 10 Dec 2026 18:00:00 GMT"

AF = rss("AF", [
    ("Reward hacking in frontier reasoning models", "https://www.alignmentforum.org/posts/abc/reward-hacking?utm_source=rss",
     "We study reward hacking and scheming in RL-trained models.", D1, ""),
    ("A note on Bayesian epistemics", "https://www.alignmentforum.org/posts/def/epistemics",
     "Some thoughts on priors.", D1, ""),
])
ARXIV = rss("cs.AI updates", [
    ("Emergent Misalignment from Narrow Finetuning in Reasoning Models", "https://arxiv.org/abs/2612.01234",
     "arXiv:2612.01234v1 Announce Type: new Abstract: We show emergent misalignment and alignment faking appear after fine-tuning; CoT monitoring catches some.",
     D1, "<arxiv:announce_type>new</arxiv:announce_type>"),
    ("An Old Paper Revised About Alignment", "https://arxiv.org/abs/2501.00001",
     "arXiv:2501.00001v3 Announce Type: replace Abstract: alignment alignment alignment interpretability.",
     D1, "<arxiv:announce_type>replace</arxiv:announce_type>"),
    ("Graph Neural Networks for Traffic Forecasting", "https://arxiv.org/abs/2612.09999",
     "arXiv:2612.09999v1 Announce Type: new Abstract: We forecast traffic.", D1,
     "<arxiv:announce_type>new</arxiv:announce_type>"),
])
OPENAI_RUN1 = rss("OpenAI News", [
    ("Introducing GPT-6", "https://openai.com/index/introducing-gpt-6/", "Our new frontier model.", D1, ""),
    ("We're hiring researchers", "https://openai.com/careers/x", "Jobs", D1, ""),
])
OPENAI_RUN2 = rss("OpenAI News", [
    ("Introducing GPT-6", "https://openai.com/index/introducing-gpt-6/", "Our new frontier model.", D1, ""),
    ("GPT-6 system card", "https://openai.com/index/gpt-6-system-card/",
     "Preparedness framework evaluations of dangerous capabilities.", D2, ""),
])
HN = rss("HN", [
    ("Reward hacking in frontier reasoning models", "https://alignmentforum.org/posts/abc/reward-hacking",
     '<p>Article URL: <a href="https://alignmentforum.org/posts/abc/reward-hacking">x</a></p><p>Points: 412</p><p># Comments: 120</p>',
     D1, "<comments>https://news.ycombinator.com/item?id=1</comments>"),
])
HF = [
    {"paper": {"id": "2612.01234", "title": "Emergent misalignment from narrow finetuning in reasoning models",
               "summary": "long abstract", "ai_summary": "Fine-tuning causes emergent misalignment.",
               "upvotes": 64, "authors": [{"name": "A. Author"}]}, "publishedAt": "2026-12-09T08:00:00.000Z"},
    {"paper": {"id": "2612.05555", "title": "Low-vote paper", "upvotes": 2}, "publishedAt": "2026-12-09T08:00:00.000Z"},
]


def post(rkey, handle, text, likes, created="2026-12-10T09:00:00Z", link=None, repost=False, reply=False):
    p = {"uri": f"at://did:plc:{handle}/app.bsky.feed.post/{rkey}",
         "author": {"handle": handle, "displayName": handle.split(".")[0].title()},
         "record": {"text": text, "createdAt": created}, "likeCount": likes, "repostCount": 1, "quoteCount": 0}
    if link:
        p["embed"] = {"$type": "app.bsky.embed.external#view", "external": {"uri": link, "title": "Link title"}}
    fv = {"post": p}
    if repost:
        fv["reason"] = {"$type": "app.bsky.feed.defs#reasonRepost"}
    if reply:
        fv["reply"] = {}
    return fv


BSKY_RUN1 = {"feed": [
    post("p1", "alice.bsky.social", "Great new paper on emergent misalignment", 80,
         link="https://arxiv.org/pdf/2612.01234v2"),
    post("p2", "bob.bsky.social", "This AF post on reward hacking is a must-read", 30,
         link="https://www.alignmentforum.org/posts/abc/reward-hacking?utm_medium=social"),
    post("p3", "carol.bsky.social", "New SOTA on SWE-bench Verified with our open-weights coding agent", 50),
    post("p4", "dan.bsky.social", "look at my cat", 900),
    post("p5", "erin.bsky.social", "reposted alignment thing", 99, repost=True),
    post("p6", "frank.bsky.social", "Reply about alignment and interpretability", 99, reply=True),
    post("p7", "gina.bsky.social", "The GPT-6 system card has big dangerous capabilities evals results", 40,
         link="https://openai.com/index/gpt-6-system-card/?utm_source=bsky"),
]}


class FakeResp:
    def __init__(self, status, body=b"", headers=None):
        self.status_code, self.content, self.headers = status, body, headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")


class FakeHttp(build.Http):
    def __init__(self, meta_path, routes):
        super().__init__(meta_path, retries=0)
        self.routes, self.calls = routes, []

    def _request(self, url, params, headers):
        full = url + ("?" + urlencode(params) if params else "")
        self.calls.append((full, headers))
        for prefix, resp in self.routes.items():
            if full.startswith(prefix):
                r = resp(headers) if callable(resp) else resp
                return r if isinstance(r, FakeResp) else FakeResp(200, r.encode() if isinstance(r, str) else json.dumps(r).encode(),
                                                                   {"ETag": '"v1"'})
        return FakeResp(404)


def cfg_for_tests():
    real = yaml.safe_load((ROOT / "feeds.yaml").read_text())
    real["site"]["base_url"] = "https://example.github.io/radar"
    real["sources"] = [
        {"name": "af", "url": "https://af.test/feed", "topics": ["safety"], "weight": 1.4, "group": "Safety"},
        {"name": "openai", "url": "https://openai.test/rss", "topics": ["frontier"], "weight": 1.3, "group": "Labs"},
        {"name": "arxiv", "url": "https://arxiv.test/rss", "kind": "paper", "topics": ["frontier", "safety"],
         "require_match": True, "min_score": 8, "weight": 0.7, "group": "Papers"},
        {"name": "hf", "type": "hf_daily_papers", "min_upvotes": 15, "topics": ["frontier"], "weight": 1.1},
        {"name": "bsky", "type": "bluesky", "starter_pack": "https://bsky.app/starter-pack/chris.bsky.social/3lbe",
         "kind": "social", "topics": ["safety", "frontier"], "require_match": True, "min_likes": 15, "group": "Social"},
        {"name": "hn", "url": "https://hnrss.org/newest?q=AI", "kind": "discussion", "topics": ["frontier", "safety"],
         "require_match": True, "weight": 0.8},
        {"name": "broken", "url": "https://broken.test/feed", "topics": ["safety"]},
        {"name": "x", "type": "x_rsshub", "handles": ["a"], "topics": ["safety"], "rsshub_base": "${NOPE_UNSET}"},
    ]
    return real


def routes(openai_body, bsky_body, not_modified=False):
    def cond(body):
        return lambda h: FakeResp(304) if (not_modified and h.get("If-None-Match")) else body
    return {
        "https://af.test/feed": cond(AF),
        "https://openai.test/rss": openai_body,
        "https://arxiv.test/rss": cond(ARXIV),
        "https://hnrss.org/": cond(HN),
        build.HF_API: HF,
        f"{build.BSKY_API}/com.atproto.identity.resolveHandle": {"did": "did:plc:chris"},
        f"{build.BSKY_API}/app.bsky.graph.getStarterPack": {"starterPack": {"list": {"uri": "at://did:plc:chris/app.bsky.graph.list/L"}}},
        f"{build.BSKY_API}/app.bsky.feed.getListFeed": bsky_body,
        "https://broken.test/feed": FakeResp(500),
    }


def entries(out, name):
    fp = feedparser.parse((out / name).read_bytes())
    assert not fp.bozo, fp.bozo_exception
    return {e.title: e for e in fp.entries}


@pytest.fixture()
def run_twice(tmp_path):
    cfg = cfg_for_tests()
    state, out = tmp_path / ".state", tmp_path / "public"
    state.mkdir()
    http1 = FakeHttp(state / "http.json", routes(OPENAI_RUN1, BSKY_RUN1))
    s1 = build.run(cfg, http1, state, out, now=NOW1)
    snap1 = {f: entries(out, f) for f in ("safety.xml", "frontier.xml", "all.xml")}
    bsky2 = {"feed": BSKY_RUN1["feed"][:3] + [BSKY_RUN1["feed"][6]]}
    http2 = FakeHttp(state / "http.json", routes(OPENAI_RUN2, bsky2, not_modified=True))
    s2 = build.run(cfg, http2, state, out, now=NOW2)
    return cfg, state, out, s1, s2, snap1, http2


def test_first_run_dedupe_scoring_and_social(run_twice):
    cfg, state, out, s1, s2, snap, _ = run_twice
    safety, frontier, all_ = snap["safety.xml"], snap["frontier.xml"], snap["all.xml"]

    # arXiv paper + HF paper + Bluesky post that links to the PDF -> one item
    papers = [t for t in all_ if "Emergent" in t or "emergent" in t]
    assert len(papers) == 1, papers
    paper = all_[papers[0]]
    assert "Discussed by 1" in paper.content[0].value and "@alice.bsky.social" in paper.content[0].value
    assert papers[0] in safety

    # AF post: utm params stripped; HN and Bluesky mentions folded in
    af = all_["Reward hacking in frontier reasoning models"]
    assert "Discussed by 2" in af.content[0].value
    assert "utm_" not in af.link

    # trusted sources still need one keyword hit: off-topic AF post is dropped
    assert "A note on Bayesian epistemics" not in all_

    # firehose filtering: off-topic and replaced arXiv papers dropped
    assert not any("Traffic" in t or "Revised" in t for t in all_)
    # hiring post excluded, cat post / repost / reply dropped
    assert not any("hiring" in t for t in all_)
    assert not any("cat" in t.lower().split() for t in all_)
    assert not any("reposted" in t or "Reply about" in t for t in all_)

    # standalone Bluesky post with on-topic text is its own frontier item
    assert any(t.startswith("Carol: New SOTA") for t in frontier)
    # GPT-6 system card not published yet -> Gina's post stands alone for now
    assert any(t.startswith("Gina:") for t in all_)
    assert "Introducing GPT-6" in frontier


def test_second_run_conditional_get_and_orphan_adoption(run_twice):
    cfg, state, out, s1, s2, snap, http2 = run_twice
    all_ = entries(out, "all.xml")
    # conditional GET used and 304s handled
    assert any(h.get("If-None-Match") == '"v1"' for _, h in http2.calls)
    health = json.loads((out / "health.json").read_text())
    assert health["af"]["status"] == "not-modified"
    assert health["broken"]["status"] == "error" and health["broken"]["failures"] == 2
    assert health["x"]["status"] == "skipped"
    # system card arrived: Gina's earlier standalone post is folded into it
    card = all_["GPT-6 system card"]
    assert "@gina.bsky.social" in card.content[0].value
    assert not any(t.startswith("Gina:") for t in all_)
    # items from run 1 that were not re-fetched (304) are still in the feed
    assert "Reward hacking in frontier reasoning models" in all_
    assert s2["new"] == 1
    # stable ids across runs
    assert snap["all.xml"]["Introducing GPT-6"].id == all_["Introducing GPT-6"].id


def test_digest_and_side_outputs(run_twice):
    cfg, state, out, *_ = run_twice
    digest = feedparser.parse((out / "digest.xml").read_bytes())
    assert not digest.bozo
    assert [e.title for e in digest.entries] == ["Top 8 for Thu 10 Dec 2026"] or digest.entries[0].title.startswith("Top ")
    assert "Reward hacking" in digest.entries[0].content[0].value
    opml = (out / "sources.opml").read_text()
    assert "https://af.test/feed" in opml and "Labs" in opml
    assert "broken" in (out / "index.html").read_text()


def test_url_keys():
    k = build.url_key
    assert k("https://arxiv.org/pdf/2612.01234v3") == k("https://huggingface.co/papers/2612.01234") == "arxiv:2612.01234"
    assert k("http://www.Example.com/a/?utm_source=x&b=2&a=1#frag") == k("https://example.com/a?a=1&b=2")
    assert k("https://x.substack.com/p/post?r=abc") == k("https://x.substack.com/p/post")


def test_real_config_survives_total_network_failure(tmp_path):
    cfg = yaml.safe_load((ROOT / "feeds.yaml").read_text())
    http = FakeHttp(tmp_path / "http.json", {})
    s = build.run(cfg, http, tmp_path / "st", tmp_path / "out", now=NOW1)
    enabled = [x for x in cfg["sources"] if x.get("enabled", True)]
    assert len(s["errors"]) == len(enabled)
    for f in ("safety.xml", "frontier.xml", "all.xml", "digest.xml", "sources.opml", "index.html"):
        assert (tmp_path / "out" / f).exists()
    assert "bsky.app/profile/gleave.me/rss" in (tmp_path / "out" / "sources.opml").read_text()
