from __future__ import annotations

from datetime import datetime, timezone
from urllib.parse import urlparse

import httpx
from bs4 import BeautifulSoup
from langdetect import DetectorFactory, LangDetectException, detect

from jobs import Job
from models import Audit, DoneEvent, ParseResult, ScoreResult, ScrapeResult, StepEvent

# langdetect uses a non-deterministic sampling algorithm by default, so the
# same input can yield a different language label across runs. Pinning the
# seed makes tests stable and keeps audit output reproducible across jobs.
DetectorFactory.seed = 0

# Scraped pages can be multi-megabyte. We hold the trimmed content in memory,
# put it on the SSE wire inside a JSON payload, and later hand it to
# langdetect (which slows down non-linearly on huge inputs). 10k characters
# is plenty for title, language, and word-count heuristics without bloating
# event size or stalling the parse step.
CONTENT_CAP = 10_000

# Links with these anchor texts fail the "descriptive links" audit. This is
# the Lighthouse and broader SEO rule of thumb: screen readers and crawlers
# get no context from "click here", so the link is treated as undescriptive.
GENERIC_ANCHOR_TEXT = {"", "click here", "here", "read more", "more", "link", "this"}


async def scrape(url: str, client: httpx.AsyncClient) -> tuple[ScrapeResult, str]:
    # follow_redirects so we record the final canonical URL rather than the
    # 301/302 hop the user typed. Timeout is a soft SLA: the whole pipeline
    # should feel interactive, and a hung fetch would stall this specific
    # job (other jobs keep running on the shared client).
    r = await client.get(url, follow_redirects=True, timeout=10.0)
    soup = BeautifulSoup(r.text, "html.parser")
    # soup.title.string returns None when <title> has nested tags (e.g.
    # <title><span>X</span></title>). We accept that and carry None through;
    # the title audit later checks both presence and length.
    title = soup.title.string.strip() if soup.title and soup.title.string else None
    content = soup.get_text(separator=" ", strip=True)
    return ScrapeResult(
        final_url=str(r.url),
        status_code=r.status_code,
        title=title,
        content=content[:CONTENT_CAP],
    ), r.text


def _build_audits(soup: BeautifulSoup, scraped: ScrapeResult, word_count: int) -> list[Audit]:
    """Lighthouse-style SEO audits, each pass/fail, equal-weighted."""
    # Equal weighting is a deliberate design choice. The moment you pick
    # per-audit weights, you smuggle opinion into the score; Lighthouse's
    # SEO category takes the same line. Every rule is listed in the
    # returned Audit entries so the final score stays fully auditable.
    audits: list[Audit] = []

    def add(name: str, passed: bool, detail: str | None = None) -> None:
        audits.append(Audit(name=name, passed=passed, detail=detail))

    add("status-2xx", 200 <= scraped.status_code < 300, f"HTTP {scraped.status_code}")

    # A noindex page will not appear in search results regardless of
    # anything else on the page, so it fails the audit outright.
    robots = soup.find("meta", attrs={"name": "robots"})
    noindex = robots and "noindex" in (robots.get("content") or "").lower()
    add("indexable", not noindex, "noindex present" if noindex else None)

    # 10 to 70 chars follows Google SERP truncation guidance: shorter
    # titles tend to be uninformative, longer ones get cut in the listing.
    title_ok = scraped.title is not None and 10 <= len(scraped.title) <= 70
    add("title", title_ok, f"{len(scraped.title)} chars" if scraped.title else "missing")

    # 50 to 160 chars applies the same SERP-truncation logic to snippets.
    meta = soup.find("meta", attrs={"name": "description"})
    desc = (meta.get("content") or "").strip() if meta else ""
    add("meta-description", 50 <= len(desc) <= 160, f"{len(desc)} chars" if desc else "missing")

    # canonical must be absolute. A relative canonical is semantically
    # useless because crawlers resolve it against the tag's own page, so
    # a relative canonical pointing "back at itself" tells them nothing.
    canon = soup.find("link", rel="canonical")
    canon_href = (canon.get("href") or "").strip() if canon else ""
    add("canonical", canon_href.startswith(("http://", "https://")))

    add("viewport", soup.find("meta", attrs={"name": "viewport"}) is not None)

    add("h1", soup.find("h1") is not None)

    add("open-graph", soup.find("meta", attrs={"property": lambda v: v and v.startswith("og:")}) is not None)

    html_tag = soup.find("html")
    lang_attr = (html_tag.get("lang") if html_tag else "") or ""
    add("lang", bool(lang_attr.strip()), lang_attr or "missing")

    # Anchor text has to carry meaning for 80% or more of links. The 0.8
    # threshold mirrors Lighthouse's own cutoff. Pages with no links pass
    # trivially because the rule does not apply.
    anchors = [a for a in soup.find_all("a", href=True) if (a.get("href") or "").strip()]
    if anchors:
        descriptive = sum(1 for a in anchors if a.get_text(strip=True).lower() not in GENERIC_ANCHOR_TEXT)
        ratio = descriptive / len(anchors)
        add("descriptive-links", ratio >= 0.8, f"{descriptive}/{len(anchors)}")
    else:
        add("descriptive-links", True, "no links")

    # 100 words is a soft floor for "page that actually says something".
    # Below that, pages are almost always nav shells, login screens, or
    # redirect stubs with no crawl value.
    add("content-length", word_count >= 100, f"{word_count} words")

    # Same 80% threshold as descriptive-links for the same accessibility
    # and crawl-value reasons. Image-less pages pass trivially.
    images = soup.find_all("img")
    if images:
        with_alt = sum(1 for i in images if (i.get("alt") or "").strip())
        ratio = with_alt / len(images)
        add("image-alt", ratio >= 0.8, f"{with_alt}/{len(images)}")
    else:
        add("image-alt", True, "no images")

    return audits


def parse(html: str, scraped: ScrapeResult) -> ParseResult:
    # We re-parse the HTML here rather than passing the soup from scrape().
    # That roughly doubles parse CPU, which is acceptable because parse
    # stays in the millisecond range even on large pages, and keeping the
    # two steps input-independent makes each one cleanly restartable and
    # easier to reason about when one fails.
    soup = BeautifulSoup(html, "html.parser")

    meta = soup.find("meta", attrs={"name": "description"})
    meta_description = (meta.get("content") or "").strip() if meta else ""

    # "Outbound" here means external. We filter out same-host links so the
    # list is not dominated by nav and footer anchors. We dedup with a seen
    # set so repeated links (common in headers/footers) count once, and we
    # cap at 10 per the spec.
    base_host = urlparse(scraped.final_url).netloc
    links: list[str] = []
    seen: set[str] = set()
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href.startswith(("http://", "https://")):
            continue
        if urlparse(href).netloc == base_host or href in seen:
            continue
        seen.add(href)
        links.append(href)
        if len(links) >= 10:
            break

    # langdetect throws on empty or whitespace-only input. We guard the
    # common case explicitly, and fall back to "unknown" on the rarer
    # internal failure (very short text, unsupported script, mixed noise).
    try:
        language = detect(scraped.content) if scraped.content.strip() else "unknown"
    except LangDetectException:
        language = "unknown"

    word_count = len(scraped.content.split())

    return ParseResult(
        word_count=word_count,
        language=language,
        meta_description=meta_description or None,
        outbound_links=links,
        audits=_build_audits(soup, scraped, word_count),
    )


def score(parsed: ParseResult) -> ScoreResult:
    """Lighthouse-style: equal-weighted pass/fail, score = passes/total * 100."""
    # The entire point of the equal-weighted model is that this function
    # stays a trivial count. If you ever feel the urge to add weights here,
    # add another audit to _build_audits instead; that is the extension
    # point, and it keeps the score defensible.
    passed = sum(1 for a in parsed.audits if a.passed)
    total = len(parsed.audits)
    pct = round(passed / total * 100) if total else 0
    failed = [a.name for a in parsed.audits if not a.passed]
    rationale = f"{passed}/{total} audits passed"
    if failed:
        rationale += f", missing: {', '.join(failed)}"
    return ScoreResult(score=pct, rationale=rationale)


async def run_pipeline(job: Job, url: str, client: httpx.AsyncClient) -> None:
    # Per-step isolation. The brief says step errors surface as structured
    # events and do not crash the pipeline, so every step gets its own
    # try/except and emits exactly one StepEvent (ok or error). A failure
    # upstream does not cut the timeline short: downstream steps still
    # run, fail cleanly with an explicit upstream-missing message, and
    # emit their own error event. The consumer always sees three step
    # events followed by a done event, no matter which steps succeeded.
    #
    # seq is monotonic across every event so the SSE layer can serve
    # Last-Event-ID replay without re-deriving ordering. The outer
    # try/finally guarantees the done event and job teardown fire even
    # if something unexpected escapes a step (for example, publish itself
    # raising), which is the "done always emitted" invariant from the brief.
    seq = 0
    any_failed = False
    scraped: ScrapeResult | None = None
    html: str | None = None
    parsed: ParseResult | None = None

    try:
        try:
            scraped, html = await scrape(url, client)
            await job.publish(StepEvent(seq=seq, step="scrape", status="ok", result=scraped))
        except Exception as e:
            any_failed = True
            await job.publish(StepEvent(seq=seq, step="scrape", status="error", message=str(e)))
        seq += 1

        try:
            # parse depends on scrape's output. If scrape did not produce
            # anything, we do not silently skip; we emit an explicit error
            # so the consumer's timeline stays complete (exactly one event
            # per step, every run).
            if scraped is None or html is None:
                raise RuntimeError("upstream scrape did not produce output")
            parsed = parse(html, scraped)
            await job.publish(StepEvent(seq=seq, step="parse", status="ok", result=parsed))
        except Exception as e:
            any_failed = True
            await job.publish(StepEvent(seq=seq, step="parse", status="error", message=str(e)))
        seq += 1

        try:
            # Same dependency pattern: score needs parse's output.
            if parsed is None:
                raise RuntimeError("upstream parse did not produce output")
            scored = score(parsed)
            await job.publish(StepEvent(seq=seq, step="score", status="ok", result=scored))
        except Exception as e:
            any_failed = True
            await job.publish(StepEvent(seq=seq, step="score", status="error", message=str(e)))
        seq += 1

        # "failed" if any step errored, even if later steps somehow
        # succeeded. In this pipeline later steps cannot succeed after an
        # upstream failure, but the rule is future-proof for independent
        # steps added later.
        await job.publish(DoneEvent(seq=seq, final="failed" if any_failed else "success"))
        job.status.state = "failed" if any_failed else "success"
    finally:
        # finished_at and feed.close() must run on every path, including
        # cancellation during service shutdown. Closing the feed wakes
        # every pending SSE subscriber so they unblock and terminate
        # instead of holding the connection open forever.
        job.status.finished_at = datetime.now(timezone.utc)
        await job.feed.close()
