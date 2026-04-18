from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, HttpUrl


class EnrichRequest(BaseModel):
    url: HttpUrl


class EnrichResponse(BaseModel):
    job_id: str


class ScrapeResult(BaseModel):
    final_url: str
    status_code: int
    title: str | None
    content: str


class Audit(BaseModel):
    name: str
    passed: bool
    detail: str | None = None


class ParseResult(BaseModel):
    word_count: int
    language: str
    meta_description: str | None
    outbound_links: list[str] = Field(max_length=10)
    audits: list[Audit]


class ScoreResult(BaseModel):
    score: int = Field(ge=0, le=100)
    rationale: str


class StepEvent(BaseModel):
    kind: Literal["step"] = "step"
    seq: int
    step: Literal["scrape", "parse", "score"]
    status: Literal["ok", "error"]
    result: ScrapeResult | ParseResult | ScoreResult | None = None
    message: str | None = None


class DoneEvent(BaseModel):
    kind: Literal["done"] = "done"
    seq: int
    final: Literal["success", "failed"]


Event = Annotated[StepEvent | DoneEvent, Field(discriminator="kind")]


class JobStatus(BaseModel):
    job_id: str
    url: str
    state: Literal["running", "success", "failed"]
    started_at: datetime
    finished_at: datetime | None = None
    events: list[Event] = Field(default_factory=list)
