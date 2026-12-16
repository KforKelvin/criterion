"""What every site adapter must provide.

Adding a pipeline means: write an Adapter subclass for the site (or reuse one,
if the site runs on the same platform), and add a PipelineConfig entry in
pipelines.py. Normalizing, validating, saving and loading are shared.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ..records import FetchRequest, RawResponse, SourceRecord

USER_AGENT = "flow-pipeline/0.1 (pipeline capacity scraper)"


class SourceFormatError(Exception):
    """The site answered, but not in the shape the adapter expects.

    This is the "the site changed its layout" signal: the whole unit fails
    loudly instead of loading partial or misread data.
    """


@dataclass(frozen=True)
class PipelineConfig:
    key: str  # stable id used in file paths and logs, e.g. "bbt_alatenn"
    adapter: str  # adapter name in the registry
    tsp: str  # expected TSP DUNS; rows reporting a different TSP are rejected
    tsp_short: str  # 3-character code for flow_raw.tsp_short
    tsp_name: str  # fallback name if the site doesn't report one
    options: dict[str, Any] = field(default_factory=dict)


class Adapter(ABC):
    def __init__(self, config: PipelineConfig, session: requests.Session | None = None):
        self.config = config
        self._session = session

    @property
    def session(self) -> requests.Session:
        """HTTP session, created on first use (file-based adapters never need one)."""
        if self._session is None:
            self._session = make_session()
        return self._session

    @abstractmethod
    def cycles(self) -> list[str]:
        """Canonical cycle names this site publishes, in posting order."""

    @abstractmethod
    def fetch(self, request: FetchRequest) -> RawResponse:
        """Fetch one gas day, cycle and direction. Returns the body untouched."""

    @abstractmethod
    def parse(self, raw: RawResponse) -> list[SourceRecord]:
        """Turn a raw body into records. Raise SourceFormatError on a shape change."""


def make_session(retries: int = 4, backoff: float = 2.0) -> requests.Session:
    """HTTP session that retries transient failures with exponential backoff.

    POST is included in the retried methods because the posting endpoints are
    read-only queries that happen to use POST.
    """
    retry = Retry(
        total=retries,
        backoff_factor=backoff,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "POST"}),
        respect_retry_after_header=True,
    )
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    return session
