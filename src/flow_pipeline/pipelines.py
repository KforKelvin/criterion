"""The pipelines this scraper runs. Adding one is a config entry here.

BBT (AlaTenn): the exercise labels this source "Blue Lake Gas Storage", but
the linked page (Quorum tspno=3) is BBT (AlaTenn), LLC, TSP 006900773. Blue
Lake is not on that Quorum portal. Criterion confirmed by email to use the
AlaTenn data, so rows carry the identity the site reports.

Tallgrass (TIGT): the site blocks automated access, so its adapter reads
downloads saved from the Point Capacity page (see adapters/tallgrass.py).
"""

from __future__ import annotations

from pathlib import Path

from .adapters import ADAPTERS, Adapter, PipelineConfig

PROJECT_DIR = Path(__file__).resolve().parents[2]

PIPELINES: dict[str, PipelineConfig] = {
    "bbt_alatenn": PipelineConfig(
        key="bbt_alatenn",
        adapter="quorum",
        tsp="006900773",
        tsp_short="ATN",
        tsp_name="BBT (AlaTenn), LLC",
        options={
            "base_url": "https://web-prd.myquorumcloud.com/BBTPA1IPWS",
            "tspno": 3,
        },
    ),
    "tallgrass_tigt": PipelineConfig(
        key="tallgrass_tigt",
        adapter="tallgrass_file",
        tsp="828257431",
        tsp_short="TIG",
        tsp_name="Tallgrass Interstate Gas Transmission, LLC",
        options={"source_dir": str(PROJECT_DIR / "tallgrass_samples" / "raw")},
    ),
}


def build_adapter(key: str) -> Adapter:
    config = PIPELINES[key]
    return ADAPTERS[config.adapter](config)
