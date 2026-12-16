import json

import pytest

from conftest import CONFIG, fixture_bytes, fixture_pages, raw_for, request_for
from flow_pipeline.adapters import SourceFormatError
from flow_pipeline.adapters.quorum import QuorumAdapter, parse_cycle_code_table, parse_postings
from flow_pipeline.records import Direction


# ------------------------------------------------------------------ parsing
def test_parses_receipt_fixture():
    records = parse_postings(fixture_bytes("2026-12-14_timely_receipt.json"))
    assert len(records) == 8
    assert {r.direction for r in records} == {"R"}
    assert {r.cycle for r in records} == {"Timely"}

    # Values checked by hand against the site's grid for gas day 12/14/2026, Timely.
    corinth = next(r for r in records if r.loc == "010137")
    assert corinth.loc_name == "TGP to AlaTenn - Corinth"
    assert corinth.tsp == "006900773"
    assert corinth.design_capacity == 65000.0
    assert corinth.operating_capacity == 65000.0
    assert corinth.scheduled_quantity == 504.0
    assert corinth.operationally_available == 64496.0
    assert corinth.gas_day == "2026-12-14T00:00:00"


def test_parses_delivery_fixture():
    records = parse_postings(fixture_bytes("2026-12-14_timely_delivery.json"))
    assert len(records) == 62
    assert {r.direction for r in records} == {"D"}


def test_cycle_not_posted_yet_is_empty_not_an_error():
    assert parse_postings(fixture_bytes("2026-12-15_intraday_3_receipt_empty.json")) == []


def test_cycle_code_table_maps_site_codes_to_canonical_names():
    codes = parse_cycle_code_table(fixture_bytes("cycle_code_table.json"))
    # Quorum's code for Intraday 3 is 6, not 5.
    assert codes == {"Timely": 1, "Evening": 2, "Intraday 1": 3, "Intraday 2": 4, "Intraday 3": 6}


def test_unknown_site_cycle_is_skipped_with_a_warning(caplog):
    table = json.loads(fixture_bytes("cycle_code_table.json"))
    table.append({"Q_CODE_": "9", "Q_DECODE_": "Hourly 14"})
    codes = parse_cycle_code_table(json.dumps(table).encode())
    assert "Hourly 14" not in codes
    assert "unknown site cycle" in caplog.text


# ----------------------------------------------- site changed its layout
def test_renamed_column_fails_the_whole_response():
    pages = fixture_pages("2026-12-14_timely_receipt.json")
    for row in pages[0]["Data"]:
        row["OperAvailCap"] = row.pop("OprAvailCapQty")
    with pytest.raises(SourceFormatError, match="missing keys"):
        parse_postings(json.dumps(pages).encode())


def test_site_error_envelope_fails():
    pages = fixture_pages("2026-12-14_timely_receipt.json")
    pages[0]["Errors"] = {"GasDay": ["invalid"]}
    with pytest.raises(SourceFormatError, match="errors"):
        parse_postings(json.dumps(pages).encode())


def test_row_count_must_match_reported_total():
    pages = fixture_pages("2026-12-14_timely_receipt.json")
    pages[0]["Data"] = pages[0]["Data"][:5]
    with pytest.raises(SourceFormatError, match="Total=8"):
        parse_postings(json.dumps(pages).encode())


def test_html_instead_of_json_fails():
    with pytest.raises(SourceFormatError, match="not JSON"):
        parse_postings(b"<html><body>Please enable JavaScript</body></html>")


# -------------------------------------------------------------- fetching
class FakeResponse:
    def __init__(self, body: bytes, content_type="application/json; charset=utf-8"):
        self.content = body
        self.text = body.decode()
        self.headers = {"Content-Type": content_type}

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        pass


class FakeSession:
    """Records requests and serves canned responses."""

    def __init__(self, pages: list[dict]):
        self.pages = pages
        self.posts: list[dict] = []

    def get(self, url, params=None, timeout=None):
        return FakeResponse(fixture_bytes("cycle_code_table.json"))

    def post(self, url, params=None, data=None, headers=None, timeout=None):
        self.posts.append(data)
        return FakeResponse(json.dumps(self.pages[int(data["page"]) - 1]).encode())


def test_fetch_sends_site_cycle_code_and_direction_filter():
    session = FakeSession(fixture_pages("2026-12-15_intraday_3_receipt_empty.json"))
    adapter = QuorumAdapter(CONFIG, session=session)
    adapter.fetch(request_for(Direction.DELIVERY, cycle="Intraday 3"))
    sent = session.posts[0]
    assert sent["CycleId"] == "6"
    assert sent["GasDay"] == "12/14/2026"
    assert sent["filter"] == "FlowIndCode~eq~'D'"


def test_fetch_follows_pages_and_raw_keeps_every_page():
    full = fixture_pages("2026-12-14_timely_delivery.json")[0]
    page1 = {**full, "Data": full["Data"][:40]}
    page2 = {**full, "Data": full["Data"][40:]}
    session = FakeSession([page1, page2])
    adapter = QuorumAdapter(CONFIG, session=session)

    raw = adapter.fetch(request_for(Direction.DELIVERY))
    assert [p["page"] for p in session.posts] == ["1", "2"]
    assert len(adapter.parse(raw)) == 62


def test_cycles_come_back_in_posting_order():
    adapter = QuorumAdapter(CONFIG, session=FakeSession([]))
    assert adapter.cycles() == ["Timely", "Evening", "Intraday 1", "Intraday 2", "Intraday 3"]


def test_non_json_content_type_is_a_format_error():
    class HtmlSession(FakeSession):
        def post(self, *args, **kwargs):
            return FakeResponse(b"<html>blocked</html>", content_type="text/html")

    adapter = QuorumAdapter(CONFIG, session=HtmlSession([]))
    with pytest.raises(SourceFormatError, match="expected JSON"):
        adapter.fetch(request_for(Direction.RECEIPT))
