-- Part 2 runs against its own database, criterion_part2, so the 2022 sample
-- never mixes with the 2026 scrape in the main database.
--
-- `make part2-db` first applies sql/schema/001_flow_raw.sql here (the same
-- flow_raw DDL, one source of truth), then this file.
--
-- The one difference from the main database: no unique natural-key index.
-- The sample is meant to contain bad rows, including duplicates, and Part 2's
-- checks have to find them. With the index, those rows would fail to load and
-- the duplicate checks would have nothing to find.
DROP INDEX IF EXISTS pipeline.ux_flow_raw_natural_key;

-- The scraper's run log isn't used here.
DROP TABLE IF EXISTS pipeline.run_log;
