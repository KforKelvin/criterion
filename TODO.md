# To do

## Part 1 follow-ups

- [ ] **"Changes only" SQL view over `flow_raw`.** Keep a row only when its
  quantities (design, operating, scheduled, available, unsubscribed) differ
  from the previous cycle for the same tsp, location, gas day and direction.
  Use `LAG()` over cycle order, partitioned by `(tsp, loc, eff_gas_day,
  flow_id)`. Always keep the first cycle of each day. Check: 12/12 Tallgrass
  Delivery Intra-Day 1 should return exactly one row, location 44619
  (scheduled 24908 → 25112). Background: README, "A later cycle that repeats
  the same numbers is not a duplicate".
- [ ] Before submitting, do a fresh full `make run` and commit its raw files,
  rejects and flags again (`git add -f data/...`). The sample run was
  deleted for testing on `Dev`.


## Part 2

- [ ] Pending on Chase's .sql attachment


## Part 3
- [ ]