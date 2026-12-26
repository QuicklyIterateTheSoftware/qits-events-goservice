-- How long an event is kept, as its publisher declared it (qits-5391).
--
-- keep_days: whole days after created_at, null means for good. keep_declared:
-- false when the publisher declared nothing and the days are the fallback.
-- Constant defaults do not rewrite the table. The default of keep_days stays
-- until every publisher declares, as the previous release still inserts without
-- the columns while it overlaps with this one.
alter table event
    add column keep_days integer default 30,
    add column keep_declared boolean not null default false;
