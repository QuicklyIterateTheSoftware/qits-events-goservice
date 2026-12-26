-- Nothing inserts an event without keep_days any more: the previous release,
-- which may still run, names both columns too.
--
-- A file, and so a transaction, of its own: the lock below keeps every reader
-- and writer of event out, and must not wait for or be held during the update of
-- V0004. It would also wait for a VACUUM or REINDEX of the previous release's
-- purge, with every reader queued behind it. So this first waits for the purge
-- to end, on its advisory lock (retention.LockKey), which holds up nobody.
select pg_advisory_xact_lock(8172191036873008500);
alter table event alter column keep_days drop default;
