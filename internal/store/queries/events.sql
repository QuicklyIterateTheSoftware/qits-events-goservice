-- name: GetEvent :one
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
       keep_days, keep_declared
from event
where id = $1;

-- name: InsertEvent :one
-- created_at is the event's position in the log (qits-5571): the clock's time, but
-- always above the last one. Run it in a statement of its own after the lock of
-- Repository.Insert: only then does it see the last position.
insert into event (
    id, name, occurred_at, payload, description, parent_id, environment,
    publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
    keep_days, keep_declared
)
select sqlc.arg(id), sqlc.arg(name), sqlc.arg(occurred_at)::timestamptz, sqlc.narg(payload), sqlc.narg(description),
       sqlc.narg(parent_id), sqlc.narg(environment), sqlc.narg(publisher), sqlc.narg(origin_trace_id),
       sqlc.narg(on_behalf_of), sqlc.narg(sender), position.at, position.at,
       sqlc.narg(keep_days)::integer, sqlc.arg(keep_declared)::boolean
from (select greatest(sqlc.arg(now)::timestamptz, (select max(created_at) from event) + interval '1 microsecond') as at) position
returning id, name, occurred_at, payload, description, parent_id, environment,
          publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
          keep_days, keep_declared;

-- name: DeleteEvent :execrows
with gone as (
    delete from event where event.id = sqlc.arg(id)
    returning event.id, event.created_at
)
insert into deleted_event (id, created_at, deleted_at)
select gone.id, gone.created_at, sqlc.arg(now)::timestamptz
from gone
on conflict (id) do update
set created_at = excluded.created_at,
    deleted_at = excluded.deleted_at;

-- name: GetDeletedEventPosition :one
select created_at from deleted_event where id = $1;

-- name: PurgeDeletedEvents :execrows
delete from deleted_event where deleted_at < sqlc.arg(before)::timestamptz;

-- name: ListChildrenOf :many
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
       keep_days, keep_declared
from event
where parent_id = $1
order by occurred_at desc, id desc
limit $2;

-- name: DistinctNames :many
select distinct name from event order by name;

-- name: RowsByIDsOccurredDesc :many
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
       keep_days, keep_declared
from event
where id = any($1::text[])
order by occurred_at desc, id desc;

-- name: RowsByIDsOccurredAsc :many
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
       keep_days, keep_declared
from event
where id = any($1::text[])
order by occurred_at asc, id asc;

-- name: RowsByIDsCreatedAsc :many
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
       keep_days, keep_declared
from event
where id = any($1::text[])
order by created_at asc, id asc;

-- name: PurgeNames :many
-- Retention (qits-5391): every name in the log. A loose scan jumps from name to
-- name in the index; select distinct would read the whole of it.
with recursive names as (
    (select e.name from event e order by e.name limit 1)
    union all
    select (select e.name from event e where e.name > n.name order by e.name limit 1)
    from names n
    where n.name is not null
)
select n.name::text as name from names n where n.name is not null;

-- name: NewestKeepOfName :one
-- Retention (qits-5391): what the newest event of a name says about its keeping.
-- Run it in Ordered. The name is a range of one and part of the order, which
-- only the index on (name, created_at) then has: with name = $1 the planner may
-- walk the one on created_at instead, which is the whole table for a name nobody
-- publishes any more.
select keep_days, keep_declared
from event
where name >= sqlc.arg(name) and name <= sqlc.arg(name)
order by name desc, created_at desc
limit 1;

-- name: PurgeBatchOfName :one
-- Retention (qits-5391): one batch of the oldest events of one name that are
-- past their time. That is an event's own keep_days, or name_days for an
-- undeclared event of a name whose newest event is declared (follow). Days of
-- null make the comparison null, which deletes nothing.
--
-- before is the floor no event is deleted within, so that the scan never reads
-- the recent rows. from_time is where the last batch ended (last_time), so that
-- a batch does not read again the rows its predecessors left. Run it in
-- Ordered, with the name as in NewestKeepOfName. The ids are an array and not a
-- subquery, which the planner may join by reading the table.
with gone as (
    delete from event where id = any(array(
        select old.id from event old
        where old.name >= sqlc.arg(name) and old.name <= sqlc.arg(name)
          and old.created_at >= sqlc.arg(from_time)::timestamptz
          and old.created_at < sqlc.arg(before)::timestamptz
          and old.created_at < sqlc.arg(now)::timestamptz - make_interval(hours => 24 *
              case when sqlc.arg(follow)::boolean and not old.keep_declared
                   then sqlc.narg(name_days)::integer else old.keep_days end)
        order by old.name, old.created_at
        limit sqlc.arg(batch_size)::integer
    ))
    returning created_at
)
select count(*) as deleted, coalesce(max(created_at), sqlc.arg(from_time)::timestamptz)::timestamptz as last_time
from gone;

-- name: PublishedPerMinute :many
-- How many events each publisher stored in the minutes (0 is the last one)
-- before a time (qits-5566).
select publisher::text as publisher,
       floor(extract(epoch from (sqlc.arg(until)::timestamptz - created_at)) / 60)::int as minutes_ago,
       count(*) as events
from event
where created_at > sqlc.arg(since) and created_at <= sqlc.arg(until) and publisher is not null
group by 1, 2;

-- name: OldestOwed :many
-- The position of the first event each reader has yet to read (qits-5571), none
-- for a reader that owes nothing. A reader has one element per name it reads,
-- '*' for every name. Run it in Ordered, with the name as in NewestKeepOfName.
select owed.reader::integer as reader, min(owed.created_at)::timestamptz as created_at
from (
    select r.reader, first.created_at
    from (select unnest(sqlc.arg(readers)::integer[]) as reader, unnest(sqlc.arg(names)::text[]) as name,
                 unnest(sqlc.arg(positions)::timestamptz[]) as position) r
    cross join lateral (
        select e.created_at from event e
        where e.name >= r.name and e.name <= r.name
          and e.created_at > r.position
        order by e.name, e.created_at
        limit 1
    ) first
    where r.name <> '*'
    union all
    select r.reader, first.created_at
    from (select unnest(sqlc.arg(readers)::integer[]) as reader, unnest(sqlc.arg(names)::text[]) as name,
                 unnest(sqlc.arg(positions)::timestamptz[]) as position) r
    cross join lateral (
        select e.created_at from event e
        where e.created_at > r.position
        order by e.created_at
        limit 1
    ) first
    where r.name = '*'
) owed
group by owed.reader;
