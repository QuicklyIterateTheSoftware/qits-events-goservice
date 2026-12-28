-- name: GetEvent :one
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
       keep_days, keep_declared
from event
where id = $1;

-- name: InsertEvent :one
insert into event (
    id, name, occurred_at, payload, description, parent_id, environment,
    publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
    keep_days, keep_declared
) values (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
)
returning id, name, occurred_at, payload, description, parent_id, environment,
          publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at,
          keep_days, keep_declared;

-- name: DeleteEvent :execrows
delete from event where id = $1;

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

-- name: UndeclaredSince :many
-- Who published events without a declared keep since a time (qits-5391).
select name, coalesce(publisher, '')::text as publisher, count(*) as events
from event
where created_at >= sqlc.arg(since) and not keep_declared
group by name, publisher
order by name, publisher;

-- name: PublishedPerMinute :many
-- How many events each publisher stored in the minutes (0 is the last one)
-- before a time (qits-5566).
select publisher::text as publisher,
       floor(extract(epoch from (sqlc.arg(until)::timestamptz - created_at)) / 60)::int as minutes_ago,
       count(*) as events
from event
where created_at > sqlc.arg(since) and created_at <= sqlc.arg(until) and publisher is not null
group by 1, 2;
