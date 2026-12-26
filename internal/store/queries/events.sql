-- name: GetEvent :one
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at
from event
where id = $1;

-- name: InsertEvent :one
insert into event (
    id, name, occurred_at, payload, description, parent_id, environment,
    publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at
) values (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13
)
returning id, name, occurred_at, payload, description, parent_id, environment,
          publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at;

-- name: DeleteEvent :execrows
delete from event where id = $1;

-- name: ListChildrenOf :many
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at
from event
where parent_id = $1
order by occurred_at desc, id desc
limit $2;

-- name: DistinctNames :many
select distinct name from event order by name;

-- name: RowsByIDsOccurredDesc :many
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at
from event
where id = any($1::text[])
order by occurred_at desc, id desc;

-- name: RowsByIDsOccurredAsc :many
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at
from event
where id = any($1::text[])
order by occurred_at asc, id asc;

-- name: RowsByIDsCreatedAsc :many
select id, name, occurred_at, payload, description, parent_id, environment,
       publisher, origin_trace_id, on_behalf_of, sender, created_at, updated_at
from event
where id = any($1::text[])
order by created_at asc, id asc;

-- name: PurgeBatchExcept :execrows
-- Retention (qits-5384), the default class: one batch of the oldest events
-- stored before the cutoff whose name is neither kept nor overridden.
delete from event where id in (
    select old.id from event old
    where old.created_at < sqlc.arg(cutoff) and old.name <> all(sqlc.arg(excluded)::text[])
    order by old.created_at
    limit sqlc.arg(batch_size)
);

-- name: PurgeBatchOfName :execrows
-- Retention (qits-5384), an override class: one batch of the oldest events of
-- one name stored before that name's cutoff.
delete from event where id in (
    select old.id from event old
    where old.created_at < sqlc.arg(cutoff) and old.name = sqlc.arg(name)
    order by old.created_at
    limit sqlc.arg(batch_size)
);
