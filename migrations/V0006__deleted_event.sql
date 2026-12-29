-- Keep the log position of manually deleted events (qits-5875) so durable
-- stored-order readers whose cursor was deleted resume cleanly at its exact
-- position instead of getting 400. Cleaned up by retention past MinKeepDays.

create table deleted_event (
    id varchar(255) not null,
    created_at timestamp(6) with time zone not null,
    deleted_at timestamp(6) with time zone not null,
    primary key (id)
);

create index idx_deleted_event_deleted_at on deleted_event (deleted_at);
