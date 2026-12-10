-- The whole schema of qits-events-goservice, in one initial migration (qits-3707).
--
-- Owns a fresh database (no reuse of Java qits_events Flyway schema, per owner ruling 2026-12-04).
-- Column types, lengths, nullability and indexes match qits-events-service V1-V6 verbatim.

create table event (
    id varchar(255) not null,
    name varchar(512) not null,
    occurred_at timestamp(6) with time zone not null,
    payload text,
    description text,
    parent_id varchar(255),
    environment varchar(64),
    publisher varchar(255),
    origin_trace_id varchar(32),
    on_behalf_of varchar(255),
    sender varchar(255),
    created_at timestamp(6) with time zone not null,
    updated_at timestamp(6) with time zone not null,
    primary key (id)
);

create index idx_event_occurred_at on event (occurred_at);
create index idx_event_parent_id on event (parent_id);
create index idx_event_name_occurred_at on event (name, occurred_at);
create index idx_event_environment on event (environment);
create index idx_event_created_at on event (created_at);
create index idx_event_name_created_at on event (name, created_at);
