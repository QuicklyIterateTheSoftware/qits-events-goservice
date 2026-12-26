-- Publishers have to declare how long an event is kept from this release on
-- (qits-5391). The names that were kept for good without a declaration, once
-- more after V0003: a release from before V0002 may have stored some with the
-- column default of 30 days while it overlapped with the one that added it. A
-- declared event has its own time and is left alone.
update event set keep_days = null
where not keep_declared and keep_days is not null and name in (
    'ProjectCreated', 'ProjectChanged', 'ProjectDeleted', 'DeploymentActive', 'SoftwareRelease',
    'RepositoryRenamed', 'TargetDeleted', 'UserDeleted', 'ReleaseRequestStateChanged'
);
