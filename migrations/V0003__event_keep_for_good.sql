-- The names kept for good until now (config.DefaultRetentionKeep). A file, and so
-- a transaction, of its own: in V0002 it would hold the lock that keeps every
-- reader and writer of event out for as long as it runs.
update event set keep_days = null where name in (
    'ProjectCreated', 'ProjectChanged', 'ProjectDeleted', 'DeploymentActive', 'SoftwareRelease',
    'RepositoryRenamed', 'TargetDeleted', 'UserDeleted', 'ReleaseRequestStateChanged'
);
