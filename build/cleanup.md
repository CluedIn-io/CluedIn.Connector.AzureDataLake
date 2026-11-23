# Nightly cleanup

The pipeline in `azure-pipelines.yml` has a schedule, at 04:00 UTC every night on develop, that does not build, test or publish the connector.
It cleans up what the integration tests leave behind (`build/cleanup.jobs.yml`; every script has a `-DryRun` switch that only lists what it
would delete):
- The containers that start with `xunit-fs-` in the storage account (`ADL2_ACCOUNTNAME`, `ADL2_ACCOUNTKEY`), `build/cleanup-storage.ps1`.
- All the tables (`-Target LakehouseTables`) and all the files (`-Target LakehouseFiles`) of the OneLake lakehouse `ONELAKE_ITEMNAME` of the
  workspace `ONELAKE_WORKSPACENAME`, with the service principal `ONELAKE_TENANTID`, `ONELAKE_CLIENTID` and `ONELAKE_CLIENTSECRET`,
  `build/cleanup-onelake.ps1`.
- All the files under `Tables` of the Open Mirroring mirrored database `FABRICOPENMIRRORING_MIRROREDDATABASENAME` of the workspace
  `ONELAKE_WORKSPACENAME`, with the service principal `FABRICOPENMIRRORING_TENANTID`, `FABRICOPENMIRRORING_CLIENTID` and
  `FABRICOPENMIRRORING_CLIENTSECRET`, `build/cleanup-onelake.ps1 -Target MirroredDatabaseTables`.
- The pipes and the tables named `XUNIT_...` in the Snowflake schema (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY`, `SNOWFLAKE_DATABASE`,
  `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_WAREHOUSE`, and optionally `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` and `SNOWFLAKE_ROLE`), `tools/Connector.Snowflake.Cleanup`
  (`--dry-run` only lists them). Nothing else in that schema is touched.

A run queued by hand does the cleanup when its `Run the cleanup of the integration test resources instead of the build` parameter is on, and only lists what it would delete when `Cleanup only lists what it would delete` is on as well (the job sets `CLEANUP_DRY_RUN`, which the scripts and the tool read).
