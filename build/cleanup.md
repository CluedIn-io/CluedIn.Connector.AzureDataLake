# Nightly cleanup

The pipeline in `azure-pipelines.yml` has a schedule, at 04:00 UTC every night on develop, that does not build, test or publish the connector.
It cleans up what the integration tests leave behind, with the tool `tools/Connector.IntegrationTest.Cleanup` (`build/cleanup.jobs.yml`
runs it). Each of these is a target of the tool:

| Target | What is deleted | Variables |
| --- | --- | --- |
| `storage` | The containers that start with `xunit-fs-` in the storage account. | `ADL2_ACCOUNTNAME`, `ADL2_ACCOUNTKEY` |
| `lakehouse-tables` | All the tables of the OneLake lakehouse, whatever their name. | `ONELAKE_WORKSPACENAME`, `ONELAKE_ITEMNAME`, `ONELAKE_TENANTID`, `ONELAKE_CLIENTID`, `ONELAKE_CLIENTSECRET` |
| `lakehouse-files` | Everything under `Files` of the same lakehouse. | The same |
| `mirrored-database-tables` | All the tables of the Open Mirroring mirrored database: everything in its landing zone (`Files/LandingZone`), as deleting the folder of a table there is how it is dropped, and Fabric refuses a delete under `Tables`. That includes `_partnerEvents.json`, which the connector writes again with its next export. | `FABRICOPENMIRRORING_WORKSPACENAME` (or `ONELAKE_WORKSPACENAME` when it is not set), `FABRICOPENMIRRORING_MIRROREDDATABASENAME`, `FABRICOPENMIRRORING_TENANTID`, `FABRICOPENMIRRORING_CLIENTID`, `FABRICOPENMIRRORING_CLIENTSECRET` |
| `snowflake` | The pipes, then the tables, named `XUNIT_...` in the Snowflake schema. Nothing else in that schema is touched. | `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_WAREHOUSE`, and optionally `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` and `SNOWFLAKE_ROLE` |

The variables are those of the integration tests, so the client secrets of OneLake and Open Mirroring are base64 encoded. Every target is
cleaned when an earlier one failed, and the tool exits with 1 when one did.

A run queued by hand does the cleanup when its `Run the cleanup of the integration test resources instead of the build` parameter is on,
and only lists what it would delete when `Cleanup only lists what it would delete` is on as well (the job sets `CLEANUP_DRY_RUN`).

## Running it locally

```
dotnet run --project tools/Connector.IntegrationTest.Cleanup -- --dry-run
dotnet run --project tools/Connector.IntegrationTest.Cleanup -- --target snowflake --target storage
dotnet run --project tools/Connector.IntegrationTest.Cleanup -- --settings path/to/other.runsettings --dry-run
```

The tool reads the variables from the `EnvironmentVariables` of a `.runsettings` file, the one the integration tests are run with:
`--settings <path>`, or without it `devonly.runsettings` at the root of the repository when there is one. Environment variables give the
ones the file does not set. `--dry-run` (or `CLEANUP_DRY_RUN=true`) only lists what would be deleted, and `--target <name>` (more than once)
cleans only those targets.
