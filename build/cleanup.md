# Nightly cleanup

The pipeline in `azure-pipelines.yml` has a schedule, at 04:00 UTC every night on develop, that does not build, test or publish the connector.
It cleans up what the integration tests leave behind, with the tool `tools/Connector.IntegrationTest.Cleanup` (`build/cleanup.jobs.yml`
runs it). Each of these is a target of the tool:

| Target | What is deleted | Variables |
| --- | --- | --- |
| `storage` | The containers that start with `xunit-fs-` in the storage account. | `ADL2_ACCOUNTNAME`, `ADL2_ACCOUNTKEY` |
| `lakehouse-tables` | All the tables of the OneLake lakehouse, whatever their name (the tests name them with a GUID). | `ONELAKE_WORKSPACENAME`, `ONELAKE_ITEMNAME`, `ONELAKE_TENANTID`, `ONELAKE_CLIENTID`, `ONELAKE_CLIENTSECRET` |
| `lakehouse-files` | Everything under `Files` of the same lakehouse, as not every test writes under `Files/xunit-...`. | The same |
| `mirrored-database-tables` | All the tables of the Open Mirroring mirrored database: everything in its landing zone (`Files/LandingZone`), as deleting the folder of a table there is how it is dropped, and Fabric refuses a delete under `Tables`. That includes `_partnerEvents.json`, which the connector writes again with its next export. | `FABRICOPENMIRRORING_WORKSPACENAME`, `FABRICOPENMIRRORING_MIRROREDDATABASENAME`, `FABRICOPENMIRRORING_TENANTID`, `FABRICOPENMIRRORING_CLIENTID`, `FABRICOPENMIRRORING_CLIENTSECRET` |
| `snowflake` | The pipes, then the tables, named `XUNIT_...` in the Snowflake schema. Nothing else in that schema is touched. Objects still left after 20 listings fail the target. | `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_WAREHOUSE`, and optionally `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` and `SNOWFLAKE_ROLE` |

The variables are those of the integration tests, so the client secrets of OneLake and Open Mirroring are base64 encoded. Every target is
cleaned when an earlier one failed, and the tool exits with 1 when one did. A lakehouse or mirrored database (or workspace) that is not
found fails its target, so a wrong variable does not go unnoticed.

The cleanup runs in the same pipeline as the builds, whose runs take the lock of the `AzureDataLakeConnector_BuildLock` variable group
one at a time (`lockBehavior: sequential`), so it never runs during the integration tests of a build. It does not wait for integration
tests that are run locally against the same resources.

A run queued by hand does the cleanup when its `Run the cleanup of the integration test resources instead of the build` parameter is on,
and only lists what it would delete when `Cleanup only lists what it would delete` is on as well (the job runs the tool with `--delete`,
and sets `CLEANUP_DRY_RUN`).

## Running it locally

```
dotnet run --project tools/Connector.IntegrationTest.Cleanup
dotnet run --project tools/Connector.IntegrationTest.Cleanup -- --target snowflake --target storage --delete
dotnet run --project tools/Connector.IntegrationTest.Cleanup -- --settings path/to/other.runsettings
```

The tool reads the variables from the `EnvironmentVariables` of a `.runsettings` file, the one the integration tests are run with:
`--settings <path>`, or without it `devonly.runsettings` at the root of the repository when there is one. Environment variables give the
ones the file does not set. Without `--delete` the tool only lists what would be deleted, and `CLEANUP_DRY_RUN=true` does the same even
with it (`CLEANUP_DRY_RUN` has to be `true` or `false` when it is set). `--target <name>` (more than once) cleans only those targets.
