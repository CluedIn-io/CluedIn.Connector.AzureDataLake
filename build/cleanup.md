# Nightly cleanup

The pipeline in `azure-pipelines.yml` has a schedule, at 04:00 UTC every night on develop, that does not build, test or publish the connector.
It deletes the containers that start with `xunit-fs-` from the storage account of the integration tests (`ADL2_ACCOUNTNAME` and `ADL2_ACCOUNTKEY`),
which the integration tests leave behind (`build/cleanup-storage.jobs.yml`, `build/cleanup-storage.ps1`; `-DryRun` only lists them).
