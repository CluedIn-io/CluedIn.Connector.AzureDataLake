using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

using Azure.Identity;
using Azure.Storage;
using Azure.Storage.Files.DataLake;

using CluedIn.Connector.Snowflake.Connector.Snowpipe;

namespace CluedIn.Connector.IntegrationTest.Cleanup;

/// <summary>
/// Cleans up what the integration tests leave behind, with the variables the integration tests use (see build/cleanup.md):
/// <list type="bullet">
/// <item>storage: the xunit-fs- containers of the storage account ADL2_ACCOUNTNAME (ADL2_ACCOUNTKEY).</item>
/// <item>lakehouse-tables and lakehouse-files: everything under Tables and under Files of the lakehouse ONELAKE_ITEMNAME of the
/// workspace ONELAKE_WORKSPACENAME (ONELAKE_TENANTID, ONELAKE_CLIENTID, ONELAKE_CLIENTSECRET).</item>
/// <item>mirrored-database-tables: the tables of the mirrored database FABRICOPENMIRRORING_MIRROREDDATABASENAME, by deleting everything
/// in its landing zone (Files/LandingZone), of the
/// workspace FABRICOPENMIRRORING_WORKSPACENAME, or ONELAKE_WORKSPACENAME when it is not set (FABRICOPENMIRRORING_TENANTID,
/// FABRICOPENMIRRORING_CLIENTID, FABRICOPENMIRRORING_CLIENTSECRET).</item>
/// <item>snowflake: the XUNIT_ pipes and tables of the Snowflake schema (SNOWFLAKE_...).</item>
/// </list>
/// The variables are the EnvironmentVariables of the .runsettings file given with --settings &lt;path&gt; (devonly.runsettings at the
/// root of the repository without it, when there is one), and the environment variables for those it does not set.
/// --target &lt;name&gt; (more than once) only cleans those, and all of them are cleaned without it. --dry-run (or
/// CLEANUP_DRY_RUN=true) only lists what would be deleted. Every target is cleaned when an earlier one failed, and the exit code is 1
/// when one did.
/// </summary>
internal static class Program
{
    internal const string OneLakeEndpoint = "https://onelake.dfs.fabric.microsoft.com";

    private static readonly IReadOnlyDictionary<string, Func<CleanupVariables, bool, TextWriter, Task<int>>> _targets =
        new Dictionary<string, Func<CleanupVariables, bool, TextWriter, Task<int>>>(StringComparer.OrdinalIgnoreCase)
        {
            ["storage"] = CleanStorageAsync,
            ["lakehouse-tables"] = (variables, dryRun, output) => CleanLakehouseAsync(variables, "Tables", dryRun, output),
            ["lakehouse-files"] = (variables, dryRun, output) => CleanLakehouseAsync(variables, "Files", dryRun, output),
            ["mirrored-database-tables"] = CleanMirroredDatabaseAsync,
            ["snowflake"] = CleanSnowflakeAsync,
        };

    // The order the targets are cleaned in
    private static readonly IReadOnlyList<string> _targetNames = ["storage", "lakehouse-tables", "lakehouse-files", "mirrored-database-tables", "snowflake"];

    public static async Task<int> Main(string[] args)
    {
        CleanupArguments arguments;
        CleanupVariables variables;
        try
        {
            arguments = CleanupArguments.Parse(args, _targetNames);
            var settingsPath = arguments.SettingsPath
                ?? CleanupVariables.FindDefaultRunSettings(Environment.CurrentDirectory, AppContext.BaseDirectory);
            var settings = new Dictionary<string, string>();
            if (settingsPath != null)
            {
                Console.WriteLine($"Reading the variables from {Path.GetFullPath(settingsPath)}, and the environment variables for the others.");
                settings = new Dictionary<string, string>(CleanupVariables.ReadRunSettings(await File.ReadAllTextAsync(settingsPath)));
            }

            variables = new CleanupVariables(settings, Environment.GetEnvironmentVariable);
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or System.Xml.XmlException)
        {
            Console.Error.WriteLine(ex.Message);
            return 2;
        }

        var dryRun = arguments.DryRun || string.Equals(variables.GetOptional("CLEANUP_DRY_RUN"), "true", StringComparison.OrdinalIgnoreCase);

        var failedTargets = new List<string>();
        foreach (var target in arguments.Targets)
        {
            Console.WriteLine($"== {target}{(dryRun ? " (dry run)" : string.Empty)}");
            try
            {
                var failures = await _targets[target](variables, dryRun, Console.Out);
                if (failures > 0)
                {
                    Console.Error.WriteLine($"{target}: {failures} item(s) could not be deleted.");
                    failedTargets.Add(target);
                }
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"{target} failed: {ex}");
                failedTargets.Add(target);
            }
        }

        if (failedTargets.Count > 0)
        {
            Console.Error.WriteLine($"Failed: {string.Join(", ", failedTargets)}.");
            return 1;
        }

        return 0;
    }

    private static Task<int> CleanStorageAsync(CleanupVariables variables, bool dryRun, TextWriter output)
    {
        var accountName = variables.GetRequiredName("ADL2_ACCOUNTNAME");
        var client = new DataLakeServiceClient(
            new Uri($"https://{accountName}.dfs.core.windows.net"),
            new StorageSharedKeyCredential(accountName, variables.GetRequired("ADL2_ACCOUNTKEY")));

        return new StorageContainerCleanup(new DataLakeContainerStore(client), output).RunAsync(dryRun);
    }

    private static Task<int> CleanLakehouseAsync(CleanupVariables variables, string directory, bool dryRun, TextWriter output)
    {
        var workspace = variables.GetRequiredName("ONELAKE_WORKSPACENAME");
        var item = variables.GetRequiredName("ONELAKE_ITEMNAME");
        var store = CreateOneLakeStore(variables, workspace, "ONELAKE_TENANTID", "ONELAKE_CLIENTID", "ONELAKE_CLIENTSECRET");

        return new OneLakeDirectoryCleanup(store, output).RunAsync($"{item}.Lakehouse/{directory}", dryRun);
    }

    private static Task<int> CleanMirroredDatabaseAsync(CleanupVariables variables, bool dryRun, TextWriter output)
    {
        var workspace = variables.GetRequiredName("FABRICOPENMIRRORING_WORKSPACENAME", "ONELAKE_WORKSPACENAME");
        var item = variables.GetRequiredName("FABRICOPENMIRRORING_MIRROREDDATABASENAME");
        var store = CreateOneLakeStore(variables, workspace, "FABRICOPENMIRRORING_TENANTID", "FABRICOPENMIRRORING_CLIENTID", "FABRICOPENMIRRORING_CLIENTSECRET");

        // Fabric owns Tables, and refuses a delete there. A table is dropped by deleting its folder in the landing zone, which is where
        // the connector writes it. _partnerEvents.json at the root of the landing zone goes too: the connector writes it again with
        // its next export.
        return new OneLakeDirectoryCleanup(store, output).RunAsync($"{item}.MountedRelationalDatabase/Files/LandingZone", dryRun);
    }

    private static DataLakeDirectoryStore CreateOneLakeStore(
        CleanupVariables variables,
        string workspace,
        string tenantIdName,
        string clientIdName,
        string clientSecretName)
    {
        var credential = new ClientSecretCredential(
            variables.GetRequired(tenantIdName),
            variables.GetRequired(clientIdName),
            variables.GetRequiredBase64(clientSecretName));
        var client = new DataLakeServiceClient(new Uri(OneLakeEndpoint), credential);

        return new DataLakeDirectoryStore(client.GetFileSystemClient(workspace));
    }

    private static async Task<int> CleanSnowflakeAsync(CleanupVariables variables, bool dryRun, TextWriter output)
    {
        var settings = new SnowflakeConnectionSettings(
            variables.GetRequired("SNOWFLAKE_ACCOUNT"),
            variables.GetRequired("SNOWFLAKE_USER"),
            GetSnowflakePrivateKeyPem(variables),
            variables.GetOptional("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
            variables.GetRequired("SNOWFLAKE_DATABASE"),
            variables.GetRequired("SNOWFLAKE_SCHEMA"),
            variables.GetRequired("SNOWFLAKE_WAREHOUSE"),
            variables.GetOptional("SNOWFLAKE_ROLE"));

        using var client = new SnowflakeApiClient(settings);
        return await new SnowflakeCleanup(client, output).RunAsync(settings.Database, settings.Schema, dryRun);
    }

    // Accepts a PEM, a PEM with literal "\n" escapes, or a base64 encoded PEM, like the integration tests do
    private static string GetSnowflakePrivateKeyPem(CleanupVariables variables)
    {
        var raw = variables.GetRequired("SNOWFLAKE_PRIVATE_KEY");
        if (raw.Contains("BEGIN", StringComparison.OrdinalIgnoreCase))
        {
            return raw.Replace("\\n", "\n");
        }

        return Encoding.UTF8.GetString(Convert.FromBase64String(raw));
    }
}
