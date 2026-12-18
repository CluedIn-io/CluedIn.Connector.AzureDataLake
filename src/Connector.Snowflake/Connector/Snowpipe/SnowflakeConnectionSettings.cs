using System;
using System.Text;

namespace CluedIn.Connector.Snowflake.Connector.Snowpipe;

internal record SnowflakeConnectionSettings(
    string Account,
    string User,
    string PrivateKeyPem,
    string PrivateKeyPassphrase,
    string Database,
    string Schema,
    string Warehouse,
    string Role)
{
    public static SnowflakeConnectionSettings FromConfiguration(SnowflakeConnectorConfiguration configuration)
    {
        return new SnowflakeConnectionSettings(
            configuration.Account,
            configuration.User,
            configuration.PrivateKey,
            configuration.PrivateKeyPassphrase,
            configuration.Database,
            configuration.Schema,
            configuration.Warehouse,
            configuration.Role);
    }

    /// <summary>
    /// A private key read from a variable: a raw PEM (with real newlines), a PEM with literal "\n" escapes (a common way to pass
    /// multi-line secrets through single-line environment variables and CI variable groups), or a base64-encoded PEM.
    /// </summary>
    public static string DecodePrivateKeyPem(string value)
    {
        if (value.Contains("BEGIN", StringComparison.OrdinalIgnoreCase))
        {
            return value.Replace("\\n", "\n");
        }

        return Encoding.UTF8.GetString(Convert.FromBase64String(value));
    }
}
