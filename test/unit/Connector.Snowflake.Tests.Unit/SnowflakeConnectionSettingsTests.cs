using System;
using System.Text;

using CluedIn.Connector.Snowflake.Connector.Snowpipe;

using Xunit;

namespace CluedIn.Connector.Snowflake.Tests.Unit;

public class SnowflakeConnectionSettingsTests
{
    private const string Pem = "-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----";

    [Theory]
    [InlineData(Pem)]
    [InlineData("-----BEGIN PRIVATE KEY-----\\nMIIB\\n-----END PRIVATE KEY-----")]
    public void DecodePrivateKeyPem_WithAPem_ReturnsItWithRealNewlines(string value)
    {
        Assert.Equal(Pem, SnowflakeConnectionSettings.DecodePrivateKeyPem(value));
    }

    [Fact]
    public void DecodePrivateKeyPem_WithABase64EncodedPem_DecodesIt()
    {
        Assert.Equal(Pem, SnowflakeConnectionSettings.DecodePrivateKeyPem(Convert.ToBase64String(Encoding.UTF8.GetBytes(Pem))));
    }
}
