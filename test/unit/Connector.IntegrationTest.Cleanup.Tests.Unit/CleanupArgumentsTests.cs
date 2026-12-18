using System;

using Xunit;

namespace CluedIn.Connector.IntegrationTest.Cleanup.Tests.Unit;

public class CleanupArgumentsTests
{
    private static readonly string[] _knownTargets = ["storage", "lakehouse-tables", "snowflake"];

    [Fact]
    public void Parse_WithoutArguments_OnlyListsEveryTarget()
    {
        var arguments = CleanupArguments.Parse([], _knownTargets);

        Assert.Equal(_knownTargets, arguments.Targets);
        Assert.False(arguments.Delete);
        Assert.Null(arguments.SettingsPath);
    }

    [Fact]
    public void Parse_WithTargets_CleansOnlyThoseInTheirOrder()
    {
        var arguments = CleanupArguments.Parse(["--target", "Snowflake", "--target", "storage", "--target", "snowflake"], _knownTargets);

        Assert.Equal(new[] { "storage", "snowflake" }, arguments.Targets);
    }

    [Fact]
    public void Parse_ReadsTheDeleteAndTheSettings()
    {
        var arguments = CleanupArguments.Parse(["--settings", "dev.runsettings", "--delete"], _knownTargets);

        Assert.True(arguments.Delete);
        Assert.Equal("dev.runsettings", arguments.SettingsPath);
    }

    [Theory]
    [InlineData("--target", "unknown")]
    [InlineData("--target")]
    [InlineData("--settings")]
    [InlineData("--unknown")]
    [InlineData("--dry-run")]
    public void Parse_WithAnArgumentThatIsNotValid_Throws(params string[] args)
    {
        Assert.Throws<ArgumentException>(() => CleanupArguments.Parse(args, _knownTargets));
    }
}
