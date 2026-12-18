using System;
using System.Collections.Generic;
using System.IO;
using System.Text;

using Xunit;

namespace CluedIn.Connector.IntegrationTest.Cleanup.Tests.Unit;

public class CleanupVariablesTests
{
    [Fact]
    public void ReadRunSettings_ReturnsTheEnvironmentVariablesOfTheRunConfiguration()
    {
        var settings = CleanupVariables.ReadRunSettings("""
            <?xml version="1.0" encoding="utf-8"?>
            <RunSettings>
                <RunConfiguration>
                    <EnvironmentVariables>
                        <!-- A comment -->
                        <ONELAKE_ITEMNAME>TestLakehouse</ONELAKE_ITEMNAME>
                        <ADL2_ACCOUNTNAME>account</ADL2_ACCOUNTNAME>
                    </EnvironmentVariables>
                </RunConfiguration>
                <DataCollectionRunSettings>
                    <NOT_A_VARIABLE>x</NOT_A_VARIABLE>
                </DataCollectionRunSettings>
            </RunSettings>
            """);

        Assert.Equal(new Dictionary<string, string> { ["ONELAKE_ITEMNAME"] = "TestLakehouse", ["ADL2_ACCOUNTNAME"] = "account" }, settings);
    }

    [Fact]
    public void ReadRunSettings_WithoutEnvironmentVariables_ReturnsNone()
    {
        Assert.Empty(CleanupVariables.ReadRunSettings("<RunSettings><RunConfiguration /></RunSettings>"));
    }

    [Fact]
    public void FindDefaultRunSettings_ReturnsTheOneAtTheRootOfTheRepository()
    {
        using var repository = new TemporaryDirectory();
        Directory.CreateDirectory(Path.Combine(repository.Path, ".git"));
        File.WriteAllText(Path.Combine(repository.Path, "devonly.runsettings"), "<RunSettings />");
        var tool = Directory.CreateDirectory(Path.Combine(repository.Path, "tools", "bin", "Debug")).FullName;

        Assert.Equal(Path.Combine(repository.Path, "devonly.runsettings"), CleanupVariables.FindDefaultRunSettings(tool));
    }

    [Fact]
    public void FindDefaultRunSettings_InAWorktree_StopsAtItsRoot()
    {
        // A worktree has a .git file. The devonly.runsettings above it, of another repository, is not taken.
        using var outside = new TemporaryDirectory();
        File.WriteAllText(Path.Combine(outside.Path, "devonly.runsettings"), "<RunSettings />");
        var worktree = Directory.CreateDirectory(Path.Combine(outside.Path, "worktree")).FullName;
        File.WriteAllText(Path.Combine(worktree, ".git"), "gitdir: elsewhere");

        Assert.Null(CleanupVariables.FindDefaultRunSettings(worktree));
    }

    [Fact]
    public void FindDefaultRunSettings_TriesTheNextDirectoryWhenTheFirstHasNone()
    {
        using var first = new TemporaryDirectory();
        Directory.CreateDirectory(Path.Combine(first.Path, ".git"));
        using var second = new TemporaryDirectory();
        Directory.CreateDirectory(Path.Combine(second.Path, ".git"));
        File.WriteAllText(Path.Combine(second.Path, "devonly.runsettings"), "<RunSettings />");

        Assert.Equal(Path.Combine(second.Path, "devonly.runsettings"), CleanupVariables.FindDefaultRunSettings(first.Path, second.Path));
    }

    [Fact]
    public void GetOptional_PrefersTheRunSettingsToTheEnvironment()
    {
        var variables = Create(new() { ["NAME"] = "from settings" }, new() { ["NAME"] = "from environment" });

        Assert.Equal("from settings", variables.GetOptional("NAME"));
    }

    [Fact]
    public void GetOptional_WhenTheRunSettingsDoNotSetIt_ReadsTheEnvironment()
    {
        var variables = Create(new() { ["NAME"] = " " }, new() { ["NAME"] = "from environment", ["OTHER"] = "other" });

        Assert.Equal("from environment", variables.GetOptional("NAME"));
        Assert.Equal("other", variables.GetOptional("OTHER"));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("  ")]
    [InlineData("$(SNOWFLAKE_ROLE)")]
    public void GetOptional_WhenItIsNotSetOrIsAPipelineVariableThatIsNotDefined_ReturnsNull(string value)
    {
        var variables = Create(new(), new() { ["NAME"] = value });

        Assert.Null(variables.GetOptional("NAME"));
    }

    [Fact]
    public void GetRequired_WhenItIsNotSet_Throws()
    {
        var exception = Assert.Throws<InvalidOperationException>(() => Create(new(), new()).GetRequired("NAME"));

        Assert.Equal("NAME is required.", exception.Message);
    }

    [Fact]
    public void GetRequiredBase64_DecodesTheValue()
    {
        var variables = Create(new() { ["SECRET"] = Convert.ToBase64String(Encoding.UTF8.GetBytes("s3cr3t~")) }, new());

        Assert.Equal("s3cr3t~", variables.GetRequiredBase64("SECRET"));
    }

    [Fact]
    public void GetRequiredBase64_WhenItIsNotBase64_ThrowsWithoutTheValue()
    {
        var exception = Assert.Throws<InvalidOperationException>(() => Create(new() { ["SECRET"] = "not base64!" }, new()).GetRequiredBase64("SECRET"));

        Assert.Equal("SECRET is not base64 encoded.", exception.Message);
    }

    [Theory]
    [InlineData("a/b")]
    [InlineData("a\\b")]
    [InlineData(".")]
    [InlineData("..")]
    public void GetRequiredName_WhenItIsAPath_Throws(string value)
    {
        Assert.Throws<InvalidOperationException>(() => Create(new() { ["NAME"] = value }, new()).GetRequiredName("NAME"));
    }

    [Theory]
    [InlineData("true", true)]
    [InlineData("True", true)]
    [InlineData("FALSE", false)]
    [InlineData(" false ", false)]
    [InlineData("", null)]
    [InlineData("$(CLEANUP_DRY_RUN)", null)]
    public void GetOptionalBoolean_ReadsTrueOrFalse(string value, bool? expected)
    {
        Assert.Equal(expected, Create(new() { ["FLAG"] = value }, new()).GetOptionalBoolean("FLAG"));
    }

    [Theory]
    [InlineData("1")]
    [InlineData("yes")]
    [InlineData("on")]
    public void GetOptionalBoolean_WhenItIsNotTrueOrFalse_Throws(string value)
    {
        var exception = Assert.Throws<ArgumentException>(() => Create(new() { ["FLAG"] = value }, new()).GetOptionalBoolean("FLAG"));

        Assert.Equal($"FLAG is '{value}', it has to be true or false.", exception.Message);
    }

    private static CleanupVariables Create(Dictionary<string, string> settings, Dictionary<string, string> environment)
    {
        return new CleanupVariables(settings, name => environment.TryGetValue(name, out var value) ? value : null);
    }

    private sealed class TemporaryDirectory : IDisposable
    {
        public string Path { get; } = Directory.CreateDirectory(System.IO.Path.Combine(System.IO.Path.GetTempPath(), Guid.NewGuid().ToString("N"))).FullName;

        public void Dispose() => Directory.Delete(Path, recursive: true);
    }
}
