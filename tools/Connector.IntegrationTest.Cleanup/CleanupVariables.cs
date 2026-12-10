using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Xml.Linq;

namespace CluedIn.Connector.IntegrationTest.Cleanup;

/// <summary>
/// The variables of the integration tests: the environment variables the pipeline passes to the tool, or the EnvironmentVariables
/// of a .runsettings file, like the one dotnet test --settings is given. A variable of the file wins over the environment variable
/// of the same name, as it does for dotnet test.
/// </summary>
internal sealed class CleanupVariables
{
    /// <summary>
    /// The .runsettings file of the integration tests at the root of the repository, which is not in git.
    /// </summary>
    internal const string DefaultRunSettingsFileName = "devonly.runsettings";

    private readonly IReadOnlyDictionary<string, string> _settings;
    private readonly Func<string, string> _getEnvironmentVariable;

    public CleanupVariables(IReadOnlyDictionary<string, string> settings, Func<string, string> getEnvironmentVariable)
    {
        _settings = settings;
        _getEnvironmentVariable = getEnvironmentVariable;
    }

    /// <summary>
    /// The EnvironmentVariables of a .runsettings file (RunSettings/RunConfiguration/EnvironmentVariables/NAME).
    /// </summary>
    public static IReadOnlyDictionary<string, string> ReadRunSettings(string xml)
    {
        var variables = XDocument.Parse(xml).Root?.Element("RunConfiguration")?.Element("EnvironmentVariables");

        return (variables?.Elements() ?? [])
            .GroupBy(element => element.Name.LocalName, StringComparer.Ordinal)
            .ToDictionary(group => group.Key, group => group.Last().Value, StringComparer.Ordinal);
    }

    /// <summary>
    /// The devonly.runsettings at the root of the repository that one of the directories is in (the first directory up from it with a
    /// .git), or null when there is none.
    /// </summary>
    public static string FindDefaultRunSettings(params string[] startDirectories)
    {
        foreach (var startDirectory in startDirectories)
        {
            for (var directory = new DirectoryInfo(startDirectory); directory != null; directory = directory.Parent)
            {
                // .git is a directory in a clone, and a file in a worktree
                if (Directory.Exists(Path.Combine(directory.FullName, ".git")) || File.Exists(Path.Combine(directory.FullName, ".git")))
                {
                    var path = Path.Combine(directory.FullName, DefaultRunSettingsFileName);
                    if (File.Exists(path))
                    {
                        return path;
                    }

                    break;
                }
            }
        }

        return null;
    }

    public string GetRequired(string name)
    {
        return GetOptional(name) ?? throw new InvalidOperationException($"{name} is required.");
    }

    public string GetOptional(string name)
    {
        if (_settings.TryGetValue(name, out var setting) && Normalize(setting) is { } value)
        {
            return value;
        }

        return Normalize(_getEnvironmentVariable(name));
    }

    // A variable that is not defined in the pipeline is left as it is written in the step ($(NAME)), which is not a value
    internal static string Normalize(string value)
    {
        if (string.IsNullOrWhiteSpace(value) || (value.StartsWith("$(", StringComparison.Ordinal) && value.EndsWith(')')))
        {
            return null;
        }

        return value.Trim();
    }

    // The client secrets are base64 encoded in the variables of the pipeline, as the integration tests expect them (they decode
    // them before they use them)
    public string GetRequiredBase64(string name)
    {
        try
        {
            return Encoding.UTF8.GetString(Convert.FromBase64String(GetRequired(name)));
        }
        catch (FormatException)
        {
            throw new InvalidOperationException($"{name} is not base64 encoded.");
        }
    }

    /// <summary>
    /// A workspace or item name ends up in a path that is deleted recursively, so it must be a name and not a path.
    /// </summary>
    public string GetRequiredName(string name)
    {
        return CheckIsAName(name, GetRequired(name));
    }

    /// <summary>
    /// The first of the names that is set, checked like <see cref="GetRequiredName"/>.
    /// </summary>
    public string GetRequiredName(string name, string fallbackName)
    {
        if (GetOptional(name) is { } value)
        {
            return CheckIsAName(name, value);
        }

        return GetOptional(fallbackName) is { } fallback
            ? CheckIsAName(fallbackName, fallback)
            : throw new InvalidOperationException($"{name} (or {fallbackName}) is required.");
    }

    private static string CheckIsAName(string name, string value)
    {
        if (value.IndexOfAny(['/', '\\']) >= 0 || value == "." || value == "..")
        {
            throw new InvalidOperationException($"{name} is not a name: '{value}'.");
        }

        return value;
    }
}
