using System;
using System.Collections.Generic;
using System.Linq;

namespace CluedIn.Connector.IntegrationTest.Cleanup;

internal sealed record CleanupArguments(IReadOnlyList<string> Targets, bool Delete, string SettingsPath)
{
    /// <param name="args">
    /// --delete to delete (what would be deleted is only listed without it), --target &lt;name&gt; for each target to clean (all of
    /// them without one), and --settings &lt;path&gt; for a .runsettings file to read the variables from.
    /// </param>
    /// <param name="knownTargets">The targets, in the order they are cleaned.</param>
    public static CleanupArguments Parse(IReadOnlyList<string> args, IReadOnlyList<string> knownTargets)
    {
        var delete = false;
        string settingsPath = null;
        var targets = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        for (var i = 0; i < args.Count; i++)
        {
            switch (args[i])
            {
                case "--delete":
                    delete = true;
                    break;
                case "--target":
                    var target = GetValue(args, ref i);
                    if (!knownTargets.Contains(target, StringComparer.OrdinalIgnoreCase))
                    {
                        throw new ArgumentException($"Unknown target '{target}'. The targets are {string.Join(", ", knownTargets)}.");
                    }

                    targets.Add(target);
                    break;
                case "--settings":
                    settingsPath = GetValue(args, ref i);
                    break;
                default:
                    throw new ArgumentException($"Unknown argument '{args[i]}'. The arguments are --target <name>, --settings <path> and --delete.");
            }
        }

        var selected = targets.Count == 0
            ? knownTargets.ToList()
            : knownTargets.Where(targets.Contains).ToList();

        return new CleanupArguments(selected, delete, settingsPath);
    }

    private static string GetValue(IReadOnlyList<string> args, ref int i)
    {
        if (i + 1 >= args.Count)
        {
            throw new ArgumentException($"{args[i]} needs a value.");
        }

        return args[++i];
    }
}
