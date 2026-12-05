namespace Worf.Tests;

/// <summary>
/// Checks the layout of the repository's C# sources.
/// </summary>
[TestClass]
public sealed class SourceLayoutTests
{
    /// <summary>
    /// No line after an opening brace is blank, and no two blank lines follow each other.
    /// </summary>
    [TestMethod]
    public void SourcesHaveNoStrayBlankLines()
    {
        List<string> findings = [];
        foreach (string file in SourceFiles())
        {
            string[] lines = File.ReadAllLines(file);
            for (int index = 1; index < lines.Length; index++)
            {
                if (lines[index].Trim().Length != 0)
                {
                    continue;
                }

                string previous = lines[index - 1].Trim();
                if (previous == "{")
                {
                    findings.Add($"{Path.GetRelativePath(RepositoryPaths.Root, file)}:{index + 1}: blank line after an opening brace");
                }
                else if (previous.Length == 0)
                {
                    findings.Add($"{Path.GetRelativePath(RepositoryPaths.Root, file)}:{index + 1}: second blank line");
                }
            }
        }

        Assert.IsEmpty(findings, string.Join(Environment.NewLine, findings));
    }

    /// <summary>
    /// No static of worf's keeps an address a shared-memory reader lent it (3600): Ankus lends a PgShared value's
    /// reference only for its reader's callback, under a lease that keeps the segment from being retired, and its
    /// ordinary fields are read-only after initialization. The node's fence count, which every write reads, was such an
    /// address, written with Interlocked outside any lease; it is a PgAtomic now, whose every read and change opens its
    /// own lease. The draw path's counters and pools stay where their readers found them: the draw step and the fmgr
    /// hook run straight from PostgreSQL's interpreter for each row, where they can open no lease and call nothing of
    /// Ankus's, so those two are the only ones.
    /// </summary>
    [TestMethod]
    public void SharedMemoryAddressesStayWithinTheirReaders()
    {
        string[] drawPath = ["s_fastDraws", "s_pools"];
        List<string> findings = [];
        foreach (string file in Directory.EnumerateFiles(Path.Join(RepositoryPaths.Root, "src"), "*.cs", SearchOption.AllDirectories))
        {
            string[] lines = File.ReadAllLines(file);
            for (int index = 0; index < lines.Length; index++)
            {
                string line = lines[index];
                if (line.Contains(".Read(", StringComparison.Ordinal) && line.Contains("Unsafe.AsPointer(", StringComparison.Ordinal) &&
                    !drawPath.Any(name => line.TrimStart().StartsWith($"{name} = ", StringComparison.Ordinal)))
                {
                    findings.Add($"{Path.GetRelativePath(RepositoryPaths.Root, file)}:{index + 1}: {line.Trim()}");
                }
            }
        }

        Assert.IsEmpty(findings, $"addresses taken out of a shared-memory reader: {string.Join(Environment.NewLine, findings)}");
    }

    private static IEnumerable<string> SourceFiles()
    {
        foreach (string directory in new[] { "src", "tests", "eng" })
        {
            foreach (string file in Directory.EnumerateFiles(Path.Join(RepositoryPaths.Root, directory), "*.cs", SearchOption.AllDirectories))
            {
                string relative = Path.GetRelativePath(RepositoryPaths.Root, file);
                string[] parts = relative.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
                if (!parts.Contains("bin") && !parts.Contains("obj"))
                {
                    yield return file;
                }
            }
        }
    }
}
