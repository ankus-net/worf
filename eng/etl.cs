// Reads the traces profile.cs writes: for each, the CPU samples of the measured session's process, or of each session
// a trace of profile.cs --as-test holds, by module and by
// function, as microseconds a statement, or a row of a COPY, set against the session's batches' time untraced and
// traced, and for each form, each side's sessions averaged, what the sides over a sequence in worf's database spent
// beyond the side in the database without worf, and the managed sequence's beyond the plain one's, by module and by
// function. A trace whose processor time a statement is more than 5% off its untraced batches' time is marked, as
// the trace then measures work of its own too. worf's symbols come from the publication's PDB, PostgreSQL's from the
// directories given, as a build from source writes them, and Windows' from Microsoft's symbol server. Where a frame of
// PostgreSQL's has no symbol, it is told by the innermost function of worf's that called into it.
// Usage: dotnet run eng/etl.cs -- --traces <directory> --symbols <directories, apart by semicolons> [--top <count>]

#:package Microsoft.Windows.EventTracing.Processing.All
#:property PublishAot=false
#:property BuiltInComInteropSupport=true

using System.Globalization;
using Microsoft.Windows.EventTracing;
using Microsoft.Windows.EventTracing.Cpu;
using Microsoft.Windows.EventTracing.Symbols;

string traces = "artifacts/profile";
string symbols = ".";
int top = 25;
for (int index = 0; index < args.Length; index++)
{
    switch (args[index])
    {
        case "--traces":
            traces = args[++index];
            break;
        case "--symbols":
            symbols = args[++index];
            break;
        case "--top":
            top = int.Parse(args[++index], CultureInfo.InvariantCulture);
            break;
        default:
            Console.Error.WriteLine($"Unknown option: {args[index]}");
            return 1;
    }
}

Dictionary<string, (Dictionary<string, double> Modules, Dictionary<string, double> Functions, double Total)> read = [];
foreach (string etl in Directory.EnumerateFiles(traces, "*.etl").Order(StringComparer.Ordinal))
{
    // A trace's file beside it tells its session's process, the statements or rows it ran and its batches' times, or,
    // for one profile.cs --as-test wrote, a line for each session it traced: its process, its statements and its name.
    string[] lines = [.. (await File.ReadAllLinesAsync(Path.ChangeExtension(etl, ".txt"))).Where(line => line.Trim().Length > 0)];
    List<(string Name, int Pid, double Statements, double Untraced, double Traced)> sessions = [];
    foreach (string[] told in lines.Select(line => line.Split(' ')))
    {
        bool named = lines.Length > 1 || (told.Length == 3 && !double.TryParse(told[2], CultureInfo.InvariantCulture, out _));
        sessions.Add((named ? told[2] : Path.GetFileNameWithoutExtension(etl), int.Parse(told[0], CultureInfo.InvariantCulture),
            double.Parse(told[1], CultureInfo.InvariantCulture),
            !named && told.Length > 2 ? double.Parse(told[2], CultureInfo.InvariantCulture) : double.NaN,
            !named && told.Length > 3 ? double.Parse(told[3], CultureInfo.InvariantCulture) : double.NaN));
    }

    using ITraceProcessor trace = TraceProcessor.Create(etl, new TraceProcessorSettings { AllowLostEvents = true });
    IPendingResult<ICpuSampleDataSource> pendingSamples = trace.UseCpuSamplingData();
    IPendingResult<ISymbolDataSource> pendingSymbols = trace.UseSymbols();
    trace.Process();
    await pendingSymbols.Result.LoadSymbolsAsync(SymCachePath.Automatic, new RawSymbolPath($"{symbols};srv*{Path.Join(Path.GetTempPath(), "symbols")}*https://msdl.microsoft.com/download/symbols"));
    foreach ((string name, int pid, double statements, double untraced, double tracedBatches) in sessions)
    {
        Dictionary<string, double> modules = [];
        Dictionary<string, double> functions = [];
        double total = 0;
        foreach (ICpuSample sample in pendingSamples.Result.Samples)
        {
            if (sample.Process?.Id != pid)
            {
                continue;
            }

            double microseconds = (double)sample.Weight.TotalMicroseconds / statements;
            total += microseconds;
            string module = sample.Image?.FileName ?? "?";
            string function = sample.TopStackFrame.Symbol?.FunctionName ?? "?";

            // A frame with no symbol, as PostgreSQL's where its build wrote none, is told by the innermost function of
            // worf's that called into it, and the kernel's work by the innermost function in the process that entered
            // it, as a system call or a fault does.
            bool kernel = module.EndsWith(".sys", StringComparison.OrdinalIgnoreCase) || module.Equals("ntoskrnl.exe", StringComparison.OrdinalIgnoreCase);
            if ((function == "?" || kernel) && sample.Stack is not null)
            {
                foreach (Microsoft.Windows.EventTracing.Symbols.StackFrame frame in sample.Stack.Frames)
                {
                    string? image = frame.Image?.FileName;
                    if (kernel && image is not null && !image.EndsWith(".sys", StringComparison.OrdinalIgnoreCase) &&
                        !image.Equals("ntoskrnl.exe", StringComparison.OrdinalIgnoreCase))
                    {
                        function = $"{function} under {image}!{frame.Symbol?.FunctionName ?? "?"}";
                        break;
                    }

                    if (!kernel && image is "worf.dll" && frame.Symbol?.FunctionName is { } caller)
                    {
                        function = $"? under {caller}";
                        break;
                    }
                }
            }

            modules[module] = modules.GetValueOrDefault(module) + microseconds;
            functions[$"{module}!{function}"] = functions.GetValueOrDefault($"{module}!{function}") + microseconds;
        }

        read[name] = (modules, functions, total);
        string unit = name.StartsWith("copy", StringComparison.Ordinal) ? "row" : "statement";
        string against = double.IsNaN(untraced) ? "" : string.Create(CultureInfo.InvariantCulture,
            $", against {untraced:F3} us untraced and {tracedBatches:F3} traced a {unit} in its batches, {total / untraced:F3} times untraced{(Math.Abs((total / untraced) - 1) > 0.05 ? ", more than 5% off: the trace measures work of its own" : "")}");
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{name}: {total:F3} us a {unit} on the session's processor{against}"));
        foreach ((string module, double spent) in modules.OrderByDescending(pair => pair.Value).Take(top))
        {
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"  {spent,8:F3} {module}"));
        }
    }
}

// Each side's sessions are averaged, as a side runs in several, the session's number after its name.
Dictionary<string, (Dictionary<string, double> Modules, Dictionary<string, double> Functions, double Total)> sides = [];
foreach (IGrouping<string, string> group in read.Keys.GroupBy(name => char.IsAsciiDigit(name[^1]) ? name[..name.LastIndexOf('-')] : name))
{
    int count = group.Count();
    Dictionary<string, double> Average(Func<(Dictionary<string, double> Modules, Dictionary<string, double> Functions, double Total), Dictionary<string, double>> part)
        => group.SelectMany(name => part(read[name])).GroupBy(pair => pair.Key).ToDictionary(pair => pair.Key, pair => pair.Sum(one => one.Value) / count);
    sides[group.Key] = (Average(one => one.Modules), Average(one => one.Functions), group.Sum(name => read[name].Total) / count);
    Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
        $"{group.Key}: {sides[group.Key].Total:F3} us over {count} sessions, each {string.Join(", ", group.Select(name => read[name].Total.ToString("F3", CultureInfo.InvariantCulture)))}"));
}

foreach (string form in sides.Keys.Select(name => name[..name.LastIndexOf('-')]).Distinct())
{
    foreach ((string side, string against) in new[] { ("managed", "bare"), ("plain", "bare"), ("managed", "plain") })
    {
        if (!sides.TryGetValue($"{form}-{side}", out (Dictionary<string, double> Modules, Dictionary<string, double> Functions, double Total) measured) ||
            !sides.TryGetValue($"{form}-{against}", out (Dictionary<string, double> Modules, Dictionary<string, double> Functions, double Total) other))
        {
            continue;
        }

        Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"{form}, {side} beyond {against}: {measured.Total - other.Total:F3} us a {(form.StartsWith("copy", StringComparison.Ordinal) ? "row" : "statement")}"));
        foreach ((string module, double spent) in measured.Modules.Keys.Union(other.Modules.Keys)
            .Select(key => (key, measured.Modules.GetValueOrDefault(key) - other.Modules.GetValueOrDefault(key)))
            .Where(pair => Math.Abs(pair.Item2) >= 0.05).OrderByDescending(pair => pair.Item2))
        {
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"  {spent,8:F3} {module} (module)"));
        }

        foreach ((string key, double spent) in measured.Functions.Keys.Union(other.Functions.Keys)
            .Select(key => (key, measured.Functions.GetValueOrDefault(key) - other.Functions.GetValueOrDefault(key)))
            .OrderByDescending(pair => pair.Item2).Take(top))
        {
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"  {spent,8:F3} {key}"));
        }
    }
}

return 0;
