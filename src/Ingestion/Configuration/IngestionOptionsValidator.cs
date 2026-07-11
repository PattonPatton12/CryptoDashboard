using Microsoft.Extensions.Options;

namespace Ingestion.Configuration;

public sealed class IngestionOptionsValidator : IValidateOptions<IngestionOptions>
{
    public ValidateOptionsResult Validate(string? name, IngestionOptions options)
    {
        var failures = new List<string>();

        if (string.IsNullOrWhiteSpace(options.Exchange.WebSocketUrl))
        {
            failures.Add($"{IngestionOptions.SectionName}:Exchange:WebSocketUrl must not be empty.");
        }

        if (options.Exchange.Symbols.Count == 0)
        {
            failures.Add($"{IngestionOptions.SectionName}:Exchange:Symbols must contain at least one symbol.");
        }

        if (options.Channel.Capacity <= 0)
        {
            failures.Add($"{IngestionOptions.SectionName}:Channel:Capacity must be greater than zero.");
        }

        if (options.Aggregation.Intervals.Count == 0)
        {
            failures.Add($"{IngestionOptions.SectionName}:Aggregation:Intervals must contain at least one interval.");
        }

        return failures.Count == 0
            ? ValidateOptionsResult.Success
            : ValidateOptionsResult.Fail(failures);
    }
}
