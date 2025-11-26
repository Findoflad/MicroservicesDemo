namespace OrderService.Models;

public class LogEntry
{
    public int Id { get; set; }
    public DateTime Timestamp { get; set; }
    public string Source { get; set; } = default!;
    public string Level { get; set; } = "Info";
    public string Message { get; set; } = default!;
}