namespace UserEventProcessor.Models;

public class UserEventStat
{
    public int UserId { get; set; }
    public string EventType { get; set; } = string.Empty;
    public int Count { get; set; }
}
