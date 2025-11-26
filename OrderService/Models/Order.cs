namespace OrderService.Models;

public class Order
{
    public Guid Id { get; set; }
    public string CustomerEmail { get; set; } = null!;
    public decimal Amount { get; set; }
    public DateTime CreatedAt { get; set; }
    public string Status { get; set; } = "Created";  // Created, Paid, Shipped, Failed
    public DateTime? PaidAt { get; set; }
    public DateTime? ShippedAt { get; set; }
    public string? PaymentError { get; set; }
}