using System.Text;
using System.Text.Json;
using Contracts;
using OrderService.Data;
using OrderService.Models;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace OrderService.Background;

public class OrderEventsService : BackgroundService
{
    private readonly ILogger<OrderEventsService> _logger;
    private readonly IServiceProvider _services;
    private readonly IConnection _connection;
    private readonly IModel _channel;

    public OrderEventsService(
        ILogger<OrderEventsService> logger,
        IServiceProvider services,
        IConfiguration config)
    {
        _logger = logger;
        _services = services;

        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMQ:Host"] ?? "localhost"
        };

        _connection = factory.CreateConnection("order-status-listener");
        _channel = _connection.CreateModel();

        //Обменники
        _channel.ExchangeDeclare("billing-exchange", ExchangeType.Fanout, durable: true);
        _channel.ExchangeDeclare("shipping-exchange", ExchangeType.Fanout, durable: true);

        //Очередь для событий от биллинга
        var billingQueue = _channel.QueueDeclare(
            queue: "order-billing-events",
            durable: true,
            exclusive: false,
            autoDelete: false
        ).QueueName;
        _channel.QueueBind(billingQueue, "billing-exchange", routingKey: "");

        //Очередь для событий от доставки
        var shippingQueue = _channel.QueueDeclare(
            queue: "order-shipping-events",
            durable: true,
            exclusive: false,
            autoDelete: false
        ).QueueName;
        _channel.QueueBind(shippingQueue, "shipping-exchange", routingKey: "");
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        StartConsumer("order-billing-events", stoppingToken);
        StartConsumer("order-shipping-events", stoppingToken);

        _logger.LogInformation("OrderEventsService started");
        return Task.CompletedTask;
    }

    private void StartConsumer(string queueName, CancellationToken stoppingToken)
    {
        var consumer = new EventingBasicConsumer(_channel);

        consumer.Received += async (_, ea) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                var type = ea.BasicProperties.Type;

                using var scope = _services.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

                if (type == typeof(PaymentCompletedEvent).FullName)
                {
                    var evt = JsonSerializer.Deserialize<PaymentCompletedEvent>(json)!;
                    var order = await db.Orders.FindAsync(new object[] { evt.OrderId }, stoppingToken);
                    if (order is not null)
                    {
                        order.Status = "Paid";
                        order.PaidAt = DateTime.UtcNow;
                        order.PaymentError = null;

                        db.LogEntries.Add(new LogEntry
                        {
                            Timestamp = DateTime.UtcNow,
                            Source = "Billing",
                            Level = "Info",
                            Message = $"Payment completed for order {order.Id}, amount {order.Amount}"
                        });

                        await db.SaveChangesAsync(stoppingToken);
                    }
                }
                else if (type == typeof(PaymentFailedEvent).FullName)
                {
                    var evt = JsonSerializer.Deserialize<PaymentFailedEvent>(json)!;
                    var order = await db.Orders.FindAsync(new object[] { evt.OrderId }, stoppingToken);
                    if (order is not null)
                    {
                        order.Status = "PaymentFailed";
                        order.PaidAt = null;
                        order.PaymentError = evt.Reason;

                        db.LogEntries.Add(new LogEntry
                        {
                            Timestamp = DateTime.UtcNow,
                            Source = "Billing",
                            Level = "Warning",
                            Message = $"Payment failed for order {order.Id}: {evt.Reason}"
                        });

                        await db.SaveChangesAsync(stoppingToken);
                    }
                }
                else if (type == typeof(OrderShippedEvent).FullName)
                {
                    var evt = JsonSerializer.Deserialize<OrderShippedEvent>(json)!;
                    var order = await db.Orders.FindAsync(new object[] { evt.OrderId }, stoppingToken);
                    if (order is not null)
                    {
                        order.Status = "Shipped";
                        order.ShippedAt = DateTime.UtcNow;

                        db.LogEntries.Add(new LogEntry
                        {
                            Timestamp = DateTime.UtcNow,
                            Source = "Shipping",
                            Level = "Info",
                            Message = $"Order {order.Id} shipped via {evt.TrackingNumber}"
                        });

                        await db.SaveChangesAsync(stoppingToken);
                    }
                }

                _channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing incoming event in OrderEventsService");
            }
        };

        _channel.BasicConsume(queueName, autoAck: false, consumer: consumer);
    }

    public override void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
        base.Dispose();
    }
}