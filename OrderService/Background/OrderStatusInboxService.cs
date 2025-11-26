using System.Text;
using System.Text.Json;
using Contracts;
using Microsoft.EntityFrameworkCore;
using OrderService.Data;
using OrderService.Models;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace OrderService.Background;

public class OrderStatusInboxService : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<OrderStatusInboxService> _logger;
    private readonly IConnection _connection;
    private readonly IModel _channel;

    public OrderStatusInboxService(
        IServiceScopeFactory scopeFactory,
        ILogger<OrderStatusInboxService> logger,
        IConfiguration config)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;

        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMQ:Host"] ?? "localhost"
        };

        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        //Слушаем два обменника: billing-exchange и shipping-exchange
        _channel.ExchangeDeclare("billing-exchange", ExchangeType.Fanout, durable: true);
        _channel.ExchangeDeclare("shipping-exchange", ExchangeType.Fanout, durable: true);

        //Одна очередь для статусов
        _channel.QueueDeclare("orders-status-inbox", durable: true, exclusive: false, autoDelete: false);
        _channel.QueueBind("orders-status-inbox", "billing-exchange", "");
        _channel.QueueBind("orders-status-inbox", "shipping-exchange", "");
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumer = new EventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                var type = ea.BasicProperties.Type;

                using var scope = _scopeFactory.CreateScope();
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
                else if (type == typeof(OrderShippedEvent).FullName)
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

                _channel.BasicAck(ea.DeliveryTag, false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing status inbox message");
                _channel.BasicNack(ea.DeliveryTag, false, true);
            }
        };

        _channel.BasicConsume("orders-status-inbox", autoAck: false, consumer: consumer);
        return Task.CompletedTask;
    }

    public override void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
        base.Dispose();
    }
}
