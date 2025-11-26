// ShippingService/Worker.cs
using System.Text;
using System.Text.Json;
using Contracts;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace ShippingService;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConnection _connection;
    private readonly IModel _channel;

    public Worker(ILogger<Worker> logger, IConfiguration config)
    {
        _logger = logger;

        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMQ:Host"] ?? "localhost"
        };

        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        _channel.ExchangeDeclare("billing-exchange", ExchangeType.Fanout, durable: true);
        _channel.ExchangeDeclare("shipping-exchange", ExchangeType.Fanout, durable: true);

        var queueName = _channel.QueueDeclare("shipping-payment-completed", durable: true, exclusive: false, autoDelete: false).QueueName;
        _channel.QueueBind(queueName, "billing-exchange", "");
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumer = new EventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(ea.Body.ToArray());

                if (ea.BasicProperties.Type == typeof(PaymentCompletedEvent).FullName)
                {
                    var evt = JsonSerializer.Deserialize<PaymentCompletedEvent>(json)!;
                    _logger.LogInformation("Shipping: preparing shipment for order {OrderId}", evt.OrderId);

                    await Task.Delay(500, stoppingToken); // имитация сборки посылки

                    var shippedEvt = new OrderShippedEvent(evt.OrderId, $"TRK-{evt.OrderId.ToString()[..8]}");
                    var payload = JsonSerializer.Serialize(shippedEvt);

                    var props = _channel.CreateBasicProperties();
                    props.Type = typeof(OrderShippedEvent).FullName;
                    props.DeliveryMode = 2;

                    _channel.BasicPublish("shipping-exchange", "", props, Encoding.UTF8.GetBytes(payload));

                    _logger.LogInformation("Shipping: order {OrderId} shipped", evt.OrderId);
                }

                _channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Shipping: error processing message");
            }
        };

        _channel.BasicConsume("shipping-payment-completed", autoAck: false, consumer: consumer);
        return Task.CompletedTask;
    }

    public override void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
        base.Dispose();
    }
}
