using System.Text;
using System.Text.Json;
using Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace BillingService;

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

        _channel.ExchangeDeclare("order-exchange", ExchangeType.Fanout, durable: true);
        _channel.ExchangeDeclare("billing-exchange", ExchangeType.Fanout, durable: true);

        var queueName = _channel.QueueDeclare("billing-order-created", durable: true, exclusive: false, autoDelete: false).QueueName;
        _channel.QueueBind(queueName, "order-exchange", "");
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumer = new EventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(ea.Body.ToArray());

                if (ea.BasicProperties.Type == typeof(OrderCreatedEvent).FullName)
                {
                    var evt = JsonSerializer.Deserialize<OrderCreatedEvent>(json)!;
                    _logger.LogInformation("Billing: processing payment for order {OrderId}, amount {Amount}", evt.OrderId, evt.Amount);

                    //Валидация суммы
                    if (evt.Amount <= 0)
                    {
                        await PublishPaymentFailed(evt, "Invalid amount (<= 0)");
                        _logger.LogWarning("Billing: payment failed for order {OrderId}: invalid amount {Amount}", evt.OrderId, evt.Amount);
                        _channel.BasicAck(ea.DeliveryTag, multiple: false);
                        return;
                    }

                    //антифрод
                    if (evt.Amount > 1000m)
                    {
                        await PublishPaymentFailed(evt, "Anti-fraud: amount exceeds limit 1000");
                        _logger.LogWarning("Billing: payment failed for order {OrderId}: anti-fraud (amount {Amount})", evt.OrderId, evt.Amount);
                        _channel.BasicAck(ea.DeliveryTag, multiple: false);
                        return;
                    }

                    //Вероятностный отказ "банка" (10%)
                    await Task.Delay(500, stoppingToken); // имитация запроса в банк

                    var shouldFail = Random.Shared.Next(0, 10) == 0; // 10% отказов
                    if (shouldFail)
                    {
                        await PublishPaymentFailed(evt, "Bank declined the charge");
                        _logger.LogWarning("Billing: payment declined by bank for order {OrderId}", evt.OrderId);
                        _channel.BasicAck(ea.DeliveryTag, multiple: false);
                        return;
                    }

                    //Успешная оплата
                    var paymentEvt = new PaymentCompletedEvent(evt.OrderId, evt.Amount);
                    var payload = JsonSerializer.Serialize(paymentEvt);
                    var props = _channel.CreateBasicProperties();
                    props.Type = typeof(PaymentCompletedEvent).FullName;
                    props.DeliveryMode = 2;

                    _channel.BasicPublish("billing-exchange", "", props, Encoding.UTF8.GetBytes(payload));

                    _logger.LogInformation("Billing: payment completed for order {OrderId}", evt.OrderId);
                }

                _channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Billing: error processing message");
            }
        };

        _channel.BasicConsume("billing-order-created", autoAck: false, consumer: consumer);
        return Task.CompletedTask;
    }

    public override void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
        base.Dispose();
    }
    
    private Task PublishPaymentFailed(OrderCreatedEvent evt, string reason)
    {
        var failEvt = new PaymentFailedEvent(evt.OrderId, evt.Amount, reason);
        var payload = JsonSerializer.Serialize(failEvt);
        var props = _channel.CreateBasicProperties();
        props.Type = typeof(PaymentFailedEvent).FullName;
        props.DeliveryMode = 2;

        _channel.BasicPublish("billing-exchange", "", props, Encoding.UTF8.GetBytes(payload));
        return Task.CompletedTask;
    }

}