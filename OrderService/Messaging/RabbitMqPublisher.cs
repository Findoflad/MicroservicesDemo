using System.Text;
using RabbitMQ.Client;
using IModel = RabbitMQ.Client.IModel;

namespace OrderService.Messaging;

public class RabbitMqPublisher : IDisposable
{
    private readonly IConnection _connection;
    private readonly IModel _channel;

    public RabbitMqPublisher(IConfiguration config)
    {
        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMQ:Host"] ?? "localhost"
        };
        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        _channel.ExchangeDeclare(exchange: "order-exchange", type: ExchangeType.Fanout, durable: true);
    }

    public Task PublishAsync(string eventType, string jsonPayload, CancellationToken ct)
    {
        var body = Encoding.UTF8.GetBytes(jsonPayload);
        var props = _channel.CreateBasicProperties();
        props.Type = eventType;
        props.DeliveryMode = 2; // persistent

        _channel.BasicPublish(
            exchange: "order-exchange",
            routingKey: "",
            basicProperties: props,
            body: body);

        return Task.CompletedTask;
    }

    public void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
    }
}