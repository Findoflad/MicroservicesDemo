using System.Text.Json;
using Contracts;
using Microsoft.EntityFrameworkCore;
using OrderService.Background;
using OrderService.Data;
using OrderService.Messaging;
using OrderService.Models;

var builder = WebApplication.CreateBuilder(args);

//DB
builder.Services.AddDbContext<OrderDbContext>(opt =>
{
    opt.UseInMemoryDatabase("orders-db");
});

//RabbitMQ + Background Services
builder.Services.AddSingleton<RabbitMqPublisher>();
builder.Services.AddHostedService<OutboxPublisherService>();
builder.Services.AddHostedService<OrderStatusInboxService>();
builder.Services.AddHostedService<OrderEventsService>();

//Swagger
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI();
app.UseStaticFiles();

//Создать заказ
app.MapPost("/orders", async (OrderDbContext db, OrderRequest request) =>
{
    var order = new Order
    {
        Id = Guid.NewGuid(),
        CustomerEmail = request.CustomerEmail,
        Amount = request.Amount,
        CreatedAt = DateTime.UtcNow,
        Status = "Created"
    };

    await db.Orders.AddAsync(order);

    //создаём событие для рассылки
    var evt = new OrderCreatedEvent(order.Id, order.CustomerEmail, order.Amount);

    var outbox = new OutboxMessage
    {
        Id = Guid.NewGuid(),
        Type = typeof(OrderCreatedEvent).FullName!,
        Payload = JsonSerializer.Serialize(evt),
        CreatedAt = DateTime.UtcNow
    };

    await db.OutboxMessages.AddAsync(outbox);
    
    //лог в БД
    db.LogEntries.Add(new LogEntry
    {
        Timestamp = DateTime.UtcNow,
        Source = "OrderService",
        Level = "Info",
        Message = $"Создан заказ {order.Id} на сумму {order.Amount} для {order.CustomerEmail}"
    });

    await db.SaveChangesAsync();

    return Results.Created($"/orders/{order.Id}", new { order.Id });
});

//Получить все заказы
app.MapGet("/orders", async (OrderDbContext db) =>
{
    var orders = await db.Orders
        .OrderByDescending(o => o.CreatedAt)
        .ToListAsync();

    return Results.Ok(orders);
});

//Получить один заказ
app.MapGet("/orders/{id:guid}", async (OrderDbContext db, Guid id) =>
{
    var order = await db.Orders.FindAsync(id);
    return order is null ? Results.NotFound() : Results.Ok(order);
});

//Статистика для дашборда
app.MapGet("/stats", async (OrderDbContext db) =>
{
    var total = await db.Orders.CountAsync();

    var created = await db.Orders.CountAsync(o => o.Status == "Created");
    var paid = await db.Orders.CountAsync(o => o.Status == "Paid");
    var shipped = await db.Orders.CountAsync(o => o.Status == "Shipped");
    var paymentFailed = await db.Orders.CountAsync(o => o.Status == "PaymentFailed");

    return new
    {
        total,
        created,
        paid,
        shipped,
        paymentFailed
    };
});


//логи
app.MapGet("/logs", async (OrderDbContext db) =>
{
    var logs = await db.LogEntries
        .OrderByDescending(l => l.Timestamp)
        .Take(100)
        .ToListAsync();

    return Results.Ok(logs);
});

//UI страница
app.MapGet("/ui", () => Results.Redirect("/dashboard.html"));

app.Run();


public record OrderRequest(string CustomerEmail, decimal Amount);
