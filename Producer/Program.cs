using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Producer.Data;

const string 
    connectionString = "Host=localhost;Port=5432;Database=coffee_shop_db;Username=postgres;Password=postgres";
const string bootstrapServers = "localhost:9092";
const string topicName = "coffee-orders";

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

await using (var initContext = new CoffeeShopDbContext(connectionString))
{
    await initContext.Database.EnsureCreatedAsync(cts.Token);
}

var producerConfig = new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All
};

using var producer = new ProducerBuilder<int, string>(producerConfig).Build();

var jsonOptions = new JsonSerializerOptions
{
    PropertyNamingPolicy = JsonNamingPolicy.CamelCase
};

var lastProcessedAt = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc);

Console.WriteLine($"Producer started. Polling PostgreSQL -> Kafka topic '{topicName}'...");

while (!cts.Token.IsCancellationRequested)
{
    try
    {
        await using var dbContext = new CoffeeShopDbContext(connectionString);

        var changedOrders = await dbContext.CoffeeOrders
            .AsNoTracking()
            .Where(o => o.UpdatedAt > lastProcessedAt)
            .OrderBy(o => o.UpdatedAt)
            .ThenBy(o => o.Id)
            .ToListAsync(cts.Token);

        foreach (var order in changedOrders)
        {
            var payload = JsonSerializer.Serialize(order, jsonOptions);

            var deliveryResult = await producer.ProduceAsync(
                topicName,
                new Message<int, string>
                {
                    Key = order.Id,
                    Value = payload
                },
                cts.Token);

            lastProcessedAt = order.UpdatedAt;

            Console.WriteLine(
                $"[SENT] Key={order.Id} | Partition={deliveryResult.Partition.Value} | Offset={deliveryResult.Offset.Value} | Payload={payload}");
        }
    }
    catch (OperationCanceledException)
    {
        break;
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[ERROR] Producer iteration failed: {ex.Message}");
    }

    try
    {
        await Task.Delay(TimeSpan.FromSeconds(2), cts.Token);
    }
    catch (OperationCanceledException)
    {
        break;
    }
}

producer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("Producer stopped.");