using System.Text.Json;
using Confluent.Kafka;
using Consumer.Models;
using MongoDB.Driver;

const string bootstrapServers = "localhost:9092";
const string topicName = "coffee-orders";
const string groupId = "coffee-orders-consumer";
const string mongoConnectionString = "mongodb://localhost:27017";

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = groupId,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false
};

using var consumer = new ConsumerBuilder<int, string>(consumerConfig).Build();
consumer.Subscribe(topicName);

var mongoClient = new MongoClient(mongoConnectionString);
var database = mongoClient.GetDatabase("DistributedDatabase");
var collection = database.GetCollection<CoffeeOrderDocument>("CoffeeOrders");

var jsonOptions = new JsonSerializerOptions
{
    PropertyNameCaseInsensitive = true
};

Console.WriteLine($"Consumer started. Listening to Kafka topic '{topicName}' -> MongoDB...");

try
{
    while (!cts.Token.IsCancellationRequested)
    {
        ConsumeResult<int, string>? consumeResult = null;

        try
        {
            consumeResult = consumer.Consume(cts.Token);
            if (consumeResult?.Message is null)
            {
                continue;
            }

            var document = JsonSerializer.Deserialize<CoffeeOrderDocument>(
                consumeResult.Message.Value,
                jsonOptions);

            if (document is null)
            {
                Console.WriteLine($"[WARN] Skipping empty payload at offset {consumeResult.Offset.Value}");
                consumer.Commit(consumeResult);
                continue;
            }

            var filter = Builders<CoffeeOrderDocument>.Filter.Eq(x => x.Id, document.Id);
            var replaceResult = await collection.ReplaceOneAsync(
                filter,
                document,
                new ReplaceOptions { IsUpsert = true },
                cts.Token);

            consumer.Commit(consumeResult);

            var action = replaceResult.MatchedCount == 0 ? "INSERTED" : "UPDATED";
            Console.WriteLine(
                $"[{action}] Id={document.Id} | Drink={document.DrinkName} ({document.Size}) | Status={document.Status} | Price={document.Price} | Offset={consumeResult.Offset.Value}");
        }
        catch (OperationCanceledException)
        {
            break;
        }
        catch (JsonException ex)
        {
            Console.WriteLine($"[ERROR] Invalid JSON format: {ex.Message}");
            if (consumeResult is not null)
            {
                consumer.Commit(consumeResult);
            }
        }
        catch (MongoException ex)
        {
            Console.WriteLine($"[ERROR] MongoDB unavailable: {ex.Message}. Retrying in 3s...");
            if (consumeResult is not null)
            {
                consumer.Seek(consumeResult.TopicPartitionOffset);
            }
            await Task.Delay(TimeSpan.FromSeconds(3), cts.Token);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[ERROR] Unexpected consumer error: {ex.Message}");
            await Task.Delay(TimeSpan.FromSeconds(2), cts.Token);
        }
    }
}
finally
{
    consumer.Close();
    Console.WriteLine("Consumer stopped.");
}