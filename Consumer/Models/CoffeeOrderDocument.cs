using MongoDB.Bson.Serialization.Attributes;

namespace Consumer.Models;

public class CoffeeOrderDocument
{
    [BsonId]
    public int Id { get; set; }

    [BsonElement("drinkName")]
    public string DrinkName { get; set; } = string.Empty;

    [BsonElement("size")]
    public string Size { get; set; } = string.Empty;

    [BsonElement("price")]
    public decimal Price { get; set; }

    [BsonElement("status")]
    public string Status { get; set; } = string.Empty;

    [BsonElement("updatedAt")]
    public DateTime UpdatedAt { get; set; }
}