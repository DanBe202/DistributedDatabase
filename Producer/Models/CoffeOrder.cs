namespace Producer.Models;

public class CoffeeOrder
{
    public int Id { get; set; }
    public string DrinkName { get; set; } = string.Empty;
    public string Size { get; set; } = string.Empty;
    public decimal Price { get; set; }
    public string Status { get; set; } = string.Empty;
    public DateTime UpdatedAt { get; set; }
}