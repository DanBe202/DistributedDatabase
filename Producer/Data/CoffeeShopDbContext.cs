using Microsoft.EntityFrameworkCore;
using Producer.Models;

namespace Producer.Data;

public class CoffeeShopDbContext(string connectionString) : DbContext
{
    public DbSet<CoffeeOrder> CoffeeOrders => Set<CoffeeOrder>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {
        optionsBuilder.UseNpgsql(connectionString);
    }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<CoffeeOrder>(entity =>
        {
            entity.ToTable("coffee_orders");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).HasColumnName("id");
            entity.Property(e => e.DrinkName).HasColumnName("drink_name").HasMaxLength(150).IsRequired();
            entity.Property(e => e.Size).HasColumnName("size").HasMaxLength(20).IsRequired();
            entity.Property(e => e.Price).HasColumnName("price").HasColumnType("numeric(10,2)");
            entity.Property(e => e.Status).HasColumnName("status").HasMaxLength(50).IsRequired();
            entity.Property(e => e.UpdatedAt).HasColumnName("updated_at");
        });
    }
}