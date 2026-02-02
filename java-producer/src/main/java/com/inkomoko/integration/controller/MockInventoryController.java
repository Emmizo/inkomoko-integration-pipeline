package com.inkomoko.integration.controller;

import java.time.Instant;
import java.util.List;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

@RestController
@RequestMapping(produces = MediaType.APPLICATION_JSON_VALUE)
public class MockInventoryController {

  /**
   * Mock Inventory endpoint returning a point-in-time snapshot of products and stock.
   *
   * <p>Used by {@code InventoryProducerService} as the "upstream system" it integrates with.
   *
   * @return inventory snapshot containing timestamp and product list
   */
  @GetMapping("/products")
  public InventorySnapshot getProducts() {
    return new InventorySnapshot(
        Instant.now().toString(),
        List.of(
            new Product("SKU-001", "Solar Lantern", 120, "RW"),
            new Product("SKU-002", "Efficient Cookstove", 55, "RW"),
            new Product("SKU-003", "Water Filter", 200, "RW")
        )
    );
  }

  /**
   * Wrapper object used by {@code GET /products}.
   *
   * <p>Snapshots are a common integration approach: the consumer can compare timestamps or
   * deduplicate by idempotency key.
   */
  public record InventorySnapshot(
      @NotBlank String snapshotAt,
      @NotNull List<Product> products
  ) {}

  /**
   * Product record for the mock inventory system.
   *
   * <p>{@code quantityAvailable} is kept as a primitive int to keep the example lightweight.
   */
  public record Product(
      @NotBlank String sku,
      @NotBlank String name,
      int quantityAvailable,
      @NotBlank String warehouseCountry
  ) {}
}

