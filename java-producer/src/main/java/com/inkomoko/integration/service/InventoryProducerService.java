package com.inkomoko.integration.service;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import com.inkomoko.integration.config.RabbitMQConfig;

/**
 * Producer responsible for integrating with the Inventory system.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Fetch inventory snapshot from the Inventory REST endpoint</li>
 *   <li>Wrap it in a small event envelope (source, type, producedAt)</li>
 *   <li>Publish the event as JSON to the durable RabbitMQ queue {@code inventory_data}</li>
 * </ul>
 *
 * <p>Reliability:
 * <ul>
 *   <li>{@link Retryable} retries transient failures (HTTP issues, broker issues)</li>
 * </ul>
 */
@Service
public class InventoryProducerService {
  private static final Logger log = LoggerFactory.getLogger(InventoryProducerService.class);

  private final RestClient restClient;
  private final RabbitTemplate rabbitTemplate;
  private final String inventoryBaseUrl;

  /**
   * Constructs the producer with injected dependencies.
   *
   * @param restClientBuilder Spring RestClient builder
   * @param rabbitTemplate Rabbit publisher template configured for JSON
   * @param inventoryBaseUrl base URL for Inventory service (in this assessment, points back to this same app)
   */
  public InventoryProducerService(
      RestClient.Builder restClientBuilder,
      RabbitTemplate rabbitTemplate,
      @Value("${integration.inventory.base-url}") String inventoryBaseUrl
  ) {
    this.restClient = restClientBuilder.build();
    this.rabbitTemplate = rabbitTemplate;
    this.inventoryBaseUrl = inventoryBaseUrl;
  }

  @Retryable(
      retryFor = {Exception.class},
      maxAttemptsExpression = "${integration.retry.max-attempts}",
      backoff = @Backoff(
          delayExpression = "${integration.retry.backoff.delay-ms}",
          multiplierExpression = "${integration.retry.backoff.multiplier}",
          maxDelayExpression = "${integration.retry.backoff.max-delay-ms}"
      )
  )
  /**
   * Fetches inventory snapshot from Inventory and publishes it to RabbitMQ as a JSON event.
   *
   * <p>Event shape:
   * <ul>
   *   <li>{@code source}: "mock-inventory"</li>
   *   <li>{@code eventType}: "INVENTORY_SNAPSHOT"</li>
   *   <li>{@code producedAt}: ISO-8601 timestamp</li>
   *   <li>{@code inventory}: inventory snapshot object (timestamp + products)</li>
   * </ul>
   *
   * <p>If any exception is thrown, Spring Retry will retry based on {@code integration.retry.*} settings.
   */
  public void fetchAndPublishInventory() {
    String url = inventoryBaseUrl + "/products";
    Map<?, ?> inventorySnapshot = restClient.get().uri(url).retrieve().body(Map.class);

    Map<String, Object> envelope = new HashMap<>();
    envelope.put("source", "mock-inventory");
    envelope.put("eventType", "INVENTORY_SNAPSHOT");
    envelope.put("producedAt", Instant.now().toString());
    envelope.put("inventory", inventorySnapshot);

    rabbitTemplate.convertAndSend("", RabbitMQConfig.INVENTORY_QUEUE, envelope);
    log.info("Published inventory snapshot to queue={}", RabbitMQConfig.INVENTORY_QUEUE);
  }
}

