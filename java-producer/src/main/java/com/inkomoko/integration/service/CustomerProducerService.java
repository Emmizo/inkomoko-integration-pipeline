package com.inkomoko.integration.service;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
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
 * Producer responsible for integrating with the CRM system.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Fetch customer data from the CRM REST endpoint</li>
 *   <li>Wrap it in a small event envelope (source, type, producedAt)</li>
 *   <li>Publish the event as JSON to the durable RabbitMQ queue {@code customer_data}</li>
 * </ul>
 *
 * <p>Reliability:
 * <ul>
 *   <li>{@link Retryable} retries transient failures (HTTP issues, broker issues)</li>
 * </ul>
 */
@Service
public class CustomerProducerService {
  private static final Logger log = LoggerFactory.getLogger(CustomerProducerService.class);

  private final RestClient restClient;
  private final RabbitTemplate rabbitTemplate;
  private final String crmBaseUrl;

  /**
   * Constructs the producer with injected dependencies.
   *
   * @param restClientBuilder Spring RestClient builder
   * @param rabbitTemplate Rabbit publisher template configured for JSON
   * @param crmBaseUrl base URL for CRM service (in this assessment, points back to this same app)
   */
  public CustomerProducerService(
      RestClient.Builder restClientBuilder,
      RabbitTemplate rabbitTemplate,
      @Value("${integration.crm.base-url}") String crmBaseUrl
  ) {
    this.restClient = restClientBuilder.build();
    this.rabbitTemplate = rabbitTemplate;
    this.crmBaseUrl = crmBaseUrl;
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
   * Fetches customer data from CRM and publishes it to RabbitMQ as a JSON event.
   *
   * <p>Event shape:
   * <ul>
   *   <li>{@code source}: "mock-crm"</li>
   *   <li>{@code eventType}: "CUSTOMER_SNAPSHOT"</li>
   *   <li>{@code producedAt}: ISO-8601 timestamp</li>
   *   <li>{@code customers}: array of customer objects</li>
   * </ul>
   *
   * <p>If any exception is thrown, Spring Retry will retry based on {@code integration.retry.*} settings.
   */
  public void fetchAndPublishCustomers() {
    String url = crmBaseUrl + "/customers";
    List<?> customers = restClient.get().uri(url).retrieve().body(List.class);

    Map<String, Object> envelope = new HashMap<>();
    envelope.put("source", "mock-crm");
    envelope.put("eventType", "CUSTOMER_SNAPSHOT");
    envelope.put("producedAt", Instant.now().toString());
    envelope.put("customers", customers);

    rabbitTemplate.convertAndSend("", RabbitMQConfig.CUSTOMER_QUEUE, envelope);
    log.info("Published customer snapshot to queue={} count={}", RabbitMQConfig.CUSTOMER_QUEUE,
        customers == null ? 0 : customers.size());
  }
}

