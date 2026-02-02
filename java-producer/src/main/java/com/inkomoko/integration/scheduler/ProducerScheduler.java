package com.inkomoko.integration.scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.inkomoko.integration.service.CustomerProducerService;
import com.inkomoko.integration.service.InventoryProducerService;

/**
 * Scheduler that periodically triggers producers.
 *
 * <p>Why a scheduler?
 * <ul>
 *   <li>Many enterprise integrations are "poll-based" when upstream systems do not provide webhooks</li>
 *   <li>Polling + message broker decouples upstream availability from downstream processing</li>
 * </ul>
 *
 * <p>In production, this could be replaced with:
 * <ul>
 *   <li>Event push (webhooks / CDC / Kafka)</li>
 *   <li>A job scheduler (Quartz / Kubernetes CronJobs)</li>
 *   <li>Integration platform triggers (NiFi/Mule flows)</li>
 * </ul>
 */
@Component
public class ProducerScheduler {
  private static final Logger log = LoggerFactory.getLogger(ProducerScheduler.class);

  private final CustomerProducerService customerProducerService;
  private final InventoryProducerService inventoryProducerService;
  private final boolean enabled;

  /**
   * Constructs the scheduler.
   *
   * @param customerProducerService producer that publishes customer events
   * @param inventoryProducerService producer that publishes inventory events
   * @param enabled flag to enable/disable scheduling (useful for local debugging)
   */
  public ProducerScheduler(
      CustomerProducerService customerProducerService,
      InventoryProducerService inventoryProducerService,
      @Value("${integration.scheduler.enabled:true}") boolean enabled
  ) {
    this.customerProducerService = customerProducerService;
    this.inventoryProducerService = inventoryProducerService;
    this.enabled = enabled;
  }

  /**
   * Periodically fetches CRM data and publishes to RabbitMQ.
   *
   * <p>Schedule is controlled by {@code integration.scheduler.customers.fixed-delay-ms}.
   * Errors are re-thrown so Spring Retry can handle retries inside the producer method.
   */
  @Scheduled(fixedDelayString = "${integration.scheduler.customers.fixed-delay-ms}", initialDelayString = "${integration.scheduler.initial-delay-ms}")
  public void produceCustomers() {
    if (!enabled) return;
    try {
      customerProducerService.fetchAndPublishCustomers();
    } catch (Exception e) {
      log.warn("Customer producer failed (will be retried by Spring Retry if configured): {}", e.getMessage(), e);
      throw e;
    }
  }

  /**
   * Periodically fetches Inventory data and publishes to RabbitMQ.
   *
   * <p>Schedule is controlled by {@code integration.scheduler.inventory.fixed-delay-ms}.
   * Errors are re-thrown so Spring Retry can handle retries inside the producer method.
   */
  @Scheduled(fixedDelayString = "${integration.scheduler.inventory.fixed-delay-ms}", initialDelayString = "${integration.scheduler.initial-delay-ms}")
  public void produceInventory() {
    if (!enabled) return;
    try {
      inventoryProducerService.fetchAndPublishInventory();
    } catch (Exception e) {
      log.warn("Inventory producer failed (will be retried by Spring Retry if configured): {}", e.getMessage(), e);
      throw e;
    }
  }
}

