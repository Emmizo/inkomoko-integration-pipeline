package com.inkomoko.integration;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.retry.annotation.EnableRetry;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Main entrypoint for the integration pipeline (Java side).
 *
 * <p>This single Spring Boot application hosts:
 * <ul>
 *   <li>Mock upstream APIs (CRM and Inventory)</li>
 *   <li>Scheduled producers that fetch those APIs and publish JSON messages to RabbitMQ</li>
 * </ul>
 *
 * <p>Key reliability features:
 * <ul>
 *   <li>{@link EnableRetry} enables Spring Retry for transient failures</li>
 *   <li>{@link EnableScheduling} triggers periodic publishing to keep events flowing</li>
 * </ul>
 */
@SpringBootApplication
@EnableScheduling
@EnableRetry
public class IntegrationApplication {
  /**
   * Boots the Spring ApplicationContext and starts the embedded web server.
   *
   * @param args standard CLI args passed to Spring Boot
   */
  public static void main(String[] args) {
    SpringApplication.run(IntegrationApplication.class, args);
  }
}

