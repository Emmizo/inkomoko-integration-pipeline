package com.inkomoko.integration.config;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.lang.NonNull;

/**
 * RabbitMQ configuration for the integration pipeline.
 *
 * <p>What this config does:
 * <ul>
 *   <li>Declares durable queues used by the pipeline</li>
 *   <li>Configures JSON message conversion (Jackson) so Java publishes JSON</li>
 *   <li>Configures {@link RabbitTemplate} to use the JSON converter</li>
 * </ul>
 *
 * <p>Connection settings (host/port/user/password) are taken from Spring Boot
 * {@code spring.rabbitmq.*} properties (see {@code application.yml}).
 */
@Configuration
public class RabbitMQConfig {

  public static final String CUSTOMER_QUEUE = "customer_data";
  public static final String INVENTORY_QUEUE = "inventory_data";

  /**
   * Durable queue for CRM/customer events.
   *
   * <p>Durable means the queue metadata survives broker restarts.
   */
  @Bean
  public Queue customerQueue() {
    return new Queue(CUSTOMER_QUEUE, true);
  }

  /**
   * Durable queue for inventory/product events.
   *
   * <p>Durable means the queue metadata survives broker restarts.
   */
  @Bean
  public Queue inventoryQueue() {
    return new Queue(INVENTORY_QUEUE, true);
  }

  /**
   * JSON message converter.
   *
   * <p>Ensures messages published by {@link RabbitTemplate} are serialized as JSON (content-type
   * {@code application/json}) rather than Java serialization.
   */
  @Bean
  public MessageConverter messageConverter() {
    return new Jackson2JsonMessageConverter();
  }

  /**
   * RabbitTemplate configured with JSON conversion.
   *
   * <p>We use the default (empty-string) exchange in producers, routing directly to the queue by name.
   *
   * @param connectionFactory Spring Boot auto-configured RabbitMQ connection factory
   * @param messageConverter JSON converter used for payload serialization
   * @return configured template
   */
  @Bean
  public RabbitTemplate rabbitTemplate(@NonNull ConnectionFactory connectionFactory, @NonNull MessageConverter messageConverter) {
    RabbitTemplate template = new RabbitTemplate(connectionFactory);
    template.setMessageConverter(messageConverter);
    return template;
  }
}

