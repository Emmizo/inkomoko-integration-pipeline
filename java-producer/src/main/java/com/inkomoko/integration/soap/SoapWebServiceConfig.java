package com.inkomoko.integration.soap;

import org.springframework.boot.web.servlet.ServletRegistrationBean;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.lang.NonNull;
import org.springframework.ws.config.annotation.EnableWs;
import org.springframework.ws.transport.http.MessageDispatcherServlet;
import org.springframework.ws.wsdl.wsdl11.SimpleWsdl11Definition;

/**
 * Spring-WS configuration that exposes a minimal SOAP service for the CRM "AddCustomer" call.
 *
 * <p>Endpoints are served under {@code /ws/*}.
 *
 * <p>WSDL is generated from an XSD and published at:
 * {@code http://localhost:8081/ws/customers.wsdl}
 */
@EnableWs
@Configuration
public class SoapWebServiceConfig {

  /**
   * Namespace used for the SOAP service types.
   *
   * Note: this is a logical identifier only and does not need to resolve on the network.
   * For local/docker environments we use a localhost-based URI to keep everything clearly "dev".
   */
  public static final String NAMESPACE_URI = "http://localhost/integration/soap";

  /**
   * Registers the Spring-WS {@link MessageDispatcherServlet} that routes SOAP requests to {@code @Endpoint} beans.
   */
  @Bean
  public ServletRegistrationBean<MessageDispatcherServlet> messageDispatcherServlet(@NonNull ApplicationContext applicationContext) {
    MessageDispatcherServlet servlet = new MessageDispatcherServlet();
    servlet.setApplicationContext(applicationContext);
    servlet.setTransformWsdlLocations(true);
    return new ServletRegistrationBean<>(servlet, "/ws/*");
  }

  /**
   * Publishes a WSDL at {@code /ws/customers.wsdl}.
   *
   * <p>We serve a static WSDL (assessment-friendly) to avoid extra code generation steps.
   */
  @Bean(name = "customers")
  public SimpleWsdl11Definition customersWsdl() {
    return new SimpleWsdl11Definition(new ClassPathResource("customers.wsdl"));
  }
}

