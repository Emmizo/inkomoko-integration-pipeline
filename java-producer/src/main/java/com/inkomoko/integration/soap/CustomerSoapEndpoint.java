package com.inkomoko.integration.soap;

import org.springframework.util.StringUtils;
import org.springframework.ws.server.endpoint.annotation.Endpoint;
import org.springframework.ws.server.endpoint.annotation.PayloadRoot;
import org.springframework.ws.server.endpoint.annotation.RequestPayload;
import org.springframework.ws.server.endpoint.annotation.ResponsePayload;

import com.inkomoko.integration.controller.MockCrmController.Customer;
import com.inkomoko.integration.service.CustomerStore;

/**
 * SOAP endpoint implementing the CRM {@code AddCustomer} operation.
 *
 * <p>SOAP URL (MessageDispatcherServlet mapping): {@code http://localhost:8081/ws}
 *
 * <p>WSDL: {@code http://localhost:8081/ws/customers.wsdl}
 */
@Endpoint
public class CustomerSoapEndpoint {

  private static final String NAMESPACE_URI = SoapWebServiceConfig.NAMESPACE_URI;

  private final CustomerStore customerStore;

  public CustomerSoapEndpoint(CustomerStore customerStore) {
    this.customerStore = customerStore;
  }

  /**
   * Adds a customer via SOAP.
   *
   * <p>This method writes to the same in-memory store used by {@code POST /customers},
   * so records created via SOAP will appear in {@code GET /customers}.
   */
  @PayloadRoot(namespace = NAMESPACE_URI, localPart = "AddCustomerRequest")
  @ResponsePayload
  public AddCustomerResponse addCustomer(@RequestPayload AddCustomerRequest request) {
    validate(request);

    Customer created = customerStore.create(request.getFullName(), request.getEmail(), request.getCountry());

    AddCustomerResponse response = new AddCustomerResponse();
    response.setCustomerId(created.customerId());
    response.setFullName(created.fullName());
    response.setEmail(created.email());
    response.setCountry(created.country());
    response.setCreatedAt(created.createdAt());
    return response;
  }

  private static void validate(AddCustomerRequest request) {
    if (request == null) {
      throw new IllegalArgumentException("Request cannot be null");
    }
    if (!StringUtils.hasText(request.getFullName())) {
      throw new IllegalArgumentException("fullName is required");
    }
    if (!StringUtils.hasText(request.getEmail())) {
      throw new IllegalArgumentException("email is required");
    }
    if (!StringUtils.hasText(request.getCountry())) {
      throw new IllegalArgumentException("country is required");
    }
  }
}

