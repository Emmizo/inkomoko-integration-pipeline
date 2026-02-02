package com.inkomoko.integration.controller;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.inkomoko.integration.service.CustomerStore;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

@RestController
@RequestMapping(produces = MediaType.APPLICATION_JSON_VALUE)
public class MockCrmController {

  /**
   * Shared store used by both REST and SOAP.
   *
   * <p>Keeping the store in one place makes it easy to demonstrate that both protocols
   * (REST and SOAP) operate on the same underlying data set.
   */
  private final CustomerStore customerStore;

  public MockCrmController(CustomerStore customerStore) {
    this.customerStore = customerStore;
  }

  /**
   * Mock CRM endpoint returning customer data.
   *
   * <p>Used by {@code CustomerProducerService} as the "upstream system" it integrates with.
   *
   * @return current in-memory list of customers
   */
  @GetMapping("/customers")
  public List<Customer> getCustomers() {
    return customerStore.list();
  }

  /**
   * Mock CRM endpoint to create a customer.
   *
   * <p>This simulates a write-capable CRM. The producer side does not call this by default,
   * but it is included because the assignment requires {@code POST /customers}.
   *
   * @param request new customer data
   * @return created customer (with generated id + createdAt)
   */
  @PostMapping(value = "/customers", consumes = MediaType.APPLICATION_JSON_VALUE)
  @ResponseStatus(HttpStatus.CREATED)
  public Customer createCustomer(@Valid @RequestBody CreateCustomerRequest request) {
    return customerStore.create(request.fullName(), request.email(), request.country());
  }

  /**
   * Request payload for {@code POST /customers}.
   *
   * <p>Validation annotations provide immediate feedback and simulate typical API contract checks.
   */
  public record CreateCustomerRequest(
      @NotBlank String fullName,
      @NotNull @Email String email,
      @NotBlank String country
  ) {}

  /**
   * Customer domain object exposed by the mock CRM.
   *
   * <p>This is the object shape returned by {@code GET /customers} and used as input to the integration pipeline.
   */
  public record Customer(
      @NotBlank String customerId,
      @NotBlank String fullName,
      @NotNull @Email String email,
      @NotBlank String country,
      @NotBlank String createdAt
  ) {}
}

