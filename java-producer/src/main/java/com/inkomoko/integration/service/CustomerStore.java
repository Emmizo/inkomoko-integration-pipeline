package com.inkomoko.integration.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.springframework.stereotype.Component;

import com.inkomoko.integration.controller.MockCrmController.Customer;

/**
 * Shared in-memory customer store for the assessment.
 *
 * <p>This store is used by:
 * <ul>
 *   <li>REST controller: {@code GET/POST /customers}</li>
 *   <li>SOAP endpoint: {@code AddCustomer} operation</li>
 * </ul>
 *
 * <p>In production, this would be replaced by a database or an actual upstream CRM system.
 */
@Component
public class CustomerStore {

  private final CopyOnWriteArrayList<Customer> customers = new CopyOnWriteArrayList<>(seedCustomers());

  /**
   * Returns all customers currently in memory.
   *
   * @return a snapshot list of customers
   */
  public List<Customer> list() {
    return List.copyOf(customers);
  }

  /**
   * Creates and stores a customer record.
   *
   * @param fullName customer full name
   * @param email customer email
   * @param country ISO-ish country code (assessment-friendly)
   * @return created customer record
   */
  public Customer create(String fullName, String email, String country) {
    Customer customer = new Customer(
        UUID.randomUUID().toString(),
        fullName,
        email,
        country,
        Instant.now().toString()
    );
    customers.add(customer);
    return customer;
  }

  private static List<Customer> seedCustomers() {
    List<Customer> list = new ArrayList<>();
    list.add(new Customer("CUST-1000", "KWIZERA Emmanuel", "emmizokwizera@gmail.com", "RW", Instant.now().toString()));
    list.add(new Customer("CUST-1001", "Aline Uwimana", "aline.uwimana@example.com", "RW", Instant.now().toString()));
    list.add(new Customer("CUST-1002", "Eric Niyonzima", "eric.niyonzima@example.com", "RW", Instant.now().toString()));
    list.add(new Customer("CUST-1003", "Grace Mukamana", "grace.mukamana@example.com", "RW", Instant.now().toString()));
    return list;
  }
}

