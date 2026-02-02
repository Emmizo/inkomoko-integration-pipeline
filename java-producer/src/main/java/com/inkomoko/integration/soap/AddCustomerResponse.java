package com.inkomoko.integration.soap;

import jakarta.xml.bind.annotation.XmlAccessType;
import jakarta.xml.bind.annotation.XmlAccessorType;
import jakarta.xml.bind.annotation.XmlRootElement;
import jakarta.xml.bind.annotation.XmlType;

/**
 * SOAP response type for the {@code AddCustomer} operation.
 */
@XmlAccessorType(XmlAccessType.FIELD)
@XmlType(
    name = "AddCustomerResponse",
    namespace = SoapWebServiceConfig.NAMESPACE_URI,
    propOrder = {"customerId", "fullName", "email", "country", "createdAt"}
)
@XmlRootElement(name = "AddCustomerResponse", namespace = SoapWebServiceConfig.NAMESPACE_URI)
public class AddCustomerResponse {
  private String customerId;
  private String fullName;
  private String email;
  private String country;
  private String createdAt;

  public String getCustomerId() {
    return customerId;
  }

  public void setCustomerId(String customerId) {
    this.customerId = customerId;
  }

  public String getFullName() {
    return fullName;
  }

  public void setFullName(String fullName) {
    this.fullName = fullName;
  }

  public String getEmail() {
    return email;
  }

  public void setEmail(String email) {
    this.email = email;
  }

  public String getCountry() {
    return country;
  }

  public void setCountry(String country) {
    this.country = country;
  }

  public String getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(String createdAt) {
    this.createdAt = createdAt;
  }
}

