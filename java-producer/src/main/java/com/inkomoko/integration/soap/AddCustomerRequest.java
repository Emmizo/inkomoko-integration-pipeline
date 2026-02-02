package com.inkomoko.integration.soap;

import jakarta.xml.bind.annotation.XmlAccessType;
import jakarta.xml.bind.annotation.XmlAccessorType;
import jakarta.xml.bind.annotation.XmlRootElement;
import jakarta.xml.bind.annotation.XmlType;

/**
 * SOAP request type for the {@code AddCustomer} operation.
 *
 * <p>This corresponds to the assignment's "AddCustomer SOAP call" requirement.
 */
@XmlAccessorType(XmlAccessType.FIELD)
@XmlType(
    name = "AddCustomerRequest",
    namespace = SoapWebServiceConfig.NAMESPACE_URI,
    propOrder = {"fullName", "email", "country"}
)
@XmlRootElement(name = "AddCustomerRequest", namespace = SoapWebServiceConfig.NAMESPACE_URI)
public class AddCustomerRequest {
  private String fullName;
  private String email;
  private String country;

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
}

