package com.etf.mdp.common;

import java.io.Serializable;

public class InvoiceClient implements Serializable {
    private static final long serialVersionUID = 1L;

    private String name;
    private String jib;
    private String email;

    public InvoiceClient() {}

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getJib() { return jib; }
    public void setJib(String jib) { this.jib = jib; }

    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
}