package com.etf.mdp.common;

import java.io.Serializable;
import java.util.List;

public class Invoice implements Serializable {
    private static final long serialVersionUID = 1L;

    private String id;
    private InvoiceClient client;
    private String date;
    private String currency;
    private List<InvoiceItem> items;

    public Invoice() {}

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public InvoiceClient getClient() { return client; }
    public void setClient(InvoiceClient client) { this.client = client; }

    public String getDate() { return date; }
    public void setDate(String date) { this.date = date; }

    public String getCurrency() { return currency; }
    public void setCurrency(String currency) { this.currency = currency; }

    public List<InvoiceItem> getItems() { return items; }
    public void setItems(List<InvoiceItem> items) { this.items = items; }
}