package com.etf.mdp.rest;

import com.etf.mdp.rest.services.InvoiceService;
import com.fasterxml.jackson.databind.node.ObjectNode;

import javax.ws.rs.*;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.util.ArrayList;

@Path("/invoices")
public class InvoiceRestService {

    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public ArrayList<ObjectNode> getAllInvoices(@QueryParam("status") String status) {
        return InvoiceService.getAllInvoices(status);
    }

    @GET
    @Path("/{id}")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getInvoiceById(@PathParam("id") String id) {
        ObjectNode invoice = InvoiceService.getInvoiceById(id);
        if (invoice != null) {
            return Response.status(200).entity(invoice.toString()).build();
        } else {
            return Response.status(404).entity("{\"error\": \"Invoice not found\"}").build();
        }
    }
}