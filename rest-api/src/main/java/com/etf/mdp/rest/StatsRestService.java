package com.etf.mdp.rest;

import com.etf.mdp.rest.services.InvoiceService;
import com.fasterxml.jackson.databind.node.ObjectNode;

import javax.ws.rs.*;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;

@Path("/stats")
public class StatsRestService {

    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public Response getStats() {
        ObjectNode stats = InvoiceService.getStats();
        if (stats != null) {
            return Response.status(200).entity(stats.toString()).build();
        } else {
            return Response.status(500).entity("{\"error\": \"Failed to retrieve stats\"}").build();
        }
    }
}