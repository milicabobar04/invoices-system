package com.etf.mdp.rest;
import com.etf.mdp.rest.services.InvoiceService;
import com.fasterxml.jackson.databind.node.ObjectNode;

import javax.ws.rs.*;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.util.ArrayList;

@Path("/clients")
public class ClientRestService {

    @GET
    @Path("/{jib}/summary")
    @Produces(MediaType.APPLICATION_JSON)
    public Response getClientSummary(@PathParam("jib") String jib) {
        ObjectNode summary = InvoiceService.getClientSummary(jib);
        if (summary != null) {
            return Response.status(200).entity(summary.toString()).build();
        } else {
            return Response.status(404).entity("{\"error\": \"Client not found\"}").build();
        }
    }
}
