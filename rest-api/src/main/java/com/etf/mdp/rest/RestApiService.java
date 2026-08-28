package com.etf.mdp.rest;

import org.glassfish.jersey.jdkhttp.JdkHttpServerFactory;
import org.glassfish.jersey.server.ResourceConfig;

import java.net.URI;

public class RestApiService {

    private static final String BASE_URI = "http://localhost:8080/api";

    public static void main(String[] args) {
        try {
            // Registracija pojedinačnih REST klasa
            ResourceConfig config = new ResourceConfig();
            config.register(InvoiceRestService.class);
            config.register(ClientRestService.class);
            config.register(StatsRestService.class);

            // Pokretanje HTTP servera na zadatoj adresi
            JdkHttpServerFactory.createHttpServer(URI.create(BASE_URI), config);

            System.out.println("REST API servis je uspješno pokrenut!");
            System.out.println("Sluša na adresi: " + BASE_URI);

        } catch (Exception e) {
            System.err.println("Greška pri pokretanju REST API servisa: " + e.getMessage());
            e.printStackTrace();
        }
    }
}