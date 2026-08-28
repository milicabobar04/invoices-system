package com.etf.mdp.parser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import com.etf.mdp.common.InvoiceValidator;
import com.etf.mdp.common.Invoice;
import com.etf.mdp.common.ValidationResult;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ParserService {
	private static final Logger logger = LoggerFactory.getLogger(ParserService.class);
	private static final int PORT = 9000;
	
	// RabbitMQ konfiguracija
	private static final String EXCHANGE_NAME = "invoices_exchange";
	private static final String RABBITMQ_HOST = "localhost";
	private static final ObjectMapper jsonMapper = new ObjectMapper();
	
	// Redis konfiguracija 
	private static final String REDIS_HOST = "localhost";
	private static final int REDIS_PORT = 6379;
	
	// RMI konfiguracija za komunikaciju sa Validatorom
	private static final String RMI_HOST = "localhost";
	private static final int RMI_PORT = 1099;
	
	// XML Mapa za parsiranje primljenih bajtova
	private static final XmlMapper xmlMapper = new XmlMapper();
	
	// Thread pool za istovremenu obradu vise konekcija od Watchera
	private static final ExecutorService executor = Executors.newFixedThreadPool(20);
	
	public static void main(String[] args) {
		try(ServerSocket serverSocket = new ServerSocket(PORT)){
			logger.info("Parser Service pokrenut. Sluša na portu: {}", PORT);
			
			while(true) {
				Socket clientSocket = serverSocket.accept();
				logger.info("Nova konekcija prihvaćena od Watcher servisa: {}", clientSocket.getInetAddress());
				executor.submit(() -> handleClient(clientSocket));
			}
			
		}catch (IOException e) {
            logger.error("Greška na Parser serveru: ", e);
        }
	}
	/** 
	 * Obrađuje jednu konekciju sa Watcher servisom. 
	 * Prima podatke, provjerava hash i provjerava duplikat fakture.  
	 */
	private static void handleClient(Socket socket) {
		try(DataInputStream dis = new DataInputStream(socket.getInputStream());
				PrintWriter out = new PrintWriter(socket.getOutputStream(), true)){
			
			// header
			int payloadLength = dis.readInt();
			logger.info("Očekivana dužina XML payload-a: {} bajtova", payloadLength);
			
			// payload
			byte[] payload = new byte[payloadLength];
			dis.readFully(payload);
			
			// footer
			byte[] receivedHash = new byte[32];
            dis.readFully(receivedHash);
            
            // Parsiranje
           Invoice invoice = xmlMapper.readValue(payload, Invoice.class);
           String fileNameForAck = (invoice != null && invoice.getId() != null) ? invoice.getId() + ".xml" : "unknown.xml";     
           
            // ACK 
            out.println("ACK " + fileNameForAck);
            logger.info("Poslat ACK za fajl: {}", fileNameForAck);
            
            // Integritet
            if (!verifyHash(payload, receivedHash)) {
                logger.error("Integritet narušen! Odbacivanje.");
                return; 
            }
            logger.info("Integritet potvrđen.");

            // Provjera duplikata u Redisu
            if (isDuplicateInRedis(invoice.getId())) {
                logger.warn("Faktura sa ID-jem {} je DUPLIKAT. Odbacuje se.", invoice.getId());
                return;
            }
            
            // Poziv Validator servisa putem RMI-ja
            ValidationResult result = validateInvoiceViaRMI(invoice);
            
            if(result != null && result.isValid()) {
            	logger.info("Faktura {} je USPJEŠNO prošla RMI validaciju! Vremenski pečat: {}", 
                        invoice.getId(), result.getValidatorTimestamp());
            	
            	// Uspješna validacija -> topic: invoices.validated
                String jsonInvoice = jsonMapper.writeValueAsString(invoice);
                sendToRabbitMQ("invoices.validated", jsonInvoice);
            }else {
                logger.warn("Faktura {} NIJE prošla validaciju. Greške: {}", 
                        invoice.getId(), result != null ? result.getErrors() : "RMI komunikacija neuspješna");
            
                // Neuspješna validacija -> topic: invoices.rejected sa listom grešaka
                Map<String, Object> rejectedPayload = new HashMap<>();
                rejectedPayload.put("invoice", invoice);
                rejectedPayload.put("errors", result != null ? result.getErrors() : Arrays.asList("Validator servis nedostupan"));
                rejectedPayload.put("timestamp", result != null ? result.getValidatorTimestamp() : "");

                String jsonRejected = jsonMapper.writeValueAsString(rejectedPayload);
                sendToRabbitMQ("invoices.rejected", jsonRejected);
            }
            
            
		}catch (Exception e) {
            logger.error("Greška pri obradi klijentske konekcije: ", e);
        } finally {
            try {
                socket.close();
            } catch (IOException e) {
                logger.error("Greška pri zatvaranju socketa: ", e);
            }
        }
	}
	/** 
	 * Provjera hash vrijednosti
	 */
	private static boolean verifyHash(byte[] payload, byte[] receivedHash) throws Exception {
		MessageDigest digest = MessageDigest.getInstance("SHA-256");
		byte[] calculatedHash = digest.digest(payload);
		return Arrays.equals(calculatedHash, receivedHash);
	}
	/** 
	 * Provjerava da li faktura sa datim ID-em već postoji u Redisu 
	 */
	
	private static boolean isDuplicateInRedis(String invoiceId) {
	    if (invoiceId == null || invoiceId.trim().isEmpty()) {
	        return false;
	    }
	    try (Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)) {
	        String redisKey = "processed_invoices:" + invoiceId;
	        long result = jedis.setnx(redisKey, "1");
	        return result == 0;
	    } catch (Exception e) {
	        logger.error("Greška pri komunikaciji sa Redisom za fakturu {}: ", invoiceId, e);
	        return false; 
	    }
	}
	/** 
	 * Poziva Validator servis preko RMI-ja i validira fakturu.
	 */
	private static ValidationResult validateInvoiceViaRMI(Invoice invoice) {
		try {
			Registry registry = LocateRegistry.getRegistry(RMI_HOST, RMI_PORT);
			InvoiceValidator validator = (InvoiceValidator) registry.lookup("InvoiceValidator");
			return validator.validate(invoice);
		}catch (Exception e) {
            logger.error("Greška pri pozivanju RMI Validator servisa: ", e);
            return null;
        }
		
	}
	
	/**
	 * Šalje JSON poruku na RabbitMQ Topic Exchange
	 * koristeći zadati routing key (invoices.validated ili invoices.rejected)
	 */
	private static void sendToRabbitMQ(String routingKey, String jsonPayload) {
	    ConnectionFactory factory = new ConnectionFactory();
	    factory.setHost(RABBITMQ_HOST);

	    try (Connection connection = factory.newConnection();
	         Channel channel = connection.createChannel()) {

	        channel.exchangeDeclare(EXCHANGE_NAME, "topic", true);

	        channel.basicPublish(EXCHANGE_NAME, routingKey, null, jsonPayload.getBytes("UTF-8"));
	        
	        logger.info("Poruka uspješno poslana na RabbitMQ Exchange '{}' pod topikom '{}'", 
	                EXCHANGE_NAME, routingKey);

	    } catch (Exception e) {
	        logger.error("Greška pri slanju poruke na RabbitMQ (topic: {}): ", routingKey, e);
	    }
	}
}
