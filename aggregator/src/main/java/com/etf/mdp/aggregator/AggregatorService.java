package com.etf.mdp.aggregator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

public class AggregatorService {
	private static final Logger logger = LoggerFactory.getLogger(AggregatorService.class);
	
	private static final String EXCHANGE_NAME = "invoices_exchange";
    private static final String RABBITMQ_HOST = "localhost";
    
    private static final String BINDING_KEY_ALL = "invoices.#";
    private static final String QUEUE_AGGREGATOR = "aggregator_all_invoices_queue";
    
    private static final String ROUTING_KEY_APPROVED = "invoices.approved";
    
    private static final String REDIS_HOST = "localhost";
    private static final int REDIS_PORT = 6379;
    
    private static final String MULTICAST_IP = "239.0.0.1";
    private static final int MULTICAST_PORT = 4446;

    private static final ObjectMapper jsonMapper = new ObjectMapper();
    
	public static void main(String[] args) {
		try {
			ConnectionFactory factory = new ConnectionFactory();
			factory.setHost(RABBITMQ_HOST);
			
			Connection connection = factory.newConnection();
			Channel channel = connection.createChannel();
			
			channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC, true);
			
			channel.queueDeclare(QUEUE_AGGREGATOR, true, false, false, null);
			channel.queueBind(QUEUE_AGGREGATOR, EXCHANGE_NAME, BINDING_KEY_ALL);
			
			logger.info("Aggregator servis pokrenut. Sluša na svim topici-ma sa uzorkom '{}'", BINDING_KEY_ALL);
			
			Consumer consumer = new DefaultConsumer(channel) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                    String message = new String(body, StandardCharsets.UTF_8);
                    String routingKey = envelope.getRoutingKey();

                    try {
                        processInvoiceMessage(routingKey, message);
                    } catch (Exception e) {
                        logger.error("Greška pri obradi poruke u Aggregator servisu: ", e);
                    }
                }
            };

            channel.basicConsume(QUEUE_AGGREGATOR, true, consumer);
		}catch (Exception e) {
            logger.error("Kritična greška u Aggregator servisu: ", e);
        }
	}
	
	/**
	 *  Obrađuje primljenu poruku o fakturi.
	 */
	private static void processInvoiceMessage(String routingKey, String jsonMessage) throws Exception {
		ObjectNode invoiceJson = (ObjectNode) jsonMapper.readTree(jsonMessage);
		String invoiceId = invoiceJson.path("id").asText();
		
		if(invoiceId.isEmpty()) {
			logger.warn("Primljena poruka bez ID-ja, preskočeno.");
            return;
		}
		
		// Čuvanje kompletnog JSON zapisa fakture u Redis (invoice:{id} -> JSON string)	
		saveInvoiceToRedis(invoiceId, jsonMessage);
		logger.info("Ažuriran Redis zapis za fakturu '{}' (Topic: {})", invoiceId, routingKey);
		
		// Posebna obrada za odobrene fakture
        if (ROUTING_KEY_APPROVED.equals(routingKey)) {
            handleApprovedInvoice(invoiceJson);
        }
	
	}
	
	/**
	 * Čuva kompletnu JSON fakturu u Redis pod ključem invoice:{id}.e
	 */
	private static void saveInvoiceToRedis(String invoiceId, String jsonMessage) {
		String redisKey = "invoice:" + invoiceId;
		try (Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)){
			jedis.set(redisKey, jsonMessage);
		}catch (Exception e) {
            logger.error("Greška pri upisivanju fakture u Redis: {}", e.getMessage());
        }
	}
	
	/**
	 * Obrađuje odobrenu fakturu.
	 * Ažurira statistiku klijenta u Redis-u i šalje
	 * UDP multicast notifikaciju.
	 */
	private static void handleApprovedInvoice(ObjectNode invoiceJson) {
	    String invoiceId = invoiceJson.path("id").asText();
	    
	    JsonNode clientNode = invoiceJson.path("client");
	    String jib = clientNode.path("jib").asText("UNKNOWN_JIB");
	    String clientName = clientNode.path("name").asText("Nepoznat klijent");
	    
	    double totalBAM = invoiceJson.path("totalBAM").asDouble(0.0);

	    // Ažuriranje statistike klijenta u Redisu pod ključem client:{jib}
	    updateClientHashInRedis(jib, invoiceId, totalBAM);

	    // Slanje UDP Multicast notifikacije
	    sendMulticastNotification(invoiceId, clientName, totalBAM);
	}
	
	/**
	 * Ažurira Redis hash za klijenta.
	 * Povećava ukupan iznos i broj odobrenih faktura
	 * i čuva podatke o posljednjoj fakturi.
	 */
	private static void updateClientHashInRedis(String jib, String invoiceId, double totalBAM) {
		String redisKey = "client:" + jib;
		try (Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)){
			Map<String, String> currentHash = jedis.hgetAll(redisKey);
			
			double currentTotalBAM = 0.0;
			long currentCount = 0;
			
			if(currentHash.containsKey("totalBAM")) {
				currentTotalBAM = Double.parseDouble(currentHash.get("totalBAM"));
			}
			if (currentHash.containsKey("count")) {
                currentCount = Long.parseLong(currentHash.get("count"));
            }
			
			double newTotalBAM = currentTotalBAM + totalBAM;
            long newCount = currentCount + 1;
            
            Map<String, String> updatedData = new HashMap<>();
            updatedData.put("totalBAM", String.format("%.2f", newTotalBAM).replace(",", "."));
            updatedData.put("count", String.valueOf(newCount));
            updatedData.put("lastInvoiceId", invoiceId);
            updatedData.put("lastUpdated", Instant.now().toString());

            jedis.hmset(redisKey, updatedData);
            logger.info("Ažurirana statistika klijenta u Redisu: {} -> totalBAM: {}, count: {}", 
                    redisKey, newTotalBAM, newCount);
			
			
			
		}catch (Exception e) {
            logger.error("Greška pri ažuriranju hash zapisa klijenta u Redisu: {}", e.getMessage());
        }
	}
	
	/**
	 *  Šalje UDP multicast notifikaciju o odobrenoj fakturi.
	 */
	private static void sendMulticastNotification(String invoiceId, String clientName, double totalBAM) {
		try (DatagramSocket socket = new DatagramSocket()){
			InetAddress group = InetAddress.getByName(MULTICAST_IP);
			
			ObjectNode multicastJson = jsonMapper.createObjectNode();
			multicastJson.put("invoiceId", invoiceId);
            multicastJson.put("clientName", clientName);
            multicastJson.put("totalBAM", totalBAM);
            multicastJson.put("status", "APPROVED");
            multicastJson.put("timestamp", Instant.now().toString());
            
            byte[] buffer = jsonMapper.writeValueAsString(multicastJson).getBytes(StandardCharsets.UTF_8);
            DatagramPacket packet = new DatagramPacket(buffer,buffer.length, group, MULTICAST_PORT);
            
            socket.send(packet);
            logger.info("Poslata UDP multicast notifikacija na {}:{} za fakturu {}", 
                    MULTICAST_IP, MULTICAST_PORT, invoiceId);
		}catch (Exception e) {
            logger.error("Greška pri slanju UDP multicast notifikacije: {}", e.getMessage());
        }
	}
}
