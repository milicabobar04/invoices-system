package com.etf.mdp.approval;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class ApprovalService {
    private static final Logger logger = LoggerFactory.getLogger(ApprovalService.class);

    private static final String EXCHANGE_NAME = "invoices_exchange";
    private static final String RABBITMQ_HOST = "localhost";

    private static final String BINDING_KEY_ENRICHED = "invoices.enriched";
    private static final String ROUTING_KEY_APPROVED = "invoices.approved";
    private static final String ROUTING_KEY_PENDING = "invoices.pending_approval";

    private static final String QUEUE_ENRICHED = "approval_enriched_queue";
    private static final ObjectMapper jsonMapper = new ObjectMapper();

    public static void main(String[] args) {
        try {
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost(RABBITMQ_HOST);

            Connection connection = factory.newConnection();
            Channel channel = connection.createChannel();

            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC, true);

            channel.queueDeclare(QUEUE_ENRICHED, true, false, false, null);
            channel.queueBind(QUEUE_ENRICHED, EXCHANGE_NAME, BINDING_KEY_ENRICHED);

            logger.info("Approval servis pokrenut. Sluša na redu: '{}'", QUEUE_ENRICHED);

            Consumer consumer = new DefaultConsumer(channel) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                    String message = new String(body, "UTF-8");
                    try {
                        processInvoice(channel, message);
                    } catch (Exception e) {
                        logger.error("Greška pri obradi fakture u Approval servisu: ", e);
                    }
                }
            };

            channel.basicConsume(QUEUE_ENRICHED, true, consumer);

        } catch (Exception e) {
            logger.error("Kritična greška u Approval servisu: ", e);
        }
    }
    
    /**
	 * Obrađuje fakturu i određuje da li se
     * automatski odobrava ili zahtijeva ručno odobrenje.
	 */
    private static void processInvoice(Channel channel, String jsonMessage) throws Exception {
        ObjectNode invoiceJson = (ObjectNode) jsonMapper.readTree(jsonMessage);
        double totalBAM = invoiceJson.has("totalBAM") ? invoiceJson.get("totalBAM").asDouble() : 0.0;
        String invoiceId = invoiceJson.path("id").asText();

        if (totalBAM <= 100.0) {
            // Automatsko odobravanje
            invoiceJson.put("approvalStatus", "AUTOMATICALLY_APPROVED");
            String payload = jsonMapper.writeValueAsString(invoiceJson);
            
            channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY_APPROVED, null, payload.getBytes("UTF-8"));
            logger.info("Faktura {} (Iznos: {} BAM) AUTOMATSKI ODOBRENA -> Poslata na '{}'", 
                    invoiceId, totalBAM, ROUTING_KEY_APPROVED);
        } else {
            // Zahtijeva ručno odobrenje preko GUI-ja
            invoiceJson.put("approvalStatus", "PENDING_APPROVAL");
            String payload = jsonMapper.writeValueAsString(invoiceJson);
            
            channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY_PENDING, null, payload.getBytes("UTF-8"));
            logger.info("Faktura {} (Iznos: {} BAM) zahtijeva odobrenje -> Poslata na '{}'", 
                    invoiceId, totalBAM, ROUTING_KEY_PENDING);
        }
    }
}
