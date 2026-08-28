package com.etf.mdp.enrichment;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalDate;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.time.LocalDate;

public class EnrichmentService {
    private static final Logger logger = LoggerFactory.getLogger(EnrichmentService.class);

    private static final String EXCHANGE_NAME = "invoices_exchange";
    private static final String RABBITMQ_HOST = "localhost";

    private static final String BINDING_KEY_VALIDATED = "invoices.validated";
    private static final String ROUTING_KEY_ENRICHED = "invoices.enriched";
    private static final String ROUTING_KEY_RETRY = "invoices.retry";
    private static final String ROUTING_KEY_FAILED = "invoices.failed";

    private static final String REDIS_HOST = "localhost";
    private static final int REDIS_PORT = 6379;
    private static final int CACHE_TTL_SECONDS = 3600; // 1 sat
    
    private static final int RETRY_DELAY_SECONDS = 10; // 10 sekundi cekanja 
    private static final int MAX_RETRIES = 3;
    
    private static final String VALIDATED_QUEUE = "enrichment_validated_queue";
    private static final String RETRY_QUEUE = "enrichment_retry_queue";

    private static final String API_URL = "https://open.er-api.com/v6/latest/BAM";

    private static final ObjectMapper jsonMapper = new ObjectMapper();
    private static final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    private static final ScheduledExecutorService retryScheduler = Executors.newScheduledThreadPool(4); 

    public static void main(String[] args) {
        try {
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost(RABBITMQ_HOST);

            Connection connection = factory.newConnection();
            Channel channel = connection.createChannel();

            channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC, true);
            
           // Red za novopristigle validirane fakture
            channel.queueDeclare(VALIDATED_QUEUE, true, false, false, null);
            channel.queueBind(VALIDATED_QUEUE, EXCHANGE_NAME, BINDING_KEY_VALIDATED);

            // Red za ponovne pokušaje (Retry Queue)
            channel.queueDeclare(RETRY_QUEUE, true, false, false, null);
            channel.queueBind(RETRY_QUEUE, EXCHANGE_NAME, ROUTING_KEY_RETRY);

            logger.info("Enrichment servis pokrenut. Sluša na redovima: '{}' i '{}'", VALIDATED_QUEUE, RETRY_QUEUE);
          
            // Listener 1: Obrada novih faktura sa invoices.validated
            Consumer validatedConsumer = new DefaultConsumer(channel) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                    String message = new String(body, "UTF-8");
                    logger.info("Primljena nova faktura sa topika: {}", envelope.getRoutingKey());
                    try {
                        processInvoiceMessage(channel, message);
                    } catch (Exception e) {
                        logger.error("Greška pri obradi nove fakture u Enrichment servisu: ", e);
                    }
                }
            };
            channel.basicConsume(VALIDATED_QUEUE, true, validatedConsumer);
            
            // Listener 2: Retry listener za konzumiranje sa invoices.retry
            Consumer retryConsumer = new DefaultConsumer(channel) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                    String message = new String(body, "UTF-8");
                    logger.info("Primljena faktura sa topika {}. Zakazujem ponovni pokušaj za {}s...", 
                            ROUTING_KEY_RETRY, RETRY_DELAY_SECONDS);

                    // Asinhrono odgođeno izvršavanje bez blokiranja konsumera
                    retryScheduler.schedule(() -> {
                        try {
                            handleRetryAttempt(channel, message);
                        } catch (Exception e) {
                            logger.error("Greška prilikom retry obrade: ", e);
                        }
                    }, RETRY_DELAY_SECONDS, TimeUnit.SECONDS);
                }
            };
            channel.basicConsume(RETRY_QUEUE, true, retryConsumer);
         
         

        } catch (Exception e) {
            logger.error("Kritična greška u Enrichment servisu: ", e);
        }
    }
        
    /**
     * Obrađuje validiranu fakturu, pronalazi kurs valute i
     * šalje obogaćenu fakturu na sljedeći topic ili retry.
     */
    private static void processInvoiceMessage(Channel channel, String jsonMessage) throws Exception {
        ObjectNode invoiceJson = (ObjectNode) jsonMapper.readTree(jsonMessage);
        
        // Dohvati valutu i datum
        String currency = invoiceJson.has("currency") ? invoiceJson.get("currency").asText().toUpperCase() : "BAM";
        String today = LocalDate.now().toString();
        
        // Racuna ukupan iznos
        double totalCurrency = calculateTotalFromItems(invoiceJson);
        
        // Trazi kurs u redis kesu
        Double rateInBam = getCachedRate(currency, today);
        String rateSource = "CACHE";
        
        // Trazi kurs iz rest api-ja
        if (rateInBam == null) {
            rateInBam = fetchRateFromApi(currency);
            if (rateInBam != null) {
                rateSource = "API";
                cacheRate(currency, today, rateInBam);
            }
        }

        // Ako API nije dostupan i nema keša u Redisu i slanje na invoices.retry
        if (rateInBam == null) {
            sendToRetryQueue(channel, invoiceJson, 0);
            return;
        }

        publishEnrichedInvoice(channel, invoiceJson, totalCurrency, rateInBam, rateSource);
    }
    
    /**
     * Izračunava ukupnu vrijednost svih stavki fakture.
     */
    private static double calculateTotalFromItems(ObjectNode invoiceJson) {
        double total = 0.0;
        if (invoiceJson.has("items") && invoiceJson.get("items").isArray()) {
            for (JsonNode item : invoiceJson.get("items")) {
                double qty = item.path("quantity").asDouble(0);
                double price = item.path("unitPrice").asDouble(0);
                total += qty * price;
            }
        }
        return total;
    }
    
    /**
     * Provjerava da li Redis već ima sačuvan kurs za određenu valutu i datum.
     * Ako ima, vrati ga. Ako nema, vrati null
     */
    private static Double getCachedRate(String currency, String date) {
    	if("BAM".equalsIgnoreCase(currency)) return 1.0;
    	
    	String redisKey = String.format("rate:%s:%s", currency, date);
    	try(Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)){
    		String cachedVal = jedis.get(redisKey);
    		if(cachedVal != null) {
    			return Double.parseDouble(cachedVal);
    		}
    	}catch (Exception e) {
            logger.warn("Greška pri čitanju iz Redis keša: {}", e.getMessage());
        }
        return null;
    }
    
    /**
     *  Čuva kurs valute u Redis kešu na određeni vremenski period.
     */ 
    private static void cacheRate(String currency, String date, double rate) {
    	if("BAM".equalsIgnoreCase(currency)) return;
    	String redisKey = String.format("rate:%s:%s", currency, date);
    	try(Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)){
    		jedis.setex(redisKey, CACHE_TTL_SECONDS, String.valueOf(rate));
    	}catch(Exception e) {
    		logger.warn("Greška pri upisivanju u Redis keš: {}", e.getMessage());
    	}
    }
    
    /**
     * Dohvata kurs zadate valute prema BAM valuti putem REST API-ja.
     */
    private static Double fetchRateFromApi(String currency) {
    	if ("BAM".equalsIgnoreCase(currency)) return 1.0;
    	try {
    		HttpRequest request = HttpRequest.newBuilder().uri(URI.create(API_URL)).GET().build();
    		HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
    		
    		if(response.statusCode() == 200) {
    			JsonNode root = jsonMapper.readTree(response.body());
    			JsonNode ratesNode = root.path("rates");
    			
    			if(ratesNode.has(currency)) {
    			    double rateForCurrencyInBAMBase = ratesNode.get(currency).asDouble();
    			    return 1.0 / rateForCurrencyInBAMBase;
    			}
    		}
    		
    	}catch (Exception e) {
            logger.error("Neuspješan poziv REST API-ja za kurs: {}", e.getMessage());
        }
        return null;
    }
    /**
     * Kurs trenutno nije dostupan faktura se šalje na invoices.retry i zapiše broj pokušaja
     */
    private static void sendToRetryQueue(Channel channel, ObjectNode invoiceJson, int retryCount) throws Exception {
    	invoiceJson.put("retryCount", retryCount);
    	
    	String retryPayload = jsonMapper.writeValueAsString(invoiceJson);
    	synchronized (channel) {
    		channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY_RETRY, null, retryPayload.getBytes("UTF-8"));
		}
    	logger.warn("Kurs nije dostupan. Faktura {} preusmjerena na '{}' (retryCount: {})", 
                invoiceJson.path("id").asText(), ROUTING_KEY_RETRY, retryCount);
    }
    
    /**
      * Mijenja fakturu izračunavanjem ukupnog iznosa u BAM,
      * dodaje izvor kursa i šalje je na  invoices.enriched.
     */
    private static void publishEnrichedInvoice(Channel channel, ObjectNode invoiceJson, double totalCurrency, double rateInBam, String rateSource) throws Exception {
        double totalBAM = totalCurrency * rateInBam;
        invoiceJson.put("totalBAM", Math.round(totalBAM * 100.0) / 100.0);
        invoiceJson.put("rateSource", rateSource);

        String enrichedJson = jsonMapper.writeValueAsString(invoiceJson);
        synchronized (channel) {
            channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY_ENRICHED, null, enrichedJson.getBytes("UTF-8"));
        }

        logger.info("Faktura {} uspješno obogaćena (totalBAM: {}, rateSource: {}) i poslana na '{}'", 
                invoiceJson.path("id").asText(), invoiceJson.get("totalBAM").asDouble(), rateSource, ROUTING_KEY_ENRICHED);
    }
    
    /**
     * Ponovo pokušava dohvatiti kurs za fakturu.
	 * Ako kurs nije dostupan nakon maksimalnog broja pokušaja,
	 * faktura se šalje na invoices.failed
     */
    private static void handleRetryAttempt(Channel channel, String jsonMessage) throws Exception {
    	ObjectNode invoiceJson = (ObjectNode) jsonMapper.readTree(jsonMessage);
    	
    	String currency = invoiceJson.has("currency") ? invoiceJson.get("currency").asText().toUpperCase() : "BAM";
        String today = LocalDate.now().toString();
        int retryCount = invoiceJson.has("retryCount") ? invoiceJson.get("retryCount").asInt() : 0;
        
        double totalCurrency = calculateTotalFromItems(invoiceJson);
        
        logger.info("Pokušaj dohvatanja kursa za fakturu {} (Pokušaj br: {})", 
                invoiceJson.path("id").asText(), retryCount + 1);
        
        Double rateInBam = getCachedRate(currency, today);
        String rateSource = "CACHE";
        
        if (rateInBam == null) {
            rateInBam = fetchRateFromApi(currency);
            if (rateInBam != null) {
                rateSource = "API";
                cacheRate(currency, today, rateInBam);
            }
        }
        
        if (rateInBam != null) {
            // Uspjeh: skida se sa retry i šalje na invoices.enriched
            publishEnrichedInvoice(channel, invoiceJson, totalCurrency, rateInBam, rateSource);
        } else {
            int newRetryCount = retryCount + 1;
            if (newRetryCount >= MAX_RETRIES) {
                // Neuspjeh i retryCount >= 3: šalje se na invoices.failed
                invoiceJson.put("retryCount", newRetryCount);
                invoiceJson.put("failureReason", "RATE_UNAVAILABLE");
                
                String failedPayload = jsonMapper.writeValueAsString(invoiceJson);
                synchronized (channel) {
                    channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY_FAILED, null, failedPayload.getBytes("UTF-8"));
                }
                logger.error("Faktura {} NIJE obradjena nakon {} pokušaja. Poslata na '{}' sa razlogom RATE_UNAVAILABLE",
                        invoiceJson.path("id").asText(), newRetryCount, ROUTING_KEY_FAILED);
            } else {
                // Neuspjeh i retryCount < 3:  vraća se na invoices.retry
                sendToRetryQueue(channel, invoiceJson, newRetryCount);
            }
        }
        
    }
}

 