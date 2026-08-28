package com.etf.mdp.rest.services;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import redis.clients.jedis.Jedis;

import java.util.ArrayList;
import java.util.Map;
import java.util.Set;

public class InvoiceService {
	private static final String REDIS_HOST = "localhost";
    private static final int REDIS_PORT = 6379;
    private static final ObjectMapper jsonMapper = new ObjectMapper();
    
    
    /**
	 * Dohvata sve fakture sačuvane u Redis-u.
	 * Opciono filtrira fakture prema statusu.
     */
    public static ArrayList<ObjectNode> getAllInvoices(String statusFilter) {
    	ArrayList<ObjectNode> list = new ArrayList<ObjectNode>();
    	try (Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)){
    		Set<String> keys = jedis.keys("invoice:*");
    		for(String key : keys) {
    			String jsonString = jedis.get(key);
    			if(jsonString != null) {
    				ObjectNode node = (ObjectNode) jsonMapper.readTree(jsonString);
    				if(statusFilter == null || matchesStatus(node, statusFilter)) {
    					list.add(node);
    				}
    			}
    		}
    	}catch (Exception e) {
            e.printStackTrace();
        }
        return list;
    }
    
    /**
     * Dohvata fakturu iz Redis-a na osnovu njenog ID-ja.
     */
    public static ObjectNode getInvoiceById(String id) {
    	try(Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)){
    		String jsonStr = jedis.get("invoice:" + id);
            if (jsonStr != null) {
                return (ObjectNode) jsonMapper.readTree(jsonStr);
            }
    	}catch (Exception e) {
            e.printStackTrace();
        }
        return null;
    }
    
    /**
     * Dohvata statistiku određenog klijenta iz Redis hash-a.
     */
    public static ObjectNode getClientSummary(String jib) {
    	try(Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)){
    		Map<String, String> clientData = jedis.hgetAll("client:" + jib);
    		if(clientData != null && !clientData.isEmpty()) {
    			ObjectNode summary = jsonMapper.createObjectNode();
                summary.put("jib", jib);
                summary.put("totalBAM", Double.parseDouble(clientData.getOrDefault("totalBAM", "0.0")));
                summary.put("count", Long.parseLong(clientData.getOrDefault("count", "0")));
                summary.put("lastInvoiceId", clientData.getOrDefault("lastInvoiceId", "N/A"));
                summary.put("lastUpdated", clientData.getOrDefault("lastUpdated", "N/A"));
                return summary;
    		}
    	}catch (Exception e) {
            e.printStackTrace();
        }
        return null;
    }
    
    /**
     *Izračunava ukupnu statistiku svih faktura sačuvanih u Redis-u.
	 * Računa ukupan broj faktura, ukupan iznos u BAM,
	 * prosječan iznos fakture i broj faktura koje čekaju odobrenje.
     */
    public static ObjectNode getStats() {
    	try (Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)) {
           Set<String> keys = jedis.keys("invoice:*");
           int totalInvoices = 0;
           double totalBAM = 0.0;
           int pendingCount = 0;
           
           for(String key: keys) {
        	   String jsonStr = jedis.get(key);
        	   if(jsonStr != null) {
        		   JsonNode node = jsonMapper.readTree(jsonStr);
        		   totalInvoices++;
        		   totalBAM += node.path("totalBAM").asDouble(0.0);
        		   
        		   if ("PENDING_APPROVAL".equalsIgnoreCase(node.path("approvalStatus").asText())) {
                       pendingCount++;
                   }
        	   }
           }
           double avgAmount = totalInvoices > 0 ? (totalBAM / totalInvoices) : 0.0;

           ObjectNode stats = jsonMapper.createObjectNode();
           stats.put("totalInvoices", totalInvoices);
           stats.put("totalBAM", Math.round(totalBAM * 100.0) / 100.0);
           stats.put("averageAmount", Math.round(avgAmount * 100.0) / 100.0);
           stats.put("pendingCount", pendingCount);
           return stats;
        } catch (Exception e) {
            e.printStackTrace();
        }
        return null;
    }
    
    /**
     * Provjerava da li faktura odgovara zadatom statusu.
     */
    private static boolean matchesStatus(JsonNode node, String statusParam) {
        String approvalStatus = node.path("approvalStatus").asText("").toLowerCase();
        String failureReason = node.path("failureReason").asText("").toLowerCase();

        switch (statusParam.toLowerCase()) {
            case "approved":
                return approvalStatus.contains("approved");
            case "rejected":
                return "rejected".equals(approvalStatus);
            case "pending":
                return "pending_approval".equals(approvalStatus);
            case "failed":
                return !failureReason.isEmpty();
            default:
                return false;
        }
    }
}
