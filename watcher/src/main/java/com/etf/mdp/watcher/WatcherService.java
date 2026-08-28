package com.etf.mdp.watcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.net.Socket;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class WatcherService {
	private static final Logger logger = LoggerFactory.getLogger(WatcherService.class);
	
	private static final String INBOX_DIR = "../invoices/inbox";
	private static final String PROCESSED_DIR = "../invoices/processed";
    
    private static final String PARSER_HOST = "localhost";
    private static final int PARSER_PORT = 9000;
    
    private static final ExecutorService executor = Executors.newFixedThreadPool(10);   
    
    public static void main(String[] args) {
        try {
            setupDirectories();
            WatchService watchService = FileSystems.getDefault().newWatchService();
            Path inboxPath = Paths.get(INBOX_DIR);
            
            System.out.println("INBOX apsolutna putanja: " + inboxPath.toAbsolutePath());
            
            
            inboxPath.register(watchService, StandardWatchEventKinds.ENTRY_CREATE);
            logger.info("Watcher servis pokrenut. Prati folder: {}", INBOX_DIR);

            while (true) {
                WatchKey key = watchService.take();
                for (WatchEvent<?> event : key.pollEvents()) {
                    if (event.kind() == StandardWatchEventKinds.ENTRY_CREATE) {
                        Path newFilePath = inboxPath.resolve((Path) event.context());
                        String fileName = newFilePath.getFileName().toString();
                        
                        if (fileName.endsWith(".xml") && !fileName.startsWith(".")) {
                            logger.info("Detektovan novi XML fajl: {}", fileName);
                            executor.submit(() -> processFile(newFilePath));
                        }
                    }
                }
                
                boolean valid = key.reset();
                if (!valid) {
                    logger.warn("WatchKey više nije validan. Izlazak iz petlje.");
                    break;
                }
            }
        } catch (Exception e) {
            logger.error("Greška u Watcher servisu: ", e);
        }
    }
    /** 
     * Obrađuje jedan XML fajl i šalje ga Parser servisu i premjesta u odgovarajuci folder
     */
    private static void processFile(Path filePath) {
    	if (!Files.exists(filePath)) {
            return; 
        }
    	try {
    		Thread.sleep(500);
    		
    		byte[] fileContent = Files.readAllBytes(filePath);
    		byte[] hash = calculateSHA256(fileContent);
    		
    		boolean success = sendToParser(fileContent, hash);
    		
    		if(success) {
    			Path targetPath = Paths.get(PROCESSED_DIR, filePath.getFileName().toString());
    			Files.move(filePath, targetPath, StandardCopyOption.REPLACE_EXISTING);
    			logger.info("Fajl uspješno obrađen i premješten u: {}", targetPath);
    		}else {
    			logger.error("Greška pri slanju fajla {}. Fajl ostaje u inboxu.", filePath.getFileName());
    		}
    		
    	}catch (Exception e) {
            logger.error("Greška prilikom obrade fajla {}: {}", filePath.getFileName(), e.getMessage());
        }
    }
    /** 
     * Šalje XML sadržaj i SHA-256 hash Parser servisu.
     */
    private static boolean sendToParser(byte[] payload, byte[] hash) {
    	try(Socket socket = new Socket(PARSER_HOST, PARSER_PORT);
    		DataOutputStream dos = new DataOutputStream(socket.getOutputStream());
    		BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))){
    		
    		logger.info("Slanje podatke Parser servisu (Veličina: {} bajtova)", payload.length);
    		
    		dos.writeInt(payload.length);
    		dos.write(payload);
    		dos.write(hash);
    		
    		dos.flush();
    		
    		String ack = in.readLine();
            if (ack != null && ack.startsWith("ACK")) {
                logger.info("Primljen ACK od Parser servisa: {}", ack);
                return true;
            }
    	}catch (IOException e) {
            logger.error("Nije moguće povezivanje sa Parser servisom: {}", e.getMessage());
        }
        return false;
    }
    /**
      * Računa SHA-256 hash datih podataka.
      */
    
    private static byte[] calculateSHA256(byte[] data) throws Exception{
    	MessageDigest digest = MessageDigest.getInstance("SHA-256");
    	return digest.digest(data);
    }
    /** 
     * Kreira inbox i processed foldere ako ne postoje. 
     */
    private static void setupDirectories() throws IOException {
    	Files.createDirectories(Paths.get(INBOX_DIR));
    	Files.createDirectories(Paths.get(PROCESSED_DIR));
    	
    }
}
