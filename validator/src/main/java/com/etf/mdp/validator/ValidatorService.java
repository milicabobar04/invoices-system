package com.etf.mdp.validator;

import com.etf.mdp.common.Invoice;
import com.etf.mdp.common.InvoiceClient;
import com.etf.mdp.common.InvoiceItem;
import com.etf.mdp.common.InvoiceValidator;
import com.etf.mdp.common.ValidationResult;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

public class ValidatorService implements InvoiceValidator {
	private static final Logger logger = LoggerFactory.getLogger(ValidatorService.class);
	public static final int PORT = 1099;
	
	private static InvoiceValidator stub;
	
	public ValidatorService() throws RemoteException {}
	
	/**
	 * Validira primljenu fakturu provjeravajući njena osnovna polja,
	 * podatke o klijentu i stavke fakture.
	 */
	@Override
	public ValidationResult validate(Invoice invoice) throws RemoteException {
		logger.info("Primljen zahtjev za RMI validaciju fakture...");
		List<String> errors = new ArrayList<>();
		
		if(invoice == null) {
			errors.add("Faktura je null.");
            return new ValidationResult(false, errors, getCurrentTimestamp());
		}
		
		// Provjera osnovnih polja fakture
		if (invoice.getId() == null || invoice.getId().trim().isEmpty()) {
            errors.add("ID fakture nedostaje ili je prazan.");
        }
        if (invoice.getDate() == null || invoice.getDate().trim().isEmpty()) {
            errors.add("Datum fakture nedostaje.");
        }
        if (invoice.getCurrency() == null || invoice.getCurrency().trim().isEmpty()) {
            errors.add("Valuta nedostaje.");
        }
        
        // Provjera podataka o klijentu
        if (invoice.getClient() == null) {
            errors.add("Podaci o klijentu nedostaju.");
        } else {
            InvoiceClient client = invoice.getClient();
            if (client.getName() == null || client.getName().trim().isEmpty()) {
                errors.add("Naziv klijenta nedostaje.");
            }
            if (client.getJib() == null || !client.getJib().matches("\\d{13}")) {
                errors.add("JIB klijenta mora sadržavati tačno 13 cifara (trenutno: " + client.getJib() + ").");
            }
            if (client.getEmail() == null || !client.getEmail().contains("@")) {
                errors.add("Neispravan format e-mail adrese klijenta.");
            }
        }
        
        // Provjera stavki fakture
        if (invoice.getItems() == null || invoice.getItems().isEmpty()) {
            errors.add("Faktura mora sadržavati barem jednu stavku.");
        } else {
            for (int i = 0; i < invoice.getItems().size(); i++) {
                InvoiceItem item = invoice.getItems().get(i);
                if (item.getDescription() == null || item.getDescription().trim().isEmpty()) {
                    errors.add("Stavka #" + (i + 1) + " nema opis.");
                }
                if (item.getQuantity() <= 0) {
                    errors.add("Stavka #" + (i + 1) + " mora imati količinu veću od 0.");
                }
                if (item.getUnitPrice() <= 0) {
                    errors.add("Stavka #" + (i + 1) + " mora imati cijenu veću od 0.");
                }
            }
        }
        
        boolean isValid = errors.isEmpty();
        String timestamp = getCurrentTimestamp();
        
        if(isValid) {
        	logger.info("Faktura {} je USPJEŠNO validirana.", invoice.getId());
        }else {
            logger.warn("Faktura {} NIJE VALIDNA. Greške: {}", invoice.getId(), errors);
        }
        
        return new ValidationResult(isValid, errors, timestamp);
		
	}
	
	/**
	 * Generiše trenutno vrijeme u ISO-8601 formatu.
	 */
	private String getCurrentTimestamp() {
        return LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
    }
	
	public static void main(String[] args) {
		try {
			ValidatorService server = new ValidatorService();
			stub = (InvoiceValidator) UnicastRemoteObject.exportObject(server, 0);
			
			Registry registry = LocateRegistry.createRegistry(PORT);
			registry.rebind("InvoiceValidator", stub);
			
			logger.info("Validator RMI Server pokrenut na portu {}.", PORT);
            System.out.println("Validator Server started.");
		}catch (Exception ex) {
            logger.error("Greška pri pokretanju RMI servera: ", ex);
            ex.printStackTrace();
        }
    }
	
}
