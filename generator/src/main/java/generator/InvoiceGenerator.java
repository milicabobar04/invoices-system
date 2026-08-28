package generator;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.util.Locale;
import java.util.Random;

public class InvoiceGenerator {

    private static final Random random = new Random();

    private static final String[] CLIENT_NAMES = {
            "ABC Solutions", "TechnoSoft", "Digital Systems", "Smart Solutions",
            "IT Experts", "Code Masters", "Data Solutions", "Web Design Pro",
            "Software House", "Net Systems"
    };

    private static final String[] CURRENCIES = {"BAM", "EUR", "USD", "CHF", "GBP"};

    private static final String[] DESCRIPTIONS = {
            "Software development", "Database maintenance", "Web development",
            "Technical support", "System administration", "Software testing",
            "IT consulting", "Server maintenance", "Network configuration", "Application development"
    };

    public static void main(String[] args) {
        File directory = new File("/home/korisnik/mdp-projektni-zadatak/invoices-system/invoices/inbox");
        if (!directory.exists()) {
            directory.mkdirs();
        }

        int totalInvoices = 200;
        int validInvoicesCount = 180;

        for (int i = 1; i <= totalInvoices; i++) {
            String id = String.format("INV-2026-%03d", i);
            String xml = (i <= validInvoicesCount) 
                    ? generateValidInvoice(id) 
                    : generateInvalidInvoice(id, i - validInvoicesCount);

            File file = new File(directory, id + ".xml");
            try (FileWriter writer = new FileWriter(file)) {
                writer.write(xml);
            } catch (IOException e) {
                e.printStackTrace();
            }
        }

        System.out.println("Generisano " + totalInvoices + " faktura na lokaciji: " + directory.getAbsolutePath());
    }

    private static String generateValidInvoice(String id) {
        String clientName = CLIENT_NAMES[random.nextInt(CLIENT_NAMES.length)];
        String jib = generateJIB();
        String email = generateEmail(clientName);
        String date = String.format("2026-%02d-%02d", random.nextInt(12) + 1, random.nextInt(28) + 1);
        String currency = CURRENCIES[random.nextInt(CURRENCIES.length)];

        int numberOfItems = random.nextInt(3) + 1;
        StringBuilder items = new StringBuilder();

        for (int i = 0; i < numberOfItems; i++) {
            int quantity = random.nextInt(10) + 1;
            double unitPrice = 20 + random.nextInt(481);

            items.append(String.format(Locale.US, """
                    <item>
                        <description>%s</description>
                        <quantity>%d</quantity>
                        <unitPrice>%.2f</unitPrice>
                    </item>
                    """,
                    DESCRIPTIONS[random.nextInt(DESCRIPTIONS.length)],
                    quantity,
                    unitPrice
            ));
        }

        return String.format(Locale.US, """
                <invoice>
                    <id>%s</id>
                    <client>
                        <name>%s</name>
                        <jib>%s</jib>
                        <email>%s</email>
                    </client>
                    <date>%s</date>
                    <currency>%s</currency>
                    <items>
                %s    </items>
                </invoice>
                """, id, clientName, jib, email, date, currency, items);
    }

    private static String generateInvalidInvoice(String id, int errorType) {
        return switch (errorType % 10) {
            case 1 -> generateCustomInvoice(id, "Invalid JIB Co", "12345", "test@company.com", "2026-06-10", "EUR", 2, 100);
            case 2 -> generateCustomInvoice(id, "Invalid Email Co", generateJIB(), "invalid-email", "2026-06-10", "EUR", 2, 100);
            case 3 -> generateCustomInvoice(id, "Negative Qty Co", generateJIB(), "test@company.com", "2026-06-10", "EUR", -5, 100);
            case 4 -> generateCustomInvoice(id, "Zero Price Co", generateJIB(), "test@company.com", "2026-06-10", "EUR", 5, 0);
            case 5 -> generateCustomInvoice(id, "Bad Currency Co", generateJIB(), "test@company.com", "2026-06-10", "XYZ", 2, 100);
            case 6 -> generateCustomInvoice(id, "Future Date Co", generateJIB(), "test@company.com", "2030-12-01", "EUR", 2, 100);
            case 7 -> generateCustomInvoice(id, "Huge Total Co", generateJIB(), "test@company.com", "2026-06-10", "EUR", 1000, 2000);
            case 8 -> """
                    <invoice>
                        <id>%s</id>
                        <client>
                            <name>No Items Co</name>
                            <jib>1234567890123</jib>
                            <email>test@company.com</email>
                        </client>
                        <date>2026-06-10</date>
                        <currency>EUR</currency>
                        <items></items>
                    </invoice>
                    """.formatted(id);
            case 9 -> generateCustomInvoice(id, "Multi Error Co", "123", "wrong-email", "2026-06-10", "EUR", 2, 100);
            default -> generateCustomInvoice(id, "Zero Total Co", generateJIB(), "test@company.com", "2026-06-10", "EUR", 1, 0);
        };
    }

    private static String generateCustomInvoice(String id, String clientName, String jib, String email, String date, String currency, int quantity, double price) {
        return String.format(Locale.US, """
                <invoice>
                    <id>%s</id>
                    <client>
                        <name>%s</name>
                        <jib>%s</jib>
                        <email>%s</email>
                    </client>
                    <date>%s</date>
                    <currency>%s</currency>
                    <items>
                        <item>
                            <description>Test Item</description>
                            <quantity>%d</quantity>
                            <unitPrice>%.2f</unitPrice>
                        </item>
                    </items>
                </invoice>
                """, id, clientName, jib, email, date, currency, quantity, price);
    }

    private static String generateJIB() {
        StringBuilder jib = new StringBuilder();
        for (int i = 0; i < 13; i++) jib.append(random.nextInt(10));
        return jib.toString();
    }

    private static String generateEmail(String clientName) {
        return "racuni@" + clientName.toLowerCase().replace(" ", "") + ".com";
    }
}