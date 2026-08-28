package com.etf.mdp.approval;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.*;

import javax.swing.*;
import java.awt.*;
import java.awt.event.WindowAdapter; 
import java.awt.event.WindowEvent;  
import java.io.IOException;

public class ApprovalClientGUI extends JFrame {
    
	// RabbitMQ podešavanja
    private static final String EXCHANGE_NAME = "invoices_exchange";
    private static final String RABBITMQ_HOST = "localhost";
    private static final String BINDING_KEY_PENDING = "invoices.pending_approval";
    private static final String ROUTING_KEY_APPROVED = "invoices.approved";
    private static final String ROUTING_KEY_REJECTED = "invoices.rejected";
    private static final String QUEUE_GUI_PENDING = "approval_gui_pending_queue";

    private static final ObjectMapper jsonMapper = new ObjectMapper();
    
    // RabbitMQ resursi
    private Connection connection; 
    private Channel channel;
    
    // Trenutna faktura i njen delivery tag
    private ObjectNode currentInvoice;
    private long currentDeliveryTag = -1;

    private JTextArea txtInvoiceDetails;
    private JTextField txtRejectReason;
    private JButton btnApprove;
    private JButton btnReject;
    private JLabel lblStatus;
    
    /** 
     * Kreira i inicijalizuje Approval GUI. 
     */
    public ApprovalClientGUI() {
        setTitle("Approval Service - Klijent za odobravanje faktura");
        setSize(550, 450);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setLocationRelativeTo(null);

        initUI();
        initRabbitMQ();

        // Zatvaranje RabbitMQ resursa pri gašenju prozora
        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosing(WindowEvent e) {
                try {
                    if (channel != null && channel.isOpen()) channel.close();
                    if (connection != null && connection.isOpen()) connection.close();
                } catch (Exception ex) {
                    ex.printStackTrace();
                }
            }
        });
    }
    
    /**
     * * Kreira GUI komponente i povezuje dugmad sa akcijama.
     */
    private void initUI() {
    	// Glavni panel
        JPanel mainPanel = new JPanel(new BorderLayout(10, 10));
        mainPanel.setBorder(BorderFactory.createEmptyBorder(10, 10, 10, 10));
        
        // Prikaz podataka o fakturi
        txtInvoiceDetails = new JTextArea();
        txtInvoiceDetails.setEditable(false);
        txtInvoiceDetails.setFont(new Font("Monospaced", Font.PLAIN, 12));
        mainPanel.add(new JScrollPane(txtInvoiceDetails), BorderLayout.CENTER);
        
        // Donji panel
        JPanel bottomPanel = new JPanel(new GridLayout(3, 1, 5, 5));
        
        // Polje za unos razloga odbijanja
        JPanel reasonPanel = new JPanel(new BorderLayout(5, 5));
        reasonPanel.add(new JLabel("Razlog odbijanja:"), BorderLayout.WEST);
        txtRejectReason = new JTextField();
        reasonPanel.add(txtRejectReason, BorderLayout.CENTER);
        
        // Dugmad za odobravanje i odbijanje
        JPanel buttonPanel = new JPanel(new FlowLayout(FlowLayout.RIGHT));
        btnApprove = new JButton("Odobri");
        btnApprove.setBackground(new Color(46, 139, 87));
        btnApprove.setForeground(Color.WHITE);
        btnApprove.setEnabled(false);
        
        btnReject = new JButton("Odbij");
        btnReject.setBackground(new Color(178, 34, 34));
        btnReject.setForeground(Color.WHITE);
        btnReject.setEnabled(false);

        buttonPanel.add(btnApprove);
        buttonPanel.add(btnReject);
        
        // Statusna poruka
        lblStatus = new JLabel("Čekam nove zahtjeve za odobrenje...", JLabel.CENTER);

        bottomPanel.add(reasonPanel);
        bottomPanel.add(buttonPanel);
        bottomPanel.add(lblStatus);

        mainPanel.add(bottomPanel, BorderLayout.SOUTH);
        add(mainPanel);
        
        // Akcije dugmadi
        btnApprove.addActionListener(e -> handleDecision(true));
        btnReject.addActionListener(e -> handleDecision(false));    
    }
    
    /**
     * Povezuje GUI sa RabbitMQ brokerom i pokreće consumer.
     */
    private void initRabbitMQ() {
        new Thread(() -> {
            try {
                ConnectionFactory factory = new ConnectionFactory();
                factory.setHost(RABBITMQ_HOST);
                factory.setAutomaticRecoveryEnabled(true);

                connection = factory.newConnection();
                channel = connection.createChannel();
                
                channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.TOPIC, true);
                channel.queueDeclare(QUEUE_GUI_PENDING, true, false, false, null);
                channel.queueBind(QUEUE_GUI_PENDING, EXCHANGE_NAME, BINDING_KEY_PENDING);
                
                channel.basicQos(1); // prima se samo jedna poruka odjednom
                
                Consumer consumer = new DefaultConsumer(channel) {
                    @Override
                    public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                        String message = new String(body, "UTF-8");
                        try {
                            ObjectNode node = (ObjectNode) jsonMapper.readTree(message);
                            SwingUtilities.invokeLater(() -> displayInvoice(node, envelope.getDeliveryTag()));
                        } catch (Exception e) {
                            e.printStackTrace();
                        }
                    }
                };

                channel.basicConsume(QUEUE_GUI_PENDING, false, consumer);
            } catch (Exception e) {
                SwingUtilities.invokeLater(() -> lblStatus.setText("Greška pri povezivanju na RabbitMQ!"));
            }
        }).start();
    }
    
    /**
     * Prikazuje primljenu fakturu u GUI-ju.
     */
    private void displayInvoice(ObjectNode invoice, long deliveryTag) { 
        this.currentInvoice = invoice;
        this.currentDeliveryTag = deliveryTag;

        StringBuilder sb = new StringBuilder();
        sb.append("===== ZAHTJEV ZA ODOBRENJE FAKTURE =====\n");
        sb.append("ID: ").append(invoice.path("id").asText()).append("\n");
        
        String clientName = invoice.has("client") ? invoice.path("client").path("name").asText() : invoice.path("buyer").asText("N/A");
        sb.append("Klijent: ").append(clientName).append("\n");
        sb.append("Valuta: ").append(invoice.path("currency").asText()).append("\n");
        sb.append("Iznos u BAM: ").append(invoice.path("totalBAM").asDouble()).append(" BAM\n");
        sb.append("Izvor kursa: ").append(invoice.path("rateSource").asText("N/A")).append("\n");
        sb.append("----------------------------------------\n");
        sb.append("STAVKE:\n");

        if (invoice.has("items") && invoice.get("items").isArray()) {
            invoice.get("items").forEach(item -> {
                sb.append(" - ").append(item.path("description").asText())
                  .append(" | Količina: ").append(item.path("quantity").asDouble())
                  .append(" | Cijena: ").append(item.path("unitPrice").asDouble()).append("\n");
            });
        }

        txtInvoiceDetails.setText(sb.toString());
        txtRejectReason.setText("");
        btnApprove.setEnabled(true);
        btnReject.setEnabled(true);
        lblStatus.setText("Stigao novi zahtjev! Donosite odluku.");
    }
    
    /** 
     * Obrađuje odluku korisnika o fakturi. * 
     * @param approved true ako je faktura odobrena, 
     * false ako je odbijena 
     */
    private void handleDecision(boolean approved) {
        if (currentInvoice == null || channel == null || currentDeliveryTag == -1) return;
        
        try {
            if (approved) {
                currentInvoice.put("approvalStatus", "MANUALLY_APPROVED");
                String payload = jsonMapper.writeValueAsString(currentInvoice);
                synchronized (channel) { 
                    channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY_APPROVED, null, payload.getBytes("UTF-8"));
                }
                lblStatus.setText("Faktura " + currentInvoice.path("id").asText() + " je ODOBRENA!");
            } else {
                String reason = txtRejectReason.getText().trim();
                if (reason.isEmpty()) {
                    JOptionPane.showMessageDialog(this, "Morate unijeti razlog odbijanja!", "Greška", JOptionPane.ERROR_MESSAGE);
                    return;
                }
                currentInvoice.put("approvalStatus", "REJECTED");
                currentInvoice.put("rejectionReason", reason);
                String payload = jsonMapper.writeValueAsString(currentInvoice);
                synchronized (channel) {
                    channel.basicPublish(EXCHANGE_NAME, ROUTING_KEY_REJECTED, null, payload.getBytes("UTF-8"));
                }
                lblStatus.setText("Faktura " + currentInvoice.path("id").asText() + " je ODBIJENA!");
            }

            channel.basicAck(currentDeliveryTag, false); // zavrsena obrada moze se ukloniti iz reda

            currentInvoice = null;
            currentDeliveryTag = -1; 
            txtInvoiceDetails.setText("");
            txtRejectReason.setText("");
            btnApprove.setEnabled(false);
            btnReject.setEnabled(false);
        } catch (Exception e) {
            JOptionPane.showMessageDialog(this, "Greška pri slanju odluke: " + e.getMessage(), "Greška", JOptionPane.ERROR_MESSAGE);
        }
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> new ApprovalClientGUI().setVisible(true));
    }
}