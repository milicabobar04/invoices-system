package com.etf.mdp.monitor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import javax.swing.*;
import javax.swing.table.DefaultTableModel;
import java.awt.*;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.nio.charset.StandardCharsets;
public class MonitorClientGUI  extends JFrame{
	private static final String MULTICAST_IP = "239.0.0.1";
    private static final int MULTICAST_PORT = 4446;
    private static final ObjectMapper jsonMapper = new ObjectMapper();

    private JTable table; 					// tabela primljenih faktura
    private DefaultTableModel tableModel;   // model za podatke iz tabele
    private JLabel lblStatus;	     		// prikaz statusa multicast konekcije
    
    /**
     * Kreira i inicijalizuje Monitor GUI.
     */
    public MonitorClientGUI() {

        setTitle("Monitor Klijent - UDP Multicast Notifikacije");
        setSize(750, 400);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setLocationRelativeTo(null);
        initUI();
        startMulticastListener();
    }
    
    /**
     * Kreira i raspoređuje GUI komponente.
     */
    private void initUI() {
    	// Glavni panel
    	JPanel mainPanel = new JPanel(new BorderLayout(10, 10));
        mainPanel.setBorder(BorderFactory.createEmptyBorder(10, 10, 10, 10));
        
        // Tabela
        String[] columns = {"ID Fakture", "Klijent", "Iznos (BAM)", "Status", "Vrijeme"};
        tableModel = new DefaultTableModel(columns, 0) {
            @Override
            public boolean isCellEditable(int row, int column) {
                return false; 
            }
        };

        table = new JTable(tableModel);
        table.setRowHeight(25);
        table.getTableHeader().setFont(new Font("SansSerif", Font.BOLD, 12));

        mainPanel.add(new JScrollPane(table), BorderLayout.CENTER);
        
        // Status
        lblStatus = new JLabel("Inicijalizacija multicast socketa...", JLabel.LEFT);
        mainPanel.add(lblStatus, BorderLayout.SOUTH);

        add(mainPanel);
    }
    
    /**
     * Pokreće UDP multicast listener koji prima
     * notifikacije od Aggregator servisa.
     */
    @SuppressWarnings("deprecation")
    private void startMulticastListener() {
    	new Thread(()->{
    		try(MulticastSocket socket = new MulticastSocket(MULTICAST_PORT)){
    			InetAddress group = InetAddress.getByName(MULTICAST_IP);
    			socket.joinGroup(group);
    			
    			SwingUtilities.invokeLater(() -> 
                lblStatus.setText("Povezan na multicast grupu " + MULTICAST_IP + ":" + MULTICAST_PORT + ". Čeka se notifikacija..."));
    			
    			byte[] buffer = new byte[1024];
    			while(true) {
    				DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
    				socket.receive(packet);
    				
    				String jsonMessage = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
    				JsonNode node = jsonMapper.readTree(jsonMessage);
    				
    				String invoiceId = node.path("invoiceId").asText();
                    String clientName = node.path("clientName").asText();
                    double totalBAM = node.path("totalBAM").asDouble();
                    String status = node.path("status").asText();
                    String timestamp = node.path("timestamp").asText();
                    
                    SwingUtilities.invokeLater(() -> {
                        tableModel.insertRow(0, new Object[]{invoiceId, clientName, totalBAM, status, timestamp});
                    });
    			}
    		}catch (Exception e) {
                SwingUtilities.invokeLater(() -> lblStatus.setText("Greška na multicast socketu: " + e.getMessage()));
            }
    	}).start();
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> {
            new MonitorClientGUI().setVisible(true);
        });
    }

}
