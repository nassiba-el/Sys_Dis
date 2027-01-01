import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.BindException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import java.util.concurrent.BlockingQueue;

/**
 * Serveur TCP simple qui écoute les messages entrants sur un port donné.
 */
public class NetworkServer {

    private final String host;
    private final int port;
    private final BlockingQueue<Message> queue;

    private ServerSocket serverSocket;
    private ReceiverThread receiverThread;
    private volatile boolean running = false;

    public NetworkServer(String host, int port, BlockingQueue<Message> queue) {
        this.host = host;
        this.port = port;
        this.queue = queue;
    }

    
    public boolean start() {
        if (running) {
            return true;
        }
        if (port < 1 || port > 65535) {
            System.err.println("[Erreur serveur] Port invalide : " + port);
            return false;
        }

        try {
            InetAddress address = InetAddress.getByName(host);
            serverSocket = new ServerSocket(port, 50, address);
        } catch (BindException e) {
            System.err.println("[Erreur serveur] Port " + port + " déjà occupé sur " + host + ".");
            return false;
        } catch (IOException e) {
            System.err.println("[Erreur serveur] Impossible d'ouvrir le port " + port + " (" + e.getMessage() + ").");
            return false;
        }

        running = true;

        receiverThread = new ReceiverThread(serverSocket, queue);
        receiverThread.start();
        return true;
    }


    /**
     * Arrête proprement le serveur et libère le port.
     */
    public void stop() {
        running = false;
        if (serverSocket != null && !serverSocket.isClosed()) {
            try {
                serverSocket.close();
            } catch (IOException e) {
                System.err.println("[Erreur serveur] Erreur à la fermeture : " + e.getMessage());
            }
        }
        if (receiverThread != null && receiverThread != Thread.currentThread()) {
            try {
                receiverThread.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public boolean isRunning() {
        return running;
    }

    public int getPort() {
        return port;
    }

    public String getHost() {
        return host;
    }
}
