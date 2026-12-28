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

/**
 * Serveur TCP simple qui écoute les messages entrants sur un port donné.
 */
public class NetworkServer {

    private final String host;
    private final int port;
    private final Consumer<String> onMessage;

    private ServerSocket serverSocket;
    private Thread acceptThread;
    private volatile boolean running = false;

    public NetworkServer(String host, int port, Consumer<String> onMessage) {
        this.host = host;
        this.port = port;
        this.onMessage = onMessage;
    }

    /**
     * Démarre l'écoute TCP dans un thread dédié pour ne pas bloquer la console.
     *
     * @return true si le serveur a démarré, false en cas d'erreur (ex. port occupé)
     */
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

        // Un seul thread d'écoute suffit en semaine 1 pour garder le terminal interactif
        // TODO (Semaine 2) : remplacer par ReceiverThread + LinkedBlockingQueue<Message> + ProcessorThread
        acceptThread = new Thread(this::listenLoop, "server-" + port);
        acceptThread.start();
        return true;
    }

    private void listenLoop() {
        while (running) {
            try (Socket clientSocket = serverSocket.accept();
                 BufferedReader reader = new BufferedReader(
                     new InputStreamReader(clientSocket.getInputStream(), StandardCharsets.UTF_8))) {

                String line = reader.readLine();
                if (line == null || line.isBlank()) {
                    System.err.println("[Serveur:" + port + "] Message vide ignoré.");
                    continue;
                }

                // TODO (Semaine 2) : déposer un objet Message dans la file LinkedBlockingQueue au lieu de traiter ici
                if (onMessage != null) {
                    onMessage.accept(line);
                } else {
                    System.out.println("[Serveur:" + port + "] Reçu : " + line);
                }

            } catch (SocketException e) {
                // Fermeture normale déclenchée par stop()
                if (running) {
                    System.err.println("[Erreur serveur] Connexion interrompue : " + e.getMessage());
                }
            } catch (IOException e) {
                if (running) {
                    System.err.println("[Erreur serveur] Erreur de lecture : " + e.getMessage());
                }
            }
        }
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
        if (acceptThread != null && acceptThread != Thread.currentThread()) {
            try {
                acceptThread.join(1000);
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
