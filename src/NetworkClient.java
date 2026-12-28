import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;

/**
 * Client TCP simple pour envoyer un message texte à un autre nœud.
 */
public class NetworkClient {

    // Délai maximal d'attente lors de la connexion (en millisecondes)
    private static final int DEFAULT_TIMEOUT_MS = 2000;

    private final int timeoutMs;

    public NetworkClient() {
        this(DEFAULT_TIMEOUT_MS);
    }

    public NetworkClient(int timeoutMs) {
        this.timeoutMs = timeoutMs;
    }

    /**
     * Envoie un message texte vers l'adresse (host, port) via TCP.
     *
     * @return true si l'envoi a réussi, false en cas d'erreur
     */
    public boolean sendTo(String host, int port, String message) {
        // Vérification de l'adresse et du port
        if (host == null || host.isBlank()) {
            System.err.println("[Erreur client] Adresse du destinataire vide.");
            return false;
        }
        if (port < 1 || port > 65535) {
            System.err.println("[Erreur client] Port invalide : " + port);
            return false;
        }

        // Refus des messages null ou vides (uniquement espaces)
        if (message == null || message.isBlank()) {
            System.err.println("[Erreur client] Message vide : envoi annulé.");
            return false;
        }

        // On garde le message sur une seule ligne pour simplifier la lecture côté serveur
        String cleanMessage = message.replace("\r", " ").replace("\n", " ").trim();

        // TODO (Semaine 3) : sérialiser un objet Message {payload, sender, vc[]} à la place du texte brut

        // try-with-resources ferme automatiquement le socket et le flux après l'envoi
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), timeoutMs);

            BufferedWriter writer = new BufferedWriter(
                new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8)
            );
            writer.write(cleanMessage);
            writer.newLine(); // Marque la fin du message pour readLine()
            writer.flush();
            return true;

        } catch (ConnectException e) {
            System.err.println("[Erreur client] Nœud injoignable (" + host + ":" + port + ").");
        } catch (SocketTimeoutException e) {
            System.err.println("[Erreur client] Délai de connexion dépassé (" + host + ":" + port + ").");
        } catch (UnknownHostException e) {
            System.err.println("[Erreur client] Hôte inconnu : " + host);
        } catch (IOException e) {
            System.err.println("[Erreur client] Échec d'envoi vers " + host + ":" + port + " (" + e.getMessage() + ").");
        }

        return false;
    }
}
