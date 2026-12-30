import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Représente un nœud du système distribué (client + serveur TCP + liste des pairs).
 */
public class Node {

    public static class Peer {
        public final String id;
        public final String host;
        public final int port;

        public Peer(String id, String host, int port) {
            this.id = id;
            this.host = host;
            this.port = port;
        }

        @Override
        public String toString() {
            return id + "(" + host + ":" + port + ")";
        }
    }

    private final String id;
    private final String host;
    private final int port;
    private final NetworkClient client;
    private final NetworkServer server;
    private final Map<String, Peer> peers = new LinkedHashMap<>();
    private final ProcessorThread processor;

    private final LamportClock lamportClock = new LamportClock();
    private VectorClock vectorClock;
    // TODO (Semaine 4) : ajouter le buffer causal et les méthodes broadcast / deliver / canDeliver

    public Node(String id, String host, int port) {
        this.id = id;
        this.host = host;
        this.port = port;
        this.client = new NetworkClient();
        BlockingQueue<Message> queue = new LinkedBlockingQueue<>();
        this.server = new NetworkServer(host, port, queue);
        this.processor = new ProcessorThread(queue, this::onMessageReceived);
    }
    public boolean start() {
        if (vectorClock == null) {
            TreeSet<String> ids = new TreeSet<>(peers.keySet());
            ids.add(id.toUpperCase());
            vectorClock = new VectorClock(ids.size(), ids.headSet(id.toUpperCase()).size());
        }

        if (!server.start()) return false;
        if (!processor.isAlive()) processor.start();
        return true;
    }

    public void stop() {
        server.stop();
        processor.interrupt();   
    }

    /**
     * Enregistre un pair connu pour pouvoir lui envoyer des messages par son nom (ex. "B").
     */
    public void addPeer(String peerId, String peerHost, int peerPort) {
        if (peerId == null || peerId.isBlank() || peerHost == null || peerHost.isBlank()) {
            System.err.println("[Erreur nœud " + id + "] Pair invalide : identifiant ou hôte vide.");
            return;
        }
        if (peerPort < 1 || peerPort > 65535) {
            System.err.println("[Erreur nœud " + id + "] Port invalide pour le pair " + peerId + " : " + peerPort);
            return;
        }
        peers.put(peerId.toUpperCase(), new Peer(peerId.toUpperCase(), peerHost, peerPort));
    }

    /**
     * Envoie un message texte à un pair enregistré via son identifiant (ex. "B").
     */
    public boolean sendTo(String targetId, String message) {
        if (targetId == null || targetId.isBlank()) {
            System.err.println("[Erreur nœud " + id + "] Destinataire vide.");
            return false;
        }

        Peer target = peers.get(targetId.trim().toUpperCase());
        if (target == null) {
            System.err.println("[Erreur nœud " + id + "] Pair inconnu : " + targetId);
            return false;
        }

        // Vérification avant d'ajouter le préfixe "id: " sinon le message ne serait plus vide
        if (message == null || message.isBlank()) {
            System.err.println("[Erreur nœud " + id + "] Message vide : envoi annulé.");
            return false;
        }

        return sendTo(target.host, target.port, message);
    }

    /**
     * Envoie directement un message à une adresse (host, port), même sans pair enregistré.
     */
    public boolean sendTo(String targetHost, int targetPort, String message) {
        if (message == null || message.isBlank()) {
            System.err.println("[Erreur nœud " + id + "] Message vide : envoi annulé.");
            return false;
        }
        Message msg = stamp(message.trim());
        return client.sendTo(targetHost, targetPort, msg.toWire());
    }




    private synchronized Message stamp(String payload) {
        return new Message(id, payload, lamportClock.tick(), vectorClock.tick());
    }


    /**
     * Appelée à chaque message reçu par le serveur TCP.
     */
    private void onMessageReceived(Message message) {
        lamportClock.update(message.lamport());
        vectorClock.merge(message.vc());
        System.out.println("\n[Reçu par " + id + "] " + message.sender() + ": " + message.payload()+ " (vc message=" + Arrays.toString(message.vc())
                + ", VC local=" + vectorClock
                + ", lamport=" + lamportClock.get() + ")");
        System.out.print("> ");
    }

    public String getId() {
        return id;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public Map<String, Peer> getPeers() {
        return Collections.unmodifiableMap(peers);
    }
}
