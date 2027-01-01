import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;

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
    private final Map<String, Integer> nodeIndices = new LinkedHashMap<>();
    private final List<Message> buffer = new ArrayList<>();
    private Thread bufferThread;
    private volatile boolean running = false;
    private static final long BUFFER_CHECK_INTERVAL_MS = 50;
    private volatile Consumer<Message> onDeliverListener;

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
            nodeIndices.clear();
            int idx = 0;
            for (String nodeId : ids) {
                nodeIndices.put(nodeId, idx++);
            }
            vectorClock = new VectorClock(ids.size(), nodeIndices.get(id.toUpperCase()));
        }

        if (!server.start()) return false;
        if (!processor.isAlive()) processor.start();
        if (!running) {
            running = true;
            bufferThread = new Thread(() -> {
                while (running && !Thread.currentThread().isInterrupted()) {
                    try {
                        Thread.sleep(BUFFER_CHECK_INTERVAL_MS);
                        processBuffer();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }, "causal-buffer-" + id);
            bufferThread.start();
        }
        return true;
    }

    public void stop() {
        running = false;
        if (bufferThread != null) {
            bufferThread.interrupt();
        }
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




    /**
     * Diffuse un message à tous les pairs enregistrés avec un seul timestamp causal.
     */
    public boolean broadcast(String message) {
        if (message == null || message.isBlank()) {
            System.err.println("[Erreur nœud " + id + "] Message vide : diffusion annulée.");
            return false;
        }
        if (peers.isEmpty()) {
            System.err.println("[Erreur nœud " + id + "] Aucun pair enregistré pour la diffusion.");
            return false;
        }

        Message msg = stamp(message.trim());
        boolean allSent = true;
        for (Peer peer : peers.values()) {
            if (!client.sendTo(peer.host, peer.port, msg.toWire())) {
                allSent = false;
            }
        }
        return allSent;
    }

    /**
     * Vérifie si un message peut être délivré selon la condition causale sur les horloges vectorielles.
     */
    public boolean canDeliver(Message msg) {
        if (msg == null || msg.sender() == null || msg.vc() == null || vectorClock == null) {
            return false;
        }

        Integer senderIdx = nodeIndices.get(msg.sender().trim().toUpperCase());
        int[] localVc = vectorClock.snapshot();
        int[] msgVc = msg.vc();

        if (senderIdx == null || msgVc.length != localVc.length) {
            return false;
        }

        if (msgVc[senderIdx] != localVc[senderIdx] + 1) {
            return false;
        }

        for (int k = 0; k < localVc.length; k++) {
            if (k != senderIdx && msgVc[k] > localVc[k]) {
                return false;
            }
        }
        return true;
    }

    /**
     * Délivre un message causalement prêt et met à jour les horloges locales.
     */
    public void deliver(Message msg) {
        lamportClock.update(msg.lamport());
        vectorClock.merge(msg.vc());
        System.out.println("\n[Délivré par " + id + "] " + msg.sender() + ": " + msg.payload()
                + " (vc message=" + Arrays.toString(msg.vc())
                + ", VC local=" + vectorClock
                + ", lamport=" + lamportClock.get() + ")");
        System.out.print("> ");
        Consumer<Message> listener = onDeliverListener;
        if (listener != null) {
            listener.accept(msg);
        }
    }

    private void processBuffer() {
        synchronized (buffer) {
            boolean deliveredAny;
            do {
                deliveredAny = false;
                Iterator<Message> it = buffer.iterator();
                while (it.hasNext()) {
                    Message msg = it.next();
                    if (canDeliver(msg)) {
                        it.remove();
                        deliver(msg);
                        deliveredAny = true;
                    }
                }
            } while (deliveredAny);
        }
    }

    private synchronized Message stamp(String payload) {
        return new Message(id, payload, lamportClock.tick(), vectorClock.tick());
    }


    /**
     * Appelée à chaque message reçu par le serveur TCP : place le message dans le buffer causal.
     */
    private void onMessageReceived(Message message) {
        synchronized (buffer) {
            buffer.add(message);
        }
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

    public int getBufferSize() {
        synchronized (buffer) {
            return buffer.size();
        }
    }

    public int[] getVectorClockSnapshot() {
        return vectorClock != null ? vectorClock.snapshot() : new int[0];
    }

    public void setOnDeliverListener(Consumer<Message> listener) {
        this.onDeliverListener = listener;
    }
}
