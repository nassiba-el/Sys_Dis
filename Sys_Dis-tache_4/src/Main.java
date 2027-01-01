import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Scanner;

/**
 * Point d'entrée pour lancer un nœud (A, B ou C) et échanger des messages P2P en TCP.
 *
 * Exemple :
 *   java -cp bin Main A
 *   java -cp bin Main B
 *   java -cp bin Main C
 */
public class Main {

    private static final String DEFAULT_HOST = "127.0.0.1";

    public static void main(String[] args) {
        // Configuration simple de 3 nœuds sur la machine locale
        Map<String, Integer> cluster = new LinkedHashMap<>();
        cluster.put("A", 5001);
        cluster.put("B", 5002);
        cluster.put("C", 5003);

        if (args.length < 1) {
            System.err.println("Usage : java -cp bin Main <A|B|C>");
            return;
        }

        String nodeId = args[0].trim().toUpperCase();
        if (!cluster.containsKey(nodeId)) {
            System.err.println("Nœud inconnu : " + args[0] + ". Choix possibles : " + cluster.keySet());
            return;
        }

        int port = cluster.get(nodeId);
        Node node = new Node(nodeId, DEFAULT_HOST, port);

        // Ajout des autres nœuds du groupe comme pairs
        for (Map.Entry<String, Integer> entry : cluster.entrySet()) {
            if (!entry.getKey().equals(nodeId)) {
                node.addPeer(entry.getKey(), DEFAULT_HOST, entry.getValue());
            }
        }

        // Démarrage du serveur TCP (échouera proprement si le port est déjà occupé)
        if (!node.start()) {
            System.exit(1);
        }

        // Ferme proprement le socket si l'utilisateur fait Ctrl+C
        Runtime.getRuntime().addShutdownHook(new Thread(node::stop));

        System.out.println("=== Nœud " + nodeId + " démarré sur " + DEFAULT_HOST + ":" + port + " ===");
        System.out.println("Pairs : " + node.getPeers().values());
        System.out.println("Commandes : \"all <message>\" pour diffuser, \"<pair> <message>\" pour P2P, \"quit\" pour quitter.");

        // Boucle console minimale pour tester la semaine 1
        // TODO (Semaine 5) : enrichir la console (ex. send "hello") et l'affichage causal
        try (Scanner scanner = new Scanner(System.in, StandardCharsets.UTF_8)) {
            while (true) {
                System.out.print("> ");
                if (!scanner.hasNextLine()) {
                    break;
                }

                String line = scanner.nextLine().trim();
                if (line.equalsIgnoreCase("quit")) {
                    break;
                }
                if (line.isEmpty()) {
                    System.err.println("[Erreur] Message vide. Exemple : B hello");
                    continue;
                }

                String[] parts = line.split("\\s+", 2);
                if (parts.length < 2 || parts[1].isBlank()) {
                    System.err.println("[Erreur] Message vide. Format attendu : <destinataire> <message>");
                    continue;
                }

                String target = parts[0].toUpperCase();
                String message = parts[1].trim();

                if (target.equals("ALL") || target.equals("BROADCAST")) {
                    if (node.broadcast(message)) {
                        System.out.println("[Diffusé] -> tous les pairs : " + message);
                    }
                } else if (node.sendTo(target, message)) {
                    System.out.println("[Envoyé] -> " + target + " : " + message);
                }
            }
        }

        node.stop();
        System.out.println("=== Nœud " + nodeId + " arrêté ===");
    }
}
