import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Tests pour la Semaine 4 : multicast causal, buffer et horloges vectorielles.
 */
public class CausalMulticastTest {

    public static void main(String[] args) throws Exception {
        testNormalThreeNodeBroadcast();
        testOutOfOrderCausalBuffering();
        System.out.println("\n=== Tous les tests Semaine 4 ont réussi ===");
    }

    private static void testNormalThreeNodeBroadcast() throws Exception {
        System.out.println("--- Test 1 : Diffusion causale normale entre 3 nœuds (A, B, C) ---");
        Node a = new Node("A", "127.0.0.1", 6101);
        Node b = new Node("B", "127.0.0.1", 6102);
        Node c = new Node("C", "127.0.0.1", 6103);

        a.addPeer("B", "127.0.0.1", 6102);
        a.addPeer("C", "127.0.0.1", 6103);

        b.addPeer("A", "127.0.0.1", 6101);
        b.addPeer("C", "127.0.0.1", 6103);

        c.addPeer("A", "127.0.0.1", 6101);
        c.addPeer("B", "127.0.0.1", 6102);

        List<String> deliveredAtC = Collections.synchronizedList(new ArrayList<>());
        c.setOnDeliverListener(msg -> deliveredAtC.add(msg.sender() + ":" + msg.payload()));

        assertTrue(a.start() && b.start() && c.start(), "Démarrage des 3 nœuds");
        try {
            assertTrue(a.broadcast("m1"), "A diffuse m1");
            Thread.sleep(200);
            assertTrue(b.broadcast("m2"), "B diffuse m2 après m1");
            Thread.sleep(250);

            assertEquals(List.of("A:m1", "B:m2"), deliveredAtC, "C doit délivrer m1 puis m2");
            assertTrue(Arrays.equals(new int[]{1, 1, 0}, c.getVectorClockSnapshot()),
                    "VC de C doit être [1, 1, 0], trouvé " + Arrays.toString(c.getVectorClockSnapshot()));
        } finally {
            a.stop();
            b.stop();
            c.stop();
        }
        System.out.println("Test 1 OK.");
    }

    private static void testOutOfOrderCausalBuffering() throws Exception {
        System.out.println("\n--- Test 2 : Réception hors ordre causal (m2 arrive avant m1 sur C) ---");
        Node c = new Node("C", "127.0.0.1", 6203);
        c.addPeer("A", "127.0.0.1", 6201);
        c.addPeer("B", "127.0.0.1", 6202);

        List<String> deliveredAtC = Collections.synchronizedList(new ArrayList<>());
        c.setOnDeliverListener(msg -> deliveredAtC.add(msg.sender() + ":" + msg.payload()));

        assertTrue(c.start(), "Démarrage de C");
        try {
            NetworkClient rawClient = new NetworkClient();

            // m2 dépend de m1 (VC=[1,1,0]) mais arrive en premier
            Message m2 = new Message("B", "m2 (apres m1)", 2, new int[]{1, 1, 0});
            assertTrue(rawClient.sendTo("127.0.0.1", 6203, m2.toWire()), "Envoi de m2 hors ordre");

            Thread.sleep(200);
            assertEquals(0, deliveredAtC.size(), "m2 ne doit PAS être délivré avant m1");
            assertEquals(1, c.getBufferSize(), "m2 doit être retenu dans le buffer causal");

            // m1 arrive ensuite (VC=[1,0,0])
            Message m1 = new Message("A", "m1 (initial)", 1, new int[]{1, 0, 0});
            assertTrue(rawClient.sendTo("127.0.0.1", 6203, m1.toWire()), "Envoi de m1");

            Thread.sleep(200);
            assertEquals(List.of("A:m1 (initial)", "B:m2 (apres m1)"), deliveredAtC,
                    "C doit délivrer m1 puis m2 dès que m1 arrive");
            assertEquals(0, c.getBufferSize(), "Le buffer doit être vide après livraison");
            assertTrue(Arrays.equals(new int[]{1, 1, 0}, c.getVectorClockSnapshot()),
                    "VC de C doit être [1, 1, 0]");
        } finally {
            c.stop();
        }
        System.out.println("Test 2 OK.");
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("Échec : " + message);
        }
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (!expected.equals(actual)) {
            throw new AssertionError("Échec : " + message + " (attendu=" + expected + ", obtenu=" + actual + ")");
        }
    }
}
