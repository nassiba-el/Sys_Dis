import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;


public class ReceiverThread extends Thread {

    private final ServerSocket serverSocket;
    private final BlockingQueue<Message> queue;

    public ReceiverThread(ServerSocket serverSocket, BlockingQueue<Message> queue) {
        super("receiver-" + serverSocket.getLocalPort());
        this.serverSocket = serverSocket;
        this.queue = queue;
    }

    @Override
    public void run() {

        while (!serverSocket.isClosed()) {
            try (Socket clientSocket = serverSocket.accept();
                 BufferedReader reader = new BufferedReader(
                    new InputStreamReader(clientSocket.getInputStream(), StandardCharsets.UTF_8))) {

                Message message = Message.fromWire(reader.readLine());
                if (message == null) {
                    System.err.println("[Serveur] Message vide ou mal formé ignoré.");
                    continue;
                }
                queue.put(message);

            } catch (IOException e) {
                if (!serverSocket.isClosed()) {
                    System.err.println("[Erreur serveur] Erreur de réception : " + e.getMessage());
                }
            } catch (InterruptedException e) {
                return;
            }
        }
    }
}
