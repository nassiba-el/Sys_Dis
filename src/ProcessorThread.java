import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;

public class ProcessorThread extends Thread {

    private final BlockingQueue<Message> queue;
    private final Consumer<Message> handler;

    public ProcessorThread(BlockingQueue<Message> queue, Consumer<Message> handler) {
        super("processor");
        this.queue = queue;
        this.handler = handler;
    }

    @Override
    public void run() {
        try {
            while (!isInterrupted()) {
                Message message = queue.take(); 
                handler.accept(message);
            }
        } catch (InterruptedException e) {}
    }
}