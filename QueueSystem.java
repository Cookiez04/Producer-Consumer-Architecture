import Producer.QueueSimulator;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

public class QueueSystem {
    public static void main(String[] args) throws InterruptedException, ExecutionException, IOException {
        int numTellers = 3;
        int maxQueueLength = 5;
        int numCashiers = 3;
        int maxGroceryQueueLength = 2;
        int simulationMinutes = 2;

        QueueSimulator simulator = new QueueSimulator(
                numTellers, maxQueueLength, numCashiers, maxGroceryQueueLength, simulationMinutes);
        FutureTask<Void> simulation = new FutureTask<>(simulator, null);
        Thread worker = new Thread(simulation, "queue-simulator");
        worker.start();
        try {
            worker.join();
        } catch (InterruptedException e) {
            worker.interrupt();
            while (worker.isAlive()) {
                try {
                    worker.join();
                } catch (InterruptedException repeatedInterrupt) {
                    worker.interrupt();
                }
            }
            throw e;
        }
        simulation.get();
        simulator.printStatistics();
    }
}
