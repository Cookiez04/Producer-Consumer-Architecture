package Producer;

import Consumer.Teller;
import Model.Customer;
import Queue.BankQueue;
import Queue.GroceryQueues;
import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public class QueueSimulator implements Runnable {
    private final BankQueue bankQueue;
    private final GroceryQueues groceryQueues;
    private final long simulationTime;
    private final List<Thread> workers = new ArrayList<>();
    private final List<Customer> bankCustomers = new ArrayList<>();
    private final List<Customer> groceryCustomers = new ArrayList<>();

    public QueueSimulator(int numTellers, int maxBankQueueLength, int numCashiers,
            int maxGroceryQueueLength, int simulationMinutes) {
        bankQueue = new BankQueue(maxBankQueueLength);
        groceryQueues = new GroceryQueues(numCashiers, maxGroceryQueueLength);
        simulationTime = simulationMinutes * 60L;

        workers.add(new Thread(bankQueue, "bank-queue"));
        workers.add(new Thread(groceryQueues, "grocery-queues"));
        for (int i = 0; i < numTellers; i++) {
            workers.add(new Thread(new Teller(bankQueue, i), "teller-" + i));
        }
    }

    @Override
    public void run() {
        try {
            for (Thread worker : workers) {
                worker.start();
            }
            for (long currentTime = 0; currentTime < simulationTime; currentTime++) {
                if (currentTime % ThreadLocalRandom.current().nextInt(20, 60) == 0) {
                    Customer bankCustomer = new Customer(System.currentTimeMillis());
                    Customer groceryCustomer = new Customer(bankCustomer);
                    bankCustomers.add(bankCustomer);
                    groceryCustomers.add(groceryCustomer);
                    bankQueue.addCustomer(bankCustomer);
                    groceryQueues.addCustomer(groceryCustomer);
                }
                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            stopWorkers();
        }
        System.out.println("QueueSimulation ends!\n");
    }

    private void stopWorkers() {
        for (Thread worker : workers) {
            worker.interrupt();
        }
        boolean interrupted = Thread.interrupted();
        for (Thread worker : workers) {
            while (worker.isAlive()) {
                try {
                    worker.join();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    public void printStatistics() throws IOException {
        try (FileWriter output = new FileWriter("output.txt")) {
            output.write("Simulation time : " + simulationTime + " seconds\n\n");
            writeStatistics(output, "BankQueue", bankCustomers);
            writeStatistics(output, "GroceryQueue", groceryCustomers);
        }
    }

    private void writeStatistics(FileWriter output, String queueName, List<Customer> customers)
            throws IOException {
        int departed = 0;
        int served = 0;
        long totalWaitMillis = 0;
        for (Customer customer : customers) {
            if (customer.isDeparted()) {
                departed++;
            } else if (customer.isServed()) {
                served++;
                totalWaitMillis += customer.getServedTime() - customer.getArrivalTime();
            }
        }
        int unfinished = customers.size() - departed - served;
        String averageWait = served == 0 ? "N/A" : (totalWaitMillis / (served * 1000.0)) + " seconds";
        output.write("---    --- " + queueName + "   --- ---\n");
        output.write("Total customers arrived: " + customers.size() + "\n");
        output.write("Total customers departed without being served: " + departed + "\n");
        output.write("Total customers served: " + served + "\n");
        output.write("Total customers unfinished at simulation end: " + unfinished + "\n");
        output.write("Average queue waiting time (completed customers): " + averageWait + "\n\n");
    }
}
