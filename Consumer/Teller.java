package Consumer;

import Model.Customer;
import Queue.BankQueue;

public class Teller implements Runnable {
    private final BankQueue bankQueue;
    private final int id;

    public Teller(BankQueue bankQueue, int id) {
        this.bankQueue = bankQueue;
        this.id = id;
    }

    @Override
    public void run() {
        System.out.printf("Teller %d is starting!%n", id);
        try {
            Customer customer;
            while ((customer = bankQueue.getCustomerForService()) != null) {
                int serviceTime = customer.getServiceTime();
                long serviceStartedAt = System.currentTimeMillis();
                System.out.printf("Teller %d started serving a customer, service time: %d%n%n", id, serviceTime);
                Thread.sleep(serviceTime * 1000L);
                customer.setServedTime(serviceStartedAt);
                customer.setServed(true);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            System.out.printf("Teller %d stops.%n", id);
        }
    }
}
