package Consumer;

import Model.Customer;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class Cashier implements Runnable {
    private final Queue<Customer> queue = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition customerAvailable = lock.newCondition();
    private final int maxQueueLength;
    private final Runnable onSpaceAvailable;
    private final int id;

    public Cashier(int maxQueueLength, Runnable onSpaceAvailable, int id) {
        this.maxQueueLength = maxQueueLength;
        this.onSpaceAvailable = onSpaceAvailable;
        this.id = id;
    }

    public int getQueueSize() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }

    public boolean addCustomer(Customer customer) {
        lock.lock();
        try {
            if (queue.size() >= maxQueueLength) {
                return false;
            }
            queue.add(customer);
            customerAvailable.signal();
            System.out.printf("Cashier Queue %d got new customer.%n%n", id);
            return true;
        } finally {
            lock.unlock();
        }
    }

    private Customer takeCustomer() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (queue.isEmpty()) {
                customerAvailable.await();
            }
            return queue.remove();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void run() {
        System.out.printf("Cashier %d starts working.%n", id);
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Customer customer = takeCustomer();
                // The dispatcher can check this lineup while holding its own lock.
                onSpaceAvailable.run();
                int serviceTime = customer.getServiceTime();
                long serviceStartedAt = System.currentTimeMillis();
                System.out.printf("Cashier %d started serving a customer, service time: %d%n%n", id, serviceTime);
                Thread.sleep(serviceTime * 1000L);
                customer.setServedTime(serviceStartedAt);
                customer.setServed(true);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            System.out.printf("Cashier %d stops.%n", id);
        }
    }
}
