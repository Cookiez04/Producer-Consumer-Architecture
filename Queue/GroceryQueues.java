package Queue;

import Consumer.Cashier;
import Model.Customer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class GroceryQueues implements Runnable {
    private static final long ADMISSION_TIMEOUT = TimeUnit.SECONDS.toNanos(10);

    private final List<Cashier> cashiers = new ArrayList<>();
    private final List<Thread> cashierThreads = new ArrayList<>();
    private final Queue<Arrival> arrivals = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();

    public GroceryQueues(int numCashiers, int maxQueueLength) {
        for (int i = 0; i < numCashiers; i++) {
            Cashier cashier = new Cashier(maxQueueLength, this::signalChange, i);
            cashiers.add(cashier);
            cashierThreads.add(new Thread(cashier, "cashier-" + i));
        }
    }

    public void addCustomer(Customer customer) {
        lock.lock();
        try {
            arrivals.add(new Arrival(customer));
            changed.signal();
        } finally {
            lock.unlock();
        }
    }

    private void signalChange() {
        lock.lock();
        try {
            changed.signal();
        } finally {
            lock.unlock();
        }
    }

    private Cashier shortestLine() {
        Cashier shortest = null;
        int shortestSize = Integer.MAX_VALUE;
        for (Cashier cashier : cashiers) {
            int size = cashier.getQueueSize();
            if (size < shortestSize) {
                shortest = cashier;
                shortestSize = size;
            }
        }
        return shortest;
    }

    private void dispatch() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Arrival arrival = arrivals.peek();
                if (arrival == null) {
                    changed.await();
                    continue;
                }

                long remaining = arrival.deadline - System.nanoTime();
                if (remaining <= 0) {
                    arrivals.remove();
                    arrival.customer.setDeparted(true);
                    System.out.printf("Customer departed from GroceryQueue which arrived at %d%n%n",
                            arrival.customer.getArrivalTime());
                    continue;
                }

                Cashier cashier = shortestLine();
                if (cashier != null && cashier.addCustomer(arrival.customer)) {
                    arrivals.remove();
                } else {
                    changed.awaitNanos(remaining);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void run() {
        System.out.println("GroceryQueue starts.\n");
        try {
            for (Thread cashier : cashierThreads) {
                cashier.start();
            }
            dispatch();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            stopCashiers();
        }
    }

    private void stopCashiers() {
        for (Thread cashier : cashierThreads) {
            cashier.interrupt();
        }
        boolean interrupted = Thread.interrupted();
        for (Thread cashier : cashierThreads) {
            while (cashier.isAlive()) {
                try {
                    cashier.join();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static class Arrival {
        private final Customer customer;
        private final long deadline = System.nanoTime() + ADMISSION_TIMEOUT;

        private Arrival(Customer customer) {
            this.customer = customer;
        }
    }
}
