package Queue;

import Model.Customer;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class BankQueue implements Runnable {
    private final int maxQueueLength;
    private final Queue<Customer> queue = new ArrayDeque<>();
    private final SynchronousQueue<FutureTask<Boolean>> arrivals = new SynchronousQueue<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition customerAvailable = lock.newCondition();
    private boolean open = true;

    public BankQueue(int maxQueueLength) {
        this.maxQueueLength = maxQueueLength;
    }

    public boolean addCustomer(Customer customer) throws InterruptedException {
        FutureTask<Boolean> admission = new FutureTask<>(() -> admit(customer));
        arrivals.put(admission);
        try {
            return admission.get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("Bank admission failed", e.getCause());
        }
    }

    private boolean admit(Customer customer) {
        lock.lock();
        try {
            if (!open) {
                return false;
            }
            if (queue.size() >= maxQueueLength) {
                customer.setDeparted(true);
                return false;
            }
            queue.add(customer);
            customerAvailable.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    public Customer getCustomerForService() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (queue.isEmpty() && open) {
                customerAvailable.await();
            }
            return open ? queue.remove() : null;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void run() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                arrivals.take().run();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            lock.lock();
            try {
                open = false;
                customerAvailable.signalAll();
            } finally {
                lock.unlock();
            }
            System.out.println("BankQueue stops!\n");
        }
    }
}
