import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

class MultiThreadedOrderProcessor {

    private static final int NUM_WORKERS = 5;
    private static final int NUM_ORDERS = 20;
    public static final AtomicInteger processedOrders = new AtomicInteger(0);
    public static final AtomicInteger failedOrders = new AtomicInteger(0);

    public static void main(String[] args) {
        System.out.println("=== System Przetwarzania Zamówień ===\n");

        ExecutorService executor = Executors.newFixedThreadPool(NUM_WORKERS);
        BlockingQueue<Order> orderQueue = new LinkedBlockingQueue<>();
        CountDownLatch latch = new CountDownLatch(NUM_WORKERS);

        for (int i = 0; i < NUM_WORKERS; i++) {
            executor.submit(new OrderProcessor(orderQueue, latch, i + 1));
        }

        Thread producer = new Thread(() -> {
            try {
                for (int i = 1; i <= NUM_ORDERS; i++) {
                    Order order = new Order(i, "Klient_" + i, 100 + new Random().nextInt(900));
                    orderQueue.put(order);
                    System.out.println("✓ Dodano zamówienie: " + order);
                    Thread.sleep(100);
                }
                for (int i = 0; i < NUM_WORKERS; i++) {
                    orderQueue.put(Order.POISON_PILL);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        producer.start();

        Thread monitor = new Thread(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    Thread.sleep(2000);
                    System.out.println("\n[MONITOR] Przetworzono: " + processedOrders.get() +
                            " | Błędy: " + failedOrders.get() + " | W kolejce: " + orderQueue.size() + "\n");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        monitor.start();

        try {
            latch.await();
            monitor.interrupt();
            producer.join();
            monitor.join();
            executor.shutdown();
            executor.awaitTermination(5, TimeUnit.SECONDS);

            System.out.println("\n=== PODSUMOWANIE ===");
            System.out.println("Zamówienia przetworzone: " + processedOrders.get());
            System.out.println("Zamówienia z błędami: " + failedOrders.get());
            System.out.println("System zakończony pomyślnie!");

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Błąd podczas oczekiwania na zakończenie");
        }
    }
}

class Order {
    static final Order POISON_PILL = new Order(-1, "STOP", 0);
    private final int id;
    private final String customer;
    private final double amount;

    public Order(int id, String customer, double amount) {
        this.id = id;
        this.customer = customer;
        this.amount = amount;
    }

    public int getId() { return id; }
    public String getCustomer() { return customer; }
    public double getAmount() { return amount; }

    @Override
    public String toString() {
        return String.format("#%d [%s: %.2f PLN]", id, customer, amount);
    }
}

class OrderProcessor implements Runnable {
    private final BlockingQueue<Order> queue;
    private final CountDownLatch latch;
    private final int workerId;
    private final Random random = new Random();

    public OrderProcessor(BlockingQueue<Order> queue, CountDownLatch latch, int workerId) {
        this.queue = queue;
        this.latch = latch;
        this.workerId = workerId;
    }

    @Override
    public void run() {
        System.out.println("Worker-" + workerId + " uruchomiony");
        try {
            while (true) {
                Order order = queue.take();
                if (order == Order.POISON_PILL) {
                    System.out.println("Worker-" + workerId + " kończy pracę");
                    break;
                }
                processOrder(order);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            latch.countDown();
        }
    }

    private void processOrder(Order order) throws InterruptedException {
        System.out.println("[Worker-" + workerId + "] Przetwarzam: " + order);
        Thread.sleep(500 + random.nextInt(1000));

        if (random.nextInt(10) == 0) {
            System.err.println("[Worker-" + workerId + "] ✗ BŁĄD przy: " + order);
            MultiThreadedOrderProcessor.failedOrders.incrementAndGet();
        } else {
            System.out.println("[Worker-" + workerId + "] ✓ Zakończono: " + order);
            MultiThreadedOrderProcessor.processedOrders.incrementAndGet();
        }
    }
}