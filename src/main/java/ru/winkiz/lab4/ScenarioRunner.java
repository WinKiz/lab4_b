package ru.winkiz.lab4;

import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

import static ru.winkiz.lab4.BrokerClient.Role.*;

final class ScenarioRunner {
    private static final long TIME_LIMIT = Duration.ofSeconds(10).toNanos();
    private final String host;
    private final int port;

    ScenarioRunner(String host, int port) {
        this.host = host;
        this.port = port;
    }

    record Result(int sent, int received, int lost, int duplicates, int wrong,
                  double seconds, int[] counts, boolean passed, String error) {
        double throughput() {
            return seconds > 0 ? received / seconds : 0;
        }

        double share(int receiver) {
            return received == 0 ? 0 : 100.0 * counts[receiver] / received;
        }

        double deviation() {
            double deviation = 0;
            for (int i = 0; i < counts.length; i++) {
                deviation = Math.max(deviation, Math.abs(share(i) - 100.0 / counts.length));
            }
            return deviation;
        }
    }

    Result run(int scenario, int receivers) throws InterruptedException {
        return new Run(scenario, receivers).execute();
    }

    private final class Run {
        final int scenario;
        final int[] counts;
        final int total;
        final String queue = "lab4-" + UUID.randomUUID();
        final List<BrokerClient> clients = new ArrayList<>();
        final List<Thread> workers = new ArrayList<>();
        final List<String> messages = new ArrayList<>();
        final Set<Integer> seen = ConcurrentHashMap.newKeySet();
        final AtomicInteger sent = new AtomicInteger();
        final AtomicLong start = new AtomicLong();
        final AtomicReference<Exception> error = new AtomicReference<>();
        final CountDownLatch sendTogether = new CountDownLatch(1);
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch halfSent = new CountDownLatch(1);
        final CountDownLatch receiverReady = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(1);
        final CountDownLatch extra = new CountDownLatch(1);
        final Semaphore consumed = new Semaphore(0);
        volatile boolean firstClosed;
        volatile boolean stopping;
        long lastDelivery;
        int received;
        int duplicates;
        int wrong;

        Run(int scenario, int receivers) {
            this.scenario = scenario;
            counts = new int[receivers];
            total = scenario == 3 ? 2000 : 1000;
            Random random = new Random(42);
            for (int id = 0; id < total; id++) {
                messages.add(id + ":Привет 🌍\n" + random.nextInt());
            }
        }

        Result execute() throws InterruptedException {
            try {
                if (scenario != 1) {
                    for (int i = 0; i < counts.length; i++) {
                        startReceiver(i);
                    }
                }
                for (int from = 0; from < total; from += 1000) {
                    int offset = from;
                    BrokerClient sender = connect(SENDER);
                    worker(() -> send(sender, offset));
                }
                sendTogether.countDown();
                if (!started.await(10, TimeUnit.SECONDS)) {
                    throw new TimeoutException("Sender did not start");
                }
                if (scenario == 1) {
                    await(halfSent);
                    startReceiver(0);
                    receiverReady.countDown();
                }
                await(done);
                // Небольшое окно для обнаружения лишних кадров после достижения цели.
                if (error.get() == null) {
                    extra.await(50, TimeUnit.MILLISECONDS);
                }
            } catch (IOException | TimeoutException e) {
                fail(e);
            } finally {
                stop();
            }

            int lost = total - seen.size();
            long startTime = start.get();
            double seconds = startTime == 0 ? 0
                    : ((lastDelivery == 0 ? System.nanoTime() : lastDelivery) - startTime) / 1e9;
            boolean passed = error.get() == null && sent.get() == total && received == total
                    && lost == 0 && duplicates == 0 && wrong == 0
                    && (scenario != 2 || (counts[0] == 250 && counts[1] == 750));
            String problem = error.get() == null ? "" : error.get().toString();
            return new Result(sent.get(), received, lost, duplicates, wrong, seconds, counts, passed, problem);
        }

        private BrokerClient connect(BrokerClient.Role role) throws IOException {
            BrokerClient client = new BrokerClient(host, port, role, queue);
            clients.add(client);
            return client;
        }

        private void startReceiver(int index) throws IOException {
            BrokerClient client = connect(RECEIVER);
            worker(() -> collect(index, client));
        }

        private void send(BrokerClient sender, int from) throws Exception {
            sendTogether.await();
            start.compareAndSet(0, System.nanoTime());
            started.countDown();
            for (int i = from; i < from + 1000; i++) {
                if (remaining() <= 0) {
                    throw new TimeoutException("Sending timed out");
                }
                boolean waitForReceipt = scenario == 2 && !firstClosed;
                sender.send(messages.get(i));
                sent.incrementAndGet();
                if (scenario == 1 && i == 499) {
                    halfSent.countDown();
                    await(receiverReady);
                }
                // Пока R1 подключён, следующий кадр ждёт обработки предыдущего.
                if (waitForReceipt && !consumed.tryAcquire(remaining(), TimeUnit.NANOSECONDS)) {
                    throw new TimeoutException("Delivery timed out in scenario 2");
                }
            }
        }

        private void collect(int index, BrokerClient client) throws Exception {
            while (!stopping) {
                List<String> batch = client.receive(1, Duration.ofMillis(200));
                if (batch.isEmpty()) {
                    continue;
                }
                record(index, batch.getFirst());
                if (scenario == 2 && !firstClosed) {
                    if (index == 0 && counts[0] == 250) {
                        client.disconnectReceiver(Duration.ofNanos(remaining()));
                        firstClosed = true;
                        consumed.release();
                        return;
                    }
                    consumed.release();
                }
            }
        }

        private synchronized void record(int index, String message) {
            counts[index]++;
            received++;
            int separator = message.indexOf(':');
            try {
                int id = Integer.parseInt(message.substring(0, separator));
                if (id < 0 || id >= total) {
                    wrong++;
                } else {
                    if (!seen.add(id)) {
                        duplicates++;
                    }
                    if (!messages.get(id).equals(message)) {
                        wrong++;
                    }
                }
            } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
                wrong++;
            }
            if (received == total) {
                lastDelivery = System.nanoTime();
                done.countDown();
            }
            if (received > total) {
                extra.countDown();
            }
        }

        private long remaining() {
            return Math.max(0, TIME_LIMIT - (System.nanoTime() - start.get()));
        }

        private void await(CountDownLatch latch) throws InterruptedException, TimeoutException {
            if (!latch.await(remaining(), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("Scenario exceeded 10 seconds");
            }
        }

        private void fail(Exception reason) {
            error.compareAndSet(null, reason);
            halfSent.countDown();
            done.countDown();
            extra.countDown();
        }

        private void worker(Task task) {
            Thread thread = Thread.ofPlatform().name("lab4-worker").start(() -> {
                try {
                    task.run();
                } catch (Exception e) {
                    if (!stopping) {
                        fail(e);
                    }
                }
            });
            workers.add(thread);
        }

        private void stop() throws InterruptedException {
            stopping = true;
            for (BrokerClient client : clients) {
                try {
                    client.close();
                } catch (IOException e) {
                    fail(e);
                }
            }
            for (Thread worker : workers) {
                worker.interrupt();
            }
            for (Thread worker : workers) {
                worker.join(1000);
            }
            // Бонус §9.5. Проверяем конкретные потоки, созданные этим прогоном.
            if (workers.stream().anyMatch(Thread::isAlive)
                    || clients.stream().anyMatch(BrokerClient::readerAlive)) {
                fail(new IllegalStateException("Client threads remain after shutdown"));
            }
        }
    }

    @FunctionalInterface
    private interface Task {
        void run() throws Exception;
    }
}
