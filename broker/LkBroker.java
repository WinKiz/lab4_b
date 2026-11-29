package ru.bgpu.l3;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ProtocolException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Простой TCP-брокер очередей сообщений.
 *
 * <p>Протокол:
 * <pre>
 * send &lt;queue&gt;\n
 * receive &lt;queue&gt;\n
 * message &lt;length&gt;\n&lt;payload&gt;
 * </pre>
 *
 * <p>{@code length} — длина payload в байтах. Сервер не интерпретирует payload
 * и передаёт его получателю без изменений.
 */
public final class LkBroker implements Runnable, AutoCloseable {

    public static final int DEFAULT_PORT = 1111;

    /** Максимальный размер одного сообщения. */
    public static final int MAX_MESSAGE_SIZE = 1024 * 1024;

    /** Максимальная длина строки заголовка (setup или message). */
    public static final int MAX_HEADER_LENGTH = 1024;

    /**
     * Максимальное количество сообщений, ожидающих в одной очереди.
     * При заполнении очереди отправитель блокируется (backpressure),
     * что защищает сервер от неограниченного роста памяти.
     */
    public static final int MAX_QUEUED_MESSAGES = 100_000;

    private static final String SEND_COMMAND = "send";
    private static final String RECEIVE_COMMAND = "receive";
    private static final String MESSAGE_COMMAND = "message";

    private static final Pattern QUEUE_NAME =
            Pattern.compile("[A-Za-z0-9_-]{1,64}");

    private final ServerSocket serverSocket;
    private final ExecutorService executor;
    private final ConcurrentHashMap<String, QueueEntry> queues =
            new ConcurrentHashMap<>();
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicInteger connectionIds = new AtomicInteger();
    private final AtomicInteger threadIds = new AtomicInteger();
    private final boolean trace = Boolean.getBoolean("broker.trace");

    private final Thread acceptThread;

    public LkBroker(int port) throws IOException {
        serverSocket = new ServerSocket(port);
        executor = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(
                    runnable,
                    "broker-connection-" + threadIds.incrementAndGet()
            );
            thread.setDaemon(false);
            return thread;
        });
        acceptThread = new Thread(this, "broker-accept");
        acceptThread.setDaemon(false);
    }

    public int getPort() {
        return serverSocket.getLocalPort();
    }

    public void start() {
        if (started.compareAndSet(false, true)) {
            acceptThread.start();
        }
    }

    public void awaitTermination() throws InterruptedException {
        acceptThread.join();
    }

    @Override
    public void run() {
        log("listening on port " + getPort());

        try {
            while (running.get()) {
                Socket socket;

                try {
                    socket = serverSocket.accept();
                } catch (SocketException e) {
                    if (running.get()) {
                        logError("accept failed: " + e.getMessage());
                    }
                    break;
                }

                int connectionId = connectionIds.incrementAndGet();

                try {
                    configure(socket);
                } catch (SocketException e) {
                    logError("cannot configure connection #"
                            + connectionId + ": " + e.getMessage());
                    closeQuietly(socket);
                    continue;
                }

                connections.add(socket);

                try {
                    executor.execute(() -> handleConnection(socket, connectionId));
                } catch (RejectedExecutionException e) {
                    connections.remove(socket);
                    closeQuietly(socket);
                }
            }
        } catch (IOException e) {
            if (running.get()) {
                logError("accept loop failed: " + e.getMessage());
            }
        } finally {
            log("accept loop stopped");
        }
    }

    private void configure(Socket socket) throws SocketException {
        socket.setTcpNoDelay(true);
        socket.setKeepAlive(true);
    }

    /**
     * Обрабатывает одно соединение: читает setup, затем работает в режиме
     * отправителя или получателя.
     */
    private void handleConnection(Socket socket, int connectionId) {
        String queueName = null;
        QueueEntry entry = null;

        try (Socket connection = socket) {
            DataInputStream in = new DataInputStream(
                    new BufferedInputStream(connection.getInputStream())
            );

            String setup = readLine(in);

            if (setup == null) {
                log(connectionId, "connection closed before setup");
                return;
            }

            Setup parsed = parseSetup(setup);

            if (parsed == null) {
                log(connectionId, "invalid setup command: " + setup);
                return;
            }

            queueName = parsed.queueName();
            entry = acquire(queueName);

            log(connectionId, "connected: role=" + parsed.role()
                    + ", queue=" + queueName
                    + ", clients=" + entry.clients.get());

            if (parsed.role() == Role.SEND) {
                sendProcess(connectionId, in, queueName, entry);
            } else {
                receiveProcess(connectionId, connection, in, queueName, entry);
            }
        } catch (IOException e) {
            if (running.get()) {
                logError(connectionId, "connection error: " + e.getMessage());
            }
        } finally {
            connections.remove(socket);

            if (entry != null) {
                release(queueName, entry);
                log(connectionId, "disconnected: queue=" + queueName
                        + ", clients=" + entry.clients.get()
                        + ", queued=" + entry.messages.size());
            }
        }
    }

    // ------------------------------------------------------------------
    // sender
    // ------------------------------------------------------------------

    private void sendProcess(int connectionId,
                             DataInputStream in,
                             String queueName,
                             QueueEntry entry) {
        long messages = 0;

        try {
            while (running.get()) {
                byte[] message = readMessage(in);

                if (message == null) {
                    break;
                }

                entry.messages.put(message);
                messages++;

                trace(connectionId, "queued " + message.length
                        + " bytes to " + queueName);
            }
        } catch (EOFException e) {
            log(connectionId, "sender closed connection in the middle of a message");
        } catch (ProtocolException e) {
            logError(connectionId, "protocol error from sender "
                    + queueName + ": " + e.getMessage());
        } catch (IOException e) {
            if (running.get()) {
                logError(connectionId, "sender I/O error "
                        + queueName + ": " + e.getMessage());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            log(connectionId, "sender finished: queue=" + queueName
                    + ", sent=" + messages
                    + ", queued=" + entry.messages.size());
        }
    }

    // ------------------------------------------------------------------
    // receiver
    // ------------------------------------------------------------------

    private void receiveProcess(int connectionId,
                                Socket socket,
                                DataInputStream in,
                                String queueName,
                                QueueEntry entry) {
        Thread watcher = startDisconnectWatcher(connectionId, socket, in);
        long delivered = 0;

        try {
            OutputStream out = socket.getOutputStream();

            while (running.get() && !socket.isClosed()) {
                byte[] message;

                try {
                    // Периодический таймаут позволяет заметить закрытие
                    // сокета, не оставаясь навсегда в очереди.
                    message = entry.messages.poll(500, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }

                if (message == null) {
                    continue;
                }

                try {
                    writeMessage(out, message);
                    delivered++;
                    trace(connectionId, "delivered " + message.length
                            + " bytes from " + queueName);
                } catch (IOException e) {
                    // Получатель отключился. Возвращаем сообщение в очередь,
                    // чтобы его мог забрать другой получатель.
                    if (!entry.messages.offer(message)) {
                        logError(connectionId, "queue " + queueName
                                + " is full, message lost");
                    }
                    logError(connectionId, "delivery failed, message returned "
                            + "to queue " + queueName);
                    break;
                }
            }
        } catch (IOException e) {
            if (running.get() && !socket.isClosed()) {
                logError(connectionId, "receiver I/O error "
                        + queueName + ": " + e.getMessage());
            }
        } finally {
            watcher.interrupt();
            log(connectionId, "receiver finished: queue=" + queueName
                    + ", delivered=" + delivered
                    + ", queued=" + entry.messages.size());
        }
    }

    /**
     * Получатель не отправляет данные после setup. Поэтому отдельный поток
     * может блокироваться в read() и обнаружить EOF, когда клиент закроет
     * соединение. После этого сокет закрывается, и цикл выдачи сообщений
     * завершается.
     */
    private Thread startDisconnectWatcher(int connectionId,
                                          Socket socket,
                                          DataInputStream in) {
        Thread watcher = new Thread(() -> {
            try {
                int value = in.read();

                if (value < 0) {
                    log(connectionId, "receiver closed connection");
                } else {
                    logError(connectionId, "unexpected data from receiver, "
                            + "closing connection");
                }
            } catch (IOException e) {
                // Сокет закрыт штатно.
            } finally {
                closeQuietly(socket);
            }
        }, "broker-receiver-watch-" + connectionId);

        watcher.setDaemon(true);
        watcher.start();

        return watcher;
    }

    private void writeMessage(OutputStream out, byte[] message) throws IOException {
        out.write((MESSAGE_COMMAND + " " + message.length + "\n")
                .getBytes(StandardCharsets.US_ASCII));
        out.write(message);
        out.flush();
    }

    // ------------------------------------------------------------------
    // protocol parsing
    // ------------------------------------------------------------------

    private Setup parseSetup(String line) {
        int space = line.indexOf(' ');

        // Ровно один пробел: "send test", а не "send", "send  test" и т.п.
        if (space <= 0 || space != line.lastIndexOf(' ')) {
            return null;
        }

        String command = line.substring(0, space);
        String queueName = line.substring(space + 1);

        Role role = switch (command) {
            case SEND_COMMAND -> Role.SEND;
            case RECEIVE_COMMAND -> Role.RECEIVE;
            default -> null;
        };

        if (role == null || !QUEUE_NAME.matcher(queueName).matches()) {
            return null;
        }

        return new Setup(role, queueName);
    }

    /**
     * Читает строку заголовка. Возвращает {@code null}, если поток закончился
     * до начала заголовка.
     */
    private String readLine(DataInputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        int value;

        while ((value = in.read()) != -1) {
            if (value == '\n') {
                return buffer.toString(StandardCharsets.US_ASCII);
            }

            if (value != '\r') {
                buffer.write(value);
            }

            if (buffer.size() > MAX_HEADER_LENGTH) {
                throw new ProtocolException("header too long");
            }
        }

        if (buffer.size() == 0) {
            return null;
        }

        throw new EOFException("unexpected end of stream in header");
    }

    /**
     * Читает одно сообщение. Возвращает {@code null} при чистом закрытии
     * соединения до начала заголовка.
     */
    private byte[] readMessage(DataInputStream in) throws IOException {
        String header = readLine(in);

        if (header == null) {
            return null;
        }

        String prefix = MESSAGE_COMMAND + " ";

        if (!header.startsWith(prefix)) {
            throw new ProtocolException("unexpected header: " + header);
        }

        int length;

        try {
            length = Integer.parseInt(header.substring(prefix.length()));
        } catch (NumberFormatException e) {
            throw new ProtocolException("invalid message length: " + header);
        }

        if (length < 0 || length > MAX_MESSAGE_SIZE) {
            throw new ProtocolException("invalid message length: " + length);
        }

        byte[] payload = new byte[length];

        // readFully гарантирует, что будет прочитано ровно length байтов
        // или выброшено EOFException. Частичное сообщение в очередь не попадёт.
        in.readFully(payload);

        return payload;
    }

    // ------------------------------------------------------------------
    // queue registry
    // ------------------------------------------------------------------

    private QueueEntry acquire(String queueName) {
        return queues.compute(queueName, (name, existing) -> {
            QueueEntry entry = existing != null ? existing : new QueueEntry();

            if (existing == null) {
                log("queue created: " + name);
            }

            entry.clients.incrementAndGet();
            return entry;
        });
    }

    private void release(String queueName, QueueEntry entry) {
        // computeIfPresent выполняется атомарно для данного ключа, поэтому
        // новый клиент не сможет одновременно получить удаляемую очередь.
        queues.computeIfPresent(queueName, (name, existing) -> {
            if (existing != entry) {
                return existing;
            }

            int remaining = existing.clients.decrementAndGet();

            if (remaining == 0 && existing.messages.isEmpty()) {
                log("queue removed: " + name);
                return null;
            }

            return existing;
        });
    }

    /**
     * Количество очередей. Используется в тестах и диагностике.
     */
    int queueCount() {
        return queues.size();
    }

    /**
     * Количество клиентов очереди. Используется в тестах и диагностике.
     */
    int clientCount(String queueName) {
        QueueEntry entry = queues.get(queueName);
        return entry == null ? 0 : entry.clients.get();
    }

    private static final class QueueEntry {
        // fair = true: ожидающие получатели получают сообщения в порядке
        // ожидания, что даёт более равномерное распределение.
        private final BlockingQueue<byte[]> messages =
                new ArrayBlockingQueue<>(MAX_QUEUED_MESSAGES, true);
        private final AtomicInteger clients = new AtomicInteger();
    }

    private enum Role {
        SEND,
        RECEIVE
    }

    private record Setup(Role role, String queueName) {
    }

    // ------------------------------------------------------------------
    // shutdown and logging
    // ------------------------------------------------------------------

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }

        log("shutting down");

        closeQuietly(serverSocket);

        for (Socket socket : connections) {
            closeQuietly(socket);
        }

        executor.shutdownNow();

        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                logError("executor did not stop within 5 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        log("shutdown complete");
    }

    private void log(String message) {
        System.out.println("[broker] " + message);
    }

    private void log(int connectionId, String message) {
        log("#" + connectionId + " " + message);
    }

    private void logError(String message) {
        System.err.println("[broker] ERROR " + message);
    }

    private void logError(int connectionId, String message) {
        logError("#" + connectionId + " " + message);
    }

    private void trace(int connectionId, String message) {
        if (trace) {
            log(connectionId, message);
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Ничего не делаем: соединение уже закрывается.
        }
    }
}
