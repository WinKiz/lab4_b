package ru.winkiz.lab4;

import java.io.*;
import java.net.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.*;

// Один объект клиента — одно TCP-соединение с выбранной ролью.
public final class BrokerClient implements AutoCloseable {
    public enum Role { SENDER, RECEIVER }

    private static final int MAX_BYTES = 1024 * 1024;
    private final Socket socket = new Socket();
    private final Role role;
    private final OutputStream out;
    private final Thread reader;
    // Один монитор защищает очередь, состояние и условие пробуждения.
    private final Queue<String> inbox = new ArrayDeque<>();
    private final Object monitor = new Object();
    private IOException error;
    private boolean closed;

    public BrokerClient(String host, int port, Role role, String queue) throws IOException {
        this.role = Objects.requireNonNull(role);
        String command = role == Role.SENDER ? "send" : "receive";
        if (!queue.matches("[A-Za-z0-9_-]+") || command.length() + 1 + queue.length() > 1024) {
            throw new IllegalArgumentException("Invalid queue name");
        }
        try {
            socket.connect(new InetSocketAddress(host, port), 3000);
            socket.setTcpNoDelay(true);
            out = new BufferedOutputStream(socket.getOutputStream());
            // Первая строка сообщает брокеру роль клиента и имя очереди.
            out.write((command + " " + queue + "\n").getBytes(US_ASCII));
            out.flush();
            reader = role == Role.RECEIVER
                    ? Thread.ofPlatform().name("lab4-reader-" + socket.getLocalPort()).start(this::readLoop)
                    : null;
        } catch (IOException e) {
            try {
                socket.close();
            } catch (IOException closeError) {
                e.addSuppressed(closeError);
            }
            throw new IOException("Setup failed for " + host + ":" + port, e);
        }
    }

    // Блокировка не даёт двум отправкам перемешать заголовки и данные.
    public synchronized void send(String message) throws IOException {
        require(Role.SENDER);
        synchronized (monitor) {
            checkState();
        }
        // Считаем длину после кодирования: одна буква может занимать несколько байтов.
        byte[] payload = message.getBytes(UTF_8);
        if (payload.length == 0 || payload.length > MAX_BYTES) {
            throw new IllegalArgumentException("Invalid payload size: " + payload.length);
        }
        out.write(("message " + payload.length + "\n").getBytes(US_ASCII));
        out.write(payload);
        out.flush();
    }

    public List<String> receive(int count, Duration timeout) throws IOException, InterruptedException {
        require(Role.RECEIVER);
        if (count < 0 || timeout.isNegative()) {
            throw new IllegalArgumentException("Negative count or timeout");
        }
        // Один дедлайн на весь вызов, даже если сообщения приходят по одному.
        long deadline = System.nanoTime() + timeout.toNanos();
        List<String> messages = new ArrayList<>();
        synchronized (monitor) {
            while (true) {
                checkState();
                while (messages.size() < count && !inbox.isEmpty()) {
                    messages.add(inbox.remove());
                }
                long remaining = deadline - System.nanoTime();
                if (messages.size() == count || remaining <= 0) {
                    return messages;
                }
                // На время ожидания освобождаем монитор, чтобы читатель мог добавить сообщение.
                TimeUnit.NANOSECONDS.timedWait(monitor, remaining);
            }
        }
    }

    private void readLoop() {
        try {
            // Один поток ввода читает и заголовки, и данные, сохраняя порядок байтов.
            InputStream in = new BufferedInputStream(socket.getInputStream());
            while (!Thread.currentThread().isInterrupted()) {
                String message = readMessage(in);
                synchronized (monitor) {
                    inbox.add(message);
                    monitor.notifyAll();
                }
            }
        } catch (IOException e) {
            synchronized (monitor) {
                // При штатном закрытии сокета ошибка чтения ожидаема.
                if (!closed) {
                    error = e;
                }
                monitor.notifyAll();
            }
        }
    }

    private static String readMessage(InputStream in) throws IOException {
        // Перевод строки завершает заголовок. В самом сообщении он может встречаться.
        ByteArrayOutputStream header = new ByteArrayOutputStream();
        for (int b; (b = in.read()) != '\n'; ) {
            if (b == -1) {
                throw new EOFException(header.size() == 0 ? "Broker closed connection" : "Incomplete header");
            }
            if (header.size() == 1024) {
                throw new ProtocolException("Header too long");
            }
            header.write(b);
        }
        String line = header.toString(US_ASCII);
        if (!line.matches("message [0-9]+")) {
            throw new ProtocolException("Invalid header: " + line);
        }
        int length;
        try {
            length = Integer.parseInt(line.substring(8));
        } catch (NumberFormatException e) {
            throw new ProtocolException("Invalid payload length: " + line);
        }
        if (length == 0 || length > MAX_BYTES) {
            throw new ProtocolException("Invalid payload length: " + length);
        }
        // Граница сообщения определяется числом байтов из заголовка.
        byte[] payload = in.readNBytes(length);
        if (payload.length != length) {
            throw new EOFException("Incomplete payload");
        }
        return UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(payload)).toString();
    }

    // Сценарий 2 применяет это на пустом канале, чтобы дождаться реакции брокера на EOF.
    void disconnectReceiver(Duration timeout) throws IOException, InterruptedException {
        require(Role.RECEIVER);
        // Брокер увидит конец данных от получателя и сможет закрыть соединение.
        socket.shutdownOutput();
        // Ждём, пока читатель заметит закрытие со стороны брокера.
        TimeUnit.NANOSECONDS.timedJoin(reader, Math.max(1, timeout.toNanos()));
        synchronized (monitor) {
            if (reader.isAlive() || !(error instanceof EOFException) || !inbox.isEmpty()) {
                throw new IOException("Broker did not close the idle receiver cleanly", error);
            }
        }
        close();
    }

    private void require(Role expected) {
        if (role != expected) {
            throw new IllegalStateException("Operation requires role " + expected);
        }
    }

    private void checkState() throws IOException {
        if (closed) {
            throw new IOException("Client is closed");
        }
        if (error != null) {
            throw new IOException("Receiver failed: " + error.getMessage(), error);
        }
    }

    boolean readerAlive() {
        return reader != null && reader.isAlive();
    }

    @Override
    public void close() throws IOException {
        synchronized (monitor) {
            closed = true;
            monitor.notifyAll();
        }
        try {
            // Закрытие сокета освобождает поток, если он ждёт данные в read().
            socket.close();
        } finally {
            if (reader != null && reader != Thread.currentThread()) {
                reader.interrupt();
                boolean interrupted = false;
                // После закрытия сокета дожидаемся завершения фонового читателя.
                while (reader.isAlive()) {
                    try {
                        reader.join();
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
