package ru.bgpu.l3;

import java.io.IOException;

public class Main {

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = LkBroker.DEFAULT_PORT;

        if (args.length > 0) {
            try {
                port = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port: " + args[0]);
                System.exit(2);
            }
        }

        LkBroker broker = new LkBroker(port);

        Runtime.getRuntime().addShutdownHook(
                new Thread(broker::close, "broker-shutdown")
        );

        broker.start();

        System.out.println("Broker started on port " + broker.getPort());

        try {
            broker.awaitTermination();
        } finally {
            broker.close();
        }
    }
}
