package ru.winkiz.lab4;

import java.io.PrintWriter;
import java.nio.file.*;
import java.util.Locale;

public final class Main {
    public static void main(String[] args) {
        try {
            String host = args.length > 0 ? args[0] : "localhost";
            int port = args.length > 1 ? Integer.parseInt(args[1]) : 1111;
            boolean passed = true;
            ScenarioRunner runner = new ScenarioRunner(host, port);
            // Запускаем все сценарии по порядку, даже если один закончился ошибкой.
            for (int scenario = 1; scenario <= 3; scenario++) {
                int receivers = scenario;
                passed &= print("S" + scenario, runner.run(scenario, receivers));
            }
            if (passed && args.length > 2 && args[2].equals("--measure")) {
                passed = measure(runner);
            }
            System.out.println(passed ? "TOTAL PASS" : "TOTAL FAIL");
            // Код выхода позволяет проверить итог из терминала или скрипта.
            System.exit(passed ? 0 : 1);
        } catch (Exception e) {
            System.err.println(e);
            System.exit(1);
        }
    }

    private static boolean print(String label, ScenarioRunner.Result r) {
        System.out.printf(Locale.ROOT,
                "%s %s | sent=%d received=%d lost=%d duplicates=%d wrong=%d | %.6f s, %.1f msg/s%n",
                label, r.passed() ? "PASS" : "FAIL", r.sent(), r.received(), r.lost(),
                r.duplicates(), r.wrong(), r.seconds(), r.throughput());
        for (int i = 0; i < r.counts().length; i++) {
            System.out.printf(Locale.ROOT, "  R%d: %d (%.2f%%)%n", i + 1, r.counts()[i], r.share(i));
        }
        if (!r.error().isEmpty()) {
            System.err.println(r.error());
        }
        return r.passed();
    }

    private static boolean measure(ScenarioRunner runner) throws Exception {
        Path results = Files.createDirectories(Path.of("results"));
        boolean passed = true;
        try (PrintWriter measurements = new PrintWriter(Files.newBufferedWriter(results.resolve("measurements.csv")));
             PrintWriter shares = new PrintWriter(Files.newBufferedWriter(results.resolve("shares.csv")))) {
            measurements.println("label,run,receivers,sent,received,lost,duplicates,wrong,time_seconds,msg_per_second,deviation_pp,result");
            shares.println("label,run,receiver,count,share_percent");
            passed &= repeat(runner, 1, 1, "S1", measurements, shares);
            passed &= repeat(runner, 2, 2, "S2", measurements, shares);
            for (int receivers : new int[]{1, 2, 3, 4, 6}) {
                passed &= repeat(runner, 3, receivers, "S3-R" + receivers, measurements, shares);
            }
            return passed && !measurements.checkError() && !shares.checkError();
        }
    }

    private static boolean repeat(ScenarioRunner runner, int scenario, int receivers, String label,
                                  PrintWriter measurements, PrintWriter shares) throws InterruptedException {
        // Прогрев выводится в консоль. В CSV идут пять следующих измерений.
        boolean passed = print(label + " warm-up", runner.run(scenario, receivers));
        for (int run = 1; run <= 5; run++) {
            ScenarioRunner.Result r = runner.run(scenario, receivers);
            passed &= print(label + " #" + run, r);
            measurements.printf(Locale.ROOT, "%s,%d,%d,%d,%d,%d,%d,%d,%.9f,%.3f,%.6f,%s%n",
                    label, run, receivers, r.sent(), r.received(), r.lost(), r.duplicates(),
                    r.wrong(), r.seconds(), r.throughput(), r.deviation(), r.passed() ? "PASS" : "FAIL");
            for (int i = 0; i < receivers; i++) {
                shares.printf(Locale.ROOT, "%s,%d,R%d,%d,%.6f%n",
                        label, run, i + 1, r.counts()[i], r.share(i));
            }
        }
        return passed;
    }
}
