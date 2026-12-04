package limit;

import static io.gatling.javaapi.core.CoreDsl.StringBody;
import static io.gatling.javaapi.core.CoreDsl.atOnceUsers;
import static io.gatling.javaapi.core.CoreDsl.nothingFor;
import static io.gatling.javaapi.core.CoreDsl.responseTimeInMillis;
import static io.gatling.javaapi.core.CoreDsl.scenario;
import static io.gatling.javaapi.http.HttpDsl.http;
import static io.gatling.javaapi.http.HttpDsl.status;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import io.gatling.javaapi.core.OpenInjectionStep;
import io.gatling.javaapi.core.PopulationBuilder;
import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Simulation;

// Runs the variants one after another and prints one table with all of them at the end.
//
// mvn gatling:test                          all seven
// mvn gatling:test -Dmodes=naive,counter    only these
public class LimitSimulation extends Simulation {

    // the two instances of the service, Gatling's users take turns between them
    static final List<String> BASE_URLS = List.of("http://localhost:8083", "http://localhost:8084");
    static final List<String> MODES = List.of(System.getProperty("modes",
            "naive,synchronized,forupdate,repeatable,accountlock,counter,serializable").split(","));

    static final int ACCOUNTS = 100; // db/init.sql creates accounts 1 to 100
    static final int BURST = 10;

    final Map<String, Queue<Integer>> responseTimes = new ConcurrentHashMap<>();
    final Map<String, String[]> stats = new ConcurrentHashMap<>();

    {
        setUp(run(0)).protocols(http.baseUrls(BASE_URLS));
    }

    // the load for mode i, then its bookkeeping, then mode i + 1
    PopulationBuilder run(int i) {
        String mode = MODES.get(i);
        PopulationBuilder collect = collect(mode).injectOpen(atOnceUsers(1));
        if (i + 1 < MODES.size()) {
            collect = collect.andThen(run(i + 1));
        }
        return load(mode).injectOpen(bursts()).andThen(collect);
    }

    // one burst per account, 200 ms apart
    static List<OpenInjectionStep> bursts() {
        List<OpenInjectionStep> steps = new ArrayList<>();
        for (int account = 0; account < ACCOUNTS; account++) {
            steps.add(atOnceUsers(BURST));
            steps.add(nothingFor(Duration.ofMillis(200)));
        }
        return steps;
    }

    // One transfer of 300.00. The 10 users of a burst share an account, so the account
    // gets 3000.00 worth of transfers at the same moment against a limit of 1000.00.
    // A transfer that is turned down with a 422 is a correct answer, not a failure.
    ScenarioBuilder load(String mode) {
        Queue<Integer> times = responseTimes.computeIfAbsent(mode, m -> new ConcurrentLinkedQueue<>());
        AtomicInteger started = new AtomicInteger();
        return scenario(mode)
                .exec(session -> session.set("account", 1 + started.getAndIncrement() / BURST))
                .exec(http(mode)
                        .post("/" + mode + "/transfers")
                        .body(StringBody("{\"accountId\": #{account}, \"amount\": 300.00}")).asJson()
                        .check(status().in(201, 422))
                        .check(responseTimeInMillis().saveAs("ms")))
                .exec(session -> {
                    if (session.contains("ms")) {
                        times.add(session.getInt("ms"));
                    }
                    return session;
                });
    }

    // Starts when the mode's last transfer is done and reads the counts from the app.
    // The counts come out of the database, so either instance can answer. Retries are
    // counted in memory, so they are added up over both.
    ScenarioBuilder collect(String mode) {
        return scenario("collect " + mode)
                .pause(1)
                .exec(session -> {
                    String[] counts = null;
                    int retries = 0;
                    for (String url : BASE_URLS) {
                        counts = call(url, "GET", "/" + mode + "/stats").split(",");
                        retries += Integer.parseInt(counts[3]);
                    }
                    counts[3] = String.valueOf(retries);
                    stats.put(mode, counts);
                    return session;
                });
    }

    @Override
    public void before() {
        for (String url : BASE_URLS) {
            call(url, "POST", "/reset");
        }
    }

    @Override
    public void after() {
        StringBuilder table = new StringBuilder(String.format(
                "%n| %-12s | %9s | %8s | %19s | %13s | %7s | %6s | %6s | %6s |%n",
                "mode", "transfers", "accepted", "accounts over limit", "worst account", "retries",
                "p50 ms", "p95 ms", "max ms"));
        table.append("|--------------|-----------|----------|---------------------|---------------|---------|--------|--------|--------|\n");
        for (String mode : MODES) {
            String[] counts = stats.get(mode);
            List<Integer> ms = responseTimes.get(mode).stream().sorted().toList();
            if (counts == null || ms.isEmpty()) {
                continue;
            }
            table.append(String.format(
                    "| %-12s | %9d | %8s | %19s | %13s | %7s | %6d | %6d | %6d |%n",
                    mode, ms.size(), counts[0], counts[1], counts[2], counts[3],
                    percentile(ms, 0.50), percentile(ms, 0.95), ms.getLast()));
        }
        System.out.println(table);
        try {
            Path report = Path.of("target", "limit-report.md");
            Files.createDirectories(report.getParent());
            Files.writeString(report, table);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static int percentile(List<Integer> sorted, double p) {
        return sorted.get((int) Math.ceil(p * sorted.size()) - 1);
    }

    // Gatling's DSL is not available in before/after, hence the plain HttpClient
    private static String call(String baseUrl, String method, String path) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .method(method, HttpRequest.BodyPublishers.noBody())
                    .build();
            return HttpClient.newHttpClient()
                    .send(request, HttpResponse.BodyHandlers.ofString())
                    .body();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
