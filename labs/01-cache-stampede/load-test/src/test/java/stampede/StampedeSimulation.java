package stampede;

import static io.gatling.javaapi.core.CoreDsl.atOnceUsers;
import static io.gatling.javaapi.core.CoreDsl.constantUsersPerSec;
import static io.gatling.javaapi.core.CoreDsl.responseTimeInMillis;
import static io.gatling.javaapi.core.CoreDsl.scenario;
import static io.gatling.javaapi.http.HttpDsl.http;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

import io.gatling.javaapi.core.PopulationBuilder;
import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Simulation;

// Runs the caching variants one after another, each against a cold cache,
// and prints one table with all of them at the end.
//
// mvn gatling:test                         all four
// mvn gatling:test -Dmodes=naive,locked    only these
public class StampedeSimulation extends Simulation {

    static final String BASE_URL = "http://localhost:8081";
    static final List<String> MODES =
            List.of(System.getProperty("modes", "naive,jitter,locked,stale").split(","));

    final Map<String, Queue<Integer>> responseTimes = new ConcurrentHashMap<>();
    final Map<String, String> dbQueries = new ConcurrentHashMap<>();

    {
        setUp(run(0)).protocols(http.baseUrl(BASE_URL));
    }

    // the load for mode i, then its bookkeeping, then mode i + 1
    PopulationBuilder run(int i) {
        String mode = MODES.get(i);
        PopulationBuilder collect = collect(mode).injectOpen(atOnceUsers(1));
        if (i + 1 < MODES.size()) {
            collect = collect.andThen(run(i + 1));
        }
        return load(mode).injectOpen(constantUsersPerSec(50).during(30)).andThen(collect);
    }

    // 50 limit checks per second for 30 seconds, so the 5 second TTL runs out several times
    ScenarioBuilder load(String mode) {
        Queue<Integer> times = responseTimes.computeIfAbsent(mode, m -> new ConcurrentLinkedQueue<>());
        return scenario(mode)
                .exec(http(mode)
                        .get("/" + mode + "/merchants/1/volume")
                        .check(responseTimeInMillis().saveAs("ms")))
                .exec(session -> {
                    if (session.contains("ms")) {
                        times.add(session.getInt("ms"));
                    }
                    return session;
                });
    }

    // Starts when the mode's last request is done: notes the query count
    // and clears the cache for the next mode.
    ScenarioBuilder collect(String mode) {
        return scenario("collect " + mode)
                .pause(2) // lets a background refresh of the stale variant finish
                .exec(session -> {
                    dbQueries.put(mode, call("GET", "/stats"));
                    call("POST", "/reset");
                    return session;
                });
    }

    @Override
    public void before() {
        call("POST", "/reset");
    }

    @Override
    public void after() {
        StringBuilder table = new StringBuilder(String.format(
                "%n| %-6s | %8s | %10s | %6s | %6s | %6s | %6s | %9s |%n",
                "mode", "requests", "db queries", "p50 ms", "p95 ms", "p99 ms", "max ms", ">= 800 ms"));
        table.append("|--------|----------|------------|--------|--------|--------|--------|-----------|\n");
        for (String mode : MODES) {
            List<Integer> ms = responseTimes.get(mode).stream().sorted().toList();
            if (ms.isEmpty()) {
                continue;
            }
            table.append(String.format(
                    "| %-6s | %8d | %10s | %6d | %6d | %6d | %6d | %9d |%n",
                    mode, ms.size(), dbQueries.get(mode),
                    percentile(ms, 0.50), percentile(ms, 0.95), percentile(ms, 0.99), ms.getLast(),
                    ms.stream().filter(t -> t >= 800).count()));
        }
        System.out.println(table);
        try {
            Path report = Path.of("target", "stampede-report.md");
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
    private static String call(String method, String path) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(BASE_URL + path))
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
