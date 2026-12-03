package idempotency;

import static io.gatling.javaapi.core.CoreDsl.StringBody;
import static io.gatling.javaapi.core.CoreDsl.atOnceUsers;
import static io.gatling.javaapi.core.CoreDsl.constantUsersPerSec;
import static io.gatling.javaapi.core.CoreDsl.doIf;
import static io.gatling.javaapi.core.CoreDsl.exec;
import static io.gatling.javaapi.core.CoreDsl.pause;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import io.gatling.javaapi.core.PopulationBuilder;
import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Simulation;

// Runs the variants one after another and prints one table with all of them at the end.
//
// mvn gatling:test                        all three
// mvn gatling:test -Dmodes=naive,claim    only these
public class IdempotencySimulation extends Simulation {

    static final String BASE_URL = "http://localhost:8081";
    static final List<String> MODES =
            List.of(System.getProperty("modes", "naive,unique,claim").split(","));

    final Map<String, AtomicInteger> paid = new ConcurrentHashMap<>();
    final Map<String, String[]> stats = new ConcurrentHashMap<>();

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
        return load(mode).injectOpen(constantUsersPerSec(50).during(20)).andThen(collect);
    }

    // One payment: a new key, then up to 5 attempts with that key. An attempt fails
    // when there is no response within 1 second, or when the response is not a 201.
    // The next attempt starts 300 ms later.
    ScenarioBuilder load(String mode) {
        AtomicInteger done = paid.computeIfAbsent(mode, m -> new AtomicInteger());
        return scenario(mode)
                .exec(session -> session.set("key", UUID.randomUUID().toString()))
                .tryMax(5, "attempt").on(
                        doIf(session -> session.getInt("attempt") > 0)
                                .then(pause(Duration.ofMillis(300))),
                        exec(http(mode)
                                .post("/" + mode + "/payments")
                                .header("Idempotency-Key", "#{key}")
                                .body(StringBody("{\"merchantId\": 1, \"amount\": 10.00}")).asJson()
                                .requestTimeout(Duration.ofSeconds(1))
                                .check(status().is(201))))
                .exitHereIfFailed()
                .exec(session -> {
                    done.incrementAndGet();
                    return session;
                });
    }

    // Starts when the mode's last payment is done and reads the counts from the app.
    ScenarioBuilder collect(String mode) {
        return scenario("collect " + mode)
                .pause(3) // requests the client gave up on are still running on the server
                .exec(session -> {
                    stats.put(mode, call("GET", "/" + mode + "/stats").split(","));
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
                "%n| %-6s | %8s | %17s | %13s | %12s | %13s |%n",
                "mode", "payments", "processor charges", "charged twice", "payment rows", "409 responses"));
        table.append("|--------|----------|-------------------|---------------|--------------|---------------|\n");
        for (String mode : MODES) {
            String[] counts = stats.get(mode);
            if (counts == null) {
                continue;
            }
            table.append(String.format(
                    "| %-6s | %8d | %17s | %13s | %12s | %13s |%n",
                    mode, paid.get(mode).get(), counts[0], counts[1], counts[2], counts[3]));
        }
        System.out.println(table);
        try {
            Path report = Path.of("target", "idempotency-report.md");
            Files.createDirectories(report.getParent());
            Files.writeString(report, table);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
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
