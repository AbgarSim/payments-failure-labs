package dualwrite;

import static io.gatling.javaapi.core.CoreDsl.StringBody;
import static io.gatling.javaapi.core.CoreDsl.atOnceUsers;
import static io.gatling.javaapi.core.CoreDsl.constantUsersPerSec;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

import io.gatling.javaapi.core.PopulationBuilder;
import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Simulation;

// Runs the variants one after another and prints one table with all of them at the end.
//
// mvn gatling:test                         all six
// mvn gatling:test -Dmodes=naive,outbox    only these
public class DualWriteSimulation extends Simulation {

    // the two instances of the transfer service, Gatling's users take turns between them
    static final List<String> BASE_URLS = List.of("http://localhost:8081", "http://localhost:8082");
    // the ledger service is never killed, so the counts are read from there
    static final String LEDGER_URL = "http://localhost:8083";
    static final List<String> MODES = List.of(System.getProperty("modes",
            "naive,intx,aftercommit,eager,outbox,reconcile").split(","));

    static final int ACCOUNTS = 100; // db/init.sql creates accounts 1 to 100
    static final int KILLS = 4;

    final Map<String, String[]> stats = new ConcurrentHashMap<>();

    {
        setUp(run(0)).protocols(http.baseUrls(BASE_URLS));
    }

    // the load for mode i with the kills next to it, then its bookkeeping, then mode i + 1
    List<PopulationBuilder> run(int i) {
        String mode = MODES.get(i);
        PopulationBuilder collect = collect(mode).injectOpen(atOnceUsers(1));
        if (i + 1 < MODES.size()) {
            collect = collect.andThen(run(i + 1));
        }
        return List.of(
                load(mode).injectOpen(constantUsersPerSec(200).during(30)).andThen(collect),
                kills(mode).injectOpen(atOnceUsers(1)));
    }

    // One transfer of 10.00 from an account picked at random. Every 10th account has no
    // money, so about one transfer in 10 is turned down with a 422. That is a correct
    // answer, not a failure. A request that hits an instance while it is down does fail.
    ScenarioBuilder load(String mode) {
        return scenario(mode)
                .exec(session -> session.set("account", ThreadLocalRandom.current().nextInt(1, ACCOUNTS + 1)))
                .exec(http(mode)
                        .post("/" + mode + "/transfers")
                        .body(StringBody("{\"accountId\": #{account}, \"amount\": 10.00}")).asJson()
                        .requestTimeout(Duration.ofSeconds(2))
                        .check(status().in(201, 422)));
    }

    // Kills one instance of the transfer service every 6 seconds, taking turns between
    // the two. Compose starts it again, and it has 12 seconds until its next turn.
    ScenarioBuilder kills(String mode) {
        return scenario("kills " + mode)
                .repeat(KILLS, "kill").on(
                        pause(6).exec(session -> {
                            try {
                                call(BASE_URLS.get(session.getInt("kill") % BASE_URLS.size()), "POST", "/crash");
                            } catch (RuntimeException e) {
                                // expected: the instance is gone before it can answer
                            }
                            return session;
                        }));
    }

    // Starts when the mode's last transfer is done. Waits for the events that are on
    // their way and for the reconciliation job, then reads the counts.
    ScenarioBuilder collect(String mode) {
        return scenario("collect " + mode)
                .pause(5)
                .exec(session -> {
                    stats.put(mode, call(LEDGER_URL, "GET", "/" + mode + "/stats").split(","));
                    return session;
                });
    }

    @Override
    public void before() {
        call(LEDGER_URL, "POST", "/reset");
    }

    @Override
    public void after() {
        StringBuilder table = new StringBuilder(String.format(
                "%n| %-11s | %9s | %5s | %7s | %8s | %15s | %18s |%n",
                "mode", "transfers", "lost", "phantom", "reversed", "delivered again", "slowest booking ms"));
        table.append("|-------------|-----------|-------|---------|----------|-----------------|--------------------|\n");
        for (String mode : MODES) {
            String[] counts = stats.get(mode);
            if (counts == null) {
                continue;
            }
            table.append(String.format(
                    "| %-11s | %9s | %5s | %7s | %8s | %15s | %18s |%n",
                    mode, counts[0], counts[1], counts[2], counts[3], counts[4], counts[5]));
        }
        System.out.println(table);
        try {
            Path report = Path.of("target", "dual-write-report.md");
            Files.createDirectories(report.getParent());
            Files.writeString(report, table);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // Gatling's DSL is not available in before/after, hence the plain HttpClient
    private static String call(String baseUrl, String method, String path) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .method(method, HttpRequest.BodyPublishers.noBody())
                    .timeout(Duration.ofSeconds(5))
                    .build();
            return HttpClient.newHttpClient()
                    .send(request, HttpResponse.BodyHandlers.ofString())
                    .body();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
