package dualwrite;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

// The second half of the outbox variant: moves the events from the outbox table to
// Kafka. Runs in every instance of the transfer service.
@Component
@Profile("!ledger")
public class OutboxRelay {

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;

    public OutboxRelay(JdbcTemplate jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
    }

    // Takes a batch out of the table, sends it and commits the delete once the broker
    // has confirmed every event. If the instance dies before the commit, the rows are
    // back and go out again. An event can arrive twice this way, but it can't get lost.
    @Scheduled(fixedDelay = 100)
    public void relay() {
        tx.executeWithoutResult(status -> {
            // skip locked: rows the other instance is busy with are passed over, not waited for
            List<String> events = jdbc.queryForList("""
                    delete from outbox
                    where id in (select id from outbox order by id limit 500 for update skip locked)
                    returning payload
                    """, String.class);
            if (events.isEmpty()) {
                return;
            }
            var sent = events.stream().map(event -> kafka.send(TransferService.TOPIC, event)).toList();
            kafka.flush();
            // join throws for an event the broker did not confirm, and that rolls the delete back
            sent.forEach(CompletableFuture::join);
        });
    }
}
