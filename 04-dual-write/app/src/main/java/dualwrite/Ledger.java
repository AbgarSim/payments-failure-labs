package dualwrite;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

// Stands in for the ledger service at the other end of the topic. It books every
// transfer it is told about. In real life this is another team's system.
@Component
@Profile("ledger")
public class Ledger {

    private final JdbcTemplate jdbc;

    public Ledger(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // An event that arrives a second time is counted and not booked again. Kafka
    // delivers at least once, so a consumer that books money needs this anyway.
    @KafkaListener(topics = TransferService.TOPIC, groupId = "ledger")
    public void book(String event) {
        jdbc.update("""
                insert into ledger_entry (transfer_id, mode, amount)
                select (e ->> 'transferId')::bigint, e ->> 'mode', (e ->> 'amount')::numeric
                from (select ?::jsonb as e) event
                on conflict (transfer_id) do update set deliveries = ledger_entry.deliveries + 1
                """, event);
    }
}
