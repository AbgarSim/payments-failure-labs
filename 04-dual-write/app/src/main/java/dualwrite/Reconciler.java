package dualwrite;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

// The reconciliation job. Compares what the transfer service has stored with what the
// ledger has booked and repairs the difference in both directions. Runs next to the
// ledger, where nothing kills it. In real life the two sides are two databases, and
// the job compares what each of them exports.
@Component
@Profile("ledger")
public class Reconciler {

    // How old a transfer or an entry has to be before a missing counterpart counts as
    // a break. Anything younger may have its other half still on the way.
    private static final int GRACE_SECONDS = 2;

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;

    public Reconciler(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 1000)
    public void sweep() {
        reconcile("eager", 0);
        reconcile("reconcile", GRACE_SECONDS);
    }

    private void reconcile(String mode, int graceSeconds) {
        // Booked by the ledger, unknown to the transfer service: the transfer was
        // rolled back. A ledger doesn't delete, so the entry is reversed.
        jdbc.update("""
                update ledger_entry l set reversed = true
                where l.mode = ? and not l.reversed
                  and l.booked_at < now() - make_interval(secs => ?)
                  and not exists (select 1 from transfer t where t.id = l.transfer_id)
                """, mode, graceSeconds);
        // Stored by the transfer service, unknown to the ledger: the event was lost and
        // is sent again. If that send fails too, the next sweep finds the same transfer.
        jdbc.query("""
                select t.id, t.amount from transfer t
                where t.mode = ? and t.created_at < now() - make_interval(secs => ?)
                  and not exists (select 1 from ledger_entry l where l.transfer_id = t.id)
                """, row -> {
                    kafka.send(TransferService.TOPIC,
                            TransferService.event(row.getLong("id"), mode, row.getBigDecimal("amount")));
                }, mode, graceSeconds);
    }
}
