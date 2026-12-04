package dualwrite;

import java.math.BigDecimal;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

// Takes a transfer: stores it and debits the account in Postgres, and tells the ledger
// about it with an event on Kafka. These are two writes and no transaction covers both.
@Service
public class TransferService {

    static final String TOPIC = "transfers";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;

    public TransferService(JdbcTemplate jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
    }

    // Commit, then send. send() puts the event into the producer's buffer and returns.
    // An instance that dies before the buffer has gone out leaves a transfer behind
    // that the ledger never hears of.
    public String transferNaive(TransferRequest request) {
        long id = tx.execute(status -> store("naive", request));
        kafka.send(TOPIC, event(id, "naive", request.amount()));
        return accepted(id);
    }

    // Sends inside the transaction, on the idea that the transaction covers the send.
    // It doesn't. When the debit fails, the insert is rolled back and the event is out.
    // The eager and reconcile variants run this code too.
    public String transferInTx(String mode, TransferRequest request) {
        return tx.execute(status -> {
            long id = insertTransfer(mode, request);
            kafka.send(TOPIC, event(id, mode, request.amount()));
            debit(request);
            return accepted(id);
        });
    }

    // Sends from a hook that runs after the commit, so a transfer that was rolled back
    // sends nothing. Between the commit and the broker it is the naive variant.
    public String transferAfterCommit(TransferRequest request) {
        return tx.execute(status -> {
            long id = store("aftercommit", request);
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    kafka.send(TOPIC, event(id, "aftercommit", request.amount()));
                }
            });
            return accepted(id);
        });
    }

    // Writes the event into the outbox table, in the transaction of the transfer. Either
    // both are there or neither. Nothing is sent from here, OutboxRelay does that.
    public String transferOutbox(TransferRequest request) {
        return tx.execute(status -> {
            long id = store("outbox", request);
            jdbc.update("insert into outbox (payload) values (?)", event(id, "outbox", request.amount()));
            return accepted(id);
        });
    }

    // What the variants have in common: store the transfer, take the money off the account.
    private long store(String mode, TransferRequest request) {
        long id = insertTransfer(mode, request);
        debit(request);
        return id;
    }

    private long insertTransfer(String mode, TransferRequest request) {
        return jdbc.queryForObject("""
                insert into transfer (mode, account_id, amount)
                values (?, ?, ?)
                returning id
                """, Long.class, mode, request.accountId(), request.amount());
    }

    // An account that doesn't have the money turns the transfer down. The exception
    // rolls back whatever the transaction has written so far.
    private void debit(TransferRequest request) {
        int debited = jdbc.update("update account set balance = balance - ? where id = ? and balance >= ?",
                request.amount(), request.accountId(), request.amount());
        if (debited == 0) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT, "insufficient funds");
        }
    }

    // what the ledger gets to know about a transfer
    static String event(long transferId, String mode, BigDecimal amount) {
        return "{\"transferId\":" + transferId + ",\"mode\":\"" + mode + "\",\"amount\":" + amount + "}";
    }

    private static String accepted(long transferId) {
        return "{\"transferId\":" + transferId + ",\"status\":\"accepted\"}";
    }

    // For one variant: transfers stored, transfers the ledger has no entry for, ledger
    // entries without a transfer, entries the reconciliation job reversed, events that
    // arrived a second time, and the longest a transfer took to reach the ledger in ms.
    public String stats(String mode) {
        return jdbc.queryForObject("""
                select concat_ws(',',
                    (select count(*) from transfer where mode = ?),
                    (select count(*) from transfer t where t.mode = ? and not exists (
                        select 1 from ledger_entry l where l.transfer_id = t.id and not l.reversed)),
                    (select count(*) from ledger_entry l where l.mode = ? and not l.reversed and not exists (
                        select 1 from transfer t where t.id = l.transfer_id)),
                    (select count(*) from ledger_entry where mode = ? and reversed),
                    (select coalesce(sum(deliveries - 1), 0) from ledger_entry where mode = ?),
                    (select coalesce(round(1000 * extract(epoch from max(l.booked_at - t.created_at))), 0)
                        from ledger_entry l join transfer t on t.id = l.transfer_id where l.mode = ?))
                """, String.class, mode, mode, mode, mode, mode, mode);
    }

    public void reset() {
        jdbc.execute("truncate transfer, ledger_entry, outbox");
        jdbc.update("update account set balance = case when id % 10 = 0 then 0 else 1000000 end");
    }
}
