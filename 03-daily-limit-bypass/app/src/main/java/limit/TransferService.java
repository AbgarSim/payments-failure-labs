package limit;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

// Takes a transfer if it still fits into the account's daily limit.
// The limit is checked against the sum of what the account has sent today.
@Service
public class TransferService {

    private static final Duration RISK_CHECK = Duration.ofMillis(50);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate readCommitted;
    private final TransactionTemplate repeatableRead;
    private final TransactionTemplate serializable;
    private final Map<Long, Object> accountLocks = new ConcurrentHashMap<>();
    private final AtomicInteger retries = new AtomicInteger();

    public TransferService(JdbcTemplate jdbc, PlatformTransactionManager transactions) {
        this.jdbc = jdbc;
        this.readCommitted = new TransactionTemplate(transactions);
        this.repeatableRead = new TransactionTemplate(transactions);
        this.repeatableRead.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.serializable = new TransactionTemplate(transactions);
        this.serializable.setIsolationLevel(TransactionDefinition.ISOLATION_SERIALIZABLE);
    }

    // Check, then act, in one transaction at read committed, which is what Postgres
    // gives you by default. Transfers that arrive together all read the same sum.
    public String transferNaive(TransferRequest request) {
        return readCommitted.execute(status -> checkAndInsert("naive", request));
    }

    // The same code under a lock per account. The lock lives in this JVM and the
    // service runs as two instances, so two transfers still get in at a time.
    public String transferSynchronized(TransferRequest request) {
        synchronized (accountLocks.computeIfAbsent(request.accountId(), id -> new Object())) {
            return readCommitted.execute(status -> checkAndInsert("synchronized", request));
        }
    }

    // Locks the rows the sum is made of. Postgres doesn't allow "for update" on an
    // aggregate, so the rows are selected and added up here. The rows that would
    // change the sum are the ones nobody has inserted yet, and those can't be locked.
    public String transferForUpdate(TransferRequest request) {
        return readCommitted.execute(status -> {
            List<BigDecimal> amounts = jdbc.queryForList("""
                    select amount from transfer
                    where mode = 'forupdate' and account_id = ? and day = current_date
                    for update
                    """, BigDecimal.class, request.accountId());
            BigDecimal sentToday = amounts.stream().reduce(BigDecimal.ZERO, BigDecimal::add);
            return insertIfWithinLimit("forupdate", request, sentToday);
        });
    }

    // The naive code at repeatable read. Every transaction works on its own snapshot
    // and inserts its own row. No two of them touch the same row, so Postgres has
    // nothing to object to and all of them commit.
    public String transferRepeatable(TransferRequest request) {
        return repeatableRead.execute(status -> checkAndInsert("repeatable", request));
    }

    // Locks the account row before looking at the transfers. There is always an
    // account row, so there is always something to queue up on. The sum is read after
    // the lock is granted and sees what the previous holder committed.
    public String transferAccountLock(TransferRequest request) {
        return readCommitted.execute(status -> {
            jdbc.queryForObject("select id from account where id = ? for update",
                    Long.class, request.accountId());
            return checkAndInsert("accountlock", request);
        });
    }

    // Keeps a running total per account and day. The check and the increment are
    // one update, and the database runs updates of the same row one after another.
    // The amount is reserved before the risk check and nothing is locked during it.
    public String transferCounter(TransferRequest request) {
        jdbc.update("""
                insert into daily_usage (account_id, day, sent)
                values (?, current_date, 0)
                on conflict (account_id, day) do nothing
                """, request.accountId());
        int reserved = jdbc.update("""
                update daily_usage set sent = sent + ?
                where account_id = ? and day = current_date and sent + ? <= ?
                """, request.amount(), request.accountId(), request.amount(), limitOf(request.accountId()));
        if (reserved == 0) {
            throw limitExceeded();
        }
        riskCheck();
        return insertTransfer("counter", request);
    }

    // The naive code at serializable. Of the transfers that read the same sum, Postgres
    // lets one commit and fails the rest with SQLSTATE 40001. Those have to run again
    // from the start, risk check included.
    public String transferSerializable(TransferRequest request) {
        while (true) {
            try {
                return serializable.execute(status -> checkAndInsert("serializable", request));
            } catch (ConcurrencyFailureException e) {
                retries.incrementAndGet();
            }
        }
    }

    // What the variants have in common: add up what the account has sent today,
    // compare it with the limit, insert the transfer if it fits.
    private String checkAndInsert(String mode, TransferRequest request) {
        BigDecimal sentToday = jdbc.queryForObject("""
                select coalesce(sum(amount), 0) from transfer
                where mode = ? and account_id = ? and day = current_date
                """, BigDecimal.class, mode, request.accountId());
        return insertIfWithinLimit(mode, request, sentToday);
    }

    private String insertIfWithinLimit(String mode, TransferRequest request, BigDecimal sentToday) {
        if (sentToday.add(request.amount()).compareTo(limitOf(request.accountId())) > 0) {
            throw limitExceeded();
        }
        riskCheck();
        return insertTransfer(mode, request);
    }

    // Stands in for what a real transfer does between the limit check and the insert:
    // a fraud score, a call to the core banking system.
    private void riskCheck() {
        try {
            Thread.sleep(RISK_CHECK);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private BigDecimal limitOf(long accountId) {
        return jdbc.queryForObject("select daily_limit from account where id = ?", BigDecimal.class, accountId);
    }

    private String insertTransfer(String mode, TransferRequest request) {
        Long id = jdbc.queryForObject("""
                insert into transfer (mode, account_id, amount)
                values (?, ?, ?)
                returning id
                """, Long.class, mode, request.accountId(), request.amount());
        return "{\"transferId\":" + id + ",\"status\":\"accepted\"}";
    }

    private static ResponseStatusException limitExceeded() {
        return new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT, "daily limit exceeded");
    }

    // For one variant: transfers accepted, accounts that ended up over their limit,
    // the largest total any account sent, retries on this instance. Only the
    // serializable variant retries.
    public String stats(String mode) {
        String counts = jdbc.queryForObject("""
                select concat_ws(',',
                    (select count(*) from transfer where mode = ?),
                    (select count(*) from (
                        select 1 from transfer t join account a on a.id = t.account_id
                        where t.mode = ?
                        group by t.account_id, a.daily_limit
                        having sum(t.amount) > a.daily_limit) over_limit),
                    (select coalesce(max(total), 0) from (
                        select sum(amount) as total from transfer where mode = ?
                        group by account_id) totals))
                """, String.class, mode, mode, mode);
        return counts + "," + ("serializable".equals(mode) ? retries.get() : 0);
    }

    public void reset() {
        jdbc.execute("truncate transfer, daily_usage");
        retries.set(0);
    }
}
