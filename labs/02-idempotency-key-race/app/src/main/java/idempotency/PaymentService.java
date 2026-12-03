package idempotency;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

// Takes a payment: charges the card at the processor, then stores the payment.
// The client sends an idempotency key with it, so a retry must not charge the card again.
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private static final Duration PROCESSOR_FAST = Duration.ofMillis(100);
    private static final Duration PROCESSOR_SLOW = Duration.ofMillis(1500);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final AtomicInteger processorCalls = new AtomicInteger();
    private final AtomicInteger conflicts = new AtomicInteger();

    public PaymentService(JdbcTemplate jdbc, TransactionTemplate tx) {
        this.jdbc = jdbc;
        this.tx = tx;
    }

    // Check, then act. A retry that arrives while the first request is still at the
    // processor finds no payment, so it charges the card again.
    public String payNaive(String key, PaymentRequest request) throws InterruptedException {
        String existing = findPayment("naive", key);
        if (existing != null) {
            return existing;
        }
        charge("naive", key, request.amount());
        return insertPayment("naive", key, request);
    }

    // The same code on top of a unique index on the key. The index rejects the second
    // payment row, but by then the processor has charged the card twice.
    public String payUnique(String key, PaymentRequest request) throws InterruptedException {
        String existing = findPayment("unique", key);
        if (existing != null) {
            return existing;
        }
        charge("unique", key, request.amount());
        try {
            return insertPayment("unique", key, request);
        } catch (DuplicateKeyException e) {
            return findPayment("unique", key);
        }
    }

    // The key is claimed with an insert before anything else happens. The primary key
    // lets one request through. A duplicate gets no row and never reaches the processor.
    public String payClaim(String key, PaymentRequest request) throws InterruptedException {
        String hash = hash(request);
        int claimed = jdbc.update("""
                insert into idempotency_key (key, request_hash, status)
                values (?, ?, 'IN_PROGRESS')
                on conflict (key) do nothing
                """, key, hash);
        if (claimed == 0) {
            return storedResponse(key, hash);
        }
        charge("claim", key, request.amount());
        // the payment and the response stored under the key are committed together
        return tx.execute(status -> {
            String response = insertPayment("claim", key, request);
            jdbc.update("update idempotency_key set status = 'COMPLETED', response = ? where key = ?",
                    response, key);
            return response;
        });
    }

    // Somebody else has the key. What this request gets depends on how far they are.
    private String storedResponse(String key, String hash) {
        Map<String, Object> row = jdbc.queryForMap(
                "select request_hash, status, response from idempotency_key where key = ?", key);
        if (!hash.equals(row.get("request_hash"))) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "this key was used for another request");
        }
        if (!"COMPLETED".equals(row.get("status"))) {
            conflicts.incrementAndGet();
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "a request with this key is in progress");
        }
        return (String) row.get("response");
    }

    // Stands in for the card processor. Every 10th call is slow. A charge can't be
    // taken back: the row is written on its own, outside of any transaction of ours.
    private void charge(String mode, String key, BigDecimal amount) throws InterruptedException {
        boolean slow = processorCalls.incrementAndGet() % 10 == 0;
        if (slow) {
            log.info("{}: slow processor call for key {}", mode, key);
        }
        Thread.sleep(slow ? PROCESSOR_SLOW : PROCESSOR_FAST);
        jdbc.update("insert into processor_charge (mode, idempotency_key, amount) values (?, ?, ?)",
                mode, key, amount);
    }

    private String findPayment(String mode, String key) {
        List<Long> ids = jdbc.queryForList(
                "select id from payment where mode = ? and idempotency_key = ? order by id",
                Long.class, mode, key);
        return ids.isEmpty() ? null : response(ids.getFirst());
    }

    private String insertPayment(String mode, String key, PaymentRequest request) {
        Long id = jdbc.queryForObject("""
                insert into payment (mode, idempotency_key, merchant_id, amount)
                values (?, ?, ?, ?)
                returning id
                """, Long.class, mode, key, request.merchantId(), request.amount());
        return response(id);
    }

    private static String response(long paymentId) {
        return "{\"paymentId\":" + paymentId + ",\"status\":\"captured\"}";
    }

    // Fingerprint of the request, so that a key can't be reused for a different payment.
    private static String hash(PaymentRequest request) {
        String canonical = request.merchantId() + ":" + request.amount().stripTrailingZeros().toPlainString();
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // For one variant: charges at the processor, payments charged more than once,
    // payment rows, 409 responses. Only the claim variant answers 409.
    public String stats(String mode) {
        String counts = jdbc.queryForObject("""
                select concat_ws(',',
                    (select count(*) from processor_charge where mode = ?),
                    (select count(*) from (
                        select 1 from processor_charge where mode = ?
                        group by idempotency_key having count(*) > 1) charged_twice),
                    (select count(*) from payment where mode = ?))
                """, String.class, mode, mode, mode);
        return counts + "," + ("claim".equals(mode) ? conflicts.get() : 0);
    }

    public void reset() {
        jdbc.execute("truncate payment, processor_charge, idempotency_key");
        processorCalls.set(0);
        conflicts.set(0);
    }
}
