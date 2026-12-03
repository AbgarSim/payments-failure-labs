package idempotency;

import java.math.BigDecimal;

public record PaymentRequest(long merchantId, BigDecimal amount) {
}
