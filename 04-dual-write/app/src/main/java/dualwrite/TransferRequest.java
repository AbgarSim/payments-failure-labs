package dualwrite;

import java.math.BigDecimal;

public record TransferRequest(long accountId, BigDecimal amount) {
}
