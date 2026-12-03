package idempotency;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class PaymentController {

    private final PaymentService payments;

    public PaymentController(PaymentService payments) {
        this.payments = payments;
    }

    // mode is naive, unique or claim
    @PostMapping(path = "/{mode}/payments", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public String pay(@PathVariable String mode,
                      @RequestHeader("Idempotency-Key") String key,
                      @RequestBody PaymentRequest request) throws InterruptedException {
        return switch (mode) {
            case "naive" -> payments.payNaive(key, request);
            case "unique" -> payments.payUnique(key, request);
            case "claim" -> payments.payClaim(key, request);
            default -> throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        };
    }

    // processor charges, payments charged twice, payment rows, 409 responses
    @GetMapping("/{mode}/stats")
    public String stats(@PathVariable String mode) {
        return payments.stats(mode);
    }

    @PostMapping("/reset")
    public void reset() {
        payments.reset();
    }
}
