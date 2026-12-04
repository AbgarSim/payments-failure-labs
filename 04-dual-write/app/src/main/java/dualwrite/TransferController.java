package dualwrite;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class TransferController {

    private final TransferService transfers;

    public TransferController(TransferService transfers) {
        this.transfers = transfers;
    }

    // mode is naive, intx, aftercommit, eager, outbox or reconcile
    @PostMapping(path = "/{mode}/transfers", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public String transfer(@PathVariable String mode, @RequestBody TransferRequest request) {
        return switch (mode) {
            case "naive" -> transfers.transferNaive(request);
            case "intx", "eager", "reconcile" -> transfers.transferInTx(mode, request);
            case "aftercommit" -> transfers.transferAfterCommit(request);
            case "outbox" -> transfers.transferOutbox(request);
            default -> throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        };
    }

    // transfers, lost, phantom, reversed, delivered again, slowest booking in ms
    @GetMapping("/{mode}/stats")
    public String stats(@PathVariable String mode) {
        return transfers.stats(mode);
    }

    @PostMapping("/reset")
    public void reset() {
        transfers.reset();
    }

    // Stops the JVM on the spot, the way an OOM kill does. No shutdown hook runs and
    // whatever the producer still has in its buffer is gone.
    @PostMapping("/crash")
    public void crash() {
        Runtime.getRuntime().halt(1);
    }
}
