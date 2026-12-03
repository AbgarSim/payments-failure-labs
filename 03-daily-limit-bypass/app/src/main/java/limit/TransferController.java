package limit;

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

    // mode is naive, synchronized, forupdate, repeatable, accountlock, counter or serializable
    @PostMapping(path = "/{mode}/transfers", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public String transfer(@PathVariable String mode, @RequestBody TransferRequest request) {
        return switch (mode) {
            case "naive" -> transfers.transferNaive(request);
            case "synchronized" -> transfers.transferSynchronized(request);
            case "forupdate" -> transfers.transferForUpdate(request);
            case "repeatable" -> transfers.transferRepeatable(request);
            case "accountlock" -> transfers.transferAccountLock(request);
            case "counter" -> transfers.transferCounter(request);
            case "serializable" -> transfers.transferSerializable(request);
            default -> throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        };
    }

    // transfers accepted, accounts over their limit, largest daily total, retries on this instance
    @GetMapping("/{mode}/stats")
    public String stats(@PathVariable String mode) {
        return transfers.stats(mode);
    }

    @PostMapping("/reset")
    public void reset() {
        transfers.reset();
    }
}
