package stampede;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class VolumeController {

    private final VolumeService volumes;

    public VolumeController(VolumeService volumes) {
        this.volumes = volumes;
    }

    // mode is naive, jitter, locked or stale
    @GetMapping("/{mode}/merchants/{id}/volume")
    public String volume(@PathVariable String mode, @PathVariable long id) throws InterruptedException {
        return switch (mode) {
            case "naive" -> volumes.getNaive(id);
            case "jitter" -> volumes.getJitter(id);
            case "locked" -> volumes.getLocked(id);
            case "stale" -> volumes.getStale(id);
            default -> throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        };
    }

    // number of database queries since the last reset
    @GetMapping("/stats")
    public String stats() {
        return String.valueOf(volumes.dbQueries());
    }

    @PostMapping("/reset")
    public void reset() {
        volumes.reset();
    }
}
