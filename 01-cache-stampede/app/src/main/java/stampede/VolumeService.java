package stampede;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

// A merchant's payment volume over the last 24 hours.
// It is checked against the merchant's limit on every payment, so it is cached.
@Service
public class VolumeService {

    private static final Logger log = LoggerFactory.getLogger(VolumeService.class);

    private static final Duration TTL = Duration.ofSeconds(5);
    private static final Duration LOCK_TTL = Duration.ofSeconds(10);
    private static final Duration STALE_TTL = Duration.ofSeconds(60);

    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;
    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicInteger dbQueries = new AtomicInteger();

    public VolumeService(JdbcTemplate jdbc, StringRedisTemplate redis) {
        this.jdbc = jdbc;
        this.redis = redis;
    }

    // Plain cache-aside. Every caller that misses goes to the database.
    public String getNaive(long merchantId) {
        return cacheAside(merchantId, TTL);
    }

    // Cache-aside with a TTL of 4 to 6 seconds. Jitter keeps keys that were written
    // together from expiring together. It does nothing for a single hot key.
    public String getJitter(long merchantId) {
        long jitterMillis = ThreadLocalRandom.current().nextLong(-1000, 1000);
        return cacheAside(merchantId, TTL.plusMillis(jitterMillis));
    }

    // Only the caller holding the lock goes to the database. The rest poll the cache.
    public String getLocked(long merchantId) throws InterruptedException {
        String key = "volume:" + merchantId;
        String lock = key + ":lock";
        while (true) {
            String volume = redis.opsForValue().get(key);
            if (volume != null) {
                return volume;
            }
            if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(lock, "1", LOCK_TTL))) {
                try {
                    // cacheAside reads the cache again: it may have been filled
                    // between our miss and getting the lock
                    return cacheAside(merchantId, TTL);
                } finally {
                    redis.delete(lock);
                }
            }
            Thread.sleep(50);
        }
    }

    // The value stays in Redis for a minute, and a separate marker with the normal TTL
    // says whether it is still fresh. The caller that finds the marker gone puts it back
    // and refreshes the value in the background. Until that is done everyone, including
    // that caller, gets the old value.
    public String getStale(long merchantId) throws InterruptedException {
        String key = "volume:" + merchantId;
        String fresh = key + ":fresh";
        while (true) {
            String volume = redis.opsForValue().get(key);
            boolean refresh = Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(fresh, "1", TTL));
            if (volume != null) {
                if (refresh) {
                    background.execute(() -> redis.opsForValue().set(key, queryDb(merchantId), STALE_TTL));
                }
                return volume;
            }
            // Nothing cached at all, so there is no old value to hand out.
            // Whoever set the marker loads it, the others wait.
            if (refresh) {
                volume = queryDb(merchantId);
                redis.opsForValue().set(key, volume, STALE_TTL);
                return volume;
            }
            Thread.sleep(50);
        }
    }

    private String cacheAside(long merchantId, Duration ttl) {
        String key = "volume:" + merchantId;
        String volume = redis.opsForValue().get(key);
        if (volume == null) {
            volume = queryDb(merchantId);
            redis.opsForValue().set(key, volume, ttl);
        }
        return volume;
    }

    private String queryDb(long merchantId) {
        log.info("db query #{} for merchant {}", dbQueries.incrementAndGet(), merchantId);
        // pg_sleep stands in for a payments table far bigger than the demo's
        return jdbc.queryForObject("""
                select coalesce(sum(amount), 0)
                from payment, pg_sleep(1)
                where merchant_id = ? and created_at > now() - interval '24 hours'
                """, String.class, merchantId);
    }

    public int dbQueries() {
        return dbQueries.get();
    }

    // "volume:*" also matches the lock and the freshness marker
    public void reset() {
        redis.delete(redis.keys("volume:*"));
        dbQueries.set(0);
    }
}
