package ma.eda.analytics;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@RestController
public class AnalyticsController {

    private final InteractiveQueryService queries;
    private final Set<SseEmitter> subscribers = ConcurrentHashMap.newKeySet();

    public AnalyticsController(InteractiveQueryService queries) {
        this.queries = queries;
    }

    @GetMapping(value = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter analytics() {
        SseEmitter subscriber = new SseEmitter(0L);
        subscriber.onCompletion(() -> subscribers.remove(subscriber));
        subscriber.onError(error -> subscribers.remove(subscriber));
        subscriber.onTimeout(subscriber::complete);
        subscribers.add(subscriber);
        return subscriber;
    }

    @Scheduled(fixedRate = 1000)
    void broadcast() {
        if (subscribers.isEmpty()) {
            return;
        }

        try {
            Snapshot snapshot = snapshot();
            subscribers.forEach(subscriber -> send(subscriber, SseEmitter.event().name("analytics").data(snapshot)));
        } catch (IllegalStateException | InvalidStateStoreException e) {
            // Le magasin peut être indisponible pendant le démarrage ou un rééquilibrage.
            log.debug("Magasin Kafka Streams temporairement indisponible", e);
            subscribers.forEach(subscriber -> send(subscriber, SseEmitter.event().comment("Magasin en préparation")));
        }
    }

    private Snapshot snapshot() {
        Instant end = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Instant start = end.minus(PageAnalytics.WINDOW_SIZE);
        ReadOnlyWindowStore<String, Long> store = queries.getQueryableStore(
                PageAnalytics.STORE, QueryableStoreTypes.windowStore());

        // Une lecture pour tous les abonnés, sur la dernière fenêtre complète de cinq secondes.
        Map<String, Long> counts = new TreeMap<>();
        try (var windows = store.fetchAll(start, start)) {
            while (windows.hasNext()) {
                var entry = windows.next();
                counts.merge(entry.key.key(), entry.value, Long::sum);
            }
        }
        return new Snapshot(end.toEpochMilli(), counts);
    }

    private void send(SseEmitter subscriber, SseEmitter.SseEventBuilder event) {
        try {
            subscriber.send(event);
        } catch (IOException | IllegalStateException e) {
            subscribers.remove(subscriber);
        }
    }

    public record Snapshot(long windowEnd, Map<String, Long> counts) {
    }
}
