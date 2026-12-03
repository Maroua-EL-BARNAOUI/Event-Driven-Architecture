package ma.eda.analytics;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.Stores;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Duration;
import java.util.function.Function;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class PageAnalytics {

    static final String STORE = "page-count";
    static final Duration WINDOW_SIZE = Duration.ofSeconds(5);
    private static final Duration WINDOW_STEP = Duration.ofSeconds(1);

    @Bean
    Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
        return events -> events
                .filter((key, event) -> event != null && event.getName() != null && !event.getName().isBlank()
                        && event.getDuration() > 100)
                .groupBy((key, event) -> event.getName(), Grouped.with(Serdes.String(), new PageEventSerde()))
                // Chaque fenêtre dure cinq secondes et démarre une seconde après la précédente.
                .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE).advanceBy(WINDOW_STEP))
                // Le journal Kafka permet de restaurer le magasin en mémoire après un redémarrage.
                .count(Materialized.<String, Long>as(
                                Stores.inMemoryWindowStore(STORE, Duration.ofMinutes(1), WINDOW_SIZE, false))
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Long()))
                .toStream()
                .selectKey((window, count) -> window.key() + "@" + window.window().startTime());
    }
}
