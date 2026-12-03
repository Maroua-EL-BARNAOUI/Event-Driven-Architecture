package ma.eda.analytics;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Date;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.function.Supplier;

@Slf4j
@Configuration(proxyBeanMethods = false)
public class PageEvents {

    private static final List<String> PAGES = List.of("P1", "P2", "P3");

    @Bean
    Consumer<PageEvent> pageEventConsumer() {
        return event -> log.info("Consumer T1 a reçu {}", event);
    }

    @Bean
    Supplier<PageEvent> pageEventSupplier() {
        return () -> {
            int page = ThreadLocalRandom.current().nextInt(PAGES.size());
            PageEvent event = generate(PAGES.get(page));
            log.info("Supplier T2 a généré {}", event);
            return event;
        };
    }

    static PageEvent generate(String name) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        return new PageEvent(name, "user-" + random.nextInt(1, 11), new Date(), random.nextLong(30, 301));
    }
}
