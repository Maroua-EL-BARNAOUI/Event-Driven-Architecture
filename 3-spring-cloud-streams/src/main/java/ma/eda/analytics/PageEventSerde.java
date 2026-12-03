package ma.eda.analytics;

import org.springframework.kafka.support.serializer.JsonSerde;

public class PageEventSerde extends JsonSerde<PageEvent> {

    public PageEventSerde() {
        super(PageEvent.class);
        ignoreTypeHeaders();
    }
}
