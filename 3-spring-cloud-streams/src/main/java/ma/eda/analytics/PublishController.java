package ma.eda.analytics;

import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;

@RestController
public class PublishController {

    private static final Map<String, String> OUTPUTS = Map.of(
            "T1", "pageEventPublishT1-out-0",
            "T2", "pageEventPublishT2-out-0"
    );

    private final StreamBridge streamBridge;

    public PublishController(StreamBridge streamBridge) {
        this.streamBridge = streamBridge;
    }

    @GetMapping("/publish")
    public PageEvent publish(@RequestParam String name, @RequestParam String topic) {
        String binding = OUTPUTS.get(topic);
        if (binding == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Le topic doit être T1 ou T2.");
        }
        if (name.isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Le nom de la page est obligatoire.");
        }

        // T1 et T2 utilisent les mêmes événements JSON. T3 est réservé aux compteurs Long.
        PageEvent event = PageEvents.generate(name.strip());
        if (!streamBridge.send(binding, event)) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Envoi Kafka indisponible.");
        }
        return event;
    }
}
