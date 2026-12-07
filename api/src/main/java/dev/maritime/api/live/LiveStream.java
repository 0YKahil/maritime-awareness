package dev.maritime.api.live;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Pushes a LiveUpdate to every connected browser once a second. */
public class LiveStream {

    private static final Logger log = LoggerFactory.getLogger(LiveStream.class);

    private final LiveState state;
    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    public LiveStream(LiveState state) {
        this.state = state;
    }

    public SseEmitter subscribe() {
        SseEmitter emitter = new SseEmitter(0L);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        emitters.add(emitter);
        return emitter;
    }

    @Scheduled(fixedRate = 1000)
    public void tick() {
        LiveUpdate update = state.drainUpdate();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("update").data(update));
            } catch (IOException | IllegalStateException e) {
                emitters.remove(emitter);
                log.debug("Dropped a disconnected client: {}", e.getMessage());
            }
        }
    }

    int clients() {
        return emitters.size();
    }
}
