package dev.maritime.api.live;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** Snapshot, per-vessel detail and the live update stream for the map. */
@RestController
@RequestMapping("/api")
public class LiveController {

    private final LiveState state;
    private final LiveStream stream;

    public LiveController(LiveState state, LiveStream stream) {
        this.state = state;
        this.stream = stream;
    }

    @GetMapping("/snapshot")
    public Snapshot snapshot() {
        return state.snapshot();
    }

    @GetMapping("/tracks")
    public Tracks tracks() {
        return state.tracks();
    }

    @GetMapping("/vessels/{mmsi}")
    public ResponseEntity<VesselDetail> vessel(@PathVariable String mmsi) {
        VesselDetail detail = state.detail(mmsi);
        return detail == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(detail);
    }

    @GetMapping("/stream")
    public SseEmitter stream() {
        return stream.subscribe();
    }
}
