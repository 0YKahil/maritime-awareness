package dev.maritime.api.live;

import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.RawRef;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;

@WebMvcTest(LiveController.class)
@Import(LiveConfig.class)
@ActiveProfiles("test")
class LiveControllerTest {

    @Autowired
    MockMvcTester mvc;

    @Autowired
    LiveState state;

    @Test
    void snapshotListsVesselsAndStats() {
        long now = System.currentTimeMillis();
        var p = new Position("230000001", now, now, 60.1, 25.0, 12.0, 80.0, 80, 0, 0, true, new RawRef("ais.raw", 0, 1));
        state.onPosition(new EnrichedPosition(p, "FINLANDIA", null, null, 60, 175.0, now));

        assertThat(mvc.get().uri("/api/snapshot")).hasStatusOk().bodyJson()
                .extractingPath("$.vessels[0].name").isEqualTo("FINLANDIA");
        assertThat(mvc.get().uri("/api/snapshot")).bodyJson()
                .extractingPath("$.stats.vesselsTracked").isEqualTo(1);
    }

    @Test
    void unknownVesselIs404() {
        assertThat(mvc.get().uri("/api/vessels/999999999")).hasStatus(404);
    }
}
