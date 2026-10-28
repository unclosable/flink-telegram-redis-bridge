package io.github.flinktelegrambridge.protocol;

import static org.junit.jupiter.api.Assertions.*;
import io.github.flinktelegrambridge.service.HarnessInboundRouter;
import java.util.List;
import org.junit.jupiter.api.Test;

class ImageEnvelopeTest {
    @Test void inboundImagesKeepCaptionAndOrder() throws Exception {
        var inbound = new TelegramPayloads.TelegramInboundMessage("telegram", "bot", "message", 1, 2, "3", "private", null, 4L, null, null, "caption", 5, "{}", null, null, null,
                List.of(new TelegramPayloads.TelegramInboundImage("image/jpeg", "a.jpg", 1, 2, "YQ=="), new TelegramPayloads.TelegramInboundImage("image/png", "b.png", null, null, "Yg==")));
        var envelope = HarnessEnvelope.fromInbound(inbound);
        assertEquals("caption", envelope.content().path("text").asText());
        assertEquals("a.jpg", envelope.content().path("images").get(0).path("name").asText());
        assertEquals("Yg==", envelope.content().path("images").get(1).path("data").asText());
        String json = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(envelope);
        HarnessEnvelope reparsed = new com.fasterxml.jackson.databind.ObjectMapper().readValue(json, HarnessEnvelope.class);
        assertEquals("a.jpg", reparsed.content().path("images").get(0).path("name").asText());
        assertEquals("Yg==", reparsed.content().path("images").get(1).path("data").asText());
    }
    @Test void photoOnlyInboundRoutesButBlankTextWithoutImageDoesNot() {
        var image = new TelegramPayloads.TelegramInboundImage("image/jpeg", "a.jpg", null, null, "YQ==");
        var photoOnly = new TelegramPayloads.TelegramInboundMessage("telegram", "", "message", 1, 2, "3", "private", null, 4L, null, null, "", 5, "{}", null, null, null, List.of(image));
        var blank = new TelegramPayloads.TelegramInboundMessage("telegram", "", "message", 1, 2, "3", "private", null, 4L, null, null, "", 5, "{}", null, null, null, List.of());
        HarnessInboundRouter router = new HarnessInboundRouter(null, true);
        assertTrue(router.route(photoOnly).isPresent());
        assertTrue(router.route(blank).isEmpty());
    }
}
