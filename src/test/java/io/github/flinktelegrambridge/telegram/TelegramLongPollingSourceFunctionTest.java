package io.github.flinktelegrambridge.telegram;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.flinktelegrambridge.protocol.TelegramPayloads;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.telegram.telegrambots.meta.api.objects.File;
import org.telegram.telegrambots.meta.api.objects.Update;
import static org.junit.jupiter.api.Assertions.*;

class TelegramLongPollingSourceFunctionTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test void extractsLargestPhotoAndCaption() throws Exception {
        Update update = update("{\"update_id\":1,\"message\":{\"message_id\":2,\"date\":3,\"chat\":{\"id\":4,\"type\":\"private\"},\"caption\":\"caption\",\"photo\":[{\"file_id\":\"small\",\"file_size\":2,\"width\":10,\"height\":10},{\"file_id\":\"large\",\"file_size\":3,\"width\":20,\"height\":20}]}}");
        var result = TelegramLongPollingSourceFunction.normalizeUpdate(update, "bot", downloader("large"), 10);
        assertEquals("caption", result.text()); assertEquals(1, result.images().size());
        assertEquals("photo-1.jpg", result.images().getFirst().name()); assertEquals("YQ==", result.images().getFirst().data());
    }

    @Test void extractsSupportedImageDocument() throws Exception {
        Update update = update("{\"update_id\":1,\"message\":{\"message_id\":2,\"date\":3,\"chat\":{\"id\":4,\"type\":\"private\"},\"document\":{\"file_id\":\"doc\",\"mime_type\":\"image/png\",\"file_name\":\"chart.png\"}}}");
        var result = TelegramLongPollingSourceFunction.normalizeUpdate(update, "bot", downloader("doc"), 10);
        assertEquals(1, result.images().size()); assertEquals("image/png", result.images().getFirst().mediaType()); assertEquals("chart.png", result.images().getFirst().name());
    }

    @Test void downloadFailureSendsNoticeAndEmitsNoEnvelope() throws Exception {
        Update update = update("{\"update_id\":1,\"message\":{\"message_id\":2,\"date\":3,\"chat\":{\"id\":4,\"type\":\"private\"},\"photo\":[{\"file_id\":\"bad\",\"file_size\":2}]}}");
        List<String> notices = new ArrayList<>();
        TelegramMediaDownloader downloader = new TelegramMediaDownloader(new TelegramMediaDownloader.MediaClient() {
            public File getFile(String fileId) throws Exception { throw new IOException("download failed"); }
            public InputStream download(File file) { throw new UnsupportedOperationException(); }
            public void sendNotice(String chatId, String text) { notices.add(chatId + ":" + text); }
        }, 10);
        assertThrows(Exception.class, () -> TelegramLongPollingSourceFunction.normalizeUpdate(update, "bot", downloader, 10));
        assertEquals(1, notices.size()); // normalize failed before a TelegramInboundMessage/Envelope can exist.
    }

    private static Update update(String json) throws Exception { return JSON.readValue(json, Update.class); }
    private static TelegramMediaDownloader downloader(String expectedFileId) {
        return new TelegramMediaDownloader(new TelegramMediaDownloader.MediaClient() {
            public File getFile(String fileId) throws Exception {
                assertEquals(expectedFileId, fileId);
                return JSON.readValue("{\"file_id\":\"" + fileId + "\",\"file_path\":\"x\",\"file_size\":1}", File.class);
            }
            public InputStream download(File file) { return new ByteArrayInputStream(new byte[] {'a'}); }
            public void sendNotice(String chatId, String text) { fail("no failure expected"); }
        }, 10);
    }
}
