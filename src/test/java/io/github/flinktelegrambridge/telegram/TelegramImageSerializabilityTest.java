package io.github.flinktelegrambridge.telegram;

import io.github.flinktelegrambridge.config.AppConfig;
import java.io.Serializable;
import java.util.List;
import org.apache.flink.api.common.ExecutionConfig.ClosureCleanerLevel;
import org.apache.flink.api.java.ClosureCleaner;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class TelegramImageSerializabilityTest {
    @Test void closureCleansAndSerializesAllPipelineOperators() throws Exception {
        assertClean(new TelegramLongPollingSourceFunction("bot", "token"));
        assertClean(new TelegramToHarnessEnvelopeFunction());
        assertClean(new HarnessRedisStreamSinkFunction("harness:inbound"));
        assertClean(new HarnessOutboundSourceFunction());
        assertClean(new TelegramMessageSinkFunction(List.of(new AppConfig.TelegramBotConfig("bot", "token", "1"))));
    }
    private static <T extends Serializable> void assertClean(T operator) throws Exception {
        assertNotNull(InstantiationUtil.deserializeObject(InstantiationUtil.serializeObject(operator), TelegramImageSerializabilityTest.class.getClassLoader()));
        ClosureCleaner.clean(operator, ClosureCleanerLevel.RECURSIVE, true);
        assertNotNull(InstantiationUtil.deserializeObject(InstantiationUtil.serializeObject(operator), TelegramImageSerializabilityTest.class.getClassLoader()));
    }
}
