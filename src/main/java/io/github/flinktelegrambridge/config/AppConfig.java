package io.github.flinktelegrambridge.config;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;

/** Bridge configuration. System properties override environment, which overrides properties. */
public final class AppConfig {
    private static final AppConfig INSTANCE = loadConfig();
    private final String redisUri, redisUsername, redisPassword, inboundStream, outboundStream, consumerGroup;
    private final long idleWaitMillis, callbackRegistryTtlSeconds, telegramOutboundRetryInitialBackoffMillis, telegramInboundImageMaxBytes, telegramOutboundImageMaxBytes, telegramInboundImageConnectTimeoutMillis, telegramInboundImageReadTimeoutMillis, telegramInboundImageCallTimeoutMillis;
    private final int telegramOutboundMaxAttempts, telegramInboundImageMaxCount;
    private final boolean inboundPrivateOnly, groupMessageEnabled, telegramOutboundDeadLetterEnabled;
    private final Set<Long> inboundAllowedUserIds;
    private final String telegramOutboundDeadLetterStream;
    private final String legacyToken, defaultChatId;
    private final List<TelegramBotConfig> telegramBots;
    public record TelegramBotConfig(String id, String token, String defaultChatId) implements Serializable {}
    private AppConfig(Properties p) {
        redisUri = value(p, "redis.uri", "REDIS_URI", "flink.telegram.bridge.redis.uri", "redis://localhost:6379");
        redisUsername = value(p, "redis.username", "REDIS_USERNAME", "flink.telegram.bridge.redis.username", "");
        redisPassword = value(p, "redis.password", "REDIS_PASSWORD", "flink.telegram.bridge.redis.password", "");
        inboundStream = value(p, "harness.redis.inbound-stream", "HARNESS_REDIS_INBOUND_STREAM", "flink.telegram.bridge.inboundStream", "harness:inbound");
        outboundStream = value(p, "harness.redis.outbound-stream", "HARNESS_REDIS_OUTBOUND_STREAM", "flink.telegram.bridge.outboundStream", "harness:outbound");
        consumerGroup = value(p, "harness.redis.consumer-group", "HARNESS_REDIS_CONSUMER_GROUP", "flink.telegram.bridge.consumerGroup", "flink-harness-inbound");
        idleWaitMillis = Long.parseLong(value(p, "redis.queue.consumer.idle-wait-millis", "REDIS_QUEUE_CONSUMER_IDLE_WAIT_MILLIS", "flink.telegram.bridge.idleWaitMillis", "1000"));
        callbackRegistryTtlSeconds = Long.parseLong(value(p, "telegram.callback-registry-ttl-seconds", "TELEGRAM_CALLBACK_REGISTRY_TTL_SECONDS", "flink.telegram.bridge.telegram.callbackRegistryTtlSeconds", "86400"));
        telegramOutboundMaxAttempts = Math.max(1, Integer.parseInt(value(p, "telegram.outbound.max-attempts", "TELEGRAM_OUTBOUND_MAX_ATTEMPTS", "flink.telegram.bridge.telegram.outboundMaxAttempts", "3")));
        telegramOutboundRetryInitialBackoffMillis = Math.max(0L, Long.parseLong(value(p, "telegram.outbound.retry-initial-backoff-millis", "TELEGRAM_OUTBOUND_RETRY_INITIAL_BACKOFF_MILLIS", "flink.telegram.bridge.telegram.outboundRetryInitialBackoffMillis", "500")));
        telegramOutboundDeadLetterEnabled = parseBooleanDefaultTrue(value(p, "telegram.outbound.dead-letter.enabled", "TELEGRAM_OUTBOUND_DEAD_LETTER_ENABLED", "flink.telegram.bridge.telegram.outboundDeadLetterEnabled", "true"));
        telegramOutboundDeadLetterStream = value(p, "telegram.outbound.dead-letter.stream", "TELEGRAM_OUTBOUND_DEAD_LETTER_STREAM", "flink.telegram.bridge.telegram.outboundDeadLetterStream", "harness:outbound:dead-letter");
        telegramInboundImageMaxBytes = Math.max(1L, Long.parseLong(value(p, "telegram.inbound.image.max-bytes", "TELEGRAM_INBOUND_IMAGE_MAX_BYTES", "flink.telegram.bridge.telegram.inboundImageMaxBytes", "10485760")));
        telegramInboundImageMaxCount = Math.max(1, Integer.parseInt(value(p, "telegram.inbound.image.max-count", "TELEGRAM_INBOUND_IMAGE_MAX_COUNT", "flink.telegram.bridge.telegram.inboundImageMaxCount", "10")));
        telegramInboundImageConnectTimeoutMillis = Math.max(1L, Long.parseLong(value(p, "telegram.inbound.image.connect-timeout-millis", "TELEGRAM_INBOUND_IMAGE_CONNECT_TIMEOUT_MILLIS", "flink.telegram.bridge.telegram.inboundImageConnectTimeoutMillis", "10000")));
        telegramInboundImageReadTimeoutMillis = Math.max(1L, Long.parseLong(value(p, "telegram.inbound.image.read-timeout-millis", "TELEGRAM_INBOUND_IMAGE_READ_TIMEOUT_MILLIS", "flink.telegram.bridge.telegram.inboundImageReadTimeoutMillis", "30000")));
        telegramInboundImageCallTimeoutMillis = Math.max(1L, Long.parseLong(value(p, "telegram.inbound.image.call-timeout-millis", "TELEGRAM_INBOUND_IMAGE_CALL_TIMEOUT_MILLIS", "flink.telegram.bridge.telegram.inboundImageCallTimeoutMillis", "60000")));
        telegramOutboundImageMaxBytes = Math.max(1L, Long.parseLong(value(p, "telegram.outbound.image.max-bytes", "TELEGRAM_OUTBOUND_IMAGE_MAX_BYTES", "flink.telegram.bridge.telegram.outboundImageMaxBytes", "10485760")));
        inboundPrivateOnly = parseBooleanDefaultTrue(value(p, "telegram.inbound.private-only", "TELEGRAM_INBOUND_PRIVATE_ONLY", "flink.telegram.bridge.telegram.inboundPrivateOnly", "true"));
        inboundAllowedUserIds = parseInboundAllowedUserIds(value(p, "telegram.inbound.allowed-user-ids", "TELEGRAM_INBOUND_ALLOWED_USER_IDS", "flink.telegram.bridge.telegram.inboundAllowedUserIds", ""));
        groupMessageEnabled = parseBooleanDefaultFalse(value(p, "telegram.group-message.enabled", "TELEGRAM_GROUP_MESSAGE_ENABLED", "flink.telegram.bridge.telegram.groupMessageEnabled", "false"));
        legacyToken = value(p, "telegram.bot-token", "TELEGRAM_BOT_TOKEN", "flink.telegram.bridge.telegram.botToken", "");
        defaultChatId = value(p, "telegram.outbound.default-chat-id", "TELEGRAM_OUTBOUND_DEFAULT_CHAT_ID", "flink.telegram.bridge.telegram.defaultChatId", "");
        telegramBots = resolveBots(p, legacyToken, defaultChatId);
    }
    public static AppConfig load() { return INSTANCE; }
    public String redisUri() { return redisUri; } public String redisUsername() { return redisUsername; } public String redisPassword() { return redisPassword; }
    public String harnessRedisInboundStream() { return inboundStream; } public String harnessRedisOutboundStream() { return outboundStream; }
    public String harnessRedisConsumerGroup() { return consumerGroup; } public long redisQueueConsumerIdleWaitMillis() { return idleWaitMillis; }
    public long callbackRegistryTtlSeconds() { return callbackRegistryTtlSeconds; }
    public int telegramOutboundMaxAttempts() { return telegramOutboundMaxAttempts; }
    public long telegramOutboundRetryInitialBackoffMillis() { return telegramOutboundRetryInitialBackoffMillis; }
    public boolean telegramOutboundDeadLetterEnabled() { return telegramOutboundDeadLetterEnabled; }
    public String telegramOutboundDeadLetterStream() { return telegramOutboundDeadLetterStream; }
    public long telegramInboundImageMaxBytes() { return telegramInboundImageMaxBytes; }
    public int telegramInboundImageMaxCount() { return telegramInboundImageMaxCount; }
    public long telegramInboundImageConnectTimeoutMillis() { return telegramInboundImageConnectTimeoutMillis; }
    public long telegramInboundImageReadTimeoutMillis() { return telegramInboundImageReadTimeoutMillis; }
    public long telegramInboundImageCallTimeoutMillis() { return telegramInboundImageCallTimeoutMillis; }
    public long telegramOutboundImageMaxBytes() { return telegramOutboundImageMaxBytes; }
    public boolean inboundPrivateOnly() { return inboundPrivateOnly; }
    public Set<Long> inboundAllowedUserIds() { return inboundAllowedUserIds; }
    public boolean groupMessageEnabled() { return groupMessageEnabled; }
    public List<TelegramBotConfig> telegramBots() { return telegramBots; }
    public Set<String> telegramBotIds() { return telegramBots.stream().map(TelegramBotConfig::id).collect(java.util.stream.Collectors.toUnmodifiableSet()); }
    public String telegramBotToken() { if (!telegramBots.isEmpty()) return telegramBots.get(0).token(); if (legacyToken.isBlank()) throw new IllegalStateException("Telegram bot credential is required"); return legacyToken; }
    public String telegramOutboundDefaultChatId() { return telegramBots.isEmpty() ? defaultChatId : telegramBots.get(0).defaultChatId(); }
    private static List<TelegramBotConfig> resolveBots(Properties p, String legacyToken, String defaultChatId) {
        List<TelegramBotConfig> bots = new ArrayList<>();
        for (int n=1;n<=16;n++) { String prefix="telegram.bots."+n+"."; String token=value(p,prefix+"token","TELEGRAM_BOT_"+n+"_TOKEN","flink.telegram.bridge.telegram.bots."+n+".token",""); if (!token.isBlank()) bots.add(new TelegramBotConfig(value(p,prefix+"id","TELEGRAM_BOT_"+n+"_ID","flink.telegram.bridge.telegram.bots."+n+".id","bot-"+n), token, value(p,prefix+"default-chat-id","TELEGRAM_BOT_"+n+"_DEFAULT_CHAT_ID","flink.telegram.bridge.telegram.bots."+n+".default-chat-id", defaultChatId))); }
        if (bots.isEmpty() && !legacyToken.isBlank()) bots.add(new TelegramBotConfig("personal", legacyToken, defaultChatId));
        return List.copyOf(bots);
    }
    private static AppConfig loadConfig() { Properties p=new Properties(); try(InputStream in=AppConfig.class.getClassLoader().getResourceAsStream("application.properties")){if(in!=null)p.load(in);}catch(IOException e){throw new UncheckedIOException(e);} return new AppConfig(p); }
    private static boolean parseBooleanDefaultTrue(String value) { String v = value == null ? "" : value.trim(); return !"false".equalsIgnoreCase(v); }
    private static boolean parseBooleanDefaultFalse(String value) { String v = value == null ? "" : value.trim(); return "true".equalsIgnoreCase(v); }
    private static Set<Long> parseInboundAllowedUserIds(String value) {
        Set<Long> userIds = new LinkedHashSet<>();
        for (String entry : value.split(",")) {
            String token = entry.trim();
            if (token.isEmpty()) continue;
            try {
                long userId = Long.parseLong(token);
                if (userId <= 0) {
                    throw new IllegalArgumentException("Invalid Telegram inbound allowed user ID: " + token);
                }
                userIds.add(userId);
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException("Invalid Telegram inbound allowed user ID: " + token, exception);
            }
        }
        return Set.copyOf(userIds);
    }
    private static String value(Properties p,String key,String env,String sys,String fallback) { String v=System.getProperty(sys); if(v==null||v.isBlank())v=System.getenv(env); if(v==null||v.isBlank())v=p.getProperty(key); return v==null||v.isBlank()?fallback:v.trim(); }
}
