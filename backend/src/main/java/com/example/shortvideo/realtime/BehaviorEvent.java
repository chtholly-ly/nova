package com.example.shortvideo.realtime;

import java.time.Instant;
import java.util.Map;

public record BehaviorEvent(
        String eventId,
        String userId,
        String videoId,
        String eventType,
        Map<String, Object> properties,
        Instant occurredAt
) {
}
