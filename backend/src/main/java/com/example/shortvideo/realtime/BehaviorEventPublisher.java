package com.example.shortvideo.realtime;

import com.example.shortvideo.service.BehaviorLogService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class BehaviorEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(BehaviorEventPublisher.class);

    private final BehaviorLogService behaviorLogService;

    public BehaviorEventPublisher(BehaviorLogService behaviorLogService) {
        this.behaviorLogService = behaviorLogService;
    }

    public void publish(BehaviorEvent event) {
        behaviorLogService.recordEvent(event);
        log.info("behavior-event user={} video={} type={}", event.userId(), event.videoId(), event.eventType());
    }
}
