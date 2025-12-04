package com.brian.notificationservice.service;

import com.brian.notificationservice.event.UserEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;
@Slf4j
@Component
public class NotificationListeners {

    private final ObjectMapper objectMapper;
    private final MailService mailService;

    public NotificationListeners(ObjectMapper objectMapper, MailService mailService) {
        this.objectMapper = objectMapper;
        this.mailService = mailService;
    }

    @KafkaListener(topicPartitions = @TopicPartition(topic = "user-events", partitions = {"0"}))
    public void handleSignupPartition(String message) {
        try {
            UserEvent event = objectMapper.readValue(message, UserEvent.class);
            String subject = "Welcome to MyApp, " + event.getName() + "!";
            String body = String.format("Hi %s,\n\nWelcome to MyApp! We're glad you joined on %s.\n\n— Brian's Notification Service",
                    event.getName(), event.getEventTime());
            mailService.sendEmail(event.getEmail(), subject, body);
            log.info("Sent signup email to " + event.getEmail());
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @KafkaListener(topicPartitions = @TopicPartition(topic = "user-events", partitions = {"1"}))
    public void handleLoginPartition(String message) {
        try {
            UserEvent event = objectMapper.readValue(message, UserEvent.class);
            String subject = "Welcome back, " + event.getName();
            String body = String.format("Hi %s,\n\nYou logged in at %s. If this wasn't you, secure your account.\n\n— Brian's Notification Service",
                    event.getName(), event.getEventTime());
            mailService.sendEmail(event.getEmail(), subject, body);
            log.info("Sent login email to " + event.getEmail());
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
