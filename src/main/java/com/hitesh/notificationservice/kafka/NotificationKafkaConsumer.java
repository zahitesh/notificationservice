package com.hitesh.notificationservice.kafka;

import com.hitesh.notificationservice.delivery.MockNotificationDispatcher;
import com.hitesh.notificationservice.model.Notification;
import com.hitesh.notificationservice.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationKafkaConsumer {

    private final ObjectMapper objectMapper;
    private final NotificationRepository notificationRepository;
    private final MockNotificationDispatcher dispatcher;

    @KafkaListener(
            topics = "${app.kafka.topics.order-status-updated:order.status.updated}",
            groupId = "${spring.kafka.consumer.group-id:notification-service-group}"
    )
    public void onOrderStatusUpdated(String payload) {
        try {
            JsonNode node = objectMapper.readTree(payload);
            String eventId = text(node, "eventId");
            if (eventId != null && notificationRepository.existsBySourceEventId("order-" + eventId)) {
                return;
            }
            String orderNumber = text(node, "orderNumber");
            String currentStatus = text(node, "currentStatus");
            String description = text(node, "description");
            String trackingNumber = text(node, "trackingNumber");
            String userId = text(node, "userId");
            String email = text(node, "userEmail");
            String subject = "Order " + orderNumber + " update: " + currentStatus;
            String message = description + (trackingNumber != null ? " (Tracking: " + trackingNumber + ")" : "");

            var delivery = dispatcher.dispatchEmailAndPush(email, userId, subject, message);

            notificationRepository.save(Notification.builder()
                    .sourceEventId(eventId != null ? "order-" + eventId : null)
                    .userId(userId)
                    .recipientEmail(email)
                    .orderNumber(orderNumber)
                    .channel("EMAIL_AND_PUSH")
                    .notificationType("ORDER_" + currentStatus)
                    .subject(subject)
                    .message(message)
                    .provider(delivery.provider())
                    .deliveryStatus(delivery.status())
                    .externalMessageId(delivery.externalMessageId())
                    .createdAt(Instant.now())
                    .build());
        } catch (Exception ex) {
            log.error("Failed to process order status notification: {}", ex.getMessage(), ex);
        }
    }

    @KafkaListener(
            topics = "${app.kafka.topics.payment-events:payment.events}",
            groupId = "${spring.kafka.consumer.group-id:notification-service-group}"
    )
    public void onPaymentEvent(String payload) {
        try {
            JsonNode node = objectMapper.readTree(payload);
            String eventId = text(node, "eventId");
            if (eventId != null && notificationRepository.existsBySourceEventId("pay-" + eventId)) {
                return;
            }
            String eventType = text(node, "eventType");
            String orderNumber = text(node, "orderNumber");
            String receiptNumber = text(node, "receiptNumber");
            String transactionId = text(node, "transactionId");
            String amount = node.hasNonNull("amount") ? node.get("amount").asText() : "";
            String currency = text(node, "currency");
            String email = text(node, "userEmail");
            String subject = "Payment update for order " + orderNumber + ": " + eventType;

            String message = "PAYMENT_CONFIRMED".equals(eventType)
                    ? "Payment of " + amount + " " + currency + " confirmed (Txn: " + transactionId
                            + (receiptNumber != null ? ", Receipt: " + receiptNumber : "") + ")."
                    : "Payment event " + eventType + " for order " + orderNumber + " (Txn: " + transactionId + ").";

            var delivery = dispatcher.dispatchEmail(email, subject, message);

            notificationRepository.save(Notification.builder()
                    .sourceEventId(eventId != null ? "pay-" + eventId : null)
                    .userId(text(node, "userId"))
                    .recipientEmail(email)
                    .orderNumber(orderNumber)
                    .channel("EMAIL")
                    .notificationType(eventType)
                    .subject(subject)
                    .message(message)
                    .provider(delivery.provider())
                    .deliveryStatus(delivery.status())
                    .externalMessageId(delivery.externalMessageId())
                    .createdAt(Instant.now())
                    .build());
        } catch (Exception ex) {
            log.error("Failed to process payment notification: {}", ex.getMessage(), ex);
        }
    }

    @KafkaListener(
            topics = "${app.kafka.topics.user-events:user.events}",
            groupId = "${spring.kafka.consumer.group-id:notification-service-group}"
    )
    public void onUserEvent(String payload) {
        try {
            JsonNode node = objectMapper.readTree(payload);
            String eventType = text(node, "eventType");
            if (!"USER_REGISTERED".equals(eventType) && !"PASSWORD_RESET_REQUESTED".equals(eventType)) {
                return;
            }
            String eventId = text(node, "eventId");
            if (eventId != null && notificationRepository.existsBySourceEventId("user-" + eventId)) {
                return;
            }
            String email = text(node, "email");
            String fullName = text(node, "fullName");
            String userId = text(node, "userId");

            String notificationType;
            String subject;
            String message;
            if ("PASSWORD_RESET_REQUESTED".equals(eventType)) {
                String resetLink = text(node, "resetLink");
                String expires = node.hasNonNull("expiresInMinutes") ? node.get("expiresInMinutes").asText() : "30";
                notificationType = "PASSWORD_RESET";
                subject = "Reset your Scaler E-Commerce password";
                message = "Use this link within " + expires + " minutes to reset your password: " + resetLink;
            } else {
                notificationType = "WELCOME";
                subject = "Welcome to Scaler E-Commerce!";
                message = "Welcome " + (fullName != null ? fullName : "Customer") + ", your account is ready.";
            }

            var delivery = dispatcher.dispatchEmail(email, subject, message);

            notificationRepository.save(Notification.builder()
                    .sourceEventId(eventId != null ? "user-" + eventId : null)
                    .userId(userId)
                    .recipientEmail(email)
                    .channel("EMAIL")
                    .notificationType(notificationType)
                    .subject(subject)
                    .message(message)
                    .provider(delivery.provider())
                    .deliveryStatus(delivery.status())
                    .externalMessageId(delivery.externalMessageId())
                    .createdAt(Instant.now())
                    .build());
        } catch (Exception ex) {
            log.error("Failed to process user notification: {}", ex.getMessage(), ex);
        }
    }

    private String text(JsonNode node, String field) {
        return node.hasNonNull(field) ? node.get(field).asText() : null;
    }
}
