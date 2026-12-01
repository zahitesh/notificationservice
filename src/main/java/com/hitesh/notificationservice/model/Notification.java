package com.hitesh.notificationservice.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(
        name = "notifications",
        indexes = {
                @Index(name = "idx_notif_user_id", columnList = "user_id"),
                @Index(name = "idx_notif_order_number", columnList = "order_number"),
                @Index(name = "idx_notif_event_id", columnList = "source_event_id")
        }
)
public class Notification {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "source_event_id", unique = true, length = 128)
    private String sourceEventId;

    @Column(name = "user_id", length = 128)
    private String userId;

    @Column(name = "recipient_email", length = 255)
    private String recipientEmail;

    @Column(name = "order_number", length = 64)
    private String orderNumber;

    @Column(name = "channel", nullable = false, length = 32)
    private String channel;

    @Column(name = "notification_type", nullable = false, length = 64)
    private String notificationType;

    @Column(name = "subject", nullable = false, length = 255)
    private String subject;

    @Column(name = "message", nullable = false, length = 1000)
    private String message;

    @Column(name = "provider", nullable = false, length = 64)
    private String provider;

    @Column(name = "delivery_status", nullable = false, length = 32)
    private String deliveryStatus;

    @Column(name = "external_message_id", length = 128)
    private String externalMessageId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
}
