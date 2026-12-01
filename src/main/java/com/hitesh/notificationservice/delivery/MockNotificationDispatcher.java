package com.hitesh.notificationservice.delivery;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Mock Amazon SES / SNS notification dispatcher.
 */
@Slf4j
@Service
public class MockNotificationDispatcher {

    public DeliveryResult dispatchEmail(String recipientEmail, String subject, String body) {
        String messageId = "ses-" + UUID.randomUUID().toString().replace("-", "").substring(0, 14);
        log.info("[MOCK_AMAZON_SES] Sent email messageId={} to={} subject={}",
                messageId, recipientEmail != null ? recipientEmail : "(no-email)", subject);
        return new DeliveryResult("MOCK_AMAZON_SES", "SENT", messageId);
    }

    public DeliveryResult dispatchEmailAndPush(String recipientEmail, String userId, String subject, String body) {
        String messageId = "ses-sns-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        log.info("[MOCK_AMAZON_SES_SNS] Dispatched messageId={} userId={} to={} subject={}",
                messageId, userId, recipientEmail != null ? recipientEmail : "(no-email)", subject);
        return new DeliveryResult("MOCK_AMAZON_SES_SNS", "SENT", messageId);
    }

    public record DeliveryResult(String provider, String status, String externalMessageId) {
    }
}
