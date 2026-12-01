package com.hitesh.notificationservice.repository;

import com.hitesh.notificationservice.model.Notification;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface NotificationRepository extends JpaRepository<Notification, UUID> {

    boolean existsBySourceEventId(String sourceEventId);

    List<Notification> findByUserIdOrderByCreatedAtDesc(String userId);

    List<Notification> findByOrderNumberOrderByCreatedAtAsc(String orderNumber);
}
