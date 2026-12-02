package com.hitesh.notificationservice.controller;

import com.hitesh.notificationservice.model.Notification;
import com.hitesh.notificationservice.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/v1/notifications")
@RequiredArgsConstructor
public class NotificationController {

    private final NotificationRepository notificationRepository;

    @GetMapping("/user/{userId}")
    public List<Notification> getUserNotifications(@PathVariable String userId) {
        return notificationRepository.findByUserIdOrderByCreatedAtDesc(userId);
    }

    @GetMapping("/order/{orderNumber}")
    public List<Notification> getOrderNotifications(@PathVariable String orderNumber) {
        return notificationRepository.findByOrderNumberOrderByCreatedAtAsc(orderNumber);
    }
}
