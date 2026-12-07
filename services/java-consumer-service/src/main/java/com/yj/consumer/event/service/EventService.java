package com.yj.consumer.event.service;

import com.yj.consumer.event.dto.EventMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class EventService {

    public void process(EventMessage event) {

        switch (event.type()) {
            case ORDER_CREATED -> log.info("[ORDER][CREATE] {}", event.payload());
            case ORDER_UPDATED -> log.info("[ORDER][UPDATE] {}", event.payload());
            case ORDER_CANCELLED -> log.info("[ORDER][CANCEL] {}", event.payload());
        }

    }
}
