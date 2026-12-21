package com.yj.consumer.dlq.type;

public enum DlqReplayStatus {

    PENDING,
    REPUBLISHED,
    FAILED
}