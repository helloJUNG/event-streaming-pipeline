package com.yj.consumer.kafka.util;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public final class KafkaHeaderUtils {

    private KafkaHeaderUtils() {
    }

    public static String getString(Headers headers, String key) {

        byte[] value = getValue(headers, key);

        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    public static Integer getInt(Headers headers, String key) {

        byte[] value = getValue(headers, key);

        return value == null ? null : ByteBuffer.wrap(value).getInt();
    }

    public static Long getLong(Headers headers, String key) {

        byte[] value = getValue(headers, key);

        return value == null ? null : ByteBuffer.wrap(value).getLong();
    }

    private static byte[] getValue(Headers headers, String key) {

        Header header = headers.lastHeader(key);

        return header == null ? null : header.value();
    }
}