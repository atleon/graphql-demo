package io.atleon.demo.server.service;

import java.time.Duration;

public record Retention(int capacity, Duration duration) {

    public static Retention valueOf(String string) {
        var split = string.split(":", 2);
        return split.length == 2
                ? new Retention(Integer.parseInt(split[0]), Duration.parse(split[1]))
                : new Retention(Integer.MAX_VALUE, Duration.parse(split[0]));
    }

    public int capacityPlus(int increment) {
        return (Integer.MAX_VALUE - capacity) > increment ? capacity + increment : Integer.MAX_VALUE;
    }
}
