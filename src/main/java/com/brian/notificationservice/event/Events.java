package com.brian.notificationservice.event;

public interface Events {

    String getTopicName();
    String getKey();
    String getUserId();
    int getPartition();
}
