package org.dassl.skylog.utils;

public class ZooKeeperPaths {
    private static final String STREAMS_ROOT = "/streams";
    private static final String APPENDERS_SUBPATH = "/appenders";
    private static final String CONFIGURATIONS_SUBPATH = "/configurations";
    private static final String RECONFIG_SUBPATH = "/reconfig";

    public static String getStreamsRoot() {
        return STREAMS_ROOT;
    }

    public static String getStreamPath(String streamId) {
        return STREAMS_ROOT + "/" + streamId;
    }

    public static String getStreamAppendersPath(String streamId) {
        return getStreamPath(streamId) + APPENDERS_SUBPATH;
    }

    public static String getStreamConfigurationsPath(String streamId) {
        return getStreamPath(streamId) + CONFIGURATIONS_SUBPATH;
    }

    /** Persistent marker of an in-flight reconfiguration (progress record for controller-failure resume). */
    public static String getStreamReconfigPath(String streamId) {
        return getStreamPath(streamId) + RECONFIG_SUBPATH;
    }

    public static String getAppenderPath(String streamId, String appenderId) {
        return getStreamAppendersPath(streamId) + "/" + appenderId;
    }

    public static String getConfigurationPath(String streamId, long offset) {
        return getStreamConfigurationsPath(streamId) + "/" + offset;
    }
}
