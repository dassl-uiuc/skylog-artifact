package org.dassl.skylog.client;

import java.util.HashSet;
import java.util.Set;

import org.dassl.skylog.SkyLogOrderInfo;

public class SkyLogMoveHelper {
    private Set<SkyLogOrderInfo> recordsInSrcStream = new HashSet<>();

    public void addSrcStreamRecord(SkyLogOrderInfo orderInfo) {
        recordsInSrcStream.add(orderInfo);
    }

    public boolean checkIfDelivered(SkyLogOrderInfo orderInfo) {
        return recordsInSrcStream.contains(orderInfo);
    }

    public void clean() {
        recordsInSrcStream.clear();
    }
}
