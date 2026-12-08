package com.meridiantel.bss.ums.contract;

import java.time.Instant;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;

import com.meridiantel.bss.ums.avro.UsageRecordData;
import com.meridiantel.bss.ums.core.UsageRecord;

/** {@link UsageRecord} &lt;-&gt; {@link UsageRecordData}. Every decoder-populated field round-trips. */
public final class UsageRecordMapper {

    private UsageRecordMapper() {
    }

    public static UsageRecordData toAvro(UsageRecord u) {
        Map<String, String> extra = new LinkedHashMap<>();
        for (Object o : u.getExtra().entrySet()) {
            Map.Entry e = (Map.Entry) o;
            extra.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
        }
        return UsageRecordData.newBuilder()
                .setSourceStream(u.getSourceStream())
                .setSourceFile(u.getSourceFile())
                .setSourcePosition(u.getSourcePosition())
                .setRawData(u.getRawData())
                .setRecordType(u.getRecordType())
                .setServedMsisdn(u.getServedMsisdn())
                .setServedInternational(u.isServedInternational())
                .setServedImsi(u.getServedImsi())
                .setOtherParty(u.getOtherParty())
                .setOtherInternational(u.isOtherInternational())
                .setStartTime(u.getStartTime() == null ? null : Instant.ofEpochMilli(u.getStartTime().getTime()))
                .setDurationSec(u.getDurationSec())
                .setVolumeBytes(u.getVolumeBytes())
                .setNodeId(u.getNodeId())
                .setServingMccMnc(u.getServingMccMnc())
                .setCauseCode(u.getCauseCode())
                .setChargingId(u.getChargingId())
                .setPartialSeq(u.getPartialSeq())
                .setPartialFinal(u.isPartialFinal())
                .setPartialCount(u.getPartialCount())
                .setApn(u.getApn())
                .setRatType(u.getRatType())
                .setSmsStatus(u.getSmsStatus())
                .setSmsSegments(u.getSmsSegments())
                .setExtra(extra)
                .build();
    }

    public static UsageRecord fromAvro(UsageRecordData d) {
        UsageRecord u = new UsageRecord();
        u.setSourceStream(d.getSourceStream());
        u.setSourceFile(d.getSourceFile());
        u.setSourcePosition(d.getSourcePosition());
        u.setRawData(d.getRawData());
        u.setRecordType(d.getRecordType());
        u.setServedMsisdn(d.getServedMsisdn());
        u.setServedInternational(d.getServedInternational());
        u.setServedImsi(d.getServedImsi());
        u.setOtherParty(d.getOtherParty());
        u.setOtherInternational(d.getOtherInternational());
        u.setStartTime(d.getStartTime() == null ? null : new Date(d.getStartTime().toEpochMilli()));
        u.setDurationSec(d.getDurationSec());
        u.setVolumeBytes(d.getVolumeBytes());
        u.setNodeId(d.getNodeId());
        u.setServingMccMnc(d.getServingMccMnc());
        u.setCauseCode(d.getCauseCode());
        u.setChargingId(d.getChargingId());
        u.setPartialSeq(d.getPartialSeq());
        u.setPartialFinal(d.getPartialFinal());
        u.setPartialCount(d.getPartialCount());
        u.setApn(d.getApn());
        u.setRatType(d.getRatType());
        u.setSmsStatus(d.getSmsStatus());
        u.setSmsSegments(d.getSmsSegments());
        u.getExtra().putAll(d.getExtra());
        return u;
    }
}
