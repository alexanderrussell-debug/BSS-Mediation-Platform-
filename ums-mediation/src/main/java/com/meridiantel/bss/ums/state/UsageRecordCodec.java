package com.meridiantel.bss.ums.state;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * A {@link UsageRecord} as named fields: int field count, then (name, value) string pairs. Dates
 * are epoch millis, {@code extra} entries are stored as "extra.KEY". Unknown names (written by a
 * newer UMS) are skipped, missing ones keep the {@link UsageRecord} default, so adding a field to
 * UsageRecord does not invalidate pending.ser - add it here as well.
 */
public final class UsageRecordCodec {

    private static final Logger log = LoggerFactory.getLogger(UsageRecordCodec.class);

    private static final String EXTRA = "extra.";

    private UsageRecordCodec() {
    }

    public static void write(DataOutputStream out, UsageRecord u) throws IOException {
        Map<String, String> f = toFields(u);
        out.writeInt(f.size());
        for (Map.Entry<String, String> e : f.entrySet()) {
            StateStore.writeString(out, e.getKey());
            StateStore.writeString(out, e.getValue());
        }
    }

    public static UsageRecord read(DataInputStream in) throws IOException {
        int n = in.readInt();
        Map<String, String> f = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            f.put(StateStore.readString(in), StateStore.readString(in));
        }
        return fromFields(f);
    }

    static Map<String, String> toFields(UsageRecord u) {
        Map<String, String> f = new LinkedHashMap<>();
        f.put("sourceStream", u.getSourceStream());
        f.put("sourceFile", u.getSourceFile());
        f.put("sourcePosition", String.valueOf(u.getSourcePosition()));
        f.put("rawData", u.getRawData());
        f.put("recordType", u.getRecordType());
        f.put("servedMsisdn", u.getServedMsisdn());
        f.put("servedInternational", String.valueOf(u.isServedInternational()));
        f.put("servedImsi", u.getServedImsi());
        f.put("otherParty", u.getOtherParty());
        f.put("otherInternational", String.valueOf(u.isOtherInternational()));
        f.put("startTime", u.getStartTime() == null ? null : String.valueOf(u.getStartTime().getTime()));
        f.put("durationSec", String.valueOf(u.getDurationSec()));
        f.put("volumeBytes", String.valueOf(u.getVolumeBytes()));
        f.put("nodeId", u.getNodeId());
        f.put("servingMccMnc", u.getServingMccMnc());
        f.put("causeCode", String.valueOf(u.getCauseCode()));
        f.put("chargingId", u.getChargingId());
        f.put("partialSeq", String.valueOf(u.getPartialSeq()));
        f.put("partialFinal", String.valueOf(u.isPartialFinal()));
        f.put("partialCount", String.valueOf(u.getPartialCount()));
        f.put("apn", u.getApn());
        f.put("ratType", u.getRatType());
        f.put("smsStatus", u.getSmsStatus());
        f.put("smsSegments", String.valueOf(u.getSmsSegments()));
        f.put("accountNo", u.getAccountNo());
        f.put("ratePlan", u.getRatePlan());
        f.put("paymentType", u.getPaymentType());
        f.put("zone", u.getZone());
        f.put("tariffBand", u.getTariffBand());
        f.put("roaming", String.valueOf(u.isRoaming()));
        f.put("roamingPartner", u.getRoamingPartner());
        for (Object o : u.getExtra().entrySet()) {
            Map.Entry<?, ?> e = (Map.Entry<?, ?>) o;
            f.put(EXTRA + e.getKey(), e.getValue() == null ? null : String.valueOf(e.getValue()));
        }
        return f;
    }

    static UsageRecord fromFields(Map<String, String> f) throws IOException {
        UsageRecord u = new UsageRecord();
        for (Map.Entry<String, String> e : f.entrySet()) {
            String k = e.getKey();
            String v = e.getValue();
            try {
                set(u, k, v);
            } catch (RuntimeException ex) {
                throw new IOException("bad value for UsageRecord." + k + ": '" + v + "'", ex);
            }
        }
        return u;
    }

    @SuppressWarnings("unchecked")
    private static void set(UsageRecord u, String k, String v) {
        if (k.startsWith(EXTRA)) {
            if (v != null) {
                u.getExtra().put(k.substring(EXTRA.length()), v);
            }
            return;
        }
        switch (k) {
            case "sourceStream": u.setSourceStream(v); break;
            case "sourceFile": u.setSourceFile(v); break;
            case "sourcePosition": u.setSourcePosition(Integer.parseInt(v)); break;
            case "rawData": u.setRawData(v); break;
            case "recordType": u.setRecordType(v); break;
            case "servedMsisdn": u.setServedMsisdn(v); break;
            case "servedInternational": u.setServedInternational(Boolean.parseBoolean(v)); break;
            case "servedImsi": u.setServedImsi(v); break;
            case "otherParty": u.setOtherParty(v); break;
            case "otherInternational": u.setOtherInternational(Boolean.parseBoolean(v)); break;
            case "startTime": u.setStartTime(v == null ? null : new Date(Long.parseLong(v))); break;
            case "durationSec": u.setDurationSec(Long.parseLong(v)); break;
            case "volumeBytes": u.setVolumeBytes(Long.parseLong(v)); break;
            case "nodeId": u.setNodeId(v); break;
            case "servingMccMnc": u.setServingMccMnc(v); break;
            case "causeCode": u.setCauseCode(Integer.parseInt(v)); break;
            case "chargingId": u.setChargingId(v); break;
            case "partialSeq": u.setPartialSeq(Integer.parseInt(v)); break;
            case "partialFinal": u.setPartialFinal(Boolean.parseBoolean(v)); break;
            case "partialCount": u.setPartialCount(Integer.parseInt(v)); break;
            case "apn": u.setApn(v); break;
            case "ratType": u.setRatType(v); break;
            case "smsStatus": u.setSmsStatus(v); break;
            case "smsSegments": u.setSmsSegments(Integer.parseInt(v)); break;
            case "accountNo": u.setAccountNo(v); break;
            case "ratePlan": u.setRatePlan(v); break;
            case "paymentType": u.setPaymentType(v); break;
            case "zone": u.setZone(v); break;
            case "tariffBand": u.setTariffBand(v); break;
            case "roaming": u.setRoaming(Boolean.parseBoolean(v)); break;
            case "roamingPartner": u.setRoamingPartner(v); break;
            default: log.warn("Ignoring unknown UsageRecord field '" + k + "' in state file");
        }
    }
}
