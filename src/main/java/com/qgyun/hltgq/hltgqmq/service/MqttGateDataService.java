package com.qgyun.hltgq.hltgqmq.service;

import com.qgyun.hltgq.hltgqmq.util.IdGenerator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * MQTT 闸门监测数据解析与入库服务
 *
 * 解析扁平 PLC 标签键值对，按站点前缀分组，
 * 提取水位(RX)、开度(R)、DI状态(B)，写入 t_auto_hltgq_water_gate 表
 */
@Service
public class MqttGateDataService {

    private static final Logger log = LoggerFactory.getLogger(MqttGateDataService.class);

    @Autowired
    private JdbcTemplate jdbcTemplate;

    /** 告警入库服务（设备异常/站点失联/阈值越界） */
    @Autowired
    private AlertService alertService;

    /** MQTT 闸门数据 Redis 持久化缓冲（报文到达即写，定时落库） */
    @Autowired
    private MqttRedisBuffer redisBuffer;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private static final String SCHEMA = "\"qixiao-apaas\".";

    @Value("${app.corp-code:hltgq}")
    private String corpCode;

    private static final String GATE_TABLE   = SCHEMA + "t_auto_hltgq_water_gate";
    private static final String DEVICE_TABLE = SCHEMA + "t_auto_hltgq_water_device";
    private static final String MSG_TABLE    = SCHEMA + "t_auto_hltgq_water_msg_info";
    private static final String WT_NFO_TABLE = SCHEMA + "t_auto_hltgq_water_wt_nfo";
    private static final String SLUICE_TABLE = SCHEMA + "t_auto_hltgq_water_sluice_discharge";

    /** ===== 数值守卫边界（与 RabbitMQ 路径一致，审计定版） ===== */
    /** 水位上限(m)，河道/闸站水位基准差异大，取宽松值 */
    private static final double MAX_WATER_LEVEL = 1000;
    /** 闸门开度上限(m)，弧形/平面闸门物理开度远小于此值 */
    private static final double MAX_OPEN_DEGREE = 50;
    /** FFFFFFFF(4294967295) 传感器通讯异常哨兵值 */
    private static final double SENSOR_COMM_ERR = 4294967295.0;
    /** 通讯异常哨兵值归一化入库值：FFFFFFFF → -9991，与PLC上报的 -999(设备不存在)区分 */
    private static final double COMM_ERROR_INSERT_VALUE = -9991;

    /**
     * MQTT 前缀 → 站点/设备名称 (查 zzkaec 和 water_device.name 共用)
     * 设备表 name = 站点名 + 闸孔号 + "#"  例: "南山寺节制闸1#"
     * public 供 MqttGateActionService（DZJL 动作记录）复用，新增站点前缀时只改这一处
     */
    public static final Map<String, String> PREFIX_MAP = new LinkedHashMap<>();
    static {
        PREFIX_MAP.put("NSS",   "南山寺节制闸");
        PREFIX_MAP.put("QSDZ",  "渠首电站防洪闸");
        PREFIX_MAP.put("QSJSZ", "渠首进水闸");
        PREFIX_MAP.put("SMH",   "双庙湖节制闸");
        // 麻塘湖灌区二批闸门（mthgq_data topic）
        PREFIX_MAP.put("WJ",    "望江节制闸");
        PREFIX_MAP.put("HN",    "怀宁节制闸");
    }

    /**
     * B 标签偏移 0~7 对应的数据库 DI 字段名
     */
    private static final String[] DI_FIELDS = {
        "local", "remote", "open_run", "close_run",
        "full_open", "full_close", "overload", "power_ok"
    };

    /** 闸门表有效列名缓存 */
    private Set<String> gateColumns = Collections.emptySet();

    /** wt_nfo 流量表有效列名缓存 */
    private Set<String> wtColumns = Collections.emptySet();

    /** msg_info 报文流水表有效列名缓存 */
    private Set<String> msgColumns = Collections.emptySet();

    /** 最新数据缓存: key = "siteId_deviceId_gateNo", value = fieldMap (会持续更新) */
    private final ConcurrentMap<String, Map<String, Object>> latestDataCache = new ConcurrentHashMap<>();

    /** 落库互斥锁：定时任务与启动/停机补偿互斥，避免同一批被并发处理 */
    private final Object flushLock = new Object();

    /** 需要从 Redis JSON(epoch millis) 还原为 Timestamp 的时间字段 */
    private static final String[] TIMESTAMP_FIELDS = {
            "tm", "date", "ctime", "created_at", "updated_at"
    };

    /** site 名称 → siteId 缓存 (静态映射, 首次查DB后缓存) */
    private final ConcurrentMap<String, String> siteCache = new ConcurrentHashMap<>();

    /** device 名称 → deviceId 缓存 (首次查/建后缓存) */
    private final ConcurrentMap<String, String> deviceCache = new ConcurrentHashMap<>();

    /** site → 流量计算配置缓存（5分钟过期，页面编辑配置 version+1 后自动生效） */
    private final ConcurrentMap<String, SluiceConfigEntry> sluiceConfigCache = new ConcurrentHashMap<>();

    /** 流量计算配置缓存有效期（5 分钟） */
    private static final long SLUICE_CACHE_TTL_MS = 5 * 60 * 1000L;

    @PostConstruct
    public void init() {
        try {
            String sql = "SELECT column_name FROM information_schema.columns " +
                    "WHERE table_schema = 'qixiao-apaas' AND table_name = 't_auto_hltgq_water_gate'";
            List<String> cols = jdbcTemplate.queryForList(sql, String.class);
            gateColumns = new HashSet<>();
            for (String col : cols) {
                gateColumns.add(col.toLowerCase());
            }
            log.info("已加载闸门表列名元数据: {} 列", gateColumns.size());
        } catch (Exception e) {
            log.error("加载闸门表列名元数据失败", e);
        }
        try {
            String sql = "SELECT column_name FROM information_schema.columns " +
                    "WHERE table_schema = 'qixiao-apaas' AND table_name = 't_auto_hltgq_water_wt_nfo'";
            List<String> cols = jdbcTemplate.queryForList(sql, String.class);
            wtColumns = new HashSet<>();
            for (String col : cols) {
                wtColumns.add(col.toLowerCase());
            }
            log.info("已加载流量表列名元数据: {} 列", wtColumns.size());
        } catch (Exception e) {
            log.error("加载流量表列名元数据失败", e);
        }
        try {
            String sql = "SELECT column_name FROM information_schema.columns " +
                    "WHERE table_schema = 'qixiao-apaas' AND table_name = 't_auto_hltgq_water_msg_info'";
            List<String> cols = jdbcTemplate.queryForList(sql, String.class);
            msgColumns = new HashSet<>();
            for (String col : cols) {
                msgColumns.add(col.toLowerCase());
            }
            log.info("已加载报文流水表列名元数据: {} 列", msgColumns.size());
        } catch (Exception e) {
            log.error("加载报文流水表列名元数据失败", e);
        }
    }

    /**
     * 处理一条 MQTT 报文，解析并更新内存缓存（不入库，由定时任务统一入库）
     */
    public void process(String payload) {
        try {
            JsonNode root = objectMapper.readTree(payload);
            Timestamp now = new Timestamp(System.currentTimeMillis());

            Map<String, Map<String, String>> prefixData = groupByPrefix(root);

            int updated = 0;
            for (Map.Entry<String, Map<String, String>> entry : prefixData.entrySet()) {
                String prefix = entry.getKey();
                Map<String, String> fields = entry.getValue();

                String baseName = PREFIX_MAP.get(prefix);
                if (baseName == null) {
                    continue;
                }

                String siteId = lookupSiteByName(baseName);
                if (siteId == null) {
                    // 已知前缀但站点名未匹配到平台站点(如平台侧改名zzkaec)：
                    // 数据被静默丢弃且24h后会被checkOfflineSites误标离线，必须告警
                    log.warn("MQTT站点名未匹配到平台站点, 报文跳过: prefix={}, siteName={}", prefix, baseName);
                    continue;
                }

                // MQTT报文也标记站点在线
                markSiteOnline(siteId);

                // 站级挂靠1#设备随任意MQTT报文标在线（纯心跳类无标签报文亦覆盖；
                // 1#为msg_info留痕与站级水位告警的共同挂靠设备，含首次报文创建的新设备）
                markDeviceOnline(lookupOrCreateDevice(baseName + "1#", siteId));

                // 报文监测流水：MQTT原始报文留痕(站级无stcd，msg=前缀标识，旁路写入失败不影响主流程)
                insertMsgLog(baseName, prefix, siteId, payload, now);

                String upZ   = fields.get("RX_020");
                String downZ = fields.get("RX_021");

                Set<Integer> gateNos = new TreeSet<>();
                for (String key : fields.keySet()) {
                    try {
                        if (key.startsWith("R_")) {
                            gateNos.add(Integer.parseInt(key.substring(2)) + 1);
                        } else if (key.startsWith("B_")) {
                            gateNos.add(Integer.parseInt(key.substring(2)) / 16 + 1);
                        }
                    } catch (NumberFormatException e) {
                        // 非规范标签(如R_XXX)跳过，不因单键异常丢弃整条报文
                        log.debug("MQTT闸孔标签编号解析失败, key={}", key);
                    }
                }

                // 站级水位告警独立检查：不依赖 1 号孔开度数据是否存在（1 号孔无 R_/B_ 标签时也要检查），
                // 挂靠 1 号孔设备（与 RabbitMQ 闸站路径设备粒度一致）
                if (upZ != null || downZ != null) {
                    String gate1DeviceId = lookupOrCreateDevice(baseName + "1#", siteId);
                    if (gate1DeviceId != null) {
                        Map<String, Object> wlFieldMap = buildFieldMap(
                                siteId, gate1DeviceId, 1, fields, upZ, downZ, now);
                        checkStationWaterLevelAlerts(siteId, gate1DeviceId, baseName, wlFieldMap, now);
                    }
                }

                for (Integer gateNo : gateNos) {
                    String deviceName = baseName + gateNo + "#";
                    String deviceId = lookupOrCreateDevice(deviceName, siteId);
                    if (deviceId == null) {
                        continue;
                    }
                    // 收到报文即标记设备在线（含首次报文创建的新设备）
                    markDeviceOnline(deviceId);

                    Map<String, Object> fieldMap = buildFieldMap(
                            siteId, deviceId, gateNo, fields, upZ, downZ, now);
                    // 设备异常/阈值告警（开度按闸孔分别检查，站级水位已在上方独立检查）
                    checkDeviceAlerts(siteId, deviceId, baseName, gateNo, fieldMap, now);
                    // 优先写 Redis 持久化缓冲（进程重启/DB 抖动不丢）；Redis 不可用时降级内存缓存
                    if (!redisBuffer.save(siteId, fieldMap)) {
                        String cacheKey = siteId + "_" + deviceId + "_" + gateNo;
                        latestDataCache.put(cacheKey, fieldMap);
                    }
                    updated++;
                }
            }

            log.debug("MQTT 数据已缓存, 共 {} 条", updated);

        } catch (Exception e) {
            log.error("MQTT 数据解析失败", e);
        }
    }

    // ======================== mthgq_data 变化推送解析 ========================

    /**
     * mthgq_data 标签正则：WJ_HMI_R_010.PV 或 HMI_R_010.PV
     * 设备方口径：无前缀=怀宁节制闸，WJ_=望江节制闸（其余前缀按 PREFIX_MAP 兑底）
     * group1=可选前缀, group2=类型(R/B), group3=编号
     */
    private static final Pattern MTH_TAG_PATTERN = Pattern.compile("^(?:([A-Za-z]+)_)?HMI_([A-Za-z]+)_(\\d+)(?:\\.PV)?$");

    /** 帧组装入库节流间隔（变化推送高频，同站合并） */
    private static final long MTH_FLUSH_INTERVAL_MS = 5000;

    /** mth 点表 DI 位语义（每闸 8 位）：0遥控/1开运行/2关运行/3全开/4全关/5热过载/6-7备用 */
    private static final String[] MTH_DI_NAMES = {
        "remote", "open_run", "close_run", "full_open", "full_close", "overload", null, null
    };

    /** mthgq_data 站点当前帧缓存（变化推送只含变化的标签，需站内累积完整帧） */
    private final ConcurrentMap<String, MthGateFrame> mthFrameCache = new ConcurrentHashMap<>();

    /** 麻塘湖灌区闸门当前帧：水位站级共享，开度/DI按闸孔 */
    private static class MthGateFrame {
        Double upZ;
        Double downZ;
        final Map<Integer, Double> openDegree = new LinkedHashMap<>();
        final Map<Integer, Map<String, Integer>> diStates = new LinkedHashMap<>();
        Timestamp lastUpdate;
        long lastFlushMs;
    }

    /**
     * mthgq_data 报文：单标签变化推送（麻塘湖灌区二批闸门，与 HLTData 全量快照格式不同）
     * {"names":["WJ_HMI_R_010.PV"],"vals":["0.962000"],"updatetime":["2026/12/17 11:35:50.2"]}
     * 标签映射（点表）：R_008/R_009=1#/2#闸门开度，R_010/R_011=上/下游水位，B_nnn=DI状态；
     * R_100/R_101 预置开度不入库。站内维护当前帧，标签变化更新帧后节流组装全帧入库，
     * 复用 buildFieldMap/告警/Redis缓冲链路，tm 取报文 updatetime（设备时间）。
     */
    public void processMthPayload(String payload) {
        try {
            JsonNode root = objectMapper.readTree(payload);
            JsonNode names = root.get("names");
            JsonNode vals = root.get("vals");
            JsonNode times = root.get("updatetime");
            if (names == null || !names.isArray() || vals == null || !vals.isArray()) {
                log.warn("mthgq_data 报文结构异常, 跳过: {}", payload);
                return;
            }
            Timestamp receiveNow = new Timestamp(System.currentTimeMillis());
            for (int i = 0; i < names.size(); i++) {
                String tag = names.get(i).asText();
                String val = i < vals.size() ? vals.get(i).asText() : "";
                Timestamp devTime = (times != null && i < times.size())
                        ? parseMthTime(times.get(i).asText()) : receiveNow;
                processMthTag(tag, val, devTime, receiveNow);
            }
        } catch (Exception e) {
            log.error("mthgq_data 报文解析失败", e);
        }
    }

    /** 解析单标签并更新站内帧，节流后组装全帧入库 */
    private void processMthTag(String tag, String val, Timestamp devTime, Timestamp receiveNow) {
        Matcher m = MTH_TAG_PATTERN.matcher(tag);
        if (!m.matches()) {
            log.debug("mthgq_data 标签格式不识别, 跳过: tag={}", tag);
            return;
        }
        String prefix = m.group(1);
        String type = m.group(2);
        int idx = Integer.parseInt(m.group(3));

        // 设备方口径：无前缀=怀宁节制闸，WJ_=望江节制闸；其余前缀按映射表兑底
        String baseName;
        if (prefix == null || prefix.isEmpty()) {
            baseName = "怀宁节制闸";
        } else {
            baseName = PREFIX_MAP.get(prefix);
            if (baseName == null) {
                log.warn("mthgq_data 前缀未映射站点, 跳过: prefix={}, tag={}", prefix, tag);
                return;
            }
        }
        String siteId = lookupSiteByName(baseName);
        if (siteId == null) {
            log.warn("MQTT站点名未匹配到平台站点, 报文跳过: prefix={}, siteName={}", prefix, baseName);
            return;
        }
        // MQTT报文也标记站点在线
        markSiteOnline(siteId);

        MthGateFrame frame = mthFrameCache.computeIfAbsent(siteId, k -> new MthGateFrame());
        Timestamp t = devTime != null ? devTime : receiveNow;

        if ("R".equals(type)) {
            Double v = parseMthDouble(val);
            if (v == null) return;
            if (idx == 8) {
                frame.openDegree.put(1, scaleOpenDegree(v));
            } else if (idx == 9) {
                frame.openDegree.put(2, scaleOpenDegree(v));
            } else if (idx == 10) {
                frame.upZ = v;
            } else if (idx == 11) {
                frame.downZ = v;
            } else {
                // R_100/R_101 预置开度等：暂不入库
                log.debug("mthgq_data R标签未映射, 忽略: tag={}, val={}", tag, val);
                return;
            }
        } else if ("B".equals(type)) {
            Integer v = parseMthInt(val);
            if (v == null || (v != 0 && v != 1)) {
                log.debug("mthgq_data B标签值异常, 忽略: tag={}, val={}", tag, val);
                return;
            }
            int gateNo = idx / 8 + 1;
            int bit = idx % 8;
            String field = bit < MTH_DI_NAMES.length ? MTH_DI_NAMES[bit] : null;
            if (field == null) {
                // 备用位：不入库
                return;
            }
            frame.diStates.computeIfAbsent(gateNo, k -> new LinkedHashMap<>()).put(field, v);
        } else {
            log.debug("mthgq_data 标签类型未识别, 跳过: tag={}", tag);
            return;
        }
        frame.lastUpdate = t;

        // 节流：距上次组帧入库不足 5s 只更新缓存
        long nowMs = System.currentTimeMillis();
        if (nowMs - frame.lastFlushMs < MTH_FLUSH_INTERVAL_MS) {
            return;
        }
        frame.lastFlushMs = nowMs;
        flushMthFrame(siteId, baseName, prefix, frame);
    }

    /** 组装当前帧全量行：水位站级共享填每孔行，开度按孔；告警/留痕/缓冲与 HLTData 链路一致 */
    private void flushMthFrame(String siteId, String baseName, String prefix, MthGateFrame frame) {
        if (frame.lastUpdate == null) {
            return;
        }
        // 站级挂靠1#设备随报文标在线
        markDeviceOnline(lookupOrCreateDevice(baseName + "1#", siteId));

        // 报文监测流水留痕：msg_text=当前帧快照(与HLTData全量快照同口径)；无前缀报文（怀宁闸）msg 用 HN 标识
        insertMsgLog(baseName, prefix != null ? prefix : "HN", siteId, mthFrameSnapshot(frame), frame.lastUpdate);

        Map<String, String> fields = mthFrameToFields(frame);
        String upZ = frame.upZ != null ? String.valueOf(frame.upZ) : null;
        String downZ = frame.downZ != null ? String.valueOf(frame.downZ) : null;

        // 站级水位告警独立检查（挂靠1#孔设备，不依赖开度数据是否存在）
        if (upZ != null || downZ != null) {
            String gate1DeviceId = lookupOrCreateDevice(baseName + "1#", siteId);
            if (gate1DeviceId != null) {
                Map<String, Object> wlFieldMap = buildFieldMap(
                        siteId, gate1DeviceId, 1, fields, upZ, downZ, frame.lastUpdate);
                checkStationWaterLevelAlerts(siteId, gate1DeviceId, baseName, wlFieldMap, frame.lastUpdate);
            }
        }

        // 逐孔写库：开度数据存在时按孔；水位-only 帧（设备仅推水位标签）挂靠 1# 孔写行，
        // 否则 gate 表无行会导致展示层无数据且离线巡检误标站点离线
        Set<Integer> gateNos = new TreeSet<>(frame.openDegree.keySet());
        if (gateNos.isEmpty() && (frame.upZ != null || frame.downZ != null)) {
            gateNos.add(1);
        }
        for (Integer gateNo : gateNos) {
            String deviceName = baseName + gateNo + "#";
            String deviceId = lookupOrCreateDevice(deviceName, siteId);
            if (deviceId == null) {
                continue;
            }
            markDeviceOnline(deviceId);
            Map<String, Object> fieldMap = buildFieldMap(
                    siteId, deviceId, gateNo, fields, upZ, downZ, frame.lastUpdate);
            // 设备异常/阈值告警（开度按闸孔分别检查，站级水位已在上方独立检查）
            checkDeviceAlerts(siteId, deviceId, baseName, gateNo, fieldMap, frame.lastUpdate);
            // 优先写 Redis 持久化缓冲；Redis 不可用时降级内存缓存
            if (!redisBuffer.save(siteId, fieldMap)) {
                String cacheKey = siteId + "_" + deviceId + "_" + gateNo;
                latestDataCache.put(cacheKey, fieldMap);
            }
        }
        log.debug("mthgq_data 帧入库: site={}, 开度孔={}, upZ={}, downZ={}",
                siteId, frame.openDegree.keySet(), frame.upZ, frame.downZ);
    }

    /** 帧转 HLTData 风格标签字段（复用 buildFieldMap）：R_xxx=开度(000/001)，B_xxx=DI位 */
    private Map<String, String> mthFrameToFields(MthGateFrame frame) {
        Map<String, String> fields = new LinkedHashMap<>();
        for (Map.Entry<Integer, Double> e : frame.openDegree.entrySet()) {
            fields.put("R_" + String.format("%03d", e.getKey() - 1), String.valueOf(e.getValue()));
        }
        for (Map.Entry<Integer, Map<String, Integer>> e : frame.diStates.entrySet()) {
            int gateNo = e.getKey();
            int bBase = (gateNo - 1) * 16;
            for (Map.Entry<String, Integer> d : e.getValue().entrySet()) {
                int hltqBit = -1;
                for (int i = 0; i < MTH_DI_NAMES.length; i++) {
                    if (d.getKey().equals(MTH_DI_NAMES[i])) {
                        hltqBit = i + 1; // mth位 i → HLTData位 i+1（0遥控→remote，5热过载→overload）
                        break;
                    }
                }
                if (hltqBit > 0 && hltqBit < 8) {
                    fields.put("B_" + String.format("%03d", bBase + hltqBit), String.valueOf(d.getValue()));
                }
            }
        }
        return fields;
    }

    /** 帧快照 JSON（留痕用） */
    private String mthFrameSnapshot(MthGateFrame frame) {
        try {
            Map<String, Object> snap = new LinkedHashMap<>();
            snap.put("up_z", frame.upZ);
            snap.put("down_z", frame.downZ);
            for (Map.Entry<Integer, Double> e : frame.openDegree.entrySet()) {
                snap.put("R_" + String.format("%03d", e.getKey() - 1), e.getValue());
            }
            for (Map.Entry<Integer, Map<String, Integer>> e : frame.diStates.entrySet()) {
                snap.put("DI_gate" + e.getKey(), e.getValue());
            }
            return objectMapper.writeValueAsString(snap);
        } catch (Exception e) {
            return "{}";
        }
    }

    /** 设备时间解析：2026/12/17 11:35:50.2 → Timestamp，失败返回 null */
    private Timestamp parseMthTime(String text) {
        try {
            String t = text == null ? "" : text.trim();
            if (t.isEmpty()) return null;
            java.text.SimpleDateFormat fmt = new java.text.SimpleDateFormat("yyyy/M/d H:m:s.S");
            return new Timestamp(fmt.parse(t).getTime());
        } catch (Exception e) {
            log.debug("mthgq_data 时间解析失败: {}", text);
            return null;
        }
    }

    private Double parseMthDouble(String val) {
        try {
            return Double.parseDouble(val);
        } catch (NumberFormatException e) {
            log.debug("mthgq_data 数值解析失败, val={}", val);
            return null;
        }
    }

    private Integer parseMthInt(String val) {
        try {
            return Integer.parseInt(val);
        } catch (NumberFormatException e) {
            log.debug("mthgq_data 数值解析失败, val={}", val);
            return null;
        }
    }

    /** 开度兜底换算：开度仪原始值 mm（>50 超出物理上限 m），除以 1000 得 m；水位不缩放 */
    private Double scaleOpenDegree(Double v) {
        if (v != null && v > MAX_OPEN_DEGREE && v <= MAX_OPEN_DEGREE * 1000) {
            return v / 1000.0;
        }
        return v;
    }

    /**
     * 报文监测流水：MQTT 原始报文留痕到 msg_info 表(msg_text=原始报文全文)。
     * MQTT 为站级报文无 stcd，device 挂靠闸孔1设备(与站级水位/流量口径一致)；
     * tm=入库时间(服务器时间)；sendtm 取入库时间兜底(MQTT报文无设备时间戳)；
     * afn 功能码 MQTT 无则留空；msg=报文标识(前缀)。
     * 旁路写入：失败仅告警日志，不影响主流程。
     */
    private void insertMsgLog(String baseName, String prefix, String siteId, String rawPayload, Timestamp now) {
        if (msgColumns.isEmpty() || !msgColumns.contains("msg_text")) {
            log.debug("msg_info 列元数据缺失(未加载或未加msg_text列), 跳过报文流水: prefix={}", prefix);
            return;
        }
        String device = lookupOrCreateDevice(baseName + "1#", siteId);

        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id",          IdGenerator.generate());
        m.put("corp_code",   corpCode);
        m.put("created_at",  now);
        m.put("created_by",  "SYSTEM");
        m.put("updated_at",  now);
        m.put("updated_by",  "SYSTEM");
        if (msgColumns.contains("site"))      m.put("site",      siteId);
        if (msgColumns.contains("device"))    m.put("device",    device);
        if (msgColumns.contains("tm"))        m.put("tm",        now);
        if (msgColumns.contains("sendtm"))    m.put("sendtm",    now);
        if (msgColumns.contains("msg"))       m.put("msg",       prefix);
        if (msgColumns.contains("msg_text"))  m.put("msg_text",  rawPayload);

        StringBuilder cols = new StringBuilder();
        StringBuilder phs = new StringBuilder();
        List<Object> vals = new ArrayList<>();
        for (Map.Entry<String, Object> e : m.entrySet()) {
            if (cols.length() > 0) { cols.append(", "); phs.append(", "); }
            cols.append(e.getKey());
            phs.append("?");
            vals.add(e.getValue());
        }
        try {
            String sql = String.format("INSERT INTO %s (%s) VALUES (%s)",
                    MSG_TABLE, cols.toString(), phs.toString());
            jdbcTemplate.update(sql, vals.toArray());
            log.debug("MQTT报文流水已留痕: site={}, prefix={}", siteId, prefix);
        } catch (Exception e) {
            log.warn("MQTT报文流水留痕失败: site={}, prefix={}: {}", siteId, prefix, e.getMessage());
        }
    }

    /**
     * 定时入库（近实时，每分钟一次）：优先从 Redis 持久化缓冲取出各站待落库数据，
     * Redis 不可用时回退内存缓存。落库成功后按条数 LTRIM 删除 Redis 队列条目；
     * 失败则不删、下轮重试，由 site+device+gate_no+tm 去重兜底重复。
     */
    @Scheduled(cron = "0 * * * * ?")  // 每分钟执行，墙钟对齐服务器时区
    public void flushToDb() {
        synchronized (flushLock) {
            doFlushToDb();
        }
    }

    private void doFlushToDb() {
        // 1. 从 Redis 缓冲取出待落库数据（只取不删，落库成功后 ack）
        List<Map<String, Object>> rows = new ArrayList<>();
        List<MqttRedisBuffer.Batch> redisBatches = new ArrayList<>();
        if (redisBuffer.isAvailable()) {
            for (String siteId : redisBuffer.activeSites()) {
                MqttRedisBuffer.Batch batch = redisBuffer.fetch(siteId);
                if (!batch.isEmpty()) {
                    rows.addAll(batch.rows);
                    redisBatches.add(batch);
                }
            }
        }

        // 2. Redis 不可用时的内存兜底
        List<Map<String, Object>> memRows = new ArrayList<>(latestDataCache.values());
        latestDataCache.clear();
        rows.addAll(memRows);

        if (rows.isEmpty()) {
            log.debug("缓存为空，跳过入库");
            return;
        }

        // 3. 统一系统字段：tm/date/ctime 保留报文接收时间（重试去重依赖 tm 稳定），
        //    id/created_at/updated_at 以入库时间刷新
        Timestamp now = new Timestamp(System.currentTimeMillis());
        for (Map<String, Object> row : rows) {
            normalizeTimestamps(row);
            row.put("id", IdGenerator.generate());
            row.put("created_at", now);
            row.put("updated_at", now);
        }

        // 去重：site+device+gate_no+tm 已存在则跳过（防止批量写入部分成功后的重试产生重复行）
        rows.removeIf(row -> {
            try {
                String checkSql = "SELECT COUNT(*) FROM " + GATE_TABLE +
                        " WHERE site = ? AND device = ? AND gate_no = ? AND tm = ?";
                Integer count = jdbcTemplate.queryForObject(checkSql, Integer.class,
                        row.get("site"), row.get("device"), row.get("gate_no"), row.get("tm"));
                return count != null && count > 0;
            } catch (Exception e) {
                log.debug("MQTT去重检查失败, 放行: {}", e.getMessage());
                return false;
            }
        });
        if (rows.isEmpty()) {
            // 全部已入库，Redis 队列条目可安全删除
            for (MqttRedisBuffer.Batch batch : redisBatches) {
                redisBuffer.ack(batch.siteId, batch.count);
            }
            log.debug("缓存行均已入库, 跳过本批");
            return;
        }

        // 构建列序（取所有行的 key 并集，避免跨站点字段不一致时丢失数据）
        Set<String> columnSet = new LinkedHashSet<>();
        for (Map<String, Object> row : rows) {
            for (String key : row.keySet()) {
                if (gateColumns.isEmpty() || gateColumns.contains(key.toLowerCase())) {
                    columnSet.add(key);
                }
            }
        }
        List<String> columns = new ArrayList<>(columnSet);
        // 固定列序，避免故障恢复时不同批次列序不一致导致错位
        Collections.sort(columns);

        StringBuilder colSb = new StringBuilder();
        StringBuilder placeholderSb = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                colSb.append(", ");
                placeholderSb.append(", ");
            }
            colSb.append(columns.get(i));
            placeholderSb.append("?");
        }

        String sql = String.format("INSERT INTO %s (%s) VALUES (%s)",
                GATE_TABLE, colSb.toString(), placeholderSb.toString());

        try {
            jdbcTemplate.batchUpdate(sql, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    Map<String, Object> row = rows.get(i);
                    for (int j = 0; j < columns.size(); j++) {
                        ps.setObject(j + 1, row.get(columns.get(j)));
                    }
                }

                @Override
                public int getBatchSize() {
                    return rows.size();
                }
            });
            log.info("定时入库完成: {} 条记录 → {}", rows.size(), GATE_TABLE);
        } catch (Exception e) {
            log.error("定时入库失败, {} 条记录待重试(内存写回/Redis保留)", rows.size(), e);
            // 内存兜底行写回缓存；Redis 行保留在队列中，下轮重试（去重兜底）
            for (Map<String, Object> row : memRows) {
                String cacheKey = row.get("site") + "_" + row.get("device") + "_" + row.get("gate_no");
                latestDataCache.putIfAbsent(cacheKey, row);
            }
            return;
        }

        // 4. 落库成功，删除已消费的 Redis 队列条目
        for (MqttRedisBuffer.Batch batch : redisBatches) {
            redisBuffer.ack(batch.siteId, batch.count);
        }

        // 闸门数据入库成功后，计算各站实时流量并写入流量表（失败仅跳过本批流量，不影响闸门数据）
        try {
            List<Map<String, Object>> wtRows = buildWtRows(rows);
            insertWtRows(wtRows);
        } catch (Exception e) {
            log.warn("闸站流量计算/入库失败, 跳过本批流量写入", e);
        }
    }

    /** 启动补偿：应用就绪后先把 Redis 残留缓冲（上次进程被杀遗留）落库一次 */
    @EventListener(ApplicationReadyEvent.class)
    public void flushOnStartup() {
        try {
            flushToDb();
        } catch (Exception e) {
            log.warn("启动补偿落库失败: {}", e.getMessage());
        }
    }

    /** 停机补偿：优雅关闭时尽力落库（SIGKILL 不触发，由 Redis 缓冲兜底） */
    @PreDestroy
    public void flushOnShutdown() {
        try {
            flushToDb();
        } catch (Exception e) {
            log.warn("停机补偿落库失败: {}", e.getMessage());
        }
    }

    /** Redis JSON 反序列化后时间字段为 epoch millis(数字)，统一还原为 Timestamp 供 JDBC 写入 */
    private void normalizeTimestamps(Map<String, Object> row) {
        for (String key : TIMESTAMP_FIELDS) {
            Object v = row.get(key);
            if (v instanceof Timestamp) {
                continue;
            }
            if (v instanceof Number) {
                row.put(key, new Timestamp(((Number) v).longValue()));
            } else if (v instanceof String) {
                try {
                    row.put(key, Timestamp.valueOf(((String) v).trim().replace('T', ' ')));
                } catch (Exception e) {
                    row.remove(key);
                }
            }
        }
    }

    // ======================== 流量计算 ========================

    /**
     * 聚合本批缓存行，按站计算实时流量，生成 wt_nfo 流量表行。
     * 守卫场景（水位/开度缺失、无配置、倒流、H≤0 等）跳过该站。
     */
    private List<Map<String, Object>> buildWtRows(List<Map<String, Object>> rows) {
        // 按 site 聚合（水位是站级共享值，开度是孔级）
        Map<String, List<Map<String, Object>>> bySite = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            Object site = row.get("site");
            if (site == null) {
                continue;
            }
            bySite.computeIfAbsent(String.valueOf(site), k -> new ArrayList<>()).add(row);
        }

        List<Map<String, Object>> wtRows = new ArrayList<>();
        for (Map.Entry<String, List<Map<String, Object>>> entry : bySite.entrySet()) {
            String siteId = entry.getKey();
            List<Map<String, Object>> siteRows = entry.getValue();

            // 守卫5/6：无配置或脏配置 → 整站跳过
            GateDischargeCalculator.SluiceConfig config = getSluiceConfig(siteId);
            if (config == null) {
                log.warn("站点无有效流量计算配置, 跳过流量入库: site={}", siteId);
                continue;
            }

            // 水位为站级共享值，取该站任一行
            Map<String, Object> sampleRow = siteRows.get(0);
            Double upZ = toDouble(sampleRow.get("up_z"));
            if (upZ == null || upZ.isNaN()) {
                log.debug("上游水位缺失, 跳过流量计算: site={}", siteId);
                continue;
            }
            Double downZ = toDouble(sampleRow.get("down_z"));
            if (downZ == null || downZ.isNaN()) {
                log.debug("下游水位缺失, 跳过流量计算: site={}", siteId);
                continue;
            }

            // 逐孔收集开度；首孔设备取 gate_no 最小的行（站级流量归首孔，与 RabbitMQ 一致）
            List<Double> openDegrees = new ArrayList<>();
            Map<String, Object> firstGateRow = null;
            int firstGateNo = Integer.MAX_VALUE;
            boolean skip = false;
            for (Map<String, Object> row : siteRows) {
                Double openDegree = toDouble(row.get("open_degree"));
                if (openDegree == null || openDegree.isNaN() || openDegree < 0) {
                    // 守卫4：任一孔开度缺失或为负 → 整站跳过（避免站流量偏小失真）
                    log.debug("闸孔开度缺失或异常, 整站跳过流量计算: site={}, gate_no={}",
                            siteId, row.get("gate_no"));
                    skip = true;
                    break;
                }
                openDegrees.add(openDegree);
                int gateNo = parseInt(row.get("gate_no"));
                if (gateNo < firstGateNo) {
                    firstGateNo = gateNo;
                    firstGateRow = row;
                }
            }
            if (skip || openDegrees.isEmpty()) {
                continue;
            }

            Double totalQ = GateDischargeCalculator.calculateSiteDischarge(
                    config, upZ, downZ, openDegrees, siteId);
            if (totalQ == null) {
                continue;
            }

            // 四级累计流量(服务端梯形积分)：timetf时段增量 → tf日 / ytf年 / ttf总
            Timestamp wtNow = new Timestamp(System.currentTimeMillis());
            double[] acc = computeWtAccumulations(siteId, wtNow, totalQ);
            wtRows.add(buildWtRow(siteId, firstGateRow != null ? firstGateRow : sampleRow,
                    upZ, totalQ, wtNow, acc));
        }
        return wtRows;
    }

    /**
     * 组装 wt_nfo 站级一行：stcd 不写（MQTT 无 stcd），site + device 关联，
     * z=上游水位，q=总流量，acc={timetf时段, tf日, ytf年, ttf总} 四级累计流量(服务端计算)
     */
    private Map<String, Object> buildWtRow(String siteId, Map<String, Object> gateRow,
                                           double upZ, double totalQ, Timestamp tm, double[] acc) {
        Map<String, Object> map = new LinkedHashMap<>();

        // 系统字段（与 RabbitMQ 行结构一致）
        map.put("id", IdGenerator.generate());
        map.put("corp_code", corpCode);
        map.put("created_at", tm);
        map.put("created_by", "SYSTEM");
        map.put("updated_at", tm);
        map.put("updated_by", "SYSTEM");

        // 业务字段（按 wt_nfo 实际列过滤，列名元数据缺失时不校验直接写入）
        if (wtColumns.isEmpty() || wtColumns.contains("site")) {
            map.put("site", siteId);
        }
        if (wtColumns.isEmpty() || wtColumns.contains("device")) {
            Object device = gateRow.get("device");
            if (device != null) {
                map.put("device", device);
            }
        }
        if (wtColumns.isEmpty() || wtColumns.contains("z")) {
            map.put("z", upZ);
        }
        if (wtColumns.isEmpty() || wtColumns.contains("q")) {
            map.put("q", totalQ);
        }
        if (wtColumns.isEmpty() || wtColumns.contains("tm")) {
            map.put("tm", tm);
        }
        if (wtColumns.isEmpty() || wtColumns.contains("timetf")) {
            map.put("timetf", acc[0]);
        }
        if (wtColumns.isEmpty() || wtColumns.contains("tf")) {
            map.put("tf", acc[1]);
        }
        if (wtColumns.isEmpty() || wtColumns.contains("ytf")) {
            map.put("ytf", acc[2]);
        }
        if (wtColumns.isEmpty() || wtColumns.contains("ttf")) {
            map.put("ttf", acc[3]);
        }
        return map;
    }

    /**
     * 计算站点四级累计流量(服务端梯形积分)：timetf时段 / tf日 / ytf年 / ttf总，单位 m³。
     * 查 wt_nfo 该站最近一行(MQTT行)，时段增量 delta = (lastQ + q) / 2 × Δt(Δt = now - 上行tm)。
     * 日累计：同天继承 lastTf + delta，跨天/首行从 delta 起算；
     * 年累计：同年继承 lastYtf + delta，跨年/首行从 delta 起算；
     * 总累计：永远继承 lastTtf + delta(改造前旧行无 ttf 视为 0)。
     * 间隔超 2h 视为数据断层(断报/停机)，delta=0 不积分防止累计虚增；
     * 1~2h 缺批容忍并积分(近似值)但 WARN 提醒排查；乱序(Δt<0)同样不积分。
     * 返回 double[]{timetf, tf, ytf, ttf}，异常时返回全 0。
     */
    private double[] computeWtAccumulations(String siteId, Timestamp now, double q) {
        try {
            Timestamp dayStart = Timestamp.valueOf(now.toLocalDateTime().toLocalDate().atStartOfDay());
            Timestamp yearStart = Timestamp.valueOf(now.toLocalDateTime().toLocalDate().withDayOfYear(1).atStartOfDay());

            Timestamp lastTm = null;
            Double lastQ = null;
            Double lastTf = null;
            Double lastYtf = null;
            Double lastTtf = null;
            String sql = "SELECT tm, q, tf, ytf, ttf FROM " + WT_NFO_TABLE +
                    " WHERE site = ? AND (stcd IS NULL OR stcd = '') AND tm < ? ORDER BY tm DESC LIMIT 1";
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql, siteId, now);
            if (rows != null && !rows.isEmpty()) {
                Map<String, Object> row = rows.get(0);
                lastTm = toDbTimestamp(row.get("tm"));
                lastQ = toDouble(row.get("q"));
                lastTf = toDouble(row.get("tf"));
                lastYtf = toDouble(row.get("ytf"));
                lastTtf = toDouble(row.get("ttf"));
            }

            double delta = 0;
            if (lastTm != null && lastQ != null && lastQ >= 0) {
                long dtMs = now.getTime() - lastTm.getTime();
                double dtSec = dtMs / 1000.0;
                if (dtMs < 0) {
                    log.warn("MQTT流量积分时间倒挂(乱序), 该段不积分: site={}, 间隔={}s", siteId, dtSec);
                } else if (dtSec > 7200) {
                    log.warn("MQTT流量积分间隔超2h(断报/停机), 该段不积分: site={}, 间隔={}s", siteId, dtSec);
                } else {
                    if (dtSec > 3600) {
                        log.warn("MQTT流量积分间隔超1h(疑似缺批), 积分为近似值: site={}, 间隔={}s", siteId, dtSec);
                    }
                    delta = (lastQ + q) / 2.0 * dtSec;
                }
            }
            // 首行/上行无效：delta=0，各级累计从 0 起算

            double timetf = delta;
            double tf = (lastTm != null && lastTm.getTime() >= dayStart.getTime() && lastTf != null)
                    ? lastTf + delta : delta;
            double ytf = (lastTm != null && lastTm.getTime() >= yearStart.getTime() && lastYtf != null)
                    ? lastYtf + delta : delta;
            double ttf = (lastTtf != null) ? lastTtf + delta : delta;
            return new double[]{timetf, tf, ytf, ttf};
        } catch (Exception e) {
            log.warn("计算累计流量失败, 累计列按0入库: site={}, {}", siteId, e.getMessage());
            return new double[]{0, 0, 0, 0};
        }
    }

    /** Object → Timestamp（兼容 Timestamp/Date/文本），转换失败返回 null */
    private Timestamp toDbTimestamp(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Timestamp) {
            return (Timestamp) value;
        }
        if (value instanceof java.util.Date) {
            return new Timestamp(((java.util.Date) value).getTime());
        }
        try {
            return Timestamp.valueOf(String.valueOf(value));
        } catch (Exception e) {
            return null;
        }
    }

    /** 批量写入流量表（列序固定，与闸门表写入方式一致） */
    private void insertWtRows(List<Map<String, Object>> wtRows) {
        if (wtRows.isEmpty()) {
            return;
        }

        Set<String> columnSet = new LinkedHashSet<>();
        for (Map<String, Object> row : wtRows) {
            for (String key : row.keySet()) {
                if (wtColumns.isEmpty() || wtColumns.contains(key.toLowerCase())) {
                    columnSet.add(key);
                }
            }
        }
        List<String> columns = new ArrayList<>(columnSet);
        Collections.sort(columns);

        StringBuilder colSb = new StringBuilder();
        StringBuilder placeholderSb = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                colSb.append(", ");
                placeholderSb.append(", ");
            }
            colSb.append(columns.get(i));
            placeholderSb.append("?");
        }

        String sql = String.format("INSERT INTO %s (%s) VALUES (%s)",
                WT_NFO_TABLE, colSb.toString(), placeholderSb.toString());

        jdbcTemplate.batchUpdate(sql, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                Map<String, Object> row = wtRows.get(i);
                for (int j = 0; j < columns.size(); j++) {
                    ps.setObject(j + 1, row.get(columns.get(j)));
                }
            }

            @Override
            public int getBatchSize() {
                return wtRows.size();
            }
        });
        log.info("闸站流量入库完成: {} 条记录 → {}", wtRows.size(), WT_NFO_TABLE);
    }

    /**
     * 查询站点流量计算配置：version 最大 + created_at 最新，带 5 分钟缓存。
     * 查无记录/脏配置返回 null，同样缓存（避免每批反复查库）。
     */
    private GateDischargeCalculator.SluiceConfig getSluiceConfig(String siteId) {
        long now = System.currentTimeMillis();
        SluiceConfigEntry cached = sluiceConfigCache.get(siteId);
        if (cached != null && now - cached.loadTime < SLUICE_CACHE_TTL_MS) {
            return cached.config;
        }

        GateDischargeCalculator.SluiceConfig config = loadSluiceConfig(siteId);
        sluiceConfigCache.put(siteId, new SluiceConfigEntry(config, now));
        return config;
    }

    private GateDischargeCalculator.SluiceConfig loadSluiceConfig(String siteId) {
        try {
            String sql = "SELECT full_open_free_coeff, width, bottom_elevation, " +
                    "submerged_flow_coeff, controlled_free_coeff, orifice_submerged_coeff, height " +
                    "FROM " + SLUICE_TABLE + " WHERE site = ? ORDER BY version DESC, created_at DESC LIMIT 1";
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql, siteId);
            if (rows == null || rows.isEmpty()) {
                log.warn("站点未配置流量计算参数(sluice_discharge): site={}", siteId);
                return null;
            }
            Map<String, Object> row = rows.get(0);

            // 字段可能为字符串或数值，统一按文本解析
            Double m     = parseDoubleOrNull(row.get("full_open_free_coeff"));
            Double phi   = parseDoubleOrNull(row.get("submerged_flow_coeff"));
            Double mu    = parseDoubleOrNull(row.get("controlled_free_coeff"));
            Double mu2   = parseDoubleOrNull(row.get("orifice_submerged_coeff"));
            Double width = parseDoubleOrNull(row.get("width"));
            Double bottom = parseDoubleOrNull(row.get("bottom_elevation"));
            Double height = parseDoubleOrNull(row.get("height"));

            if (m == null || phi == null || mu == null || mu2 == null
                    || width == null || bottom == null || height == null) {
                log.warn("流量计算配置字段缺失或非数值, 跳过: site={}, row={}", siteId, row);
                return null;
            }
            // 守卫6：系数/孔宽/闸底高程 ≤0 视为脏配置
            if (m <= 0 || phi <= 0 || mu <= 0 || mu2 <= 0
                    || width <= 0 || bottom <= 0 || height <= 0) {
                log.warn("流量计算配置异常(存在≤0值), 跳过: site={}, m={}, phi={}, mu={}, mu2={}, width={}, bottom={}, height={}",
                        siteId, m, phi, mu, mu2, width, bottom, height);
                return null;
            }
            return new GateDischargeCalculator.SluiceConfig(siteId, m, phi, mu, mu2, width, bottom, height);
        } catch (Exception e) {
            log.warn("查询流量计算配置失败: site={}, 错误: {}", siteId, e.getMessage());
            return null;
        }
    }

    /** 配置缓存条目（config 为 null 表示查无记录/脏配置，同样短期缓存避免反复查库） */
    private static class SluiceConfigEntry {
        final GateDischargeCalculator.SluiceConfig config;
        final long loadTime;

        SluiceConfigEntry(GateDischargeCalculator.SluiceConfig config, long loadTime) {
            this.config = config;
            this.loadTime = loadTime;
        }
    }

    /** Object → Double（兼容 Number 与文本），解析失败返回 null */
    private Double toDouble(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number) {
            return ((Number) value).doubleValue();
        }
        return parseDoubleOrNull(value);
    }

    private Double parseDoubleOrNull(Object value) {
        try {
            return Double.parseDouble(String.valueOf(value));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private int parseInt(Object value) {
        try {
            return Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return Integer.MAX_VALUE;
        }
    }

    // ======================== 解析 ========================

    /**
     * 将扁平 JSON 按前缀分组，并提取标签类型+编号
     *
     * 输入: {"NSS_HMI_B_000.PV":0, "NSS_HMI_R_000.PV":0.0004, ...}
     * 输出: {"NSS": {"B_000":"0", "R_000":"0.0004", "RX_020":"42.64", ...}, ...}
     */
    private Map<String, Map<String, String>> groupByPrefix(JsonNode root) {
        Map<String, Map<String, String>> result = new LinkedHashMap<>();
        Iterator<String> fieldNames = root.fieldNames();
        while (fieldNames.hasNext()) {
            String fullKey = fieldNames.next();
            int firstUnderscore = fullKey.indexOf('_');
            if (firstUnderscore <= 0) continue;

            String prefix = fullKey.substring(0, firstUnderscore);
            String suffix = fullKey.substring(firstUnderscore + 1); // "HMI_B_000.PV"

            // 去掉 "HMI_" 和 ".PV"
            if (suffix.startsWith("HMI_")) {
                suffix = suffix.substring(4);
            }
            if (suffix.endsWith(".PV")) {
                suffix = suffix.substring(0, suffix.length() - 3);
            }

            String value = root.get(fullKey).asText();
            result.computeIfAbsent(prefix, k -> new LinkedHashMap<>()).put(suffix, value);
        }
        return result;
    }

    // ======================== 查询 ========================

    /** 按站点名称查 t_auto_hltgq_5nw74_vnqqef.zzkaec → id (带缓存) */
    private String lookupSiteByName(String siteName) {
        return siteCache.computeIfAbsent(siteName, name -> {
            try {
                String sql = "SELECT id FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef WHERE zzkaec = ?";
                List<String> results = jdbcTemplate.queryForList(sql, String.class, name);
                if (results != null && !results.isEmpty()) {
                    return results.get(0);
                }
            } catch (Exception e) {
                log.warn("查找站点失败, siteName={}, 错误: {}", name, e.getMessage());
            }
            return null;
        });
    }

    /** 按设备名查 t_auto_hltgq_water_device.name → id，不存在则自动创建 (带缓存) */
    private String lookupOrCreateDevice(String deviceName, String siteId) {
        return deviceCache.computeIfAbsent(deviceName, name -> {
            try {
                String sql = "SELECT id FROM " + DEVICE_TABLE + " WHERE name = ?";
                List<String> results = jdbcTemplate.queryForList(sql, String.class, name);
                if (results != null && !results.isEmpty()) {
                    return results.get(0);
                }
            } catch (Exception e) {
                log.warn("查找设备失败, name={}, 错误: {}", name, e.getMessage());
            }

            // 不存在则创建（MQTT仅有闸门数据，type固定为#4#）
            try {
                String deviceId = IdGenerator.generate();
                Timestamp now = new Timestamp(System.currentTimeMillis());
                String sql = "INSERT INTO " + DEVICE_TABLE +
                        " (id, corp_code, created_at, created_by, updated_at, updated_by, name, site, type) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
                jdbcTemplate.update(sql, deviceId, corpCode, now, "SYSTEM", now, "SYSTEM", name, siteId, "#4#");
                log.info("已自动创建设备: name={}, id={}", name, deviceId);
                return deviceId;
            } catch (Exception e) {
                log.error("创建设备失败, name={}, 错误: {}", name, e.getMessage());
                return null;
            }
        });
    }

    // ======================== 组装字段 ========================

    private Map<String, Object> buildFieldMap(String siteId, String deviceId, int gateNo,
            Map<String, String> fields, String upZ, String downZ, Timestamp now) {

        Map<String, Object> map = new LinkedHashMap<>();

        // 系统字段（所有表统一）
        map.put("id",          IdGenerator.generate());
        map.put("corp_code",   corpCode);
        map.put("created_at",  now);
        map.put("created_by",  "SYSTEM");
        map.put("updated_at",  now);
        map.put("updated_by",  "SYSTEM");

        // 业务字段
        map.put("site",        siteId);
        map.put("device",      deviceId);
        map.put("gate_no",     String.valueOf(gateNo));
        map.put("tm",          now);
        map.put("date",        now);
        map.put("ctime",       now);
        map.put("status",      "#1#");

        // 水位（站级，每个闸孔行都填充）；守卫：>0且≤1000；
        // 通讯异常哨兵值(FFFFFFFF/4294967295)不丢弃，归一化为-9991入库表示设备通讯异常；
        // PLC上报-999(设备不存在)保持原值入库，与-9991区分
        if (upZ != null) {
            Double val = parseDoubleSafe(upZ, "up_z");
            if (val == null && isCommErrorText(upZ)) val = COMM_ERROR_INSERT_VALUE;
            else if (val != null && val == SENSOR_COMM_ERR) val = COMM_ERROR_INSERT_VALUE;
            if (val != null && (val == -999 || val == COMM_ERROR_INSERT_VALUE
                    || (val > 0 && val <= MAX_WATER_LEVEL))) {
                map.put("up_z", val);
            }
        }
        if (downZ != null) {
            Double val = parseDoubleSafe(downZ, "down_z");
            if (val == null && isCommErrorText(downZ)) val = COMM_ERROR_INSERT_VALUE;
            else if (val != null && val == SENSOR_COMM_ERR) val = COMM_ERROR_INSERT_VALUE;
            if (val != null && (val == -999 || val == COMM_ERROR_INSERT_VALUE
                    || (val > 0 && val <= MAX_WATER_LEVEL))) {
                map.put("down_z", val);
            }
        }

        // 闸门开度 R_{gateNo-1} → open_degree；守卫：物理范围 [0, 50]m，越界不入库；
        // 通讯异常哨兵值(FFFFFFFF/4294967295)以-9991入库表示设备通讯异常；
        // PLC上报-999(设备不存在)保持原值入库，与-9991区分
        String rKey = "R_" + String.format("%03d", gateNo - 1);
        if (fields.containsKey(rKey)) {
            Double val = parseDoubleSafe(fields.get(rKey), "open_degree");
            if (val == null && isCommErrorText(fields.get(rKey))) val = COMM_ERROR_INSERT_VALUE;
            else if (val != null && val == SENSOR_COMM_ERR) val = COMM_ERROR_INSERT_VALUE;
            if (val != null && (val == -999 || val == COMM_ERROR_INSERT_VALUE
                    || (val >= 0 && val <= MAX_OPEN_DEGREE))) {
                map.put("open_degree", val);
            }
        }

        // DI 状态 B_{base}~B_{base+7} → local/remote/...；守卫：仅接受0/1，其他值视为PLC异常不入库
        int bBase = (gateNo - 1) * 16;
        for (int i = 0; i < 8; i++) {
            String bKey = "B_" + String.format("%03d", bBase + i);
            if (fields.containsKey(bKey)) {
                Integer val = parseIntSafe(fields.get(bKey), DI_FIELDS[i]);
                if (val != null && (val == 0 || val == 1)) map.put(DI_FIELDS[i], val);
            }
        }

        return map;
    }

    /** 安全解析double，解析失败返回null并记录日志 */
    private Double parseDoubleSafe(String value, String fieldName) {
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            log.debug("MQTT数值解析失败, field={}, value={}", fieldName, value);
            return null;
        }
    }

    /** 文本形式的通讯异常哨兵值判断（十六进制FFFFFFFF/十进制4294967295），归一化为-9991入库 */
    private static boolean isCommErrorText(String value) {
        if (value == null) return false;
        String t = value.trim();
        return "FFFFFFFF".equalsIgnoreCase(t)
                || "FFFFFFFFFFFFFFFF".equalsIgnoreCase(t)
                || "4294967295".equals(t);
    }

    /** 安全解析int，解析失败返回null并记录日志 */
    private Integer parseIntSafe(String value, String fieldName) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            log.debug("MQTT数值解析失败, field={}, value={}", fieldName, value);
            return null;
        }
    }

    // ======================== 站点状态 ========================

    /**
     * MQTT 开度告警挂接（按闸孔检查）：哨兵值-9991→设备异常告警；正常值→关闭设备异常告警
     * 并做 #4# 闸门阈值判定；-999(设备不存在)不告警不判定。
     */
    private void checkDeviceAlerts(String siteId, String deviceId, String siteName,
                                   int gateNo, Map<String, Object> fieldMap, Timestamp tm) {
        String metric = "闸孔" + gateNo;
        Double open = toDouble(fieldMap.get("open_degree"));
        if (open != null && open == COMM_ERROR_INSERT_VALUE) {
            alertService.reportDeviceError(siteId, deviceId, siteName, metric, tm);
        } else if (open != null && open >= 0) {
            alertService.closeDeviceError(siteId, deviceId, siteName, metric);
            // zb 传空串=通用指标行
            alertService.evaluateThreshold(siteId, deviceId, AlertService.TYPE_GATE,
                    siteName, metric, "", open, tm);
        }
    }

    /**
     * MQTT 站级水位(闸前/闸后)告警挂接：独立于闸孔循环执行一次（不依赖 1 号孔开度数据是否存在），
     * 挂靠 1 号孔设备。哨兵值-9991→设备异常告警；正常值→关闭设备异常告警并做 #1# 水位阈值判定
     * （按入库值判定，MQTT 无基准高程修正，口径为原始值）。
     * 2026-10-26 改造：显式传 zb=up_z/down_z，阈值表闸站按闸前/闸后分行配置，
     * 不传指标会匹配不到各自的行导致告警失效。
     */
    private void checkStationWaterLevelAlerts(String siteId, String deviceId, String siteName,
                                              Map<String, Object> fieldMap, Timestamp tm) {
        Double upZ = toDouble(fieldMap.get("up_z"));
        if (upZ != null && upZ == COMM_ERROR_INSERT_VALUE) {
            alertService.reportDeviceError(siteId, deviceId, siteName, "闸前水位", tm);
        } else if (upZ != null && upZ > 0) {
            alertService.closeDeviceError(siteId, deviceId, siteName, "闸前水位");
            alertService.evaluateThreshold(siteId, deviceId, AlertService.TYPE_WATER_LEVEL,
                    siteName, "闸前水位", "up_z", upZ, tm);
        }
        Double downZ = toDouble(fieldMap.get("down_z"));
        if (downZ != null && downZ == COMM_ERROR_INSERT_VALUE) {
            alertService.reportDeviceError(siteId, deviceId, siteName, "闸后水位", tm);
        } else if (downZ != null && downZ > 0) {
            alertService.closeDeviceError(siteId, deviceId, siteName, "闸后水位");
            alertService.evaluateThreshold(siteId, deviceId, AlertService.TYPE_WATER_LEVEL,
                    siteName, "闸后水位", "down_z", downZ, tm);
        }
    }

    /** 已标记在线的站点ID集合（当天去重） */
    private final Set<String> todayOnlineSet = ConcurrentHashMap.newKeySet();

    /** 收到MQTT报文即标记站点在线（当天首次才写DB） */
    private void markSiteOnline(String siteId) {
        if (!todayOnlineSet.add(siteId)) return;
        try {
            Timestamp now = new Timestamp(System.currentTimeMillis());
            // 无条件更新：跨天后即使已经 #1# 也要刷新 updated_at，
            // 否则 checkOfflineSites 会在 24h 后误标为离线
            String sql = "UPDATE " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef " +
                         "SET zebpsu = '#1#', updated_at = ?, updated_by = 'SYSTEM' " +
                         "WHERE id = ?";
            int rows = jdbcTemplate.update(sql, now, siteId);
            if (rows > 0) {
                log.debug("MQTT站点标记在线: site={}", siteId);
                // 站点恢复通信：关闭该站全部失联告警
                alertService.closeOfflineAlerts(siteId);
            }
        } catch (Exception e) {
            log.debug("MQTT标记站点在线失败, site={}: {}", siteId, e.getMessage());
        }
    }

    /**
     * 收到MQTT报文即标记设备在线（条件式更新，与 MonitorDataService 同款：
     * status 非 '#1#' 或跨天首条才写，同天重复报文 0 行，无需去重集合与每日重置；
     * 离线巡检误标后下一条报文自动纠正）。含首次报文创建的新设备。
     */
    private void markDeviceOnline(String deviceId) {
        if (deviceId == null) return;
        try {
            Timestamp now = new Timestamp(System.currentTimeMillis());
            String sql = "UPDATE " + DEVICE_TABLE +
                         " SET status = '#1#', updated_at = ?, updated_by = 'SYSTEM' " +
                         "WHERE id = ? AND (status IS DISTINCT FROM '#1#' OR updated_at < date_trunc('day', now()))";
            int rows = jdbcTemplate.update(sql, now, deviceId);
            if (rows > 0) {
                log.debug("MQTT设备标记在线: device={}", deviceId);
            }
        } catch (Exception e) {
            log.debug("MQTT标记设备在线失败, device={}: {}", deviceId, e.getMessage());
        }
    }

    /** 每天0点清空 todayOnlineSet，确保失联后恢复的站点能被重新标记在线 */
    @Scheduled(cron = "0 0 0 * * ?")
    public void resetOnlineSet() {
        int size = todayOnlineSet.size();
        todayOnlineSet.clear();
        log.debug("MQTT todayOnlineSet已重置, {} 个站点可重新标记在线", size);
    }

}
