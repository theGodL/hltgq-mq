package com.qgyun.hltgq.hltgqmq.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.qgyun.hltgq.hltgqmq.config.GatePushProperties;
import com.qgyun.hltgq.hltgqmq.config.WaterLevelDatumProperties;
import com.qgyun.hltgq.hltgqmq.util.IdGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 一体化闸门 HTTP 推送处理服务（慧图物联网平台新版明文 JSON 数组推送）。
 *
 * 字段口径按《慧达全渠道产品-物模型-2026_12_17》（camelCase）：
 * - REPORT_PROPERTY.properties 中 upperWaterLevel/lowerWaterLevel(m) → up_z/down_z（>0 叠加基准高程）、
 *   gatePosition(mm) → open_degree(m)、instantaneousFlow(m³/s) → wt_nfo.q（服务端积分，totalFlow 不采信）、
 *   remoteLocalMode(1远程控制模式/2现地控制模式) → local/remote、motionState(1上升/2下降/3停止) → open_run/close_run。
 * - 单条含 headers/messageType/deviceId/properties/timestamp；非 REPORT_PROPERTY/字段无效/未映射站点跳过入库并打日志。
 *
 * 设备编码映射配置化：gate-push.site-map.<deviceId或deviceName>=<站点stcd或站点名>；
 * 未映射时留痕+WARN 日志不写业务表。
 * 数值守卫、基准高程、阈值/设备异常告警、在线标记均复用现有口径（对齐 MqttGateDataService）。
 */
@Service
public class GatePushService {

    private static final Logger log = LoggerFactory.getLogger(GatePushService.class);

    private static final String SCHEMA = "\"qixiao-apaas\".";
    private static final String SITE_TABLE   = SCHEMA + "t_auto_hltgq_5nw74_vnqqef";
    private static final String DEVICE_TABLE = SCHEMA + "t_auto_hltgq_water_device";
    private static final String GATE_TABLE   = SCHEMA + "t_auto_hltgq_water_gate";
    private static final String WT_NFO_TABLE = SCHEMA + "t_auto_hltgq_water_wt_nfo";
    private static final String MSG_TABLE    = SCHEMA + "t_auto_hltgq_water_msg_info";

    private static final double MAX_WATER_LEVEL = 1000;
    private static final double MAX_OPEN_DEGREE = 50;
    private static final double MAX_FLOW = 100;
    private static final double SENSOR_COMM_ERR = 4294967295.0;
    private static final double COMM_ERROR_INSERT_VALUE = -9991;

    /** 时间合理性守卫：早于 2000 年视为无效 */
    private static final long MIN_TM_EPOCH_MS = Timestamp.valueOf("2000-01-01 00:00:00").getTime();
    /** 超前服务器 2 小时视为设备时钟异常 */
    private static final long MAX_TM_AHEAD_MS = 2 * 3600 * 1000L;
    /** 新版明文数组单批最大条数（防公网无鉴权接口被超大批次放大 DB/日志压力） */
    private static final int MAX_IOT_BATCH_ITEMS = 500;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private AlertService alertService;

    @Autowired
    private GatePushProperties props;

    @Autowired
    private WaterLevelDatumProperties waterLevelDatumProperties;

    @Value("${app.corp-code:hltgq}")
    private String corpCode;

    /** 各表有效列名缓存（动态列适配，同现有服务口径） */
    private Set<String> gateColumns = Collections.emptySet();
    private Set<String> wtColumns = Collections.emptySet();
    private Set<String> msgColumns = Collections.emptySet();

    /** address → 站点信息缓存（仅缓存命中结果） */
    private final ConcurrentMap<String, SiteInfo> siteCache = new ConcurrentHashMap<>();
    /** address → 未命中缓存的过期时间（短 TTL，站点档案补齐后自动生效，无需重启） */
    private final ConcurrentMap<String, Long> siteMissCache = new ConcurrentHashMap<>();
    private static final long SITE_MISS_TTL_MS = 60_000L;
    /** 未命中缓存条数上限（超限清理过期条目，仍满则不缓存，防陌生设备编码撑爆堆内存） */
    private static final int SITE_MISS_CACHE_MAX = 4096;
    /** 站点分段锁（64 段，按 siteId 哈希）：串行化同站 去重检查→插入→累计，防 HTTP 并发重复行 */
    private static final Object[] SITE_LOCKS = new Object[64];
    static {
        for (int i = 0; i < SITE_LOCKS.length; i++) {
            SITE_LOCKS[i] = new Object();
        }
    }
    /** 设备名 → 设备id 缓存 */
    private final ConcurrentMap<String, String> deviceCache = new ConcurrentHashMap<>();

    @PostConstruct
    public void init() {
        gateColumns = loadColumns("t_auto_hltgq_water_gate", "闸门数据表");
        wtColumns = loadColumns("t_auto_hltgq_water_wt_nfo", "流量表");
        msgColumns = loadColumns("t_auto_hltgq_water_msg_info", "报文流水表");

        // 启动期打印关键配置，便于上线核对白名单与单位系数
        int siteMapSize = props.getSiteMap() != null ? props.getSiteMap().size() : 0;
        int whitelistSize = props.getIpWhitelist() != null ? props.getIpWhitelist().size() : 0;
        int trustedProxySize = props.getTrustedProxies() != null ? props.getTrustedProxies().size() : 0;
        log.info("一体化闸门推送: 水位换算系数={}, 闸位换算系数={}, 地址映射={}条, 来源IP白名单={}条({}), 可信反代={}条({}), 明文JSON数组推送已启用",
                props.getWaterLevelScale(), props.getOpenValueScale(), siteMapSize, whitelistSize, props.getIpWhitelist(),
                trustedProxySize, props.getTrustedProxies());
        if (whitelistSize == 0) {
            log.error("一体化闸门推送: gate-push.ip-whitelist 未配置, 所有推送请求将被拒绝(403)");
        }
        if (trustedProxySize == 0) {
            log.warn("一体化闸门推送: gate-push.trusted-proxies 未配置, 不采信任何反向代理请求头(经nginx访问时将按代理IP校验白名单)");
        }
    }

    private Set<String> loadColumns(String table, String name) {
        try {
            String sql = "SELECT column_name FROM information_schema.columns " +
                    "WHERE table_schema = 'qixiao-apaas' AND table_name = ?";
            List<String> cols = jdbcTemplate.queryForList(sql, String.class, table);
            Set<String> set = new HashSet<>();
            for (String col : cols) {
                set.add(col.toLowerCase());
            }
            log.info("一体化闸门推送: 已加载{}列名元数据 {} 列", name, set.size());
            return set;
        } catch (Exception e) {
            log.error("一体化闸门推送: 加载{}列名元数据失败", name, e);
            return Collections.emptySet();
        }
    }

    /** 实时数据统一落库入口：告警 + 闸门行 + 流量行；按站点加锁串行化防并发重复/累计错乱 */
    private void saveRealtime(SiteInfo site, String deviceId, Timestamp tm, Timestamp now,
                              Double upZ, Double downZ, Double open, Double flow,
                              Integer local, Integer remote, Integer openRun, Integer closeRun) {
        boolean hasGateValue = upZ != null || downZ != null || open != null;
        synchronized (SITE_LOCKS[Math.floorMod(site.id.hashCode(), SITE_LOCKS.length)]) {
            checkAlerts(site, deviceId, upZ, downZ, open, tm);

            if (hasGateValue) {
                insertGateRowIfAbsent(site, deviceId, tm, now, upZ, downZ, open, local, remote, openRun, closeRun);
            }
            if (flow != null) {
                writeFlowRow(site, deviceId, tm, now, upZ, flow);
            }
        }
    }

    /**
     * 新版明文协议 DI 口径（物模型 2026_12_17）：remoteLocalMode 1远程控制模式/2现地控制模式
     * （同 setRemoteLocalMode 入参枚举）；motionState 1上升/2下降/3停止（同 manualControl 入参枚举）。
     * 未知枚举值不入库对应字段，并打 WARN 日志便于排查。
     */
    private static Integer[] mapIotDiStatus(Integer remoteLocalMode, Integer motion, String deviceCode) {
        Integer local = null, remote = null;
        if (remoteLocalMode != null) {
            if (remoteLocalMode == 1) {
                remote = 1;
                local = 0;
            } else if (remoteLocalMode == 2) {
                local = 1;
                remote = 0;
            } else {
                log.warn("新版物联网闸门推送 remoteLocalMode 未知枚举值(仅1远程/2现地有效), 忽略模式映射(不入库): deviceId={}, value={}",
                        sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN), remoteLocalMode);
            }
        }
        if (motion != null && motion != 1 && motion != 2 && motion != 3) {
            log.warn("新版物联网闸门推送 motionState 未知枚举值(仅1上升/2下降/3停止有效), 忽略运动状态映射(不入库): deviceId={}, value={}",
                    sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN), motion);
        }
        Integer[] run = mapMotionState(motion);
        return new Integer[]{local, remote, run[0], run[1]};
    }

    /** 运动状态 DI：1上升(open_run=1,close_run=0)/2下降(0,1)/3停止(0,0) */
    private static Integer[] mapMotionState(Integer motion) {
        Integer openRun = null, closeRun = null;
        if (motion != null) {
            if (motion == 1) {
                openRun = 1;
                closeRun = 0;
            } else if (motion == 2) {
                openRun = 0;
                closeRun = 1;
            } else if (motion == 3) {
                openRun = 0;
                closeRun = 0;
            }
        }
        return new Integer[]{openRun, closeRun};
    }

    // ======================== 新版物联网明文 JSON 数组推送 ========================

    /**
     * 新版物联网平台明文 JSON 数组推送入口（POST application/json，无加密）。
     * 逐条处理：数据级问题（非上报类型/未映射/字段无效）逐条跳过不影响同批其他记录；
     * 存储级失败（DB 查询/写入异常）中止批次并向上抛出，由 controller 返回非200供设备方重试
     * （闸门/流量表按 site+tm 幂等去重，整批重试安全）。
     */
    public void processIotArray(JsonNode array) {
        if (array == null || !array.isArray()) {
            return;
        }
        int total = array.size();
        if (total > MAX_IOT_BATCH_ITEMS) {
            throw new IllegalArgumentException("单批推送条数超过上限: " + total);
        }
        int saved = 0;
        int skipped = 0;
        for (int i = 0; i < total; i++) {
            try {
                if (processIotItem(array.get(i))) {
                    saved++;
                } else {
                    skipped++;
                }
            } catch (StorageException e) {
                log.error("新版物联网闸门推送存储失败(批次中止, 返回非200供设备重试): index={}/{}, saved={}, skipped={}",
                        i, total, saved, skipped, e);
                throw e;
            } catch (Exception e) {
                // 非存储类异常逐条隔离，避免单条异常数据导致整批无限重试
                skipped++;
                log.error("新版物联网闸门推送单条处理异常(跳过): index={}/{}", i, total, e);
            }
        }
        log.info("新版物联网闸门推送批次处理完成: total={}, saved={}, skipped={}", total, saved, skipped);
    }

    /**
     * 单条属性上报记录：headers/messageType/deviceId/properties/timestamp。
     * 字段映射按《慧达全渠道产品-物模型-2026_12_17》（camelCase）：
     * upperWaterLevel/lowerWaterLevel(m)→up_z/down_z、gatePosition(mm)→open_degree(m)、
     * instantaneousFlow(m³/s)→wt_nfo.q（服务端积分，totalFlow 设备累计不采信）、
     * remoteLocalMode(1远程/2现地)→local/remote、motionState(1上升/2下降/3停止)→open_run/close_run。
     */
    private boolean processIotItem(JsonNode item) {
        if (item == null || !item.isObject()) {
            log.warn("新版物联网闸门推送记录非JSON对象, 跳过");
            return false;
        }
        Timestamp now = new Timestamp(System.currentTimeMillis());
        JsonNode headers = item.get("headers");
        JsonNode props = item.get("properties");
        String messageType = text(item, "messageType");
        String deviceName = headers != null ? text(headers, "deviceName") : "";
        String deviceCode = text(item, "deviceId");
        if (deviceCode.isEmpty()) {
            deviceCode = deviceName;
        }
        if (deviceCode.isEmpty() && props != null) {
            deviceCode = propText(props, "telemetry_station_address", "telemetryStationAddress");
        }
        String rawItem = item.toString();

        SiteInfo site = resolveSite(deviceCode);
        Timestamp tm = parseIotTimestamp(item, props, now, deviceCode);
        String deviceId = site != null ? lookupOrCreateGateDevice(site) : null;

        // 原始报文留痕（旁路失败不影响主流程）
        insertMsgLog(site, deviceId, "iot", messageType, "", tm, now, rawItem);

        log.info("新版物联网闸门推送: deviceId={}, deviceName={}, messageType={}, site={}, tm={}, props={}",
                sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN),
                sanitizeSummary(deviceName, SUMMARY_VALUE_MAX_LEN),
                sanitizeSummary(messageType, SUMMARY_VALUE_MAX_LEN),
                site != null ? site.name + "(" + site.stcd + ")" : "未映射",
                tm, summarize(props));

        if (site != null) {
            markSiteOnline(site);
            markDeviceOnline(deviceId);
        }

        if (!"REPORT_PROPERTY".equalsIgnoreCase(messageType)) {
            log.info("新版物联网闸门推送非属性上报类型, 仅留痕: deviceId={}, messageType={}",
                    sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN),
                    sanitizeSummary(messageType, SUMMARY_VALUE_MAX_LEN));
            return false;
        }
        if (props == null || !props.isObject()) {
            log.warn("新版物联网闸门推送 properties 为空/非法, 跳过: deviceId={}",
                    sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN));
            return false;
        }
        if (site == null) {
            log.warn("新版物联网闸门推送设备未映射站点, 跳过业务入库(配置 gate-push.site-map.{}=<站点stcd> 后生效): deviceId={}",
                    sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN), sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN));
            return false;
        }
        if (deviceId == null) {
            log.error("新版物联网闸门推送闸孔设备缺失, 跳过: site={}", site.name);
            return false;
        }

        Double upZ = parseWaterLevel(propText(props, "upperWaterLevel"), "upperWaterLevel", deviceCode);
        Double downZ = parseWaterLevel(propText(props, "lowerWaterLevel"), "lowerWaterLevel", deviceCode);
        if (upZ != null && upZ > 0) {
            upZ = applyDatum(upZ, site.stcd);
        }
        if (downZ != null && downZ > 0) {
            downZ = applyDatum(downZ, site.stcd);
        }
        Double open = parseOpenDegree(propText(props, "gatePosition"), deviceCode);
        Double flow = parseFlow(propText(props, "instantaneousFlow"), deviceCode);
        Integer remoteLocalMode = parseIntOrNull(propText(props, "remoteLocalMode"), "remoteLocalMode", deviceCode);
        Integer motion = parseIntOrNull(propText(props, "motionState"), "motionState", deviceCode);

        String totalFlowRaw = propText(props, "totalFlow");
        if (!totalFlowRaw.isEmpty()) {
            log.info("新版物联网闸门推送 totalFlow(设备累计, 不采信, 服务端梯形积分): deviceId={}, totalFlow={}",
                    sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN),
                    sanitizeSummary(totalFlowRaw, SUMMARY_VALUE_MAX_LEN));
        }

        Integer[] di = mapIotDiStatus(remoteLocalMode, motion, deviceCode);
        Integer local = di[0], remote = di[1], openRun = di[2], closeRun = di[3];

        if (upZ == null && downZ == null && open == null && flow == null) {
            log.warn("新版物联网闸门推送无有效水位/开度/流量值, 跳过入库: site={}, props={}",
                    site.name, summarize(props));
            return false;
        }

        log.info("新版物联网闸门推送解析结果: site={}, tm={}, upZ={}, downZ={}, open={}, flow={}, remoteLocalMode={}(local={},remote={}), motionState={}(openRun={},closeRun={})",
                site.name, tm, upZ, downZ, open, flow, remoteLocalMode, local, remote, motion, openRun, closeRun);

        try {
            saveRealtime(site, deviceId, tm, now, upZ, downZ, open, flow, local, remote, openRun, closeRun);
        } catch (StorageException e) {
            throw e;
        } catch (Exception e) {
            throw new StorageException("闸门实时数据入库失败", e);
        }
        return true;
    }

    private void insertGateRowIfAbsent(SiteInfo site, String deviceId, Timestamp tm, Timestamp now,
                                       Double upZ, Double downZ, Double open,
                                       Integer local, Integer remote, Integer openRun, Integer closeRun) {
        // 幂等去重：同站点 + 闸孔1 + 采集时间 已存在则跳过（设备方重试/重复推送）
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM " + GATE_TABLE + " WHERE site = ? AND gate_no = '1' AND tm = ?",
                    Integer.class, site.id, tm);
            if (cnt != null && cnt > 0) {
                log.info("一体化闸门实时数据重复(同站点同采集时间), 跳过入库: site={}, tm={}", site.name, tm);
                return;
            }
        } catch (Exception e) {
            log.debug("一体化闸门gate去重检查失败, 放行: {}", e.getMessage());
        }

        Map<String, Object> fm = new LinkedHashMap<>();
        fm.put("id", IdGenerator.generate());
        fm.put("corp_code", corpCode);
        fm.put("created_at", now);
        fm.put("created_by", "SYSTEM");
        fm.put("updated_at", now);
        fm.put("updated_by", "SYSTEM");
        fm.put("site", site.id);
        fm.put("device", deviceId);
        fm.put("stcd", site.stcd);
        fm.put("gate_no", "1");
        fm.put("tm", tm);
        fm.put("date", tm);
        fm.put("ctime", tm);
        fm.put("status", "#1#");
        if (open != null) fm.put("open_degree", open);
        if (upZ != null) fm.put("up_z", upZ);
        if (downZ != null) fm.put("down_z", downZ);
        if (local != null) fm.put("local", local);
        if (remote != null) fm.put("remote", remote);
        if (openRun != null) fm.put("open_run", openRun);
        if (closeRun != null) fm.put("close_run", closeRun);

        insertRow(GATE_TABLE, gateColumns, fm);
        log.info("一体化闸门实时数据入库成功: site={}, gate_no=1, tm={}, up_z={}, down_z={}, open_degree={}",
                site.name, tm, upZ, downZ, open);
    }

    // ======================== 告警 ========================

    private void checkAlerts(SiteInfo site, String deviceId, Double upZ, Double downZ, Double open, Timestamp tm) {
        if (upZ != null) {
            if (upZ == COMM_ERROR_INSERT_VALUE) {
                alertService.reportDeviceError(site.id, deviceId, site.name, "闸前水位", tm);
            } else if (upZ > 0) {
                alertService.closeDeviceError(site.id, deviceId, site.name, "闸前水位");
                alertService.evaluateThreshold(site.id, deviceId, AlertService.TYPE_WATER_LEVEL,
                        site.name, "闸前水位", "up_z", upZ, tm);
            }
        }
        if (downZ != null) {
            if (downZ == COMM_ERROR_INSERT_VALUE) {
                alertService.reportDeviceError(site.id, deviceId, site.name, "闸后水位", tm);
            } else if (downZ > 0) {
                alertService.closeDeviceError(site.id, deviceId, site.name, "闸后水位");
                alertService.evaluateThreshold(site.id, deviceId, AlertService.TYPE_WATER_LEVEL,
                        site.name, "闸后水位", "down_z", downZ, tm);
            }
        }
        if (open != null) {
            if (open == COMM_ERROR_INSERT_VALUE) {
                alertService.reportDeviceError(site.id, deviceId, site.name, "闸孔1", tm);
            } else if (open >= 0) {
                alertService.closeDeviceError(site.id, deviceId, site.name, "闸孔1");
                alertService.evaluateThreshold(site.id, deviceId, AlertService.TYPE_GATE,
                        site.name, "闸孔1", "", open, tm);
            }
        }
    }

    // ======================== 流量入库（服务端四级累计） ========================

    private void writeFlowRow(SiteInfo site, String deviceId, Timestamp tm, Timestamp now,
                              Double upZ, Double flow) {
        if (flow == null || flow < 0 || flow > MAX_FLOW) {
            return;
        }
        try {
            Integer cnt = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM " + WT_NFO_TABLE + " WHERE site = ? AND tm = ?",
                    Integer.class, site.id, tm);
            if (cnt != null && cnt > 0) {
                log.debug("一体化闸门流量行已存在, 跳过: site={}, tm={}", site.name, tm);
                return;
            }
        } catch (Exception e) {
            log.debug("一体化闸门wt_nfo去重检查失败, 放行: {}", e.getMessage());
        }

        double[] acc = computeWtAccumulations(site, tm, flow);
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("id", IdGenerator.generate());
        map.put("corp_code", corpCode);
        map.put("created_at", now);
        map.put("created_by", "SYSTEM");
        map.put("updated_at", now);
        map.put("updated_by", "SYSTEM");
        map.put("site", site.id);
        map.put("device", deviceId);
        map.put("stcd", site.stcd);
        if (upZ != null && upZ > 0) {
            map.put("z", upZ);
        }
        map.put("q", flow);
        map.put("tm", tm);
        map.put("timetf", acc[0]);
        map.put("tf", acc[1]);
        map.put("ytf", acc[2]);
        map.put("ttf", acc[3]);

        insertRow(WT_NFO_TABLE, wtColumns, map);
        log.info("一体化闸门流量入库成功: site={}, q={}m³/s, timetf={}, tf={}, ytf={}, ttf={}, tm={}",
                site.name, flow, acc[0], acc[1], acc[2], acc[3], tm);
    }

    /**
     * 计算站点四级累计流量(服务端梯形积分)：timetf时段 / tf日 / ytf年 / ttf总，单位 m³。
     * 与 MqttGateDataService 口径一致：查同站同 stcd 最近一行，间隔超 2h/乱序不积分；
     * 日/年累计同天/同年继承，跨天/跨年/首行从本段增量起算。
     */
    private double[] computeWtAccumulations(SiteInfo site, Timestamp tm, double q) {
        try {
            Timestamp dayStart = Timestamp.valueOf(tm.toLocalDateTime().toLocalDate().atStartOfDay());
            Timestamp yearStart = Timestamp.valueOf(tm.toLocalDateTime().toLocalDate().withDayOfYear(1).atStartOfDay());

            Timestamp lastTm = null;
            Double lastQ = null;
            Double lastTf = null;
            Double lastYtf = null;
            Double lastTtf = null;
            String sql = "SELECT tm, q, tf, ytf, ttf FROM " + WT_NFO_TABLE +
                    " WHERE site = ? AND stcd = ? AND tm < ? ORDER BY tm DESC LIMIT 1";
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql, site.id, site.stcd, tm);
            if (rows != null && !rows.isEmpty()) {
                Map<String, Object> row = rows.get(0);
                lastTm = toDbTimestamp(row.get("tm"));
                lastQ = toDbDouble(row.get("q"));
                lastTf = toDbDouble(row.get("tf"));
                lastYtf = toDbDouble(row.get("ytf"));
                lastTtf = toDbDouble(row.get("ttf"));
            }

            double delta = 0;
            if (lastTm != null && lastQ != null && lastQ >= 0) {
                long dtMs = tm.getTime() - lastTm.getTime();
                double dtSec = dtMs / 1000.0;
                if (dtMs < 0) {
                    log.warn("一体化闸门流量积分时间倒挂(乱序), 该段不积分: site={}, 间隔={}s", site.name, dtSec);
                } else if (dtSec > 7200) {
                    log.warn("一体化闸门流量积分间隔超2h(断报/停机), 该段不积分: site={}, 间隔={}s", site.name, dtSec);
                } else {
                    if (dtSec > 5400) {
                        log.warn("一体化闸门流量积分间隔超1.5h(疑似缺报), 积分为近似值: site={}, 间隔={}s",
                                site.name, dtSec);
                    }
                    delta = (lastQ + q) / 2.0 * dtSec;
                }
            }

            double timetf = delta;
            // tf 继承要求 lastYtf != null：历史旧行 tf 是设备累计值(不可信)且无 ytf，避免继承脏累计
            double tf = (lastTm != null && lastTm.getTime() >= dayStart.getTime()
                    && lastTf != null && lastYtf != null)
                    ? lastTf + delta : delta;
            double ytf = (lastTm != null && lastTm.getTime() >= yearStart.getTime() && lastYtf != null)
                    ? lastYtf + delta : delta;
            double ttf = (lastTtf != null && lastYtf != null) ? lastTtf + delta : delta;
            return new double[]{timetf, tf, ytf, ttf};
        } catch (Exception e) {
            log.warn("一体化闸门计算累计流量失败, 累计列按0入库: site={}, {}", site.name, e.getMessage());
            return new double[]{0, 0, 0, 0};
        }
    }

    // ======================== 数值解析/守卫 ========================

    private Double parseWaterLevel(String raw, String field, String address) {
        if (raw == null) {
            return null;
        }
        String s = raw.trim();
        if (s.isEmpty() || "/".equals(s) || "-".equals(s)) {
            return null;
        }
        if (isCommErrorText(s)) {
            return COMM_ERROR_INSERT_VALUE;
        }
        Double v = parseDoubleOrNull(s);
        if (v == null) {
            log.warn("一体化闸门 {} 非数值, 忽略(不入库): deviceId={}, value={}", field,
                    sanitizeSummary(address, SUMMARY_VALUE_MAX_LEN), sanitizeSummary(s, SUMMARY_VALUE_MAX_LEN));
            return null;
        }
        if (v == SENSOR_COMM_ERR) {
            return COMM_ERROR_INSERT_VALUE;
        }
        double scale = props.getWaterLevelScale() > 0 ? props.getWaterLevelScale() : 1.0;
        double scaled = scale == 1.0 ? v
                : BigDecimal.valueOf(v).multiply(BigDecimal.valueOf(scale)).doubleValue();
        if (scaled > 0 && scaled <= MAX_WATER_LEVEL) {
            return scaled;
        }
        if (scaled == 0) {
            // 0 为设备常态值（如新版协议 lowerWaterLevel=0 表示无水位/未测），静默忽略避免每条上报刷 WARN
            log.debug("一体化闸门 {} 为0, 忽略: address={}", field, sanitizeSummary(address, SUMMARY_VALUE_MAX_LEN));
            return null;
        }
        log.warn("一体化闸门 {} 越界/无效, 忽略: address={}, raw={}, scaled={}", field,
                sanitizeSummary(address, SUMMARY_VALUE_MAX_LEN), sanitizeSummary(s, SUMMARY_VALUE_MAX_LEN), scaled);
        return null;
    }

    private Double parseOpenDegree(String raw, String address) {
        if (raw == null) {
            return null;
        }
        String s = raw.trim();
        if (s.isEmpty() || "/".equals(s) || "-".equals(s)) {
            return null;
        }
        if (isCommErrorText(s)) {
            return COMM_ERROR_INSERT_VALUE;
        }
        Double v = parseDoubleOrNull(s);
        if (v == null) {
            log.warn("一体化闸门 gatePosition 非数值, 忽略(不入库): deviceId={}, value={}",
                    sanitizeSummary(address, SUMMARY_VALUE_MAX_LEN), sanitizeSummary(s, SUMMARY_VALUE_MAX_LEN));
            return null;
        }
        if (v == SENSOR_COMM_ERR) {
            return COMM_ERROR_INSERT_VALUE;
        }
        double scale = props.getOpenValueScale() > 0 ? props.getOpenValueScale() : 0.001;
        double scaled = BigDecimal.valueOf(v).multiply(BigDecimal.valueOf(scale)).doubleValue();
        if (scaled >= 0 && scaled <= MAX_OPEN_DEGREE) {
            return scaled;
        }
        log.warn("一体化闸门 gatePosition 越界/无效, 忽略(不入库): deviceId={}, raw={}, scaled(m)={}",
                sanitizeSummary(address, SUMMARY_VALUE_MAX_LEN), sanitizeSummary(s, SUMMARY_VALUE_MAX_LEN), scaled);
        return null;
    }

    private Double parseFlow(String raw, String address) {
        if (raw == null) {
            return null;
        }
        String s = raw.trim();
        if (s.isEmpty() || "/".equals(s) || "-".equals(s)) {
            return null;
        }
        if (isCommErrorText(s)) {
            return null;
        }
        Double v = parseDoubleOrNull(s);
        if (v == null) {
            log.warn("一体化闸门 instantaneousFlow 非数值, 忽略(不入库): deviceId={}, value={}",
                    sanitizeSummary(address, SUMMARY_VALUE_MAX_LEN), sanitizeSummary(s, SUMMARY_VALUE_MAX_LEN));
            return null;
        }
        if (v < 0 || v > MAX_FLOW) {
            log.warn("一体化闸门 instantaneousFlow 越界, 忽略(不入库): deviceId={}, value={}",
                    sanitizeSummary(address, SUMMARY_VALUE_MAX_LEN), v);
            return null;
        }
        return v;
    }

    /** 水位基准高程修正（stcd 命中 water-level-datum.datum.* 才加，同 MonitorDataService 口径） */
    private Double applyDatum(Double level, String stcd) {
        double datum = getWaterLevelDatum(stcd);
        if (datum <= 0) {
            return level;
        }
        double adjusted = addDecimal(level, datum);
        log.info("一体化闸门水位基准高程修正: stcd={}, 高程={}m, {} -> {}", stcd, datum, level, adjusted);
        return adjusted;
    }

    private double getWaterLevelDatum(String stcd) {
        if (stcd == null) {
            return 0;
        }
        Map<String, Double> datum = waterLevelDatumProperties.getDatum();
        if (datum == null || datum.isEmpty()) {
            return 0;
        }
        Double v = datum.get(stcd);
        if (v == null) {
            v = datum.get(stcd.toUpperCase());
        }
        return v != null ? v : 0;
    }

    private static double addDecimal(double a, double b) {
        return BigDecimal.valueOf(a).add(BigDecimal.valueOf(b)).doubleValue();
    }

    private static Double parseDoubleOrNull(String s) {
        try {
            double v = Double.parseDouble(s);
            // 拦截 NaN/Infinity（否则越界比较均为 false 会污染入库与累计链）
            return Double.isFinite(v) ? v : null;
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * 解析整数字段（remoteLocalMode/motionState）：非法值不入库该字段并打 WARN 日志便于排查；
     * 兼容 "1.0" 这类整数值浮点文本。
     */
    private static Integer parseIntOrNull(String s, String field, String deviceCode) {
        if (s == null || s.trim().isEmpty()) {
            return null;
        }
        String t = s.trim();
        try {
            return Integer.parseInt(t);
        } catch (NumberFormatException ignore) {
        }
        try {
            double d = Double.parseDouble(t);
            if (Double.isFinite(d) && d == Math.rint(d)
                    && d >= Integer.MIN_VALUE && d <= Integer.MAX_VALUE) {
                return (int) d;
            }
        } catch (Exception ignore) {
        }
        log.warn("新版物联网闸门推送 {} 非整数值, 忽略(不入库): deviceId={}, value={}", field,
                sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN), sanitizeSummary(t, SUMMARY_VALUE_MAX_LEN));
        return null;
    }

    /** 文本形式的通讯异常哨兵值判断（十六进制FFFFFFFF/十进制4294967295），归一化为-9991入库 */
    private static boolean isCommErrorText(String value) {
        if (value == null) return false;
        String t = value.trim();
        return "FFFFFFFF".equalsIgnoreCase(t)
                || "FFFFFFFFFFFFFFFF".equalsIgnoreCase(t)
                || "4294967295".equals(t);
    }

    /**
     * 时间解析（兼容 "yyyy-MM-dd HH:mm:ss[.ffffff]" 与 ISO "yyyy-MM-ddTHH:mm:ss.ffffff"）：
     * 早于 2000 年或超前服务器 2 小时的视为无效返回 null。
     */
    private Timestamp parseTime(String text, Timestamp now) {
        if (text == null) {
            return null;
        }
        String s = text.trim();
        if (s.isEmpty() || "/".equals(s) || "-".equals(s)) {
            return null;
        }
        s = s.replace('T', ' ');
        int plus = s.indexOf('+');
        if (plus > 0) {
            s = s.substring(0, plus).trim();
        }
        if (s.endsWith("Z")) {
            s = s.substring(0, s.length() - 1).trim();
        }
        if (s.length() == 16 && s.charAt(10) == ' ') {
            s = s + ":00"; // 兼容 yyyy-MM-dd HH:mm（无秒，如 observe_time）
        }
        try {
            Timestamp ts = Timestamp.valueOf(s);
            if (ts.getTime() < MIN_TM_EPOCH_MS || ts.getTime() > now.getTime() + MAX_TM_AHEAD_MS) {
                log.warn("一体化闸门时间异常(早于2000年/超前2h), 忽略: {}", sanitizeSummary(text, SUMMARY_VALUE_MAX_LEN));
                return null;
            }
            return ts;
        } catch (Exception e) {
            log.warn("一体化闸门时间解析失败, 忽略: {}", sanitizeSummary(text, SUMMARY_VALUE_MAX_LEN));
            return null;
        }
    }

    /**
     * 新版推送时间解析：优先记录 timestamp（毫秒，兼容秒级），无效时回退 properties 的
     * observe_time/reporting_time，仍无效回退服务器当前时间；无效值打 WARN 日志便于排查。
     */
    private Timestamp parseIotTimestamp(JsonNode item, JsonNode props, Timestamp now, String deviceCode) {
        if (item != null) {
            JsonNode tsNode = item.get("timestamp");
            if (tsNode != null && !tsNode.isNull()) {
                long raw = -1L;
                String rawText = tsNode.asText("");
                String parseErr = null;
                try {
                    if (tsNode.isNumber()) {
                        raw = tsNode.asLong();
                    } else {
                        String s = rawText.trim();
                        if (!s.isEmpty()) {
                            raw = Long.parseLong(s);
                        }
                    }
                } catch (Exception e) {
                    parseErr = e.getClass().getSimpleName();
                }
                if (raw > 0) {
                    long ms = raw < 100000000000L ? raw * 1000L : raw;
                    if (ms >= MIN_TM_EPOCH_MS && ms <= now.getTime() + MAX_TM_AHEAD_MS) {
                        return new Timestamp(ms);
                    }
                    log.warn("新版物联网闸门推送 timestamp 异常(早于2000年/超前2h), 回退: deviceId={}, raw={}",
                            sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN), raw);
                } else if (parseErr != null) {
                    log.warn("新版物联网闸门推送 timestamp 解析失败, 回退: deviceId={}, value={}, err={}",
                            sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN),
                            sanitizeSummary(rawText, SUMMARY_VALUE_MAX_LEN), parseErr);
                } else {
                    log.warn("新版物联网闸门推送 timestamp 无效, 回退: deviceId={}, value={}",
                            sanitizeSummary(deviceCode, SUMMARY_VALUE_MAX_LEN),
                            sanitizeSummary(rawText, SUMMARY_VALUE_MAX_LEN));
                }
            }
        }
        if (props != null) {
            Timestamp t = parseTime(propText(props, "observe_time", "observeTime",
                    "reporting_time", "reportingTime"), now);
            if (t != null) {
                return t;
            }
        }
        return now;
    }

    /** 按多个候选字段名取第一个非空文本值（兼容 camelCase / snake_case） */
    private static String propText(JsonNode node, String... keys) {
        if (node == null) {
            return "";
        }
        for (String key : keys) {
            JsonNode v = node.get(key);
            if (v != null && !v.isNull()) {
                String s = v.asText("").trim();
                if (!s.isEmpty()) {
                    return s;
                }
            }
        }
        return "";
    }

    // ======================== 站点/设备/在线状态 ========================

    /**
     * address → 站点：优先 gate-push.site-map 映射，未配置时兜底把 address 当站点 stcd/站点名查询。
     * 命中结果缓存；未命中短 TTL 缓存（站点档案补齐后自动生效）；查询异常不缓存下次重试。
     * 站点 iofhpi(stcd) 为空视为无效站点，不以地址兜底写 stcd（避免污染按 stcd 匹配的下游逻辑）。
     */
    private SiteInfo resolveSite(String address) {
        if (address == null || address.trim().isEmpty()) {
            return null;
        }
        final String key = address.trim();
        SiteInfo cached = siteCache.get(key);
        if (cached != null) {
            return cached;
        }
        long nowMs = System.currentTimeMillis();
        Long missUntil = siteMissCache.get(key);
        if (missUntil != null) {
            if (nowMs < missUntil) {
                return null;
            }
            siteMissCache.remove(key, missUntil); // 过期条目读取即清理，避免 map 无界增长
        }

        String lookup = null;
        Map<String, String> map = props.getSiteMap();
        if (map != null) {
            lookup = map.get(key);
            if (lookup == null) {
                for (Map.Entry<String, String> e : map.entrySet()) {
                    if (e.getKey() != null && e.getKey().trim().equalsIgnoreCase(key)) {
                        lookup = e.getValue();
                        break;
                    }
                }
            }
        }
        if (lookup == null || lookup.trim().isEmpty()) {
            lookup = key;
        }
        lookup = lookup.trim();
        try {
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                    "SELECT id, zzkaec, iofhpi FROM " + SITE_TABLE + " WHERE iofhpi = ? LIMIT 1", lookup);
            if (rows == null || rows.isEmpty()) {
                rows = jdbcTemplate.queryForList(
                        "SELECT id, zzkaec, iofhpi FROM " + SITE_TABLE + " WHERE zzkaec = ? LIMIT 1", lookup);
            }
            SiteInfo site = null;
            if (rows != null && !rows.isEmpty()) {
                Map<String, Object> r = rows.get(0);
                String id = r.get("id") != null ? String.valueOf(r.get("id")).trim() : "";
                String name = r.get("zzkaec") != null ? String.valueOf(r.get("zzkaec")).trim() : "";
                String stcd = r.get("iofhpi") != null ? String.valueOf(r.get("iofhpi")).trim() : "";
                if (id.isEmpty()) {
                    log.warn("一体化闸门站点主键为空, 忽略: lookup={}",
                            sanitizeSummary(lookup, SUMMARY_VALUE_MAX_LEN));
                } else if (stcd.isEmpty()) {
                    log.warn("一体化闸门站点iofhpi(stcd)为空, 视为无效站点: lookup={}, siteId={}, siteName={}",
                            sanitizeSummary(lookup, SUMMARY_VALUE_MAX_LEN),
                            sanitizeSummary(id, SUMMARY_VALUE_MAX_LEN),
                            sanitizeSummary(name, SUMMARY_VALUE_MAX_LEN));
                } else {
                    site = new SiteInfo(id, name.isEmpty() ? id : name, stcd);
                }
            }
            if (site != null) {
                siteCache.put(key, site);
                siteMissCache.remove(key);
                return site;
            }
            if (siteMissCache.size() >= SITE_MISS_CACHE_MAX) {
                for (Map.Entry<String, Long> e : siteMissCache.entrySet()) {
                    Long until = e.getValue();
                    if (until != null && until <= nowMs) {
                        siteMissCache.remove(e.getKey(), until);
                    }
                }
            }
            if (siteMissCache.size() < SITE_MISS_CACHE_MAX) {
                siteMissCache.put(key, nowMs + SITE_MISS_TTL_MS);
            }
            return null;
        } catch (Exception e) {
            log.warn("一体化闸门站点查询失败, lookup={}: {}",
                    sanitizeSummary(lookup, SUMMARY_VALUE_MAX_LEN), sanitizeSummary(e.getMessage(), 200));
            throw new StorageException("站点查询失败", e);
        }
    }

    /** 按设备名查设备 id，不存在则自动创建（一体化闸门只有闸门数据，1# 设备 type 固定 #4#） */
    private String lookupOrCreateGateDevice(SiteInfo site) {
        final String deviceName = site.name + "1#";
        return deviceCache.computeIfAbsent(deviceName, name -> {
            try {
                List<String> results = jdbcTemplate.queryForList(
                        "SELECT id FROM " + DEVICE_TABLE + " WHERE name = ?", String.class, name);
                if (results != null && !results.isEmpty()) {
                    return results.get(0);
                }
            } catch (Exception e) {
                // 查询异常时不继续 INSERT，避免 DB 抖动下重复创建同名设备；上抛存储异常供设备重试
                log.warn("一体化闸门查找设备失败(本次不创建设备, 待设备重试), name={}: {}", name, e.getMessage());
                throw new StorageException("查找闸门设备失败", e);
            }
            try {
                String deviceId = IdGenerator.generate();
                Timestamp now = new Timestamp(System.currentTimeMillis());
                String sql = "INSERT INTO " + DEVICE_TABLE +
                        " (id, corp_code, created_at, created_by, updated_at, updated_by, name, site, type) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
                jdbcTemplate.update(sql, deviceId, corpCode, now, "SYSTEM", now, "SYSTEM", name, site.id, "#4#");
                log.info("一体化闸门已自动创建设备: name={}, id={}", name, deviceId);
                return deviceId;
            } catch (Exception e) {
                log.error("一体化闸门创建设备失败, name={}: {}", name, e.getMessage());
                throw new StorageException("创建闸门设备失败", e);
            }
        });
    }

    /**
     * 收到推送即标记站点在线（条件式：非在线状态或跨天首条才写，避免每条推送都 update；
     * 跨天刷新 updated_at 防离线巡检误判）。
     */
    private void markSiteOnline(SiteInfo site) {
        if (site == null) return;
        try {
            Timestamp now = new Timestamp(System.currentTimeMillis());
            String sql = "UPDATE " + SITE_TABLE +
                    " SET zebpsu = '#1#', updated_at = ?, updated_by = 'SYSTEM' " +
                    "WHERE id = ? AND (zebpsu IS DISTINCT FROM '#1#' OR updated_at < date_trunc('day', now()))";
            int rows = jdbcTemplate.update(sql, now, site.id);
            if (rows > 0) {
                log.debug("一体化闸门站点标记在线: site={}", site.id);
                alertService.closeOfflineAlerts(site.id);
            }
        } catch (Exception e) {
            log.debug("一体化闸门标记站点在线失败, site={}: {}", site.id, e.getMessage());
        }
    }

    /** 收到推送即标记设备在线（条件式更新，与 MonitorDataService/MqttGateDataService 同款） */
    private void markDeviceOnline(String deviceId) {
        if (deviceId == null) return;
        try {
            Timestamp now = new Timestamp(System.currentTimeMillis());
            String sql = "UPDATE " + DEVICE_TABLE +
                    " SET status = '#1#', updated_at = ?, updated_by = 'SYSTEM' " +
                    "WHERE id = ? AND (status IS DISTINCT FROM '#1#' OR updated_at < date_trunc('day', now()))";
            int rows = jdbcTemplate.update(sql, now, deviceId);
            if (rows > 0) {
                log.debug("一体化闸门设备标记在线: device={}", deviceId);
            }
        } catch (Exception e) {
            log.debug("一体化闸门标记设备在线失败, device={}: {}", deviceId, e.getMessage());
        }
    }

    // ======================== 报文留痕 ========================

    private void insertMsgLog(SiteInfo site, String deviceId, String protocol, String command,
                              String type, Timestamp sendTm, Timestamp now, String payload) {
        if (msgColumns.isEmpty() || !msgColumns.contains("msg_text")) {
            log.debug("一体化闸门 msg_info 列元数据缺失(未加载或无msg_text列), 跳过报文留痕");
            return;
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", IdGenerator.generate());
        m.put("corp_code", corpCode);
        m.put("created_at", now);
        m.put("created_by", "SYSTEM");
        m.put("updated_at", now);
        m.put("updated_by", "SYSTEM");
        if (site != null) {
            m.put("site", site.id);
            m.put("stcd", site.stcd);
        }
        if (deviceId != null) {
            m.put("device", deviceId);
        }
        m.put("tm", now);
        m.put("sendtm", sendTm != null ? sendTm : now);
        m.put("msg", buildMsgTag(protocol, command, type));
        m.put("msg_text", payload);
        try {
            insertRow(MSG_TABLE, msgColumns, m);
        } catch (Exception e) {
            log.warn("一体化闸门报文留痕失败: command={}, type={}: {}",
                    sanitizeSummary(command, SUMMARY_VALUE_MAX_LEN),
                    sanitizeSummary(type, SUMMARY_VALUE_MAX_LEN), e.getMessage());
        }
    }

    private static String buildMsgTag(String protocol, String command, String type) {
        String p = protocol == null || protocol.trim().isEmpty() ? "gate_push" : protocol.trim();
        String c = command == null || command.trim().isEmpty() ? type : command;
        if (c == null || c.trim().isEmpty()) {
            c = "unknown";
        }
        return p + "_" + c.trim();
    }

    /** 通用动态列插入（按表有效列名过滤） */
    private void insertRow(String table, Set<String> validColumns, Map<String, Object> fields) {
        StringBuilder cols = new StringBuilder();
        StringBuilder phs = new StringBuilder();
        List<Object> vals = new ArrayList<>();
        for (Map.Entry<String, Object> e : fields.entrySet()) {
            if (e.getValue() == null) {
                continue;
            }
            if (!validColumns.isEmpty() && !validColumns.contains(e.getKey().toLowerCase())) {
                continue;
            }
            if (cols.length() > 0) {
                cols.append(", ");
                phs.append(", ");
            }
            cols.append(e.getKey());
            phs.append("?");
            vals.add(e.getValue());
        }
        String sql = String.format("INSERT INTO %s (%s) VALUES (%s)", table, cols, phs);
        jdbcTemplate.update(sql, vals.toArray());
    }

    // ======================== 杂项 ========================

    private static String text(JsonNode node, String field) {
        if (node == null) {
            return "";
        }
        JsonNode v = node.get(field);
        if (v == null || v.isNull()) {
            return "";
        }
        return v.asText("").trim();
    }

    /** 单行摘要（real_data/properties 字段 k=v，脱敏并截断），用于联调日志核对 */
    private static String summarize(JsonNode real) {
        if (real == null || real.isNull()) {
            return "null";
        }
        if (!real.isObject()) {
            return sanitizeSummary(real.asText(""), SUMMARY_MAX_LEN);
        }
        StringBuilder sb = new StringBuilder();
        Iterator<Map.Entry<String, JsonNode>> it = real.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            if (sb.length() > 0) {
                sb.append(", ");
            }
            sb.append(sanitizeSummary(e.getKey(), SUMMARY_KEY_MAX_LEN))
                    .append('=')
                    .append(sanitizeSummary(e.getValue().asText(), SUMMARY_VALUE_MAX_LEN));
            if (sb.length() >= SUMMARY_MAX_LEN) {
                break;
            }
        }
        String out = sb.toString();
        return out.length() > SUMMARY_MAX_LEN ? out.substring(0, SUMMARY_MAX_LEN) + "..." : out;
    }

    private static final int SUMMARY_MAX_LEN = 600;
    private static final int SUMMARY_KEY_MAX_LEN = 64;
    private static final int SUMMARY_VALUE_MAX_LEN = 120;

    /** 日志摘要脱敏：控制字符替换为空格，单段超长截断，防日志注入与超长刷屏 */
    private static String sanitizeSummary(String s, int maxLen) {
        if (s == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(Math.min(s.length(), maxLen + 3));
        for (int i = 0; i < s.length() && i < maxLen; i++) {
            char c = s.charAt(i);
            if (c <= 0x1F || c == 0x7F) {
                c = ' ';
            }
            sb.append(c);
        }
        if (s.length() > maxLen) {
            sb.append("...");
        }
        return sb.toString();
    }

    private static Timestamp toDbTimestamp(Object value) {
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

    private static Double toDbDouble(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number) {
            return ((Number) value).doubleValue();
        }
        return parseDoubleOrNull(String.valueOf(value));
    }

    /** 存储级异常（DB 查询/写入失败）：触发设备方重试，避免静默丢数 */
    private static class StorageException extends RuntimeException {
        StorageException(String message) {
            super(message);
        }

        StorageException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** 站点信息（id + 站点名 zzkaec + 站点编码 iofhpi/stcd） */
    private static class SiteInfo {
        final String id;
        final String name;
        final String stcd;

        SiteInfo(String id, String name, String stcd) {
            this.id = id;
            this.name = name;
            this.stcd = stcd;
        }
    }
}
