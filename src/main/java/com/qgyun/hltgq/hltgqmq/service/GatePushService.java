package com.qgyun.hltgq.hltgqmq.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qgyun.hltgq.hltgqmq.config.GatePushProperties;
import com.qgyun.hltgq.hltgqmq.config.WaterLevelDatumProperties;
import com.qgyun.hltgq.hltgqmq.util.GatePushCrypto;
import com.qgyun.hltgq.hltgqmq.util.IdGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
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
 * 一体化闸门 HTTP 推送处理服务（慧图物联网平台 全渠道 all_canal 协议）。
 *
 * 解密后的统一信封：{appkey, address, command, url, protocol, real_data, type}
 * - 心跳 command=00 / type=heartbeat：站点+设备标记在线
 * - 实时数据 command=data / type=report / protocol=gate：
 *   upper_water_level → gate.up_z、lower_water_level → gate.down_z、
 *   open_value(mm) → gate.open_degree(m)、motion_state → open_run/close_run、
 *   control_mode → local/remote、instantaneous_flow → wt_nfo.q（四级累计仍服务端梯形积分，
 *   设备 total_water 不采信，与现有流量口径一致）；单孔写 gate_no=1、{站名}1#、#4#
 * - 工况 command=31、报警/故障 command=20/21：设备方未给枚举/无对应库表，先 msg_info 留痕 + 日志，
 *   联调实测后按枚举接入告警
 *
 * 地址映射配置化：gate-push.site-map.<address>=<站点stcd或站点名>；未映射时留痕+WARN 日志不写业务表。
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

    private final ObjectMapper objectMapper = new ObjectMapper();

    /** 各表有效列名缓存（动态列适配，同现有服务口径） */
    private Set<String> gateColumns = Collections.emptySet();
    private Set<String> wtColumns = Collections.emptySet();
    private Set<String> msgColumns = Collections.emptySet();

    /** address → 站点信息缓存（仅缓存命中结果） */
    private final ConcurrentMap<String, SiteInfo> siteCache = new ConcurrentHashMap<>();
    /** address → 未命中缓存的过期时间（短 TTL，站点档案补齐后自动生效，无需重启） */
    private final ConcurrentMap<String, Long> siteMissCache = new ConcurrentHashMap<>();
    private static final long SITE_MISS_TTL_MS = 60_000L;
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

        // 启动期校验/打印关键配置，避免漏配 appkey 或单位系数错误上线后才暴露
        String appkey = props.getAppkey() == null ? "" : props.getAppkey().trim();
        int siteMapSize = props.getSiteMap() != null ? props.getSiteMap().size() : 0;
        if (appkey.isEmpty()) {
            log.error("一体化闸门推送: gate-push.appkey 未配置, 加密推送将全部无法解密(接口不可用)");
        } else {
            int keyLen = appkey.getBytes(StandardCharsets.UTF_8).length;
            if (keyLen != 16 && keyLen != 24 && keyLen != 32) {
                log.error("一体化闸门推送: gate-push.appkey 长度异常({}字节, 需16/24/32), 解密将失败", keyLen);
            } else {
                log.info("一体化闸门推送: appkey已配置({}字节), 水位换算系数={}, 闸位换算系数={}, 地址映射={}条, 明文开关={}",
                        keyLen, props.getWaterLevelScale(), props.getOpenValueScale(), siteMapSize,
                        props.isAllowPlaintext());
            }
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

    /**
     * 处理一条解密后的推送报文（JSON 或 Python 单引号 dict 字符串）。
     * 解析/业务异常向上抛出由 controller 返回失败码供设备方重试。
     */
    public void process(String payload) {
        JsonNode env;
        try {
            env = GatePushCrypto.parseLooseJson(payload, objectMapper);
        } catch (Exception e) {
            // 不拼接 Jackson 原始 message（含源文本片段），避免畸形报文中 appkey 明文进日志
            log.warn("一体化闸门推送报文解析失败: payloadLen={}, err={}",
                    payload != null ? payload.length() : 0, e.getClass().getSimpleName());
            throw new IllegalArgumentException("推送报文不是合法JSON", e);
        }
        if (env == null || !env.isObject()) {
            throw new IllegalArgumentException("推送报文为空或非JSON对象");
        }

        String protocol = text(env, "protocol");
        String command = text(env, "command");
        String type = text(env, "type");
        String address = text(env, "address");
        String realDataText = text(env, "real_data");

        // 信封 appkey 与配置 key 一致性校验（解密成功后核对来源项目，不一致拒绝并告警）
        String envelopeAppkey = text(env, "appkey");
        String expectedAppkey = props.getAppkey() == null ? "" : props.getAppkey().trim();
        if (!expectedAppkey.isEmpty() && !envelopeAppkey.isEmpty()
                && !expectedAppkey.equals(envelopeAppkey)) {
            throw new IllegalArgumentException("信封appkey与配置不一致: envelope=" + maskKey(envelopeAppkey));
        }

        JsonNode real = null;
        if (!realDataText.isEmpty()) {
            try {
                real = GatePushCrypto.parseLooseJson(realDataText, objectMapper);
            } catch (Exception e) {
                // 不拼接 Jackson 原始 message（real_data 可能含 pw/tp 等敏感字段）
                log.warn("一体化闸门推送 real_data 解析失败(仅留痕): address={}, command={}, err={}",
                        address, command, e.getClass().getSimpleName());
            }
        }
        if (address.isEmpty() && real != null) {
            address = text(real, "equip_address");
        }

        SiteInfo site = resolveSite(address);
        Timestamp now = new Timestamp(System.currentTimeMillis());
        Timestamp createTm = real != null ? parseTime(text(real, "create_time"), now) : null;
        Timestamp receiveTm = real != null ? parseTime(text(real, "receive_time"), now) : null;
        String deviceId = site != null ? lookupOrCreateGateDevice(site) : null;

        // 原始报文留痕（旁路失败不影响主流程）
        insertMsgLog(site, deviceId, protocol, command, type, createTm, now, payload);

        // 单行汇总日志（联调核对用：address/命令/映射站点/real_data 全字段）
        log.info("一体化闸门推送: address={}, protocol={}, command={}, type={}, site={}, real={}",
                address, protocol, command, type,
                site != null ? site.name + "(" + site.stcd + ")" : "未映射",
                summarize(real));

        // 收到任意已识别推送即标记站点/设备在线（对齐 MQTT“收到报文即在线”语义，含报警/工况/首条）
        if (site != null) {
            markSiteOnline(site);
            markDeviceOnline(deviceId);
        }

        // 心跳/注册：在线标记已在上方统一完成
        if ("heartbeat".equalsIgnoreCase(type) || "00".equals(command)) {
            if (site == null) {
                log.warn("一体化闸门心跳地址未映射站点: address={} (配置 gate-push.site-map.{}=<站点stcd> 后生效)",
                        address, address);
            }
            return;
        }
        // 报警/故障：设备方文档未给枚举，先留痕+日志，待联调实测枚举后接入告警
        if ("alarm".equalsIgnoreCase(type) || "20".equals(command) || "21".equals(command)) {
            log.warn("一体化闸门报警/故障推送(暂仅留痕): address={}, command={}, real={}",
                    address, command, summarize(real));
            return;
        }
        // 工况数据（电压/电流/太阳能/蓄电池/信号/流量卡）：现有库表无对应结构，先留痕+日志
        if ("31".equals(command)) {
            log.info("一体化闸门工况推送(暂仅留痕): address={}, real={}", address, summarize(real));
            return;
        }
        // 实时数据：文档约定 protocol=gate，其他协议不写闸门业务表（仅留痕+告警）
        if ("data".equalsIgnoreCase(command)) {
            if (!"gate".equalsIgnoreCase(protocol)) {
                log.warn("一体化闸门推送 command=data 但 protocol={}(期望gate), 不写业务表仅留痕: address={}",
                        protocol, address);
                return;
            }
            processRealtime(site, address, deviceId, real, createTm, receiveTm, now);
            return;
        }
        log.info("一体化闸门推送未知命令类型, 仅留痕: address={}, command={}, type={}, protocol={}",
                address, command, type, protocol);
    }

    // ======================== 实时数据处理 ========================

    private void processRealtime(SiteInfo site, String address, String deviceId,
                                 JsonNode real, Timestamp createTm, Timestamp receiveTm, Timestamp now) {
        if (real == null || !real.isObject()) {
            log.warn("一体化闸门实时数据 real_data 为空/非法, 跳过: address={}", address);
            return;
        }
        if (site == null) {
            log.warn("一体化闸门实时数据地址未映射站点, 跳过业务入库(配置 gate-push.site-map.{}=<站点stcd> 后生效): address={}",
                    address, address);
            return;
        }
        if (deviceId == null) {
            log.error("一体化闸门实时数据闸孔设备缺失, 跳过: site={}", site.name);
            return;
        }

        // 时间：设备采集时间(create_time)优先，无效回退平台接收时间(receive_time)，再回退服务器时间
        Timestamp tm = createTm != null ? createTm : (receiveTm != null ? receiveTm : now);

        Double upZ = parseWaterLevel(text(real, "upper_water_level"), "upper_water_level", address);
        Double downZ = parseWaterLevel(text(real, "lower_water_level"), "lower_water_level", address);
        if (upZ != null && upZ > 0) {
            upZ = applyDatum(upZ, site.stcd);
        }
        if (downZ != null && downZ > 0) {
            downZ = applyDatum(downZ, site.stcd);
        }
        Double open = parseOpenDegree(text(real, "open_value"), address);
        Double flow = parseFlow(text(real, "instantaneous_flow"), address);
        Integer motion = parseIntOrNull(text(real, "motion_state"));
        Integer control = parseIntOrNull(text(real, "control_mode"));

        // 开关状态 DI：control_mode 0远程/1本地；motion_state 01上升/02下降/03停止
        Integer local = null, remote = null, openRun = null, closeRun = null;
        if (control != null) {
            if (control == 0) {
                remote = 1;
                local = 0;
            } else if (control == 1) {
                local = 1;
                remote = 0;
            }
        }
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

        boolean hasGateValue = upZ != null || downZ != null || open != null;
        if (!hasGateValue && flow == null) {
            log.warn("一体化闸门实时数据无有效水位/开度/流量值, 跳过入库: site={}, real={}",
                    site.name, summarize(real));
            return;
        }

        // 告警 + 入库 + 流量累计：按站点加锁串行化（HTTP 多线程并发/重试防重复行与累计错乱）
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

    /** 密钥脱敏（仅日志用） */
    private static String maskKey(String key) {
        if (key == null || key.length() <= 8) {
            return "****";
        }
        return key.substring(0, 4) + "****" + key.substring(key.length() - 4);
    }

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
            log.debug("一体化闸门 {} 非数值, 忽略: address={}, value={}", field, address, s);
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
        log.warn("一体化闸门 {} 越界/无效, 忽略: address={}, raw={}, scaled={}", field, address, s, scaled);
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
            log.debug("一体化闸门 open_value 非数值, 忽略: address={}, value={}", address, s);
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
        log.warn("一体化闸门 open_value 越界/无效, 忽略: address={}, raw={}, scaled(m)={}", address, s, scaled);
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
            log.debug("一体化闸门 instantaneous_flow 非数值, 忽略: address={}, value={}", address, s);
            return null;
        }
        if (v < 0 || v > MAX_FLOW) {
            log.warn("一体化闸门 instantaneous_flow 越界, 忽略: address={}, value={}", address, v);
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

    private static Integer parseIntOrNull(String s) {
        if (s == null || s.trim().isEmpty()) {
            return null;
        }
        try {
            return Integer.parseInt(s.trim());
        } catch (NumberFormatException e) {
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
        try {
            Timestamp ts = Timestamp.valueOf(s);
            if (ts.getTime() < MIN_TM_EPOCH_MS || ts.getTime() > now.getTime() + MAX_TM_AHEAD_MS) {
                log.debug("一体化闸门时间异常(早于2000年/超前2h), 忽略: {}", text);
                return null;
            }
            return ts;
        } catch (Exception e) {
            log.debug("一体化闸门时间解析失败: {}", text);
            return null;
        }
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
        Long missUntil = siteMissCache.get(key);
        if (missUntil != null && System.currentTimeMillis() < missUntil) {
            return null;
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
                    log.warn("一体化闸门站点主键为空, 忽略: lookup={}", lookup);
                } else if (stcd.isEmpty()) {
                    log.warn("一体化闸门站点iofhpi(stcd)为空, 视为无效站点: lookup={}, siteId={}, siteName={}",
                            lookup, id, name);
                } else {
                    site = new SiteInfo(id, name.isEmpty() ? id : name, stcd);
                }
            }
            if (site != null) {
                siteCache.put(key, site);
                siteMissCache.remove(key);
                return site;
            }
            siteMissCache.put(key, System.currentTimeMillis() + SITE_MISS_TTL_MS);
            return null;
        } catch (Exception e) {
            log.warn("一体化闸门站点查询失败, lookup={}: {}", lookup, e.getMessage());
            return null;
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
                // 查询异常时不继续 INSERT，避免 DB 抖动下重复创建同名设备；下次推送重试查找
                log.warn("一体化闸门查找设备失败(本次不创建设备, 待下次重试), name={}: {}", name, e.getMessage());
                return null;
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
                return null;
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
            log.warn("一体化闸门报文留痕失败: command={}, type={}: {}", command, type, e.getMessage());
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

    /** 单行摘要（real_data 全部字段 k=v，超长截断），用于联调日志核对 */
    private static String summarize(JsonNode real) {
        if (real == null || real.isNull()) {
            return "null";
        }
        if (!real.isObject()) {
            return real.asText("");
        }
        StringBuilder sb = new StringBuilder();
        Iterator<Map.Entry<String, JsonNode>> it = real.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            if (sb.length() > 0) {
                sb.append(", ");
            }
            sb.append(e.getKey()).append('=').append(e.getValue().asText());
            if (sb.length() > 600) {
                sb.append("...");
                break;
            }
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
