package com.qgyun.hltgq.hltgqmq.service;

import com.qgyun.hltgq.hltgqmq.util.IdGenerator;
import com.qgyun.hltgq.hltgqmq.config.WaterLevelDatumProperties;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.scheduling.annotation.Scheduled;

/**
 * MonitorData 消息处理服务
 * 解析MQ报文并入库到对应的人大金仓数据表
 */
@Service
public class MonitorDataService {

    private static final Logger log = LoggerFactory.getLogger(MonitorDataService.class);

    @Autowired
    private JdbcTemplate jdbcTemplate;

    /** 告警入库服务（设备异常/站点失联/阈值越界） */
    @Autowired
    private AlertService alertService;

    /** 召测服务（召测应答识别，仅用于日志闭环验证） */
    @Autowired
    private RecallService recallService;

    /** 水位基准高程配置（stcd → 高程m，来自 application.properties，可热改配置重启生效） */
    @Autowired
    private WaterLevelDatumProperties waterLevelDatumProperties;

    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * 人大金仓 schema（带双引号，因为含连字符）
     */
    private static final String SCHEMA = "\"qixiao-apaas\".";

    /**
     * 系统常量
     */
    @Value("${app.corp-code:hltgq}")
    private String corpCode;

    /** 设备按传感器拆分开关（app.device-split-enabled，默认 false=旧逻辑按 stcd 单设备；
     *  true=按报文 tag 写对应传感器设备。2026-10-26 设备拆分改造（设备拆分与闸门水位阈值改造.md），
     *  回滚置回 false 即可，已写入的新设备数据不回退） */
    @Value("${app.device-split-enabled:false}")
    private boolean deviceSplitEnabled;

    /**
     * tag -> 数据库全限定表名 映射
     */
    private static final Map<String, String> TAG_TABLE_MAP = new LinkedHashMap<>();
    static {
        TAG_TABLE_MAP.put("msgInfo",    SCHEMA + "t_auto_hltgq_water_msg_info");
        TAG_TABLE_MAP.put("volInfo",    SCHEMA + "t_auto_hltgq_water_vol_info");
        TAG_TABLE_MAP.put("wtInfo",     SCHEMA + "t_auto_hltgq_water_wt_nfo");
        TAG_TABLE_MAP.put("riverInfo",  SCHEMA + "t_auto_hltgq_water_river_info");
        TAG_TABLE_MAP.put("nmIspInfo",  SCHEMA + "t_auto_hltgq_water_nmisp_info");
        TAG_TABLE_MAP.put("pcpInfo",    SCHEMA + "t_auto_hltgq_water_pcp_info");
        TAG_TABLE_MAP.put("rainInfo",   SCHEMA + "t_auto_hltgq_water_rain_info");
        TAG_TABLE_MAP.put("gatesInfo",  SCHEMA + "t_auto_hltgq_water_gate");
        TAG_TABLE_MAP.put("gateInfo",   SCHEMA + "t_auto_hltgq_water_gate");
        TAG_TABLE_MAP.put("soilData",   SCHEMA + "t_auto_hltgq_water_soil_data");
    }

    /**
     * 需要加载列名元数据的业务表（不含 schema 前缀，去重）：
     * 仅 TAG_TABLE_MAP 用到的表。避免把平台 200+ 张 _bak_v 备份表一并加载，
     * 浪费内存与启动时间（启动时 information_schema 全表扫描 248 张）。
     */
    private static final Set<String> REQUIRED_TABLES = new LinkedHashSet<>();
    static {
        for (String full : TAG_TABLE_MAP.values()) {
            REQUIRED_TABLES.add(full.substring(full.lastIndexOf('.') + 1));
        }
    }

    /** soilData 墒情报文字段名 → soil_data 表列名 映射（M10→mten等） */
    private static final Map<String, String> SOIL_FIELD_MAP = new LinkedHashMap<>();
    static {
        SOIL_FIELD_MAP.put("m10",   "mten");
        SOIL_FIELD_MAP.put("m20",   "mtwenty");
        SOIL_FIELD_MAP.put("m30",   "mthirty");
        SOIL_FIELD_MAP.put("m40",   "mforty");
        SOIL_FIELD_MAP.put("m50",   "mfifty");
        SOIL_FIELD_MAP.put("m60",   "msixty");
        SOIL_FIELD_MAP.put("m80",   "meighty");
        SOIL_FIELD_MAP.put("m100",  "mhundred");
    }

    /** 墒情阈值判定层清单（列名 → 告警指标名）：2026-09-26 阈值细化设计按平台开放的 10/20/30cm 三层，
     *  40~100cm 页面不展示暂不开放；指标名含层深，保证各层告警文案与去重互不干扰 */
    private static final String[][] SOIL_THRESHOLD_LAYERS = {
            {"mten",    "墒情10cm"},
            {"mtwenty", "墒情20cm"},
            {"mthirty", "墒情30cm"},
    };

    /** 水质阈值判定指标清单（列名 → 告警指标名）：2026-09-26 阈值细化设计 #8# 七项，
     *  nmIspInfo 六项取自 nmisp_info 表同名列，水温(wt)取自 pcp_info；codcr 不在开放字典内不比对 */
    private static final String[][] WQ_NMISP_THRESHOLD_METRICS = {
            {"nh3n",  "氨氮"},
            {"codmn", "高锰酸盐指数"},
            {"bod5",  "BOD5"},
            {"tp",    "总磷"},
            {"tn",    "总氮"},
            {"dox",   "溶解氧"},
    };
    private static final String[][] WQ_PCP_THRESHOLD_METRICS = {
            {"wt", "水温"},
    };

    /** 动态入库的系统字段（不含业务字段），用于水质类报文列名匹配自检日志 */
    private static final Set<String> SYSTEM_FIELDS = new HashSet<>(Arrays.asList(
            "id", "corp_code", "created_at", "created_by", "updated_at", "updated_by",
            "site", "device", "stcd", "tm"));

    /** gate 表全限定名（riverInfo 闸站水位路由目标） */
    private static final String GATE_TABLE = SCHEMA + "t_auto_hltgq_water_gate";

    /** ===== 数值守卫边界（物理合理性，审计定版） ===== */
    /** 水位上限(m)，河道/闸站水位基准差异大，取宽松值 */
    private static final double MAX_WATER_LEVEL = 1000;
    /** 闸门开度上限(m)，弧形/平面闸门物理开度远小于此值 */
    private static final double MAX_OPEN_DEGREE = 50;
    /** RTU电压上限(V)，直流供电一般 ≤48V */
    private static final double MAX_VOLTAGE = 100;
    /** 瞬时流量上限(m³/s)，中大型闸站单孔过流远小于此值 */
    private static final double MAX_FLOW = 100;
    /** 日降雨量上限(mm)，极端台风日也不超过此值 */
    private static final double MAX_DAILY_RAINFALL = 5000;
    /** 核心指标时效宽限(ms)：超实测周期后再多宽限 5 分钟摇摆才置 0 */
    private static final long CORE_INDICATOR_GRACE_MS = 5 * 60 * 1000L;
    /** 水位列失效阈值下限(ms)：2h。部分站上报节奏抖动大(实测17~188分钟不等)，滑动平均学习值
     *  被密集段拉小后，正常空档段会被误判失效置0(实测约30%时间显示0)；
     *  水位列(ccnhtm1)判定取 max(实测周期, 2h)+宽限 兜底 */
    private static final long MIN_WATER_LEVEL_PERIOD_MS = 2 * 60 * 60 * 1000L;
    /** 雨量列失效阈值下限(ms)：1h。雨量站主模式为整点报(60min)，降雨期间加密报(5min级)会把学习
     *  周期拉小，雨停恢复整点报后出现"每小时置0一次再恢复"的锯齿(恢复期约5小时累计假0约2小时)；
     *  下限1h使阈值不低于65分钟恰好罩住整点间隔，对常规整点报站零行为变化；雨量时效敏感不宜放宽到2h */
    private static final long MIN_RAIN_PERIOD_MS = 60 * 60 * 1000L;
    /** 默认上报周期(ms)：1h（客户例子整点上报），实测学习前使用 */
    private static final long DEFAULT_REPORT_PERIOD_MS = 60 * 60 * 1000L;
    /** 同批报文间隔阈值(ms)：小于此间隔视为同一批次(双上报站 river/rain 同批到达毫秒差)，不参与周期学习 */
    private static final long MIN_BATCH_GAP_MS = 5 * 60 * 1000L;
    /** 批次间隔学习上限(ms)：24h，长停报恢复的间隔不算正常周期 */
    private static final long MAX_BATCH_GAP_MS = 24 * 3600 * 1000L;
    /** 土壤墒情含水量上限(%)，含水量百分比物理上限100 */
    private static final double MAX_SOIL_MOISTURE = 100;
    /** 1h/3h/6h时段降雨量物理上限(mm)，拦截DYP跳变导致的离奇降雨 */
    private static final double MAX_RAINFALL_1H = 500;
    private static final double MAX_RAINFALL_3H = 1500;
    private static final double MAX_RAINFALL_6H = 3000;
    /** 1h水位涨幅绝对上限(m)，拦截水位跳变导致的离奇涨幅 */
    private static final double MAX_HOURLY_RISE = 100;
    /** FFFFFFFF(4294967295) 传感器通讯异常哨兵值 */
    private static final double SENSOR_COMM_ERR = 4294967295.0;
    /** 通讯异常哨兵值归一化入库值：FFFFFFFF → -9991，与设备上报的 -999(设备不存在)区分 */
    private static final double COMM_ERROR_INSERT_VALUE = -9991;
    /** TM时间戳下界：早于2000年视为解析错误(1970/秒级未转换等)，用服务器时间兜底 */
    private static final long TM_MIN_EPOCH_MS = Timestamp.valueOf("2000-01-01 00:00:00").getTime();
    /** TM时间戳超前容忍度：晚于服务器时间2h视为设备时钟错误 */
    private static final long TM_MAX_AHEAD_MS = 2 * 3600000L;
    /** TM时间戳滞后容忍度：早于服务器时间2h时先做TM停滞检测(与本站最近业务TM相同=时钟停摆则兜底，否则按延迟/补传保留原TM) */
    private static final long TM_MAX_BEHIND_MS = 2 * 3600000L;

    /** 各站各tag最近一次业务测量时间TM（msgInfo的TM为平台转发时间不参与），用于TM停滞检测区分时钟停摆与延迟/补传。
     *  键=stcd|tag：同批次volInfo/wtInfo/riverInfo/rainInfo携带同一测量时刻TM是正常快照，跨tag比较会误判停摆；
     *  只有同一tag的TM连续相同（设备时钟停摆恒停不前进）才触发兜底 */
    private final Map<String, Timestamp> lastBizTmByStcd = new ConcurrentHashMap<>();

    /** stcd|tag -> {lastBizTs(最近业务报文到达时刻ms), periodMs(实测上报周期ms)}，
     *  核心指标时效巡检用：水位/雨量分开记心跳(双上报站两要素上报周期不同，合并学习会互相污染)；
     *  各站上报周期差异大(灌区站20min/整点站1h/320640水文站4h)，统一窗口会误标，
     *  按实测批次间隔滑动平均学习，时效=实测周期+5分钟摇摆 */
    private final ConcurrentMap<String, long[]> siteReportHeartbeat = new ConcurrentHashMap<>();

    /** 设备表全限定名 */
    private static final String DEVICE_TABLE = SCHEMA + "t_auto_hltgq_water_device";

    /** 站点类型(epjutj) → 设备名称后缀 映射 */
    private static final Map<String, String> SITE_TYPE_DEVICE_MAP = new LinkedHashMap<>();
    static {
        SITE_TYPE_DEVICE_MAP.put("1", "水位计");     // 水位站
        SITE_TYPE_DEVICE_MAP.put("2", "雨量计");     // 雨量站
        SITE_TYPE_DEVICE_MAP.put("3", "流量计");     // 流量站
        SITE_TYPE_DEVICE_MAP.put("6", "泵站");       // 泵站
        SITE_TYPE_DEVICE_MAP.put("7", "墒情探测");   // 墒情站
        SITE_TYPE_DEVICE_MAP.put("8", "水质监测仪"); // 水质
    }

    /** 设备按传感器拆分（2026-10-26）：报文 tag → 传感器设备名称后缀。
     *  只覆盖传感器类 tag；闸门（gatesInfo/gateInfo）走既有闸孔路由、
     *  volInfo/msgInfo 终端级报文不建传感器设备——均不在本映射内，解析时返回 null 留空。 */
    private static final Map<String, String> TAG_DEVICE_SUFFIX = new LinkedHashMap<>();
    static {
        TAG_DEVICE_SUFFIX.put("riverInfo", "水位计");
        TAG_DEVICE_SUFFIX.put("wtInfo",    "流量计");
        TAG_DEVICE_SUFFIX.put("rainInfo",  "雨量计");
        TAG_DEVICE_SUFFIX.put("soilData",  "墒情探测");
        TAG_DEVICE_SUFFIX.put("pcpInfo",   "水质监测仪");
        TAG_DEVICE_SUFFIX.put("nmIspInfo", "水质监测仪");
    }

    /** 报文 tag → 传感器设备 type（单一值，禁止多值：功能页面按单值语义使用，
     *  数据库列保持 #ENUM_MULTI# 模型配置不动，只是写入单值） */
    private static final Map<String, String> TAG_DEVICE_TYPE = new LinkedHashMap<>();
    static {
        TAG_DEVICE_TYPE.put("riverInfo", "#1#");
        TAG_DEVICE_TYPE.put("wtInfo",    "#3#");
        TAG_DEVICE_TYPE.put("rainInfo",  "#2#");
        TAG_DEVICE_TYPE.put("soilData",  "#7#");
        TAG_DEVICE_TYPE.put("pcpInfo",   "#8#");
        TAG_DEVICE_TYPE.put("nmIspInfo", "#8#");
    }

    /**
     * 出厂兜底补偿（配置表优先，详见 监测数据删除.md §4.1 / resources/雨量入库补偿方案.md）：
     * 坝上站(3206400007)累计雨量 DYP 因站端 9/18 灌数 +34 且设备侧暂无法复位，报文将持续携带 +34 偏移；
     * 正常路径下补偿值来自配置表 t_auto_hltgq_water_rain_adjust（device 匹配、业主表单可维护、≤5min 生效），
     * 本 Map 仅在"配置表从未成功读取过且本次读取失败"（如平台侧建表前的冷启动期）时兜底启用，
     * 按 stcd 匹配（坝上站为 RabbitMQ 站，必有 stcd）。
     * 补偿只作用于 rain_info 入库值与派生计算，msg_info 留痕仍保留原始报文——
     * 今后对照 msg_info 与 rain_info 时，坝上站 dyp 相差 -34 属预期行为，勿判为人工改数。
     * 撤除条件：设备复位/偏移变化后必须同步更新或停用配置表对应行，否则会产生反向偏差。
     */
    private static final Map<String, Double> DEFAULT_RAIN_DYP_COMPENSATION = new LinkedHashMap<>();
    static {
        DEFAULT_RAIN_DYP_COMPENSATION.put("3206400007", -34.0);
    }

    /** 雨量补偿配置缓存：device(设备ID) → offset_value（仅 enabled=true 行）。
     *  null=从未成功读取过；非 null（含空集）=最近一次成功读取结果（空集=无补偿，属正常业务态）。
     *  三层 fail-safe（详见 监测数据删除.md §4.1）：①本缓存(5min TTL 刷新) ②最近成功值 ③出厂兜底 */
    private volatile Map<String, Double> rainAdjustCache = null;

    /** 补偿配置最近一次尝试读取时刻(ms)：成功/失败均刷新——失败同样退避5分钟，避免每条报文重试打日志 */
    private volatile long rainAdjustLoadedAt = 0L;

    /** 补偿配置刷新周期（表单修改≤5min自动生效，沿用 sluiceConfigCache 先例模式） */
    private static final long RAIN_ADJUST_TTL_MS = 5 * 60 * 1000L;

    /** 补偿配置刷新互斥锁 */
    private final Object rainAdjustLock = new Object();

    /**
     * 表列名缓存：表名(不含schema) -> 该表所有列名的集合
     */
    private final Map<String, Set<String>> tableColumnsCache = new HashMap<>();

    /** 设备名 → device_id 缓存（首次查/建后缓存） */
    private final ConcurrentMap<String, String> deviceCache = new ConcurrentHashMap<>();

    /** stcd → 主设备 device_id 缓存（闸站=闸孔1，非闸站=RTU设备；设备拆分开启时仅余闸门路由使用） */
    private final ConcurrentMap<String, String> stcdDeviceCache = new ConcurrentHashMap<>();

    /** stcd|tag → 该传感器设备 id（设备拆分开启时主链路使用；闸门类 tag/终端级报文不经过此缓存） */
    private final ConcurrentMap<String, String> stcdTagDeviceCache = new ConcurrentHashMap<>();

    /** site_id → 站点名称 缓存 */
    private final ConcurrentMap<String, String> siteNameCache = new ConcurrentHashMap<>();

    /** site_id → epjutj(站点类型) 缓存 */
    private final ConcurrentMap<String, String> siteTypeCache = new ConcurrentHashMap<>();

    /** stcd → site_id 缓存 */
    private final ConcurrentMap<String, String> stcdSiteCache = new ConcurrentHashMap<>();

    /** 标准站码长度：站点表 iofhpi 为 10 位站码（如 8000000002） */
    private static final int STD_STCD_LENGTH = 10;

    /** 已打印过"站码补零适配"日志的原始站码，避免每条报文刷日志 */
    private final Set<String> stcdNormalizeLogged = ConcurrentHashMap.newKeySet();

    /** 入库失败丢弃的消息计数（便于监控） */
    private final AtomicLong droppedMessageCount = new AtomicLong(0);

    /**
     * 启动时从 information_schema 加载目标业务表的列名（仅 REQUIRED_TABLES 中的 9 张）
     */
    @PostConstruct
    public void initTableColumns() {
        try {
            String inClause = String.join(",", Collections.nCopies(REQUIRED_TABLES.size(), "?"));
            String sql = "SELECT table_name, column_name FROM information_schema.columns " +
                    "WHERE table_schema = 'qixiao-apaas' " +
                    "AND table_name IN (" + inClause + ")";
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql, REQUIRED_TABLES.toArray());
            for (Map<String, Object> row : rows) {
                String tableName = ((String) row.get("table_name")).toLowerCase();
                String columnName = ((String) row.get("column_name")).toLowerCase();
                tableColumnsCache.computeIfAbsent(tableName, k -> new HashSet<>()).add(columnName);
            }
            log.info("已加载 {} 张业务表的列名元数据: {}", tableColumnsCache.size(), tableColumnsCache.keySet());
            // 软删过滤探测（监测数据删除.md §4.2）：rain_info 存在 deleted 列时，入库前值/基线查询拼接
            // "deleted IS NOT TRUE" 过滤软删行；缺失=平台侧尚未执行 DDL（预期），自动降级为不过滤并启动日志标注
            if (isSoftDeleteFilterEnabled()) {
                log.info("rain_info 软删过滤已启用(deleted 列存在): 入库前值/基线查询将跳过软删行");
            } else {
                log.warn("rain_info 无 deleted 列, 软删过滤降级禁用(平台侧尚未执行DDL前属预期, 软删行将参与前值/基线计算)");
            }
        } catch (Exception e) {
            log.error("加载表列名元数据失败，INSERT将跳过列名校验（可能引发入库错误）", e);
        }
    }

    /**
     * 处理MQ消息：解析JSON -> 查找site -> 动态拼装INSERT -> 入库
     */
    public void process(String message) {
        try {
            JsonNode root = objectMapper.readTree(message);
            String tag = root.get("tag").asText();
            JsonNode entity = root.get("entity");

            if (entity == null) {
                log.warn("消息缺少entity字段: {}", message);
                return;
            }

            String tableName = TAG_TABLE_MAP.get(tag);
            if (tableName == null) {
                log.warn("未知的tag类型: {}, 消息: {}", tag, message);
                return;
            }

            String rawStcd = entity.has("STCD") ? entity.get("STCD").asText().trim() : "";
            if (rawStcd.isEmpty()) {
                log.warn("消息缺少STCD字段: {}", message);
                return;
            }

            // 站码规范化：部分设备站码无法修改，上报时在 10 位站码前补零成 24 位
            // （如 000000000000008000000002），统一剥离前导零按后 10 位匹配站点并入库
            String stcd = normalizeStcd(rawStcd);

            // 通过stcd查找站点ID，找不到则丢弃该报文（规范化站码未命中时回退原始站码，
            // 兼容站点表按完整站码登记的极端情况）
            String site = lookupSite(stcd);
            if (site == null && !stcd.equals(rawStcd)) {
                site = lookupSite(rawStcd);
                if (site != null) {
                    stcd = rawStcd;
                }
            }
            if (site == null) {
                log.warn("未找到stcd对应的site, 丢弃报文: stcd={}, rawStcd={}, tag={}", stcd, rawStcd, tag);
                return;
            }
            if (!stcd.equals(rawStcd) && stcdNormalizeLogged.add(rawStcd)) {
                log.info("站码补零适配生效: 原始站码 {} → 标准化站码 {}（取后{}位）, tag={}",
                         rawStcd, stcd, STD_STCD_LENGTH, tag);
            }

            // 收到报文即标记站点在线
            markSiteOnline(site);

            // 召测应答识别：以报文的上游转发时间 ctime 为判据——ctime 早于召测发出时刻说明是
            // 积压旧报文（不算应答）；ctime 晚于/等于召测时刻才视为 RTU 应答后的加报，
            // 确认后通知 RecallService 唤醒同步等待的接口线程（展示层拿到返回后刷新）
            long recallSentAt = recallService.getRecallSentTime(stcd);
            if (recallSentAt > 0) {
                long ctimeMillis = parseCtimeMillis(root);
                if (ctimeMillis > 0 && ctimeMillis < recallSentAt) {
                    log.info("召测窗口内收到积压旧报文(上游转发时间早于召测时刻), 继续等待应答: stcd={}, tag={}, ctime={}",
                             stcd, tag, root.get("ctime").asText());
                } else {
                    recallService.notifyRecallResponse(stcd);
                    log.info("召测应答到达: stcd={}, tag={}, 距召测发出 {} 秒",
                             stcd, tag, (System.currentTimeMillis() - recallSentAt) / 1000);
                }
            }

            // 提取纯表名用于列名校验（去掉 schema 前缀）
            String pureTableName = tableName.substring(tableName.indexOf('.') + 1);
            Set<String> validColumns = tableColumnsCache.getOrDefault(pureTableName, Collections.emptySet());

            // 动态构建INSERT字段映射
            Map<String, Object> fieldMap = new LinkedHashMap<>();

            // === NOT NULL 系统字段（所有表统一要求） ===
            fieldMap.put("id",          IdGenerator.generate());
            fieldMap.put("corp_code",   corpCode);
            Timestamp now = new Timestamp(System.currentTimeMillis());
            fieldMap.put("created_at",  now);
            fieldMap.put("created_by",  "SYSTEM");
            fieldMap.put("updated_at",  now);
            fieldMap.put("updated_by",  "SYSTEM");

            // === 业务字段（仅当列存在时才添加） ===
            if (isValidColumn(validColumns, "site"))   fieldMap.put("site", site);
            if (isValidColumn(validColumns, "device")) {
                // 设备按传感器拆分（2026-10-26）：开启时按报文 tag 写对应传感器设备；
                // 关闭时保持旧逻辑（stcd 单设备），回滚置回开关即可。
                // site 联调修复（2026-10-26 #A，晚间扩充至流量/水位）：必定被下方业务守卫拦截的报文
                // （非水质站的 pcpInfo/nmIspInfo、无雨量传感器的 rainInfo、Q 缺失/异常的 wtInfo、
                // Z 有值但无效的 riverInfo）此前也在此创建并 markDeviceOnline——不写业务表却每轮
                // msg_info 留痕续命，形成"零数据设备永远在线"。拆分模式下此类报文跳过设备解析
                // （device 留空，留痕/守卫顺序不变）；开关关闭的回滚路径保持改造前行为不变。
                boolean deviceGuardedOut = deviceSplitEnabled && willBeGuardedOut(stcd, tag, site, entity);
                String device = deviceGuardedOut ? null
                        : deviceSplitEnabled
                        ? resolveDeviceByTag(stcd, site, tag, entity)
                        : lookupOrCreateRtuDevice(stcd, site);
                if (device == null && !deviceSplitEnabled) {
                    log.error("设备创建失败, 丢弃报文: stcd={}, tag={}", stcd, tag);
                    return;
                }
                if (device != null) {
                    fieldMap.put("device", device);
                    // 收到报文即标记设备在线：按本次命中的传感器设备标记（不按 stcd 回退，
                    // 防拆分后“水位计没上报却因流量计在报而显示在线”）
                    markDeviceOnline(device);
                }
            }
            if (isValidColumn(validColumns, "stcd"))   fieldMap.put("stcd", stcd);

            // 水质类报文(pcpInfo/nmIspInfo)无 TM 字段，循环内 tm 分支不会触发，
            // 需在此主动以采样时间 SPT 作为业务时间入库(nmisp_info 离线判定/统计依赖 tm 列；
            // pcp_info 表无 tm 列时 isValidColumn 为 false 自动跳过)
            if (isValidColumn(validColumns, "tm")
                    && ("pcpInfo".equals(tag) || "nmIspInfo".equals(tag))
                    && !hasValue(entity, "TM")) {
                fieldMap.put("tm", extractTmFromSpt(entity, now, stcd, tag));
            }

            // 遍历entity字段，转为小写作为数据库列名（仅当列存在时才添加）
            Iterator<String> fieldNames = entity.fieldNames();
            while (fieldNames.hasNext()) {
                String fieldName = fieldNames.next();
                String lowerKey = fieldName.toLowerCase();
                // soilData 墒情报文字段名与 soil_data 表列名不一致，先做映射（M10→mten等）
                if ("soilData".equals(tag)) {
                    String mapped = SOIL_FIELD_MAP.get(lowerKey);
                    if (mapped != null) {
                        lowerKey = mapped;
                    }
                }
                // stcd 已添加，避免重复
                if ("stcd".equals(lowerKey)) {
                    continue;
                }
                // wtInfo 的 TF(设备累计流量)由设备计量、误差大不可信，不再入库，
                // tf/timetf/ytf/ttf 四级累计均由服务端基于 Q 梯形积分计算(见 computeWtAccumulations)
                if ("wtInfo".equals(tag) && "tf".equals(lowerKey)) {
                    continue;
                }
                // nmIspInfo 的 CODCR(化学需氧量)设备方已确认不存在该指标(2026-09-24)，
                // 不再入库；存量 codcr 历史数据保留不动
                if ("nmIspInfo".equals(tag) && "codcr".equals(lowerKey)) {
                    continue;
                }
                // spt 列是 TIMESTAMP 类型：报文 SPT 文本 "yyyy-MM-ddTHH:mm:ss" 需转 Timestamp 才能写入，
                // 否则 JdbcTemplate 传入字符串隐式转换可能失败；转换失败跳过该列
                if ("spt".equals(lowerKey)) {
                    if (isValidColumn(validColumns, "spt")) {
                        Object v = convertValue(entity.get(fieldName));
                        if (v instanceof String) {
                            try {
                                String sptText = ((String) v).trim().replace('T', ' ');
                                int tzIdx = sptText.indexOf('+');
                                if (tzIdx > 0) sptText = sptText.substring(0, tzIdx).trim();
                                fieldMap.put("spt", Timestamp.valueOf(sptText));
                            } catch (Exception e) {
                                log.debug("spt解析失败, 跳过spt列: stcd={}, tag={}, SPT={}", stcd, tag, v);
                            }
                        } else {
                            fieldMap.put("spt", v);
                        }
                    }
                    continue;
                }
                // tm 字段统一用 extractTm() 解析，兼容 ISO 8601 格式和数字时间戳；
                // 水质类报文正常无 TM 字段(循环外已以 SPT 兑底 tm)，此处仅防御上游改版后带 TM 的水质报文
                if ("tm".equals(lowerKey)) {
                    if (isValidColumn(validColumns, "tm")) {
                        fieldMap.put("tm", extractTm(entity, now, stcd, tag));
                    }
                    continue;
                }
                if (!isValidColumn(validColumns, lowerKey)) {
                    continue;
                }
                JsonNode valueNode = entity.get(fieldName);
                fieldMap.put(lowerKey, convertValue(valueNode));
            }

            // === 报文监测流水：所有tag统一留痕到 msg_info 表(旁路写入，失败不影响主流程) ===
            insertMsgLog(entity, tag, message, fieldMap, now);

            // === 水质类报文站点类型守卫 ===
            // nmIspInfo/pcpInfo 仅水质站(epjutj含#8#)入库；非水质站(如渠道站 9000000xxx)
            // 只留痕不写业务表，避免非水质站的水质报文污染 nmisp_info/pcp_info。
            // 守卫放在留痕之后：msg_info 保持完整反映上游投递事实(守卫前统一留痕原则)。
            if (("pcpInfo".equals(tag) || "nmIspInfo".equals(tag)) && !isWaterQualitySite(site)) {
                log.warn("{} 非水质站报文, 仅留痕不入库: stcd={}, site={}, epjutj={}",
                         tag, stcd, site, getSiteType(site));
                return;
            }

            // === 水位报文站点档案守卫（2026-10-27 定版，晚调整为仅水库片区生效） ===
            // 仅水库片区13站（stcd 前缀 32064000）以站点档案监测类型(epjutj)分类编排：
            // riverInfo Z 水位报文须档案含 #1# 或 #4#，雨量站(#2#)等非水位类站点的水位报文
            // 视为错误数据（站端 RTU 多发，实测恒 27.3 假水位），业务表不入库、不评估阈值。
            // 其余站点一律以实际报文为准：水位报文照常入库，不因档案未声明 #1# 拦截
            // （与 MQTT 链路报文驱动建设备口径一致）。
            // 守卫放在留痕之后：msg_info 保持完整反映上游投递事实(与水质守卫同一原则)。
            if ("riverInfo".equals(tag) && hasValue(entity, "Z")
                    && isReservoirAreaStcd(stcd) && !isWaterLevelSite(site)) {
                log.warn("riverInfo 水库站点非水位类报文, 仅留痕不入库: stcd={}, site={}, epjutj={}",
                         stcd, site, getSiteType(site));
                return;
            }

            // === 雨量报文站点档案守卫（2026-10-27 晚定版，仅水库片区生效） ===
            // 仅水库片区13站（stcd 前缀 32064000）以档案编排：rainInfo 须档案含 #2#
            // （雨量监测项）；纯水位站（如花凉亭坝下 #1#）的雨量报文视为错误数据
            // （站端 RTU 多发），业务表不入库、不评估阈值、不建"雨量计#"设备。
            // 其余站点一律以实际报文为准：雨量报文照常入库。
            // 守卫放在留痕之后：msg_info 保持完整反映上游投递事实(与水位/水质守卫同一原则)。
            if ("rainInfo".equals(tag) && isReservoirAreaStcd(stcd) && !isRainfallSite(site)) {
                log.warn("rainInfo 水库站点非雨量类报文, 仅留痕不入库: stcd={}, site={}, epjutj={}",
                         stcd, site, getSiteType(site));
                return;
            }

            // === 告警挂接公共上下文：站点名/设备ID/报文测量时间 ===
            String siteName = getSiteName(site);
            String deviceId = fieldMap.get("device") != null ? String.valueOf(fieldMap.get("device")) : null;
            Timestamp bizTm = toDbTimestamp(fieldMap.get("tm"));
            if (bizTm == null) {
                bizTm = now;
            }

            // === soilData 墒情字段守卫 ===
            // 含水量百分比物理范围 [0,100]，-999(设备不存在/无传感器)与
            // -9991(通讯异常FFFFFFFF归一化)照常入库；
            // 越界或无效值仅剔除该字段，不影响整条报文入库
            if ("soilData".equals(tag)) {
                boolean soilCommError = false;
                for (String col : SOIL_FIELD_MAP.values()) {
                    if (!fieldMap.containsKey(col)) continue;
                    Double v = toDbDouble(fieldMap.get(col));
                    if (v == null || (v < 0 && v != -999 && v != COMM_ERROR_INSERT_VALUE) || v > MAX_SOIL_MOISTURE) {
                        log.warn("soilData 墒情值异常, 剔除字段: stcd={}, col={}, value={}",
                                 stcd, col, fieldMap.get(col));
                        fieldMap.remove(col);
                    } else if (v == COMM_ERROR_INSERT_VALUE) {
                        soilCommError = true;
                    }
                }
                // 哨兵值→设备异常告警，无哨兵值→视为恢复正常
                if (soilCommError) {
                    alertService.reportDeviceError(site, deviceId, siteName, "墒情", bizTm);
                } else {
                    alertService.closeDeviceError(site, deviceId, siteName, "墒情");
                }
                // 墒情阈值判定（2026-09-26 细化设计）：按平台开放的 10/20/30cm 三层逐层比对
                // （zb=数据列名，配置了几层比几层），仅正常值参与（-999/-9991/越界已在上方剔除）；
                // 三层合并为一次阈值查询、内存按 zb 匹配（展示层评审 #10），实时性不变
                List<AlertService.ThresholdMetric> soilMetrics = new ArrayList<>();
                for (String[] layer : SOIL_THRESHOLD_LAYERS) {
                    Double mv = toDbDouble(fieldMap.get(layer[0]));
                    if (mv != null && mv >= 0 && mv <= MAX_SOIL_MOISTURE) {
                        soilMetrics.add(new AlertService.ThresholdMetric(layer[0], layer[1], mv));
                    }
                }
                if (!soilMetrics.isEmpty()) {
                    alertService.evaluateThresholdBatch(site, deviceId, AlertService.TYPE_SOIL,
                            siteName, bizTm, soilMetrics);
                }
            }

            // === riverInfo 路由 ===
            if ("riverInfo".equals(tag)) {
                if (hasValue(entity, "Z")) {
                    // Z有值 → 通用水位站；先做数值守卫（排除0/负值），
                    // 通讯异常哨兵值(FFFFFFFF)不拦截，以-9991入库表示设备异常
                    if (isCommErrorValue(entity, "Z")) {
                        log.warn("riverInfo 水位设备异常(FFFFFFFF), 以-9991入库: stcd={}", stcd);
                        alertService.reportDeviceError(site, deviceId, siteName, "水位", bizTm);
                    } else if (!isPositiveNumber(entity, "Z")) {
                        log.warn("riverInfo 水位Z无效, 跳过入库: stcd={}, Z={}", stcd,
                                 hasValue(entity, "Z") ? entity.get("Z").asText() : "null");
                        return;
                    } else {
                        alertService.closeDeviceError(site, deviceId, siteName, "水位");
                    }
                    // 闸上/闸下水位Z1/Z2守卫（Z1/Z2为闸站专用字段，与Z互斥；水位站报文中
                    // 同时出现Z1/Z2属异常报文，仍防御性处理）：异常值仅剔除该字段（不入库），
                    // 不影响Z主数据；通讯异常哨兵值(FFFFFFFF)不剔除，以-9991入库表示设备异常
                    if (hasValue(entity, "Z1")) {
                        if (isCommErrorValue(entity, "Z1")) {
                            log.warn("riverInfo 闸上水位Z1设备异常(FFFFFFFF), 以-9991入库: stcd={}", stcd);
                            alertService.reportDeviceError(site, deviceId, siteName, "闸前水位", bizTm);
                        } else if (!isPositiveNumber(entity, "Z1")) {
                            log.warn("riverInfo 闸上水位Z1异常, 剔除该字段: stcd={}, Z1={}", stcd, entity.get("Z1").asText());
                            fieldMap.remove("z1");
                        } else {
                            alertService.closeDeviceError(site, deviceId, siteName, "闸前水位");
                        }
                    }
                    if (hasValue(entity, "Z2")) {
                        if (isCommErrorValue(entity, "Z2")) {
                            log.warn("riverInfo 闸下水位Z2设备异常(FFFFFFFF), 以-9991入库: stcd={}", stcd);
                            alertService.reportDeviceError(site, deviceId, siteName, "闸后水位", bizTm);
                        } else if (!isPositiveNumber(entity, "Z2")) {
                            log.warn("riverInfo 闸下水位Z2异常, 剔除该字段: stcd={}, Z2={}", stcd, entity.get("Z2").asText());
                            fieldMap.remove("z2");
                        } else {
                            alertService.closeDeviceError(site, deviceId, siteName, "闸后水位");
                        }
                    }
                    // 基准高程修正：入库水位 = 报文水位 + 站点基准高程(水深→海拔)，先守卫后修正
                    applyWaterLevelDatum(fieldMap, stcd);
                    // 水位阈值判定：修正后入库值(海拔)，仅正常值参与；zb 传空串=通用指标行
                    Double z = toDbDouble(fieldMap.get("z"));
                    if (z != null && z > 0) {
                        alertService.evaluateThreshold(site, deviceId, AlertService.TYPE_WATER_LEVEL,
                                siteName, "水位", "", z, bizTm);
                    }
                    // 继续走下方 river_info 表入库
                } else {
                    // Z无值 → 闸站水位（闸前/闸后）：写 gate 表。
                    // 优先补全 10 分钟窗口内无水位的开度行；无开度行可补时
                    // 生成 gate_no=1 水位行，等 10 分钟开度补全，等不到即归档（开度留空）
                    insertGateWaterLevelFromRiverInfo(entity, site, stcd);
                    return;
                }
            }
            // === gateInfo / gatesInfo 路由：闸门开度，直接写入 gate 表 ===
            if ("gatesInfo".equals(tag) || "gateInfo".equals(tag)) {
                insertGateFromGatesInfo(entity, site, stcd);
                return;
            }
            // === msgInfo：MSG为空或空白跳过(报文流水已在入口统一留痕，此处不再走通用动态入库，防双写) ===
            if ("msgInfo".equals(tag)) {
                if (!hasValue(entity, "MSG") || entity.get("MSG").asText().trim().isEmpty()) {
                    log.debug("msgInfo 报文(MSG)为空, 跳过留痕, stcd={}", stcd);
                }
                return;
            }
            // === volInfo 条件入库：VOL为空/≤0/超过100V均视为无效或异常 ===
            // 通讯异常哨兵值(FFFFFFFF)不拦截，以-9991入库表示设备异常
            if ("volInfo".equals(tag)) {
                if (!hasValue(entity, "VOL")) {
                    log.debug("volInfo 无有效电压数据, 跳过入库, stcd={}", stcd);
                    return;
                }
                // 电压为终端级指标：设备拆分后 vol_info.device 留空，但告警仍要挂设备
                // （AlertService 对 deviceId=null 静默跳过）——兜底挂站内首个遥测设备，保持告警可用；
                // 开关关闭时 deviceId 即有值，不受影响
                String voltDevice = deviceId != null ? deviceId : findSiteTelemetryDevice(site);
                if (isCommErrorValue(entity, "VOL")) {
                    log.warn("volInfo 电压设备异常(FFFFFFFF), 以-9991入库: stcd={}", stcd);
                    alertService.reportDeviceError(site, voltDevice, siteName, "电压", bizTm);
                } else {
                    double vol = parseDoubleSafe(entity.get("VOL"));
                    if (Double.isNaN(vol) || vol <= 0 || vol > MAX_VOLTAGE) {
                        log.warn("volInfo 电压异常, 不入库: stcd={}, VOL={}", stcd, entity.get("VOL").asText());
                        return;
                    }
                    alertService.closeDeviceError(site, voltDevice, siteName, "电压");
                }
            }
            // === wtInfo 条件入库 ===
            // Q为0属正常(无流量，如冬季枯水期)；Q<0或>100视为异常；
            // 通讯异常哨兵值(FFFFFFFF/4294967295)不拦截，以-9991入库表示设备异常。
            // 报文累计流量TF不再入库(设备计量误差大不可信)，四级累计由服务端计算。
            if ("wtInfo".equals(tag)) {
                JsonNode qNode = entity.get("Q");
                if (qNode == null || qNode.isNull()) {
                    log.debug("wtInfo 缺少流量字段Q, 跳过入库, stcd={}", stcd);
                    return;
                }
                if (isCommErrorValue(entity, "Q")) {
                    log.warn("wtInfo 瞬时流量设备异常(FFFFFFFF), 以-9991入库: stcd={}", stcd);
                    alertService.reportDeviceError(site, deviceId, siteName, "流量", bizTm);
                } else {
                    double q = parseDoubleSafe(qNode);
                    if (Double.isNaN(q) || q < 0 || q > MAX_FLOW) {
                        log.warn("wtInfo 瞬时流量异常(Q={}), 不入库: stcd={}", q, stcd);
                        return;
                    }
                    alertService.closeDeviceError(site, deviceId, siteName, "流量");
                    // 流量阈值判定：瞬时流量Q，仅正常值参与（Q=0无流量属正常工况，正常值含0）；zb 传空串=通用指标行
                    alertService.evaluateThreshold(site, deviceId, AlertService.TYPE_FLOW,
                            siteName, "流量", "", q, bizTm);
                }
            }
            // === rainInfo 条件入库：DYP≤0说明设备无雨量监测能力或报文异常，跳过入库 ===
            // DRP可为0（今日无雨），DYP是RTU安装以来累计值，为0则设备不匹配；
            // 通讯异常哨兵值(FFFFFFFF)不拦截，以-9991入库表示设备异常
            if ("rainInfo".equals(tag)) {
                // DYP 哨兵 → 设备异常告警；DYP 是累计雨量传感器，DRP 正常/缺失不代表 DYP 恢复，
                // 只有 DYP 本身正常时才允许关闭"雨量"设备异常告警
                boolean dypCommError = false;
                if (isCommErrorValue(entity, "DYP")) {
                    log.warn("rainInfo 雨量设备异常(FFFFFFFF), 以-9991入库: stcd={}", stcd);
                    dypCommError = true;
                    alertService.reportDeviceError(site, deviceId, siteName, "雨量", bizTm);
                } else {
                    double dyp = hasValue(entity, "DYP") ? parseDoubleSafe(entity.get("DYP")) : Double.NaN;
                    if (Double.isNaN(dyp) || dyp <= 0) {
                        log.warn("rainInfo 无有效雨量数据(DYP缺失/≤0), 跳过入库, stcd={}", stcd);
                        return;
                    }
                }
                // DRP日雨量守卫：异常值仅剔除该字段（不入库），不影响整条报文其他字段；
                // 哨兵值(FFFFFFFF)不剔除，以-9991入库表示设备异常
                if (hasValue(entity, "DRP")) {
                    if (isCommErrorValue(entity, "DRP")) {
                        log.warn("rainInfo 日雨量设备异常(FFFFFFFF), DRP以-9991入库: stcd={}", stcd);
                        alertService.reportDeviceError(site, deviceId, siteName, "雨量", bizTm);
                    } else {
                        double drp = parseDoubleSafe(entity.get("DRP"));
                        if (Double.isNaN(drp) || drp < 0 || drp > MAX_DAILY_RAINFALL) {
                            log.warn("rainInfo 日雨量DRP异常, 剔除该字段: stcd={}, DRP={}", stcd, entity.get("DRP").asText());
                            fieldMap.remove("drp");
                        } else if (!dypCommError) {
                            alertService.closeDeviceError(site, deviceId, siteName, "雨量");
                        }
                    }
                } else if (!dypCommError) {
                    alertService.closeDeviceError(site, deviceId, siteName, "雨量");
                }
            }
            // === pcpInfo 水质理化守卫 ===
            // pH 物理范围 (0,14]：pH=0 表示该探头未采集/未接入，剔除该字段；
            // COND 电导率物理上恒>0：0 表示探头未采集，剔除；字段剔除不影响其余字段入库。
            // nmIspInfo 水质参数 0 值合法(低于检出限)，无需守卫，null 字段由 convertValue+列名校验跳过。
            if ("pcpInfo".equals(tag)) {
                if (hasValue(entity, "PH")) {
                    double ph = parseDoubleSafe(entity.get("PH"));
                    if (!(ph > 0 && ph <= 14)) {
                        log.warn("pcpInfo pH无效(探头未采集), 剔除字段: stcd={}, PH={}", stcd, entity.get("PH").asText());
                        fieldMap.remove("ph");
                    }
                }
                if (hasValue(entity, "COND")) {
                    double cond = parseDoubleSafe(entity.get("COND"));
                    if (cond <= 0) {
                        log.warn("pcpInfo 电导率无效(探头未采集), 剔除字段: stcd={}, COND={}", stcd, entity.get("COND").asText());
                        fieldMap.remove("cond");
                    }
                }
            }
            // === 水质类报文列名匹配自检 ===
            // 部署后以日志核对实际入库字段数；无业务字段入库说明表列名与报文字段不匹配
            if ("pcpInfo".equals(tag) || "nmIspInfo".equals(tag)) {
                long bizCols = fieldMap.keySet().stream().filter(k -> !SYSTEM_FIELDS.contains(k)).count();
                if (bizCols == 0) {
                    log.warn("{} 无匹配表列的业务字段(表列名可能不匹配), 仅系统字段入库: stcd={}", tag, stcd);
                } else {
                    log.info("{} 业务字段{}个准备入库: stcd={}", tag, bizCols, stcd);
                }
            }

            // === 计算字段：水位涨幅、累计降雨、流量四级累计 ===
            if ("riverInfo".equals(tag)) {
                computeWaterLevelRise1h(fieldMap, stcd, validColumns);
            } else if ("rainInfo".equals(tag)) {
                // 入库补偿（配置表优先·三层fail-safe）：坝上站 DYP 先叠加补偿值，再做派生计算/入库
                applyRainDypCompensation(stcd, entity, fieldMap);
                computeRainfall(fieldMap, entity, stcd, validColumns);
                // 雨量阈值判定（2026-09-26 定稿口径）：与平台同口径（参照 StPptnRServiceImpl#calcCurrentHydroDayRain，
                // 对外 currentHydroDayRainfall()，被 /station-metrics、/gq-daily-rainfall 等共用）；
                // 当前降雨量 = 最新DYP − 当前水文日(08:00切分)基线DYP（基线取不晚于08:00的最后一条，含08:00整点行），
                // 基线缺失/哨兵值不比对、负差归0、仅物理不可能跳变(>5000mm)不参与
                Double currentRain = computeCurrentRainfall(stcd, toDbDouble(fieldMap.get("dyp")));
                if (currentRain != null) {
                    // zb 传空串=通用指标行
                    alertService.evaluateThreshold(site, deviceId, AlertService.TYPE_RAINFALL,
                            siteName, "雨量", "", currentRain, bizTm);
                }
            } else if ("wtInfo".equals(tag)) {
                computeWtAccumulations(fieldMap, stcd, validColumns);
            }

            // 去重：相同 stcd+业务时间 已存在则跳过（防止RabbitMQ重投产生重复行）；
            // 表无 tm 列时(如 pcp_info 历史结构)以 spt 采样时间列作为去重键
            String dedupCol = fieldMap.containsKey("tm") ? "tm" : (fieldMap.containsKey("spt") ? "spt" : null);
            if (dedupCol != null && fieldMap.get(dedupCol) != null) {
                try {
                    String checkSql = "SELECT COUNT(*) FROM " + tableName + " WHERE stcd = ? AND " + dedupCol + " = ?";
                    int count = jdbcTemplate.queryForObject(checkSql, Integer.class, stcd, fieldMap.get(dedupCol));
                    if (count > 0) {
                        log.debug("报文重复, 跳过入库: tag={}, stcd={}, {}={}", tag, stcd, dedupCol, fieldMap.get(dedupCol));
                        return;
                    }
                } catch (Exception e) {
                    log.warn("去重检查失败, 放行入库: {}", e.getMessage());
                }
            }

            // 构建 INSERT SQL
            StringBuilder columns = new StringBuilder();
            StringBuilder placeholders = new StringBuilder();
            List<Object> values = new ArrayList<>();

            for (Map.Entry<String, Object> entry : fieldMap.entrySet()) {
                if (columns.length() > 0) {
                    columns.append(", ");
                    placeholders.append(", ");
                }
                columns.append(entry.getKey());
                placeholders.append("?");
                values.add(entry.getValue());
            }

            String sql = String.format("INSERT INTO %s (%s) VALUES (%s)",
                    tableName, columns.toString(), placeholders.toString());

            jdbcTemplate.update(sql, values.toArray());
            log.info("数据入库成功: tag={}, stcd={}, table={}", tag, stcd, tableName);
            // 水质阈值判定（2026-09-26 细化设计）：nmIspInfo 六项 + pcpInfo 水温，按 zb 逐项比对
            if ("nmIspInfo".equals(tag) || "pcpInfo".equals(tag)) {
                evaluateWaterQualityThresholds(tag, fieldMap, site, deviceId, siteName, bizTm);
            }
            // 水位/雨量业务报文到达记心跳，供核心指标时效巡检学习实测上报周期
            if ("riverInfo".equals(tag) || "rainInfo".equals(tag)) {
                recordReportHeartbeat(stcd, tag);
            }
            // 站点核心指标实时刷新：水位/雨量站最新有效数据入库后同步站点表 ccnhtm1/ijzsby1（大屏实时查看用）
            updateSiteCoreIndicator(tag, fieldMap, site, stcd);

        } catch (Exception e) {
            long dropped = droppedMessageCount.incrementAndGet();
            log.error("报文处理失败, 丢弃消息(累计{}条): {}", dropped, message, e);
            // 不抛出异常，避免阻塞MQ消费
        }
    }

    /**
     * 站点是否为水质站：epjutj 含 #8#（主类型或组合类型之一）
     */
    private boolean isWaterQualitySite(String siteId) {
        String epjutj = getSiteType(siteId);
        return epjutj != null && epjutj.contains("#8#");
    }

    /**
     * 站点是否属于花凉亭水库流域遥测网（stcd 前缀 32064000，即水库 13 站
     * 3206400001~320640000D：周家河/姜家寨/九田/下前河/牛镇/马嘶铺/花凉亭坝上/
     * 寺前/河图铺/花凉亭坝下/鲤鱼墩/弥陀/白帽）。
     * 2026-10-27 晚业务定版：仅水库 13 站完全以档案监测类型(epjutj)编排——雨量站的
     * riverInfo Z 水位报文视为错误数据拦截；其余所有站点一律以实际报文为准：有报文即
     * 建对应传感器设备并入库，无入库报文视为设备未接入（不在审查范围）。
     * MQTT(闸站)链路本就按报文闸孔标签建设备(闸孔N#，#4#)、不做档案校验，与此口径一致。
     */
    private boolean isReservoirAreaStcd(String stcd) {
        return stcd != null && stcd.startsWith("32064000");
    }

    /**
     * 站点是否为水位类站点：epjutj 含 #1#（水位站）或 #4#（闸站，闸前/闸后水位属闸站监测项）。
     * 2026-10-27 定版：水库 13 站（见 isReservoirAreaStcd）以站点档案监测类型(epjutj)
     * 分类编排——非水位类站点（如水库片区雨量站 #2#）的 riverInfo Z 水位报文视为错误数据
     * （站端 RTU 多发，实测恒定 27.3 假水位），业务表不入库、不建"水位计#"设备，仅 msg_info
     * 留痕；非水库站点不以档案否定报文，水位报文照常入库。
     */
    private boolean isWaterLevelSite(String siteId) {
        String epjutj = getSiteType(siteId);
        return epjutj != null && (epjutj.contains("#1#") || epjutj.contains("#4#"));
    }

    /**
     * 站点是否为雨量类站点：epjutj 含 #2#（雨量监测项，含水位+雨量组合站）。
     * 2026-10-27 晚定版：水库 13 站以档案编排——纯水位站（如花凉亭坝下 #1#）的
     * rainInfo 雨量报文视为错误数据（站端 RTU 多发），业务表不入库、不建"雨量计#"
     * 设备，仅 msg_info 留痕；非水库站点以实际报文为准，不受档案限制。
     */
    private boolean isRainfallSite(String siteId) {
        String epjutj = getSiteType(siteId);
        return epjutj != null && epjutj.contains("#2#");
    }

    /**
     * 报文是否必定被下方业务守卫拦截（2026-10-26 site 联调修复 #A，2026-10-26 晚扩充流量/水位收口）：
     * - pcpInfo/nmIspInfo 且站点非水质站（epjutj 不含 #8#）——水质类报文站点类型守卫会拦截；
     * - rainInfo 且水库片区13站(stcd 前缀 32064000)档案不含 #2#——雨量报文站点档案守卫
     *   会拦截（2026-10-27 晚定版：纯水位站如花凉亭坝下的雨量报文视为错误数据）；
     * - rainInfo 且雨量传感器缺失（DYP 非通讯异常哨兵值 且 缺失/NaN/≤0）——rainInfo 条件入库守卫会拦截；
     * - wtInfo 且流量缺失/异常（Q 非哨兵 且 null/NaN/负值/超上限）——wtInfo 条件入库守卫会拦截
     *   （上线后实测：Q=null 的 wtInfo 曾产出零数据"流量计#"设备，与本类缺陷同源）；
     * - riverInfo 且 Z 有值但无效（非哨兵 且 ≤0/越界/非数值）——Z 数值守卫会拦截；
     * - riverInfo 且水库片区13站(stcd 前缀 32064000)档案非水位类（epjutj 不含 #1# 且不含 #4#）
     *   ——水位报文站点档案守卫会拦截（2026-10-27 定版：水库13站以档案分类编排，雨量站等
     *   的水位报文视为错误数据；非水库站点以实际报文为准，不受档案限制）。
     * 此类报文不写业务表，设备解析阶段不得创建/标在线设备（device 留空，msg_info 照常留痕）。
     * 数值类条件守卫对哨兵值(FFFFFFFF)一律不命中——那是真实设备异常，需建设备参与异常告警；
     * 站点档案守卫（水位/雨量方向）对哨兵值同样拦截（档案未声明该监测项的站点不建设备）。
     * 判定口径须与下方六处守卫（水质站点类型守卫、水位/雨量报文站点档案守卫、
     * rainInfo/wtInfo 条件入库守卫、riverInfo Z 数值守卫）保持同步，
     * 修改任一守卫的拦截条件时联动自查本方法。
     */
    private boolean willBeGuardedOut(String stcd, String tag, String site, JsonNode entity) {
        if ("pcpInfo".equals(tag) || "nmIspInfo".equals(tag)) {
            return !isWaterQualitySite(site);
        }
        if ("rainInfo".equals(tag)) {
            // 水库13站档案守卫（2026-10-27 晚定版）：档案不含 #2# 的纯水位站（如花凉亭坝下）
            // 雨量报文视为错误数据直接拦截（哨兵值同样拦：不发雨量的站无需建设备参与雨量告警）
            if (isReservoirAreaStcd(stcd) && !isRainfallSite(site)) {
                return true;
            }
            if (isCommErrorValue(entity, "DYP")) {
                return false; // 哨兵=真实设备异常，需建设备参与"雨量"异常告警
            }
            double dyp = hasValue(entity, "DYP") ? parseDoubleSafe(entity.get("DYP")) : Double.NaN;
            return Double.isNaN(dyp) || dyp <= 0;
        }
        if ("wtInfo".equals(tag)) {
            if (isCommErrorValue(entity, "Q")) {
                return false; // 哨兵=-9991 入库并报告警
            }
            if (!hasValue(entity, "Q")) {
                return true; // Q 缺失 → wtInfo 守卫 return
            }
            double q = parseDoubleSafe(entity.get("Q"));
            return Double.isNaN(q) || q < 0 || q > MAX_FLOW;
        }
        if ("riverInfo".equals(tag)) {
            if (!hasValue(entity, "Z")) {
                return false; // 无 Z 走闸站水位分支，主链路 resolveDeviceByTag 本就不建水位计设备
            }
            // 档案守卫仅对水库片区13站生效；其余站点以实际报文为准（2026-10-27 晚定版），
            // 水位报文一律入库，不因档案未声明 #1# 拦截
            if (isReservoirAreaStcd(stcd) && !isWaterLevelSite(site)) {
                return true; // 水库站档案非水位类（雨量站等）的 Z 水位报文 → 仅留痕不入库，不建水位计设备
            }
            if (isCommErrorValue(entity, "Z")) {
                return false; // 哨兵=-9991 入库并报告警
            }
            return !isPositiveNumber(entity, "Z"); // Z 无效（≤0/越界/非数值）→ 守卫 return
        }
        return false;
    }

    /**
     * 水质阈值判定（#8#，2026-09-26 细化设计）：按七项开放指标逐项比对
     * （zb=数据列名，配置了几项比几项；未配置的指标不命中阈值行、静默跳过），
     * 无效值 -999(设备不存在)/-9991(通讯异常)不参与比对；仅业务表入库成功后调用。
     * 水温(wt)在 pcp_info，其余六项在 nmisp_info。
     */
    private void evaluateWaterQualityThresholds(String tag, Map<String, Object> fieldMap, String site,
                                                String deviceId, String siteName, Timestamp bizTm) {
        String[][] metrics = "pcpInfo".equals(tag) ? WQ_PCP_THRESHOLD_METRICS : WQ_NMISP_THRESHOLD_METRICS;
        // 六/七项合并为一次阈值查询、内存按 zb 匹配（展示层评审 #10），实时性不变
        List<AlertService.ThresholdMetric> batch = new ArrayList<>();
        for (String[] metric : metrics) {
            Object raw = fieldMap.get(metric[0]);
            if (raw == null) continue;
            Double v = toDbDouble(raw);
            if (v == null || v == -999 || v == COMM_ERROR_INSERT_VALUE) continue;
            batch.add(new AlertService.ThresholdMetric(metric[0], metric[1], v));
        }
        if (!batch.isEmpty()) {
            alertService.evaluateThresholdBatch(site, deviceId, AlertService.TYPE_WATER_QUALITY,
                    siteName, bizTm, batch);
        }
    }

    /**
     * 检查列名是否在表的有效列集合中（缓存为空时兜底放行）
     */
    private boolean isValidColumn(Set<String> validColumns, String columnName) {
        // 缓存未加载时放行所有列（兜底）
        if (validColumns.isEmpty()) {
            return true;
        }
        return validColumns.contains(columnName);
    }

    /**
     * rain_info 软删过滤是否启用：表存在 deleted 列（启动时由 initTableColumns 探测，见 §4.2）。
     * 缺失=平台侧尚未执行 DDL（预期），自动降级为不过滤——软删行参与前值/基线计算（=改造前行为）。
     */
    private boolean isSoftDeleteFilterEnabled() {
        Set<String> cols = tableColumnsCache.get("t_auto_hltgq_water_rain_info");
        return cols != null && cols.contains("deleted");
    }

    /**
     * 站码规范化：超过 10 位且高位全为 0 时取后 10 位作为标准站码。
     * 典型场景：麻塘湖水质设备站码无法修改，上报 000000000000008000000002（24 位），
     * 站点表登记 8000000002（10 位），软件侧按后 10 位适配；前段含非 0 字符则原样返回，
     * 不影响既有 10 位站码，也不影响少数按完整站码登记的站点（由调用方回退原值兜底）。
     */
    private String normalizeStcd(String stcd) {
        if (stcd == null) {
            return null;
        }
        String s = stcd.trim();
        if (s.length() <= STD_STCD_LENGTH) {
            return s;
        }
        int headLen = s.length() - STD_STCD_LENGTH;
        for (int i = 0; i < headLen; i++) {
            if (s.charAt(i) != '0') {
                return s;
            }
        }
        return s.substring(headLen);
    }

    /**
     * 通过stcd查找站点ID（带缓存）
     * 查询 t_auto_hltgq_5nw74_vnqqef 表，iofhpi = stcd，返回 id
     */
    private String lookupSite(String stcd) {
        return stcdSiteCache.computeIfAbsent(stcd, s -> {
            try {
                String sql = "SELECT id FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef WHERE iofhpi = ?";
                List<String> results = jdbcTemplate.queryForList(sql, String.class, s);
                if (results != null && !results.isEmpty()) {
                    return results.get(0);
                }
            } catch (Exception e) {
                log.warn("查找site失败, stcd={}, 错误: {}", s, e.getMessage());
            }
            return null;
        });
    }

    /**
     * 设备按传感器拆分：按报文 tag 解析对应传感器设备（缓存键 stcd|tag）。
     * 返回 null = 该报文不挂设备或设备创建失败（留空入库，不丢报文）：
     *  - volInfo/msgInfo：终端级报文（电压/报文流水）不属于任何传感器，device 留空（已定口径）；
     *  - gatesInfo/gateInfo：闸门开度由 insertGateFromGatesInfo 内部按闸孔查找设备并标在线；
     *  - riverInfo 无 Z 值（闸站闸前/闸后水位 Z1/Z2）：由 insertGateWaterLevelFromRiverInfo
     *    内部挂闸孔1#设备并标在线（该分支设备逻辑保持不动）；Z 有值（通用水位）才挂水位计。
     * 设备 type 只写单一类型码；名称 = {站名}{后缀}#，与既有传感器设备命名一致。
     */
    private String resolveDeviceByTag(String stcd, String siteId, String tag, JsonNode entity) {
        // 闸站水位（riverInfo 无 Z）走 gate 表，设备由闸孔路由内部处理，主链路留空
        if ("riverInfo".equals(tag) && !hasValue(entity, "Z")) {
            return null;
        }
        String suffix = TAG_DEVICE_SUFFIX.get(tag);
        if (suffix == null) {
            return null; // volInfo/msgInfo（终端级）、gatesInfo/gateInfo（闸门路由内部处理）
        }
        final String deviceType = TAG_DEVICE_TYPE.get(tag);
        final String deviceName = getSiteName(siteId) + suffix + "#";
        return stcdTagDeviceCache.computeIfAbsent(stcd + "|" + tag, k -> {
            String device = lookupOrCreateDeviceByName(deviceName, siteId, deviceType);
            if (device == null) {
                log.warn("传感器设备创建失败, 本次 device 留空入库: stcd={}, tag={}, name={}", stcd, tag, deviceName);
            }
            return device;
        });
    }

    /**
     * 站点首个遥测设备 id（排除视频 #5#；按 id 排序保证多次查询结果稳定）。
     * 用于终端级指标告警挂接：设备拆分后 vol_info.device 留空，但电压异常/恢复告警
     * 仍需设备 id（AlertService 对 deviceId=null 静默跳过）。
     */
    private String findSiteTelemetryDevice(String siteId) {
        try {
            String sql = "SELECT id FROM " + DEVICE_TABLE + " WHERE site = ? " +
                    "AND (type IS NULL OR type NOT LIKE '%#5#%') ORDER BY id LIMIT 1";
            List<String> ids = jdbcTemplate.queryForList(sql, String.class, siteId);
            if (ids != null && !ids.isEmpty()) {
                return ids.get(0);
            }
        } catch (Exception e) {
            log.debug("查找站点遥测设备失败, site={}: {}", siteId, e.getMessage());
        }
        return null;
    }

    /**
     * 按站点类型查找或创建设备，返回 device_id (带缓存)。仅设备拆分开关关闭时使用（行为与改造前一致）。
     * <p>
     * 闸站(#4#): 生成闸孔1设备 "{siteName}1#"，所有站级数据指向它
     * 非闸站已知类型: 生成RTU设备 "{siteName}{类型后缀}#"
     * 非闸站未知类型: 先查是否已有 "{siteName}1#" 闸孔设备，有则复用(epjutj未及时更新场景)；无则兜底 "{siteName}待接入#"
     * 历史"待接入#"设备自愈：类型已知(含从设备自身type推断)时自动改名为正确名称并复用，无需人工改库
     */
    private String lookupOrCreateRtuDevice(String stcd, String siteId) {
        return stcdDeviceCache.computeIfAbsent(stcd, s -> {
            String siteName = getSiteName(siteId);
            String epjutj = getSiteType(siteId);
            String deviceName;
            String deviceType;

            // 闸站(#4#): 统一用闸孔1设备
            if (epjutj != null && epjutj.contains("#4#")) {
                deviceName = siteName + "1#";
                deviceType = "#4#";
            } else {
                // 非闸站: 按站点类型定后缀；站点类型未知时回退用旧"待接入#"设备自身的type推断。
                // 设备 type 只写单一类型码（2026-10-26 设备拆分）：站点 epjutj 是多值能力声明，
                // 设备不继承整串——原 deviceType = epjutj 是设备 type 出现多值的唯一来源，已改单值
                String primary = extractPrimarySiteType(epjutj);
                String suffix = SITE_TYPE_DEVICE_MAP.get(primary);
                deviceType = primary != null ? "#" + primary + "#" : null;
                if (suffix == null) {
                    String orphanId = findExistingDevice(siteName + "待接入#");
                    String orphanType = orphanId != null ? getDeviceType(orphanId) : null;
                    String orphanPrimary = extractPrimarySiteType(orphanType);
                    String orphanSuffix = SITE_TYPE_DEVICE_MAP.get(orphanPrimary);
                    if (orphanSuffix != null) {
                        suffix = orphanSuffix;
                        deviceType = orphanPrimary != null ? "#" + orphanPrimary + "#" : null;
                    }
                }
                if (suffix != null) {
                    // 已知类型: 自动纠正历史"待接入#"设备名称并复用(id不变，子表数据无需迁移)
                    deviceName = siteName + suffix + "#";
                    renamePendingDevice(siteName, deviceName, deviceType);
                } else {
                    // 类型未知：先检查是否已有闸孔1#设备（epjutj可能尚未更新为#4#的闸站）
                    String gateDeviceName = siteName + "1#";
                    String gateDeviceId = findExistingDevice(gateDeviceName);
                    if (gateDeviceId != null) {
                        log.info("站点类型未知但已存在闸孔设备，复用: stcd={}, device={}", stcd, gateDeviceName);
                        deviceCache.putIfAbsent(gateDeviceName, gateDeviceId);
                        return gateDeviceId;
                    }
                    // 无闸孔设备：兜底"待接入"
                    deviceName = siteName + "待接入#";
                    deviceType = null;
                }
            }
            return lookupOrCreateDeviceByName(deviceName, siteId, deviceType);
        });
    }

    /**
     * 已知类型场景下自愈历史"待接入#"设备：查到旧设备时直接改名为正确名称
     * (如"太湖毕岭墒情探测#")并补齐type，id不变、子表数据无需迁移。
     * 正确名称设备已存在时跳过改名，避免同站重名设备。
     * 改名成功后同步刷新 deviceCache，防止新旧名称分裂。
     */
    private void renamePendingDevice(String siteName, String correctName, String type) {
        String orphanName = siteName + "待接入#";
        String orphanId = findExistingDevice(orphanName);
        if (orphanId == null) {
            return; // 无历史待接入设备
        }
        if (findExistingDevice(correctName) != null) {
            log.warn("正确名称设备已存在，跳过待接入改名: orphan={}, correct={}", orphanName, correctName);
            return;
        }
        try {
            String sql = "UPDATE " + DEVICE_TABLE +
                    " SET name = ?, type = ?, updated_at = ?, updated_by = 'SYSTEM' WHERE id = ?";
            int n = jdbcTemplate.update(sql, correctName, type, new Timestamp(System.currentTimeMillis()), orphanId);
            if (n > 0) {
                deviceCache.remove(orphanName);
                deviceCache.put(correctName, orphanId);
                log.info("已自愈待接入设备名称: {} -> {}, id={}", orphanName, correctName, orphanId);
            }
        } catch (Exception e) {
            log.warn("自愈待接入设备名称失败: {} -> {}: {}", orphanName, correctName, e.getMessage());
        }
    }

    /** 按设备ID查 type 字段（无缓存，仅自愈路径低频调用） */
    private String getDeviceType(String deviceId) {
        try {
            String sql = "SELECT type FROM " + DEVICE_TABLE + " WHERE id = ?";
            List<String> results = jdbcTemplate.queryForList(sql, String.class, deviceId);
            if (results != null && !results.isEmpty() && results.get(0) != null) {
                return results.get(0);
            }
        } catch (Exception e) {
            log.warn("查找设备类型失败, deviceId={}: {}", deviceId, e.getMessage());
        }
        return null;
    }

    /**
     * 报文监测流水：将收到的原始报文统一留痕到 msg_info 表(msg_text=原始报文全文)。
     * 所有 tag 在业务守卫/路由之前调用，被拦截的报文同样留痕，供设备方排查。
     * 字段语义：tm=入库时间(服务器时间)；sendtm=设备发送时间(报文业务TM)；afn=功能码(报文有则记)；
     * msg=报文标识(msgInfo取MSG文本，其他tag取tag名)；msg_text=原始报文JSON全文。
     * 旁路写入：失败仅告警日志，不影响业务入库主流程。
     */
    private void insertMsgLog(JsonNode entity, String tag, String rawPayload,
                              Map<String, Object> fieldMap, Timestamp now) {
        Set<String> msgCols = tableColumnsCache.getOrDefault("t_auto_hltgq_water_msg_info", Collections.emptySet());
        if (msgCols.isEmpty() || !msgCols.contains("msg_text")) {
            log.debug("msg_info 列元数据缺失(未加载或未加msg_text列), 跳过报文流水: tag={}", tag);
            return;
        }
        // msg 列非空约束：msgInfo 取 MSG 文本(空则整条不入库)，其他 tag 取 tag 名
        String msg;
        if ("msgInfo".equals(tag)) {
            if (!hasValue(entity, "MSG") || entity.get("MSG").asText().trim().isEmpty()) {
                return;
            }
            msg = entity.get("MSG").asText();
        } else {
            msg = tag;
        }
        // 设备发送时间：优先取报文 SendTM 字段(与 sendtm 列语义一致)，缺失/异常时退业务TM，再兜底入库时间
        Timestamp sendtm = null;
        if (entity.has("SendTM")) {
            sendtm = parseSendTm(entity.get("SendTM").asText(), now);
        }
        if (sendtm == null) {
            sendtm = toDbTimestamp(fieldMap.get("tm"));
        }
        if (sendtm == null) {
            sendtm = now;
        }
        // 功能码：部分报文(entity.AFN)携带，无则留空
        Integer afn = null;
        if (entity.has("AFN")) {
            double af = parseDoubleSafe(entity.get("AFN"));
            if (!Double.isNaN(af)) {
                afn = (int) af;
            }
        }

        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id",          IdGenerator.generate());
        m.put("corp_code",   corpCode);
        m.put("created_at",  now);
        m.put("created_by",  "SYSTEM");
        m.put("updated_at",  now);
        m.put("updated_by",  "SYSTEM");
        if (msgCols.contains("site"))      m.put("site",      fieldMap.get("site"));
        if (msgCols.contains("device"))    m.put("device",    fieldMap.get("device"));
        if (msgCols.contains("stcd"))      m.put("stcd",      fieldMap.get("stcd"));
        if (msgCols.contains("tm"))        m.put("tm",        now);
        if (msgCols.contains("sendtm"))    m.put("sendtm",    sendtm);
        if (msgCols.contains("afn"))       m.put("afn",       afn);
        if (msgCols.contains("msg"))       m.put("msg",       msg);
        if (msgCols.contains("msg_text"))  m.put("msg_text",  rawPayload);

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
                    SCHEMA + "t_auto_hltgq_water_msg_info", cols.toString(), phs.toString());
            jdbcTemplate.update(sql, vals.toArray());
            log.debug("报文流水已留痕: stcd={}, tag={}, sendtm={}", fieldMap.get("stcd"), tag, sendtm);
        } catch (Exception e) {
            log.warn("报文流水留痕失败: stcd={}, tag={}: {}", fieldMap.get("stcd"), tag, e.getMessage());
        }
    }

    /**
     * 解析设备发送时间 SendTM（ISO文本），应用与TM一致的合理性守卫：
     * 早于2000年(如0001-01-01设备无时钟)或超前服务器2h均视为无效返回null(由调用方回退)。
     */
    private Timestamp parseSendTm(String text, Timestamp fallback) {
        if (text == null || text.trim().isEmpty()) {
            return null;
        }
        try {
            Timestamp ts = Timestamp.valueOf(text.replace('T', ' '));
            if (ts.getTime() < TM_MIN_EPOCH_MS || ts.getTime() > fallback.getTime() + TM_MAX_AHEAD_MS) {
                return null;
            }
            return ts;
        } catch (Exception e) {
            return null;
        }
    }

    /** 按设备名称查找或创建（共享缓存），可选写入 type 字段 */
    private String lookupOrCreateDeviceByName(String deviceName, String siteId) {
        return lookupOrCreateDeviceByName(deviceName, siteId, null);
    }

    private String lookupOrCreateDeviceByName(String deviceName, String siteId, String type) {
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

            // 不存在则创建
            try {
                String deviceId = IdGenerator.generate();
                Timestamp now = new Timestamp(System.currentTimeMillis());
                String sql;
                if (type != null) {
                    sql = "INSERT INTO " + DEVICE_TABLE +
                          " (id, corp_code, created_at, created_by, updated_at, updated_by, name, site, type) " +
                          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
                    jdbcTemplate.update(sql, deviceId, corpCode, now, "SYSTEM", now, "SYSTEM", name, siteId, type);
                } else {
                    sql = "INSERT INTO " + DEVICE_TABLE +
                          " (id, corp_code, created_at, created_by, updated_at, updated_by, name, site) " +
                          "VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
                    jdbcTemplate.update(sql, deviceId, corpCode, now, "SYSTEM", now, "SYSTEM", name, siteId);
                }
                log.info("已自动创建设备: name={}, id={}, type={}", name, deviceId, type);
                return deviceId;
            } catch (Exception e) {
                log.error("创建设备失败, name={}, 错误: {}", name, e.getMessage());
                return null;
            }
        });
    }

    /** 仅查询设备是否存在（不创建），返回 device_id 或 null */
    private String findExistingDevice(String deviceName) {
        // 先查缓存
        String cached = deviceCache.get(deviceName);
        if (cached != null) return cached;
        // 缓存未命中则查DB
        try {
            String sql = "SELECT id FROM " + DEVICE_TABLE + " WHERE name = ?";
            List<String> results = jdbcTemplate.queryForList(sql, String.class, deviceName);
            if (results != null && !results.isEmpty()) {
                String id = results.get(0);
                deviceCache.putIfAbsent(deviceName, id);
                return id;
            }
        } catch (Exception e) {
            log.debug("查找设备失败, name={}, 错误: {}", deviceName, e.getMessage());
        }
        return null;
    }

    /**
     * 清理孤儿"待接入"设备。
     * 先遍历所有子表检查是否有数据：有数据则迁移到正确设备，无数据直接删除。
     * 迁移/删除后从 deviceCache 中移除。
     */
    private void cleanupOrphanDevice(String orphanName, String siteId, String correctDeviceId) {
        String orphanId = findExistingDevice(orphanName);
        if (orphanId == null) return; // 没有孤儿设备，无需处理
        if (orphanId.equals(correctDeviceId)) return; // 就是正确设备本身，不删

        // 检查所有入库子表是否已有该设备的记录
        boolean hasData = false;
        for (String tagKey : TAG_TABLE_MAP.keySet()) {
            if ("gateInfo".equals(tagKey)) continue; // 与 gatesInfo 同表，跳过
            String tableName = TAG_TABLE_MAP.get(tagKey);
            try {
                String checkSql = "SELECT COUNT(*) FROM " + tableName + " WHERE device = ?";
                int count = jdbcTemplate.queryForObject(checkSql, Integer.class, orphanId);
                if (count > 0) {
                    hasData = true;
                    break;
                }
            } catch (Exception e) {
                log.debug("检查孤儿设备子表数据失败, table={}, device={}: {}", tableName, orphanId, e.getMessage());
            }
        }

        if (hasData) {
            // 将所有子表的 device 迁移到正确设备
            int migrated = 0;
            for (String tagKey : TAG_TABLE_MAP.keySet()) {
                if ("gateInfo".equals(tagKey)) continue;
                String tableName = TAG_TABLE_MAP.get(tagKey);
                try {
                    String updateSql = "UPDATE " + tableName + " SET device = ? WHERE device = ?";
                    int n = jdbcTemplate.update(updateSql, correctDeviceId, orphanId);
                    if (n > 0) {
                        migrated += n;
                        log.info("device迁移: {} 表 {} 行, orphan={} -> correct={}", tableName, n, orphanId, correctDeviceId);
                    }
                } catch (Exception e) {
                    log.warn("device迁移失败: table={}, orphan={}: {}", tableName, orphanId, e.getMessage());
                }
            }
            log.info("孤儿设备数据迁移完成: orphan={}, correct={}, 共{}行受到影响", orphanName, correctDeviceId, migrated);
        }

        // 删除孤儿设备（此时子表已无引用或本来就没有）
        try {
            String deleteSql = "DELETE FROM " + DEVICE_TABLE + " WHERE id = ? AND name = ? AND site = ?";
            int deleted = jdbcTemplate.update(deleteSql, orphanId, orphanName, siteId);
            if (deleted > 0) {
                deviceCache.remove(orphanName);
                log.info("已删除孤儿设备: name={}, id={}, site={}", orphanName, orphanId, siteId);
            }
        } catch (Exception e) {
            log.warn("删除孤儿设备失败: name={}, 错误: {}", orphanName, e.getMessage());
        }
    }

    /** 根据 site_id 查站点名称（带缓存） */
    private String getSiteName(String siteId) {
        return siteNameCache.computeIfAbsent(siteId, id -> {
            try {
                String sql = "SELECT zzkaec FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef WHERE id = ?";
                List<String> results = jdbcTemplate.queryForList(sql, String.class, id);
                if (results != null && !results.isEmpty() && results.get(0) != null) {
                    return results.get(0);
                }
            } catch (Exception e) {
                log.warn("查找站点名称失败, siteId={}, 错误: {}", id, e.getMessage());
            }
            return id; // 兜底，用 site_id 作为名称
        });
    }

    /** 根据 site_id 查站点类型 epjutj（带缓存），如 "#4#" */
    private String getSiteType(String siteId) {
        return siteTypeCache.computeIfAbsent(siteId, id -> {
            try {
                String sql = "SELECT epjutj FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef WHERE id = ?";
                List<String> results = jdbcTemplate.queryForList(sql, String.class, id);
                if (results != null && !results.isEmpty() && results.get(0) != null) {
                    return results.get(0);
                }
            } catch (Exception e) {
                log.warn("查找站点类型失败, siteId={}, 错误: {}", id, e.getMessage());
            }
            return null;
        });
    }

    /** 从 epjutj 提取主类型码，如 "#4#" → "4"，"#1#|#3#" → "1" */
    private String extractPrimarySiteType(String epjutj) {
        if (epjutj == null || epjutj.isEmpty()) return null;
        int s = epjutj.indexOf('#');
        if (s < 0) return null;
        int e = epjutj.indexOf('#', s + 1);
        if (e < 0) return null;
        return epjutj.substring(s + 1, e);
    }

    /**
     * 查站点水位基准高程(stcd → 高程m)：配置来自 application.properties
     * (water-level-datum.datum.*)，未配置返回 0（不加高程）。
     * 键大小写不敏感（先精确匹配，再转大写匹配）。
     */
    private double getWaterLevelDatum(String stcd) {
        if (stcd == null || stcd.isEmpty() || waterLevelDatumProperties == null) {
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
        return (v != null && v > 0) ? v : 0;
    }

    /**
     * 通用水位站基准高程修正：fieldMap 中已通过守卫的 z/z1/z2 统一加基准高程(水深→海拔)，
     * 加法按十进制精确计算(1.87+40.72=42.59，非二进制浮点加法)，不做任何舍入，
     * 入库值十进制形态即数学真值(42.59)，任何"取两位"展示口径显示一致。
     * 仅对有效正值加高程，-9991(通讯异常)/-999(设备不存在)保持原值不加。
     */
    private void applyWaterLevelDatum(Map<String, Object> fieldMap, String stcd) {
        double datum = getWaterLevelDatum(stcd);
        if (datum <= 0) {
            return;
        }
        boolean applied = false;
        if (fieldMap.containsKey("z")) {
            Double z = toDbDouble(fieldMap.get("z"));
            if (z != null && z > 0) {
                fieldMap.put("z", addDecimal(z, datum));
                applied = true;
            }
        }
        if (fieldMap.containsKey("z1")) {
            Double z1 = toDbDouble(fieldMap.get("z1"));
            if (z1 != null && z1 > 0) {
                fieldMap.put("z1", addDecimal(z1, datum));
                applied = true;
            }
        }
        if (fieldMap.containsKey("z2")) {
            Double z2 = toDbDouble(fieldMap.get("z2"));
            if (z2 != null && z2 > 0) {
                fieldMap.put("z2", addDecimal(z2, datum));
                applied = true;
            }
        }
        if (applied) {
            log.info("水位基准高程修正: stcd={}, 高程={}m, 入库水位=报文水位+高程", stcd, datum);
        }
    }

    /**
     * 字段存在且数值为合理水位（>0 且 ≤1000，排除通讯异常哨兵值 4294967295/FFFFFFFF）；
     * 解析失败（非数值文本）视为无效，避免 asDouble 抛异常拖垮整条报文。
     */
    private boolean isPositiveNumber(JsonNode entity, String field) {
        if (!hasValue(entity, field)) return false;
        double v;
        try {
            v = entity.get(field).asDouble();
        } catch (Exception e) {
            return false;
        }
        return v > 0 && v <= MAX_WATER_LEVEL && v != SENSOR_COMM_ERR;
    }

    /**
     * 闸站水位（Z1/Z2）→ gate 表（闸站数据归闸站表，不写 river_info）：
     * 1. 优先 UPDATE 10 分钟补全窗口内无水位（up_z IS NULL）、且采集时间(tm)与
     *    本水位报文最接近的一批开度行，行转完整（多站点、多批次报文互不污染）；
     * 2. 窗口内无可补的开度行 → INSERT gate_no=1 水位行（open_degree 留空），
     *    作为"待补全"行等 10 分钟开度（gatesInfo 到达时补全），等不到即归档。
     * 已入库行仅允许在 10 分钟补全窗口内补全，窗口外冻结归档不再改动。
     */
    private void insertGateWaterLevelFromRiverInfo(JsonNode entity, String siteId, String stcd) {
        Timestamp now = new Timestamp(System.currentTimeMillis());
        Timestamp tm = extractTm(entity, now, stcd, "riverInfo");

        // 有效水位(>0)照常入库；通讯异常哨兵值(FFFFFFFF)以-9991入库表示设备异常；其余视为无效(-1)
        double z1 = isCommErrorValue(entity, "Z1") ? COMM_ERROR_INSERT_VALUE
                : (isPositiveNumber(entity, "Z1") ? entity.get("Z1").asDouble() : -1);
        double z2 = isCommErrorValue(entity, "Z2") ? COMM_ERROR_INSERT_VALUE
                : (isPositiveNumber(entity, "Z2") ? entity.get("Z2").asDouble() : -1);
        boolean z1Valid = z1 > 0 || z1 == COMM_ERROR_INSERT_VALUE;
        boolean z2Valid = z2 > 0 || z2 == COMM_ERROR_INSERT_VALUE;
        if (!z1Valid && !z2Valid) {
            log.debug("riverInfo 无有效闸站水位, 跳过入库, stcd={}", stcd);
            return;
        }
        // 基准高程修正：入库水位 = 报文水位 + 站点基准高程(水深→海拔)，先守卫后修正，
        // 加法按十进制精确计算(与通用水位站一致，非二进制浮点加法，不做舍入)。
        // 仅对有效正值加高程，-9991(通讯异常)保持原值不加
        double datum = getWaterLevelDatum(stcd);
        if (datum > 0) {
            boolean adjusted = false;
            if (z1 > 0) { z1 = addDecimal(z1, datum); adjusted = true; }
            if (z2 > 0) { z2 = addDecimal(z2, datum); adjusted = true; }
            if (adjusted) {
                log.info("闸站水位基准高程修正: stcd={}, 高程={}m", stcd, datum);
            }
        }

        // Z1/Z2有正值确定是闸站，直接用首闸孔设备，不依赖 epjutj
        String siteName = getSiteName(siteId);
        String device = lookupOrCreateDeviceByName(siteName + "1#", siteId, "#4#");
        if (device == null) {
            log.error("riverInfo→gate 设备缺失, 跳过: stcd={}", stcd);
            return;
        }
        // 收到报文即标记设备在线（epjutj未及时更新时主缓存可能指向"待接入"，此处首闸孔设备补标）
        markDeviceOnline(device);
        // 设备异常/恢复告警 + 水位阈值判定（闸前/闸后水位属 #1# 水位类，行业上同样有保证/警戒/设计值；
        // 判定值用基准高程修正后的入库值，与通用水位站口径一致。
        // 2026-10-26 改造：显式传 zb=up_z/down_z——阈值表闸站按闸前/闸后分行配置，
        // 不再用"不限定指标"查询导致闸后水位误用闸前警戒值）
        if (z1 == COMM_ERROR_INSERT_VALUE) {
            alertService.reportDeviceError(siteId, device, siteName, "闸前水位", tm);
        } else if (z1 > 0) {
            alertService.closeDeviceError(siteId, device, siteName, "闸前水位");
            alertService.evaluateThreshold(siteId, device, AlertService.TYPE_WATER_LEVEL,
                    siteName, "闸前水位", "up_z", z1, tm);
        }
        if (z2 == COMM_ERROR_INSERT_VALUE) {
            alertService.reportDeviceError(siteId, device, siteName, "闸后水位", tm);
        } else if (z2 > 0) {
            alertService.closeDeviceError(siteId, device, siteName, "闸后水位");
            alertService.evaluateThreshold(siteId, device, AlertService.TYPE_WATER_LEVEL,
                    siteName, "闸后水位", "down_z", z2, tm);
        }
        // 确保 stcdDeviceCache 指向正确的首闸孔设备（覆盖可能存在的"待接入"缓存）
        String oldCached = stcdDeviceCache.put(stcd, device);
        if (oldCached != null && !oldCached.equals(device)) {
            log.info("riverInfo已纠正stcd设备缓存: stcd={}, 旧设备={}, 新设备={}", stcd, oldCached, device);
        }
        // 清理可能已创建的孤儿"待接入"设备（msgInfo 先于 riverInfo 到达时产生）
        cleanupOrphanDevice(siteName + "待接入#", siteId, device);

        // 1) 优先补全 10 分钟窗口内无水位的开度行（水位补齐，行转完整）。
        // 时间对齐：只补采集时间(tm)与水位报文最接近的一批（同一tm的多孔行一起补），
        // 避免把本小时水位误贴到窗口内其他采集时间的开度行上（多站点/多批次报文场景）。
        Timestamp windowStart = new Timestamp(now.getTime() - 600000L);
        Timestamp windowEnd = new Timestamp(now.getTime() + 600000L);
        List<Timestamp> pendingTms = jdbcTemplate.queryForList(
                "SELECT tm FROM " + GATE_TABLE +
                " WHERE stcd = ? AND open_degree IS NOT NULL AND up_z IS NULL AND tm >= ? AND tm <= ?",
                Timestamp.class, stcd, windowStart, windowEnd);
        Timestamp targetTm = nearestTm(pendingTms, tm);
        if (targetTm != null) {
            StringBuilder updateSql = new StringBuilder("UPDATE " + GATE_TABLE +
                    " SET updated_at = ?, updated_by = 'SYSTEM'");
            List<Object> updateParams = new ArrayList<>();
            updateParams.add(now);
            if (z1Valid) {
                updateSql.append(", up_z = ?");
                updateParams.add(z1);
            }
            if (z2Valid) {
                updateSql.append(", down_z = ?");
                updateParams.add(z2);
            }
            updateSql.append(" WHERE stcd = ? AND open_degree IS NOT NULL AND up_z IS NULL AND tm = ?");
            updateParams.add(stcd);
            updateParams.add(targetTm);
            int completed = jdbcTemplate.update(updateSql.toString(), updateParams.toArray());
            if (completed > 0) {
                log.info("riverInfo水位已补全 {} 条采集时间最近的开度行: stcd={}, tm={}, Z1={}, Z2={}",
                         completed, stcd, targetTm, z1Valid ? z1 : "null", z2Valid ? z2 : "null");
            }
        }

        // 2) 生成 gate_no=1 水位行（待补全缓存行，10 分钟内等开度补全，等不到即归档）
        // 去重：同 stcd+tm+gate_no=1 已存在则跳过（防止RabbitMQ重投）
        try {
            String checkSql = "SELECT COUNT(*) FROM " + GATE_TABLE + " WHERE stcd = ? AND tm = ? AND gate_no = '1'";
            int count = jdbcTemplate.queryForObject(checkSql, Integer.class, stcd, tm);
            if (count > 0) {
                log.debug("gate表水位行已存在, 跳过: stcd={}, tm={}", stcd, tm);
                return;
            }
        } catch (Exception e) {
            log.debug("gate表去重检查失败, 放行: {}", e.getMessage());
        }

        Set<String> gateCols = tableColumnsCache.getOrDefault("t_auto_hltgq_water_gate", Collections.emptySet());
        Map<String, Object> fm = new LinkedHashMap<>();
        fm.put("id",          IdGenerator.generate());
        fm.put("corp_code",   corpCode);
        fm.put("created_at",  now);
        fm.put("created_by",  "SYSTEM");
        fm.put("updated_at",  now);
        fm.put("updated_by",  "SYSTEM");
        if (gateCols.isEmpty() || gateCols.contains("site"))        fm.put("site",         siteId);
        if (gateCols.isEmpty() || gateCols.contains("device"))      fm.put("device",       device);
        if (gateCols.isEmpty() || gateCols.contains("stcd"))        fm.put("stcd",         stcd);
        if (gateCols.isEmpty() || gateCols.contains("gate_no"))     fm.put("gate_no",      "1");
        if (gateCols.isEmpty() || gateCols.contains("tm"))          fm.put("tm",           tm);
        if (gateCols.isEmpty() || gateCols.contains("date"))        fm.put("date",         tm);
        if (gateCols.isEmpty() || gateCols.contains("ctime"))       fm.put("ctime",        tm);
        if (gateCols.isEmpty() || gateCols.contains("status"))      fm.put("status",       "#1#");
        if (z1Valid && (gateCols.isEmpty() || gateCols.contains("up_z")))   fm.put("up_z",   z1);
        if (z2Valid && (gateCols.isEmpty() || gateCols.contains("down_z"))) fm.put("down_z", z2);
        // open_degree 留空：10 分钟窗口内等 gatesInfo 补全，等不到即归档（无开度）

        StringBuilder cols = new StringBuilder();
        StringBuilder phs = new StringBuilder();
        List<Object> vals = new ArrayList<>();
        for (Map.Entry<String, Object> e : fm.entrySet()) {
            if (cols.length() > 0) { cols.append(", "); phs.append(", "); }
            cols.append(e.getKey());
            phs.append("?");
            vals.add(e.getValue());
        }
        String sql = String.format("INSERT INTO %s (%s) VALUES (%s)",
                GATE_TABLE, cols.toString(), phs.toString());
        jdbcTemplate.update(sql, vals.toArray());
        log.info("riverInfo闸站水位行入库: stcd={}, gate_no=1, Z1={}, Z2={}", stcd,
                 z1Valid ? z1 : "null", z2Valid ? z2 : "null");
    }

    /**
     * gatesInfo 闸门开度路由：将 Gates1/2/3 → gate 表多行（闸孔级开度，gate_no=1/2/3）
     * 每闸孔独立设备，命名: {站点名}{闸孔号}#
     * 1号孔优先补全 10 分钟窗口内、采集时间(tm)与本报文最接近的一条待补全水位缓存行；
     * 各闸孔行按"读最近水位 + INSERT 一次成型"写入。
     * 行入库后仅允许在 10 分钟补全窗口内被 riverInfo 补水位，窗口外冻结归档不再改动。
     */
    private void insertGateFromGatesInfo(JsonNode entity, String siteId, String stcd) {
        Timestamp now = new Timestamp(System.currentTimeMillis());
        Set<String> gateCols = tableColumnsCache.getOrDefault("t_auto_hltgq_water_gate", Collections.emptySet());
        String siteName = getSiteName(siteId);

        // 使用报文 TM，兜底服务器时间
        Timestamp tm = extractTm(entity, now, stcd, "gatesInfo");

        // 取该站最新闸站水位（读 gate 表近 2h 记录，仅读不改），与开度一并写入本批次闸孔行
        double[] waterLevels = getLatestWaterLevels(stcd);

        int inserted = 0;
        for (int i = 1; i <= 10; i++) {
            String fieldName = "Gates" + i;
            if (!hasValue(entity, fieldName)) continue; // 跳过null字段，继续处理后续闸孔

            double openDegree = parseDoubleSafe(entity.get(fieldName));
            // 通讯异常哨兵值(文本FFFFFFFF/数值4294967295)不再跳过该闸孔，统一以
            // open_degree=-9991 入库表示设备通讯异常（展示层按 -9991 识别）；
            // 设备上报的 -999(设备不存在)保持原值入库，与 -9991 区分；
            // 其他非数值文本或越界值仍跳过，避免展示层出现离奇开度
            if (isCommErrorValue(entity, fieldName)) {
                openDegree = COMM_ERROR_INSERT_VALUE;
            } else if (openDegree == -999) {
                // 设备上报 -999(设备不存在)，保持原值入库
            } else if (Double.isNaN(openDegree)) {
                log.warn("gatesInfo 开度非数值, 跳过闸孔{}: stcd={}, value={}", i, stcd, entity.get(fieldName).asText());
                continue;
            } else if (openDegree < 0 || openDegree > MAX_OPEN_DEGREE) {
                log.warn("gatesInfo 开度异常, 跳过闸孔{}: stcd={}, open_degree={}", i, stcd, openDegree);
                continue;
            }

            // 1号孔优先补全 10 分钟窗口内待补全的水位缓存行（riverInfo 先到生成的 gate_no=1 行）。
            // 时间对齐：只补采集时间(tm)与开度报文最接近的一条，
            // 避免同一条开度被复制到窗口内多个采集时间的水位行上。
            if (i == 1) {
                try {
                    Timestamp windowStart = new Timestamp(now.getTime() - 600000L);
                    Timestamp windowEnd = new Timestamp(now.getTime() + 600000L);
                    List<Map<String, Object>> pendingRows = jdbcTemplate.queryForList(
                            "SELECT id, tm FROM " + GATE_TABLE +
                            " WHERE stcd = ? AND gate_no = '1' AND open_degree IS NULL AND up_z IS NOT NULL AND tm >= ? AND tm <= ?",
                            stcd, windowStart, windowEnd);
                    String targetId = null;
                    long bestDiff = Long.MAX_VALUE;
                    for (Map<String, Object> row : pendingRows) {
                        Timestamp rowTm = toDbTimestamp(row.get("tm"));
                        if (rowTm == null || row.get("id") == null) continue;
                        long diff = Math.abs(rowTm.getTime() - tm.getTime());
                        if (diff < bestDiff) {
                            bestDiff = diff;
                            targetId = String.valueOf(row.get("id"));
                        }
                    }
                    if (targetId != null) {
                        String completeSql = "UPDATE " + GATE_TABLE +
                                " SET open_degree = ?, updated_at = ?, updated_by = 'SYSTEM' WHERE id = ?";
                        int completed = jdbcTemplate.update(completeSql, openDegree, now, targetId);
                        if (completed > 0) {
                            log.info("gatesInfo已补全采集时间最近的水位缓存行: stcd={}, id={}", stcd, targetId);
                        }
                    } else {
                        // 窗口外兜底：开度迟到超10分钟时，按同采集时间(tm)对齐补全水位缓存行，
                        // 防止 1# 孔开度被去重键(stcd+tm+gate_no)挡住而永久丢失
                        List<Map<String, Object>> sameTmRows = jdbcTemplate.queryForList(
                                "SELECT id FROM " + GATE_TABLE +
                                " WHERE stcd = ? AND gate_no = '1' AND open_degree IS NULL AND up_z IS NOT NULL AND tm = ?",
                                stcd, tm);
                        if (!sameTmRows.isEmpty() && sameTmRows.get(0).get("id") != null) {
                            String sameTmId = String.valueOf(sameTmRows.get(0).get("id"));
                            String completeSql = "UPDATE " + GATE_TABLE +
                                    " SET open_degree = ?, updated_at = ?, updated_by = 'SYSTEM' WHERE id = ?";
                            int completed = jdbcTemplate.update(completeSql, openDegree, now, sameTmId);
                            if (completed > 0) {
                                log.warn("gatesInfo窗口外补全同tm水位缓存行(开度迟到): stcd={}, id={}, tm={}",
                                         stcd, sameTmId, tm);
                            }
                        }
                    }
                } catch (Exception e) {
                    log.debug("gatesInfo补全水位行失败, 放行: {}", e.getMessage());
                }
            }

            String deviceName = siteName + i + "#";
            String deviceId = lookupOrCreateDeviceByName(deviceName, siteId, "#4#");
            if (deviceId == null) {
                log.error("gatesInfo 设备缺失, 跳过闸孔{}: stcd={}, deviceName={}", i, stcd, deviceName);
                continue;
            }
            // 各闸孔设备(2#~N#)仅在开度路由出现，收到报文即标记在线
            markDeviceOnline(deviceId);
            // 开度告警：哨兵值-9991→设备异常；正常值→关闭设备异常告警并做#4#闸门阈值判定；
            // -999(设备不存在)保持原值入库，不告警不判定
            String gateMetric = "闸孔" + i;
            if (openDegree == COMM_ERROR_INSERT_VALUE) {
                alertService.reportDeviceError(siteId, deviceId, siteName, gateMetric, tm);
            } else if (openDegree >= 0) {
                alertService.closeDeviceError(siteId, deviceId, siteName, gateMetric);
                // zb 传空串=通用指标行
                alertService.evaluateThreshold(siteId, deviceId, AlertService.TYPE_GATE,
                        siteName, gateMetric, "", openDegree, tm);
            }

            // 去重：相同 stcd+tm+gate_no 已存在则跳过（防止RabbitMQ重投）
            try {
                String checkSql = "SELECT COUNT(*) FROM " + GATE_TABLE + " WHERE stcd = ? AND tm = ? AND gate_no = ?";
                int count = jdbcTemplate.queryForObject(checkSql, Integer.class, stcd, tm, String.valueOf(i));
                if (count > 0) {
                    log.debug("gate表重复, 跳过闸孔{}: stcd={}, tm={}", i, stcd, tm);
                    continue;
                }
            } catch (Exception e) {
                log.debug("gate表去重检查失败, 放行: {}", e.getMessage());
            }

            Map<String, Object> fm = new LinkedHashMap<>();
            fm.put("id",          IdGenerator.generate());
            fm.put("corp_code",   corpCode);
            fm.put("created_at",  now);
            fm.put("created_by",  "SYSTEM");
            fm.put("updated_at",  now);
            fm.put("updated_by",  "SYSTEM");
            if (gateCols.isEmpty() || gateCols.contains("site"))        fm.put("site",         siteId);
            if (gateCols.isEmpty() || gateCols.contains("device"))      fm.put("device",       deviceId);
            if (gateCols.isEmpty() || gateCols.contains("stcd"))        fm.put("stcd",         stcd);
            if (gateCols.isEmpty() || gateCols.contains("gate_no"))     fm.put("gate_no",      String.valueOf(i));
            if (gateCols.isEmpty() || gateCols.contains("tm"))          fm.put("tm",           tm);
            if (gateCols.isEmpty() || gateCols.contains("date"))        fm.put("date",         tm);
            if (gateCols.isEmpty() || gateCols.contains("ctime"))       fm.put("ctime",        tm);
            if (gateCols.isEmpty() || gateCols.contains("status"))      fm.put("status",       "#1#");
            if (gateCols.isEmpty() || gateCols.contains("open_degree")) fm.put("open_degree",  openDegree);
            if (waterLevels[0] >= 0 && (gateCols.isEmpty() || gateCols.contains("up_z")))   fm.put("up_z",   waterLevels[0]);
            if (waterLevels[1] >= 0 && (gateCols.isEmpty() || gateCols.contains("down_z"))) fm.put("down_z", waterLevels[1]);

            StringBuilder cols = new StringBuilder();
            StringBuilder phs = new StringBuilder();
            List<Object> vals = new ArrayList<>();
            for (Map.Entry<String, Object> e : fm.entrySet()) {
                if (cols.length() > 0) { cols.append(", "); phs.append(", "); }
                cols.append(e.getKey());
                phs.append("?");
                vals.add(e.getValue());
            }

            String sql = String.format("INSERT INTO %s (%s) VALUES (%s)",
                    GATE_TABLE, cols.toString(), phs.toString());
            jdbcTemplate.update(sql, vals.toArray());
            inserted++;
        }

        // 刷新 stcdDeviceCache 指向正确的首闸孔设备（覆盖 epjutj=NULL 时可能创建的"待接入"设备）
        if (inserted > 0) {
            String gate1DeviceName = siteName + "1#";
            String gate1DeviceId = findExistingDevice(gate1DeviceName);
            if (gate1DeviceId != null) {
                String old = stcdDeviceCache.put(stcd, gate1DeviceId);
                if (old != null && !old.equals(gate1DeviceId)) {
                    log.info("已纠正stcd设备缓存: stcd={}, 旧设备={}, 新设备={}", stcd, old, gate1DeviceId);
                }
                // 清理无数据的孤儿"待接入"设备
                cleanupOrphanDevice(siteName + "待接入#", siteId, gate1DeviceId);
            }
        }

        if (inserted > 0) {
            log.info("gatesInfo闸门开度入库成功: stcd={}, 闸孔数={}, table={}", stcd, inserted, GATE_TABLE);
        } else {
            log.info("gatesInfo闸门开度重复/无效, 本次未入库: stcd={}, table={}", stcd, GATE_TABLE);
        }
    }

    /**
     * 计算1h水位涨幅（cm）：当前Z - 1小时前Z，写入 water_level_rise1h 字段。
     * 减法按十进制精确计算(94.10−94.02=0.08)，不做截断/舍入——
     * 两值均为十进制2位，差即数学真值；截断浮点近似差(0.0799…被截成0.07)会系统性丢失1cm
     */
    private void computeWaterLevelRise1h(Map<String, Object> fieldMap, String stcd, Set<String> validColumns) {
        if (!isValidColumn(validColumns, "water_level_rise1h")) return;

        Object zObj = fieldMap.get("z");
        // convertValue 对文本数值返回 String，必须用 toDbDouble 统一解析，否则涨幅永远不计算
        Double zVal = toDbDouble(zObj);
        // 守卫：当前水位无效(缺失/≤0/通讯异常-9991/设备不存在-999)时不计算涨幅，z本身照常入库
        if (zVal == null || zVal <= 0) return;

        String device = fieldMap.containsKey("device") ? (String) fieldMap.get("device") : null;
        // 查询基准用本行测量时间tm：历史补传行的"1h涨幅"应相对其自身时间轴，
        // 若用系统当前时间会把跨月水位差误标为1h涨幅
        Timestamp baseTm = toDbTimestamp(fieldMap.get("tm"));
        if (baseTm == null) return;
        Timestamp oneHourAgo = new Timestamp(baseTm.getTime() - 3600000);
        Timestamp twoHoursAgo = new Timestamp(baseTm.getTime() - 7200000);
        try {
            List<Double> results;
            if (device != null) {
                String sql = "SELECT z FROM " + SCHEMA + "t_auto_hltgq_water_river_info " +
                             "WHERE stcd = ? AND device = ? AND z IS NOT NULL AND tm >= ? AND tm <= ? " +
                             "ORDER BY tm DESC LIMIT 1";
                results = jdbcTemplate.queryForList(sql, Double.class, stcd, device, twoHoursAgo, oneHourAgo);
            } else {
                String sql = "SELECT z FROM " + SCHEMA + "t_auto_hltgq_water_river_info " +
                             "WHERE stcd = ? AND z IS NOT NULL AND tm >= ? AND tm <= ? " +
                             "ORDER BY tm DESC LIMIT 1";
                results = jdbcTemplate.queryForList(sql, Double.class, stcd, twoHoursAgo, oneHourAgo);
            }
            if (results != null && !results.isEmpty() && results.get(0) != null) {
                double prevZ = results.get(0);
                // 守卫：历史水位异常(存量42亿/越界)时不计算涨幅，避免写入离奇涨幅
                if (!isValidWaterLevelValue(prevZ)) {
                    log.warn("1h涨幅计算跳过, 历史水位异常: stcd={}, prevZ={}", stcd, prevZ);
                    return;
                }
                double rise = subtractDecimal(zVal, prevZ);
                // 守卫：涨幅超物理上限视为水位跳变异常，不写入（z本身照常入库）
                if (Math.abs(rise) > MAX_HOURLY_RISE) {
                    log.warn("1h水位涨幅超物理上限, 不写入: stcd={}, rise={}", stcd, rise);
                    return;
                }
                fieldMap.put("water_level_rise1h", rise);
            }
        } catch (Exception e) {
            log.debug("计算1h水位涨幅失败, stcd={}: {}", stcd, e.getMessage());
        }
    }

    /**
     * 计算时段降雨量（mm）：rainfall1h/3h/6h = 当前DYP − N小时前DYP
     * <p>
     * DYP 是 RTU 安装以来的累计值，永不重置，差值即为时段降雨量。
     * 当前DYP 取入库值 fieldMap["dyp"]（含坝上站灌数入库补偿，见 applyRainDypCompensation），
     * 保证时段降雨与库内 dyp 同口径；历史DYP仍读库内值（同样已是补偿后口径）。
     * 减法按十进制精确计算，不做截断/舍入（截断浮点近似差会系统性丢失0.01mm）。
     * DRP 每日 8:00 重置，不用于计算。
     */
    private void computeRainfall(Map<String, Object> fieldMap, JsonNode entity, String stcd, Set<String> validColumns) {
        if (!hasValue(entity, "DYP")) return;
        // 守卫：DYP为通讯异常哨兵值(入库-9991)时不计算时段降雨，避免离奇差值
        if (isCommErrorValue(entity, "DYP")) return;
        Double currentDypValue = toDbDouble(fieldMap.get("dyp"));
        if (currentDypValue == null) return;
        double currentDyp = currentDypValue;

        String device = fieldMap.containsKey("device") ? (String) fieldMap.get("device") : null;

        // 查询基准用本行测量时间tm（与1h涨幅一致，历史补传行按自身时间轴计算时段降雨）
        Timestamp baseTm = toDbTimestamp(fieldMap.get("tm"));
        if (baseTm == null) return;

        if (isValidColumn(validColumns, "rainfall1h")) {
            Double prev = queryPreviousDyp(stcd, device, 3600000, baseTm);
            if (prev != null) {
                double diff = subtractDecimal(currentDyp, prev);
                if (diff >= 0) {
                    // 守卫：时段降雨超物理上限视为DYP跳变异常，不写入（dyp本身照常入库）
                    if (diff > MAX_RAINFALL_1H) {
                        log.warn("rainfall1h超物理上限, 不写入: stcd={}, diff={}", stcd, diff);
                    } else {
                        fieldMap.put("rainfall1h", diff);
                    }
                } else {
                    log.debug("rainfall1h计算异常(DYP回退), stcd={}, currentDyp={}, prevDyp={}, diff={}", stcd, currentDyp, prev, diff);
                }
            }
        }
        if (isValidColumn(validColumns, "rainfall3h")) {
            Double prev = queryPreviousDyp(stcd, device, 3 * 3600000, baseTm);
            if (prev != null) {
                double diff = subtractDecimal(currentDyp, prev);
                if (diff >= 0) {
                    if (diff > MAX_RAINFALL_3H) {
                        log.warn("rainfall3h超物理上限, 不写入: stcd={}, diff={}", stcd, diff);
                    } else {
                        fieldMap.put("rainfall3h", diff);
                    }
                } else {
                    log.debug("rainfall3h计算异常(DYP回退), stcd={}, currentDyp={}, prevDyp={}, diff={}", stcd, currentDyp, prev, diff);
                }
            }
        }
        if (isValidColumn(validColumns, "rainfall6h")) {
            Double prev = queryPreviousDyp(stcd, device, 6 * 3600000, baseTm);
            if (prev != null) {
                double diff = subtractDecimal(currentDyp, prev);
                if (diff >= 0) {
                    if (diff > MAX_RAINFALL_6H) {
                        log.warn("rainfall6h超物理上限, 不写入: stcd={}, diff={}", stcd, diff);
                    } else {
                        fieldMap.put("rainfall6h", diff);
                    }
                } else {
                    log.debug("rainfall6h计算异常(DYP回退), stcd={}, currentDyp={}, prevDyp={}, diff={}", stcd, currentDyp, prev, diff);
                }
            }
        }
    }

    /**
     * 启动预热补偿配置缓存（三层 fail-safe 与预置自检同步执行）。
     * 平台侧建表前的冷启动失败属预期（WARN 日志 + 出厂兜底生效），不阻塞应用启动。
     */
    @PostConstruct
    public void initRainAdjustCache() {
        loadRainAdjustCache();
    }

    /**
     * 读取雨量补偿配置缓存（5 分钟 TTL，三层 fail-safe，详见 监测数据删除.md §4.1）：
     * ①配置表缓存：成功读到空集=无补偿（正常业务结果，如业主已停用/删除全部配置），按空集缓存；
     * ②最近成功值：仅当本次读取抛异常且曾成功读过时，沿用内存中上次成功结果 + WARN；
     * ③返回 null：仅当"从未成功读过且本次失败"（冷启动+配置表不可用），由调用方回退出厂兜底，
     *   防止配置表不可用期间坝上站裸奔入库 +34 脏数据；已成功读过空集的进程绝不回退③。
     * 失败同样刷新读取时刻（5 分钟退避），避免每条报文都重试查库+打日志。
     */
    private Map<String, Double> loadRainAdjustCache() {
        if (System.currentTimeMillis() - rainAdjustLoadedAt < RAIN_ADJUST_TTL_MS) {
            return rainAdjustCache;
        }
        synchronized (rainAdjustLock) {
            long now = System.currentTimeMillis();
            if (now - rainAdjustLoadedAt < RAIN_ADJUST_TTL_MS) {
                return rainAdjustCache;
            }
            try {
                String sql = "SELECT device, offset_value FROM " + SCHEMA + "t_auto_hltgq_water_rain_adjust " +
                        "WHERE enabled = true";
                List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql);
                Map<String, Double> loaded = new HashMap<>();
                for (Map<String, Object> row : rows) {
                    Object device = row.get("device");
                    Double offset = toDbDouble(row.get("offset_value"));
                    if (device != null && offset != null) {
                        loaded.put(device.toString(), offset);
                    }
                }
                rainAdjustCache = Collections.unmodifiableMap(loaded);
                rainAdjustLoadedAt = now;
                log.info("雨量补偿配置已加载: {} 条(enabled=true)", loaded.size());
                // 预置自检（R16/R27）：防"成功读空=无补偿"把预置 INSERT 遗漏静默成坝上站裸奔
                selfCheckDefaultRainStations();
                return rainAdjustCache;
            } catch (Exception e) {
                rainAdjustLoadedAt = now; // 失败退避：5 分钟内不再重试
                if (rainAdjustCache != null) {
                    log.warn("雨量补偿配置读取失败, 沿用最近成功值({}条): {}", rainAdjustCache.size(), e.getMessage());
                    return rainAdjustCache;
                }
                log.warn("雨量补偿配置读取失败且从未成功加载, 启用出厂兜底(坝上站-34): {}", e.getMessage());
                return null;
            }
        }
    }

    /**
     * 预置自检：对出厂兜底默认站逐一检查补偿配置表中是否存在记录（不看 enabled——
     * 有记录但停用属正常业务态不告警），无任何记录说明预置 INSERT 可能遗漏/被误删，WARN 提醒核查。
     */
    private void selfCheckDefaultRainStations() {
        try {
            List<String> existing = jdbcTemplate.queryForList(
                    "SELECT stcd FROM " + SCHEMA + "t_auto_hltgq_water_rain_adjust", String.class);
            for (String stcd : DEFAULT_RAIN_DYP_COMPENSATION.keySet()) {
                if (!existing.contains(stcd)) {
                    log.warn("预置自检: 出厂默认站点在补偿配置表中无任何记录(疑似预置INSERT遗漏, 该站将无补偿入库): stcd={}", stcd);
                }
            }
        } catch (Exception e) {
            log.warn("补偿配置预置自检失败(不影响主流程): {}", e.getMessage());
        }
    }

    /**
     * 解析本次入库应使用的雨量补偿值（三层 fail-safe，详见 监测数据删除.md §4.1）：
     * 正常路径按 device 匹配补偿缓存（site/device 为两条链路共有锚点，MQTT 链路无 stcd 也能命中）；
     * 仅"从未成功读取过且本次读取失败"时按 stcd 回退出厂兜底。
     */
    private Double resolveRainCompensationOffset(String stcd, Map<String, Object> fieldMap) {
        Map<String, Double> cache = loadRainAdjustCache();
        if (cache == null) {
            return DEFAULT_RAIN_DYP_COMPENSATION.get(stcd);
        }
        Object device = fieldMap.get("device");
        return device != null ? cache.get(device.toString()) : null;
    }

    /**
     * 累计雨量入库补偿（配置表优先·三层 fail-safe，见 监测数据删除.md §4.1）：
     * 对配置了补偿值的设备，入库前将 DYP 叠加补偿值（坝上站灌数 +34 → 偏移 -34）后写回
     * fieldMap["dyp"]（入库值）；时段降雨与核心指标均从 fieldMap 取值，自动同口径。
     * 补偿来源：配置表缓存(device 匹配) → 最近成功值 → 出厂兜底(stcd 匹配)。
     * 保护：补偿后 ≤0 判定为设备已复位/偏移变化，跳过补偿保留原值并告警（需人工核查并调整配置）。
     */
    private void applyRainDypCompensation(String stcd, JsonNode entity, Map<String, Object> fieldMap) {
        Double offset = resolveRainCompensationOffset(stcd, fieldMap);
        if (offset == null) return;
        // 哨兵值(FFFFFFFF→-9991)与缺失值不参与补偿
        if (!hasValue(entity, "DYP") || isCommErrorValue(entity, "DYP")) return;
        Double dyp = toDbDouble(fieldMap.get("dyp"));
        if (dyp == null) return;
        // 十进制精确叠加，避免二进制浮点引入表示长尾
        double adjusted = addDecimal(dyp, offset);
        if (adjusted <= 0) {
            log.warn("雨量入库补偿未应用(补偿后≤0, 疑似设备已复位, 请核查并调整配置表补偿值): stcd={}, dyp={}, offset={}",
                    stcd, dyp, offset);
            return;
        }
        fieldMap.put("dyp", adjusted);
        log.info("雨量入库补偿已应用: stcd={}, dyp {} -> {} (offset={})", stcd, dyp, adjusted, offset);
    }

    /**
     * 计算站点四级累计流量(服务端梯形积分)：timetf时段 / tf日 / ytf年 / ttf总，单位 m³。
     * 查 wt_nfo 该站最近一行(RabbitMQ行，stcd匹配)，时段增量 delta = (lastQ + q) / 2 × Δt(Δt = 本行tm - 上行tm)。
     * 日累计：同天继承 lastTf + delta，跨天/首行从 delta 起算；
     * 年累计：同年继承 lastYtf + delta，跨年/首行从 delta 起算；
     * 总累计：永远继承 lastTtf + delta。
     * 改造前的旧行 tf 是设备累计(不可信)且无 ytf，以 lastYtf==null 判定旧行 → tf 不继承；
     * 间隔超2h视为数据断层(断报/停机)，delta=0 不积分防止累计虚增；
     * 1~1.5h属正常区间抖动静默积分，1.5~2h缺批容忍并积分(近似值)但WARN提醒排查；乱序补传(Δt<0)同样不积分；
     * Q为通讯异常哨兵值(-9991)时不积分(累计列继承上值保持平顶)。
     */
    private void computeWtAccumulations(Map<String, Object> fieldMap, String stcd, Set<String> validColumns) {
        Double q = toDbDouble(fieldMap.get("q"));
        Timestamp tm = toDbTimestamp(fieldMap.get("tm"));
        if (q == null || tm == null) {
            return;
        }

        double timetf = 0, tf = 0, ytf = 0, ttf = 0;
        try {
            Timestamp dayStart = Timestamp.valueOf(tm.toLocalDateTime().toLocalDate().atStartOfDay());
            Timestamp yearStart = Timestamp.valueOf(tm.toLocalDateTime().toLocalDate().withDayOfYear(1).atStartOfDay());

            Timestamp lastTm = null;
            Double lastQ = null;
            Double lastTf = null;
            Double lastYtf = null;
            Double lastTtf = null;
            String sql = "SELECT tm, q, tf, ytf, ttf FROM " + SCHEMA + "t_auto_hltgq_water_wt_nfo" +
                    " WHERE stcd = ? AND tm < ? ORDER BY tm DESC LIMIT 1";
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql, stcd, tm);
            if (rows != null && !rows.isEmpty()) {
                Map<String, Object> row = rows.get(0);
                lastTm = toDbTimestamp(row.get("tm"));
                lastQ = toDbDouble(row.get("q"));
                lastTf = toDbDouble(row.get("tf"));
                lastYtf = toDbDouble(row.get("ytf"));
                lastTtf = toDbDouble(row.get("ttf"));
            }

            double delta = 0;
            if (q >= 0 && lastTm != null && lastQ != null && lastQ >= 0) {
                long dtMs = tm.getTime() - lastTm.getTime();
                double dtSec = dtMs / 1000.0;
                if (dtMs < 0) {
                    log.warn("wtInfo流量积分时间倒挂(补传乱序), 该段不积分: stcd={}, 间隔={}s", stcd, dtSec);
                } else if (dtSec > 7200) {
                    log.warn("wtInfo流量积分间隔超2h(断报/停机), 该段不积分: stcd={}, 间隔={}s", stcd, dtSec);
                } else {
                    // 站点上报周期不固定(实测10min/20min/1h)，间隔≤1.5h(5400s)静默积分；超过才视为疑似缺报
                    if (dtSec > 5400) {
                        log.warn("wtInfo流量积分间隔超1.5h(疑似缺报), 积分为近似值: stcd={}, 间隔={}s", stcd, dtSec);
                    }
                    delta = (lastQ + q) / 2.0 * dtSec;
                }
            }
            // 首行/上行无效/Q异常：delta=0，各级累计从0起算

            timetf = delta;
            boolean sameDay = lastTm != null && lastTm.getTime() >= dayStart.getTime();
            boolean sameYear = lastTm != null && lastTm.getTime() >= yearStart.getTime();
            // tf继承要求 lastYtf!=null：改造前旧行 tf 是设备累计(不可信)，只有改造后新行之间才继承日累计
            tf = (sameDay && lastTf != null && lastYtf != null) ? lastTf + delta : delta;
            ytf = (sameYear && lastYtf != null) ? lastYtf + delta : delta;
            ttf = (lastTtf != null) ? lastTtf + delta : delta;
        } catch (Exception e) {
            log.warn("wtInfo计算累计流量失败, 累计列不入库: stcd={}, {}", stcd, e.getMessage());
            return;
        }
        if (isValidColumn(validColumns, "timetf")) fieldMap.put("timetf", timetf);
        if (isValidColumn(validColumns, "tf")) fieldMap.put("tf", tf);
        if (isValidColumn(validColumns, "ytf")) fieldMap.put("ytf", ytf);
        if (isValidColumn(validColumns, "ttf")) fieldMap.put("ttf", ttf);
    }

    /** 查询基准时间前 intervalMs 窗口内的DYP累计值（DYP永不重置，差值始终≥0）；基准=本行测量时间tm */
    private Double queryPreviousDyp(String stcd, String device, long intervalMs, Timestamp baseTm) {
        long lowerBoundMs = intervalMs * 2;
        Timestamp from = new Timestamp(baseTm.getTime() - lowerBoundMs);
        Timestamp to   = new Timestamp(baseTm.getTime() - intervalMs);
        // 软删过滤（§4.2）：deleted 列存在才拼接（软删行不参与前值窗口），缺失自动降级不过滤
        String softDel = isSoftDeleteFilterEnabled() ? " AND deleted IS NOT TRUE" : "";
        try {
            List<Double> results;
            if (device != null) {
                String sql = "SELECT dyp FROM " + SCHEMA + "t_auto_hltgq_water_rain_info " +
                             "WHERE stcd = ? AND device = ? AND dyp IS NOT NULL AND tm >= ? AND tm <= ?" +
                             softDel + " " +
                             "ORDER BY tm DESC LIMIT 1";
                results = jdbcTemplate.queryForList(sql, Double.class, stcd, device, from, to);
            } else {
                String sql = "SELECT dyp FROM " + SCHEMA + "t_auto_hltgq_water_rain_info " +
                             "WHERE stcd = ? AND dyp IS NOT NULL AND tm >= ? AND tm <= ?" +
                             softDel + " " +
                             "ORDER BY tm DESC LIMIT 1";
                results = jdbcTemplate.queryForList(sql, Double.class, stcd, from, to);
            }
            if (results != null && !results.isEmpty() && results.get(0) != null) {
                double prev = results.get(0);
                // 守卫：历史DYP异常(存量0/负值/42亿哨兵值)时不参与差值计算，避免离奇降雨量
                if (prev > 0 && prev != SENSOR_COMM_ERR) {
                    return prev;
                }
                log.warn("历史DYP异常, 不参与降雨量计算: stcd={}, prevDyp={}", stcd, prev);
            }
        } catch (Exception e) {
            log.debug("查询历史DYP失败, stcd={}: {}", stcd, e.getMessage());
        }
        return null;
    }

    /** 十进制精确加法：报文水位 + 基准高程按十进制值精确相加(1.87+40.72=42.59)，
     *  不做任何舍入；避免二进制浮点加法引入表示长尾(42.589999999999996)。
     *  BigDecimal.valueOf 取 double 的最短十进制表示(1.87→"1.87")，求和结果为数学真值 */
    private static double addDecimal(double a, double b) {
        return BigDecimal.valueOf(a).add(BigDecimal.valueOf(b)).doubleValue();
    }

    /** 十进制精确减法：两个十进制值精确相减(94.10−94.02=0.08)，结果仍是精确十进制，
     *  不做任何截断/舍入；避免截断浮点近似差(0.07999…被截成0.07)系统性丢失1cm。
     *  BigDecimal.valueOf 取 double 的最短十进制表示(94.1→"94.1")，差值无精度损失 */
    private static double subtractDecimal(double a, double b) {
        return BigDecimal.valueOf(a).subtract(BigDecimal.valueOf(b)).doubleValue();
    }

    /** 核心指标文本列展示值：按十进制值四舍五入固定2位小数（42.589999999999996 → "42.59"、0 → "0.00"），供 ccnhtm1/ijzsby1 使用。
     *  不能先截断：42.589999999999996 只是 42.59 的浮点形态，截断会把浮点尾差放大成 1cm 级显示偏差(42.58) */
    private static String format2(double v) {
        return String.format(Locale.US, "%.2f", v);
    }

    /**
     * 判断 entity 中指定字段是否有有效值（非 null、非 NullNode）
     */
    private boolean hasValue(JsonNode entity, String fieldName) {
        if (!entity.has(fieldName)) {
            return false;
        }
        JsonNode node = entity.get(fieldName);
        return node != null && !node.isNull();
    }

    /**
     * 安全解析数值节点：非数值文本(如FFFFFFFF)返回NaN，表示传感器通讯异常
     */
    private double parseDoubleSafe(JsonNode node) {
        try {
            return node.isTextual() ? Double.parseDouble(node.asText()) : node.asDouble();
        } catch (NumberFormatException e) {
            return Double.NaN;
        }
    }

    /**
     * 将JsonNode值转为Java对象。
     * 通讯异常哨兵值统一归一化：文本"FFFFFFFF"/数值4294967295 → -9991(设备通讯异常)，
     * 全类型报文通用——异常值也入库(-9991)，展示层按 -9991 识别设备异常；
     * 设备上报的 -999(设备不存在)保持原值入库，与 -9991 区分。
     */
    private Object convertValue(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isTextual()) {
            String text = node.asText();
            if (isCommErrorText(text)) {
                return "-9991";
            }
            return text;
        }
        if (node.isInt()) {
            return node.asInt();
        }
        if (node.isLong()) {
            long v = node.asLong();
            if (v == (long) SENSOR_COMM_ERR) {
                return COMM_ERROR_INSERT_VALUE;
            }
            return v;
        }
        if (node.isDouble() || node.isFloat()) {
            double d = node.asDouble();
            if (d == SENSOR_COMM_ERR) {
                return COMM_ERROR_INSERT_VALUE;
            }
            return d;
        }
        if (node.isBoolean()) {
            return node.asBoolean();
        }
        return node.asText();
    }

    /**
     * 判断字段值是否为设备通讯异常哨兵值（文本"FFFFFFFF"/数值4294967295）。
     * 哨兵值不再拦截丢弃，统一以 -9991 入库表示设备通讯异常，全类型报文/设备通用；
     * 与设备上报的 -999(设备不存在)区分。
     */
    private boolean isCommErrorValue(JsonNode entity, String field) {
        if (!hasValue(entity, field)) return false;
        JsonNode node = entity.get(field);
        if (node.isTextual()) {
            return isCommErrorText(node.asText());
        }
        return node.isNumber() && node.asDouble() == SENSOR_COMM_ERR;
    }

    /** 文本形式的通讯异常哨兵值判断（十六进制FFFFFFFF或十进制4294967295） */
    private static boolean isCommErrorText(String text) {
        if (text == null) return false;
        String t = text.trim();
        return "FFFFFFFF".equalsIgnoreCase(t)
                || "FFFFFFFFFFFFFFFF".equalsIgnoreCase(t)
                || "4294967295".equals(t);
    }

    // ======================== Gate 辅助方法 ========================

    /** 从 entity 中提取测量时间 TM，解析失败或时间异常则用兜底时间；tag 用于区分业务报文与平台转发时间 */
    private Timestamp extractTm(JsonNode entity, Timestamp fallback, String stcd, String tag) {
        if (!hasValue(entity, "TM")) return fallback;
        try {
            Timestamp ts;
            JsonNode tmNode = entity.get("TM");
            if (tmNode.isNumber()) {
                long epochMs = tmNode.asLong();
                // 防御：秒级时间戳(10位)按毫秒解析会变成1970年，统一转毫秒；0/负值视为无效
                if (epochMs <= 0) return fallback;
                if (epochMs < 100_000_000_000L) {
                    epochMs *= 1000L;
                }
                ts = new Timestamp(epochMs);
            } else {
                // ISO 8601 "yyyy-MM-ddTHH:mm:ss" → 替换 T 为空格，兼容 Timestamp.valueOf()
                ts = Timestamp.valueOf(tmNode.asText().replace('T', ' '));
            }
            // 时间合理性守卫：
            // 早于2000年(1970解析错误)、超前服务器时间2h(设备时钟快) → 服务器时间兜底。
            // 滞后按TM停滞检测区分（同stcd+tag维度）：与本tag最近业务TM相同 → 设备时钟停摆(TM恒停不前进)，
            // 兜底服务器时间避免同批报文tm相同触发stcd+tm去重碰撞丢数据(9000000006站事故)；
            // TM随时间变化 → RTU断网恢复后的历史补传或延迟上报，保留原TM入库，
            // 若兜底成当前时间会把历史数据错标时间并污染当天流量积分。
            if (ts.getTime() < TM_MIN_EPOCH_MS
                    || ts.getTime() > fallback.getTime() + TM_MAX_AHEAD_MS) {
                String tmText = entity.get("TM").asText();
                // 0001-01-01是设备无时钟时上游转发的固定默认值(如3206400004/0005站)，
                // 每2~5分钟一条属常态而非异常，WARN仅为日志噪音，降为debug；
                // 其余早于2000年的值(1970解析错误等)与超前2h仍保持WARN告警
                if (tmText.startsWith("0001-01-01")) {
                    log.debug("TM时间戳异常(设备无时钟0001-01-01), 使用服务器时间: stcd={}, tag={}",
                              stcd, tag);
                } else {
                    log.warn("TM时间戳异常(早于2000年/超前2h), 使用服务器时间: TM={}", tmText);
                }
                return fallback;
            }
            // 停滞检测按 stcd+tag 维度：同批次多个tag携带同一测量时刻TM是正常快照(volInfo先到写入last，
            // 若按stcd维度比较会把wtInfo/riverInfo/rainInfo误判为停摆，补传历史数据被错标服务器时间)
            String bizKey = (stcd != null && !"msgInfo".equals(tag)) ? stcd + "|" + tag : null;
            if (ts.getTime() < fallback.getTime() - TM_MAX_BEHIND_MS) {
                Timestamp last = bizKey != null ? lastBizTmByStcd.get(bizKey) : null;
                if (last != null && last.equals(ts)) {
                    log.warn("TM停滞疑似时钟停摆, 使用服务器时间: stcd={}, tag={}, TM={}",
                             stcd, tag, entity.get("TM").asText());
                    return fallback;
                }
                log.debug("滞后数据保留原TM入库(延迟上报/历史补传): stcd={}, tag={}, TM={}",
                          stcd, tag, entity.get("TM").asText());
            }
            // 记录本tag最近业务测量时间供TM停滞检测（msgInfo的TM是平台转发时间，不参与）
            if (bizKey != null) {
                lastBizTmByStcd.put(bizKey, ts);
            }
            return ts;
        } catch (Exception e) {
            log.debug("无法解析TM字段, 使用兜底时间: {}", entity.get("TM"));
            return fallback;
        }
    }

    /**
     * 水质类报文(pcpInfo/nmIspInfo)无 TM 字段，以 SPT(采样时间)作为业务时间入库。
     * SPT 格式 "yyyy-MM-ddTHH:mm:ss"(可能带时区后缀)；解析失败或时间异常
     * (早于2000年/超前服务器2h)用服务器时间兜底。
     */
    private Timestamp extractTmFromSpt(JsonNode entity, Timestamp fallback, String stcd, String tag) {
        if (!hasValue(entity, "SPT")) return fallback;
        try {
            String spt = entity.get("SPT").asText().trim().replace('T', ' ');
            // 截掉可能携带的时区后缀(+08:00等)，Timestamp.valueOf 只认 "yyyy-MM-dd HH:mm:ss[.fff]"
            int tzIdx = spt.indexOf('+');
            if (tzIdx > 0) spt = spt.substring(0, tzIdx).trim();
            Timestamp ts = Timestamp.valueOf(spt);
            if (ts.getTime() < TM_MIN_EPOCH_MS || ts.getTime() > fallback.getTime() + TM_MAX_AHEAD_MS) {
                log.warn("SPT采样时间异常(早于2000年/超前2h), 使用服务器时间: stcd={}, tag={}, SPT={}",
                        stcd, tag, entity.get("SPT").asText());
                return fallback;
            }
            return ts;
        } catch (Exception e) {
            log.debug("无法解析SPT字段, 使用兜底时间: stcd={}, tag={}, SPT={}", stcd, tag, entity.get("SPT"));
            return fallback;
        }
    }

    /**
     * 取 stcd 最新闸站水位（仅读 gate 表，不改库）：
     * 查近 2 小时内最近一条带 up_z 的闸孔行（含水位缓存行和完整行）。
     * 只读历史数据，不产生任何等待、缓存或滞留。返回 {upZ, downZ}，缺失为 -1。
     */
    private double[] getLatestWaterLevels(String stcd) {
        try {
            Timestamp window = new Timestamp(System.currentTimeMillis() - 7200000L);
            String selectSql = "SELECT up_z, down_z FROM " + GATE_TABLE +
                    " WHERE stcd = ? AND up_z IS NOT NULL AND tm >= ? ORDER BY tm DESC LIMIT 1";
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(selectSql, stcd, window);
            if (!rows.isEmpty()) {
                Map<String, Object> row = rows.get(0);
                Double up = toDbDouble(row.get("up_z"));
                Double down = toDbDouble(row.get("down_z"));
                // 守卫：存量异常水位(42亿哨兵值/越界)不得传播到新开度行，无效视为缺失
                double upZ = (up != null && isValidWaterLevelValue(up)) ? up : -1;
                double downZ = (down != null && isValidWaterLevelValue(down)) ? down : -1;
                return new double[]{upZ, downZ};
            }
        } catch (Exception e) {
            log.warn("查询gate表最近闸站水位失败, stcd={}: {}", stcd, e.getMessage());
        }
        return new double[]{-1, -1};
    }

    /**
     * 水位类数值合理性校验（>0 且 ≤MAX_WATER_LEVEL，排除通讯异常哨兵值）；
     * 供历史水位读回（涨幅计算、开度行继承水位）与存量异常值防传播使用。
     */
    private static boolean isValidWaterLevelValue(double v) {
        return v > 0 && v <= MAX_WATER_LEVEL && v != SENSOR_COMM_ERR;
    }

    /** Object → Double（兼容 Number 与文本），转换失败返回 null */
    private Double toDbDouble(Object value) {
        if (value == null) return null;
        if (value instanceof Number) return ((Number) value).doubleValue();
        try {
            return Double.parseDouble(String.valueOf(value));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** 从候选采集时间集合中选与目标时间差最小者；无候选返回 null */
    private Timestamp nearestTm(List<Timestamp> candidates, Timestamp target) {
        Timestamp best = null;
        long bestDiff = Long.MAX_VALUE;
        for (Timestamp c : candidates) {
            if (c == null) continue;
            long diff = Math.abs(c.getTime() - target.getTime());
            if (diff < bestDiff) {
                bestDiff = diff;
                best = c;
            }
        }
        return best;
    }

    /** Object → Timestamp（兼容 Timestamp/Date/文本），转换失败返回 null */
    private Timestamp toDbTimestamp(Object value) {
        if (value == null) return null;
        if (value instanceof Timestamp) return (Timestamp) value;
        if (value instanceof java.util.Date) return new Timestamp(((java.util.Date) value).getTime());
        try {
            return Timestamp.valueOf(String.valueOf(value));
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * 存量清理：每小时删除超过 1 小时的 gate_no=0 水位占位行。
     * 当前 riverInfo 闸站水位(Z1/Z2)直接写 gate 表 gate_no=1 水位行，
     * gatesInfo 开度经 10 分钟补全窗口与水位同行合并，占位行已从根上杜绝产生，
     * 本任务仅用于清理改造前遗留的历史占位行。
     */
    @Scheduled(fixedRate = 3600000)
    public void cleanupStaleGatePlaceholders() {
        try {
            Timestamp staleCutoff = new Timestamp(System.currentTimeMillis() - 3600000L);
            String deleteSql = "DELETE FROM " + GATE_TABLE +
                    " WHERE gate_no = '0' AND tm < ?";
            int deleted = jdbcTemplate.update(deleteSql, staleCutoff);
            if (deleted > 0) {
                log.info("兜底清理超时占位行: {} 条", deleted);
            }
        } catch (Exception e) {
            log.warn("兜底清理占位行失败: {}", e.getMessage());
        }
    }

    /**
     * 开度断报告警：每小时检查近 2 小时内有闸站水位入库(gate_no=1 水位行)
     * 但无任何开度入库的站点，WARN 提醒排查开度报文上报链路。
     * 阈值 ≥2 条水位行，排除单条偶然错位导致的误报。
     */
    @Scheduled(fixedRate = 3600000)
    public void checkGateDegreeGapAlarm() {
        try {
            Timestamp windowStart = new Timestamp(System.currentTimeMillis() - 7200000L);
            String sql = "SELECT w.stcd, COUNT(*) AS cnt FROM " + GATE_TABLE + " w" +
                    " WHERE w.stcd IS NOT NULL AND w.gate_no = '1'" +
                    " AND w.open_degree IS NULL AND w.up_z IS NOT NULL AND w.tm >= ?" +
                    " AND NOT EXISTS (" +
                    "  SELECT 1 FROM " + GATE_TABLE + " o" +
                    "  WHERE o.stcd = w.stcd AND o.open_degree IS NOT NULL AND o.tm >= ?" +
                    " )" +
                    " GROUP BY w.stcd HAVING COUNT(*) >= 2";
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql, windowStart, windowStart);
            for (Map<String, Object> row : rows) {
                log.warn("闸站开度报文疑似断报: stcd={}, 近2h水位行{}条且无任何开度入库, 请排查开度上报链路",
                         row.get("stcd"), row.get("cnt"));
            }
        } catch (Exception e) {
            log.warn("开度断报告警检查失败: {}", e.getMessage());
        }
    }

    // ======================== 站点状态 ========================

    /** 已标记在线的站点ID集合（当天），用于去重减少DB写 */
    private final Set<String> todayOnlineSet = ConcurrentHashMap.newKeySet();

    /**
     * 站点核心指标实时刷新：仅写文本列 ccnhtm1(核心指标-水位)/ijzsby1(核心指标-雨量)——
     * 展示值按十进制值四舍五入2位小数(如 42.59、0.00)，时效失效时由 expireStaleCoreIndicators 置 '0.00'。
     * riverInfo 入库成功 → ccnhtm1=最新水位(修正后海拔)；rainInfo 入库成功 → ijzsby1=最新降雨(DYP增量)。
     * 双上报站(如带雨量计的水位站)两字段各写各的互不覆盖；闸站水位走 gate 表提前返回不受影响。
     * 雨量口径与 site 雨量检测"当前降雨量(mm)"一致：最新DYP - 当前水文日(8:00切分)起点前基线DYP
     * （见 computeCurrentRainfall，与雨量阈值判定共用同一口径；不用报文DRP：花凉亭DRP恒0、灌区站DRP每日8:00归零不可靠）。
     * 仅有效值更新：哨兵值(-9991)/被剔除字段不覆盖，保留上次有效值；失败仅告警不影响入库主流程。
     */
    private void updateSiteCoreIndicator(String tag, Map<String, Object> fieldMap, String siteId, String stcd) {
        String column; // 文本列：展示值(四舍五入2位小数)，时效失效时置 '0.00'
        Double value;
        if ("riverInfo".equals(tag)) {
            // 修正后入库水位(海拔)，与 river_info 表 z 列同值
            Double z = toDbDouble(fieldMap.get("z"));
            if (z == null || z <= 0) {
                return;
            }
            column = "ccnhtm1";
            // 不做截断：42.589999999999996 只是 42.59 的浮点形态，交由 format2 四舍五入为 "42.59"
            value = z;
        } else if ("rainInfo".equals(tag)) {
            Double cur = computeCurrentRainfall(stcd, toDbDouble(fieldMap.get("dyp")));
            if (cur == null) {
                return; // 无效值/哨兵基线/跳变：不覆盖，保留上次有效值（负差归0会刷新为 0.00）
            }
            column = "ijzsby1";
            // 同上：DYP差值带浮点长尾时按十进制四舍五入，避免截断少 0.01
            value = cur;
        } else {
            return;
        }
        String text = format2(value);
        try {
            String sql = "UPDATE " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef SET " + column + " = ? WHERE id = ?";
            int rows = jdbcTemplate.update(sql, text, siteId);
            if (rows > 0) {
                log.info("站点核心指标已刷新: site={}, stcd={}, tag={}, {}={}", siteId, stcd, tag, column, text);
            }
        } catch (Exception e) {
            log.warn("刷新站点核心指标失败, site={}, tag={}, column={}: {}", siteId, tag, column, e.getMessage());
        }
    }

    /**
     * 当前水文日(08:00切分，08:00整点归当日)基线DYP：rain_info 该站"不晚于水文日起点的最后一条"记录。
     * 定稿口径（与平台同口径，参照 StPptnRServiceImpl#calcCurrentHydroDayRain）：
     * 基线含 08:00 整点行（tm <= 起点）——若写成 tm < 起点，每个水文日会多算一次报文增量；
     * 不跳过哨兵值（取值后由 computeCurrentRainfall 按"基线缺失/哨兵"统一不比对，
     * 不再以 dyp>0 过滤导致基线跳行取更早值）；水文日起点在应用层计算传参，
     * 避开 KingbaseES 下 CURRENT_DATE + TIME '08:00' 恒返回 0 的坑（实测不报错但比较必然失效）。
     */
    private Double queryHydroDayBaseDyp(String stcd) {
        LocalDateTime now = LocalDateTime.now();
        LocalDateTime today8 = now.toLocalDate().atTime(8, 0);
        LocalDateTime hydroBase = now.isBefore(today8) ? today8.minusDays(1) : today8;
        try {
            // 软删过滤（§4.2）：deleted 列存在才拼接（基线被软删则自动前移），缺失自动降级不过滤
            String softDel = isSoftDeleteFilterEnabled() ? " AND deleted IS NOT TRUE" : "";
            String sql = "SELECT dyp FROM " + SCHEMA + "t_auto_hltgq_water_rain_info " +
                    "WHERE stcd = ? AND tm <= ?" + softDel + " " +
                    "ORDER BY tm DESC LIMIT 1";
            List<Double> rows = jdbcTemplate.queryForList(sql, Double.class, stcd, Timestamp.valueOf(hydroBase));
            if (rows != null && !rows.isEmpty() && rows.get(0) != null) {
                return rows.get(0);
            }
        } catch (Exception e) {
            log.warn("查询水文日基线DYP失败, stcd={}: {}", stcd, e.getMessage());
        }
        return null;
    }

    /**
     * 当前降雨量(mm，DYP增量)：最新DYP − 当前水文日(08:00切分)基线DYP。
     * 定稿口径（与平台同口径，参照 StPptnRServiceImpl#calcCurrentHydroDayRain，
     * 对外 currentHydroDayRainfall()，被 /station-metrics、/gq-daily-rainfall、
     * /reservoir-rainfall、/reservoir-period-rainfall 共用）；核心指标列刷新与雨量阈值判定共用本方法。
     * 定稿规则：DYP缺失/≤0 或基线缺失/哨兵值(base<=0) → 返回 null 不比对；
     * 负差归 0（对齐平台，不是负值、不跳过）；仅物理不可能跳变（单次增量>5000mm）返回 null，
     * 该跳变过滤属 mq 新增护栏（平台无此规则，单独记录依据）；
     * 不用报文DRP（花凉亭DRP恒0、灌区站DRP每日8:00归零不可靠）。
     */
    private Double computeCurrentRainfall(String stcd, Double dyp) {
        if (dyp == null || dyp <= 0) return null; // 本报文DYP无效
        Double base = queryHydroDayBaseDyp(stcd);
        if (base == null) return null; // 基线缺失
        if (base <= 0) return null;    // 基线为哨兵值：定稿口径两侧哨兵均不比对
        double cur = dyp - base;
        if (cur < 0) cur = 0; // 负差归0：对齐平台口径（DYP回退不是负值，展示与判定同为0）
        if (cur > MAX_DAILY_RAINFALL) {
            log.warn("当前降雨量超上限(DYP跳变), 忽略: stcd={}, dyp={}, base={}", stcd, dyp, base);
            return null;
        }
        return cur;
    }

    /**
     * 收到报文即标记站点在线（当天首次才写DB）
     */
    private void markSiteOnline(String siteId) {
        if (!todayOnlineSet.add(siteId)) return; // 当天已标记过
        try {
            Timestamp now = new Timestamp(System.currentTimeMillis());
            // 无条件更新：跨天后即使已经 #1# 也要刷新 updated_at，
            // 否则 checkOfflineSites 会在 24h 后误标为离线
            String sql = "UPDATE " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef " +
                         "SET zebpsu = '#1#', updated_at = ?, updated_by = 'SYSTEM' " +
                         "WHERE id = ?";
            int rows = jdbcTemplate.update(sql, now, siteId);
            if (rows > 0) {
                log.debug("站点标记在线: site={}", siteId);
                // 站点恢复通信：关闭该站全部失联告警
                alertService.closeOfflineAlerts(siteId);
            }
        } catch (Exception e) {
            log.debug("标记站点在线失败, site={}: {}", siteId, e.getMessage());
        }
    }

    /**
     * 收到报文即标记设备在线。与站点 markSiteOnline 的内存去重集合不同，此处用条件式
     * UPDATE 实现等效去重且天然并发安全：
     *  - status 非 '#1#' 才写 → 首条报文标在线；离线巡检误标后下一条报文自动纠正；
     *  - 跨天首条(updated_at < 当天0点)也刷新 updated_at，与站点"跨天刷新"语义对齐；
     *    同天重复报文命中 0 行（主键点查，开销极小），故无需内存集合与每日重置。
     * 设备首次报文入库时先创建再标记，即"设备创建/数据入库"两场景均维护 status。
     * 视频设备(#5#)由大华对接项目单独维护，本项目入库链路不会触达。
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
                log.debug("设备标记在线: device={}", deviceId);
            }
        } catch (Exception e) {
            log.debug("标记设备在线失败, device={}: {}", deviceId, e.getMessage());
        }
    }

    /**
     * 每天0点检查离线：直接查所有入库表，判断站点 24h 内是否有数据到达。
     * 不依赖 updated_at 代理字段，以实际入库记录为准。
     * 在线由报文驱动：任何来源收到该站报文即通过 markSiteOnline 标回在线，巡检不负责标在线。
     * 测试站（站名含"测试"或 RTU 站号 9999 开头，与统计口径一致）不参与巡检与失联告警；
     * 已删除站点、测试站的未关闭失联告警在巡检末尾自动清理，防止永久悬挂。
     * <p>
     * 数据源覆盖：
     * <pre>
     * RabbitMQ (stcd 匹配 iofhpi):
     *   msg_info   — 通信日志（msgInfo，MSG 为空时跳过）
     *   vol_info   — RTU 电压（volInfo，VOL≤0 时跳过）
     *   wt_nfo     — 流量（wtInfo，Q缺失/通讯异常/异常值 时跳过）
     *   river_info — 水位（riverInfo，Z 空时跳过；闸站 Z1/Z2 走 gate 表）
     *   rain_info  — 雨量（rainInfo，DYP≤0 时跳过）
     *   gate       — 闸门开度/水位（gateInfo/gatesInfo 开度，riverInfo 闸站水位 Z1/Z2）
     *   soil_data  — 土壤墒情（soilData）
     *   nmisp_info — 水质监测（nmIspInfo）
     *   pcp_info   — 水质理化（pcpInfo）
     *
     * MQTT (site 直接匹配 id):
     *   gate       — 闸门监测（无 stcd，仅 site 字段）
     * </pre>
     * <p>
     * 纯视频站点（严格口径：有 #5# 视频设备 且 不存在任何非视频设备，空类型算非视频）：
     * zebpsu 归 hltgq-device（StationStatusSyncService 整点按视频设备 status 写入），
     * 本项目完全跳过不写；失联告警不适用（不发、历史悬挂每小时关闭）；
     * 跳过的站若 24h 有遥测数据在流则打 WARN 提示补设备档案。
     * 2026-10-20 与 hltgq-device 联调定稿（device 写纯视频站，mq 写其余，写入范围互斥）。
     * <p>
     * 混挂站视频在线豁免（2026-11-05 业务裁定）：站点下只要有视频设备(#5#)在线，
     * 即使遥测 24h 无数据也不标离线；已离线的此类站在巡检时标回 #1# 并关闭失联告警。
     * 视频设备状态由 hltgq-device 维护，mq 只读判定、不写设备状态；纯视频站仍归 device 维护。
     */
    // 每小时第5分执行：客户要求每小时执行离线检查（非仅每日0点），验收口径
    // "不出现 24h 无数据却显示在线"。与整点错峰：MQTT flushToDb 每分钟落库一次，
    // :05 时上一批已入库，避免最新报文尚未落库被误判"24h无数据"而误标离线
    // （下一批落库后由 markSiteOnline 标回）
    // 纯视频站点（严格口径）zebpsu 归 hltgq-device 维护，本项目完全跳过不写（见 1.5）；
    // 失联告警不适用于纯视频站（2026-10-20 与 hltgq-device 联调定稿）
    @Scheduled(cron = "0 5 * * * ?")
    public void checkOfflineSites() {
        try {
            Timestamp now = new Timestamp(System.currentTimeMillis());
            Timestamp cutoff = new Timestamp(now.getTime() - 86400000L); // 24h前
            // 对所有入库表做 UNION ALL：任一表有 24h 内数据 → 在线，全部无数据 → 离线
            // 仅遥测设备参与判定：有RTU站号(水位/雨量/墒情/闸站/流量/水质经RabbitMQ stcd=iofhpi入库)
            // 或存在MQTT闸站gate数据(site=id)；点位等其他无遥测数据源的设备不参与；
            // 视频设备(#5#)状态由大华对接项目(hltgq-device)维护，纯视频站点 zebpsu 归 device 维护，
            // 本项目完全跳过不写（见 1.5）；混挂站视频设备在线时豁免遥测离线判定（见 1.6）
            // pcp_info 表无 tm 列(历史结构)，以 spt 采样时间列作为时间判定列
            Set<String> pcpCols = tableColumnsCache.getOrDefault(
                    "t_auto_hltgq_water_pcp_info", Collections.emptySet());
            String pcpTimeCol = pcpCols.contains("tm") ? "tm" : "spt";
            // 测试站不参与巡检（与统计口径一致）：站名含"测试"或 RTU 站号 9999 开头，
            // 防止测试站产生失联告警、被删除后告警悬挂
            String notTestBody =
                    "(s.zzkaec IS NULL OR s.zzkaec NOT LIKE '%测试%') " +
                    "AND (s.iofhpi IS NULL OR s.iofhpi NOT LIKE '9999%')";
            // 24h 数据判定：10 个数据源任一有数据 → 有数据在途
            String noDataBody =
                    "NOT EXISTS (" +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_msg_info   WHERE stcd = s.iofhpi AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_vol_info   WHERE stcd = s.iofhpi AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_wt_nfo     WHERE stcd = s.iofhpi AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_river_info WHERE stcd = s.iofhpi AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_rain_info  WHERE stcd = s.iofhpi AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_gate       WHERE stcd = s.iofhpi AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_gate       WHERE site = s.id     AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_soil_data WHERE stcd = s.iofhpi AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_nmisp_info WHERE stcd = s.iofhpi AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_pcp_info   WHERE stcd = s.iofhpi AND " + pcpTimeCol + " >= ?" +
                    ")";
            String offlineBody =
                    "(s.iofhpi IS NOT NULL " +
                    "     OR EXISTS (SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_gate g WHERE g.site = s.id)) " +
                    "AND " + notTestBody +
                    " AND " + noDataBody;
            // 纯视频站点条件（严格口径，与 hltgq-device 查询逐字一致）：有视频设备(#5#)
            // 且 不存在任何非视频设备——空类型/空串设备（"待接入"历史兜底）算非视频，
            // 此类站归 mq 遥测口径（如汪元节制闸 3 视频 + 3 空类型设备）。
            // 满足条件的站 zebpsu 由 device 维护，mq 所有流程跳过不写
            String pureVideoCond =
                    "EXISTS (SELECT 1 FROM " + DEVICE_TABLE + " v WHERE v.site = s.id AND v.type LIKE '%#5#%') " +
                    "AND NOT EXISTS (SELECT 1 FROM " + DEVICE_TABLE + " d WHERE d.site = s.id " +
                    "  AND (d.type IS NULL OR d.type NOT LIKE '%#5#%'))";
            // 视频在线豁免条件（2026-11-05）：站点下存在在线视频设备(#5#)。
            // 在线值兼容 #1#/#1/1（与 ArrivalStatsService 设备在线口径一致），状态由 hltgq-device 整点写入
            String videoOnlineCond =
                    "EXISTS (SELECT 1 FROM " + DEVICE_TABLE + " vo WHERE vo.site = s.id " +
                    "  AND vo.type LIKE '%#5#%' AND vo.status IN ('#1#', '#1', '1'))";

            // 1) 遥测站先标离线（纯视频站跳过不写，归 device；视频设备在线的站豁免；
            //    UPDATE 后到达的报文会通过 markSiteOnline 标回 #1#）
            // 同步将核心指标文本列置0：客户要求无报文时展示0而非陈旧值，
            // 恢复在线后由下一份业务报文(riverInfo/rainInfo)重新刷新真实值
            String sql = "UPDATE " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef s " +
                         "SET zebpsu = '#2#', ccnhtm1 = '0.00', ijzsby1 = '0.00', updated_at = ?, updated_by = 'SYSTEM' " +
                         "WHERE zebpsu IS DISTINCT FROM '#2#' AND NOT (" + pureVideoCond + ") " +
                         "AND NOT (" + videoOnlineCond + ") AND " + offlineBody;
            int rows = jdbcTemplate.update(sql, now,
                    cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff);
            if (rows > 0) {
                log.info("标记离线站点: {} 个", rows);
            }

            // 1.5) 纯视频站点（严格口径）：zebpsu 归 hltgq-device 的 StationStatusSyncService 维护
            // （整点按视频设备 status 写入），mq 完全不写——双方写入范围互斥，避免双写振荡。
            // mq 职责仅剩两项：
            //  a) 失联告警不适用：不发、关闭其历史悬挂失联告警，下方告警确认流程将其排除；
            //  b) 档案一致性看守：跳过的纯视频站若 24h 有遥测数据在流，说明设备档案缺非视频设备
            //     （device 会按视频判离线误标有数据的站），打 WARN 并列出站点清单提示补档案
            List<String> pureVideoIds = jdbcTemplate.queryForList(
                    "SELECT s.id FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef s " +
                    "WHERE " + pureVideoCond + " AND " + notTestBody, String.class);
            for (String siteId : pureVideoIds) {
                alertService.closeOfflineAlerts(siteId);
            }
            List<Map<String, Object>> pureVideoWithData = jdbcTemplate.queryForList(
                    "SELECT s.id, s.zzkaec FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef s " +
                    "WHERE " + pureVideoCond + " AND " + notTestBody + " AND NOT (" + noDataBody + ")",
                    cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff);
            if (!pureVideoWithData.isEmpty()) {
                log.warn("纯视频站点有遥测数据在流, 设备档案可能缺非视频设备(需补档案, 否则 device 按视频误判离线): {}",
                        pureVideoWithData);
            }
            log.info("跳过纯视频站点(归 hltgq-device 维护): {} 个", pureVideoIds.size());

            // 1.6) 混挂站视频在线豁免回标：有在线视频设备且当前非在线的业务站 → 标回 #1# 并关闭失联告警。
            // 遥测断但视频在线不标离线；视频设备后续也离线时，下一轮巡检按遥测口径重新判定。
            // 驱动条件含“存在未关闭失联告警”：关闭告警与状态变更解耦，本轮关闭失败（DB 抖动/重启）
            // 下一轮巡检仍会重试，避免站点已回标在线而失联告警永久悬挂（2026-11-05 健壮性完善）。
            // 告警白名单与 AlertService.closeOfflineAlerts 的关闭条件保持一致（SYSTEM 产生、未关闭）
            String unclosedOfflineAlertCond =
                    "EXISTS (SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_alert a " +
                    "  WHERE a.site = s.id AND a.content LIKE '%失联%' " +
                    "  AND a.created_by = 'SYSTEM' AND a.status IN ('#1#', '#2#'))";
            List<String> videoOnlineSiteIds = jdbcTemplate.queryForList(
                    "SELECT s.id FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef s " +
                    "WHERE (s.zebpsu IS DISTINCT FROM '#1#' OR " + unclosedOfflineAlertCond + ") " +
                    " AND " + videoOnlineCond +
                    " AND NOT (" + pureVideoCond + ") AND " + notTestBody, String.class);
            int videoMarkedOnline = 0;
            for (String siteId : videoOnlineSiteIds) {
                // UPDATE 复核 pureVideoCond/notTestBody：防 SELECT 与写入间隙档案变更导致误写纯视频站
                videoMarkedOnline += jdbcTemplate.update("UPDATE " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef s " +
                                "SET zebpsu = '#1#', updated_at = ?, updated_by = 'SYSTEM' " +
                                "WHERE s.id = ? AND s.zebpsu IS DISTINCT FROM '#1#' " +
                                "AND NOT (" + pureVideoCond + ") AND " + notTestBody, now, siteId);
                alertService.closeOfflineAlerts(siteId);
            }
            if (!videoOnlineSiteIds.isEmpty()) {
                log.info("视频在线豁免: 回标在线 {} 个, 处理站点 {} 个(含仅关闭悬挂失联告警), sites={}",
                        videoMarkedOnline, videoOnlineSiteIds.size(), videoOnlineSiteIds);
            }

            // 2) 确认仍离线的站点（UPDATE 后恢复通信的站点 zebpsu 已标回 #1#，不在此列；
            // 纯视频站与视频在线豁免站不参与失联告警，排除）
            // 含站点名与该站任一遥测设备（排除视频设备 #5#：站点-设备 1:N 改造后业务站可挂视频设备，
            // 失联语义应挂遥测设备），供失联告警生成；无设备的站跳过告警（无设备即无数据源，仅标离线）
            String confirmCond = "s.zebpsu = '#2#' AND NOT (" + pureVideoCond + ") " +
                    "AND NOT (" + videoOnlineCond + ") AND " + offlineBody;
            String selectSql = "SELECT s.id, s.zzkaec, " +
                    "(SELECT d.id FROM " + DEVICE_TABLE + " d WHERE d.site = s.id " +
                    "  AND (d.type IS NULL OR d.type NOT LIKE '%#5#%') LIMIT 1) AS device_id " +
                    "FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef s WHERE " + confirmCond;
            List<Map<String, Object>> offlineSites = jdbcTemplate.queryForList(selectSql,
                    cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff);

            // 3) 逐站复核状态后生成失联告警（站点失联=24h无报文，告警内容明确描述失联场景）。
            // 复核防 SELECT 与告警生成之间报文恢复：此时 zebpsu 已标回 #1#，跳过告警；
            // 若复核后报文才恢复，markSiteOnline 的 closeOfflineAlerts 在本告警之后执行，正常关闭。
            for (Map<String, Object> siteRow : offlineSites) {
                String siteId = String.valueOf(siteRow.get("id"));
                String siteName = (String) siteRow.get("zzkaec");
                String siteDevice = siteRow.get("device_id") != null
                        ? String.valueOf(siteRow.get("device_id")) : null;
                try {
                    String zeb = jdbcTemplate.queryForObject(
                            "SELECT zebpsu FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef WHERE id = ?",
                            String.class, siteId);
                    if (!"#2#".equals(zeb)) {
                        continue; // 已恢复在线，不报失联
                    }
                } catch (Exception e) {
                    log.debug("失联告警前复核站点状态失败, 放行: {}", e.getMessage());
                }
                alertService.reportOffline(siteId, siteDevice, siteName, now);
            }

            // 4) 清理悬挂失联告警：未关闭失联告警的站点"已从站点表删除"或"是测试站"（不再巡检）时自动关闭。
            // 场景：测试站清退、站点删除后无级联清理，告警永久悬挂在未关闭列表；
            // 正常渠道站在站点表且非测试站，其未关闭告警不受影响。
            String orphanSql = "SELECT DISTINCT a.site FROM " + SCHEMA + "t_auto_hltgq_water_alert a " +
                    "WHERE a.content LIKE '%失联%' AND a.status IS DISTINCT FROM '#4#' AND a.site IS NOT NULL " +
                    "AND NOT EXISTS (SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef s " +
                    "  WHERE s.id = a.site " +
                    "  AND (s.zzkaec IS NULL OR s.zzkaec NOT LIKE '%测试%') " +
                    "  AND (s.iofhpi IS NULL OR s.iofhpi NOT LIKE '9999%'))";
            List<String> orphanSites = jdbcTemplate.queryForList(orphanSql, String.class);
            for (String orphanSiteId : orphanSites) {
                log.info("清理悬挂失联告警（站点已删除或为测试站）: site={}", orphanSiteId);
                alertService.closeOfflineAlerts(orphanSiteId);
            }
        } catch (Exception e) {
            log.error("离线站点检查失败", e);
        }
    }

    /**
     * 每小时第5分检查设备离线（与站点巡检同口径、同时刻调度）：非视频类设备 24h 内无任何数据到达 → status='#2#'。
     * 不依赖 updated_at 代理字段，以实际入库记录为准（9 张业务表按 device 列 UNION ALL，
     * 任一表有 24h 内数据 → 在线）；pcp_info 表无 tm 列(历史结构)，以 spt 采样时间列判定。
     * 仅遥测设备参与判定：type 不含 '#5#'（视频设备由大华对接项目单独维护，本项目不参与），
     * type 为 null 的设备(如"待接入#"历史兜底)同样参与。
     * 在线由报文驱动：报文入库/创建设备时即通过 markDeviceOnline 标回 '#1#'，巡检不负责标在线。
     * 每小时执行：设备停报满 24h 后最迟 1 小时内标离线，满足"一天内无数据即离线"验收口径。
     */
    @Scheduled(cron = "0 5 * * * ?")
    public void checkOfflineDevices() {
        try {
            Timestamp now = new Timestamp(System.currentTimeMillis());
            Timestamp cutoff = new Timestamp(now.getTime() - 86400000L); // 24h前
            Set<String> pcpCols = tableColumnsCache.getOrDefault(
                    "t_auto_hltgq_water_pcp_info", Collections.emptySet());
            String pcpTimeCol = pcpCols.contains("tm") ? "tm" : "spt";
            String offlineBody =
                    "NOT EXISTS (" +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_msg_info   WHERE device = d.id AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_vol_info   WHERE device = d.id AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_wt_nfo     WHERE device = d.id AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_river_info WHERE device = d.id AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_rain_info  WHERE device = d.id AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_gate       WHERE device = d.id AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_soil_data WHERE device = d.id AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_nmisp_info WHERE device = d.id AND tm >= ?" +
                    "  UNION ALL " +
                    "  SELECT 1 FROM " + SCHEMA + "t_auto_hltgq_water_pcp_info   WHERE device = d.id AND " + pcpTimeCol + " >= ?" +
                    ")";
            String sql = "UPDATE " + DEVICE_TABLE + " d " +
                         "SET status = '#2#', updated_at = ?, updated_by = 'SYSTEM' " +
                         "WHERE status IS DISTINCT FROM '#2#' " +
                         "AND (type IS NULL OR type NOT LIKE '%#5#%') AND " + offlineBody;
            int rows = jdbcTemplate.update(sql, now,
                    cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff, cutoff);
            if (rows > 0) {
                log.info("标记离线设备: {} 个", rows);
            }
        } catch (Exception e) {
            log.error("离线设备检查失败", e);
        }
    }

    /** 核心指标文本列是否无有效值：NULL(从未入库)或历史遗留的 '--'(旧版失效标记) */
    private static boolean isBlankOrDash(String v) {
        return v == null || v.trim().isEmpty() || "--".equals(v.trim());
    }

    /**
     * 核心指标时效巡检（每5分钟）：按各站实测上报周期判定——最近业务报文(riverInfo/rainInfo)
     * 距今超过 实测周期 + 5分钟摇摆 → 对应核心指标文本列置 '0.00'，表示无新数据。
     * 业务报文到达后由 updateSiteCoreIndicator 自动写回真实值。
     * 周期自学习：recordReportHeartbeat 按 stcd|tag 分开学习（重启后首条报文从DB回推），
     * 水位/雨量两列独立判定——双上报站两要素错峰上报(水位1h/雨量5min)互不污染；
     * 不同站周期差异大(灌区站20min/整点站1h/320640水文站4h)，统一窗口会误标。
     * 置0带乐观锁(IS NOT DISTINCT FROM 旧值)，不覆盖巡检SELECT后新写入的真实值。
     * 不动 zebpsu 在线状态：通信在线与否仍由 24h 全类型报文判定(checkOfflineSites)，
     * 避免心跳标在线与业务断流判掉线的状态抖动，也不触发失联告警。
     */
    @Scheduled(cron = "0 0/5 * * * ?")
    public void expireStaleCoreIndicators() {
        try {
            long now = System.currentTimeMillis();
            // 仅水位/雨量站参与（主类型#1#/#2#）
            String selSql = "SELECT s.id, s.iofhpi, s.ccnhtm1, s.ijzsby1 " +
                    "FROM " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef s " +
                    "WHERE s.iofhpi IS NOT NULL " +
                    "  AND (s.epjutj LIKE '#1#%' OR s.epjutj LIKE '#2#%')";
            List<Map<String, Object>> sites = jdbcTemplate.queryForList(selSql);
            int expired = 0;
            for (Map<String, Object> row : sites) {
                String siteId = String.valueOf(row.get("id"));
                String stcd = row.get("iofhpi") != null ? String.valueOf(row.get("iofhpi")) : null;
                String ccnhtm1 = row.get("ccnhtm1") != null ? String.valueOf(row.get("ccnhtm1")) : null;
                String ijzsby1 = row.get("ijzsby1") != null ? String.valueOf(row.get("ijzsby1")) : null;
                if (stcd == null) {
                    continue;
                }
                // 两列独立判定：水位看riverInfo心跳，雨量看rainInfo心跳；
                // 阈值各取 max(实测周期, 下限)：水位2h(防空档段误置0)，雨量1h(防降雨加密段把周期拉小后恢复期锯齿)
                long[] hbRiver = siteReportHeartbeat.get(stcd + "|riverInfo");
                long[] hbRain = siteReportHeartbeat.get(stcd + "|rainInfo");
                if (isExpired(ccnhtm1, hbRiver, now, MIN_WATER_LEVEL_PERIOD_MS)) {
                    expired += expireColumn(siteId, "ccnhtm1", ccnhtm1);
                }
                if (isExpired(ijzsby1, hbRain, now, MIN_RAIN_PERIOD_MS)) {
                    expired += expireColumn(siteId, "ijzsby1", ijzsby1);
                }
            }
            if (expired > 0) {
                log.info("核心指标时效巡检: {} 个水位/雨量指标置0", expired);
            }
        } catch (Exception e) {
            log.warn("核心指标时效巡检失败: {}", e.getMessage());
        }
    }

    /**
     * 单列是否时效失效：距该列对应tag最近心跳超过 实测周期 + 5分钟宽限 → 失效。
     * minPeriodMs 为失效阈值下限(水位=2h/雨量=1h)：上报节奏抖动大的站学习值会被密集段拉小，
     * 之后的正常空档段(间隔大于学习值)被误判失效——判定取 max(实测周期, 下限) 兜底。
     * 无心跳记录(服务重启后内存清空)时保守处理：仅无有效值(NULL/历史'--')的列置0，
     * 有真实值的列不动，等下一批报文重新学习。
     */
    private static boolean isExpired(String colValue, long[] hb, long now, long minPeriodMs) {
        if (hb == null || hb[0] <= 0) {
            return isBlankOrDash(colValue);
        }
        return now - hb[0] > Math.max(hb[1], minPeriodMs) + CORE_INDICATOR_GRACE_MS;
    }

    /**
     * 单列置 '0.00'（乐观锁）：WHERE 附带旧值 IS NOT DISTINCT FROM 条件，
     * 仅当 SELECT 后该列未被业务报文刷新时才生效，防巡检覆盖窗口内新写入的真实值；
     * 已为 '0.00' 的列跳过（幂等）。返回实际更新行数(0/1)。
     */
    private int expireColumn(String siteId, String column, String selectedValue) {
        String updSql = "UPDATE " + SCHEMA + "t_auto_hltgq_5nw74_vnqqef " +
                "SET " + column + " = '0.00', updated_at = ?, updated_by = 'SYSTEM' " +
                "WHERE id = ? AND " + column + " IS DISTINCT FROM '0.00' " +
                "  AND " + column + " IS NOT DISTINCT FROM ?";
        return jdbcTemplate.update(updSql, new Timestamp(System.currentTimeMillis()), siteId, selectedValue);
    }

    /**
     * 水位/雨量业务报文(riverInfo/rainInfo)入库成功后按 stcd|tag 记录心跳并学习实测上报周期：
     * 相邻批次间隔滑动平均(0.7旧+0.3新)；间隔<5min视为同批(双上报站river/rain同批毫秒差)忽略；
     * 间隔>24h为长停报恢复，不计入周期；服务重启后首条报文从DB回推最近两条业务记录间隔初始化。
     * 键=stcd|tag：双上报站两要素上报周期不同(水位1h/雨量5min)，共用心跳会互相污染周期学习，
     * 导致错峰>5min时每周期误判置0约24分钟。
     */
    private void recordReportHeartbeat(String stcd, String tag) {
        long now = System.currentTimeMillis();
        siteReportHeartbeat.compute(stcd + "|" + tag, (k, hb) -> {
            if (hb == null || hb[0] <= 0) {
                long period = learnReportPeriodFromDb(stcd, tag);
                return new long[]{now, period};
            }
            long gap = now - hb[0];
            if (gap >= MIN_BATCH_GAP_MS && gap <= MAX_BATCH_GAP_MS) {
                hb[1] = (long) (hb[1] * 0.7 + gap * 0.3); // 滑动平均平滑周期抖动
            }
            hb[0] = now;
            return hb;
        });
    }

    /** 从DB回推该站该tag最近两条业务记录的入库间隔作为实测周期（重启后学习用，无历史则默认1h） */
    private long learnReportPeriodFromDb(String stcd, String tag) {
        try {
            String table = TAG_TABLE_MAP.get(tag);
            if (table == null) {
                return DEFAULT_REPORT_PERIOD_MS;
            }
            String sql = "SELECT tm FROM " + table + " WHERE stcd = ? ORDER BY tm DESC LIMIT 2";
            List<Timestamp> rows = jdbcTemplate.queryForList(sql, Timestamp.class, stcd);
            if (rows != null && rows.size() == 2 && rows.get(0) != null && rows.get(1) != null) {
                long gap = rows.get(0).getTime() - rows.get(1).getTime();
                if (gap >= MIN_BATCH_GAP_MS && gap <= MAX_BATCH_GAP_MS) {
                    return gap;
                }
            }
        } catch (Exception e) {
            log.debug("从DB学习上报周期失败, stcd={}, tag={}: {}", stcd, tag, e.getMessage());
        }
        return DEFAULT_REPORT_PERIOD_MS;
    }

    /**
     * 每天0点清空 todayOnlineSet，确保失联后恢复的站点能被重新标记在线
     */
    @Scheduled(cron = "0 0 0 * * ?")
    public void resetOnlineSet() {
        int size = todayOnlineSet.size();
        todayOnlineSet.clear();
        log.debug("todayOnlineSet已重置, {} 个站点可重新标记在线", size);
    }

    /**
     * 解析报文的上游转发时间 ctime（格式如 "8/24/2026 9:01:41 PM"，Locale.US）。
     * 召测应答识别用：ctime 早于召测发出时刻 → 积压旧报文；解析失败返回 -1（按应答处理）。
     */
    private long parseCtimeMillis(JsonNode root) {
        JsonNode ctimeNode = root.get("ctime");
        if (ctimeNode == null) {
            return -1;
        }
        String ctime = ctimeNode.asText();
        if (ctime == null || ctime.isEmpty()) {
            return -1;
        }
        try {
            java.util.Date d = CTIME_FORMAT.get().parse(ctime);
            return d != null ? d.getTime() : -1;
        } catch (Exception e) {
            log.debug("ctime解析失败, 按召测应答处理: ctime={}, {}", ctime, e.getMessage());
            return -1;
        }
    }

    /** ctime 解析器（SimpleDateFormat 非线程安全，用 ThreadLocal 隔离） */
    private static final ThreadLocal<java.text.SimpleDateFormat> CTIME_FORMAT =
            ThreadLocal.withInitial(() -> new java.text.SimpleDateFormat("M/d/yyyy h:mm:ss a", Locale.US));
}
