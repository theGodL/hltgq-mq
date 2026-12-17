package com.qgyun.hltgq.hltgqmq.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一体化闸门 HTTP 推送配置（慧图物联网平台新版明文 JSON 数组推送，已停用旧版全渠道加密协议）。
 *
 * 字段口径按《慧达全渠道产品-物模型-2026_12_17》（camelCase）。
 * 来源 IP 白名单由前置 nginx 的 allow/deny 控制，后端不再校验来源 IP。
 *
 * application.properties 配置示例：
 * <pre>
 * # deviceId/deviceName（设备编码）→ 站点 stcd 映射，一行一个
 * gate-push.site-map.45010100010002025103=3206400001
 * # 水位换算系数：物模型 upperWaterLevel/lowerWaterLevel 单位 m，默认 1
 * gate-push.water-level-scale=1
 * # 闸位 gatePosition(mm) → 平台开度(m) 换算系数（默认 0.001）
 * gate-push.open-value-scale=0.001
 * </pre>
 */
@Component
@ConfigurationProperties(prefix = "gate-push")
public class GatePushProperties {

    /** 设备编码（deviceId/deviceName）→ 站点 stcd（或站点名称 zzkaec）映射 */
    private Map<String, String> siteMap = new LinkedHashMap<>();

    /** 水位换算系数（原始值 × 系数 = 米），默认 1（物模型 upperWaterLevel/lowerWaterLevel 单位 m） */
    private double waterLevelScale = 1.0;

    /** 闸位换算系数（gatePosition 原始值 × 系数 = 米），默认 0.001（物模型单位 mm → 平台开度 m） */
    private double openValueScale = 0.001;

    public Map<String, String> getSiteMap() {
        return siteMap;
    }

    public void setSiteMap(Map<String, String> siteMap) {
        this.siteMap = siteMap;
    }

    public double getWaterLevelScale() {
        return waterLevelScale;
    }

    public void setWaterLevelScale(double waterLevelScale) {
        this.waterLevelScale = waterLevelScale;
    }

    public double getOpenValueScale() {
        return openValueScale;
    }

    public void setOpenValueScale(double openValueScale) {
        this.openValueScale = openValueScale;
    }
}
