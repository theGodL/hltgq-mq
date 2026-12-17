package com.qgyun.hltgq.hltgqmq.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 一体化闸门 HTTP 推送配置（慧图物联网平台新版明文 JSON 数组推送，已停用旧版全渠道加密协议）。
 *
 * 字段口径按《慧达全渠道产品-物模型-2026_12_17》（camelCase）。
 *
 * application.properties 配置示例：
 * <pre>
 * # 来源 IP 白名单（逗号分隔；为空则拒绝所有推送请求）
 * gate-push.ip-whitelist=123.249.67.94,114.116.240.183,117.71.99.102,117.71.99.158
 * # 可信反向代理地址（逗号分隔；仅这些 TCP 来源的请求才采信 X-Forwarded-For 最右一跳）
 * gate-push.trusted-proxies=127.0.0.1,::1,172.17.0.1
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

    /** 推送来源 IP 白名单（逗号分隔；为空则拒绝所有请求） */
    private List<String> ipWhitelist = new ArrayList<>();

    /** 可信反向代理地址（逗号分隔；仅这些 TCP 来源的请求才采信 X-Forwarded-For） */
    private List<String> trustedProxies = new ArrayList<>();

    /** 设备编码（deviceId/deviceName）→ 站点 stcd（或站点名称 zzkaec）映射 */
    private Map<String, String> siteMap = new LinkedHashMap<>();

    /** 水位换算系数（原始值 × 系数 = 米），默认 1（物模型 upperWaterLevel/lowerWaterLevel 单位 m） */
    private double waterLevelScale = 1.0;

    /** 闸位换算系数（gatePosition 原始值 × 系数 = 米），默认 0.001（物模型单位 mm → 平台开度 m） */
    private double openValueScale = 0.001;

    public List<String> getIpWhitelist() {
        return ipWhitelist;
    }

    public void setIpWhitelist(List<String> ipWhitelist) {
        this.ipWhitelist = ipWhitelist;
    }

    public List<String> getTrustedProxies() {
        return trustedProxies;
    }

    public void setTrustedProxies(List<String> trustedProxies) {
        this.trustedProxies = trustedProxies;
    }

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
