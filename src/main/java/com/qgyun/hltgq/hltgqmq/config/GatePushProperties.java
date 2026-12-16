package com.qgyun.hltgq.hltgqmq.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一体化闸门 HTTP 推送配置（慧图物联网平台 全渠道 all_canal 协议）。
 *
 * application.properties 配置示例：
 * <pre>
 * # 解密 key = 物联网平台项目 appkey（AES-CFB8 key，32位ASCII字符）
 * gate-push.appkey=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
 * # address（20位RTU设备编码）→ 站点 stcd 映射，一行一个
 * gate-push.site-map.03010100010002000203=3206400001
 * # 水位换算系数：文档标注 m，但示例值 141/146 疑似 cm（核实为 cm 时改 0.01）
 * gate-push.water-level-scale=1
 * # 闸位 open_value(mm) → 平台开度(m) 换算系数（默认 0.001）
 * gate-push.open-value-scale=0.001
 * # 是否允许未加密 JSON 直推（仅联调/测试用，生产保持 false）
 * gate-push.allow-plaintext=false
 * </pre>
 */
@Component
@ConfigurationProperties(prefix = "gate-push")
public class GatePushProperties {

    /** 解密 key（项目 appkey，AES/CFB8；未配置时无法解密加密推送） */
    private String appkey = "";

    /** address（设备编码）→ 站点 stcd（或站点名称 zzkaec）映射 */
    private Map<String, String> siteMap = new LinkedHashMap<>();

    /** 水位换算系数（原始值 × 系数 = 米），默认 1（按文档标注单位 m） */
    private double waterLevelScale = 1.0;

    /** 闸位换算系数（open_value 原始值 × 系数 = 米），默认 0.001（文档标注 mm → 平台开度 m） */
    private double openValueScale = 0.001;

    /** 是否允许未加密 JSON 直推（联调/测试用，生产默认关闭） */
    private boolean allowPlaintext = false;

    public String getAppkey() {
        return appkey;
    }

    public void setAppkey(String appkey) {
        this.appkey = appkey;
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

    public boolean isAllowPlaintext() {
        return allowPlaintext;
    }

    public void setAllowPlaintext(boolean allowPlaintext) {
        this.allowPlaintext = allowPlaintext;
    }
}
