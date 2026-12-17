package com.qgyun.hltgq.hltgqmq.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qgyun.hltgq.hltgqmq.service.GatePushService;
import com.qgyun.hltgq.hltgqmq.util.GatePushJson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.servlet.http.HttpServletRequest;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一体化闸门 HTTP 推送接收接口（慧图物联网平台新版明文 JSON 数组推送）。
 *
 * 请求：POST application/json，明文 JSON 数组，单条记录含 headers/messageType/deviceId/properties/timestamp；
 * 字段口径按《慧达全渠道产品-物模型-2026_12_17》（camelCase）。
 * 来源 IP 白名单统一由前置 nginx 的 allow/deny 控制（后端不再校验来源 IP）。
 *
 * 成功返回 {"code":200}（设备方强制要求包含 code:200），失败返回非 200 的 code 并打日志供设备方重试/排查。
 * 对外访问端口：docker 宿主机 8081 → 容器 8080，即 http://<服务器IP>:8081/api/device/push
 */
@RestController
@RequestMapping("/api/device/push")
public class GatePushController {

    private static final Logger log = LoggerFactory.getLogger(GatePushController.class);

    /** 请求体大小硬上限（正常报文仅数 KB，防接口被超大 body 打满堆） */
    private static final long MAX_BODY_CHARS = 256 * 1024L;

    @Autowired
    private GatePushService gatePushService;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @PostMapping
    public Map<String, Object> push(HttpServletRequest request) {
        String remoteAddr = snippet(request.getRemoteAddr(), 64);
        String trimmed = "";
        try {
            String body = readBody(request);
            trimmed = body == null ? "" : body.trim();
            // 剥离头部 UTF-8 BOM，避免带 BOM 的数组报文解析失败
            while (!trimmed.isEmpty() && trimmed.charAt(0) == '\uFEFF') {
                trimmed = trimmed.substring(1).trim();
            }
            if (trimmed.isEmpty()) {
                log.warn("一体化闸门推送请求体为空: remoteAddr={}", remoteAddr);
                return error(400, "invalid request");
            }
            JsonNode arr;
            try {
                arr = GatePushJson.parseLooseJson(trimmed, objectMapper);
            } catch (Exception e) {
                throw new IllegalArgumentException("推送报文不是合法JSON数组: "
                        + snippet(String.valueOf(e.getMessage()), 200), e);
            }
            if (arr == null || !arr.isArray()) {
                throw new IllegalArgumentException("推送报文不是JSON数组");
            }
            gatePushService.processIotArray(arr);
            Map<String, Object> ok = new LinkedHashMap<>();
            ok.put("code", 200);
            ok.put("msg", "success");
            return ok;
        } catch (IllegalArgumentException e) {
            // 永久性请求错误（报文/协议不合法）：返回非200 code并打日志便于排查
            log.warn("一体化闸门推送请求无效: remoteAddr={}, reason={}, bodyLen={}, body={}",
                    remoteAddr, snippet(String.valueOf(e.getMessage()), 300),
                    trimmed.length(), snippet(trimmed, 200));
            return error(400, "invalid request");
        } catch (Exception e) {
            // 瞬态错误（DB 等）：记录堆栈，仅返回通用错误供设备方重试
            log.error("一体化闸门推送接口处理失败: remoteAddr={}", remoteAddr, e);
            return error(500, "server error");
        }
    }

    private String readBody(HttpServletRequest request) {
        long contentLength = request.getContentLengthLong();
        if (contentLength > MAX_BODY_CHARS) {
            throw new IllegalArgumentException("请求体超过大小上限: " + contentLength);
        }
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(request.getInputStream(), StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            char[] buf = new char[2048];
            int n;
            while ((n = reader.read(buf)) >= 0) {
                if (sb.length() + n > MAX_BODY_CHARS) {
                    throw new IllegalArgumentException("请求体超过大小上限");
                }
                sb.append(buf, 0, n);
            }
            return sb.toString();
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            // 读流失败属瞬态错误，包装为运行期异常由外层返回 500 供设备方重试
            throw new IllegalStateException("读取请求体失败: " + e.getMessage(), e);
        }
    }

    /** 日志摘要脱敏：控制字符替换为空格并截断 */
    private static String snippet(String s, int maxLen) {
        if (s == null || s.isEmpty()) {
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

    private Map<String, Object> error(int code, String msg) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("code", code);
        result.put("msg", msg);
        return result;
    }
}
