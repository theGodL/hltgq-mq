package com.qgyun.hltgq.hltgqmq.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qgyun.hltgq.hltgqmq.config.GatePushProperties;
import com.qgyun.hltgq.hltgqmq.service.GatePushService;
import com.qgyun.hltgq.hltgqmq.util.GatePushCrypto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.servlet.http.HttpServletRequest;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 一体化闸门 HTTP 推送接收接口（慧图物联网平台 全渠道 all_canal 协议）。
 *
 * 设备方推送方式：POST application/x-www-form-urlencoded，表单字段
 * {@code data_dict=加密串}（Base64(IV[16字节]+密文)，AES/CFB8/NoPadding，key=项目 appkey）。
 * 解密后为统一信封 {appkey, address, command, url, protocol, real_data, type}。
 * 成功返回 {"code":200}（文档强制要求包含 code:200），失败返回非 200 的 code 供设备方重试。
 *
 * 联调兼容：gate-push.allow-plaintext=true 时允许明文信封 JSON 直推（生产保持 false）。
 * 对外访问端口：docker-compose 映射宿主机 8081 → 容器 8080，即 http://<服务器IP>:8081/api/device/push
 */
@RestController
@RequestMapping("/api/device/push")
public class GatePushController {

    private static final Logger log = LoggerFactory.getLogger(GatePushController.class);

    /** 请求体大小硬上限（正常加密报文仅数 KB，防公网暴露接口被超大 body 打满堆） */
    private static final long MAX_BODY_CHARS = 256 * 1024L;

    @Autowired
    private GatePushService gatePushService;

    @Autowired
    private GatePushProperties properties;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @PostMapping
    public Map<String, Object> push(HttpServletRequest request) {
        try {
            String body = readBody(request);
            String dataDict = null;
            String plainJson = null;

            String contentType = request.getContentType();
            String trimmed = body == null ? "" : body.trim();
            boolean form = contentType != null
                    && contentType.toLowerCase().contains("application/x-www-form-urlencoded");

            if (form || trimmed.startsWith("data_dict=")) {
                dataDict = parseFormValue(trimmed, "data_dict");
                if (dataDict == null && !trimmed.isEmpty() && !trimmed.contains("=")) {
                    dataDict = trimmed; // 纯加密串兜底
                }
            } else if (trimmed.startsWith("{")) {
                // JSON 形态：{"data_dict":"..."} 或 明文信封 JSON 直推
                JsonNode node = null;
                try {
                    node = GatePushCrypto.parseLooseJson(trimmed, objectMapper);
                } catch (Exception ignore) {
                }
                if (node != null && node.isObject() && node.has("data_dict")) {
                    dataDict = node.get("data_dict").asText("");
                } else {
                    plainJson = trimmed;
                }
            } else if (!trimmed.isEmpty()) {
                dataDict = trimmed; // 纯 base64 加密串兜底
            }

            if (plainJson == null && (dataDict == null || dataDict.isEmpty())) {
                log.warn("一体化闸门推送请求体为空: contentType={}, remote={}",
                        contentType, request.getRemoteAddr());
                return error(400, "invalid request");
            }

            String payload;
            if (plainJson != null) {
                if (!properties.isAllowPlaintext()) {
                    log.warn("一体化闸门推送收到明文JSON但 gate-push.allow-plaintext=false, 拒绝: remote={}",
                            request.getRemoteAddr());
                    return error(400, "invalid request");
                }
                payload = plainJson;
            } else {
                try {
                    payload = GatePushCrypto.decrypt(dataDict, properties.getAppkey());
                } catch (IllegalStateException e) {
                    // appkey 未配置属服务端配置问题（非请求方错误），走通用错误返回
                    throw e;
                } catch (Exception e) {
                    throw new IllegalArgumentException("data_dict解密失败: " + e.getMessage(), e);
                }
            }

            gatePushService.process(payload);

            Map<String, Object> ok = new LinkedHashMap<>();
            ok.put("code", 200);
            ok.put("msg", "success");
            return ok;
        } catch (IllegalArgumentException e) {
            // 永久性请求错误（报文/解密/协议不合法）：不回显内部异常细节，返回非200 code
            log.warn("一体化闸门推送请求无效: remote={}, reason={}", request.getRemoteAddr(), e.getMessage());
            return error(400, "invalid request");
        } catch (Exception e) {
            // 瞬态错误（DB 等）：记录堆栈，仅返回通用错误供设备方重试
            log.error("一体化闸门推送接口处理失败: remote={}", request.getRemoteAddr(), e);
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

    private String parseFormValue(String body, String key) {
        if (body == null || body.isEmpty()) {
            return null;
        }
        for (String pair : body.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            String k = eq >= 0 ? pair.substring(0, eq) : pair;
            String v = eq >= 0 ? pair.substring(eq + 1) : "";
            try {
                k = URLDecoder.decode(k, "UTF-8");
            } catch (Exception ignore) {
            }
            if (key.equals(k)) {
                try {
                    // URLDecoder 会把 base64 的 '+' 解成空格，GatePushCrypto.decrypt 中会还原
                    return URLDecoder.decode(v, "UTF-8");
                } catch (Exception e) {
                    return v;
                }
            }
        }
        return null;
    }

    private Map<String, Object> error(int code, String msg) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("code", code);
        result.put("msg", msg);
        return result;
    }
}
