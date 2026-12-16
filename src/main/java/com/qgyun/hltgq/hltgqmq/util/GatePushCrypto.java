package com.qgyun.hltgq.hltgqmq.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;

/**
 * 一体化闸门推送报文解密/宽松解析工具（全渠道 all_canal 协议）。
 *
 * 设备方加密方式：AES/CFB8/NoPadding 加密后 Base64；
 * data_dict = Base64(IV[16字节] + 密文)，key = 项目 appkey（ASCII 字符串）。
 * 解密后明文为 Python 风格单引号 JSON（dict repr），标准 JSON 解析失败时走宽松转换。
 */
public final class GatePushCrypto {

    private GatePushCrypto() {
    }

    /**
     * 解密 data_dict → 明文 JSON 字符串。
     *
     * @param dataDict 推送的表单字段 data_dict（Base64 密文串）
     * @param appkey   项目 appkey（AES key）
     */
    public static String decrypt(String dataDict, String appkey) throws Exception {
        if (dataDict == null || dataDict.trim().isEmpty()) {
            throw new IllegalArgumentException("data_dict 为空");
        }
        if (appkey == null || appkey.trim().isEmpty()) {
            throw new IllegalStateException("gate-push.appkey 未配置, 无法解密推送数据");
        }
        String key = appkey.trim();
        int keyLen = key.getBytes(StandardCharsets.UTF_8).length;
        if (keyLen != 16 && keyLen != 24 && keyLen != 32) {
            // 与未配置同属服务端配置错误，统一抛 IllegalStateException（controller 返回 500）
            throw new IllegalStateException("gate-push.appkey 长度非法(" + keyLen + "字节), 需16/24/32");
        }
        // 容错：表单 URL 解码可能把 base64 的 '+' 变成空格，还原；去掉换行
        String normalized = dataDict.trim()
                .replace(' ', '+')
                .replace("\r", "")
                .replace("\n", "");
        byte[] raw;
        try {
            raw = Base64.getDecoder().decode(normalized);
        } catch (IllegalArgumentException e) {
            raw = Base64.getUrlDecoder().decode(normalized);
        }
        if (raw.length <= 16) {
            throw new IllegalArgumentException("密文长度异常(需>16字节): " + raw.length);
        }
        byte[] iv = Arrays.copyOfRange(raw, 0, 16);
        byte[] cipherBytes = Arrays.copyOfRange(raw, 16, raw.length);
        Cipher cipher = Cipher.getInstance("AES/CFB8/NoPadding");
        SecretKeySpec keySpec = new SecretKeySpec(key.getBytes(StandardCharsets.UTF_8), "AES");
        cipher.init(Cipher.DECRYPT_MODE, keySpec, new IvParameterSpec(iv));
        byte[] plain = cipher.doFinal(cipherBytes);
        return new String(plain, StandardCharsets.UTF_8);
    }

    /**
     * 宽松 JSON 解析：先按标准 JSON 解析；失败则按 Python 单引号字面量转换后重试。
     */
    public static JsonNode parseLooseJson(String text, ObjectMapper mapper) throws Exception {
        if (text == null) {
            return null;
        }
        String t = text.trim();
        if (t.startsWith("\uFEFF")) {
            t = t.substring(1).trim();
        }
        if (t.isEmpty()) {
            return null;
        }
        try {
            return mapper.readTree(t);
        } catch (Exception e) {
            String converted = pythonLiteralToJson(t);
            return mapper.readTree(converted);
        }
    }

    /**
     * Python 字面量风格文本 → 标准 JSON：
     * 单引号字符串转双引号字符串（正确转义内部双引号），True/False/None → true/false/null。
     * 已是双引号字符串的部分原样保留（保留反斜杠转义）。
     */
    static String pythonLiteralToJson(String src) {
        StringBuilder sb = new StringBuilder(src.length() + 32);
        int n = src.length();
        int i = 0;
        while (i < n) {
            char c = src.charAt(i);
            if ((c == 'u' || c == 'U' || c == 'b' || c == 'B')
                    && i + 1 < n
                    && (src.charAt(i + 1) == '\'' || src.charAt(i + 1) == '"')
                    && (i == 0 || (!Character.isLetterOrDigit(src.charAt(i - 1)) && src.charAt(i - 1) != '_'))) {
                // Python2/3 字符串前缀（u 或 b 加引号）：跳过前缀，下一轮按引号字符串处理
                i++;
            } else if (c == '\'') {
                // 单引号字符串 → 双引号 JSON 字符串
                sb.append('"');
                i++;
                while (i < n) {
                    char ch = src.charAt(i);
                    if (ch == '\\' && i + 1 < n) {
                        char next = src.charAt(i + 1);
                        if (next == '\'') {
                            // 单引号在 JSON 字符串内无需转义
                            sb.append('\'');
                            i += 2;
                        } else if (next == '"') {
                            sb.append("\\\"");
                            i += 2;
                        } else if ((next == 'x' || next == 'X') && i + 3 < n
                                && isHex(src.charAt(i + 2)) && isHex(src.charAt(i + 3))) {
                            // Python 十六进制字节转义（反斜杠 x 加两位）→ JSON 兼容的 4 位十六进制转义
                            sb.append("\\u00").append(src.charAt(i + 2)).append(src.charAt(i + 3));
                            i += 4;
                        } else {
                            // 换行/制表符/反斜杠等转义原样保留（JSON 兼容，含 unicode 转义）
                            sb.append('\\').append(next);
                            i += 2;
                        }
                    } else if (ch == '"') {
                        sb.append("\\\"");
                        i++;
                    } else if (ch == '\'') {
                        sb.append('"');
                        i++;
                        break;
                    } else {
                        sb.append(ch);
                        i++;
                    }
                }
            } else if (c == '"') {
                // 已是双引号字符串：原样复制（含转义序列）
                sb.append(c);
                i++;
                while (i < n) {
                    char ch = src.charAt(i);
                    sb.append(ch);
                    i++;
                    if (ch == '\\' && i < n) {
                        sb.append(src.charAt(i));
                        i++;
                    } else if (ch == '"') {
                        break;
                    }
                }
            } else if (src.startsWith("True", i) && isWordBoundary(src, i + 4)) {
                sb.append("true");
                i += 4;
            } else if (src.startsWith("False", i) && isWordBoundary(src, i + 5)) {
                sb.append("false");
                i += 5;
            } else if (src.startsWith("None", i) && isWordBoundary(src, i + 4)) {
                sb.append("null");
                i += 4;
            } else {
                sb.append(c);
                i++;
            }
        }
        return sb.toString();
    }

    private static boolean isWordBoundary(String s, int idx) {
        if (idx >= s.length()) {
            return true;
        }
        char c = s.charAt(idx);
        return !Character.isLetterOrDigit(c) && c != '_';
    }

    private static boolean isHex(char c) {
        return Character.digit(c, 16) >= 0;
    }
}
