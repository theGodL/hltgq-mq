package com.qgyun.hltgq.hltgqmq.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * 一体化闸门推送报文宽松 JSON 解析工具（新版明文 JSON 数组协议）。
 *
 * 先按标准 JSON 解析；失败则按 Python 单引号字面量转换后重试（兼容设备方 Python dict 风格报文）。
 */
public final class GatePushJson {

    private GatePushJson() {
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
