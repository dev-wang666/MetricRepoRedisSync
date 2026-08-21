package com.monitor.udf;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.functions.ScalarFunction;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * 自定义 UDF：从 tags Map 中剥离固定标签，剩余字段组装为扩展标签 JSON 字符串。
 *
 * 对应需求：
 *   - 需求3：tags 拆固定标签 + 扩展标签
 *   - 需求5.2：扩展标签动态保存（不限制标签数量）
 *
 * 固定标签集合（业务可调整，需与 SQL 中暴露为独立列/TAG 的字段保持一致）：
 *   source, ident, cmp_type, index, cmp_ident, host, target_name,
 *   region, dc, device_type, ip
 *
 * 降级策略（需求5.2 与 TDengine 列宽约束的取舍）：
 *   TDengine 的 ext_tags 是 TAG（每子表存一份），受「全部 tag 值总长 ≤ 16KB、NCHAR 每字符 4 字节」
 *   约束，列宽不可能无限（见 tdengine_stable_ddl.sql，NCHAR(EXT_TAGS_WIDTH)，需 ≥ EXT_TAGS_BUDGET）。
 *   本 UDF 直接返回受 {@link #EXT_TAGS_BUDGET} 上限约束的 JSON 字符串：
 *     - 按原始顺序尽量保留扩展标签；
 *     - 一旦累计长度将超过预算，丢弃后续（尾部）标签；
 *     - 单个键值对序列化长度本身超过预算时，整体丢弃该标签（不截断，避免破坏语义）。
 *   从而保证写库值永远是合法 JSON 且长度可控，从源头避免 TDengine 截断/写失败。
 *
 * 输入：
 *   tags  原始标签 Map<STRING, STRING>
 * 输出：
 *   去除固定标签后的扩展标签 JSON 字符串（保留顺序，空值键过滤，受预算约束）
 */
public class ExtractExtTagsUdf extends ScalarFunction {

    /**
     * 扩展标签 JSON 串的最大长度（字符数）。
     * 必须 ≤ 数据库 ext_tags 列宽（tdengine_stable_ddl.sql 中 NCHAR(...) 的取值），
     * 并需留足余量，避免触及 TDengine 16KB tag 值总长上限。
     */
    private static final int EXT_TAGS_BUDGET = 2000;

    /** 固定标签键集合，业务侧可按需扩展。 */
    private static final Set<String> FIXED_TAG_KEYS = Set.of(
            "source", "ident", "cmp_type", "index", "cmp_ident", "host", "target_name",
            "region", "dc", "device_type", "ip"
    );

    /** ObjectMapper 线程安全（writeValueAsString 只读操作），复用单例避免每条记录重复创建。 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * 主方法：剥离固定标签后，将扩展标签序列化为受限长度的 JSON 字符串。
     */
    public String eval(Map<String, String> tags) {
        if (tags == null || tags.isEmpty()) {
            return "{}";
        }
        // LinkedHashMap 保留原始标签的插入顺序
        Map<String, String> ext = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : tags.entrySet()) {
            String k = e.getKey();
            String v = e.getValue();
            // 固定标签不计入扩展标签；空键空值过滤
            if (k == null || k.isEmpty() || v == null || v.isEmpty()) {
                continue;
            }
            if (!FIXED_TAG_KEYS.contains(k)) {
                ext.put(k, v);
            }
        }
        return buildBoundedJson(ext);
    }

    /**
     * 渐进式序列化并约束长度：按顺序尽量添加键值对，一旦累计将超出预算就停止（丢弃尾部标签）；
     * 单对键值本身超出预算时整体跳过。保证返回串长度 ≤ EXT_TAGS_BUDGET 且为合法 JSON。
     */
    private String buildBoundedJson(Map<String, String> ext) {
        StringBuilder sb = new StringBuilder(256);
        sb.append('{');
        boolean first = true;
        for (Map.Entry<String, String> e : ext.entrySet()) {
            String pair = (first ? "" : ",") + jsonLiteral(e.getKey()) + ":" + jsonLiteral(e.getValue());
            // 单对键值即使独占整列也放不下（'{'+pair+'}'）：丢弃该标签，继续评估后续标签
            if (2 + pair.length() > EXT_TAGS_BUDGET) {
                continue;
            }
            // 累计将超出预算：停止，丢弃尾部标签（+1 预留收尾 '}'）
            if (sb.length() + pair.length() + 1 > EXT_TAGS_BUDGET) {
                break;
            }
            sb.append(pair);
            first = false;
        }
        sb.append('}');
        return sb.toString();
    }

    /** 将单值序列化为 JSON 字符串字面量（含双引号与转义），供拼装对象字段使用。 */
    private String jsonLiteral(String s) {
        try {
            return MAPPER.writeValueAsString(s);
        } catch (Exception ex) {
            // String 序列化理论不可达；兜底为空字符串
            return "\"\"";
        }
    }
}
