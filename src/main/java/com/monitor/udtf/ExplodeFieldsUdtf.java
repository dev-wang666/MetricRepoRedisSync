package com.monitor.udtf;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;

import java.util.Iterator;
import java.util.Map;

/**
 * 自定义 UDTF：炸裂动态 fields 字段，生成单指标记录。
 *
 * 对应需求：
 *   - 需求2：自定义 UDTF 炸裂 fields 生成单指标，metric_key = name_fieldName
 *   - 需求3：自动区分数值 / 字符指标（is_numeric 标记）
 *
 * 输入：
 *   name       设备标识（ident）
 *   fieldsJson fields 字段的原始 JSON 字符串
 *              （fields 值是动态类型：数字 / 字符串，见样例 {"cpu_usage":80.5,"status":"normal"}）
 *
 * 说明：
 *   上游 fields 若声明为 MAP&lt;STRING, STRING&gt;，Flink JSON 格式无法把数字值（如 80.5、11）
 *   反序列化成 STRING，会直接抛 "Failed to deserialize JSON" 导致作业失败。
 *   因此 source 表将 fields 声明为 STRING（原始 JSON），由本 UDTF 统一解析成字符串形式，
 *   数值字段保留原始字面量（"80.5"、"11"），由下游 CAST(... AS DOUBLE) 还原。
 *
 * 输出（每条 field 产出一行）：
 *   metric_key    单指标键 = name + "_" + fieldName（丢弃时可能为 NULL）
 *   metric_value  指标原始值（字符串，数值在下游 CAST；丢弃时可能为 NULL 或节点类型）
 *   is_numeric    是否数值型指标
 *   drop_reason   正常指标为 NULL；原静默丢弃场景显式标记原因：
 *                 INVALID_FIELDS_JSON / FIELDS_NOT_OBJECT / NULL_VALUE / UNSUPPORTED_VALUE
 *                 由 SQL 层据此写入脏数据表（error_type = METRIC_<reason>）
 */
@FunctionHint(
        output = @DataTypeHint("ROW<metric_key STRING, metric_value STRING, is_numeric BOOLEAN, drop_reason STRING>")
)
public class ExplodeFieldsUdtf extends TableFunction<Row> {

    /** ObjectMapper 线程安全（readTree 只读操作），复用单例避免每条记录重复创建。 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * 炸裂主方法。
     */
    public void eval(String name, String fieldsJson) {
        // 空 name 或空 fields 直接不输出（脏数据由 SQL 层另行归档）
        if (name == null || name.isEmpty() || fieldsJson == null || fieldsJson.isEmpty()) {
            return;
        }
        JsonNode fieldsNode;
        try {
            fieldsNode = MAPPER.readTree(fieldsJson);
        } catch (Exception e) {
            // 非法 JSON：产出标记行，SQL 层归档为 METRIC_INVALID_FIELDS_JSON
            collect(Row.of(null, null, false, "INVALID_FIELDS_JSON"));
            return;
        }
        if (fieldsNode == null || !fieldsNode.isObject()) {
            // 非对象 JSON：产出标记行，SQL 层归档为 METRIC_FIELDS_NOT_OBJECT
            collect(Row.of(null, null, false, "FIELDS_NOT_OBJECT"));
            return;
        }
        Iterator<Map.Entry<String, JsonNode>> it = fieldsNode.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> entry = it.next();
            String fieldName = entry.getKey();
            JsonNode valueNode = entry.getValue();
            if (fieldName == null || fieldName.isEmpty()) {
                // 空键跳过
                continue;
            }
            // 需求2：metric_key = name_fieldName
            String metricKey = name + "_" + fieldName;
            if (valueNode == null || valueNode.isNull()) {
                // 空值字段：产出标记行，SQL 层归档为 METRIC_NULL_VALUE
                collect(Row.of(metricKey, null, false, "NULL_VALUE"));
                continue;
            }
            // asText()：字符串原样返回，数字返回其字面量（"80.5"、"11"），布尔返回 "true"/"false"
            String value = valueNode.asText();
            if (value.isEmpty()) {
                // 嵌套对象/数组等非标量值：产出标记行（值记为节点类型便于排查），SQL 层归档为 METRIC_UNSUPPORTED_VALUE
                collect(Row.of(metricKey, valueNode.getNodeType().name(), false, "UNSUPPORTED_VALUE"));
                continue;
            }
            // 需求3：自动区分数值/字符指标
            boolean isNumeric = isNumeric(value);
            collect(Row.of(metricKey, value, isNumeric, null));
        }
    }

    /**
     * 判断字符串是否为数值型：支持整数、小数、负数、科学计数法。
     */
    private boolean isNumeric(String str) {
        if (str == null || str.isEmpty()) {
            return false;
        }
        try {
            // 兼容 "NaN" / "Infinity" 这类非业务数值
            double v = Double.parseDouble(str);
            return !Double.isNaN(v) && !Double.isInfinite(v);
        } catch (NumberFormatException e) {
            return false;
        }
    }
}
