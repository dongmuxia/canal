package com.alibaba.otter.canal.client.adapter.es.core.service;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import com.alibaba.druid.DbType;
import com.alibaba.druid.sql.SQLUtils;
import com.alibaba.otter.canal.client.adapter.es.core.config.ESSyncConfig;
import com.alibaba.otter.canal.client.adapter.es.core.config.ESSyncConfig.ESMapping;
import com.alibaba.otter.canal.client.adapter.es.core.config.IncrementalMapping;
import com.alibaba.otter.canal.client.adapter.es.core.config.SchemaItem.TableItem;
import com.alibaba.otter.canal.client.adapter.es.core.support.ESTemplate;
import com.alibaba.otter.canal.client.adapter.support.DatasourceConfig;
import com.alibaba.otter.canal.client.adapter.support.Dml;

/**
 * 在单次消费批次内，按完整主键对齐一个映射拥有的文档
 *
 * @author Codex 2026-12-10
 */
public final class IncrementalSyncBatch {

    /** 限制单条 SQL 参数组数以及单次 ES 布尔查询子句数 */
    private static final int KEY_BATCH_SIZE = 128;

    private final ESSyncConfig config;
    private final ESMapping mapping;
    private final IncrementalMapping metadata;
    private final Map<TableItem, Set<List<Object>>> changes = new LinkedHashMap<>();

    /**
     * 为当前消费批次创建独立的变更集合
     *
     * @param config 拥有目标文档的映射配置
     */
    public IncrementalSyncBatch(ESSyncConfig config) {
        this.config = config;
        mapping = config.getEsMapping();
        metadata = mapping.getSchemaItem().getIncrementalMapping();
    }

    /**
     * 收集本表每个别名在变更前后的连接键，保留同一行各分量的对应关系
     *
     * @param dml 包含完整后镜像或删除前镜像的行事件
     * @param old 更新事件的差异前镜像，新增和删除时为 null
     */
    public void collect(Dml dml, List<Map<String, Object>> old) {
        for (TableItem table : mapping.getSchemaItem().getAliasTableItems().values()) {
            if (!metadata.matches(table, dml.getDatabase(), dml.getTable())) {
                continue;
            }
            Set<List<Object>> values = changes.computeIfAbsent(table, key -> new LinkedHashSet<>());
            List<String> columns = metadata.getEventColumns(table);
            for (int i = 0; i < dml.getData().size(); i++) {
                // MySQL 的列名不区分大小写，SQL 和 binlog 可以使用不同拼写
                Map<String, Object> image = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
                image.putAll(dml.getData().get(i));
                addTuple(values, columns, image);
                if (old != null) {
                    // old 仅含改变的列，显式 NULL 必须覆盖后镜像
                    image.putAll(old.get(i));
                    addTuple(values, columns, image);
                }
            }
        }
    }

    /**
     * 从行镜像提取有序键，SQL 等值连接不会匹配任何含 NULL 的元组
     *
     * @param target 接收非空元组的集合
     * @param columns 物理列名
     * @param image 已还原的完整行镜像
     */
    private static void addTuple(Set<List<Object>> target, List<String> columns, Map<String, Object> image) {
        List<Object> tuple = new ArrayList<>(columns.size());
        for (String column : columns) {
            if (!image.containsKey(column)) {
                throw new IllegalArgumentException("Missing binlog column: " + column);
            }
            Object value = image.get(column);
            if (value == null) {
                return;
            }
            tuple.add(value);
        }
        target.add(tuple);
    }

    /**
     * 合并所有别名的影响，分批重算主记录并等待必要的 ES 操作成功
     *
     * @param template ES 数据转换和读写接口
     */
    public void execute(ESTemplate template) {
        try (Connection connection = DatasourceConfig.DATA_SOURCES.get(config.getDataSourceKey()).getConnection()) {
            Set<List<Object>> keys = new LinkedHashSet<>();
            for (Map.Entry<TableItem, Set<List<Object>>> entry : changes.entrySet()) {
                TableItem table = entry.getKey();
                if (table.isMain()) {
                    keys.addAll(entry.getValue());
                } else {
                    findMainKeys(connection, table, entry.getValue(), keys);
                }
            }

            // 批内收齐所有来源后再计算当前结果，断开的旧关系由上游表自身的事件覆盖
            List<List<Object>> ordered = new ArrayList<>(keys);
            for (int i = 0; i < ordered.size(); i += KEY_BATCH_SIZE) {
                reconcile(connection, template, ordered.subList(i, Math.min(ordered.size(), i + KEY_BATCH_SIZE)));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot reconcile index " + mapping.getIndex(), e);
        }
    }

    /**
     * 在当前右表之前的连接链上反查主键，允许右表行已删除或已换组
     *
     * @param connection 映射数据库连接
     * @param table 收到事件的从表别名
     * @param values 该别名变更前后的连接键
     * @param result 接收全部受影响主键的集合
     * @throws SQLException 主键定位查询失败
     */
    private void findMainKeys(Connection connection, TableItem table, Set<List<Object>> values,
                              Set<List<Object>> result) throws SQLException {
        List<String> columns = metadata.getMainColumns();
        String select = "SELECT DISTINCT " + String.join(", ", columns) + " FROM " + table.getJoinLeftSql() + " WHERE ";
        List<List<Object>> ordered = new ArrayList<>(values);
        for (int i = 0; i < ordered.size(); i += KEY_BATCH_SIZE) {
            List<List<Object>> page = ordered.subList(i, Math.min(ordered.size(), i + KEY_BATCH_SIZE));
            String sql = select + predicate(metadata.getUpstreamColumns(table), page.size());
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                bind(statement, page);
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        List<Object> key = new ArrayList<>(columns.size());
                        for (int column = 1; column <= columns.size(); column++) {
                            key.add(rows.getObject(column));
                        }
                        // 可空的业务唯一列为 NULL 时不对应 ES 文档
                        if (!key.contains(null)) {
                            result.add(key);
                        }
                    }
                }
            }
        }
    }

    /**
     * 生成仅包含已解析列名和参数占位符的 IN 条件
     *
     * @param columns 左侧限定列名
     * @param size 同一语句绑定的元组数
     * @return 单列或复合行值的 IN 表达式
     */
    private static String predicate(List<String> columns, int size) {
        boolean composite = columns.size() > 1;
        String names = String.join(", ", columns);
        String slots = String.join(", ", Collections.nCopies(columns.size(), "?"));
        String tuple = composite ? "(" + slots + ")" : slots;
        return (composite ? "(" + names + ")" : names) + " IN (" + String.join(", ", Collections.nCopies(size, tuple))
            + ")";
    }

    /**
     * 按行、再按列绑定参数，复合键不会产生交叉组合
     *
     * @param statement 已按元组数量生成的预编译语句
     * @param values 待绑定的有序元组
     * @throws SQLException 数据库驱动不接受参数值
     */
    private static void bind(PreparedStatement statement, List<List<Object>> values) throws SQLException {
        int parameter = 1;
        for (List<Object> tuple : values) {
            for (Object component : tuple) {
                statement.setObject(parameter++, component);
            }
        }
    }

    /**
     * 完整读取 MySQL 与 ES 的结果，写入成功后才删除过期文档
     *
     * @param connection 映射数据库连接
     * @param template ES 数据转换和读写接口
     * @param keys 本次查询的完整主键元组
     * @throws SQLException 原映射 SQL 执行失败
     */
    private void reconcile(Connection connection, ESTemplate template, List<List<Object>> keys) throws SQLException {
        Map<String, Map<String, Object>> desired = readDocuments(connection, template, keys);
        List<String> fields = metadata.isDirectId() ? Collections.singletonList(mapping.getId()) : metadata.getKeyFields();
        List<List<Object>> indexedKeys = indexedKeys(template, fields, keys);
        Map<String, String> obsolete;
        if (metadata.isDirectId()) {
            // 直接投影的 ID 可由主表列定位，正常更新无需查询 ES
            obsolete = new LinkedHashMap<>();
            for (List<Object> key : indexedKeys) {
                obsolete.put(key.get(0).toString(), null);
            }
        } else {
            obsolete = template.findDocumentIds(mapping, fields, indexedKeys);
        }
        obsolete.keySet().removeAll(desired.keySet());

        // 分页、SQL 或 bulk 失败均向上传播，不能进入删除阶段
        for (Map.Entry<String, Map<String, Object>> doc : desired.entrySet()) {
            template.insert(mapping, doc.getKey(), doc.getValue());
        }
        if (!desired.isEmpty()) {
            template.commit();
        }
        for (Map.Entry<String, String> doc : obsolete.entrySet()) {
            template.delete(mapping, doc.getKey(), Collections.singletonMap(ESTemplate.PARENT_ROUTING_FIELD, doc.getValue()));
        }
        if (!obsolete.isEmpty()) {
            template.commit();
        }
    }

    /**
     * 按投影字段的 ES 类型转换精确匹配值，使时间、布尔和数字键与写入时一致
     *
     * @param template ES 字段转换接口
     * @param fields 按主键顺序排列的目标字段
     * @param keys 数据库主键元组
     * @return 用于 ES 精确匹配或直接定位文档的键值
     */
    private List<List<Object>> indexedKeys(ESTemplate template, List<String> fields, List<List<Object>> keys) {
        List<List<Object>> converted = new ArrayList<>(keys.size());
        for (List<Object> key : keys) {
            List<Object> tuple = new ArrayList<>(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                String field = fields.get(i);
                tuple.add(template.getValFromData(mapping, Collections.singletonMap(field, key.get(i)), field, field));
            }
            converted.add(tuple);
        }
        return converted;
    }

    /**
     * 在主表键上约束原映射 SQL，保留空关联、聚合、排序和字段转换语义
     *
     * @param connection 映射数据库连接
     * @param template 现有的 ES 类型转换接口
     * @param keys 需要重算的主键元组
     * @return 全部非 SQL NULL 文档 ID 及其完整映射字段
     * @throws SQLException 读取或转换结果行失败
     */
    private Map<String, Map<String, Object>> readDocuments(Connection connection, ESTemplate template,
                                                          List<List<Object>> keys) throws SQLException {
        String sql = SQLUtils.addCondition(mapping.getSql(), predicate(metadata.getMainColumns(), keys.size()),
            DbType.mysql);
        Map<String, Map<String, Object>> documents = new LinkedHashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bind(statement, keys);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    // 只丢弃 ID 为 SQL NULL 的结果行，同一主键仍可产生其他有效文档
                    if (rows.getObject(SQLUtils.normalize(mapping.getId())) == null) {
                        continue;
                    }
                    Map<String, Object> fields = new LinkedHashMap<>();
                    String id = template.getESDataFromRS(mapping, rows, fields).toString();
                    Map<String, Object> previous = documents.putIfAbsent(id, fields);
                    if (previous != null && !previous.equals(fields)) {
                        throw new IllegalStateException("Conflicting rows for document " + mapping.getIndex() + "/" + id);
                    }
                }
            }
        }
        return documents;
    }
}
